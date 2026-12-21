//! Proxy: sole user entry, Lookup cache, partition routing + Owner fan-out (design/14).
//!
//! Clients **must** connect here (never dial Broker data plane). The proxy:
//! - bootstraps against a hot-refreshed Broker roster (design/14 §6.1)
//! - caches Lookup → Owner URLs internally; client-facing Lookup returns **this Proxy**
//! - opens per-partition Owner upstreams for logical Producer/Subscribe (M2.1 / M2.2)
//! - routes Send by `partitionKey` / sticky RR; copies message headers; merges consume Message; splits Flow; routes Ack and Nack
//! - invalidates Owner cache on `NotOwner`

mod metrics;
mod node_watch;
mod part_watch;
mod partition;
mod roster;

use bytes::Bytes;
use metrics::ProxyMetrics;
pub use om_admin::DEFAULT_PROXY_METRICS_ADDR;
use om_wire::{
    batch_send_route_key, client_msg, encode, err, fields, read_raw_frame, types, write_frame,
    write_raw, Header, RawFrame,
};
use partition::{
    fetch_partition_count, physical_topic_fqn, topic_is_physical, RrState, STICKY_RR_MS,
};
use roster::{spawn_refresh_loop, BrokerRoster, OxiaWatchConfig};

/// Connected `clientVersion` values this proxy sends on outbound Connects.
mod client_version {
    pub const LOOKUP: &str = "om-proxy-lookup";
    pub const OWNER: &str = "om-proxy";
}

use parking_lot::Mutex as SyncMutex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::BufReader;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Mutex, Notify};

/// Runtime configuration for a [`Proxy`] instance.
#[derive(Clone, Debug)]
pub struct Config {
    /// TCP listen address for client ingress (e.g. `0.0.0.0:6650`).
    pub listen_addr: String,
    /// Address returned in Lookup `brokerUrl` (Proxy-only entry). Empty → bound listen addr.
    pub advertise_addr: String,
    /// Bootstrap broker seed addresses (`DEFAULT_BROKER`; runtime roster may grow).
    pub brokers: Vec<String>,
    /// Max wait for in-flight client sessions during [`Proxy::stop`].
    pub shutdown_grace: Duration,
    /// TTL for cached topic → Owner URL entries.
    pub lookup_ttl: Duration,
    /// Period for Broker roster refresh from NodeStore Admin (`0` disables).
    pub broker_refresh: Duration,
    /// Bearer token for Broker Admin (empty = no auth header).
    pub auth_token: String,
    /// Admin HTTP port derived from OM `host:6650` advertise addresses.
    pub admin_port: u16,
    /// OM Meta Oxia address for NodeStore watch (empty = period-only).
    pub oxia_addr: String,
    /// OM Meta Oxia key prefix (default `/om/`).
    pub oxia_prefix: String,
    /// Prometheus HTTP listen (`host:port` or `:port`). Empty disables `/metrics`.
    pub metrics_addr: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:6650".into(),
            advertise_addr: String::new(),
            brokers: vec!["127.0.0.1:6651".into()],
            shutdown_grace: Duration::from_secs(15),
            lookup_ttl: Duration::from_secs(2),
            broker_refresh: Duration::from_secs(5),
            auth_token: String::new(),
            admin_port: 8080,
            oxia_addr: String::new(),
            oxia_prefix: "/om/".into(),
            metrics_addr: String::new(),
        }
    }
}

/// TTL cache of topic → Owner broker URL with singleflight for concurrent lookups.
struct LookupCache {
    ttl: Duration,
    entries: SyncMutex<HashMap<String, (String, Instant)>>,
    inflight: SyncMutex<HashMap<String, Arc<Notify>>>,
}

impl LookupCache {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: SyncMutex::new(HashMap::new()),
            inflight: SyncMutex::new(HashMap::new()),
        }
    }

    fn get(&self, topic: &str) -> Option<String> {
        let mut g = self.entries.lock();
        match g.get(topic) {
            Some((url, at)) if at.elapsed() < self.ttl => Some(url.clone()),
            Some(_) => {
                g.remove(topic);
                None
            }
            None => None,
        }
    }

    fn put(&self, topic: &str, url: &str) {
        self.entries
            .lock()
            .insert(topic.to_string(), (url.to_string(), Instant::now()));
    }

    fn invalidate_url(&self, url: &str) {
        self.entries.lock().retain(|_, (u, _)| u != url);
    }

    fn begin_inflight(&self, topic: &str) -> Result<Arc<Notify>, Arc<Notify>> {
        let mut g = self.inflight.lock();
        if let Some(n) = g.get(topic) {
            Err(Arc::clone(n))
        } else {
            let n = Arc::new(Notify::new());
            g.insert(topic.to_string(), Arc::clone(&n));
            Ok(n)
        }
    }

    fn finish_inflight(&self, topic: &str) {
        if let Some(n) = self.inflight.lock().remove(topic) {
            n.notify_waiters();
        }
    }

    /// Number of cached topic → Owner entries (may include expired rows until next get).
    fn len(&self) -> usize {
        self.entries.lock().len()
    }
}

type SharedWrite = Arc<Mutex<OwnedWriteHalf>>;

/// One Owner TCP session: write half + pending control-frame waiters (request_id).
struct OwnerConn {
    write: SharedWrite,
    pending: Arc<SyncMutex<HashMap<u64, oneshot::Sender<RawFrame>>>>,
}

type OwnerConns = Arc<Mutex<HashMap<String, OwnerConn>>>;

/// One physical partition upstream for a logical producer/consumer.
struct PartitionUpstream {
    /// Physical FQN (`…-partition-{i}`); kept for logs / future NotOwner rebind.
    #[allow(dead_code)]
    physical_topic: String,
    owner_url: String,
    /// Producer/consumer id on the Owner connection (unique per upstream).
    ///
    /// Several partitions may share one Owner TCP session; Broker indexes by id
    /// (`ProducerBusy` / `ConsumerBusy` if the client id is reused).
    upstream_id: u64,
}

/// Logical producer: N Owner upstreams + RR/sticky routing (N may grow via hot-expand).
struct LogicalProducer {
    /// Client-visible `producerId`.
    client_id: u64,
    logical_topic: String,
    /// Original Producer body (topic / id rewritten per physical shard on expand).
    open_body: Value,
    partitions: SyncMutex<Vec<PartitionUpstream>>,
    rr: SyncMutex<RrState>,
    /// Last hot-expand Admin/N probe (avoid per-Send await on the data path).
    last_expand_probe: SyncMutex<Instant>,
}

/// Logical consumer: N Owner upstreams + ledger→owner for Ack routing.
struct LogicalConsumer {
    /// Client-visible `consumerId`.
    client_id: u64,
    logical_topic: String,
    open_body: Value,
    partitions: SyncMutex<Vec<PartitionUpstream>>,
    /// `ledger_id` → (Owner URL, upstream consumer id); filled when Message is mirrored.
    ledger_owner: SyncMutex<HashMap<u64, (String, u64)>>,
    /// Last hot-expand Admin/N probe (avoid per-Flow await on the data path).
    last_expand_probe: SyncMutex<Instant>,
}

/// Per-client-session routing tables.
#[derive(Default)]
struct SessionMaps {
    /// Legacy single-owner bindings (physical-topic passthrough).
    producers: HashMap<u64, String>,
    consumers: HashMap<u64, String>,
    topics: HashMap<String, String>,
    /// Logical producerId → fan-out session.
    logical_producers: HashMap<u64, Arc<LogicalProducer>>,
    /// Logical consumerId → fan-out session.
    logical_consumers: HashMap<u64, Arc<LogicalConsumer>>,
}

impl SessionMaps {
    fn bind_topic(
        &mut self,
        topic: String,
        url: String,
        producer_id: Option<u64>,
        consumer_id: Option<u64>,
    ) {
        if let Some(pid) = producer_id.filter(|&id| id != 0) {
            self.producers.insert(pid, url.clone());
        }
        if let Some(cid) = consumer_id.filter(|&id| id != 0) {
            self.consumers.insert(cid, url.clone());
        }
        self.topics.insert(topic, url);
    }

    fn route_url(&self, by_id: Option<&String>, boot_addr: &str) -> String {
        by_id
            .cloned()
            .or_else(|| self.topics.values().next().cloned())
            .unwrap_or_else(|| boot_addr.to_string())
    }

    fn clear_url(&mut self, url: &str) {
        self.topics.retain(|_, u| u != url);
        self.producers.retain(|_, u| u != url);
        self.consumers.retain(|_, u| u != url);
        for lc in self.logical_consumers.values() {
            lc.ledger_owner.lock().retain(|_, (u, _)| u != url);
        }
    }
}

/// How often to re-probe Admin for partition count growth (hot-expand).
const PARTITION_N_REFRESH: Duration = Duration::from_secs(1);

/// Client-facing proxy process.
pub struct Proxy {
    cfg: Config,
    stopping: Arc<AtomicBool>,
    active: AtomicUsize,
    drained: Notify,
    stop_tx: SyncMutex<Option<oneshot::Sender<()>>>,
    bound: SyncMutex<Option<String>>,
    lookup: LookupCache,
    roster: Arc<BrokerRoster>,
    http: reqwest::Client,
    /// Proxy-internal request_id allocator for Owner control frames.
    next_req: AtomicU64,
    /// Unique producer/consumer ids for Owner upstreams (never reuse client ids as-is).
    next_owner_id: AtomicU64,
    /// Short TTL cache of logical topic → partition count (Admin); shared with `part/` watch.
    partition_n: Arc<SyncMutex<HashMap<String, (i32, Instant)>>>,
    metrics: Arc<ProxyMetrics>,
    metrics_bound: SyncMutex<Option<String>>,
    runtime: Arc<om_telemetry::RuntimeSample>,
}

impl Proxy {
    /// Build a new proxy from `cfg` (not yet listening).
    pub fn new(cfg: Config) -> Arc<Self> {
        let ttl = cfg.lookup_ttl;
        let roster = Arc::new(BrokerRoster::new(
            cfg.brokers.clone(),
            cfg.auth_token.clone(),
            cfg.admin_port,
        ));
        Arc::new(Self {
            cfg,
            stopping: Arc::new(AtomicBool::new(false)),
            active: AtomicUsize::new(0),
            drained: Notify::new(),
            stop_tx: SyncMutex::new(None),
            bound: SyncMutex::new(None),
            lookup: LookupCache::new(ttl),
            roster,
            http: reqwest::Client::new(),
            // High range avoids colliding with typical client request_ids.
            next_req: AtomicU64::new(1 << 40),
            // High range avoids colliding with client producer/consumer ids.
            next_owner_id: AtomicU64::new(1 << 20),
            partition_n: Arc::new(SyncMutex::new(HashMap::new())),
            metrics: Arc::new(ProxyMetrics::new()),
            metrics_bound: SyncMutex::new(None),
            runtime: om_telemetry::RuntimeSample::new(),
        })
    }

    /// Bound Prometheus listen address after [`Self::start`], if metrics are enabled.
    pub fn metrics_listen_addr(&self) -> Option<String> {
        self.metrics_bound.lock().clone()
    }

    /// Purpose: Encode Prometheus text for `GET /metrics`.
    ///
    /// Steps: snapshot live client sessions / roster / lookup cache → [`ProxyMetrics::encode`].
    pub fn metrics_text(&self) -> anyhow::Result<String> {
        let (producers, consumers) = self.metrics.live_clients();
        self.metrics.apply_runtime(&self.runtime);
        self.metrics
            .encode(crate::metrics::ProxyGaugeSnapshot {
                connections: self.active.load(Ordering::Relaxed) as i64,
                producers,
                consumers,
                roster: self.roster.snapshot().len() as i64,
                lookup_cache: self.lookup.len() as i64,
                owner_connections: self.metrics.live_owners(),
                rss_bytes: om_admin::rss_bytes(),
            })
            .map_err(|e| anyhow::anyhow!(e))
    }

    /// Bound listen address after a successful [`Self::start`], if any.
    pub fn listen_addr(&self) -> Option<String> {
        self.bound.lock().clone()
    }

    /// Address returned to clients in LookupResponse (Proxy-only entry).
    ///
    /// Prefer `ADVERTISE_ADDR` when set (required in K8s so clients do not dial `0.0.0.0`).
    /// Otherwise use the bound listen address (suitable for local binds like `127.0.0.1:0`).
    fn client_entry_url(&self) -> String {
        if !self.cfg.advertise_addr.is_empty() {
            return self.cfg.advertise_addr.clone();
        }
        self.bound
            .lock()
            .clone()
            .unwrap_or_else(|| self.cfg.listen_addr.clone())
    }

    /// Snapshot of the live Broker bootstrap roster (design/14 §6.1).
    pub fn broker_roster(&self) -> Vec<String> {
        self.roster.snapshot()
    }

    fn alloc_req_id(&self) -> u64 {
        self.next_req.fetch_add(1, Ordering::Relaxed)
    }

    /// Allocate a producer/consumer id unique across Owner upstreams on this Proxy.
    fn alloc_owner_id(&self) -> u64 {
        self.next_owner_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Bind the listen socket and accept client connections until [`Self::stop`].
    pub async fn start(self: Arc<Self>) -> anyhow::Result<()> {
        om_telemetry::spawn_runtime_sampler(Arc::clone(&self.runtime));
        let listener = TcpListener::bind(&self.cfg.listen_addr).await?;
        let addr = listener.local_addr()?.to_string();
        *self.bound.lock() = Some(addr.clone());
        tracing::info!(
            %addr,
            seeds=?self.cfg.brokers,
            refresh_secs=self.cfg.broker_refresh.as_secs(),
            "proxy started"
        );

        let oxia = if self.cfg.oxia_addr.is_empty() {
            None
        } else {
            Some(OxiaWatchConfig {
                addr: self.cfg.oxia_addr.clone(),
                prefix: self.cfg.oxia_prefix.clone(),
            })
        };
        spawn_refresh_loop(
            Arc::clone(&self.roster),
            self.cfg.broker_refresh,
            Arc::clone(&self.stopping),
            oxia,
            Arc::clone(&self.metrics),
        );
        // part/ Oxia watch: invalidate N cache immediately when ops scales partitions.
        if !self.cfg.oxia_addr.is_empty() {
            part_watch::spawn_partition_n_invalidate(
                self.cfg.oxia_addr.clone(),
                self.cfg.oxia_prefix.clone(),
                Arc::clone(&self.partition_n),
                Arc::clone(&self.stopping),
            );
        }

        if !self.cfg.metrics_addr.is_empty() {
            let metrics_listen = normalize_listen_addr(&self.cfg.metrics_addr);
            let metrics_listener = TcpListener::bind(&metrics_listen).await?;
            let metrics_addr = metrics_listener.local_addr()?.to_string();
            *self.metrics_bound.lock() = Some(metrics_addr.clone());
            tracing::info!(addr=%metrics_addr, "proxy metrics listening");
            let p = Arc::clone(&self);
            tokio::spawn(async move {
                let app = axum::Router::new()
                    .route(om_admin::paths::METRICS, axum::routing::get(proxy_metrics))
                    .with_state(p);
                if let Err(e) = axum::serve(metrics_listener, app).await {
                    tracing::error!(error=%e, "proxy metrics server ended");
                }
            });
        }

        let (tx, mut rx) = oneshot::channel();
        *self.stop_tx.lock() = Some(tx);

        let p = Arc::clone(&self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    acc = listener.accept() => {
                        match acc {
                            Ok((c, _)) => {
                                if p.stopping.load(Ordering::Relaxed) {
                                    drop(c);
                                    continue;
                                }
                                let _ = c.set_nodelay(true);
                                let p2 = Arc::clone(&p);
                                tokio::spawn(async move {
                                    p2.active.fetch_add(1, Ordering::Relaxed);
                                    if let Err(e) = Proxy::serve_client(Arc::clone(&p2), c).await {
                                        tracing::debug!(error=%e, "client session ended");
                                    }
                                    if p2.active.fetch_sub(1, Ordering::Relaxed) == 1 {
                                        p2.drained.notify_waiters();
                                    }
                                });
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
        });
        Ok(())
    }

    /// Stop accepting, wake the accept loop, and wait for sessions up to `shutdown_grace`.
    pub async fn stop(&self) {
        self.stopping.store(true, Ordering::Relaxed);
        if let Some(tx) = self.stop_tx.lock().take() {
            let _ = tx.send(());
        }
        if let Some(addr) = self.bound.lock().clone() {
            let _ = TcpStream::connect(addr).await;
        }
        if self.active.load(Ordering::Relaxed) == 0 {
            return;
        }
        tokio::select! {
            _ = self.drained.notified() => {}
            _ = tokio::time::sleep(self.cfg.shutdown_grace) => {
                tracing::warn!("proxy stop grace elapsed");
            }
        }
    }

    async fn dial(&self, addr: &str) -> anyhow::Result<TcpStream> {
        let s = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr)).await??;
        let _ = s.set_nodelay(true);
        Ok(s)
    }

    async fn dial_bootstrap(&self) -> anyhow::Result<(TcpStream, String)> {
        let brokers = self.roster.snapshot();
        let n = brokers.len();
        if n == 0 {
            self.metrics.upstream_error();
            return Err(anyhow::anyhow!("no brokers in roster"));
        }
        let start = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as usize)
            % n;
        let mut last = anyhow::anyhow!("no brokers");
        for i in 0..n {
            let addr = &brokers[(start + i) % n];
            match self.dial(addr).await {
                Ok(s) => return Ok((s, addr.clone())),
                Err(e) => last = e,
            }
        }
        self.metrics.upstream_error();
        Err(last)
    }

    /// Serve one client session: Connect on bootstrap, then route control/data frames.
    async fn serve_client(self: Arc<Self>, client: TcpStream) -> anyhow::Result<()> {
        let (bootstrap, boot_addr) = self.dial_bootstrap().await?;
        tracing::debug!(broker=%boot_addr, "client bootstrap");

        let (cr, cw) = client.into_split();
        let (br, bw) = bootstrap.into_split();
        let mut cr = BufReader::new(cr);

        let client_w: SharedWrite = Arc::new(Mutex::new(cw));
        let boot_w: SharedWrite = Arc::new(Mutex::new(bw));
        let mut boot_r = BufReader::new(br);

        let connect = read_raw_frame(&mut cr).await?;
        if connect.header.type_ != types::CONNECT {
            anyhow::bail!("{}", client_msg::FIRST_FRAME_MUST_BE_CONNECT);
        }
        let connect_started = Instant::now();
        let connect_body = connect.header.body.clone();
        write_locked(&boot_w, &connect.raw).await?;
        let connected = read_raw_frame(&mut boot_r).await?;
        write_locked(&client_w, &connected.raw).await?;
        self.metrics
            .observe_request(types::CONNECT, connect_started.elapsed());
        if let Some(code) = connected.header.broker_err.as_deref() {
            self.metrics.reply_error(types::CONNECTED, code);
        }
        if connected.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
            anyhow::bail!("{}", client_msg::AUTH_FAILED);
        }

        let owners: OwnerConns = Arc::new(Mutex::new(HashMap::new()));
        let maps: Arc<Mutex<SessionMaps>> = Arc::new(Mutex::new(SessionMaps::default()));
        let entry = self.client_entry_url();

        // Bootstrap reader: cache real Owner URLs; rewrite LookupResponse to Proxy entry.
        {
            let cw = Arc::clone(&client_w);
            let proxy = Arc::clone(&self);
            let entry = entry.clone();
            tokio::spawn(async move {
                let mut r = boot_r;
                while let Ok(fr) = read_raw_frame(&mut r).await {
                    if let Some(code) = fr.header.broker_err.as_deref() {
                        proxy.metrics.reply_error(&fr.header.type_, code);
                    }
                    let out = if fr.header.type_ == types::LOOKUP_RESPONSE {
                        ingest_lookup(&proxy.lookup, &fr);
                        rewrite_lookup_raw(&fr, &entry).unwrap_or_else(|_| fr.raw.clone())
                    } else {
                        fr.raw.clone()
                    };
                    if write_locked(&cw, &out).await.is_err() {
                        break;
                    }
                }
            });
        }

        let session = async {
            loop {
                let fr = read_raw_frame(&mut cr).await?;
                let op = fr.header.type_.clone();
                let started = Instant::now();
                match op.as_str() {
                    types::LOOKUP => self.handle_lookup(&fr, &boot_w, &client_w).await?,
                    types::PRODUCER => {
                        self.handle_producer(&fr, &connect_body, &client_w, &owners, &maps)
                            .await?;
                    }
                    types::SUBSCRIBE => {
                        self.handle_subscribe(&fr, &connect_body, &client_w, &owners, &maps)
                            .await?;
                    }
                    types::SEND | types::BATCH_SEND => {
                        self.route_send(
                            &fr,
                            &connect_body,
                            &client_w,
                            &boot_addr,
                            &owners,
                            &boot_w,
                            &maps,
                        )
                        .await?;
                    }
                    types::FLOW => {
                        self.route_flow(
                            &fr,
                            &connect_body,
                            &client_w,
                            &boot_addr,
                            &owners,
                            &boot_w,
                            &maps,
                        )
                        .await?;
                    }
                    types::ACK | types::ACK_CUMULATIVE | types::NACK => {
                        self.route_ack(&fr, &boot_addr, &owners, &boot_w, &maps)
                            .await?;
                    }
                    types::CLOSE_PRODUCER => {
                        self.handle_close_producer(&fr, &client_w, &owners, &maps)
                            .await?;
                    }
                    types::CLOSE_CONSUMER => {
                        self.handle_close_consumer(&fr, &client_w, &owners, &maps)
                            .await?;
                    }
                    _ => write_locked(&boot_w, &fr.raw).await?,
                }
                self.metrics.observe_request(&op, started.elapsed());
            }
        };
        let out = session.await;
        {
            let m = maps.lock().await;
            let producers = (m.logical_producers.len() + m.producers.len()) as i64;
            let consumers = (m.logical_consumers.len() + m.consumers.len()) as i64;
            self.metrics.producer_close_n(producers);
            self.metrics.consumer_close_n(consumers);
        }
        // Drop Owner TCP promptly so Exclusive consumers release before client reconnects.
        owners.lock().await.clear();
        out
    }

    /// Client Lookup: warm Owner cache on a dedicated socket; reply with **Proxy** entry only.
    ///
    /// Never forwards Lookup on the bootstrap client stream (avoids double replies).
    async fn handle_lookup(
        &self,
        fr: &RawFrame,
        _boot_w: &SharedWrite,
        client_w: &SharedWrite,
    ) -> anyhow::Result<()> {
        let topic = body_str(&fr.header.body, fields::TOPIC).unwrap_or_default();
        let entry = self.client_entry_url();
        let lookup_topic = if topic_is_physical(&topic) {
            topic.clone()
        } else {
            physical_topic_fqn(&topic, 0).unwrap_or(topic.clone())
        };
        // Best-effort warm; client always gets Proxy URL even if Owner lookup fails.
        let _ = self.lookup_owner(&lookup_topic, &None).await;
        reply_lookup(client_w, fr.header.request_id, &topic, &entry).await
    }

    /// Producer: physical topic → single Owner; logical → fan-out to N partitions.
    async fn handle_producer(
        self: &Arc<Self>,
        fr: &RawFrame,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        let topic = body_str(&fr.header.body, fields::TOPIC).unwrap_or_default();
        let client_pid = body_u64(&fr.header.body, fields::PRODUCER_ID).unwrap_or(0);

        if topic_is_physical(&topic) {
            return self
                .forward_bound(fr, connect_body, client_w, owners, maps, Binding::Producer)
                .await;
        }

        let n = self.resolve_partition_n(&topic).await;
        let mut partitions = Vec::with_capacity(n as usize);
        for i in 0..n {
            let phys = physical_topic_fqn(&topic, i)
                .ok_or_else(|| anyhow::anyhow!("bad topic {topic}"))?;
            let url = self
                .ensure_owner(&phys, connect_body, client_w, owners, maps)
                .await?;
            let upstream_id = self.alloc_owner_id();
            let mut body = fr.header.body.clone().unwrap_or_else(|| json!({}));
            if let Some(obj) = body.as_object_mut() {
                obj.insert(fields::TOPIC.to_string(), json!(phys.clone()));
                obj.insert(fields::PRODUCER_ID.to_string(), json!(upstream_id));
            }
            let req_id = self.alloc_req_id();
            let resp = self
                .owner_round_trip(owners, &url, &hdr(types::PRODUCER, req_id, Some(body)), &[])
                .await?;
            if !control_ok(&resp, types::PRODUCER_SUCCESS) {
                // Surface first failure to client.
                write_locked(client_w, &resp.raw).await?;
                return Ok(());
            }
            partitions.push(PartitionUpstream {
                physical_topic: phys,
                owner_url: url,
                upstream_id,
            });
        }

        let open_body = fr.header.body.clone().unwrap_or_else(|| json!({}));
        let lp = Arc::new(LogicalProducer {
            client_id: client_pid,
            logical_topic: topic.clone(),
            open_body,
            partitions: SyncMutex::new(partitions),
            rr: SyncMutex::new(RrState::new(STICKY_RR_MS)),
            last_expand_probe: SyncMutex::new(Instant::now()),
        });
        if client_pid != 0 {
            maps.lock().await.logical_producers.insert(client_pid, lp);
            self.metrics.producer_open();
        }

        let mut ok_body = fr.header.body.clone().unwrap_or_else(|| json!({}));
        if let Some(obj) = ok_body.as_object_mut() {
            obj.insert(fields::PRODUCER_ID.to_string(), json!(client_pid));
        }
        let mut w = client_w.lock().await;
        write_frame(
            &mut *w,
            &hdr(types::PRODUCER_SUCCESS, fr.header.request_id, Some(ok_body)),
            &[],
        )
        .await?;
        Ok(())
    }

    /// Subscribe: physical → single Owner; logical → N upstreams + ledger map for Ack.
    async fn handle_subscribe(
        self: &Arc<Self>,
        fr: &RawFrame,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        let topic = body_str(&fr.header.body, fields::TOPIC).unwrap_or_default();
        let client_cid = body_u64(&fr.header.body, fields::CONSUMER_ID).unwrap_or(0);

        if topic_is_physical(&topic) {
            return self
                .forward_bound(fr, connect_body, client_w, owners, maps, Binding::Consumer)
                .await;
        }

        let n = self.resolve_partition_n(&topic).await;
        let mut partitions = Vec::with_capacity(n as usize);
        for i in 0..n {
            let phys = physical_topic_fqn(&topic, i)
                .ok_or_else(|| anyhow::anyhow!("bad topic {topic}"))?;
            let url = self
                .ensure_owner(&phys, connect_body, client_w, owners, maps)
                .await?;
            let upstream_id = self.alloc_owner_id();
            let mut body = fr.header.body.clone().unwrap_or_else(|| json!({}));
            if let Some(obj) = body.as_object_mut() {
                obj.insert(fields::TOPIC.to_string(), json!(phys.clone()));
                obj.insert(fields::CONSUMER_ID.to_string(), json!(upstream_id));
            }
            let req_id = self.alloc_req_id();
            let resp = self
                .owner_round_trip(
                    owners,
                    &url,
                    &hdr(types::SUBSCRIBE, req_id, Some(body)),
                    &[],
                )
                .await?;
            if !control_ok(&resp, types::SUBSCRIBE_SUCCESS) {
                write_locked(client_w, &resp.raw).await?;
                return Ok(());
            }
            partitions.push(PartitionUpstream {
                physical_topic: phys,
                owner_url: url,
                upstream_id,
            });
        }

        let open_body = fr.header.body.clone().unwrap_or_else(|| json!({}));
        let lc = Arc::new(LogicalConsumer {
            client_id: client_cid,
            logical_topic: topic.clone(),
            open_body,
            partitions: SyncMutex::new(partitions),
            ledger_owner: SyncMutex::new(HashMap::new()),
            last_expand_probe: SyncMutex::new(Instant::now()),
        });
        if client_cid != 0 {
            maps.lock()
                .await
                .logical_consumers
                .insert(client_cid, Arc::clone(&lc));
            self.metrics.consumer_open();
        }

        let mut ok_body = fr.header.body.clone().unwrap_or_else(|| json!({}));
        if let Some(obj) = ok_body.as_object_mut() {
            obj.insert(fields::CONSUMER_ID.to_string(), json!(client_cid));
        }
        let mut w = client_w.lock().await;
        write_frame(
            &mut *w,
            &hdr(
                types::SUBSCRIBE_SUCCESS,
                fr.header.request_id,
                Some(ok_body),
            ),
            &[],
        )
        .await?;
        Ok(())
    }

    /// Close a logical or physical producer on every Owner upstream, then drop the session binding.
    ///
    /// Steps:
    /// 1. If `producerId` maps to a logical producer, send CloseProducer with each upstream id.
    /// 2. Else if it maps to a physical binding, forward CloseProducer to that Owner.
    /// 3. Remove the id from session maps and reply CloseProducerSuccess to the client.
    ///
    /// Missing ids are still acknowledged so close stays idempotent.
    async fn handle_close_producer(
        &self,
        fr: &RawFrame,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        let pid = body_u64(&fr.header.body, fields::PRODUCER_ID).unwrap_or(0);
        let (logical, physical_url) = {
            let mut m = maps.lock().await;
            let logical = m.logical_producers.remove(&pid);
            let physical_url = m.producers.remove(&pid);
            (logical, physical_url)
        };
        if logical.is_some() || physical_url.is_some() {
            self.metrics.producer_close_n(1);
        }
        if let Some(lp) = logical {
            let parts: Vec<(String, u64)> = lp
                .partitions
                .lock()
                .iter()
                .map(|p| (p.owner_url.clone(), p.upstream_id))
                .collect();
            for (url, upstream_id) in parts {
                let body = json!({ (fields::PRODUCER_ID): upstream_id });
                let req_id = self.alloc_req_id();
                let _ = self
                    .owner_round_trip(
                        owners,
                        &url,
                        &hdr(types::CLOSE_PRODUCER, req_id, Some(body)),
                        &[],
                    )
                    .await;
            }
        } else if let Some(url) = physical_url {
            let _ = forward_to(owners, &url, &fr.raw, &self.metrics).await;
        }
        let mut w = client_w.lock().await;
        write_frame(
            &mut *w,
            &hdr(
                types::CLOSE_PRODUCER_SUCCESS,
                fr.header.request_id,
                Some(json!({ (fields::PRODUCER_ID): pid })),
            ),
            &[],
        )
        .await?;
        Ok(())
    }

    /// Close a logical or physical consumer on every Owner upstream, then drop the session binding.
    ///
    /// Steps:
    /// 1. If `consumerId` maps to a logical consumer, send CloseConsumer with each upstream id.
    /// 2. Else if it maps to a physical binding, forward CloseConsumer to that Owner.
    /// 3. Remove the id from session maps and reply CloseConsumerSuccess to the client.
    ///
    /// Missing ids are still acknowledged so close stays idempotent.
    async fn handle_close_consumer(
        &self,
        fr: &RawFrame,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        let cid = body_u64(&fr.header.body, fields::CONSUMER_ID).unwrap_or(0);
        let (logical, physical_url) = {
            let mut m = maps.lock().await;
            let logical = m.logical_consumers.remove(&cid);
            let physical_url = m.consumers.remove(&cid);
            (logical, physical_url)
        };
        if logical.is_some() || physical_url.is_some() {
            self.metrics.consumer_close_n(1);
        }
        if let Some(lc) = logical {
            let parts: Vec<(String, u64)> = lc
                .partitions
                .lock()
                .iter()
                .map(|p| (p.owner_url.clone(), p.upstream_id))
                .collect();
            for (url, upstream_id) in parts {
                let body = json!({ (fields::CONSUMER_ID): upstream_id });
                let req_id = self.alloc_req_id();
                let _ = self
                    .owner_round_trip(
                        owners,
                        &url,
                        &hdr(types::CLOSE_CONSUMER, req_id, Some(body)),
                        &[],
                    )
                    .await;
            }
        } else if let Some(url) = physical_url {
            let _ = forward_to(owners, &url, &fr.raw, &self.metrics).await;
        }
        let mut w = client_w.lock().await;
        write_frame(
            &mut *w,
            &hdr(
                types::CLOSE_CONSUMER_SUCCESS,
                fr.header.request_id,
                Some(json!({ (fields::CONSUMER_ID): cid })),
            ),
            &[],
        )
        .await?;
        Ok(())
    }

    /// Route Send/BatchSend to the chosen partition Owner (hot-expand N first).
    async fn route_send(
        self: &Arc<Self>,
        fr: &RawFrame,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        boot_addr: &str,
        owners: &OwnerConns,
        boot_w: &SharedWrite,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        let pid = body_u64(&fr.header.body, fields::PRODUCER_ID).unwrap_or(0);
        let m = maps.lock().await;
        if let Some(lp) = m.logical_producers.get(&pid).cloned() {
            drop(m);
            // Hot-expand is ops-rare; skip Admin on the steady Send/BatchSend path.
            // Force when cache was invalidated (`part/` watch) or shows N > open upstreams.
            if self.should_expand_now(
                &lp.logical_topic,
                lp.partitions.lock().len(),
                &lp.last_expand_probe,
            ) {
                let _ = self
                    .expand_logical_producer(&lp, connect_body, client_w, owners, maps)
                    .await;
            }
            let key = send_route_key(fr);
            let (url, upstream_id) = {
                let parts = lp.partitions.lock();
                let n = parts.len().max(1);
                let idx = {
                    let mut rr = lp.rr.lock();
                    rr.choose(key.as_deref(), n)
                };
                let p = &parts[idx % parts.len()];
                (p.owner_url.clone(), p.upstream_id)
            };
            let raw = rewrite_u64_field(fr, fields::PRODUCER_ID, upstream_id)?;
            return forward_to(owners, &url, &raw, &self.metrics).await;
        }
        let url = m.route_url(m.producers.get(&pid), boot_addr);
        drop(m);
        write_to_owner_or_boot(owners, boot_w, &url, boot_addr, &fr.raw, &self.metrics).await
    }

    /// Fan-out Flow permits to every logical consumer upstream (hot-expand N first).
    ///
    /// Each partition receives the full client permit credit (not ÷N) so shards can
    /// catch up in parallel; the client window still bounds what it is willing to hold.
    async fn route_flow(
        self: &Arc<Self>,
        fr: &RawFrame,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        boot_addr: &str,
        owners: &OwnerConns,
        boot_w: &SharedWrite,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        let cid = body_u64(&fr.header.body, fields::CONSUMER_ID).unwrap_or(0);
        let m = maps.lock().await;
        if let Some(lc) = m.logical_consumers.get(&cid).cloned() {
            drop(m);
            if self.should_expand_now(
                &lc.logical_topic,
                lc.partitions.lock().len(),
                &lc.last_expand_probe,
            ) {
                let _ = self
                    .expand_logical_consumer(&lc, connect_body, client_w, owners, maps)
                    .await;
            }
            // Fan-out the same permit credit to every partition. Dividing by N makes
            // catch-up ~1/N as aggressive per shard and serializes drain behind the
            // slowest Owner; the client already bounds total in-flight via its window.
            let permits = body_u64(&fr.header.body, fields::PERMITS).unwrap_or(0);
            let parts: Vec<(String, u64)> = lc
                .partitions
                .lock()
                .iter()
                .map(|p| (p.owner_url.clone(), p.upstream_id))
                .collect();
            for (url, upstream_id) in &parts {
                let mut body = fr.header.body.clone().unwrap_or_else(|| json!({}));
                if let Some(obj) = body.as_object_mut() {
                    obj.insert(fields::PERMITS.to_string(), json!(permits));
                    obj.insert(fields::CONSUMER_ID.to_string(), json!(*upstream_id));
                }
                let raw = encode(&hdr(types::FLOW, fr.header.request_id, Some(body)), &[])?;
                forward_to(owners, url, &raw, &self.metrics).await?;
            }
            return Ok(());
        }
        let url = m.route_url(m.consumers.get(&cid), boot_addr);
        drop(m);
        write_to_owner_or_boot(owners, boot_w, &url, boot_addr, &fr.raw, &self.metrics).await
    }

    /// Route Ack / Nack by `ledgerId` → Owner learned from Message frames; else broadcast.
    ///
    /// Steps:
    /// 1. Resolve the client `consumerId`.
    /// 2. Logical consumer: extract ledger ids from top-level `ledgerId`, `cumulative`,
    ///    and `individual[]`; rewrite the upstream consumer id; split mixed individual
    ///    acks by owner when ledgers map to different partitions.
    /// 3. Physical consumer: forward to the bound Owner (or bootstrap).
    ///
    /// Unknown ledgers broadcast the frame to every logical partition so N=1 still works
    /// before the Message mirror fills `ledger_owner`.
    async fn route_ack(
        &self,
        fr: &RawFrame,
        boot_addr: &str,
        owners: &OwnerConns,
        boot_w: &SharedWrite,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        let cid = body_u64(&fr.header.body, fields::CONSUMER_ID).unwrap_or(0);
        let m = maps.lock().await;
        if let Some(lc) = m.logical_consumers.get(&cid).cloned() {
            drop(m);
            return self.route_logical_ack(fr, &lc, owners).await;
        }
        let url = m.route_url(m.consumers.get(&cid), boot_addr);
        drop(m);
        write_to_owner_or_boot(owners, boot_w, &url, boot_addr, &fr.raw, &self.metrics).await
    }

    /// Purpose: Forward one logical Ack/Nack to the Owner(s) that delivered the ledger(s).
    ///
    /// Steps:
    /// 1. When `individual[]` is non-empty, route `cumulative` (if any) by its ledger, then
    ///    group individual entries by `ledgerId` and forward each group to that owner.
    /// 2. Otherwise take top-level `ledgerId` or `cumulative.ledgerId`.
    /// 3. Mapped ledger → one Owner with rewritten `consumerId`; unmapped → broadcast.
    async fn route_logical_ack(
        &self,
        fr: &RawFrame,
        lc: &LogicalConsumer,
        owners: &OwnerConns,
    ) -> anyhow::Result<()> {
        let inds = fr
            .header
            .body
            .as_ref()
            .and_then(|b| b.get(fields::INDIVIDUAL))
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        if !inds.is_empty() {
            if let Some(cum) = fr
                .header
                .body
                .as_ref()
                .and_then(|b| b.get(fields::CUMULATIVE))
                .cloned()
            {
                let lid = cum.get(fields::LEDGER_ID).and_then(|v| v.as_u64());
                self.forward_ack_to_ledger(fr, lc, owners, lid, Some(&[]), true)
                    .await?;
            }
            let mut groups: HashMap<Option<u64>, Vec<Value>> = HashMap::new();
            for ind in inds {
                let lid = ind.get(fields::LEDGER_ID).and_then(|v| v.as_u64());
                groups.entry(lid).or_default().push(ind);
            }
            for (lid, entries) in groups {
                self.forward_ack_to_ledger(fr, lc, owners, lid, Some(&entries), false)
                    .await?;
            }
            return Ok(());
        }
        let ledger = ack_route_ledger(&fr.header.body);
        self.forward_ack_to_ledger(fr, lc, owners, ledger, None, true)
            .await
    }

    /// Purpose: Send one rewritten Ack/Nack to the Owner of `lid`, or broadcast when unmapped.
    ///
    /// Steps:
    /// 1. Look up `ledger_owner[lid]` when `lid` is present.
    /// 2. On hit, rewrite `consumerId` (and optional individual/cumulative subset) and forward.
    /// 3. On miss, rewrite per partition upstream and forward to every Owner; ignore per-Owner
    ///    write errors so one dead upstream does not fail the client session.
    async fn forward_ack_to_ledger(
        &self,
        fr: &RawFrame,
        lc: &LogicalConsumer,
        owners: &OwnerConns,
        lid: Option<u64>,
        individual: Option<&[Value]>,
        keep_cumulative: bool,
    ) -> anyhow::Result<()> {
        let mapped = lid.and_then(|id| lc.ledger_owner.lock().get(&id).cloned());
        if let Some((url, upstream_id)) = mapped {
            let raw = rewrite_ack_route(fr, upstream_id, individual, keep_cumulative)?;
            return forward_to(owners, &url, &raw, &self.metrics).await;
        }
        let parts: Vec<(String, u64)> = lc
            .partitions
            .lock()
            .iter()
            .map(|p| (p.owner_url.clone(), p.upstream_id))
            .collect();
        for (url, upstream_id) in parts {
            let raw = rewrite_ack_route(fr, upstream_id, individual, keep_cumulative)?;
            let _ = forward_to(owners, &url, &raw, &self.metrics).await;
        }
        Ok(())
    }

    /// Admin GET partitions for logical topic (cached briefly; default 1 on failure).
    async fn resolve_partition_n(&self, logical: &str) -> i32 {
        if let Some((n, at)) = self.partition_n.lock().get(logical).cloned() {
            if at.elapsed() < PARTITION_N_REFRESH {
                return n;
            }
        }
        let probes = self.roster.snapshot();
        let n = match fetch_partition_count(
            &self.http,
            &probes,
            self.cfg.admin_port,
            &self.cfg.auth_token,
            logical,
        )
        .await
        {
            Some(n) => n,
            None => {
                self.metrics.partition_probe_fail();
                1
            }
        };
        self.partition_n
            .lock()
            .insert(logical.to_string(), (n, Instant::now()));
        n
    }

    /// Drop cached partition counts (tests / force re-probe after ops scale).
    pub fn invalidate_partition_n_cache(&self) {
        self.partition_n.lock().clear();
    }

    /// Whether Send/Flow should run hot-expand now.
    ///
    /// Steps:
    /// 1. If partition-N cache missing (invalidated) or cached N > open upstreams → yes.
    /// 2. Else at most once per [`PARTITION_N_REFRESH`] (period fallback without watch).
    fn should_expand_now(
        &self,
        logical: &str,
        open_upstreams: usize,
        last: &SyncMutex<Instant>,
    ) -> bool {
        let force = match self.partition_n.lock().get(logical) {
            None => true,
            Some((n, _)) if (*n as usize) > open_upstreams => true,
            _ => false,
        };
        if force {
            *last.lock() = Instant::now();
            return true;
        }
        should_probe_expand(last)
    }

    /// Open new Owner upstreams when Admin N has grown (design/14 §3.1 add-partition).
    ///
    /// Steps:
    /// 1. Probe current N (TTL cache).
    /// 2. If N ≤ current upstream count, return.
    /// 3. For each missing index: Lookup Owner → Producer open via round-trip → append.
    async fn expand_logical_producer(
        self: &Arc<Self>,
        lp: &LogicalProducer,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        let want = self.resolve_partition_n(&lp.logical_topic).await as usize;
        loop {
            let i = {
                let parts = lp.partitions.lock();
                if parts.len() >= want {
                    return Ok(());
                }
                parts.len()
            };
            let phys = physical_topic_fqn(&lp.logical_topic, i as i32)
                .ok_or_else(|| anyhow::anyhow!("bad topic {}", lp.logical_topic))?;
            let url = self
                .ensure_owner(&phys, connect_body, client_w, owners, maps)
                .await?;
            let upstream_id = self.alloc_owner_id();
            let mut body = lp.open_body.clone();
            if let Some(obj) = body.as_object_mut() {
                obj.insert(fields::TOPIC.to_string(), json!(phys.clone()));
                obj.insert(fields::PRODUCER_ID.to_string(), json!(upstream_id));
            }
            let req_id = self.alloc_req_id();
            let resp = self
                .owner_round_trip(owners, &url, &hdr(types::PRODUCER, req_id, Some(body)), &[])
                .await?;
            if !control_ok(&resp, types::PRODUCER_SUCCESS) {
                tracing::warn!(
                    topic=%phys,
                    got=%resp.header.type_,
                    broker_err=?resp.header.broker_err,
                    "hot-expand producer open failed"
                );
                return Ok(());
            }
            {
                let mut parts = lp.partitions.lock();
                if parts.len() == i {
                    parts.push(PartitionUpstream {
                        physical_topic: phys,
                        owner_url: url,
                        upstream_id,
                    });
                    tracing::info!(
                        logical=%lp.logical_topic,
                        partition=i,
                        "proxy hot-expanded producer upstream"
                    );
                }
            }
        }
    }

    /// Open new Subscribe upstreams when Admin N has grown.
    async fn expand_logical_consumer(
        self: &Arc<Self>,
        lc: &LogicalConsumer,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        let want = self.resolve_partition_n(&lc.logical_topic).await as usize;
        loop {
            let i = {
                let parts = lc.partitions.lock();
                if parts.len() >= want {
                    return Ok(());
                }
                parts.len()
            };
            let phys = physical_topic_fqn(&lc.logical_topic, i as i32)
                .ok_or_else(|| anyhow::anyhow!("bad topic {}", lc.logical_topic))?;
            let url = self
                .ensure_owner(&phys, connect_body, client_w, owners, maps)
                .await?;
            let upstream_id = self.alloc_owner_id();
            let mut body = lc.open_body.clone();
            if let Some(obj) = body.as_object_mut() {
                obj.insert(fields::TOPIC.to_string(), json!(phys.clone()));
                obj.insert(fields::CONSUMER_ID.to_string(), json!(upstream_id));
            }
            let req_id = self.alloc_req_id();
            let resp = self
                .owner_round_trip(
                    owners,
                    &url,
                    &hdr(types::SUBSCRIBE, req_id, Some(body)),
                    &[],
                )
                .await?;
            if !control_ok(&resp, types::SUBSCRIBE_SUCCESS) {
                tracing::warn!(
                    topic=%phys,
                    got=%resp.header.type_,
                    broker_err=?resp.header.broker_err,
                    "hot-expand subscribe open failed"
                );
                return Ok(());
            }
            {
                let mut parts = lc.partitions.lock();
                if parts.len() == i {
                    parts.push(PartitionUpstream {
                        physical_topic: phys,
                        owner_url: url,
                        upstream_id,
                    });
                    tracing::info!(
                        logical=%lc.logical_topic,
                        partition=i,
                        "proxy hot-expanded consumer upstream"
                    );
                }
            }
        }
    }

    /// Ensure Owner, bind ids, forward raw (physical / single-owner path).
    async fn forward_bound(
        self: &Arc<Self>,
        fr: &RawFrame,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
        binding: Binding,
    ) -> anyhow::Result<()> {
        let topic = body_str(&fr.header.body, fields::TOPIC).unwrap_or_default();
        let url = self
            .ensure_owner(&topic, connect_body, client_w, owners, maps)
            .await?;
        {
            let mut m = maps.lock().await;
            match binding {
                Binding::Producer => {
                    m.bind_topic(
                        topic,
                        url.clone(),
                        body_u64(&fr.header.body, fields::PRODUCER_ID),
                        None,
                    );
                }
                Binding::Consumer => {
                    m.bind_topic(
                        topic,
                        url.clone(),
                        None,
                        body_u64(&fr.header.body, fields::CONSUMER_ID),
                    );
                }
            }
        }
        forward_to(owners, &url, &fr.raw, &self.metrics).await
    }

    async fn ensure_owner(
        self: &Arc<Self>,
        topic: &str,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<String> {
        if let Some(url) = maps.lock().await.topics.get(topic).cloned() {
            if owners.lock().await.contains_key(&url) {
                return Ok(url);
            }
        }
        let url = self.lookup_owner(topic, connect_body).await?;
        self.open_owner_if_needed(&url, connect_body, client_w, owners, maps)
            .await?;
        maps.lock()
            .await
            .topics
            .insert(topic.to_string(), url.clone());
        Ok(url)
    }

    async fn lookup_owner(
        &self,
        topic: &str,
        connect_body: &Option<Value>,
    ) -> anyhow::Result<String> {
        if let Some(url) = self.lookup.get(topic) {
            self.metrics.lookup_hit();
            return Ok(url);
        }

        match self.lookup.begin_inflight(topic) {
            Ok(_) => {
                self.metrics.lookup_refresh();
                let started = Instant::now();
                let result = self.fetch_owner(topic, connect_body).await;
                self.metrics.observe_lookup(started.elapsed());
                self.lookup.finish_inflight(topic);
                if result.is_err() {
                    self.metrics.lookup_fail();
                }
                result
            }
            Err(waiter) => {
                let deadline = Instant::now() + Duration::from_secs(3);
                loop {
                    if let Some(url) = self.lookup.get(topic) {
                        return Ok(url);
                    }
                    if Instant::now() >= deadline {
                        self.metrics.lookup_fail();
                        anyhow::bail!("lookup wait timeout for {topic}");
                    }
                    tokio::select! {
                        _ = waiter.notified() => {}
                        _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                    }
                }
            }
        }
    }

    async fn fetch_owner(
        &self,
        topic: &str,
        connect_body: &Option<Value>,
    ) -> anyhow::Result<String> {
        let (stream, _) = self.dial_bootstrap().await?;
        let (r, mut w) = stream.into_split();
        let mut r = BufReader::new(r);
        write_frame(
            &mut w,
            &hdr(
                types::CONNECT,
                1,
                Some(connect_body.clone().unwrap_or_else(|| {
                    json!({
                        (fields::PROTOCOL_VERSION): 1,
                        (fields::CLIENT_VERSION): client_version::LOOKUP,
                    })
                })),
            ),
            &[],
        )
        .await?;
        let _ = read_raw_frame(&mut r).await?;
        write_frame(
            &mut w,
            &hdr(types::LOOKUP, 2, Some(json!({ (fields::TOPIC): topic }))),
            &[],
        )
        .await?;
        let fr = read_raw_frame(&mut r).await?;
        if fr.header.type_ != types::LOOKUP_RESPONSE {
            anyhow::bail!("expected LookupResponse, got {}", fr.header.type_);
        }
        ingest_lookup(&self.lookup, &fr);
        self.lookup
            .get(topic)
            .ok_or_else(|| anyhow::anyhow!("lookup returned empty brokerUrl for {topic}"))
    }

    /// Open Owner connection; reader intercepts pending request_ids, tracks Message ledgers.
    async fn open_owner_if_needed(
        self: &Arc<Self>,
        url: &str,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        if owners.lock().await.contains_key(url) {
            return Ok(());
        }
        let stream = self.dial(url).await.map_err(|e| {
            self.metrics.upstream_error();
            e
        })?;
        let (r, w) = stream.into_split();
        let write = Arc::new(Mutex::new(w));
        let pending: Arc<SyncMutex<HashMap<u64, oneshot::Sender<RawFrame>>>> =
            Arc::new(SyncMutex::new(HashMap::new()));
        let mut r = BufReader::new(r);
        {
            let mut wg = write.lock().await;
            write_frame(
                &mut *wg,
                &hdr(
                    types::CONNECT,
                    1,
                    Some(connect_body.clone().unwrap_or_else(|| {
                        json!({
                            (fields::PROTOCOL_VERSION): 1,
                            (fields::CLIENT_VERSION): client_version::OWNER,
                        })
                    })),
                ),
                &[],
            )
            .await?;
        }
        let connected = read_raw_frame(&mut r).await?;
        if connected.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
            anyhow::bail!("{}", client_msg::OWNER_AUTH_FAILED);
        }

        let cw = Arc::clone(client_w);
        let url_owned = url.to_string();
        let owners_c = Arc::clone(owners);
        let maps_c = Arc::clone(maps);
        let proxy = Arc::clone(self);
        let pending_c = Arc::clone(&pending);
        tokio::spawn(async move {
            let mut r = r;
            while let Ok(fr) = read_raw_frame(&mut r).await {
                if let Some(code) = fr.header.broker_err.as_deref() {
                    proxy.metrics.reply_error(&fr.header.type_, code);
                }
                // Deliver to control waiter without mirroring to client.
                if let Some(tx) = pending_c.lock().remove(&fr.header.request_id) {
                    let _ = tx.send(fr);
                    continue;
                }
                match fr.header.type_.as_str() {
                    types::PRODUCER_SUCCESS => {
                        if let Some(pid) = body_u64(&fr.header.body, fields::PRODUCER_ID) {
                            maps_c.lock().await.producers.insert(pid, url_owned.clone());
                            proxy.metrics.producer_open();
                        }
                    }
                    types::SUBSCRIBE_SUCCESS => {
                        if let Some(cid) = body_u64(&fr.header.body, fields::CONSUMER_ID) {
                            maps_c.lock().await.consumers.insert(cid, url_owned.clone());
                            proxy.metrics.consumer_open();
                        }
                    }
                    types::MESSAGE => {
                        let upstream_cid =
                            body_u64(&fr.header.body, fields::CONSUMER_ID).unwrap_or(0);
                        let lid = body_u64(&fr.header.body, fields::LEDGER_ID);
                        let m = maps_c.lock().await;
                        let mut client_cid = None;
                        for lc in m.logical_consumers.values() {
                            let hit = lc
                                .partitions
                                .lock()
                                .iter()
                                .any(|p| p.upstream_id == upstream_cid);
                            if hit {
                                if let Some(lid) = lid {
                                    lc.ledger_owner
                                        .lock()
                                        .insert(lid, (url_owned.clone(), upstream_cid));
                                }
                                client_cid = Some(lc.client_id);
                                break;
                            }
                        }
                        drop(m);
                        let out = if let Some(cid) = client_cid.filter(|&id| id != 0) {
                            rewrite_u64_field(&fr, fields::CONSUMER_ID, cid)
                                .unwrap_or_else(|_| fr.raw.clone())
                        } else {
                            fr.raw.clone()
                        };
                        if write_locked(&cw, &out).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    types::SEND_RECEIPT => {
                        let upstream_pid =
                            body_u64(&fr.header.body, fields::PRODUCER_ID).unwrap_or(0);
                        let m = maps_c.lock().await;
                        let mut client_pid = None;
                        for lp in m.logical_producers.values() {
                            if lp
                                .partitions
                                .lock()
                                .iter()
                                .any(|p| p.upstream_id == upstream_pid)
                            {
                                client_pid = Some(lp.client_id);
                                break;
                            }
                        }
                        drop(m);
                        let out = if let Some(pid) = client_pid.filter(|&id| id != 0) {
                            rewrite_u64_field(&fr, fields::PRODUCER_ID, pid)
                                .unwrap_or_else(|_| fr.raw.clone())
                        } else {
                            fr.raw.clone()
                        };
                        if write_locked(&cw, &out).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    // Fire-and-forget Ack (request_id 0) has no client waiter; drop twin frames.
                    types::ACK_RESPONSE if fr.header.request_id == 0 => continue,
                    _ => {}
                }
                if is_not_owner(&fr) {
                    proxy.lookup.invalidate_url(&url_owned);
                    maps_c.lock().await.clear_url(&url_owned);
                    owners_c.lock().await.remove(&url_owned);
                }
                if write_locked(&cw, &fr.raw).await.is_err() {
                    break;
                }
            }
            owners_c.lock().await.remove(&url_owned);
            proxy.metrics.owner_close_n(1);
        });

        owners
            .lock()
            .await
            .insert(url.to_string(), OwnerConn { write, pending });
        self.metrics.owner_open();
        Ok(())
    }

    /// Send a control frame on an Owner connection and wait for the matching response.
    async fn owner_round_trip(
        &self,
        owners: &OwnerConns,
        url: &str,
        header: &Header,
        payload: &[u8],
    ) -> anyhow::Result<RawFrame> {
        let (write, pending) = {
            let g = owners.lock().await;
            let oc = g.get(url).ok_or_else(|| {
                self.metrics.upstream_error();
                anyhow::anyhow!("missing owner conn {url}")
            })?;
            (Arc::clone(&oc.write), Arc::clone(&oc.pending))
        };
        let (tx, rx) = oneshot::channel();
        pending.lock().insert(header.request_id, tx);
        {
            let mut w = write.lock().await;
            write_frame(&mut *w, header, payload).await?;
        }
        match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(fr)) => Ok(fr),
            Ok(Err(_)) => {
                self.metrics.upstream_error();
                Err(anyhow::anyhow!("owner round-trip canceled"))
            }
            Err(_) => {
                pending.lock().remove(&header.request_id);
                self.metrics.upstream_error();
                Err(anyhow::anyhow!("owner round-trip timeout"))
            }
        }
    }
}

enum Binding {
    Producer,
    Consumer,
}

async fn write_locked(w: &SharedWrite, raw: &[u8]) -> anyhow::Result<()> {
    let mut wg = w.lock().await;
    write_raw(&mut *wg, raw).await?;
    Ok(())
}

async fn write_to_owner_or_boot(
    owners: &OwnerConns,
    boot_w: &SharedWrite,
    url: &str,
    _boot_addr: &str,
    raw: &[u8],
    metrics: &ProxyMetrics,
) -> anyhow::Result<()> {
    let started = Instant::now();
    let out = if let Some(oc) = owners.lock().await.get(url) {
        write_locked(&oc.write, raw).await
    } else {
        write_locked(boot_w, raw).await
    };
    metrics.observe_forward(started.elapsed());
    if out.is_err() {
        metrics.upstream_error();
    }
    out
}

async fn forward_to(
    owners: &OwnerConns,
    url: &str,
    raw: &[u8],
    metrics: &ProxyMetrics,
) -> anyhow::Result<()> {
    let started = Instant::now();
    let w = owners
        .lock()
        .await
        .get(url)
        .map(|oc| Arc::clone(&oc.write))
        .ok_or_else(|| anyhow::anyhow!("missing owner conn {url}"))?;
    let out = write_locked(&w, raw).await;
    metrics.observe_forward(started.elapsed());
    if out.is_err() {
        metrics.upstream_error();
    }
    out
}

/// Expand `:port` to `0.0.0.0:port`.
fn normalize_listen_addr(addr: &str) -> String {
    if addr.starts_with(':') {
        format!("0.0.0.0{addr}")
    } else {
        addr.to_string()
    }
}

/// Purpose: Serve Proxy Prometheus text on the metrics HTTP listener.
async fn proxy_metrics(
    axum::extract::State(p): axum::extract::State<Arc<Proxy>>,
) -> impl axum::response::IntoResponse {
    use axum::response::IntoResponse;
    match p.metrics_text() {
        Ok(body) => (
            axum::http::StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                om_admin::TEXT_CONTENT_TYPE,
            )],
            body,
        )
            .into_response(),
        Err(e) => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

fn ingest_lookup(cache: &LookupCache, fr: &RawFrame) {
    let topic = body_str(&fr.header.body, fields::TOPIC).unwrap_or_default();
    if let Some(url) = body_str(&fr.header.body, fields::BROKER_URL) {
        if !url.is_empty() {
            cache.put(&topic, &url);
        }
    }
    cache.finish_inflight(&topic);
}

/// Re-encode LookupResponse so `brokerUrl` is the Proxy entry (never a Broker).
fn rewrite_lookup_raw(fr: &RawFrame, proxy_url: &str) -> anyhow::Result<Bytes> {
    let topic = body_str(&fr.header.body, fields::TOPIC).unwrap_or_default();
    let mut h = fr.header.clone();
    h.body = Some(json!({
        (fields::TOPIC): topic,
        (fields::BROKER_URL): proxy_url,
    }));
    Ok(Bytes::from(encode(&h, &fr.payload)?))
}

fn is_not_owner(fr: &RawFrame) -> bool {
    fr.header.broker_err.as_deref() == Some(err::NOT_OWNER)
        || body_str(&fr.header.body, fields::CODE).as_deref() == Some(err::NOT_OWNER)
}

/// Whether this Send/Flow should run a hot-expand N probe (at most once per TTL).
fn should_probe_expand(last: &SyncMutex<Instant>) -> bool {
    let mut g = last.lock();
    if g.elapsed() < PARTITION_N_REFRESH {
        return false;
    }
    *g = Instant::now();
    true
}

/// True when control response type matches and `broker_err` is absent/OK.
fn control_ok(fr: &RawFrame, expect_type: &str) -> bool {
    if fr.header.type_ != expect_type {
        return false;
    }
    match fr.header.broker_err.as_deref() {
        None => true,
        Some("") | Some(err::OK) => true,
        Some(_) => false,
    }
}

/// Purpose: Pick the ledger used to route Ack/Nack when the body is not a mixed individual batch.
///
/// Steps:
/// 1. Prefer top-level `ledgerId` (Nack / some Ack shapes).
/// 2. Else `cumulative.ledgerId`.
/// 3. Else the first `individual[].ledgerId`.
fn ack_route_ledger(body: &Option<Value>) -> Option<u64> {
    if let Some(id) = body_u64(body, fields::LEDGER_ID) {
        return Some(id);
    }
    if let Some(id) = body.as_ref().and_then(|b| {
        b.get(fields::CUMULATIVE)
            .and_then(|c| c.get(fields::LEDGER_ID))
            .and_then(|v| v.as_u64())
    }) {
        return Some(id);
    }
    body.as_ref()
        .and_then(|b| b.get(fields::INDIVIDUAL))
        .and_then(|v| v.as_array())
        .and_then(|arr| arr.first())
        .and_then(|ind| ind.get(fields::LEDGER_ID))
        .and_then(|v| v.as_u64())
}

/// Re-encode Ack/Nack with the upstream `consumerId`.
///
/// Steps:
/// 1. Clone the header and replace `consumerId`.
/// 2. When `individual` is `Some`, replace `individual[]` with that subset (empty drops the key).
/// 3. When `keep_cumulative` is false, drop `cumulative` so a split individual group
///    does not replay the cumulative mark on the wrong partition.
fn rewrite_ack_route(
    fr: &RawFrame,
    upstream_id: u64,
    individual: Option<&[Value]>,
    keep_cumulative: bool,
) -> anyhow::Result<Bytes> {
    let mut h = fr.header.clone();
    let mut body = h.body.clone().unwrap_or_else(|| json!({}));
    if let Some(obj) = body.as_object_mut() {
        obj.insert(fields::CONSUMER_ID.to_string(), json!(upstream_id));
        if let Some(inds) = individual {
            if inds.is_empty() {
                obj.remove(fields::INDIVIDUAL);
            } else {
                obj.insert(fields::INDIVIDUAL.to_string(), json!(inds));
            }
        }
        if !keep_cumulative {
            obj.remove(fields::CUMULATIVE);
        }
    }
    h.body = Some(body);
    Ok(Bytes::from(encode(&h, &fr.payload)?))
}

/// Re-encode a frame with one u64 body field replaced (producer/consumer id remap).
fn rewrite_u64_field(fr: &RawFrame, key: &str, id: u64) -> anyhow::Result<Bytes> {
    let mut h = fr.header.clone();
    let mut body = h.body.clone().unwrap_or_else(|| json!({}));
    if let Some(obj) = body.as_object_mut() {
        obj.insert(key.to_string(), json!(id));
    }
    h.body = Some(body);
    Ok(Bytes::from(encode(&h, &fr.payload)?))
}

async fn reply_lookup(
    client_w: &SharedWrite,
    request_id: u64,
    topic: &str,
    url: &str,
) -> anyhow::Result<()> {
    let mut w = client_w.lock().await;
    write_frame(
        &mut *w,
        &hdr(
            types::LOOKUP_RESPONSE,
            request_id,
            Some(json!({ (fields::TOPIC): topic, (fields::BROKER_URL): url })),
        ),
        &[],
    )
    .await?;
    Ok(())
}

fn hdr(type_: &str, request_id: u64, body: Option<Value>) -> Header {
    Header {
        type_: type_.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body,
    }
}

/// Routing key for Send / BatchSend: frame `partitionKey`, else a shared BatchSend item key.
///
/// Steps: Send → body `partitionKey`; BatchSend → [`batch_send_route_key`] (frame key or
/// common per-message key). Mixed / missing keys return `None` so the caller uses RR.
/// Proxy copies `orderingKey` / `properties` unchanged via [`rewrite_u64_field`].
fn send_route_key(fr: &RawFrame) -> Option<String> {
    if fr.header.type_ == types::BATCH_SEND {
        return fr
            .header
            .body
            .as_ref()
            .and_then(|b| batch_send_route_key(b, &fr.payload));
    }
    body_str(&fr.header.body, fields::PARTITION_KEY).filter(|s| !s.is_empty())
}

fn body_str(body: &Option<Value>, key: &str) -> Option<String> {
    body.as_ref()
        .and_then(|b| b.get(key))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn body_u64(body: &Option<Value>, key: &str) -> Option<u64> {
    body.as_ref()
        .and_then(|b| b.get(key))
        .and_then(|v| v.as_u64())
}
