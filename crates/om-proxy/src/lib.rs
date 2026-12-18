//! Proxy: client ingress, Lookup cache/singleflight, forward to topic Owner (design/14).
//!
//! Clients connect here instead of talking to brokers directly. The proxy:
//! - bootstraps against a hot-refreshed Broker roster (design/14 §6.1) and caches `Lookup` → Owner URLs
//! - opens per-session Owner connections after `Producer` / `Subscribe`
//! - forwards data frames as raw wire bytes (no re-encode)
//! - invalidates cache entries on `NotOwner` so clients recover after ownership moves

mod node_watch;
mod roster;

use om_wire::{
    client_msg, err, fields, read_raw_frame, types, write_frame, write_raw, Header, RawFrame,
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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
    /// Bootstrap broker seed addresses (`DEFAULT_BROKER`; runtime roster may grow).
    pub brokers: Vec<String>,
    /// Max wait for in-flight client sessions during [`Proxy::stop`].
    pub shutdown_grace: Duration,
    /// TTL for cached topic → Owner URL entries.
    pub lookup_ttl: Duration,
    /// Period for Broker roster refresh from NodeStore Admin (`0` disables).
    /// When Oxia watch is enabled, watch pings also trigger an immediate refresh.
    pub broker_refresh: Duration,
    /// Bearer token for Broker Admin (empty = no auth header).
    pub auth_token: String,
    /// Admin HTTP port derived from OM `host:6650` advertise addresses.
    pub admin_port: u16,
    /// OM Meta Oxia address for NodeStore watch (empty = period-only).
    pub oxia_addr: String,
    /// OM Meta Oxia key prefix (default `/om/`).
    pub oxia_prefix: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:6650".into(),
            brokers: vec!["127.0.0.1:6651".into()],
            shutdown_grace: Duration::from_secs(15),
            lookup_ttl: Duration::from_secs(2),
            broker_refresh: Duration::from_secs(5),
            auth_token: String::new(),
            admin_port: 8080,
            oxia_addr: String::new(),
            oxia_prefix: "/om/".into(),
        }
    }
}

/// TTL cache of topic → Owner broker URL with singleflight for concurrent lookups.
struct LookupCache {
    ttl: Duration,
    entries: SyncMutex<HashMap<String, (String, Instant)>>,
    /// Topics with an in-progress Lookup; waiters share the same [`Notify`].
    inflight: SyncMutex<HashMap<String, Arc<Notify>>>,
}

impl LookupCache {
    /// Create an empty cache with the given entry TTL.
    ///
    /// Steps: store `ttl` → initialize empty `entries` and `inflight` maps.
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: SyncMutex::new(HashMap::new()),
            inflight: SyncMutex::new(HashMap::new()),
        }
    }

    /// Return a cached Owner URL if present and not expired.
    ///
    /// Steps:
    /// 1. Lock `entries` and look up `topic`.
    /// 2. If the stamp is within TTL, clone and return the URL.
    /// 3. If expired, remove the entry and return `None`; missing → `None`.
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

    /// Insert or refresh the Owner URL for `topic`.
    ///
    /// Steps: lock `entries` → insert `(url, now)` under `topic`.
    fn put(&self, topic: &str, url: &str) {
        self.entries
            .lock()
            .insert(topic.to_string(), (url.to_string(), Instant::now()));
    }

    /// Drop all cache entries that point at `url` (e.g. after `NotOwner`).
    ///
    /// Steps: lock `entries` → `retain` only rows whose stored URL differs from `url`.
    fn invalidate_url(&self, url: &str) {
        self.entries.lock().retain(|_, (u, _)| u != url);
    }

    /// Begin singleflight for `topic`: lead (`Ok`) or join waiters (`Err`).
    ///
    /// Steps:
    /// 1. Lock `inflight` and check for an existing [`Notify`].
    /// 2. If present, return `Err(clone)` so the caller waits.
    /// 3. Otherwise insert a new `Notify` and return `Ok` (this caller leads).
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

    /// Clear the inflight marker and wake waiters after a Lookup completes.
    ///
    /// Steps: remove `topic` from `inflight` → if found, `notify_waiters`.
    fn finish_inflight(&self, topic: &str) {
        if let Some(n) = self.inflight.lock().remove(topic) {
            n.notify_waiters();
        }
    }
}

type SharedWrite = Arc<Mutex<OwnedWriteHalf>>;
type OwnerConns = Arc<Mutex<HashMap<String, SharedWrite>>>;

/// Per-client-session routing tables (producer/consumer id → Owner URL, topic → URL).
#[derive(Default)]
struct SessionMaps {
    producers: HashMap<u64, String>,
    consumers: HashMap<u64, String>,
    topics: HashMap<String, String>,
}

impl SessionMaps {
    /// Record topic ownership and optional producer/consumer id bindings.
    ///
    /// Steps:
    /// 1. If `producer_id` is non-zero, map it → `url`.
    /// 2. If `consumer_id` is non-zero, map it → `url`.
    /// 3. Always map `topic` → `url`.
    fn bind_topic(&mut self, topic: String, url: String, producer_id: Option<u64>, consumer_id: Option<u64>) {
        if let Some(pid) = producer_id.filter(|&id| id != 0) {
            self.producers.insert(pid, url.clone());
        }
        if let Some(cid) = consumer_id.filter(|&id| id != 0) {
            self.consumers.insert(cid, url.clone());
        }
        self.topics.insert(topic, url);
    }

    /// Resolve a route URL from an id binding, else any topic Owner, else bootstrap.
    ///
    /// Steps:
    /// 1. Prefer the caller-supplied `by_id` URL when present.
    /// 2. Else take any value from `topics`.
    /// 3. Else fall back to `boot_addr`.
    fn route_url(&self, by_id: Option<&String>, boot_addr: &str) -> String {
        by_id
            .cloned()
            .or_else(|| self.topics.values().next().cloned())
            .unwrap_or_else(|| boot_addr.to_string())
    }

    /// Remove all bindings that point at `url`.
    ///
    /// Steps: `retain` on `topics` / `producers` / `consumers` keeping only other URLs.
    fn clear_url(&mut self, url: &str) {
        self.topics.retain(|_, u| u != url);
        self.producers.retain(|_, u| u != url);
        self.consumers.retain(|_, u| u != url);
    }
}

/// Client-facing proxy process: accept clients, cache Lookups, forward to Owners.
pub struct Proxy {
    cfg: Config,
    stopping: Arc<AtomicBool>,
    active: AtomicUsize,
    drained: Notify,
    stop_tx: SyncMutex<Option<oneshot::Sender<()>>>,
    bound: SyncMutex<Option<String>>,
    lookup: LookupCache,
    roster: Arc<BrokerRoster>,
}

impl Proxy {
    /// Build a new proxy from `cfg` (not yet listening).
    ///
    /// Steps: copy lookup TTL → install seed [`BrokerRoster`] → zero active/stopping → wrap in `Arc`.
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
        })
    }

    /// Bound listen address after a successful [`Self::start`], if any.
    ///
    /// Steps: lock `bound` → clone the stored address string.
    pub fn listen_addr(&self) -> Option<String> {
        self.bound.lock().clone()
    }

    /// Snapshot of the live Broker bootstrap roster (design/14 §6.1).
    ///
    /// Steps: delegate to [`BrokerRoster::snapshot`].
    pub fn broker_roster(&self) -> Vec<String> {
        self.roster.snapshot()
    }

    /// Bind the listen socket and accept client connections until [`Self::stop`].
    ///
    /// Steps:
    /// 1. Bind `listen_addr` and record the local address in `bound`.
    /// 2. Spawn Broker roster refresh (design/14 §6.1) unless `broker_refresh` is zero.
    /// 3. Install a oneshot stop channel into `stop_tx`.
    /// 4. Spawn the accept loop: on stop signal exit; on accept, reject if stopping,
    ///    else spawn `serve_client` and track `active` / `drained`.
    pub async fn start(self: Arc<Self>) -> anyhow::Result<()> {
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
        );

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
    ///
    /// Steps:
    /// 1. Set `stopping` and fire the oneshot stop signal (if still present).
    /// 2. Dial the bound address once to unblock a stuck `accept`.
    /// 3. If `active == 0`, return; else wait for `drained` or grace timeout.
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

    /// Dial a broker/Owner with a short connect timeout.
    ///
    /// Steps: `connect` with 2s timeout → enable TCP_NODELAY → return stream.
    async fn dial(&self, addr: &str) -> anyhow::Result<TcpStream> {
        let s = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr)).await??;
        let _ = s.set_nodelay(true);
        Ok(s)
    }

    /// Round-robin across the live Broker roster until one accepts.
    ///
    /// Steps:
    /// 1. Snapshot [`BrokerRoster`] (seed until first successful refresh).
    /// 2. Pick a time-based start index into the snapshot.
    /// 3. Try `dial` on each address; return first success `(stream, addr)`, or last error.
    async fn dial_bootstrap(&self) -> anyhow::Result<(TcpStream, String)> {
        let brokers = self.roster.snapshot();
        let n = brokers.len();
        if n == 0 {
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
        Err(last)
    }

    /// Serve one client session: Connect on bootstrap, then route control/data frames.
    ///
    /// Steps:
    /// 1. Dial a bootstrap broker and split client + bootstrap halves.
    /// 2. Require first client frame is `Connect`; forward it and return `Connected`
    ///    (fail on `AuthFailed`).
    /// 3. Spawn a bootstrap-reader task that caches LookupResponses and mirrors to client.
    /// 4. Loop on client frames: Lookup / Producer / Subscribe / Send / Flow|Ack →
    ///    handlers; all other types passthrough to bootstrap.
    async fn serve_client(self: Arc<Self>, client: TcpStream) -> anyhow::Result<()> {
        let (bootstrap, boot_addr) = self.dial_bootstrap().await?;
        tracing::debug!(broker=%boot_addr, "client bootstrap");

        // Split the client and bootstrap streams into reader and writer halves.
        let (cr, cw) = client.into_split();
        let (br, bw) = bootstrap.into_split();
        let mut cr = BufReader::new(cr);

        // Wrap the writer halves in an Arc<Mutex<OwnedWriteHalf>> to allow concurrent access.
        let client_w: SharedWrite = Arc::new(Mutex::new(cw));
        let boot_w: SharedWrite = Arc::new(Mutex::new(bw));
        let mut boot_r = BufReader::new(br);

        // Read the first frame from the client.
        let connect = read_raw_frame(&mut cr).await?;
        // Check if the first frame is a CONNECT frame.
        if connect.header.type_ != types::CONNECT {
            anyhow::bail!("{}", client_msg::FIRST_FRAME_MUST_BE_CONNECT);
        }
        let connect_body = connect.header.body.clone();
        write_locked(&boot_w, &connect.raw).await?;
        let connected = read_raw_frame(&mut boot_r).await?;
        write_locked(&client_w, &connected.raw).await?;
        if connected.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
            anyhow::bail!("{}", client_msg::AUTH_FAILED);
        }

        let owners: OwnerConns = Arc::new(Mutex::new(HashMap::new()));
        let maps: Arc<Mutex<SessionMaps>> = Arc::new(Mutex::new(SessionMaps::default()));

        // Spawn a task to read frames from the bootstrap and write them to the client.
        {
            let cw = Arc::clone(&client_w);
            let proxy = Arc::clone(&self);
            tokio::spawn(async move {
                // Read frames from the bootstrap and write them to the client.
                let mut r = boot_r;
                while let Ok(fr) = read_raw_frame(&mut r).await {

                    // If the frame is a LOOKUP_RESPONSE, ingest it into the lookup cache.
                    if fr.header.type_ == types::LOOKUP_RESPONSE {
                        ingest_lookup(&proxy.lookup, &fr);
                    }

                    // Write the frame to the client.
                    if write_locked(&cw, &fr.raw).await.is_err() {
                        break;
                    }
                }
            });
        }

        // Loop on client frames: Lookup / Producer / Subscribe / Send / Flow|Ack → handlers; all other types passthrough to bootstrap.
        loop {
            // Read a raw frame from the client.
            let fr = read_raw_frame(&mut cr).await?;
            match fr.header.type_.as_str() {
                // Handle Lookup requests by forwarding to the bootstrap or client.
                types::LOOKUP => self.handle_lookup(&fr, &boot_w, &client_w).await?,
                // Handle Producer requests by forwarding to the appropriate Owner.
                types::PRODUCER => {

                    // Forward the Producer request to the appropriate Owner.
                    self.forward_bound(
                        &fr,
                        &connect_body,
                        &client_w,
                        &owners,
                        &maps,
                        Binding::Producer,
                    )
                    .await?;
                }

                // Handle Subscribe requests by forwarding to the appropriate Owner.
                types::SUBSCRIBE => {

                    // Forward the Subscribe request to the appropriate Owner.
                    self.forward_bound(
                        &fr,
                        &connect_body,
                        &client_w,
                        &owners,
                        &maps,
                        Binding::Consumer,
                    )
                    .await?;
                }

                // Handle Send / BatchSend by forwarding to the bound Owner.
                types::SEND | types::BATCH_SEND => {
                    let pid = body_u64(&fr.header.body, fields::PRODUCER_ID).unwrap_or(0);
                    let url = {
                        let m = maps.lock().await;
                        m.route_url(m.producers.get(&pid), &boot_addr)
                    };
                    write_to_owner_or_boot(&owners, &boot_w, &url, &boot_addr, &fr.raw).await?;
                }

                // Handle Flow/Ack/AckCumulative requests by forwarding to the appropriate Owner.
                types::FLOW | types::ACK | types::ACK_CUMULATIVE => {
                    let cid = body_u64(&fr.header.body, fields::CONSUMER_ID).unwrap_or(0);
                    let url = {
                        let m = maps.lock().await;
                        m.route_url(m.consumers.get(&cid), &boot_addr)
                    };
                    write_to_owner_or_boot(&owners, &boot_w, &url, &boot_addr, &fr.raw).await?;
                }
                _ => write_locked(&boot_w, &fr.raw).await?,
            }
        }
    }

    /// Ensure an Owner connection for the frame's topic, bind ids, then forward raw bytes.
    ///
    /// Steps:
    /// 1. `ensure_owner` for the frame topic (Lookup + open Owner conn if needed).
    /// 2. Bind producer or consumer id → Owner URL in session maps.
    /// 3. Forward the original raw frame bytes to that Owner write half.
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
            // Lock the session maps and bind the producer or consumer id to the Owner URL.
            let mut m = maps.lock().await;
            match binding {
                Binding::Producer => {
                    // Bind the producer id to the Owner URL in the session maps.
                    m.bind_topic(
                        topic,
                        url.clone(),
                        body_u64(&fr.header.body, fields::PRODUCER_ID),
                        None,
                    );
                }
                Binding::Consumer => {
                    // Bind the consumer id to the Owner URL in the session maps.
                    m.bind_topic(
                        topic,
                        url.clone(),
                        None,
                        body_u64(&fr.header.body, fields::CONSUMER_ID),
                    );
                }
            }
        }
        // Forward the raw frame to the Owner connection.
        forward_to(owners, &url, &fr.raw).await
    }

    /// Serve Lookup from cache / singleflight waiters, or forward to bootstrap.
    ///
    /// Steps:
    /// 1. If cache hit, synthesize `LookupResponse` to the client and return.
    /// 2. `begin_inflight`: leaders fall through; joiners wait then retry cache.
    /// 3. Forward the original Lookup raw frame to bootstrap (response path caches).
    async fn handle_lookup(
        &self,
        fr: &RawFrame,
        boot_w: &SharedWrite,
        client_w: &SharedWrite,
    ) -> anyhow::Result<()> {
        let topic = body_str(&fr.header.body, fields::TOPIC).unwrap_or_default();
        if let Some(url) = self.lookup.get(&topic) {
            return reply_lookup(client_w, fr.header.request_id, &topic, &url).await;
        }

        match self.lookup.begin_inflight(&topic) {
            Ok(_) => {
                // Lead: forward Lookup to bootstrap; response path finishes inflight.
            }
            Err(waiter) => {
                waiter.notified().await;
                if let Some(url) = self.lookup.get(&topic) {
                    return reply_lookup(client_w, fr.header.request_id, &topic, &url).await;
                }
            }
        }
        write_locked(boot_w, &fr.raw).await
    }

    /// Resolve topic Owner and open a session Owner connection if missing.
    ///
    /// Steps:
    /// 1. If session already maps topic → URL and the Owner conn exists, return it.
    /// 2. Otherwise `lookup_owner` (cache / singleflight / dedicated Lookup).
    /// 3. `open_owner_if_needed`, record topic → URL, return URL.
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

    /// Short-lived bootstrap path for Owner resolution (keeps client stream clean).
    ///
    /// Steps:
    /// 1. Return immediately on cache hit.
    /// 2. Leaders: `fetch_owner` then `finish_inflight`.
    /// 3. Joiners: poll cache until notified or 3s timeout.
    async fn lookup_owner(
        &self,
        topic: &str,
        connect_body: &Option<Value>,
    ) -> anyhow::Result<String> {
        if let Some(url) = self.lookup.get(topic) {
            return Ok(url);
        }

        match self.lookup.begin_inflight(topic) {
            Ok(_) => {
                let result = self.fetch_owner(topic, connect_body).await;
                self.lookup.finish_inflight(topic);
                result
            }
            Err(waiter) => {
                let deadline = Instant::now() + Duration::from_secs(3);
                loop {
                    if let Some(url) = self.lookup.get(topic) {
                        return Ok(url);
                    }
                    if Instant::now() >= deadline {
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

    /// Connect + Lookup on a dedicated bootstrap socket; cache the Owner URL.
    ///
    /// Steps:
    /// 1. Dial bootstrap and send `Connect` (reuse client auth body when present).
    /// 2. Send `Lookup` for `topic` and require `LookupResponse`.
    /// 3. `ingest_lookup` into cache → return cached `brokerUrl`.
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

    /// Open a Connect'd Owner connection and pump responses back to the client.
    ///
    /// Steps:
    /// 1. No-op if an Owner write half for `url` already exists.
    /// 2. Dial Owner, send `Connect`, fail on `AuthFailed`.
    /// 3. Spawn a reader that binds ProducerSuccess/SubscribeSuccess ids, invalidates
    ///    on `NotOwner`, and mirrors every frame to the client; insert write half.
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
        let stream = self.dial(url).await?;
        let (r, w) = stream.into_split();
        let write = Arc::new(Mutex::new(w));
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
        tokio::spawn(async move {
            let mut r = r;
            while let Ok(fr) = read_raw_frame(&mut r).await {
                match fr.header.type_.as_str() {
                    types::PRODUCER_SUCCESS => {
                        if let Some(pid) = body_u64(&fr.header.body, fields::PRODUCER_ID) {
                            maps_c.lock().await.producers.insert(pid, url_owned.clone());
                        }
                    }
                    types::SUBSCRIBE_SUCCESS => {
                        if let Some(cid) = body_u64(&fr.header.body, fields::CONSUMER_ID) {
                            maps_c.lock().await.consumers.insert(cid, url_owned.clone());
                        }
                    }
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
        });

        owners.lock().await.insert(url.to_string(), write);
        Ok(())
    }
}

/// Whether a binding frame is `Producer` or `Subscribe`.
enum Binding {
    Producer,
    Consumer,
}

/// Write raw bytes under the shared write-half mutex.
///
/// Steps: lock write half → `write_raw` → unlock.
async fn write_locked(w: &SharedWrite, raw: &[u8]) -> anyhow::Result<()> {
    let mut wg = w.lock().await;
    write_raw(&mut *wg, raw).await?;
    Ok(())
}

/// Write to the Owner connection when available; otherwise fall back to bootstrap.
///
/// Steps:
/// 1. If an Owner write half exists for `url`, write there (even when `url == boot_addr`).
///    Producer/Subscribe bind on the Owner session; bootstrap is a different TCP conn.
/// 2. Otherwise write to the bootstrap connection.
async fn write_to_owner_or_boot(
    owners: &OwnerConns,
    boot_w: &SharedWrite,
    url: &str,
    _boot_addr: &str,
    raw: &[u8],
) -> anyhow::Result<()> {
    if let Some(w) = owners.lock().await.get(url).cloned() {
        return write_locked(&w, raw).await;
    }
    write_locked(boot_w, raw).await
}

/// Forward raw bytes to a required Owner connection (error if missing).
///
/// Steps: lock owners → clone write half for `url` → `write_locked`.
async fn forward_to(owners: &OwnerConns, url: &str, raw: &[u8]) -> anyhow::Result<()> {
    let w = owners
        .lock()
        .await
        .get(url)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("missing owner conn {url}"))?;
    write_locked(&w, raw).await
}

/// Cache `brokerUrl` from a LookupResponse and finish any inflight waiters.
///
/// Steps:
/// 1. Read `topic` (and optional non-empty `brokerUrl`) from the body.
/// 2. On non-empty URL, `put` into the lookup cache.
/// 3. `finish_inflight` for the topic so singleflight waiters wake.
fn ingest_lookup(cache: &LookupCache, fr: &RawFrame) {
    let topic = body_str(&fr.header.body, fields::TOPIC).unwrap_or_default();
    if let Some(url) = body_str(&fr.header.body, fields::BROKER_URL) {
        if !url.is_empty() {
            cache.put(&topic, &url);
        }
    }
    cache.finish_inflight(&topic);
}

/// Detect `NotOwner` from header `broker_err` or body `code`.
///
/// Steps: compare `broker_err` and body `code` against [`err::NOT_OWNER`].
fn is_not_owner(fr: &RawFrame) -> bool {
    fr.header.broker_err.as_deref() == Some(err::NOT_OWNER)
        || body_str(&fr.header.body, fields::CODE).as_deref() == Some(err::NOT_OWNER)
}

/// Synthesize a cache-hit `LookupResponse` back to the client.
///
/// Steps: lock client write → emit `LookupResponse` with `topic` + `brokerUrl`.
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

/// Build a minimal wire [`Header`] (no correlation / broker_err).
///
/// Steps: fill `type_`, `request_id`, and optional JSON `body`.
fn hdr(type_: &str, request_id: u64, body: Option<Value>) -> Header {
    Header {
        type_: type_.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body,
    }
}

/// Read a string field from an optional JSON body.
///
/// Steps: get `key` → require string → clone to owned `String`.
fn body_str(body: &Option<Value>, key: &str) -> Option<String> {
    body.as_ref()
        .and_then(|b| b.get(key))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

/// Read a u64 field from an optional JSON body.
///
/// Steps: get `key` → require u64 → return value.
fn body_u64(body: &Option<Value>, key: &str) -> Option<u64> {
    body.as_ref()
        .and_then(|b| b.get(key))
        .and_then(|v| v.as_u64())
}
