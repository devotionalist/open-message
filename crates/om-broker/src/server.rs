//! Wire server and broker lifecycle: ownership lease, produce/consume, drain/stop.
//!
//! Serves OM framing on the data port, renews bundle leases, and coordinates
//! managed-ledger load with dispatcher modes. Drain stops accept, waits for
//! inflight produce, flushes cursors, then unloads owned bundles.

use crate::admin::{serve_admin, serve_metrics};
use crate::async_pool::AsyncPool;
use crate::cursor_flush::{CursorChainLookup, CursorFlusher};
use crate::dispatcher::{ConsumerState, Delivered, Dispatcher};
use crate::entry_cache::{EntryCache, SharedEntryCache};
use crate::idem_window::IdemCache;
use crate::keys::{admin, env as broker_env, fail, stats as stats_keys, status};
use crate::loadmgr::LoadManager;
use crate::managed::ManagedLedger;
use crate::metrics::{BrokerMetrics, GaugeSnapshot};
use crate::quota::{allow_scale_in, Limiter, Policy};
use crate::topic::TopicName;
use crate::topic_meters::{
    drop_meters, encode_topics_text, entries_after_mark, meters_for, rollup, MeterMap, TopicLive,
};
use crate::{derive_admin_http, BrokerDeps, Config};
use async_trait::async_trait;
use bytes::Bytes;
use om_metadata::{BrokerNode, LedgerSpan, Position, Store};
use om_ol::RemoteOl;
use om_wire::{
    batch_send_receipt_parts, defaults, encode, env as wire_env, err, fields, initial_position,
    modes, pack_stored_entry, parse_batch_send_frame, read_frame, types, unpack_batch_bytes,
    write_frame, write_raw, Frame, Header, MessageHeader, StoredMessage,
};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit};

/// Parse `not preferred:{brokerId}:{advertise}` from an ownership redirect error.
///
/// Steps: strip [`fail::NOT_PREFERRED`] prefix; split broker id and remaining addr.
fn parse_preferred_redirect(err: &anyhow::Error) -> Option<(String, String)> {
    let msg = err.to_string();
    let rest = msg.strip_prefix(&format!("{}:", fail::NOT_PREFERRED))?;
    let mut parts = rest.splitn(2, ':');
    let id = parts.next().unwrap_or("").to_string();
    let addr = parts.next().unwrap_or("").to_string();
    if id.is_empty() {
        None
    } else {
        Some((id, addr))
    }
}

/// Locally held ownership lease for one namespace bundle.
struct OwnedBundle {
    tenant: String,
    namespace: String,
    bundle_id: String,
    /// Ownership epoch required for renew / unload CAS.
    epoch: u64,
    /// Unix millis of the last successful acquire / renew (lease-risk unload).
    last_renew_ok_ms: i64,
}

/// Shared snapshot for topic `/stats` and `/internalStats`.
struct TopicIndexSnap {
    key: String,
    owner: Option<Value>,
    ledger_ids: Vec<u64>,
    open_ledger_id: Option<u64>,
    /// OL last entry id (`-1` means open with no entries yet).
    open_lac: Option<i64>,
    loaded: bool,
    ready: bool,
}

fn owned_key(tenant: &str, ns: &str, bundle_id: &str) -> String {
    format!("{tenant}/{ns}/{bundle_id}")
}

/// One subscription on a loaded topic: independent cursor + dispatcher.
struct SubscriptionRuntime {
    name: String,
    mode: String,
    disp: Arc<Dispatcher>,
}

/// Loaded topic: managed ledger + per-subscription dispatchers.
pub(crate) struct TopicRuntime {
    pub(crate) name: TopicName,
    pub(crate) ml: Arc<ManagedLedger>,
    /// Subscription name → runtime (independent cursor + dispatcher each).
    subs: Mutex<HashMap<String, Arc<SubscriptionRuntime>>>,
    bundle: String,
    epoch: u64,
    /// Last successful size/time roll (trim loop).
    pub(crate) last_roll: Mutex<std::time::Instant>,
}

impl TopicRuntime {
    /// Wake every subscription dispatcher after a successful produce.
    pub(crate) fn poke_all(&self) {
        for s in self.subs.lock().values() {
            s.disp.poke();
        }
    }

    /// Stop all subscription dispatch loops (unload / delete).
    fn stop_all(&self) {
        for s in self.subs.lock().values() {
            s.disp.stop();
        }
    }

    fn get_sub(&self, name: &str) -> Option<Arc<SubscriptionRuntime>> {
        self.subs.lock().get(name).cloned()
    }
}

/// Default per-connection Send pipeline when `OM_SEND_PIPELINE` is unset (matches [`ConnSession`]).
const DEFAULT_SEND_PIPELINE: usize = 64;
/// Assumed max concurrent producer connections for pool sizing when unset.
const DEFAULT_PRODUCE_CONN_BUDGET: usize = 16;

/// One Send handed to the bounded produce worker pool.
struct ProduceJob {
    broker: Arc<Broker>,
    write: Arc<tokio::sync::Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    topic: String,
    name: String,
    seq: u64,
    idem: bool,
    payload: Bytes,
    header: MessageHeader,
    pid: u64,
    req_id: u64,
    /// Holds a per-connection pipeline slot until the job finishes.
    _permit: OwnedSemaphorePermit,
}

/// Produce pool work unit: single Send or packed BatchSend.
enum ProduceWork {
    Single(ProduceJob),
    Batch(BatchProduceJob),
}

impl ProduceWork {
    async fn run(self) {
        match self {
            Self::Single(j) => j.run().await,
            Self::Batch(j) => j.run().await,
        }
    }
}

/// One BatchSend: N messages packed into **one** ledger entry.
struct BatchProduceJob {
    broker: Arc<Broker>,
    write: Arc<tokio::sync::Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    topic: String,
    name: String,
    idem: bool,
    /// Ordered `(sequence_id, header, payload)` triples.
    messages: Vec<(u64, MessageHeader, Bytes)>,
    pid: u64,
    req_id: u64,
    /// One pipeline permit for the single Append; dropped when the job finishes.
    _permit: OwnedSemaphorePermit,
}

impl ProduceJob {
    /// Purpose: Run produce and write SendReceipt / SendError on the connection write half.
    ///
    /// Steps:
    /// 1. Call [`Broker::produce`] with topic / producer name / sequence / payload.
    /// 2. On success: debug-log `produce_us` (`om_broker::produce_timing`), build `SendReceipt`.
    /// 3. On failure: map to wire code and `SendError`.
    /// 4. Lock the shared write half and send the header-only reply frame.
    /// 5. Drop `_permit` when the future completes so the connection can accept more Sends.
    async fn run(self) {
        let t0 = std::time::Instant::now();
        let header = match self
            .broker
            .produce_with_header(
                &self.topic,
                &self.name,
                self.seq,
                self.idem,
                &self.header,
                self.payload.clone(),
            )
            .await
        {
            Ok((lid, eid)) => {
                tracing::debug!(
                    target: "om_broker::produce_timing",
                    topic = %self.topic,
                    seq = self.seq,
                    ledger_id = lid,
                    entry_id = eid,
                    produce_us = t0.elapsed().as_micros(),
                    "produce ok"
                );
                wire_reply(
                    types::SEND_RECEIPT,
                    self.req_id,
                    None,
                    Some(json!({
                        (fields::PRODUCER_ID): self.pid,
                        (fields::SEQUENCE_ID): self.seq,
                        (fields::LEDGER_ID): lid,
                        (fields::ENTRY_ID): eid,
                    })),
                )
            }
            Err(e) => {
                let code = send_fail_code(&e);
                self.broker.metrics.wire_error(types::SEND, code);
                wire_reply(
                    types::SEND_ERROR,
                    self.req_id,
                    Some(code),
                    Some(json!({
                        (fields::PRODUCER_ID): self.pid,
                        (fields::SEQUENCE_ID): self.seq,
                        (fields::CODE): code,
                        (fields::MESSAGE): e.to_string(),
                    })),
                )
            }
        };
        let mut w = self.write.lock().await;
        let _ = write_frame(&mut *w, &header, &[]).await;
    }
}

impl BatchProduceJob {
    /// Purpose: Pack N BatchSend bodies into one ledger entry; reply once with batchIndex.
    ///
    /// Steps:
    /// 1. Call [`Broker::produce_packed`] (idempotency all-or-nothing, one Append).
    /// 2. Success → [`types::BATCH_SEND_RECEIPT`] with shared `(ledgerId, entryId)` + `batchIndex`.
    /// 3. Failure → [`types::BATCH_SEND_ERROR`] with empty `results` (whole entry failed).
    /// 4. Drop `_permit` when done.
    async fn run(self) {
        let BatchProduceJob {
            broker,
            write,
            topic,
            name,
            idem,
            messages,
            pid,
            req_id,
            _permit,
        } = self;
        let seqs: Vec<u64> = messages.iter().map(|(s, _, _)| *s).collect();
        let stored: Vec<StoredMessage> = messages
            .iter()
            .map(|(_, h, p)| StoredMessage {
                header: h.clone(),
                payload: p.clone(),
            })
            .collect();
        let (header, payload) = match broker
            .produce_packed_stored(&topic, &name, &seqs, idem, &stored)
            .await
        {
            Ok((lid, eid)) => {
                let results: Vec<Value> = seqs
                    .iter()
                    .enumerate()
                    .map(|(i, seq)| {
                        json!({
                            (fields::SEQUENCE_ID): seq,
                            (fields::LEDGER_ID): lid,
                            (fields::ENTRY_ID): eid,
                            (fields::BATCH_INDEX): i as u32,
                        })
                    })
                    .collect();
                match batch_send_receipt_parts(req_id, pid, Value::Array(results)) {
                    Ok(parts) => parts,
                    Err(e) => {
                        tracing::error!(error=%e, req_id, "BatchSendReceipt encode failed");
                        return;
                    }
                }
            }
            Err(e) => {
                let code = send_fail_code(&e);
                broker.metrics.wire_error(types::BATCH_SEND, code);
                let seq0 = seqs.first().copied().unwrap_or(0);
                (
                    wire_reply(
                        types::BATCH_SEND_ERROR,
                        req_id,
                        Some(code),
                        Some(json!({
                            (fields::PRODUCER_ID): pid,
                            (fields::SEQUENCE_ID): seq0,
                            (fields::CODE): code,
                            (fields::MESSAGE): e.to_string(),
                            (fields::RESULTS): Value::Array(vec![]),
                        })),
                    ),
                    Vec::new(),
                )
            }
        };
        let mut w = write.lock().await;
        if let Err(e) = write_frame(&mut *w, &header, &payload).await {
            tracing::warn!(error=%e, req_id, "BatchSend reply write failed");
        }
    }
}

/// Parse a positive usize env var, or `default` when missing/invalid (at least 1).
fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
        .max(1)
}

/// Purpose: Size the produce pool so workers ≥ expected in-flight (`pipeline × connections`).
///
/// Steps:
/// 1. Read `OM_SEND_PIPELINE` (default 64) and `OM_PRODUCE_CONN_BUDGET` (default 16).
/// 2. Default workers = `pipeline * conn_budget` (1024) unless `OM_PRODUCE_WORKERS` overrides.
/// 3. Default queue = `workers * 2` unless `OM_PRODUCE_QUEUE` overrides.
///
/// Stress `conc=8 × pipe=64` needs ≥512 workers; the default 1024 covers that with headroom.
fn produce_pool_sizing() -> (usize, usize) {
    let pipeline = env_usize(wire_env::SEND_PIPELINE, DEFAULT_SEND_PIPELINE);
    let conn_budget = env_usize(broker_env::PRODUCE_CONN_BUDGET, DEFAULT_PRODUCE_CONN_BUDGET);
    let workers = env_usize(
        broker_env::PRODUCE_WORKERS,
        pipeline.saturating_mul(conn_budget),
    );
    let queue = env_usize(broker_env::PRODUCE_QUEUE, workers.saturating_mul(2));
    (workers, queue)
}

/// Broker process handle: lease renew, wire serve, produce path, drain/stop.
pub struct Broker {
    pub(crate) cfg: Config,
    pub(crate) meta: Arc<Store>,
    pub(crate) ol: Arc<RemoteOl>,
    /// Serving | Draining | Stopped.
    status: Mutex<String>,
    owned: Mutex<HashMap<String, OwnedBundle>>,
    topics: Mutex<HashMap<String, Arc<TopicRuntime>>>,
    /// Per-topic load mutex so concurrent Produce/Subscribe share one [`ManagedLedger`].
    topic_loads: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Per-topic RED counters; survive unload until the topic is deleted.
    topic_meters: MeterMap,
    idem: IdemCache,
    /// Cleared on drain so new TCP accepts are dropped.
    accepting: AtomicBool,
    /// In-flight produce calls; drain waits until zero.
    inflight: AtomicI64,
    produce_ok: AtomicU64,
    produce_err: AtomicU64,
    not_owner: AtomicU64,
    idempotent_hit: AtomicU64,
    pub(crate) orphan_marked: Arc<AtomicU64>,
    pub(crate) trim_deleted: AtomicU64,
    pub(crate) ledger_rolls: AtomicU64,
    metrics: Arc<BrokerMetrics>,
    /// Latest Tokio runtime sample copied onto `/metrics`.
    runtime: Arc<om_telemetry::RuntimeSample>,
    /// Bound Prometheus listen address after start, if metrics are enabled.
    metrics_bound: Mutex<Option<String>>,
    /// Under-traffic chaos arms (design 12 / 27); no-op unless `OM_FAULT_INJECT`.
    inject: Arc<crate::inject::FaultInject>,
    stop_tx: Mutex<Option<oneshot::Sender<()>>>,
    pub(crate) quota: Arc<Limiter>,
    load: LoadManager,
    flush: Arc<CursorFlusher>,
    /// Fixed worker tasks + bounded multi-consumer queue for Send → produce.
    produce_pool: AsyncPool<ProduceWork>,
    /// Broker-wide disposable tailing cache shared by every loaded topic.
    entry_cache: SharedEntryCache,
}

impl Broker {
    /// Purpose: Construct a broker handle with empty ownership/topic maps and a live cursor flusher.
    ///
    /// Steps:
    /// 1. Wrap the injected metadata [`om_metadata::RawStore`] so every get/cas/delete/list
    ///    updates `om_meta_*` series, then create a [`CursorFlusher`] bound to that store.
    /// 2. Start the bounded produce worker pool sized to ≥ `pipeline × conn_budget`
    ///    (`OM_PRODUCE_WORKERS` / `OM_PRODUCE_QUEUE` / `OM_PRODUCE_CONN_BUDGET` / `OM_SEND_PIPELINE`).
    /// 3. Initialize status to `"Serving"`, `accepting=true`, and zero counters.
    /// 4. Install default quota limiter and load manager (density cap 100).
    /// 5. Return an `Arc` so accept/renew/admin tasks can share the same instance.
    pub fn new(cfg: Config, deps: BrokerDeps) -> Arc<Self> {
        let metrics = Arc::new(BrokerMetrics::new());
        let runtime = om_telemetry::RuntimeSample::new();
        let meta = Arc::new(Store::new(
            Arc::new(crate::meta_store::MeteredRawStore::new(
                Arc::clone(&deps.meta.raw),
                Arc::clone(&metrics),
            )),
            Arc::clone(&deps.meta.clock),
        ));
        let flush = CursorFlusher::new(Arc::clone(&meta));
        let rebalance_cooldown = cfg.rebalance_cooldown;
        let (workers, queue) = produce_pool_sizing();
        let produce_pool = AsyncPool::spawn(workers, queue, ProduceWork::run);
        deps.ol
            .configure_create_admission(cfg.min_bookies, cfg.create_ratio_pct);
        let broker = Arc::new(Self {
            cfg,
            meta,
            ol: deps.ol,
            status: Mutex::new(status::SERVING.into()),
            owned: Mutex::new(HashMap::new()),
            topics: Mutex::new(HashMap::new()),
            topic_loads: Mutex::new(HashMap::new()),
            topic_meters: Mutex::new(HashMap::new()),
            idem: IdemCache::new(),
            accepting: AtomicBool::new(true),
            inflight: AtomicI64::new(0),
            produce_ok: AtomicU64::new(0),
            produce_err: AtomicU64::new(0),
            not_owner: AtomicU64::new(0),
            idempotent_hit: AtomicU64::new(0),
            orphan_marked: Arc::new(AtomicU64::new(0)),
            trim_deleted: AtomicU64::new(0),
            ledger_rolls: AtomicU64::new(0),
            metrics,
            runtime,
            metrics_bound: Mutex::new(None),
            inject: Arc::new(crate::inject::FaultInject::from_env()),
            stop_tx: Mutex::new(None),
            quota: Arc::new(Limiter::new()),
            load: LoadManager::new(100, rebalance_cooldown),
            flush,
            produce_pool,
            entry_cache: Arc::new(EntryCache::from_env()),
        });
        broker
            .flush
            .set_chain_lookup(Arc::clone(&broker) as Arc<dyn CursorChainLookup>);
        broker
    }

    /// Shared fault-inject handle for admin debug API.
    pub fn fault_inject(&self) -> Arc<crate::inject::FaultInject> {
        Arc::clone(&self.inject)
    }

    /// Runtime configuration for this broker instance.
    ///
    /// Steps: return the borrowed [`Config`] installed at construction.
    pub fn cfg(&self) -> &Config {
        &self.cfg
    }

    /// Purpose: Build a NodeStore heartbeat value including peer Admin base.
    ///
    /// Steps:
    /// 1. Set wire `addr` from `cfg.advertise` and `status` / clock.
    /// 2. When `admin_addr` is non-empty, set `admin_http` via [`derive_admin_http`].
    fn node_record(&self, status_s: &str) -> BrokerNode {
        let admin_http = if self.cfg.admin_addr.is_empty() {
            None
        } else {
            Some(derive_admin_http(&self.cfg.advertise, &self.cfg.admin_addr))
        };
        BrokerNode {
            addr: self.cfg.advertise.clone(),
            status: status_s.into(),
            last_heartbeat_at: self.meta.clock.now_unix_milli(),
            admin_http,
            ..Default::default()
        }
    }

    /// Purpose: Bring the broker online—register the node, accept wire clients, renew leases, and optionally start admin HTTP.
    ///
    /// Steps:
    /// 1. Sync Create high-water with durable Meta ([`Self::sync_bookie_create_capacity`]).
    /// 2. Reload namespace policies into the quota cache so Create sees `MinBookies` after restart.
    /// 3. Write a Serving heartbeat into metadata (`put_node`).
    /// 4. Bind the data TCP listener on `cfg.listen_addr`.
    /// 5. Store a oneshot stop sender so [`Self::stop`] can tear down the accept loop.
    /// 6. Spawn the accept loop: while not stopped, accept connections; drop new sockets when `accepting` is false (drain); otherwise spawn [`Self::serve_conn`].
    /// 7. Spawn [`Self::renew_loop`] for node heartbeat + owned-bundle lease renewals.
    /// 8. If `admin_addr` is non-empty, spawn the HTTP admin server.
    /// 9. If `metrics_addr` is non-empty, bind and spawn the Prometheus listener on this same process.
    ///
    /// Failure: bind / `put_node` errors abort start; accept errors log and end the accept task.
    pub async fn start(self: &Arc<Self>) -> anyhow::Result<()> {
        om_telemetry::spawn_runtime_sampler(Arc::clone(&self.runtime));
        self.sync_bookie_create_capacity().await;
        self.reload_ns_policies_for_trim().await;
        self.meta
            .put_node(&self.cfg.broker_id, &self.node_record(status::SERVING))
            .await
            .map_err(|e| {
                self.metrics.meta_probe_fail();
                e
            })?;
        self.metrics.meta_probe_ok();

        let listener = TcpListener::bind(&self.cfg.listen_addr).await?;
        let local: SocketAddr = listener.local_addr()?;
        tracing::info!(%local, id=%self.cfg.broker_id, "broker listening");

        let (tx, mut rx) = oneshot::channel();
        *self.stop_tx.lock() = Some(tx);

        let b = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    acc = listener.accept() => {
                        match acc {
                            Ok((stream, _)) => {
                                if !b.accepting.load(Ordering::Relaxed) {
                                    drop(stream);
                                    continue;
                                }
                                let b2 = Arc::clone(&b);
                                tokio::spawn(async move {
                                    if let Err(e) = b2.serve_conn(stream).await {
                                        tracing::debug!(error=%e, "conn ended");
                                    }
                                });
                            }
                            Err(e) => {
                                tracing::warn!(error=%e, "accept");
                                break;
                            }
                        }
                    }
                }
            }
        });

        let b = Arc::clone(self);
        tokio::spawn(async move { b.renew_loop().await });

        let b = Arc::clone(self);
        tokio::spawn(async move { b.trim_loop().await });

        let b = Arc::clone(self);
        tokio::spawn(async move { b.orphan_reconcile_loop().await });

        if !self.cfg.admin_addr.is_empty() {
            let b = Arc::clone(self);
            let addr = self.cfg.admin_addr.clone();
            tokio::spawn(async move {
                if let Err(e) = serve_admin(b, &addr).await {
                    tracing::warn!(error=%e, "admin");
                }
            });
        }
        if !self.cfg.metrics_addr.is_empty() {
            let metrics_listen = if self.cfg.metrics_addr.starts_with(':') {
                format!("0.0.0.0{}", self.cfg.metrics_addr)
            } else {
                self.cfg.metrics_addr.clone()
            };
            let metrics_listener = TcpListener::bind(&metrics_listen).await?;
            let metrics_addr = metrics_listener.local_addr()?.to_string();
            *self.metrics_bound.lock() = Some(metrics_addr.clone());
            tracing::info!(addr=%metrics_addr, "broker metrics listening");
            let b = Arc::clone(self);
            tokio::spawn(async move {
                if let Err(e) = serve_metrics(b, metrics_listener).await {
                    tracing::warn!(error=%e, "metrics");
                }
            });
        }
        Ok(())
    }

    /// Bound Prometheus listen address after [`Self::start`], if metrics are enabled.
    pub fn metrics_listen_addr(&self) -> Option<String> {
        self.metrics_bound.lock().clone()
    }

    /// True when the process is accepting produce/consume (trim/roll only then).
    pub(crate) fn status_serving(&self) -> bool {
        self.status.lock().as_str() == status::SERVING
    }

    /// Flush coalesced acks before a trim scan so Meta marks are current.
    pub(crate) async fn flush_cursors_for_trim(&self) {
        self.flush.flush_now().await;
    }

    /// Purpose: Mirror durable namespace policies into the in-memory limiter.
    ///
    /// Steps:
    /// 1. `list_ns_policies` from metadata.
    /// 2. [`Self::set_policy`] each `(tenant, ns)` so retention and Create `MinBookies` match Meta.
    ///
    /// Failure: list errors are logged; callers continue with whatever policies are already cached.
    /// Called at broker start and on each trim scan so other Brokers pick up Admin PUT.
    pub(crate) async fn reload_ns_policies_for_trim(&self) {
        match self.meta.list_ns_policies().await {
            Ok(rows) => {
                for (tenant, ns, v) in rows {
                    self.set_policy(&tenant, &ns, crate::quota::Policy::from_meta(&v));
                }
            }
            Err(e) => tracing::warn!(error=%e, "trim reload ns policies"),
        }
    }

    /// List topic indexes for the trim scan.
    pub(crate) async fn meta_list_indexes(
        &self,
    ) -> om_metadata::Result<Vec<(String, String, String, om_metadata::LedgerIndexValue)>> {
        self.meta.list_indexes().await
    }

    /// Full scan of owner-published prepared successor ids.
    pub(crate) async fn meta_list_prepared(
        &self,
    ) -> om_metadata::Result<Vec<(String, String, String, u64)>> {
        self.meta.list_prepared_ledgers().await
    }

    /// Full OL LedgerMeta aging scan for orphan reconcile.
    pub(crate) async fn ol_list_ledger_gc_views(&self) -> anyhow::Result<Vec<om_ol::LedgerGcView>> {
        self.ol.list_ledger_gc_views().await.map_err(Into::into)
    }

    /// MarkOrphan one ledger through the OL client.
    pub(crate) async fn ol_mark_orphan(&self, ledger_id: u64) -> anyhow::Result<()> {
        self.ol.mark_orphan(ledger_id).await.map_err(Into::into)
    }

    /// Stamp `created_at_ms` on LedgerMeta when the create time is missing.
    ///
    /// Steps: [`RemoteOl::stamp_created_at_if_missing`]. Does not MarkOrphan.
    pub(crate) async fn ol_stamp_created_at_if_missing(
        &self,
        ledger_id: u64,
    ) -> anyhow::Result<u64> {
        self.ol
            .stamp_created_at_if_missing(ledger_id)
            .await
            .map_err(Into::into)
    }

    /// Bump the shared MarkOrphan counter after reconcile marks.
    pub(crate) fn bump_orphan_marked(&self, n: u64) {
        self.orphan_marked.fetch_add(n, Ordering::Relaxed);
    }

    /// Purpose: Periodically run full Index orphan reconcile while Serving.
    ///
    /// Steps:
    /// 1. Sleep `orphan_reconcile_every`.
    /// 2. Skip when status is not Serving.
    /// 3. [`crate::orphan_reconcile::reconcile_once`]; on success publish gauges.
    /// 4. Log and continue on abort (partial snapshot / meta errors).
    async fn orphan_reconcile_loop(self: Arc<Self>) {
        let every = self.cfg.orphan_reconcile_every;
        let grace = self.cfg.orphan_reconcile_grace_ms;
        loop {
            tokio::time::sleep(every).await;
            if self.status.lock().as_str() != status::SERVING {
                continue;
            }
            match crate::orphan_reconcile::reconcile_once(&self, grace).await {
                Ok(stats) => {
                    self.metrics
                        .publish_reconcile(stats.orphan_pending, stats.index_ledger_missing_ol);
                    tracing::info!(
                        marked = stats.marked,
                        pending = stats.orphan_pending,
                        missing = stats.index_ledger_missing_ol,
                        "orphan reconcile marked unreferenced ledgers"
                    );
                }
                Err(e) => tracing::warn!(error = %e, "orphan reconcile aborted"),
            }
        }
    }

    /// Purpose: Bundle id for `tn` under this broker's `NUM_BUNDLES` and mapping version.
    ///
    /// Steps: [`TopicName::bundle_id`] with config `num_bundles` and `bundle_map_version`.
    fn topic_bundle_id(&self, tn: &TopicName) -> String {
        tn.bundle_id(self.cfg.num_bundles, self.cfg.bundle_map_version)
    }

    /// True when this broker holds the ownership lease for `tn`'s bundle.
    pub(crate) fn owns_topic_bundle(&self, tn: &TopicName) -> bool {
        let bundle_id = self.topic_bundle_id(tn);
        let bk = owned_key(&tn.tenant, &tn.namespace, &bundle_id);
        self.owned.lock().contains_key(&bk)
    }

    /// Snapshot of locally loaded topic runtimes.
    pub(crate) fn loaded_topics(&self) -> Vec<Arc<TopicRuntime>> {
        self.topics.lock().values().cloned().collect()
    }

    /// Loaded runtime for `topic_key`, if present.
    pub(crate) fn topic_runtime(&self, topic_key: &str) -> Option<Arc<TopicRuntime>> {
        self.topics.lock().get(topic_key).cloned()
    }

    /// Purpose: Periodically roll OPEN ledgers and trim consumed CLOSED prefixes.
    ///
    /// Steps:
    /// 1. Tick on `cfg.trim_every`.
    /// 2. Exit when status is Stopped.
    /// 3. [`Self::sync_bookie_create_capacity`] then [`crate::trim::Broker::trim_once`] while Serving.
    async fn trim_loop(self: Arc<Self>) {
        let mut tick = tokio::time::interval(self.cfg.trim_every);
        loop {
            tick.tick().await;
            if self.status.lock().as_str() == status::STOPPED {
                break;
            }
            self.sync_bookie_create_capacity().await;
            self.tick_e1_waits().await;
            self.trim_once().await;
        }
    }

    /// Purpose: Keep Create high-water aligned with durable Meta and the live pool.
    ///
    /// Steps:
    /// 1. Read live pool high-water and writable count.
    /// 2. Load durable `meta/bookie-create`; if missing, treat stored as 0.
    /// 3. Raise the in-memory pool to the durable value so restart does not forget a larger cluster.
    /// 4. If live high-water is above durable, CAS-raise Meta.
    ///
    /// Failure: Meta errors are logged; Create continues with the in-memory high-water.
    pub(crate) async fn sync_bookie_create_capacity(&self) {
        let stats = self.ol.bookie_pool_stats();
        let stored = match self.meta.get_bookie_create_capacity().await {
            Ok(rec) => rec.value.writable_highwater as usize,
            Err(om_metadata::Error::NotFound) => 0,
            Err(e) => {
                tracing::warn!(error=%e, "bookie create highwater load failed");
                return;
            }
        };
        if stored > stats.writable_highwater {
            self.ol.raise_writable_highwater(stored);
        }
        let live = self.ol.bookie_pool_stats().writable_highwater;
        if live > stored {
            if let Err(e) = self.meta.raise_bookie_create_highwater(live as u32).await {
                tracing::warn!(error=%e, "bookie create highwater persist failed");
            }
        }
    }

    /// Purpose: Lower or set Create high-water after planned bookie scale-in.
    ///
    /// Steps:
    /// 1. Refuse `highwater` below the live writable count.
    /// 2. Persist `meta/bookie-create`.
    /// 3. Install the value on the OL pool.
    ///
    /// Failure: below live writable, or Meta CAS errors.
    pub async fn set_bookie_create_highwater(&self, highwater: u32) -> anyhow::Result<()> {
        let writable = self.ol.bookie_pool_stats().writable as u32;
        if highwater < writable {
            anyhow::bail!("{}", crate::keys::admin::HIGHWATER_BELOW_WRITABLE);
        }
        self.meta.set_bookie_create_highwater(highwater).await?;
        self.ol.set_writable_highwater(highwater as usize);
        Ok(())
    }

    /// Purpose: Keep the broker node heartbeat fresh and renew every owned-bundle lease until Stopped.
    ///
    /// Steps:
    /// 1. Tick on `cfg.renew_every`.
    /// 2. Exit when status is `"Stopped"`; continue renewing while Serving or Draining so unload can finish safely.
    /// 3. Heartbeat `put_node` with the current status string; success sets `om_meta_up=1`,
    ///    failure increments `om_meta_probe_fail_total` and sets `om_meta_up=0`.
    /// 4. Snapshot owned `(namespace, bundle_id, epoch, last_renew_ok_ms)` tuples.
    /// 5. For each, CAS-renew the lease. `CasRejected` (lost epoch / owner) unloads immediately.
    ///    Transient Meta errors keep serving until `now - last_renew_ok` reaches 2/3 of `lease_ttl`.
    ///
    /// Invariant: renew uses the epoch captured at acquire/promote; unload before the lease can expire.
    async fn renew_loop(self: Arc<Self>) {
        let mut tick = tokio::time::interval(self.cfg.renew_every);
        loop {
            tick.tick().await;
            if self.status.lock().as_str() != status::SERVING
                && self.status.lock().as_str() != status::DRAINING
            {
                // still renew while draining until unload completes
            }
            let status = self.status.lock().clone();
            if status == status::STOPPED {
                break;
            }
            if let Err(e) = self
                .meta
                .put_node(&self.cfg.broker_id, &self.node_record(&status))
                .await
            {
                tracing::warn!(error=%e, "meta heartbeat probe failed");
                self.metrics.meta_probe_fail();
            } else {
                self.metrics.meta_probe_ok();
            }
            let owned: Vec<_> = self
                .owned
                .lock()
                .values()
                .map(|o| {
                    (
                        o.tenant.clone(),
                        o.namespace.clone(),
                        o.bundle_id.clone(),
                        o.epoch,
                        o.last_renew_ok_ms,
                    )
                })
                .collect();
            let now = self.meta.clock.now_unix_milli();
            let ttl_ms = self.cfg.lease_ttl.as_millis() as i64;
            // Unload only at the lease-risk point (2/3 TTL) on transient Meta errors.
            let risk_ms = ttl_ms.saturating_mul(2) / 3;
            for (tenant, ns, bid, epoch, last_ok) in owned {
                match self
                    .meta
                    .renew(&tenant, &ns, &bid, &self.cfg.broker_id, epoch, ttl_ms)
                    .await
                {
                    Ok(_) => {
                        if let Some(o) = self.owned.lock().get_mut(&owned_key(&tenant, &ns, &bid)) {
                            o.last_renew_ok_ms = now;
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error=%e, bundle=%bid, "renew failed");
                        self.metrics.lease_renew_fail();
                        let lost = matches!(e, om_metadata::Error::CasRejected);
                        let aged = now.saturating_sub(last_ok) >= risk_ms;
                        if lost || aged {
                            let _ = self.unload_bundle(&tenant, &ns, &bid).await;
                        }
                    }
                }
            }
            if status == status::SERVING {
                self.maybe_rebalance().await;
            }
        }
    }

    /// Purpose: User-transparent stop path—reject new work, finish inflight produce, flush cursors, unload owned bundles.
    ///
    /// Steps:
    /// 1. Idempotent: return Ok if already Draining or Stopped.
    /// 2. Flip status to `"Draining"` and clear `accepting` so new TCP accepts are dropped.
    /// 3. Publish Draining heartbeat via `put_node`.
    /// 4. [`Self::wait_inflight`] until produce counters hit zero (or timeout).
    /// 5. Force [`CursorFlusher::flush_now`] so coalesced cumulative/individual acks persist before unload.
    /// 6. [`IdemCache::flush_all`] so durable producer receipts persist before unload.
    /// 7. Snapshot owned bundles and [`Self::unload_bundle`] each (errors logged, drain still returns Ok).
    pub async fn drain(&self) -> anyhow::Result<()> {
        {
            let mut st = self.status.lock();
            if st.as_str() == status::DRAINING || st.as_str() == status::STOPPED {
                return Ok(());
            }
            *st = status::DRAINING.into();
        }
        self.accepting.store(false, Ordering::Relaxed);
        let _ = self
            .meta
            .put_node(&self.cfg.broker_id, &self.node_record(status::DRAINING))
            .await;
        self.wait_inflight().await;
        self.flush.flush_now().await;
        if let Err(e) = self.idem.flush_all(&self.meta).await {
            tracing::warn!(error=%e, "idem persist flush on drain failed");
        }
        let bundles: Vec<_> = self
            .owned
            .lock()
            .values()
            .map(|o| (o.tenant.clone(), o.namespace.clone(), o.bundle_id.clone()))
            .collect();
        for (tenant, ns, bid) in bundles {
            if let Err(e) = self.unload_bundle(&tenant, &ns, &bid).await {
                tracing::warn!(error=%e, "unload");
            }
        }
        Ok(())
    }

    /// Purpose: Fully stop the broker after drain—halt cursor flush, close accept, mark node Stopped.
    ///
    /// Steps:
    /// 1. Run [`Self::drain`] (best-effort; errors ignored so stop always proceeds).
    /// 2. Stop the cursor flusher background loop.
    /// 3. Signal the accept loop via the oneshot stop sender (if still present).
    /// 4. Set local status to `"Stopped"` and publish Stopped via `put_node`.
    pub async fn stop(&self) -> anyhow::Result<()> {
        let _ = self.drain().await;
        self.flush.stop();
        if let Some(tx) = self.stop_tx.lock().take() {
            let _ = tx.send(());
        }
        *self.status.lock() = status::STOPPED.into();
        let _ = self
            .meta
            .put_node(&self.cfg.broker_id, &self.node_record(status::STOPPED))
            .await;
        Ok(())
    }

    /// Purpose: Busy-wait until inflight produce reaches zero so drain/unload can fence safely.
    ///
    /// Steps:
    /// 1. Poll `inflight` up to 2000 times (~10s at 5ms sleep).
    /// 2. Return early when the counter is zero; otherwise continue until the poll budget is exhausted.
    ///
    /// Edge: after timeout, unload still proceeds; lingering produces may fail with fenced/not-ready.
    async fn wait_inflight(&self) {
        for _ in 0..2000 {
            if self.inflight.load(Ordering::Relaxed) == 0 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// Purpose: Ensure this broker holds the ownership lease for the topic's bundle and return the epoch.
    ///
    /// Steps:
    /// 1. Reject with `"draining"` unless status is Serving (produce/load must not start during drain).
    /// 2. If `owned` already has `{namespace}/{bundle_id}`, return its epoch.
    /// 3. If Meta already has a live owner that is not this broker → `"not owner"`.
    /// 4. If unowned: least-loaded Serving broker must be self (else `"not preferred"`); then `try_acquire`.
    /// 5. On success, insert into `owned` and return the new epoch.
    /// 6. On `CasRejected`, bump `not_owner` and bail `"not owner"`; other metadata errors propagate.
    pub async fn ensure_owner(&self, tn: &TopicName) -> anyhow::Result<u64> {
        if self.status.lock().as_str() != status::SERVING {
            anyhow::bail!("{}", fail::DRAINING);
        }
        let bundle_id = self.topic_bundle_id(tn);
        let bk = owned_key(&tn.tenant, &tn.namespace, &bundle_id);
        if let Some(o) = self.owned.lock().get(&bk) {
            return Ok(o.epoch);
        }
        let now = self.meta.clock.now_unix_milli();
        match self
            .meta
            .lookup(&tn.tenant, &tn.namespace, &bundle_id)
            .await
        {
            Ok(rec)
                if !rec.broker_id.is_empty()
                    && now <= rec.lease_expire_at
                    && rec.broker_id != self.cfg.broker_id =>
            {
                self.not_owner.fetch_add(1, Ordering::Relaxed);
                self.metrics.not_owner();
                // Surface live owner so Admin clients can hop (same shape as placement redirect).
                anyhow::bail!(
                    "{}:{}:{}",
                    fail::NOT_PREFERRED,
                    rec.broker_id,
                    rec.broker_addr
                );
            }
            Ok(rec)
                if !rec.broker_id.is_empty()
                    && now <= rec.lease_expire_at
                    && rec.broker_id == self.cfg.broker_id =>
            {
                // Lease ours but not in local map (restart race) — fall through to re-acquire.
            }
            _ => {
                if let Some(pref) = self.preferred_acquire_broker().await? {
                    if pref.broker_id != self.cfg.broker_id {
                        self.not_owner.fetch_add(1, Ordering::Relaxed);
                        self.metrics.not_owner();
                        anyhow::bail!(
                            "{}:{}:{}",
                            fail::NOT_PREFERRED,
                            pref.broker_id,
                            pref.broker_addr
                        );
                    }
                }
            }
        }
        match self
            .meta
            .try_acquire(
                &tn.tenant,
                &tn.namespace,
                &bundle_id,
                &self.cfg.broker_id,
                &self.cfg.advertise,
                self.cfg.lease_ttl.as_millis() as i64,
            )
            .await
        {
            Ok((rec, _)) => {
                self.owned.lock().insert(
                    bk,
                    OwnedBundle {
                        tenant: tn.tenant.clone(),
                        namespace: tn.namespace.clone(),
                        bundle_id,
                        epoch: rec.epoch,
                        last_renew_ok_ms: self.meta.clock.now_unix_milli(),
                    },
                );
                Ok(rec.epoch)
            }
            Err(om_metadata::Error::CasRejected) => {
                self.not_owner.fetch_add(1, Ordering::Relaxed);
                self.metrics.not_owner();
                anyhow::bail!("{}", fail::NOT_OWNER)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: True when Meta already holds a ledger index for this exact topic name.
    ///
    /// Steps:
    /// 1. [`Store::get_index`] for `(tenant, ns, topic)`.
    /// 2. `Ok` → true; [`om_metadata::Error::NotFound`] → false; other errors propagate.
    ///
    /// Used when Producer / Subscribe set `requireExisting` so DLQ cannot auto-create a topic.
    /// Proxy rewrites logical names to physical partitions before this check.
    async fn topic_index_exists(&self, tn: &TopicName) -> anyhow::Result<bool> {
        match self
            .meta
            .get_index(&tn.tenant, &tn.namespace, &tn.topic)
            .await
        {
            Ok(_) => Ok(true),
            Err(om_metadata::Error::NotFound) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: Return a ready topic runtime, loading managed ledger on first use (no dispatcher yet).
    ///
    /// Steps:
    /// 1. [`Self::ensure_owner`] to obtain/confirm the bundle lease epoch.
    /// 2. If `topics` already has a ready runtime for this key, return it.
    /// 3. Take the per-topic load mutex and re-check ready so concurrent Produce/Subscribe
    ///    wait for one [`ManagedLedger::load`] instead of fencing each other's open ledger.
    /// 4. Construct [`ManagedLedger`], call `load()` (fence/recover open ledger, open successor, pre-create next).
    /// 5. Insert into `topics` with empty `subs` map; observe density; return the runtime.
    ///
    /// Subscriptions / dispatchers are created lazily via [`Self::get_or_create_subscription`].
    /// Failure: ownership or ledger load errors propagate to callers (produce / Subscribe / etc.).
    /// Invariant: at most one in-flight load per topic key on this broker.
    async fn get_or_load_topic(&self, tn: &TopicName) -> anyhow::Result<Arc<TopicRuntime>> {
        // Ensure this broker owns the topic bundle.
        let epoch = self.ensure_owner(tn).await?;
        // Resolve the topic runtime key.
        let key = tn.as_str();
        if let Some(rt) = self.topics.lock().get(&key).cloned() {
            if rt.ml.ready() {
                return Ok(rt);
            }
        }
        let load_mu = {
            let mut loads = self.topic_loads.lock();
            loads
                .entry(key.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        let _load_guard = load_mu.lock().await;
        if let Some(rt) = self.topics.lock().get(&key).cloned() {
            if rt.ml.ready() {
                return Ok(rt);
            }
        }
        let load_started = std::time::Instant::now();
        let ns_policy = self.policy(&tn.tenant, &tn.namespace);
        let quorum = ns_policy.quorum_or(self.cfg.quorum);
        let ml = Arc::new(
            ManagedLedger::new(
                &tn.tenant,
                &tn.namespace,
                &tn.topic,
                Arc::clone(&self.meta),
                Arc::clone(&self.ol),
                quorum,
                Arc::clone(&self.quota),
                Arc::clone(&self.inject),
                Arc::clone(&self.orphan_marked),
            )
            .with_e1_loss_policy(self.cfg.e1_loss)
            .with_entry_cache(Arc::clone(&self.entry_cache)),
        );
        ml.load().await?;
        let rt: Arc<TopicRuntime> = Arc::new(TopicRuntime {
            name: tn.clone(),
            ml,
            subs: Mutex::new(HashMap::new()),
            bundle: self.topic_bundle_id(tn),
            epoch,
            last_roll: Mutex::new(std::time::Instant::now()),
        });
        self.topics.lock().insert(key, Arc::clone(&rt));
        let n = self.topics.lock().len() as i32;
        self.load.observe(&self.cfg.broker_id, n);
        self.metrics.observe_load(load_started.elapsed());
        Ok(rt)
    }

    /// Purpose: Get or create a per-subscription dispatcher seeded from CursorStore.
    ///
    /// Steps:
    /// 1. If `rt.subs` already has `sub`, require matching `mode` else bail `mode mismatch`.
    /// 2. Else compute initial markDelete (Earliest = before first ledger entry; Latest = LAC).
    /// 3. [`Store::ensure_cursor`] so Meta holds the durable cursor.
    /// 4. [`Store::cas_compact_cursor`] so Shared mark advances across filled CLOSED ledgers
    ///    and legacy position lists rewrite to ranges; seed from the compacted mark.
    /// 5. `Dispatcher::new(ml, mode)`, [`Dispatcher::seed_read_head`], insert into `subs`.
    ///
    /// Returns the shared [`SubscriptionRuntime`].
    async fn get_or_create_subscription(
        &self,
        rt: &TopicRuntime,
        sub: &str,
        mode: &str,
        initial: &str,
    ) -> anyhow::Result<Arc<SubscriptionRuntime>> {
        // Look up the existing subscription runtime.
        if let Some(existing) = rt.get_sub(sub) {
            // Mode mismatch
            if existing.mode != mode {
                anyhow::bail!("{}", fail::MODE_MISMATCH);
            }
            return Ok(existing);
        }

        // Compute the initial mark-delete.
        let mark = self
            .initial_mark_delete(rt, initial)
            .await
            .unwrap_or(Position {
                ledger_id: 0,
                entry_id: -1,
            });

        // Persist the cursor if missing.
        let mark = self
            .meta
            .ensure_cursor(
                &rt.name.tenant,
                &rt.name.namespace,
                &rt.name.topic,
                sub,
                mark,
            )
            .await?;
        // Compact contiguous Shared acks (and rewrite legacy position lists) before seeding.
        let spans = self
            .ledger_spans(&rt.name.tenant, &rt.name.namespace, &rt.name.topic)
            .await;
        let mark = self
            .meta
            .cas_compact_cursor(
                &rt.name.tenant,
                &rt.name.namespace,
                &rt.name.topic,
                sub,
                &spans,
            )
            .await
            .unwrap_or(mark);
        // Create the dispatcher.
        let disp = Dispatcher::new(
            Arc::clone(&rt.ml),
            mode,
            Arc::clone(&self.metrics),
            self.cfg.ack_timeout,
        );
        disp.bind_ttl(
            &rt.name.tenant,
            &rt.name.namespace,
            &rt.name.topic,
            sub,
            Arc::clone(&self.flush),
            Arc::clone(&self.quota),
            Arc::clone(&self.meta),
        );
        // Seed the read head from the durable mark.
        disp.seed_read_head(mark);
        // Build the subscription runtime.
        let sr = Arc::new(SubscriptionRuntime {
            name: sub.into(),
            mode: mode.into(),
            disp,
        });

        // Insert the subscription runtime.
        let mut g = rt.subs.lock();
        // Race: another Subscribe may have inserted first.
        if let Some(existing) = g.get(sub) {
            if existing.mode != mode {
                anyhow::bail!("{}", fail::MODE_MISMATCH);
            }
            return Ok(Arc::clone(existing));
        }

        // Insert the subscription runtime.
        g.insert(sub.into(), Arc::clone(&sr));
        Ok(sr)
    }

    /// Compute initial markDelete for a new subscription (Earliest vs Latest).
    ///
    /// Steps:
    /// 1. Refresh the Index chain so Earliest cannot seed at a successor while a
    ///    predecessor is still on Index.
    /// 2. Earliest (default): `(first_ledger_or_0, -1)` so next read is entry 0.
    /// 3. Latest: last ledger's `last_entry_id` as mark (next read is after LAC).
    async fn initial_mark_delete(
        &self,
        rt: &TopicRuntime,
        initial: &str,
    ) -> anyhow::Result<Position> {
        let ids = rt
            .ml
            .refresh_ledger_ids()
            .await
            .unwrap_or_else(|_| rt.ml.ledger_ids_cached());
        if initial.eq_ignore_ascii_case(om_wire::initial_position::LATEST) {
            if let Some(&last_lid) = ids.last() {
                let last_e = rt.ml.last_entry_id(last_lid).await.unwrap_or(-1);
                return Ok(Position {
                    ledger_id: last_lid,
                    entry_id: last_e,
                });
            }
            return Ok(Position {
                ledger_id: 0,
                entry_id: -1,
            });
        }
        // Earliest
        Ok(Position {
            ledger_id: ids.first().copied().unwrap_or(0),
            entry_id: -1,
        })
    }

    /// Purpose: Tear down all topics in a bundle and release the ownership lease (drain / renew-fail / admin unload).
    ///
    /// Steps:
    /// 1. Remove the bundle from `owned` and collect matching topic runtimes from `topics`.
    /// 2. [`ManagedLedger::fence_local`] each topic so new appends fail fast.
    /// 3. Wait for inflight produce to settle.
    /// 4. Stop each dispatcher and [`ManagedLedger::close_for_unload`] (close OL, clear open pointer).
    /// 5. If this broker held the lease, metadata `unload` with the recorded epoch.
    ///
    /// Invariant: fence-before-wait-before-close avoids dual-writer races during ownership handoff.
    pub async fn unload_bundle(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
    ) -> anyhow::Result<()> {
        let bk = owned_key(tenant, ns, bundle_id);
        let (owned, to_close) = {
            let mut owned_map = self.owned.lock();
            let o = owned_map.remove(&bk);
            let mut topics = self.topics.lock();
            let mut to_close = Vec::new();
            let keys: Vec<_> = topics
                .iter()
                .filter(|(_, rt)| {
                    rt.bundle == bundle_id && rt.name.tenant == tenant && rt.name.namespace == ns
                })
                .map(|(k, _)| k.clone())
                .collect();
            for k in keys {
                if let Some(rt) = topics.remove(&k) {
                    to_close.push(rt);
                }
            }
            (o, to_close)
        };
        for rt in &to_close {
            rt.ml.fence_local();
        }
        self.wait_inflight().await;
        if let Err(e) = self.idem.flush_all(&self.meta).await {
            tracing::warn!(error=%e, "idem persist flush on unload failed");
        }
        for rt in &to_close {
            // Flush coalesced cursor CAS before tearing down dispatchers (design 04).
            self.flush.flush_now().await;
            rt.stop_all();
            let _ = rt.ml.close_for_unload().await;
        }
        if let Some(o) = owned {
            self.meta
                .unload(tenant, ns, bundle_id, &self.cfg.broker_id, o.epoch)
                .await?;
        }
        Ok(())
    }

    /// Purpose: Register this broker as standby for a bundle (metadata-only; no local topic load).
    ///
    /// Steps:
    /// 1. Call metadata `assign_standby` with broker id and advertise address.
    /// 2. Propagate conflict / store errors to the admin caller.
    pub async fn assign_standby(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
    ) -> anyhow::Result<()> {
        self.meta
            .assign_standby(
                tenant,
                ns,
                bundle_id,
                &self.cfg.broker_id,
                &self.cfg.advertise,
            )
            .await?;
        Ok(())
    }

    /// Purpose: Promote this standby to owner and record the new lease epoch locally.
    ///
    /// Steps:
    /// 1. Metadata `promote_standby` CAS (must already be standby; TTL refreshed).
    /// 2. Insert/replace `{ns}/{bundle_id}` in `owned` with the returned epoch.
    ///
    /// Edge: topics are not auto-loaded; the next produce/subscribe path calls [`Self::get_or_load_topic`].
    pub async fn promote_standby(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
    ) -> anyhow::Result<()> {
        let rec = self
            .meta
            .promote_standby(
                tenant,
                ns,
                bundle_id,
                &self.cfg.broker_id,
                self.cfg.lease_ttl.as_millis() as i64,
            )
            .await?;
        self.owned.lock().insert(
            owned_key(tenant, ns, bundle_id),
            OwnedBundle {
                tenant: tenant.into(),
                namespace: ns.into(),
                bundle_id: bundle_id.into(),
                epoch: rec.epoch,
                last_renew_ok_ms: self.meta.clock.now_unix_milli(),
            },
        );
        Ok(())
    }

    /// Purpose: Persist partition count for a logical topic, then load every physical partition.
    ///
    /// Steps:
    /// 1. Parse the logical base topic name.
    /// 2. CAS-write Meta `part/{tenant}/{ns}/{topic}` to `n` (clamp ≥1; refuse shrink; no-op if equal).
    /// 3. For `i` in `0..n`, [`Self::ensure_physical_topic`] on `{topic}-partition-{i}`
    ///    (local load, or Admin hop to the preferred/live owner when this broker cannot acquire).
    /// 4. Stop on the first load/ownership failure (Meta already holds `n` so peers can finish load).
    ///
    /// Failure: Meta `CasRejected` → shrink refused; ownership errors propagate after hop retries.
    /// `already_forwarded` refuses a nested hop so a peer cannot bounce the same ensure.
    pub async fn ensure_partitioned_topic(&self, base: &str, n: i32) -> anyhow::Result<()> {
        self.ensure_partitioned_topic_inner(base, n, false).await
    }

    /// Same as [`Self::ensure_partitioned_topic`] with the Admin hop-guard flag.
    pub async fn ensure_partitioned_topic_inner(
        &self,
        base: &str,
        n: i32,
        already_forwarded: bool,
    ) -> anyhow::Result<()> {
        let tn = TopicName::parse(base).map_err(|e| anyhow::anyhow!(e))?;
        let n = n.max(1);
        self.meta
            .put_partition_meta(&tn.tenant, &tn.namespace, &tn.topic, n)
            .await
            .map_err(|e| match e {
                om_metadata::Error::CasRejected => {
                    anyhow::anyhow!("{}", fail::PARTITION_SHRINK)
                }
                other => other.into(),
            })?;
        for i in 0..n {
            let leaf = om_metadata::physical_partition_leaf(&tn.topic, i);
            let fqn = format!("{}/{}/{}", tn.tenant, tn.namespace, leaf);
            self.ensure_physical_topic(&fqn, already_forwarded).await?;
        }
        Ok(())
    }

    /// Purpose: Ensure one physical `{logical}-partition-{i}` is loaded on its bundle owner.
    ///
    /// Steps:
    /// 1. Parse the FQ name; reject a non-physical leaf.
    /// 2. Try [`Self::get_or_load_topic`] locally (acquires the v2-strided bundle when preferred).
    /// 3. On `not preferred` / live-owner redirect: if `already_forwarded`, return the error;
    ///    otherwise PUT the physical topic on the peer Admin (hop guard set) and retry.
    /// 4. Retry a bounded number of times so a just-acquired peer can finish load.
    ///
    /// Failure: parse errors, hop-loop, remote Admin failure, or exhausted retries.
    pub async fn ensure_physical_topic(
        &self,
        topic: &str,
        already_forwarded: bool,
    ) -> anyhow::Result<()> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        if !om_metadata::is_physical_partition_leaf(&tn.topic) {
            anyhow::bail!("{}", fail::NOT_PHYSICAL);
        }
        const ATTEMPTS: usize = 8;
        let mut last_err = None;
        for attempt in 0..ATTEMPTS {
            match self.get_or_load_topic(&tn).await {
                Ok(_) => return Ok(()),
                Err(e) => {
                    if let Some((pref_id, _)) = parse_preferred_redirect(&e) {
                        if already_forwarded || pref_id == self.cfg.broker_id {
                            return Err(e);
                        }
                        if self.cfg.admin_addr.is_empty() {
                            return Err(e);
                        }
                        self.forward_ensure_physical(&pref_id, topic).await?;
                        return Ok(());
                    }
                    last_err = Some(e);
                    if attempt + 1 < ATTEMPTS {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow::anyhow!("{}", fail::UNAVAILABLE)))
    }

    /// Purpose: Ask `target_id` Admin to load one physical topic (design/05 create hop).
    ///
    /// Steps:
    /// 1. Resolve the peer NodeStore record and Admin base (same rules as load forward).
    /// 2. PUT `/admin/v1/topics/{physical}` with `X-OM-Load-Forwarded` and optional Bearer.
    /// 3. Map non-2xx / transport errors to anyhow with the response body.
    async fn forward_ensure_physical(&self, target_id: &str, topic: &str) -> anyhow::Result<()> {
        use crate::keys::admin;
        let rec = self.meta.get_node(target_id).await.map_err(|e| match e {
            om_metadata::Error::NotFound => {
                anyhow::anyhow!("{}: {target_id}", admin::REMOTE_UNAVAILABLE)
            }
            other => other.into(),
        })?;
        if rec.value.status != status::SERVING {
            anyhow::bail!(
                "{}: {target_id} status={}",
                admin::REMOTE_UNAVAILABLE,
                rec.value.status
            );
        }
        let base = rec
            .value
            .admin_http
            .clone()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                if rec.value.addr.is_empty() {
                    None
                } else {
                    Some(derive_admin_http(&rec.value.addr, ":8080"))
                }
            })
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "{}: {target_id} missing admin_http",
                    admin::REMOTE_UNAVAILABLE
                )
            })?;
        let url = format!("{}{}", base.trim_end_matches('/'), om_admin::topic(topic));
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()?;
        let mut req = client
            .put(&url)
            .header(admin::FORWARD_HEADER, admin::FORWARD_VALUE);
        if !self.cfg.auth_token.is_empty() {
            req = req.header(
                admin::AUTHORIZATION,
                format!("{}{}", admin::BEARER_PREFIX, self.cfg.auth_token),
            );
        }
        let resp = req.send().await.map_err(|e| {
            anyhow::anyhow!("{}: forward to {target_id}: {e}", admin::REMOTE_UNAVAILABLE)
        })?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            anyhow::bail!("remote ensure {target_id} HTTP {status}: {body}");
        }
        Ok(())
    }

    /// Purpose: Return partition metadata JSON for Admin GET (`{ "partitions": N }`).
    ///
    /// Steps:
    /// 1. Parse logical base topic.
    /// 2. `get_partition_meta`; `NotFound` → `{ "partitions": 1 }` (default single shard).
    pub async fn get_partition_meta_json(&self, base: &str) -> anyhow::Result<serde_json::Value> {
        use crate::keys::admin;
        let tn = TopicName::parse(base).map_err(|e| anyhow::anyhow!(e))?;
        let n = match self
            .meta
            .get_partition_meta(&tn.tenant, &tn.namespace, &tn.topic)
            .await
        {
            Ok(rec) => rec.value.partitions.max(1),
            Err(om_metadata::Error::NotFound) => 1,
            Err(e) => return Err(e.into()),
        };
        Ok(json!({ (admin::PARTITIONS): n }))
    }

    /// Resolve partition count for a logical base (default 1 when meta missing).
    async fn partition_count(&self, tn: &TopicName) -> anyhow::Result<i32> {
        match self
            .meta
            .get_partition_meta(&tn.tenant, &tn.namespace, &tn.topic)
            .await
        {
            Ok(rec) => Ok(rec.value.partitions.max(1)),
            Err(om_metadata::Error::NotFound) => Ok(1),
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: Mark candidate ledger ids as OL orphans when they are absent from the topic index.
    ///
    /// Steps:
    /// 1. Parse the topic and load its ledger index (treat NotFound as empty linked set).
    /// 2. For each candidate id not in `ledger_ids`, call OL `mark_orphan`.
    /// 3. Bump `orphan_marked` and return `(count, orphan_ids)`.
    pub async fn reconcile_orphans(
        &self,
        topic: &str,
        candidates: &[u64],
    ) -> anyhow::Result<(i32, Vec<u64>)> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        let linked: std::collections::HashSet<u64> = match self
            .meta
            .get_index(&tn.tenant, &tn.namespace, &tn.topic)
            .await
        {
            Ok(rec) => rec.value.ledger_ids.into_iter().collect(),
            Err(om_metadata::Error::NotFound) => std::collections::HashSet::new(),
            Err(e) => return Err(e.into()),
        };
        let mut orphans = Vec::new();
        for id in candidates {
            if linked.contains(id) {
                continue;
            }
            self.ol.mark_orphan(*id).await?;
            orphans.push(*id);
        }
        self.orphan_marked
            .fetch_add(orphans.len() as u64, Ordering::Relaxed);
        Ok((orphans.len() as i32, orphans))
    }

    /// Purpose: Decide whether scaling in to `brokers_after` still satisfies the namespace min-broker policy.
    ///
    /// Steps:
    /// 1. Load namespace policy; fill `min_brokers` from broker config when unset (0).
    /// 2. Delegate to [`allow_scale_in`].
    pub fn can_scale_in(&self, tenant: &str, ns: &str, brokers_after: i32) -> bool {
        let mut p = self.policy(tenant, ns);
        if p.min_brokers == 0 {
            p.min_brokers = self.cfg.min_brokers as i32;
        }
        allow_scale_in(&p, brokers_after)
    }

    /// Install or replace the in-memory namespace quota/backlog policy.
    ///
    /// Steps: forward to [`Limiter::set_policy`] keyed by `tenant/ns`.
    pub fn set_policy(&self, tenant: &str, ns: &str, p: Policy) {
        self.quota.set_policy(&om_metadata::ns_id(tenant, ns), p);
    }

    /// Purpose: Persist namespace policy to Meta and mirror into the memory limiter.
    ///
    /// Steps:
    /// 1. `meta.put_ns_policy` with [`Policy::to_meta`].
    /// 2. [`Self::set_policy`] so produce-path enforcement sees the update immediately.
    pub async fn put_ns_policy_durable(
        &self,
        tenant: &str,
        ns: &str,
        p: Policy,
    ) -> anyhow::Result<()> {
        p.validate_persistence().map_err(|e| anyhow::anyhow!(e))?;
        self.meta.put_ns_policy(tenant, ns, &p.to_meta()).await?;
        self.set_policy(tenant, ns, p);
        Ok(())
    }

    /// Purpose: Create/replace a tenant registry entry in Meta (design/07 M1).
    ///
    /// Steps: forward to `meta.put_tenant`.
    pub async fn put_tenant(
        &self,
        tenant: &str,
        value: om_metadata::TenantValue,
    ) -> anyhow::Result<()> {
        self.meta.put_tenant(tenant, &value).await?;
        Ok(())
    }

    /// Purpose: Delete a tenant (Pulsar `tenants delete` analogue; design/25).
    ///
    /// Without `force`: refuse when any namespace policy, topic index, or ownership
    /// remains under the tenant (`tenant still has active namespaces`).
    /// With `force`: force-delete topics, clear ownerships, delete ns policies, then tenant.
    ///
    /// Steps:
    /// 1. List ns policies / indexes / ownerships filtered by `tenant`.
    /// 2. If not force and any child exists → bail conflict tag.
    /// 3. If force: `delete_topic(..., true)` each index; unload local ownership then
    ///    `force_clear_ownership`; `delete_ns_policy` each ns.
    /// 4. `meta.delete_tenant`.
    pub async fn delete_tenant(&self, tenant: &str, force: bool) -> anyhow::Result<()> {
        use crate::keys::admin;
        let ns_list: Vec<String> = self
            .meta
            .list_ns_policies()
            .await?
            .into_iter()
            .filter(|(t, _, _)| t == tenant)
            .map(|(_, ns, _)| ns)
            .collect();
        let topics: Vec<String> = self
            .meta
            .list_indexes()
            .await?
            .into_iter()
            .filter(|(t, _, _, _)| t == tenant)
            .map(|(t, ns, name, _)| format!("{t}/{ns}/{name}"))
            .collect();
        let owns: Vec<(String, String, String)> = self
            .meta
            .list_ownerships()
            .await?
            .into_iter()
            .filter(|(t, _, _, rec)| t == tenant && !rec.broker_id.is_empty())
            .map(|(t, ns, bundle, _)| (t, ns, bundle))
            .collect();

        if !force && (!ns_list.is_empty() || !topics.is_empty() || !owns.is_empty()) {
            anyhow::bail!("{}", admin::TENANT_HAS_NAMESPACES);
        }

        if force {
            for topic in &topics {
                self.delete_topic(topic, true).await?;
            }
            for (t, ns, bundle) in &owns {
                if self.owned.lock().contains_key(&owned_key(t, ns, bundle)) {
                    let _ = self.unload_bundle(t, ns, bundle).await;
                }
                self.meta.force_clear_ownership(t, ns, bundle).await?;
            }
            for ns in &ns_list {
                self.meta.delete_ns_policy(tenant, ns).await?;
            }
        }

        self.meta.delete_tenant(tenant).await?;
        Ok(())
    }

    /// Purpose: Delete a namespace (Pulsar `namespaces delete` analogue; design/25).
    ///
    /// Without `force`: refuse when any topic index or live ownership remains
    /// (`namespace is not empty`). With `force`: force-delete topics, clear
    /// ownerships, then delete the ns policy.
    ///
    /// Steps:
    /// 1. List indexes / ownerships for `(tenant, ns)`.
    /// 2. If not force and children exist → bail conflict tag.
    /// 3. If force: `delete_topic(..., true)` each; unload local + `force_clear_ownership`.
    /// 4. `meta.delete_ns_policy` (idempotent if already missing).
    pub async fn delete_namespace(
        &self,
        tenant: &str,
        ns: &str,
        force: bool,
    ) -> anyhow::Result<()> {
        use crate::keys::admin;
        let topics: Vec<String> = self
            .meta
            .list_indexes()
            .await?
            .into_iter()
            .filter(|(t, n, _, _)| t == tenant && n == ns)
            .map(|(t, n, name, _)| format!("{t}/{n}/{name}"))
            .collect();
        let owns: Vec<String> = self
            .meta
            .list_ownerships()
            .await?
            .into_iter()
            .filter(|(t, n, _, rec)| t == tenant && n == ns && !rec.broker_id.is_empty())
            .map(|(_, _, bundle, _)| bundle)
            .collect();

        if !force && (!topics.is_empty() || !owns.is_empty()) {
            anyhow::bail!("{}", admin::NS_NOT_EMPTY);
        }

        if force {
            for topic in &topics {
                self.delete_topic(topic, true).await?;
            }
            for bundle in &owns {
                if self
                    .owned
                    .lock()
                    .contains_key(&owned_key(tenant, ns, bundle))
                {
                    let _ = self.unload_bundle(tenant, ns, bundle).await;
                }
                self.meta.force_clear_ownership(tenant, ns, bundle).await?;
            }
        }

        self.meta.delete_ns_policy(tenant, ns).await?;
        Ok(())
    }

    /// Purpose: Load a namespace bundle — local acquire, or Admin-HTTP forward to `?broker=`.
    ///
    /// Steps:
    /// 1. Reject when not Serving (`draining`).
    /// 2. If `target_broker` is set and not this id → [`Self::forward_remote_load`] (no nested hop).
    /// 3. Otherwise `try_acquire` and insert into `owned` (same as promote without standby).
    ///
    /// Edge: forward uses NodeStore `admin_http` (or derived from wire addr); loop-guarded by
    /// `X-OM-Load-Forwarded`. Dedicated LoadManager gRPC remains a later hardening.
    pub async fn load_bundle(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
        target_broker: Option<&str>,
    ) -> anyhow::Result<()> {
        self.load_bundle_inner(tenant, ns, bundle_id, target_broker, false)
            .await
    }

    /// Same as [`Self::load_bundle`], with an explicit "already forwarded" flag for loop guard.
    pub async fn load_bundle_inner(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
        target_broker: Option<&str>,
        already_forwarded: bool,
    ) -> anyhow::Result<()> {
        use crate::keys::admin;
        if self.status.lock().as_str() != status::SERVING {
            anyhow::bail!("{}", fail::DRAINING);
        }
        let remote = target_broker.filter(|t| !t.is_empty() && *t != self.cfg.broker_id.as_str());
        if let Some(t) = remote {
            if already_forwarded {
                anyhow::bail!("{}", admin::REMOTE_FORWARD_LOOP);
            }
            return self.forward_remote_load(t, tenant, ns, bundle_id).await;
        }
        let (rec, _) = self
            .meta
            .try_acquire(
                tenant,
                ns,
                bundle_id,
                &self.cfg.broker_id,
                &self.cfg.advertise,
                self.cfg.lease_ttl.as_millis() as i64,
            )
            .await
            .map_err(|e| match e {
                om_metadata::Error::CasRejected => anyhow::anyhow!("{}", fail::NOT_OWNER),
                other => other.into(),
            })?;
        self.owned.lock().insert(
            owned_key(tenant, ns, bundle_id),
            OwnedBundle {
                tenant: tenant.into(),
                namespace: ns.into(),
                bundle_id: bundle_id.into(),
                epoch: rec.epoch,
                last_renew_ok_ms: self.meta.clock.now_unix_milli(),
            },
        );
        Ok(())
    }

    /// Purpose: POST local-style `/load` to another broker's Admin HTTP (design/05 control plane).
    ///
    /// Steps:
    /// 1. Load target [`BrokerNode`]; require Serving and a resolvable Admin base.
    /// 2. POST `{admin_http}/admin/v1/namespaces/{t}/{ns}/bundles/{b}/load` **without** `?broker=`
    ///    (target acquires locally); set `X-OM-Load-Forwarded: 1` and optional Bearer.
    /// 3. Map non-2xx / transport errors to anyhow with response body text.
    async fn forward_remote_load(
        &self,
        target_id: &str,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
    ) -> anyhow::Result<()> {
        use crate::keys::admin;
        let rec = self.meta.get_node(target_id).await.map_err(|e| match e {
            om_metadata::Error::NotFound => {
                anyhow::anyhow!("{}: {target_id}", admin::REMOTE_UNAVAILABLE)
            }
            other => other.into(),
        })?;
        if rec.value.status != status::SERVING {
            anyhow::bail!(
                "{}: {target_id} status={}",
                admin::REMOTE_UNAVAILABLE,
                rec.value.status
            );
        }
        let base = rec
            .value
            .admin_http
            .clone()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                if rec.value.addr.is_empty() {
                    None
                } else {
                    Some(derive_admin_http(&rec.value.addr, ":8080"))
                }
            })
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "{}: {target_id} missing admin_http",
                    admin::REMOTE_UNAVAILABLE
                )
            })?;
        let url = format!(
            "{}/admin/v1/namespaces/{}/{}/bundles/{}/load",
            base.trim_end_matches('/'),
            tenant,
            ns,
            bundle_id
        );
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(15))
            .build()?;
        let mut req = client
            .post(&url)
            .header(admin::FORWARD_HEADER, admin::FORWARD_VALUE);
        if !self.cfg.auth_token.is_empty() {
            req = req.header(
                admin::AUTHORIZATION,
                format!("{}{}", admin::BEARER_PREFIX, self.cfg.auth_token),
            );
        }
        let resp = req.send().await.map_err(|e| {
            anyhow::anyhow!("{}: forward to {target_id}: {e}", admin::REMOTE_UNAVAILABLE)
        })?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            anyhow::bail!("remote load {target_id} HTTP {status}: {body}");
        }
        Ok(())
    }

    /// Purpose: Register or update a topic schema in SchemaStore (Admin PUT `…/schema`).
    ///
    /// Steps: parse topic → Meta [`Store::put_schema`] → return new schema version.
    pub async fn put_topic_schema(
        &self,
        topic: &str,
        type_name: &str,
        data: &str,
    ) -> anyhow::Result<u64> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        Ok(self
            .meta
            .put_schema(&tn.tenant, &tn.namespace, &tn.topic, type_name, data)
            .await?)
    }

    /// Purpose: Fetch topic schema JSON for Admin GET `…/schema`.
    ///
    /// Steps: parse topic → Meta get; NotFound → JSON null fields; else serialize SchemaValue.
    pub async fn get_topic_schema_json(&self, topic: &str) -> anyhow::Result<String> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        match self
            .meta
            .get_schema(&tn.tenant, &tn.namespace, &tn.topic)
            .await
        {
            Ok(rec) => Ok(json!({
                "topic": topic,
                (crate::keys::admin::TYPE): rec.value.type_name,
                (crate::keys::admin::DATA): rec.value.data,
                (crate::keys::admin::VERSION): rec.value.version,
            })
            .to_string()),
            Err(om_metadata::Error::NotFound) => Ok(json!({
                "topic": topic,
                (crate::keys::admin::TYPE): Value::Null,
                (crate::keys::admin::VERSION): 0,
            })
            .to_string()),
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: Ensure a logical topic exists with the default single physical shard (Admin PUT).
    ///
    /// Steps: if `topic` is already a physical leaf, [`Self::ensure_physical_topic`];
    /// otherwise [`Self::ensure_partitioned_topic`] with `n=1`
    /// (`{topic}-partition-0` only — no separate non-partitioned physical name).
    pub async fn ensure_topic(&self, topic: &str) -> anyhow::Result<()> {
        self.ensure_topic_inner(topic, false).await
    }

    /// Same as [`Self::ensure_topic`] with the Admin hop-guard flag.
    pub async fn ensure_topic_inner(
        &self,
        topic: &str,
        already_forwarded: bool,
    ) -> anyhow::Result<()> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        if om_metadata::is_physical_partition_leaf(&tn.topic) {
            return self.ensure_physical_topic(topic, already_forwarded).await;
        }
        self.ensure_partitioned_topic_inner(topic, 1, already_forwarded)
            .await
    }

    /// Load topic index, treating missing as `None`.
    async fn get_index_opt(
        &self,
        tn: &TopicName,
    ) -> anyhow::Result<Option<om_metadata::Record<om_metadata::LedgerIndexValue>>> {
        match self
            .meta
            .get_index(&tn.tenant, &tn.namespace, &tn.topic)
            .await
        {
            Ok(r) => Ok(Some(r)),
            Err(om_metadata::Error::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: Delete a topic after closing open ledgers (Admin DELETE lifecycle).
    ///
    /// Steps:
    /// 1. Parse the path. Physical `{…}-partition-{i}` → delete that shard only.
    /// 2. Logical base → resolve N (default 1) and delete each `{topic}-partition-{i}`, then `part/` meta.
    pub async fn delete_topic(&self, topic: &str, force: bool) -> anyhow::Result<()> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        if om_metadata::is_physical_partition_leaf(&tn.topic) {
            return self.delete_physical_topic(&tn, force).await;
        }
        let n = self.partition_count(&tn).await?;
        for i in 0..n {
            let pt = TopicName {
                tenant: tn.tenant.clone(),
                namespace: tn.namespace.clone(),
                topic: om_metadata::physical_partition_leaf(&tn.topic, i),
            };
            self.delete_physical_topic(&pt, force).await?;
        }
        let _ = self
            .meta
            .delete_partition_meta(&tn.tenant, &tn.namespace, &tn.topic)
            .await;
        Ok(())
    }

    /// Purpose: Delete one physical topic index after closing the open ledger.
    ///
    /// Steps:
    /// 1. If loaded locally, fence + `close_for_unload` and drop runtime.
    /// 2. Load index; if open id set, OL close + `clear_open_ledger`.
    /// 3. Without `force`: refuse when `ledger_ids` still non-empty (trim not run).
    /// 4. With `force`: `ol.delete` each remaining id; on failure `mark_orphan`; then `delete_index`.
    /// 5. Drop coalesced acks and delete every `cur/` key, schema, and `idem/` receipt for this physical topic.
    /// 6. When the Index is already missing, still delete leftover cursors / schema / idem and return Ok.
    async fn delete_physical_topic(&self, tn: &TopicName, force: bool) -> anyhow::Result<()> {
        let key = tn.as_str();
        // Drop the topics mutex before any `.await` (parking_lot guards are !Send;
        // do not fold into `if let … = self.topics.lock()…` or the guard spans the await).
        let removed = self.topics.lock().remove(&key);
        if let Some(rt) = removed {
            rt.ml.fence_local();
            self.flush.flush_now().await;
            rt.stop_all();
            let _ = rt.ml.close_for_unload().await;
        }
        drop_meters(&self.topic_meters, &key);
        if let Some(rec) = self.get_index_opt(tn).await? {
            if let Some(open) = rec.value.open_ledger_id {
                let _ = self.ol.close(open).await;
                let _ = self
                    .meta
                    .clear_open_ledger(&tn.tenant, &tn.namespace, &tn.topic, open)
                    .await;
            }
            // Re-read after clear_open_ledger so delete_index uses the current version.
            if let Some(rec) = self.get_index_opt(tn).await? {
                if !rec.value.ledger_ids.is_empty() && !force {
                    anyhow::bail!(
                        "topic still has {} ledger(s); trim/cursors first or DELETE ?force=1",
                        rec.value.ledger_ids.len()
                    );
                }
                if force {
                    for id in &rec.value.ledger_ids {
                        if let Err(e) = self.ol.delete(*id).await {
                            tracing::warn!(
                                ledger_id = *id,
                                error = %e,
                                "force-delete OL delete failed; mark orphan"
                            );
                            let _ = self.ol.mark_orphan(*id).await;
                            self.orphan_marked.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                self.meta
                    .delete_index(&tn.tenant, &tn.namespace, &tn.topic, rec.version)
                    .await?;
            }
        }
        self.flush.flush_now().await;
        self.flush
            .drop_pending_topic(&tn.tenant, &tn.namespace, &tn.topic);
        self.meta
            .delete_topic_cursors(&tn.tenant, &tn.namespace, &tn.topic)
            .await?;
        self.meta
            .delete_schema(&tn.tenant, &tn.namespace, &tn.topic)
            .await?;
        self.meta
            .delete_topic_idem(&tn.tenant, &tn.namespace, &tn.topic)
            .await?;
        Ok(())
    }

    /// Purpose: Delete a durable subscription so its cursor no longer pins trim.
    ///
    /// Steps:
    /// 1. Parse `topic`; a logical name expands to every `{topic}-partition-{i}`.
    /// 2. On each physical shard, flush acks, stop the local dispatcher if loaded,
    ///    drop pending coalesce entries, then [`Store::delete_cursor`].
    ///
    /// CloseConsumer / disconnect does **not** call this: durable reconnect still
    /// needs the mark. Missing cursor is Ok (idempotent).
    pub async fn delete_subscription(&self, topic: &str, sub: &str) -> anyhow::Result<()> {
        if sub.is_empty() {
            anyhow::bail!("{}", crate::keys::admin::NOT_FOUND);
        }
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        if om_metadata::is_physical_partition_leaf(&tn.topic) {
            return self.delete_physical_subscription(&tn, sub).await;
        }
        let n = self.partition_count(&tn).await?;
        for i in 0..n {
            let pt = TopicName {
                tenant: tn.tenant.clone(),
                namespace: tn.namespace.clone(),
                topic: om_metadata::physical_partition_leaf(&tn.topic, i),
            };
            self.delete_physical_subscription(&pt, sub).await?;
        }
        Ok(())
    }

    /// Purpose: Delete one physical topic's durable cursor and stop its dispatcher.
    ///
    /// Steps:
    /// 1. `flush_now` so in-flight acks persist before the key is removed.
    /// 2. If the topic is loaded, remove and stop that subscription runtime.
    /// 3. Drop pending flusher entries, then delete the Meta cursor and split keys.
    async fn delete_physical_subscription(&self, tn: &TopicName, sub: &str) -> anyhow::Result<()> {
        self.flush.flush_now().await;
        let key = tn.as_str();
        if let Some(rt) = self.topics.lock().get(&key).cloned() {
            if let Some(sr) = rt.subs.lock().remove(sub) {
                sr.disp.stop();
            }
        }
        self.flush
            .drop_pending(&tn.tenant, &tn.namespace, &tn.topic, sub);
        self.meta
            .delete_cursor(&tn.tenant, &tn.namespace, &tn.topic, sub)
            .await?;
        Ok(())
    }

    /// Purpose: Topic operational stats (Pulsar `topics stats` analogue; design/25).
    ///
    /// Logical names (`orders`) expand to physical shards (`orders-partition-0`).
    /// Physical leaves return owner / load / open LAC / chain length plus RED
    /// counters and cursor marks. Full chains use [`Self::topic_internal_stats_json`].
    ///
    /// Steps:
    /// 1. Parse the path. A logical leaf sums each `{topic}-partition-{i}`.
    /// 2. A physical leaf builds [`TopicIndexSnap`] and attaches counters/cursors.
    /// 3. When this Broker is not the owner and the shard is not loaded, hop to
    ///    the owner Admin `.../stats` so produce counters stay authoritative.
    pub async fn topic_stats_json(&self, topic: &str) -> anyhow::Result<String> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        if om_metadata::is_physical_partition_leaf(&tn.topic) {
            return self.physical_topic_stats_json(topic).await;
        }
        self.logical_topic_stats_json(&tn).await
    }

    /// Purpose: Stats for one physical shard `{topic}-partition-{i}`.
    async fn physical_topic_stats_json(&self, topic: &str) -> anyhow::Result<String> {
        use crate::keys::topic_stats as ts;
        let snap = self.topic_index_snapshot(topic).await?;
        let live = self.topic_live_one(&snap.key);
        let cursors = self.topic_cursors_json(topic).await?;
        let body = json!({
            (ts::TOPIC): snap.key,
            (ts::OWNER): snap.owner,
            (ts::LEDGER_COUNT): snap.ledger_ids.len(),
            (ts::OPEN_LEDGER_ID): snap.open_ledger_id,
            (ts::OPEN_LAC): snap.open_lac,
            (ts::LOADED_LOCALLY): snap.loaded,
            (ts::READY): snap.ready,
            (ts::PRODUCE_OK): live.produce_ok,
            (ts::PRODUCE_ERR): live.produce_err,
            (ts::PRODUCE_BYTES): live.produce_bytes,
            (ts::CONSUME_MESSAGES): live.consume_messages,
            (ts::CONSUME_BYTES): live.consume_bytes,
            (ts::ACK): live.ack,
            (ts::NACK): live.nack,
            (ts::REDELIVER): live.redeliver,
            (ts::IDEMPOTENT_HIT): live.idempotent_hit,
            (ts::QUOTA_EXCEEDED): live.quota_exceeded,
            (ts::SUBSCRIPTIONS): live.subscriptions,
            (ts::UNACKED): live.unacked,
            (ts::PREFETCH): live.prefetch,
            (ts::BACKLOG_MESSAGES): self
                .topic_backlog_messages(&snap.key, &mut std::collections::HashMap::new())
                .await,
            (ts::CURSORS): cursors,
        });
        if !snap.loaded {
            if let Some(owner) = snap.owner.as_ref() {
                if let Some(oid) = owner.get(ts::BROKER_ID).and_then(|v| v.as_str()) {
                    if oid != self.cfg.broker_id {
                        if let Ok(rec) = self.meta.get_node(oid).await {
                            if let Some(base) = rec.value.admin_http.filter(|s| !s.is_empty()) {
                                let path = om_admin::topic_stats_path(topic);
                                if let Ok(remote) = self.fetch_peer_json(&base, &path).await {
                                    return Ok(remote.to_string());
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(body.to_string())
    }

    /// Purpose: Sum physical-shard stats for a logical topic name.
    ///
    /// Steps:
    /// 1. Resolve N (default 1) and fetch each `{topic}-partition-{i}` stats.
    /// 2. Sum RED / unacked / subscription counters.
    /// 3. When N=1, lift owner, chain, load, and cursors from partition-0.
    async fn logical_topic_stats_json(&self, tn: &TopicName) -> anyhow::Result<String> {
        use crate::keys::topic_stats as ts;
        let n = self.partition_count(tn).await?;
        let mut parts = Vec::new();
        for i in 0..n {
            let leaf = om_metadata::physical_partition_leaf(&tn.topic, i);
            let fqn = format!("{}/{}/{}", tn.tenant, tn.namespace, leaf);
            let raw = self.physical_topic_stats_json(&fqn).await?;
            parts.push(serde_json::from_str::<Value>(&raw)?);
        }
        let mut produce_ok = 0u64;
        let mut produce_err = 0u64;
        let mut produce_bytes = 0u64;
        let mut consume_messages = 0u64;
        let mut consume_bytes = 0u64;
        let mut ack = 0u64;
        let mut nack = 0u64;
        let mut redeliver = 0u64;
        let mut idempotent_hit = 0u64;
        let mut quota_exceeded = 0u64;
        let mut subscriptions = 0i64;
        let mut unacked = 0i64;
        let mut prefetch = 0i64;
        let mut backlog_messages = 0i64;
        let mut ledger_count = 0i64;
        let mut loaded = false;
        let mut ready = !parts.is_empty();
        for p in &parts {
            produce_ok += p[ts::PRODUCE_OK].as_u64().unwrap_or(0);
            produce_err += p[ts::PRODUCE_ERR].as_u64().unwrap_or(0);
            produce_bytes += p[ts::PRODUCE_BYTES].as_u64().unwrap_or(0);
            consume_messages += p[ts::CONSUME_MESSAGES].as_u64().unwrap_or(0);
            consume_bytes += p[ts::CONSUME_BYTES].as_u64().unwrap_or(0);
            ack += p[ts::ACK].as_u64().unwrap_or(0);
            nack += p[ts::NACK].as_u64().unwrap_or(0);
            redeliver += p[ts::REDELIVER].as_u64().unwrap_or(0);
            idempotent_hit += p[ts::IDEMPOTENT_HIT].as_u64().unwrap_or(0);
            quota_exceeded += p[ts::QUOTA_EXCEEDED].as_u64().unwrap_or(0);
            subscriptions += p[ts::SUBSCRIPTIONS].as_i64().unwrap_or(0);
            unacked += p[ts::UNACKED].as_i64().unwrap_or(0);
            prefetch += p[ts::PREFETCH].as_i64().unwrap_or(0);
            backlog_messages += p[ts::BACKLOG_MESSAGES].as_i64().unwrap_or(0);
            ledger_count += p[ts::LEDGER_COUNT].as_i64().unwrap_or(0);
            loaded |= p[ts::LOADED_LOCALLY].as_bool().unwrap_or(false);
            ready &= p[ts::READY].as_bool().unwrap_or(false);
        }
        let mut body = json!({
            (ts::TOPIC): tn.as_str(),
            (ts::PARTITIONS): n,
            (ts::LEDGER_COUNT): ledger_count,
            (ts::LOADED_LOCALLY): loaded,
            (ts::READY): ready,
            (ts::PRODUCE_OK): produce_ok,
            (ts::PRODUCE_ERR): produce_err,
            (ts::PRODUCE_BYTES): produce_bytes,
            (ts::CONSUME_MESSAGES): consume_messages,
            (ts::CONSUME_BYTES): consume_bytes,
            (ts::ACK): ack,
            (ts::NACK): nack,
            (ts::REDELIVER): redeliver,
            (ts::IDEMPOTENT_HIT): idempotent_hit,
            (ts::QUOTA_EXCEEDED): quota_exceeded,
            (ts::SUBSCRIPTIONS): subscriptions,
            (ts::UNACKED): unacked,
            (ts::PREFETCH): prefetch,
            (ts::BACKLOG_MESSAGES): backlog_messages,
            (ts::PARTITION_STATS): parts,
        });
        if n == 1 {
            let lifted = body[ts::PARTITION_STATS]
                .as_array()
                .and_then(|a| a.first())
                .map(|p0| {
                    (
                        p0.get(ts::OWNER).cloned().unwrap_or(Value::Null),
                        p0.get(ts::OPEN_LEDGER_ID).cloned().unwrap_or(Value::Null),
                        p0.get(ts::OPEN_LAC).cloned().unwrap_or(Value::Null),
                        p0.get(ts::CURSORS).cloned().unwrap_or(json!({})),
                    )
                });
            if let Some((owner, open_ledger_id, open_lac, cursors)) = lifted {
                body[ts::OWNER] = owner;
                body[ts::OPEN_LEDGER_ID] = open_ledger_id;
                body[ts::OPEN_LAC] = open_lac;
                body[ts::CURSORS] = cursors;
            }
        }
        Ok(body.to_string())
    }

    /// Purpose: Topic managed-ledger internal stats (Pulsar `stats-internal` analogue).
    ///
    /// Returns the ordered `ledgers[]` for one topic on demand (not catalog/list).
    /// Per-ledger `entries`/`size` stay null until OL exposes them; `offloaded` is false.
    /// Logical names expand to physical shards.
    ///
    /// Steps:
    /// 1. Logical leaf: collect each `{topic}-partition-{i}` internal stats.
    /// 2. Physical leaf: build [`TopicIndexSnap`].
    /// 3. Map each ledger id into `{ledgerId, entries, size, offloaded}`.
    /// 4. Stamp `state` and `lastConfirmedEntry` from open ledger + LAC.
    pub async fn topic_internal_stats_json(&self, topic: &str) -> anyhow::Result<String> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        if !om_metadata::is_physical_partition_leaf(&tn.topic) {
            return self.logical_topic_internal_stats_json(&tn).await;
        }
        self.physical_topic_internal_stats_json(topic).await
    }

    /// Purpose: Internal stats for one physical shard.
    async fn physical_topic_internal_stats_json(&self, topic: &str) -> anyhow::Result<String> {
        use crate::keys::topic_stats as ts;
        let snap = self.topic_index_snapshot(topic).await?;
        let ledgers: Vec<_> = snap
            .ledger_ids
            .iter()
            .map(|id| {
                json!({
                    (ts::LEDGER_ID): id,
                    (ts::ENTRIES): Value::Null,
                    (ts::SIZE): Value::Null,
                    (ts::OFFLOADED): false,
                })
            })
            .collect();
        let state = if snap.open_ledger_id.is_some() {
            ts::STATE_LEDGER_OPENED
        } else {
            ts::STATE_NO_OPEN
        };
        let last_confirmed = match (snap.open_ledger_id, snap.open_lac) {
            (Some(lid), Some(eid)) => Some(format!("{lid}:{eid}")),
            (Some(lid), None) => Some(format!("{lid}:-1")),
            _ => None,
        };
        Ok(json!({
            (ts::TOPIC): snap.key,
            (ts::OWNER): snap.owner,
            (ts::STATE): state,
            (ts::LAST_CONFIRMED_ENTRY): last_confirmed,
            (ts::OPEN_LEDGER_ID): snap.open_ledger_id,
            (ts::OPEN_LAC): snap.open_lac,
            (ts::LOADED_LOCALLY): snap.loaded,
            (ts::READY): snap.ready,
            (ts::LEDGER_COUNT): snap.ledger_ids.len(),
            (ts::LEDGERS): ledgers,
            (ts::CURSORS): self.topic_cursors_json(topic).await?,
        })
        .to_string())
    }

    /// Purpose: Internal stats for a logical topic across its physical shards.
    ///
    /// Steps:
    /// 1. Resolve N and fetch each physical shard.
    /// 2. N=1 lifts partition-0 ledgers onto the logical name.
    /// 3. N>1 returns `partitionStats` plus the summed `ledgerCount`.
    async fn logical_topic_internal_stats_json(&self, tn: &TopicName) -> anyhow::Result<String> {
        use crate::keys::topic_stats as ts;
        let n = self.partition_count(tn).await?;
        let mut parts = Vec::new();
        let mut ledger_count = 0i64;
        for i in 0..n {
            let leaf = om_metadata::physical_partition_leaf(&tn.topic, i);
            let fqn = format!("{}/{}/{}", tn.tenant, tn.namespace, leaf);
            let raw = self.physical_topic_internal_stats_json(&fqn).await?;
            let v: Value = serde_json::from_str(&raw)?;
            ledger_count += v[ts::LEDGER_COUNT].as_i64().unwrap_or(0);
            parts.push(v);
        }
        if n == 1 {
            let mut one = parts.into_iter().next().unwrap_or(json!({}));
            one[ts::TOPIC] = json!(tn.as_str());
            one[ts::PARTITIONS] = json!(1);
            return Ok(one.to_string());
        }
        Ok(json!({
            (ts::TOPIC): tn.as_str(),
            (ts::PARTITIONS): n,
            (ts::LEDGER_COUNT): ledger_count,
            (ts::PARTITION_STATS): parts,
        })
        .to_string())
    }

    /// Shared topic index + owner + local load snapshot for stats / internalStats.
    ///
    /// Steps:
    /// 1. Parse topic; Meta lookup for live owner.
    /// 2. Load index (empty if missing).
    /// 3. Inspect local `topics` map for ready/loaded.
    /// 4. Optionally read OL `last_entry_id` for the open ledger.
    async fn topic_index_snapshot(&self, topic: &str) -> anyhow::Result<TopicIndexSnap> {
        use crate::keys::topic_stats as ts;
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        let now = self.meta.clock.now_unix_milli();
        let bundle_id = self.topic_bundle_id(&tn);
        let owner = match self
            .meta
            .lookup(&tn.tenant, &tn.namespace, &bundle_id)
            .await
        {
            Ok(rec) if !rec.broker_id.is_empty() && now <= rec.lease_expire_at => Some(json!({
                (ts::BROKER_ID): rec.broker_id,
                (ts::BROKER_ADDR): rec.broker_addr,
                (ts::EPOCH): rec.epoch,
            })),
            _ => None,
        };
        let (ledger_ids, open_ledger_id) = match self.get_index_opt(&tn).await? {
            Some(rec) => (rec.value.ledger_ids, rec.value.open_ledger_id),
            None => (Vec::new(), None),
        };
        let key = tn.as_str();
        let (loaded, ready) = match self.topics.lock().get(&key) {
            Some(rt) => (true, rt.ml.ready()),
            None => (false, false),
        };
        let open_lac = match open_ledger_id {
            Some(oid) => self.ol.last_entry_id(oid).await.ok(),
            None => None,
        };
        Ok(TopicIndexSnap {
            key,
            owner,
            ledger_ids,
            open_ledger_id,
            open_lac,
            loaded,
            ready,
        })
    }

    /// Purpose: List BrokerNode records from Meta NodeStore (Admin GET /brokers).
    ///
    /// Steps: `list_brokers` → `get_node` each id → JSON array (skip missing).
    pub async fn list_brokers_json(&self) -> anyhow::Result<String> {
        let ids = self.meta.list_brokers().await?;
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            let Ok(rec) = self.meta.get_node(&id).await else {
                continue;
            };
            out.push(json!({
                (crate::keys::stats::BROKER_ID): id,
                (crate::keys::stats::ADDR): rec.value.addr,
                (crate::keys::stats::STATUS): rec.value.status,
                (crate::keys::stats::LAST_HEARTBEAT_AT): rec.value.last_heartbeat_at,
                (crate::keys::stats::ISOLATION_GROUPS): rec.value.isolation_groups,
                (crate::keys::stats::ADMIN_HTTP): rec.value.admin_http,
            }));
        }
        Ok(serde_json::to_string(&out)?)
    }

    /// Purpose: List OL MarkOrphan ids for Admin GET /ledgers/orphans.
    ///
    /// Steps: `ol.list_orphans` → JSON `{"orphans":[...]}`.
    pub async fn list_orphans_json(&self) -> anyhow::Result<String> {
        let orphans = self.ol.list_orphans().await?;
        Ok(json!({ "orphans": orphans }).to_string())
    }

    /// Purpose: Force-delete one ledger via OL Client (design/22 Admin danger path).
    ///
    /// Steps: `ol.delete(ledger_id)` (also clears the orphan mark).
    pub async fn force_delete_ledger(&self, ledger_id: u64) -> anyhow::Result<()> {
        self.ol
            .delete(ledger_id)
            .await
            .map_err(Into::<anyhow::Error>::into)?;
        self.entry_cache.drop_ledger(ledger_id);
        Ok(())
    }

    /// Purpose: Return namespace policy with broker-level `min_brokers` filled when the stored value is unset.
    ///
    /// Steps:
    /// 1. Read policy from the quota limiter (default if missing).
    /// 2. If `min_brokers == 0`, substitute `cfg.min_brokers`.
    pub fn policy(&self, tenant: &str, ns: &str) -> Policy {
        let mut p = self.quota.policy(&om_metadata::ns_id(tenant, ns));
        if p.min_brokers == 0 {
            p.min_brokers = self.cfg.min_brokers as i32;
        }
        p
    }

    /// Snapshot of load-manager density alerts.
    ///
    /// Steps: delegate to [`LoadManager::alerts`].
    pub fn load_alerts(&self) -> Vec<crate::loadmgr::Alert> {
        self.load.alerts()
    }

    /// Purpose: Resolve the broker advertise address that currently owns a topic's bundle.
    ///
    /// Steps:
    /// 1. Parse the topic name and metadata-lookup the bundle lease.
    /// 2. If a non-empty owner exists, the lease has not expired, **and** the owner
    ///    node is still Serving with a fresh heartbeat, return `broker_addr`
    ///    (or local advertise if addr empty). Stale/crashed owners are skipped so
    ///    clients do not hang connecting to a dead advertise address after kill.
    /// 3. Otherwise attempt [`Self::ensure_owner`]; on success return this broker's advertise address.
    /// 4. If acquire fails with `"not preferred:id:addr"`, return that preferred advertise address (lazy placement).
    /// 5. Other acquire failures → `"unavailable"`.
    pub async fn lookup(&self, topic: &str) -> anyhow::Result<String> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        let bundle_id = self.topic_bundle_id(&tn);
        let now = self.meta.clock.now_unix_milli();
        let hb_grace_ms = (self.cfg.lease_ttl.as_millis() as i64).saturating_mul(2);
        let live_owner = match self
            .meta
            .lookup(&tn.tenant, &tn.namespace, &bundle_id)
            .await
        {
            Ok(rec) if !rec.broker_id.is_empty() && now <= rec.lease_expire_at => {
                let node_ok = match self.meta.get_node(&rec.broker_id).await {
                    Ok(n)
                        if n.value.status == status::SERVING
                            && now.saturating_sub(n.value.last_heartbeat_at) <= hb_grace_ms =>
                    {
                        true
                    }
                    _ => false,
                };
                if node_ok {
                    Some(if rec.broker_addr.is_empty() {
                        self.cfg.advertise.clone()
                    } else {
                        rec.broker_addr
                    })
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(addr) = live_owner {
            return Ok(addr);
        }
        match self.ensure_owner(&tn).await {
            Ok(_) => Ok(self.cfg.advertise.clone()),
            Err(e) => {
                let msg = e.to_string();
                if let Some(rest) = msg.strip_prefix(&format!("{}:", fail::NOT_PREFERRED)) {
                    let mut parts = rest.splitn(2, ':');
                    let _id = parts.next();
                    if let Some(addr) = parts.next().filter(|s| !s.is_empty()) {
                        return Ok(addr.to_string());
                    }
                }
                anyhow::bail!("{}", fail::UNAVAILABLE)
            }
        }
    }

    /// Purpose: Serving brokers with live ownership counts for least-loaded placement.
    ///
    /// Steps:
    /// 1. List NodeStore brokers; keep those with status Serving.
    /// 2. Count live (non-expired, non-empty) ownerships per broker id.
    /// 3. Return [`crate::loadmgr::BrokerLoad`] rows (missing owners count as 0).
    pub async fn broker_loads(&self) -> anyhow::Result<Vec<crate::loadmgr::BrokerLoad>> {
        use crate::loadmgr::BrokerLoad;
        let ids = self.meta.list_brokers().await?;
        let now = self.meta.clock.now_unix_milli();
        let mut loads: Vec<BrokerLoad> = Vec::new();
        for id in ids {
            let rec = match self.meta.get_node(&id).await {
                Ok(r) => r,
                Err(om_metadata::Error::NotFound) => continue,
                Err(e) => return Err(e.into()),
            };
            if rec.value.status != status::SERVING {
                continue;
            }
            loads.push(BrokerLoad {
                broker_id: id,
                broker_addr: rec.value.addr,
                owned_bundles: 0,
            });
        }
        let owns = self.meta.list_ownerships().await.unwrap_or_default();
        for (_, _, _, rec) in owns {
            let alive = !rec.broker_id.is_empty() && now <= rec.lease_expire_at;
            if !alive {
                continue;
            }
            if let Some(row) = loads.iter_mut().find(|l| l.broker_id == rec.broker_id) {
                row.owned_bundles += 1;
            }
        }
        Ok(loads)
    }

    /// Purpose: Least-loaded Serving broker for acquiring an unowned bundle.
    ///
    /// Steps: [`Self::broker_loads`] → [`LoadManager::pick_least_loaded`].
    async fn preferred_acquire_broker(&self) -> anyhow::Result<Option<crate::loadmgr::BrokerLoad>> {
        let loads = self.broker_loads().await?;
        Ok(LoadManager::pick_least_loaded(&loads).cloned())
    }

    /// Purpose: Semi-auto unload when over density cap or clearly imbalanced (design/05).
    ///
    /// Steps:
    /// 1. Snapshot local owned count and cluster min via [`Self::broker_loads`].
    /// 2. If [`LoadManager::should_unload`], pick any local bundle and [`Self::unload_bundle`].
    /// 3. Record a rebalance alert (cool-down stamped inside LoadManager).
    async fn maybe_rebalance(&self) {
        let local_owned = self.owned.lock().len();
        let loads = match self.broker_loads().await {
            Ok(v) => v,
            Err(e) => {
                tracing::debug!(error=%e, "rebalance loads");
                return;
            }
        };
        let cluster_min = loads.iter().map(|l| l.owned_bundles).min().unwrap_or(0);
        if !self.load.should_unload(
            local_owned,
            self.cfg.max_bundles_per_broker as usize,
            cluster_min,
        ) {
            return;
        }
        let victim = self
            .owned
            .lock()
            .values()
            .next()
            .map(|o| (o.tenant.clone(), o.namespace.clone(), o.bundle_id.clone()));
        let Some((tenant, ns, bid)) = victim else {
            return;
        };
        tracing::info!(bundle=%bid, "semi-auto rebalance unload");
        if self.unload_bundle(&tenant, &ns, &bid).await.is_ok() {
            self.load.observe_rebalance(
                &self.cfg.broker_id,
                &format!("{tenant}/{ns}/{bid}"),
                local_owned.saturating_sub(1),
            );
        }
    }

    /// Purpose: Append a message on the topic owner path with optional producer idempotency.
    ///
    /// Steps:
    /// 1. Parse the topic; bump `inflight` (decremented by [`InflightGuard`] on all exits).
    /// 2. Reject when status is not Serving (`"draining"`).
    /// 3. If idempotent: hydrate the producer window once (when `persist_idem`) then memory lookup; on hit return prior `(ledger, entry)`.
    /// 4. Enforce backlog + publish-rate quota; reject with `"quota"` when exceeded.
    /// 5. [`Self::get_or_load_topic`] and require managed ledger `ready`.
    /// 6. Append via managed ledger; on success update backlog accounting.
    /// 7. Record idempotency receipt in the per-producer window and coalesced-persist when `persist_idem`.
    /// 8. Poke the dispatcher, bump `produce_ok`, return `(ledger_id, entry_id)`.
    ///
    /// Failure: ownership, not-ready, OL, and quota errors bump `produce_err` before returning.
    pub async fn produce(
        &self,
        topic: &str,
        producer_name: &str,
        sequence_id: u64,
        idempotent: bool,
        payload: &[u8],
    ) -> anyhow::Result<(u64, u64)> {
        self.produce_with_header(
            topic,
            producer_name,
            sequence_id,
            idempotent,
            &MessageHeader::default(),
            Bytes::copy_from_slice(payload),
        )
        .await
    }

    /// Purpose: Append one message with a durable header (design 21 §4.2.1).
    ///
    /// Steps: same as [`Self::produce`], but the ledger payload is [`pack_stored_entry`]
    /// of `(header, payload)`. Idempotent hits return the first-write MessageID and do
    /// **not** overwrite the stored header.
    ///
    /// Failure: invalid header → [`fail::INVALID_FRAME`]; other errors match [`Self::produce`].
    pub async fn produce_with_header(
        &self,
        topic: &str,
        producer_name: &str,
        sequence_id: u64,
        idempotent: bool,
        header: &MessageHeader,
        payload: Bytes,
    ) -> anyhow::Result<(u64, u64)> {
        header
            .validate()
            .map_err(|_| anyhow::anyhow!("{}", fail::INVALID_FRAME))?;
        let mut stamped = header.clone();
        stamped.publish_time_ms = Some(self.meta.clock.now_unix_milli());
        let stored = pack_stored_entry(&[StoredMessage {
            header: stamped,
            payload,
        }])
        .map_err(|_| anyhow::anyhow!("{}", fail::INVALID_FRAME))?;
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        let started = std::time::Instant::now();
        self.inflight.fetch_add(1, Ordering::Relaxed);
        let _guard = InflightGuard(&self.inflight);
        if self.status.lock().as_str() != status::SERVING {
            self.note_topic_produce_err(&tn, fail::DRAINING, started);
            anyhow::bail!("{}", fail::DRAINING);
        }
        if self.inject.take_om_meta_down() {
            self.note_topic_produce_err(&tn, fail::INJECT_OM_META, started);
            anyhow::bail!("{}", fail::INJECT_OM_META);
        }
        if idempotent && !producer_name.is_empty() {
            match self.lookup_idem(&tn, producer_name, sequence_id).await {
                Ok(Some(mid)) => {
                    self.idempotent_hit.fetch_add(1, Ordering::Relaxed);
                    self.metrics.idempotent_hit();
                    meters_for(&self.topic_meters, &tn.as_str()).idempotent_hit();
                    return Ok(mid);
                }
                Ok(None) => {}
                Err(e) => {
                    self.note_topic_produce_err_anyhow(&tn, &e, started);
                    return Err(e);
                }
            }
        }

        // Enforce backlog and publish-rate quota.
        if !self.quota.backlog_ok(&tn.ns_id())
            || !self.quota.allow_publish(&tn.ns_id(), stored.len())
        {
            self.note_topic_produce_err(&tn, fail::QUOTA, started);
            anyhow::bail!("{}", fail::QUOTA);
        }

        // Get or load the topic runtime.
        let rt = self.get_or_load_topic(&tn).await.map_err(|e| {
            self.note_topic_produce_err_anyhow(&tn, &e, started);
            e
        })?;

        // Ensure the managed ledger is ready.
        if !rt.ml.ready() {
            self.note_topic_produce_err(&tn, fail::NOT_READY, started);
            anyhow::bail!("{}", fail::NOT_READY);
        }

        // Append the message (raw, or OMH1 when the header is non-empty).
        let append_started = std::time::Instant::now();
        let stored_len = stored.len();
        let (lid, eid) = rt.ml.append_bytes(Bytes::from(stored)).await.map_err(|e| {
            self.metrics.observe_append(append_started.elapsed(), true);
            self.note_topic_produce_err_anyhow(&tn, &e, started);
            e
        })?;
        self.metrics.observe_append(append_started.elapsed(), false);

        // Account backlog for the published bytes until the first Ack of this entry.
        self.quota
            .record_produce(&tn.ns_id(), &tn.as_str(), lid, eid, stored_len as i64);

        if idempotent && !producer_name.is_empty() {
            self.record_idem(&tn, producer_name, &[sequence_id], lid, eid)
                .await
                .map_err(|e| {
                    self.note_topic_produce_err_anyhow(&tn, &e, started);
                    e
                })?;
        }
        rt.poke_all();
        self.produce_ok.fetch_add(1, Ordering::Relaxed);
        self.metrics.produce_ok(started.elapsed());
        self.metrics.produce_bytes(stored_len as u64);
        meters_for(&self.topic_meters, &tn.as_str()).produce_ok(stored_len as u64);
        Ok((lid, eid))
    }

    /// Purpose: Append N business messages as **one** ledger entry (BatchSend).
    ///
    /// Steps:
    /// 1. Reject empty `seqs` / length mismatch with `parts`.
    /// 2. Inflight + Serving checks (same as [`Self::produce`]).
    /// 3. If idempotent: look up every seq in the producer window; all-miss → continue; all-hit same `(lid,eid)` → return;
    ///    mixed or conflicting MessageIDs → `InvalidFrame`-style error.
    /// 4. Quota on packed byte length; load topic; require ML ready.
    /// 5. Encode: N=1 → raw body; N≥2 → [`om_wire::pack_entry_payload`] (`OMB1`).
    /// 6. One managed-ledger Append; record every seq in the window and one coalesced persist; poke dispatchers.
    ///
    /// Returns shared `(ledger_id, entry_id)` for all messages (`batchIndex` assigned by caller).
    pub async fn produce_packed(
        &self,
        topic: &str,
        producer_name: &str,
        seqs: &[u64],
        idempotent: bool,
        parts: &[&[u8]],
    ) -> anyhow::Result<(u64, u64)> {
        let stored: Vec<StoredMessage> = parts
            .iter()
            .map(|p| StoredMessage {
                header: MessageHeader::default(),
                payload: Bytes::copy_from_slice(p),
            })
            .collect();
        self.produce_packed_stored(topic, producer_name, seqs, idempotent, &stored)
            .await
    }

    /// Purpose: Append N stored messages (header + payload) as **one** ledger entry.
    ///
    /// Steps: same as [`Self::produce_packed`], encoding with [`pack_stored_entry`]
    /// (`OMB1` when every header is empty, `OMB2` / `OMH1` when any header is set).
    pub async fn produce_packed_stored(
        &self,
        topic: &str,
        producer_name: &str,
        seqs: &[u64],
        idempotent: bool,
        stored_msgs: &[StoredMessage],
    ) -> anyhow::Result<(u64, u64)> {
        if seqs.is_empty() || seqs.len() != stored_msgs.len() {
            anyhow::bail!("{}", fail::INVALID_FRAME);
        }
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        let started = std::time::Instant::now();
        self.inflight.fetch_add(1, Ordering::Relaxed);
        let _guard = InflightGuard(&self.inflight);
        if self.status.lock().as_str() != status::SERVING {
            self.note_topic_produce_err(&tn, fail::DRAINING, started);
            anyhow::bail!("{}", fail::DRAINING);
        }
        if self.inject.take_om_meta_down() {
            self.note_topic_produce_err(&tn, fail::INJECT_OM_META, started);
            anyhow::bail!("{}", fail::INJECT_OM_META);
        }

        if idempotent && !producer_name.is_empty() {
            let mut hits = Vec::with_capacity(seqs.len());
            for &sequence_id in seqs {
                match self.lookup_idem(&tn, producer_name, sequence_id).await {
                    Ok(hit) => hits.push(hit),
                    Err(e) => {
                        self.note_topic_produce_err_anyhow(&tn, &e, started);
                        return Err(e);
                    }
                }
            }
            let first = hits[0];
            if hits.iter().all(|h| h == &first) {
                if let Some(mid) = first {
                    self.idempotent_hit.fetch_add(1, Ordering::Relaxed);
                    self.metrics.idempotent_hit();
                    meters_for(&self.topic_meters, &tn.as_str()).idempotent_hit();
                    return Ok(mid);
                }
            } else {
                self.note_topic_produce_err(&tn, fail::INVALID_FRAME, started);
                anyhow::bail!("{}", fail::INVALID_FRAME);
            }
        }

        let now = self.meta.clock.now_unix_milli();
        let stamped: Vec<StoredMessage> = stored_msgs
            .iter()
            .map(|m| {
                let mut header = m.header.clone();
                header.publish_time_ms = Some(now);
                StoredMessage {
                    header,
                    payload: m.payload.clone(),
                }
            })
            .collect();
        let packed =
            pack_stored_entry(&stamped).map_err(|_| anyhow::anyhow!("{}", fail::INVALID_FRAME))?;
        if !self.quota.backlog_ok(&tn.ns_id())
            || !self.quota.allow_publish(&tn.ns_id(), packed.len())
        {
            self.note_topic_produce_err(&tn, fail::QUOTA, started);
            anyhow::bail!("{}", fail::QUOTA);
        }

        let rt = self.get_or_load_topic(&tn).await.map_err(|e| {
            self.note_topic_produce_err_anyhow(&tn, &e, started);
            e
        })?;
        if !rt.ml.ready() {
            self.note_topic_produce_err(&tn, fail::NOT_READY, started);
            anyhow::bail!("{}", fail::NOT_READY);
        }

        let append_started = std::time::Instant::now();
        let packed_len = packed.len();
        let (lid, eid) = rt.ml.append_bytes(Bytes::from(packed)).await.map_err(|e| {
            self.metrics.observe_append(append_started.elapsed(), true);
            self.note_topic_produce_err_anyhow(&tn, &e, started);
            e
        })?;
        self.metrics.observe_append(append_started.elapsed(), false);
        self.quota
            .record_produce(&tn.ns_id(), &tn.as_str(), lid, eid, packed_len as i64);

        if idempotent && !producer_name.is_empty() {
            self.record_idem(&tn, producer_name, seqs, lid, eid)
                .await
                .map_err(|e| {
                    self.note_topic_produce_err_anyhow(&tn, &e, started);
                    e
                })?;
        }
        rt.poke_all();
        self.produce_ok.fetch_add(1, Ordering::Relaxed);
        self.metrics.produce_ok(started.elapsed());
        self.metrics.produce_bytes(packed_len as u64);
        self.metrics.batch_send();
        meters_for(&self.topic_meters, &tn.as_str()).produce_ok(packed_len as u64);
        Ok((lid, eid))
    }

    /// Look up a producer sequence in the Owner window (hydrate Meta once per producer).
    ///
    /// Steps: [`IdemCache::lookup`] with `persist_idem`; Meta errors propagate.
    async fn lookup_idem(
        &self,
        tn: &TopicName,
        producer_name: &str,
        sequence_id: u64,
    ) -> anyhow::Result<Option<(u64, u64)>> {
        self.idem
            .lookup(
                &self.meta,
                &tn.tenant,
                &tn.namespace,
                &tn.topic,
                producer_name,
                sequence_id,
                self.cfg.persist_idem,
            )
            .await
    }

    /// Record idempotency receipts in memory and coalesced-persist when enabled.
    ///
    /// Steps: [`IdemCache::record`] for every seq in `seqs` sharing `(lid, eid)`.
    async fn record_idem(
        &self,
        tn: &TopicName,
        producer_name: &str,
        seqs: &[u64],
        lid: u64,
        eid: u64,
    ) -> anyhow::Result<()> {
        self.idem
            .record(
                &self.meta,
                &tn.tenant,
                &tn.namespace,
                &tn.topic,
                producer_name,
                seqs,
                lid,
                eid,
                self.cfg.persist_idem,
            )
            .await
    }

    /// Purpose: Record a produce failure on JSON counters and Prometheus `code` series.
    ///
    /// Steps:
    /// 1. Bump the JSON `produce_err` atomic used by `/admin/v1/stats`.
    /// 2. Map `tag` through [`send_fail_code`] and record latency on Prometheus.
    fn note_produce_err(&self, tag: &str, started: std::time::Instant) {
        self.produce_err.fetch_add(1, Ordering::Relaxed);
        let e = anyhow::anyhow!("{tag}");
        self.metrics
            .produce_err(send_fail_code(&e), started.elapsed());
    }

    /// Purpose: Record a produce failure from an `anyhow` error.
    ///
    /// Steps: same as [`Self::note_produce_err`], mapping the error Display to a wire code.
    fn note_produce_err_anyhow(&self, e: &anyhow::Error, started: std::time::Instant) {
        self.produce_err.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .produce_err(send_fail_code(e), started.elapsed());
    }

    /// Purpose: Record a produce failure on process and per-topic counters.
    ///
    /// Steps:
    /// 1. [`Self::note_produce_err`].
    /// 2. Bump this topic's `produce_err` (and quota when `tag` is quota).
    fn note_topic_produce_err(&self, tn: &TopicName, tag: &str, started: std::time::Instant) {
        self.note_produce_err(tag, started);
        self.topic_meters_for(&tn.as_str())
            .produce_err(tag == fail::QUOTA);
    }

    /// Purpose: Record a produce failure from an `anyhow` error on process and topic counters.
    ///
    /// Steps: same as [`Self::note_topic_produce_err`], mapping Display through [`send_fail_code`].
    fn note_topic_produce_err_anyhow(
        &self,
        tn: &TopicName,
        e: &anyhow::Error,
        started: std::time::Instant,
    ) {
        self.note_produce_err_anyhow(e, started);
        let quota = send_fail_code(e) == err::QUOTA_EXCEEDED;
        self.topic_meters_for(&tn.as_str()).produce_err(quota);
    }

    /// Meter cell for one topic FQN.
    fn topic_meters_for(&self, fqn: &str) -> std::sync::Arc<crate::topic_meters::TopicMeters> {
        meters_for(&self.topic_meters, fqn)
    }

    /// Purpose: Snapshot one topic's counters plus live dispatch gauges.
    ///
    /// Steps:
    /// 1. Parse FQN; missing parse yields zeros.
    /// 2. Copy meters when the FQN has been seen.
    /// 3. If loaded, fill subscriptions / unacked / prefetch / ready.
    fn topic_live_one(&self, fqn: &str) -> TopicLive {
        let Ok(tn) = TopicName::parse(fqn) else {
            return TopicLive::default();
        };
        let mut live = match self.topic_meters.lock().get(fqn) {
            Some(m) => m.snapshot(&tn),
            None => TopicLive {
                tenant: tn.tenant.clone(),
                namespace: tn.namespace.clone(),
                topic: tn.topic.clone(),
                ..TopicLive::default()
            },
        };
        if let Some(rt) = self.topics.lock().get(fqn).cloned() {
            live.loaded = true;
            live.ready = rt.ml.ready();
            for sr in rt.subs.lock().values() {
                live.subscriptions += 1;
                live.unacked += sr.disp.pending_len() as i64;
                live.prefetch += sr.disp.prefetch_len() as i64;
            }
        }
        live
    }

    /// Purpose: Durable cursor marks for one topic (subscription names stay in Admin JSON).
    ///
    /// Steps:
    /// 1. Parse topic → [`Store::list_topic_cursors`].
    /// 2. Load the ledger chain and last confirmed id per ledger.
    /// 3. Map markDelete / ack count / per-subscription `backlogMessages`.
    async fn topic_cursors_json(&self, topic: &str) -> anyhow::Result<serde_json::Value> {
        use crate::keys::topic_stats as ts;
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        let mut cache = std::collections::HashMap::new();
        let (chain, lasts) = self.topic_chain_lasts(&tn, &mut cache).await;
        let mut out = serde_json::Map::new();
        for (sub, cur) in self
            .meta
            .list_topic_cursors(&tn.tenant, &tn.namespace, &tn.topic)
            .await?
        {
            out.insert(
                sub,
                json!({
                    (ts::MARK_DELETE): {
                        (ts::LEDGER_ID): cur.mark_delete.ledger_id,
                        (ts::ENTRY_ID): cur.mark_delete.entry_id,
                    },
                    (ts::INDIVIDUAL_ACKS): cur.individual_acks.len(),
                    (ts::BACKLOG_MESSAGES): entries_after_mark(&cur.mark_delete, &chain, &lasts),
                }),
            );
        }
        Ok(serde_json::Value::Object(out))
    }

    /// Purpose: Ledger chain and last confirmed entry ids for backlog math.
    ///
    /// Steps:
    /// 1. Read Index `ledger_ids` (empty when the topic has no index).
    /// 2. For each id, reuse `cache` or call OL `last_entry_id` (`-1` on error).
    async fn topic_chain_lasts(
        &self,
        tn: &TopicName,
        cache: &mut std::collections::HashMap<u64, i64>,
    ) -> (Vec<u64>, Vec<i64>) {
        let chain = match self.get_index_opt(tn).await {
            Ok(Some(rec)) => rec.value.ledger_ids,
            _ => Vec::new(),
        };
        let mut lasts = Vec::with_capacity(chain.len());
        for &lid in &chain {
            let last = if let Some(v) = cache.get(&lid) {
                *v
            } else {
                let v = self.ol.last_entry_id(lid).await.unwrap_or(-1);
                cache.insert(lid, v);
                v
            };
            lasts.push(last);
        }
        (chain, lasts)
    }

    /// Purpose: Build compact spans for one topic: chain order, last entry, closed flag.
    ///
    /// Steps:
    /// 1. Load the ledger chain from the Owner cache when the topic is loaded;
    ///    otherwise Index `get_index`. Missing chain → empty.
    /// 2. For each id, fetch OL `last_entry_id` and `ledger_is_closed`; any OL error → empty (no unsafe jump).
    /// 3. Mark `closed` only when LedgerMeta is CLOSED. OPEN / IN_RECOVERY stay open so compact cannot jump.
    /// 4. If a CLOSED ledger reports `last=-1`, return empty unless entry 0 is confirmed absent.
    pub(crate) async fn ledger_spans(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
    ) -> Vec<LedgerSpan> {
        let ids = match self.ledger_ids_for_spans(tenant, ns, topic).await {
            Some(ids) if !ids.is_empty() => ids,
            _ => return Vec::new(),
        };
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            let last = match self.ol.last_entry_id(id).await {
                Ok(v) => v,
                Err(_) => return Vec::new(),
            };
            let closed = match self.ol.ledger_is_closed(id).await {
                Ok(v) => v,
                Err(_) => return Vec::new(),
            };
            // A CLOSED last=-1 span would let compact jump; refuse unless entry 0 is confirmed absent.
            if closed && last < 0 {
                match self.ol.entry_confirmed_absent(id, 0).await {
                    Ok(true) => {}
                    Ok(false) | Err(_) => return Vec::new(),
                }
            }
            out.push(LedgerSpan {
                ledger_id: id,
                last_entry_id: last,
                closed,
            });
        }
        out
    }

    /// Purpose: ledger chain for cursor compact, preferring the loaded Owner cache.
    ///
    /// Steps:
    /// 1. If this broker has a ready topic runtime, return [`ManagedLedger::ledger_ids`]
    ///    (memory chain; Meta `get_index` only when that cache is empty).
    /// 2. Else `get_index` for an unloaded topic.
    ///
    /// Returns `None` when the chain cannot be loaded.
    async fn ledger_ids_for_spans(&self, tenant: &str, ns: &str, topic: &str) -> Option<Vec<u64>> {
        let key = format!("{tenant}/{ns}/{topic}");
        if let Some(rt) = self.topic_runtime(&key) {
            return rt.ml.ledger_ids().await.ok();
        }
        match self.meta.get_index(tenant, ns, topic).await {
            Ok(rec) => Some(rec.value.ledger_ids),
            Err(_) => None,
        }
    }

    /// Purpose: Max subscription lag in entries for one physical topic FQN.
    ///
    /// Steps:
    /// 1. No cursors ⇒ 0 (no consumer is behind).
    /// 2. Compute [`entries_after_mark`] per cursor; return the max.
    async fn topic_backlog_messages(
        &self,
        topic: &str,
        cache: &mut std::collections::HashMap<u64, i64>,
    ) -> i64 {
        let Ok(tn) = TopicName::parse(topic) else {
            return 0;
        };
        let Ok(cursors) = self
            .meta
            .list_topic_cursors(&tn.tenant, &tn.namespace, &tn.topic)
            .await
        else {
            return 0;
        };
        if cursors.is_empty() {
            return 0;
        }
        let (chain, lasts) = self.topic_chain_lasts(&tn, cache).await;
        cursors
            .iter()
            .map(|(_, cur)| entries_after_mark(&cur.mark_delete, &chain, &lasts))
            .max()
            .unwrap_or(0)
    }

    /// Purpose: Fill Index chain length, OPEN id, and OPEN LAC for one topic scrape row.
    ///
    /// Steps:
    /// 1. Parse the FQN; leave defaults when parse or Index read fails.
    /// 2. Copy `ledger_ids` length. CLOSED count is every chain id that is not OPEN.
    /// 3. When OPEN is set, reuse `cache` or call OL `last_entry_id`. Unknown/empty is `-1`.
    /// 4. `open_entries` is `lac+1` when `lac >= 0`, else `0`.
    ///
    /// `ledgerId` is a gauge value, not a Prometheus label.
    async fn fill_topic_ledger_gauges(
        &self,
        live: &mut TopicLive,
        cache: &mut std::collections::HashMap<u64, i64>,
    ) {
        let fqn = format!("{}/{}/{}", live.tenant, live.namespace, live.topic);
        let Ok(tn) = TopicName::parse(&fqn) else {
            return;
        };
        let Ok(Some(rec)) = self.get_index_opt(&tn).await else {
            return;
        };
        live.ledger_count = rec.value.ledger_ids.len() as i64;
        live.open_ledger_id = rec.value.open_ledger_id.unwrap_or(0);
        live.closed_ledgers = rec
            .value
            .ledger_ids
            .iter()
            .filter(|id| rec.value.open_ledger_id != Some(**id))
            .count() as i64;
        let Some(open) = rec.value.open_ledger_id else {
            live.open_lac = -1;
            live.open_entries = 0;
            return;
        };
        let lac = if let Some(v) = cache.get(&open) {
            *v
        } else {
            let v = self.ol.last_entry_id(open).await.unwrap_or(-1);
            cache.insert(open, v);
            v
        };
        live.open_lac = lac;
        live.open_entries = if lac >= 0 { lac.saturating_add(1) } else { 0 };
    }

    /// Purpose: Encode `GET /metrics/topics` for locally known and owned topics.
    ///
    /// Steps:
    /// 1. Snapshot every meter FQN plus every loaded topic.
    /// 2. Add owned topic indexes that are neither metered nor loaded so durable cursor backlog is still reported.
    /// 3. Fill per-topic ledger chain / OPEN LAC gauges, then subscription lag from durable cursors.
    /// 4. Roll up namespace (with quota backlog) and tenant series.
    /// 5. Encode Prometheus text with `tenant` / `namespace` / `topic` labels.
    ///
    /// Default `/metrics` does not call this; those labels stay off the process scrape.
    pub async fn metrics_topics_text(&self) -> String {
        let mut lives = self.local_topic_lives();
        self.append_owned_unloaded_topic_lives(&mut lives).await;
        let mut cache = std::collections::HashMap::new();
        for live in &mut lives {
            let fqn = format!("{}/{}/{}", live.tenant, live.namespace, live.topic);
            self.fill_topic_ledger_gauges(live, &mut cache).await;
            live.backlog_messages = self.topic_backlog_messages(&fqn, &mut cache).await;
        }
        let mut backlog = std::collections::BTreeMap::new();
        for t in &lives {
            let ns_id = om_metadata::ns_id(&t.tenant, &t.namespace);
            let policy = self.quota.policy(&ns_id);
            backlog.insert(
                (t.tenant.clone(), t.namespace.clone()),
                (self.quota.backlog(&ns_id), policy.backlog_bytes),
            );
        }
        let (ns, tenants) = rollup(&lives, &backlog);
        encode_topics_text(&lives, &ns, &tenants)
    }

    /// Local topic snapshots: meters plus loaded runtimes with no traffic yet.
    fn local_topic_lives(&self) -> Vec<TopicLive> {
        let mut fqns: std::collections::BTreeSet<String> =
            self.topic_meters.lock().keys().cloned().collect();
        for k in self.topics.lock().keys() {
            fqns.insert(k.clone());
        }
        fqns.into_iter().map(|k| self.topic_live_one(&k)).collect()
    }

    /// Purpose: Include owned indexes that are absent from the local meter/load snapshot.
    ///
    /// Steps:
    /// 1. List Meta indexes; skip FQNs already in `lives`.
    /// 2. Keep topics whose bundle this Broker currently owns.
    /// 3. Push a zero-RED [`TopicLive`] so backlog math can still run.
    ///
    /// Failure: Meta list errors leave `lives` unchanged (scrape stays available).
    async fn append_owned_unloaded_topic_lives(&self, lives: &mut Vec<TopicLive>) {
        let Ok(indexes) = self.meta.list_indexes().await else {
            return;
        };
        let mut seen: std::collections::BTreeSet<String> = lives
            .iter()
            .map(|t| format!("{}/{}/{}", t.tenant, t.namespace, t.topic))
            .collect();
        for (tenant, namespace, topic, _) in indexes {
            let fqn = format!("{tenant}/{namespace}/{topic}");
            if !seen.insert(fqn.clone()) {
                continue;
            }
            let Ok(tn) = TopicName::parse(&fqn) else {
                continue;
            };
            if !self.owns_topic_bundle(&tn) {
                continue;
            }
            lives.push(TopicLive {
                tenant,
                namespace,
                topic,
                ..TopicLive::default()
            });
        }
    }

    /// Purpose: Tenant stats JSON. `local` skips peer fan-out (cluster hop).
    ///
    /// Steps:
    /// 1. Build local counters for indexes / meters under `tenant`.
    /// 2. When `local` is false, GET each peer `?local=true` and sum RED counters.
    /// 3. Inventory (`topicCount`, namespaces) comes from Meta on this Broker.
    pub async fn tenant_stats_json(&self, tenant: &str, local: bool) -> anyhow::Result<String> {
        use crate::keys::topic_stats as ts;
        let local_body = self.tenant_stats_local(tenant).await?;
        if local {
            return Ok(local_body.to_string());
        }
        let mut merged = local_body;
        for peer in self.peer_admin_bases().await? {
            if let Ok(v) = self
                .fetch_peer_json(
                    &peer,
                    &format!(
                        "{}?{}={}",
                        om_admin::tenant_stats(tenant),
                        admin::QUERY_LOCAL,
                        admin::QUERY_TRUE
                    ),
                )
                .await
            {
                merge_counter_fields(&mut merged, &v);
            }
        }
        merged[ts::SCOPE] = json!(ts::SCOPE_CLUSTER);
        stamp_cluster_scope(&mut merged);
        Ok(merged.to_string())
    }

    /// Purpose: Namespace stats JSON. `local` skips peer fan-out.
    ///
    /// Steps: same merge rules as [`Self::tenant_stats_json`], scoped to one namespace.
    pub async fn namespace_stats_json(
        &self,
        tenant: &str,
        ns: &str,
        local: bool,
    ) -> anyhow::Result<String> {
        use crate::keys::topic_stats as ts;
        let local_body = self.namespace_stats_local(tenant, ns).await?;
        if local {
            return Ok(local_body.to_string());
        }
        let mut merged = local_body;
        for peer in self.peer_admin_bases().await? {
            let path = format!(
                "{}?{}={}",
                om_admin::namespace_stats(tenant, ns),
                admin::QUERY_LOCAL,
                admin::QUERY_TRUE
            );
            if let Ok(v) = self.fetch_peer_json(&peer, &path).await {
                merge_counter_fields(&mut merged, &v);
            }
        }
        merged[ts::SCOPE] = json!(ts::SCOPE_CLUSTER);
        stamp_cluster_scope(&mut merged);
        Ok(merged.to_string())
    }

    async fn tenant_stats_local(&self, tenant: &str) -> anyhow::Result<serde_json::Value> {
        use crate::keys::topic_stats as ts;
        let indexes = self.meta.list_indexes().await?;
        let mut ns_names: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for (t, ns, _, _) in &indexes {
            if t == tenant {
                ns_names.insert(ns.clone());
            }
        }
        for live in self.local_topic_lives() {
            if live.tenant == tenant {
                ns_names.insert(live.namespace);
            }
        }
        let mut namespaces = Vec::new();
        let mut produce_ok = 0u64;
        let mut produce_err = 0u64;
        let mut produce_bytes = 0u64;
        let mut consume_messages = 0u64;
        let mut consume_bytes = 0u64;
        let mut unacked = 0i64;
        let mut backlog_messages = 0i64;
        let mut topic_count = 0i64;
        for ns in ns_names {
            let body = self.namespace_stats_local(tenant, &ns).await?;
            produce_ok += body[ts::PRODUCE_OK].as_u64().unwrap_or(0);
            produce_err += body[ts::PRODUCE_ERR].as_u64().unwrap_or(0);
            produce_bytes += body[ts::PRODUCE_BYTES].as_u64().unwrap_or(0);
            consume_messages += body[ts::CONSUME_MESSAGES].as_u64().unwrap_or(0);
            consume_bytes += body[ts::CONSUME_BYTES].as_u64().unwrap_or(0);
            unacked += body[ts::UNACKED].as_i64().unwrap_or(0);
            backlog_messages += body[ts::BACKLOG_MESSAGES].as_i64().unwrap_or(0);
            topic_count += body[ts::TOPIC_COUNT].as_i64().unwrap_or(0);
            namespaces.push(body);
        }
        Ok(json!({
            (ts::TENANT): tenant,
            (ts::SCOPE): ts::SCOPE_LOCAL,
            (stats_keys::BROKER_ID): self.cfg.broker_id,
            (ts::NAMESPACE_COUNT): namespaces.len(),
            (ts::TOPIC_COUNT): topic_count,
            (ts::PRODUCE_OK): produce_ok,
            (ts::PRODUCE_ERR): produce_err,
            (ts::PRODUCE_BYTES): produce_bytes,
            (ts::CONSUME_MESSAGES): consume_messages,
            (ts::CONSUME_BYTES): consume_bytes,
            (ts::UNACKED): unacked,
            (ts::BACKLOG_MESSAGES): backlog_messages,
            (ts::NAMESPACES): namespaces,
        }))
    }

    async fn namespace_stats_local(
        &self,
        tenant: &str,
        ns: &str,
    ) -> anyhow::Result<serde_json::Value> {
        use crate::keys::topic_stats as ts;
        let indexes = self.meta.list_indexes().await?;
        let mut names: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for (t, n, topic, _) in &indexes {
            if t == tenant && n == ns {
                names.insert(topic.clone());
            }
        }
        for live in self.local_topic_lives() {
            if live.tenant == tenant && live.namespace == ns {
                names.insert(live.topic);
            }
        }
        let ns_id = om_metadata::ns_id(tenant, ns);
        let policy = self.quota.policy(&ns_id);
        let mut topics = Vec::new();
        let mut produce_ok = 0u64;
        let mut produce_err = 0u64;
        let mut produce_bytes = 0u64;
        let mut consume_messages = 0u64;
        let mut consume_bytes = 0u64;
        let mut unacked = 0i64;
        let mut backlog_messages = 0i64;
        let mut cache = std::collections::HashMap::new();
        for topic in names {
            let fqn = format!("{tenant}/{ns}/{topic}");
            let live = self.topic_live_one(&fqn);
            let lag = self.topic_backlog_messages(&fqn, &mut cache).await;
            produce_ok += live.produce_ok;
            produce_err += live.produce_err;
            produce_bytes += live.produce_bytes;
            consume_messages += live.consume_messages;
            consume_bytes += live.consume_bytes;
            unacked += live.unacked;
            backlog_messages += lag;
            topics.push(json!({
                (ts::TOPIC): fqn,
                (ts::LOADED_LOCALLY): live.loaded,
                (ts::READY): live.ready,
                (ts::PRODUCE_OK): live.produce_ok,
                (ts::PRODUCE_ERR): live.produce_err,
                (ts::PRODUCE_BYTES): live.produce_bytes,
                (ts::CONSUME_MESSAGES): live.consume_messages,
                (ts::CONSUME_BYTES): live.consume_bytes,
                (ts::UNACKED): live.unacked,
                (ts::SUBSCRIPTIONS): live.subscriptions,
                (ts::BACKLOG_MESSAGES): lag,
            }));
        }
        Ok(json!({
            (ts::TENANT): tenant,
            (ts::NAMESPACE): ns,
            (ts::SCOPE): ts::SCOPE_LOCAL,
            (stats_keys::BROKER_ID): self.cfg.broker_id,
            (ts::TOPIC_COUNT): topics.len(),
            (ts::BACKLOG_BYTES): self.quota.backlog(&ns_id),
            (ts::BACKLOG_LIMIT): policy.backlog_bytes,
            (ts::PUBLISH_RATE_MSG): policy.publish_rate_msg,
            (ts::PRODUCE_OK): produce_ok,
            (ts::PRODUCE_ERR): produce_err,
            (ts::PRODUCE_BYTES): produce_bytes,
            (ts::CONSUME_MESSAGES): consume_messages,
            (ts::CONSUME_BYTES): consume_bytes,
            (ts::UNACKED): unacked,
            (ts::BACKLOG_MESSAGES): backlog_messages,
            (ts::TOPICS): topics,
        }))
    }

    async fn peer_admin_bases(&self) -> anyhow::Result<Vec<String>> {
        let ids = self.meta.list_brokers().await?;
        let mut out = Vec::new();
        for id in ids {
            if id == self.cfg.broker_id {
                continue;
            }
            let Ok(rec) = self.meta.get_node(&id).await else {
                continue;
            };
            if rec.value.status != status::SERVING {
                continue;
            }
            if let Some(base) = rec.value.admin_http.clone().filter(|s| !s.is_empty()) {
                out.push(base);
            }
        }
        Ok(out)
    }

    async fn fetch_peer_json(&self, base: &str, path: &str) -> anyhow::Result<serde_json::Value> {
        let url = format!("{}{path}", base.trim_end_matches('/'));
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        let mut req = client
            .get(&url)
            .header(admin::FORWARD_HEADER, admin::FORWARD_VALUE);
        if !self.cfg.auth_token.is_empty() {
            req = req.header(
                admin::AUTHORIZATION,
                format!("{}{}", admin::BEARER_PREFIX, self.cfg.auth_token),
            );
        }
        let resp = req.send().await?;
        if !resp.status().is_success() {
            anyhow::bail!("peer stats HTTP {}", resp.status());
        }
        Ok(resp.json().await?)
    }

    /// Purpose: Encode Prometheus text for `GET /metrics`.
    ///
    /// Steps:
    /// 1. Snapshot ready/owned/topics/bookie pool/cursor pending/density from live state.
    ///    Owned and topic counts are copied off their mutexes *before* building
    ///    [`GaugeSnapshot`]: a `parking_lot` guard in a struct-literal field lives until
    ///    the whole literal finishes, so a second `topics.lock()` in `density_alert`
    ///    would self-deadlock the scrape worker.
    /// 2. Copy OL Create-refused / Fenced / append-error totals and cursor CAS failures.
    /// 3. Mirror orphan/trim/roll atomics, then [`BrokerMetrics::encode`].
    ///
    /// Reconcile gauges (`om_index_ledger_missing_ol`, `om_orphan_pending`) appear
    /// only after the full reconcile job publishes a successful pass.
    pub fn metrics_text(&self) -> anyhow::Result<String> {
        let status = self.status.lock().clone();
        let pool = self.ol.bookie_pool_stats();
        let (connections, producers, consumers) = self.metrics.live_sessions();
        let (subscriptions, unacked, prefetch) = self.dispatch_backlog();
        let owned = self.owned.lock().len() as i64;
        let topics = self.topics.lock().len() as i64;
        self.metrics
            .sync_orphan_marked(self.orphan_marked.load(Ordering::Relaxed));
        self.metrics.sync_trim_roll(
            self.trim_deleted.load(Ordering::Relaxed),
            self.ledger_rolls.load(Ordering::Relaxed),
        );
        self.metrics.apply_runtime(&self.runtime);
        self.metrics
            .encode(GaugeSnapshot {
                ready: status == status::SERVING,
                draining: status == status::DRAINING,
                owned,
                topics,
                connections,
                producers,
                consumers,
                inflight_produce: self.inflight.load(Ordering::Relaxed),
                subscriptions,
                unacked,
                prefetch,
                rss_bytes: om_admin::rss_bytes(),
                bookie_known: pool.known as i64,
                bookie_writable: pool.writable as i64,
                bookie_highwater: pool.writable_highwater as i64,
                bookie_create_floor: self
                    .ol
                    .create_capacity_floor(self.cfg.quorum.e as usize, self.cfg.quorum.qa as usize)
                    as i64,
                cursor_pending: self.flush.pending_events() as i64,
                cursor_cas_conflicts: self.flush.cas_conflicts(),
                density_alert: self.load.over_density(topics as i32),
                create_refused: self.ol.create_refused_total(),
                fenced: self.ol.fenced_total(),
                ol_append_errors: self.ol.append_errors_total(),
                entry_cache_hits: self.entry_cache.hits(),
                entry_cache_misses: self.entry_cache.misses(),
                entry_cache_bytes: self.entry_cache.bytes() as i64,
                entry_cache_entries: self.entry_cache.len() as i64,
            })
            .map_err(|e| anyhow::anyhow!(e))
    }

    /// Purpose: Sum subscription, unacked, and prefetch counts across loaded topics.
    ///
    /// Steps:
    /// 1. Walk every loaded topic's subscription map.
    /// 2. Add each dispatcher's pending unacked entries and prefetch depth.
    ///
    /// Returns `(subscriptions, unacked, prefetch)` with no topic labels.
    fn dispatch_backlog(&self) -> (i64, i64, i64) {
        let mut subscriptions = 0i64;
        let mut unacked = 0i64;
        let mut prefetch = 0i64;
        for rt in self.topics.lock().values() {
            for sr in rt.subs.lock().values() {
                subscriptions += 1;
                unacked += sr.disp.pending_len() as i64;
                prefetch += sr.disp.prefetch_len() as i64;
            }
        }
        (subscriptions, unacked, prefetch)
    }

    /// Purpose: Build compact JSON counters for admin `/stats`.
    ///
    /// Steps:
    /// 1. Snapshot owned-bundle count and status string under their locks.
    /// 2. Snapshot OL bookie pool known/writable/high-water and Create floor (design/20 §3.1, design/07).
    /// 3. Emit brokerId, status, owned, produce counters, topics, idempotentHit, orphanMarked, bookie pool, trimDeleted, ledgerRolls.
    pub fn stats_json(&self) -> String {
        let owned = self.owned.lock().len();
        let status = self.status.lock().clone();
        let pool = self.ol.bookie_pool_stats();
        json!({
            (stats_keys::BROKER_ID): self.cfg.broker_id,
            (stats_keys::STATUS): status,
            (stats_keys::OWNED): owned,
            (stats_keys::PRODUCE_OK): self.produce_ok.load(Ordering::Relaxed),
            (stats_keys::PRODUCE_ERR): self.produce_err.load(Ordering::Relaxed),
            (stats_keys::NOT_OWNER): self.not_owner.load(Ordering::Relaxed),
            (stats_keys::TOPICS): self.topics.lock().len(),
            (stats_keys::IDEMPOTENT_HIT): self.idempotent_hit.load(Ordering::Relaxed),
            (stats_keys::ORPHAN_MARKED): self.orphan_marked.load(Ordering::Relaxed),
            (stats_keys::BOOKIE_KNOWN): pool.known,
            (stats_keys::BOOKIE_WRITABLE): pool.writable,
            (stats_keys::BOOKIE_WRITABLE_HIGHWATER): pool.writable_highwater,
            (stats_keys::BOOKIE_CREATE_FLOOR): self.ol.create_capacity_floor(
                self.cfg.quorum.e as usize,
                self.cfg.quorum.qa as usize,
            ),
            (stats_keys::TRIM_DELETED): self.trim_deleted.load(Ordering::Relaxed),
            (stats_keys::LEDGER_ROLLS): self.ledger_rolls.load(Ordering::Relaxed),
        })
        .to_string()
    }

    /// Purpose: Per-connection OM wire loop—dispatch Connect / Lookup / Producer / Send / Subscribe / Flow / Ack / Nack frames.
    ///
    /// Steps:
    /// 1. Split the TCP stream; allocate [`ConnSession`] (producer/consumer maps + Send pipeline semaphore).
    /// 2. Read frames forever and dispatch via [`Self::dispatch_frame`].
    /// 3. On connection end, detach all consumer Arcs from topic dispatchers (peer close / IO error).
    async fn serve_conn(self: Arc<Self>, stream: TcpStream) -> anyhow::Result<()> {
        let (r, w) = stream.into_split();
        let mut r = BufReader::new(r);
        let mut sess = ConnSession::new(w, Arc::clone(&self.metrics));
        self.metrics.conn_open();
        let result = async {
            loop {
                let fr = read_frame(&mut r).await?;
                self.dispatch_frame(&mut sess, fr).await?;
            }
        }
        .await;
        let leftover_producers = sess.producers.len() as i64;
        let leftover_consumers = sess.consumers.len() as i64;
        self.detach_conn_consumers(&mut sess);
        self.metrics.producer_close_n(leftover_producers);
        self.metrics.consumer_close_n(leftover_consumers);
        self.metrics.conn_close();
        result
    }

    /// Route one decoded wire frame to the matching connection handler.
    ///
    /// Steps: match `Header.type` → handler; unknown types get UnsupportedVersion.
    async fn dispatch_frame(
        self: &Arc<Self>,
        sess: &mut ConnSession,
        fr: Frame,
    ) -> anyhow::Result<()> {
        let op = fr.header.type_.clone();
        let started = std::time::Instant::now();
        sess.current_op = op.clone();
        self.metrics.wire_request(&op);
        let result = match op.as_str() {
            types::CONNECT => self.on_connect(sess, &fr).await,
            types::PING => self.on_ping(sess, &fr).await,
            types::LOOKUP => self.on_lookup(sess, &fr).await,
            types::PRODUCER => self.on_producer(sess, &fr).await,
            types::SEND => self.on_send(sess, fr).await,
            types::BATCH_SEND => self.on_batch_send(sess, fr).await,
            types::SUBSCRIBE => self.on_subscribe(sess, &fr).await,
            types::FLOW => self.on_flow(sess, &fr).await,
            types::NACK => self.on_nack(sess, &fr).await,
            types::ACK => self.on_ack(sess, &fr).await,
            types::CLOSE_PRODUCER => self.on_close_producer(sess, &fr).await,
            types::CLOSE_CONSUMER => self.on_close_consumer(sess, &fr).await,
            _ => self.on_unsupported(sess, &fr).await,
        };
        self.metrics.observe_wire(&op, started.elapsed());
        result
    }

    /// Authenticate Connect and reply Connected or AuthFailed.
    ///
    /// Steps:
    /// 1. Read optional `authToken` from the Connect body.
    /// 2. If a broker token is configured and does not match, reply AuthFailed with no body.
    /// 3. Otherwise reply Connected with protocol / max size / server version.
    async fn on_connect(
        self: &Arc<Self>,
        sess: &mut ConnSession,
        fr: &Frame,
    ) -> anyhow::Result<()> {
        let body = frame_body(fr);
        let token = body_str(&body, fields::AUTH_TOKEN, "");
        let auth_ok = self.cfg.auth_token.is_empty() || token == self.cfg.auth_token;
        let (broker_err, reply_body) = if auth_ok {
            (
                None,
                Some(json!({
                    (fields::PROTOCOL_VERSION): 1,
                    (fields::MAX_MESSAGE_SIZE): 5 << 20,
                    (fields::SERVER_VERSION): defaults::SERVER_VERSION,
                })),
            )
        } else {
            (Some(err::AUTH_FAILED), None)
        };
        sess.write_header(&wire_reply(
            types::CONNECTED,
            fr.header.request_id,
            broker_err,
            reply_body,
        ))
        .await
    }

    /// Reply Pong to Ping (keepalive).
    async fn on_ping(self: &Arc<Self>, sess: &mut ConnSession, fr: &Frame) -> anyhow::Result<()> {
        sess.write_header(&wire_reply(types::PONG, fr.header.request_id, None, None))
            .await
    }

    /// Resolve topic owner URL via [`Self::lookup`].
    ///
    /// Steps: parse topic → lookup → LookupResponse with `brokerUrl` or Unavailable.
    async fn on_lookup(self: &Arc<Self>, sess: &mut ConnSession, fr: &Frame) -> anyhow::Result<()> {
        let topic = fr
            .header
            .body
            .as_ref()
            .map(|b| body_str(b, fields::TOPIC, ""))
            .unwrap_or("");
        let (url, broker_err) = match self.lookup(topic).await {
            Ok(u) => (u, None),
            Err(_) => (String::new(), Some(err::UNAVAILABLE)),
        };
        sess.write_header(&wire_reply(
            types::LOOKUP_RESPONSE,
            fr.header.request_id,
            broker_err,
            Some(json!({
                (fields::TOPIC): topic,
                (fields::BROKER_URL): url,
            })),
        ))
        .await
    }

    /// Register a producer id on this connection and ensure the topic is loaded.
    ///
    /// Steps:
    /// 1. Parse topic; if `requireExisting` and the index is missing → `TopicNotFound`.
    /// 2. Load runtime (NotOwner / Unavailable / InvalidFrame).
    /// 3. Assign `producerId` if `0`; reject duplicate id with ProducerBusy.
    /// 4. Insert into connection map; reply ProducerSuccess.
    async fn on_producer(
        self: &Arc<Self>,
        sess: &mut ConnSession,
        fr: &Frame,
    ) -> anyhow::Result<()> {
        let body = frame_body(fr);
        let topic = body_str(&body, fields::TOPIC, "");
        let name = body_str(&body, fields::PRODUCER_NAME, "");
        let idem = body_bool(&body, fields::ENABLE_IDEMPOTENCY);
        let require_existing = body_bool(&body, fields::REQUIRE_EXISTING);
        let mut pid = body_u64(&body, fields::PRODUCER_ID);

        let mut broker_err = match TopicName::parse(topic) {
            Ok(tn) => {
                if require_existing {
                    match self.topic_index_exists(&tn).await {
                        Ok(false) => Some(err::TOPIC_NOT_FOUND),
                        Err(_) => Some(err::UNAVAILABLE),
                        Ok(true) => match self.get_or_load_topic(&tn).await {
                            Ok(_) => None,
                            Err(e) => Some(load_topic_err(&e)),
                        },
                    }
                } else {
                    match self.get_or_load_topic(&tn).await {
                        Ok(_) => None,
                        Err(e) => Some(load_topic_err(&e)),
                    }
                }
            }
            Err(_) => Some(err::INVALID_FRAME),
        };

        if broker_err.is_none() {
            // Allocate a producer id.
            pid = sess.take_producer_id(pid);
            if sess.producers.contains_key(&pid) {
                broker_err = Some(err::PRODUCER_BUSY);
            } else {
                // Insert the producer id.
                sess.producers
                    .insert(pid, (topic.into(), name.into(), idem));
                // Record the producer id.
                sess.note_producer_id(pid);
                self.metrics.producer_open();
            }
        }

        // Write ProducerSuccess.
        sess.write_header(&wire_reply(
            types::PRODUCER_SUCCESS,
            fr.header.request_id,
            broker_err,
            Some(json!({
                (fields::PRODUCER_ID): pid,
                (fields::PRODUCER_NAME): name,
            })),
        ))
        .await
    }

    /// Submit one Send to the bounded produce pool; reply on the shared write half.
    ///
    /// Steps:
    /// 1. Resolve producer from the connection map (missing id → empty topic/name).
    /// 2. Acquire a per-connection Send pipeline permit.
    /// 3. Enqueue a [`ProduceJob`] on [`Self::produce_pool`] (waits if the queue is full).
    /// 4. Return immediately so the read loop stays unblocked; workers write receipt/error.
    async fn on_send(self: &Arc<Self>, sess: &mut ConnSession, fr: Frame) -> anyhow::Result<()> {
        let body = frame_body(&fr);
        let pid = body_u64(&body, fields::PRODUCER_ID);
        let seq = body_u64(&body, fields::SEQUENCE_ID);
        let req_id = fr.header.request_id;
        let (topic, name, idem) = sess.producers.get(&pid).cloned().unwrap_or_default();
        let payload = fr.payload;
        let header = match MessageHeader::from_body(&body) {
            Ok(h) => h,
            Err(e) => {
                return sess
                    .write_header(&wire_reply(
                        types::SEND_ERROR,
                        req_id,
                        Some(err::INVALID_FRAME),
                        Some(json!({
                            (fields::PRODUCER_ID): pid,
                            (fields::SEQUENCE_ID): seq,
                            (fields::CODE): err::INVALID_FRAME,
                            (fields::MESSAGE): e.to_string(),
                        })),
                    ))
                    .await;
            }
        };
        let permit = sess.send_limit.clone().acquire_owned().await?;
        let job = ProduceWork::Single(ProduceJob {
            broker: Arc::clone(self),
            write: Arc::clone(&sess.write),
            topic,
            name,
            seq,
            idem,
            payload,
            header,
            pid,
            req_id,
            _permit: permit,
        });
        self.produce_pool
            .submit(job)
            .await
            .map_err(|_| anyhow::anyhow!("produce pool shut down"))?;
        Ok(())
    }

    /// Submit one BatchSend: N messages → one packed ledger entry; one reply.
    ///
    /// Steps:
    /// 1. Parse `messages[]` + split frame payload by `payloadLen` ([`om_wire::unpack_batch_payload`]).
    /// 2. Resolve producer; acquire **1** Send pipeline permit.
    /// 3. Enqueue [`ProduceWork::Batch`] on the produce pool.
    /// 4. Return so the read loop stays unblocked.
    ///
    /// Failure: invalid batch framing → InvalidFrame reply; pool shutdown → error.
    async fn on_batch_send(
        self: &Arc<Self>,
        sess: &mut ConnSession,
        fr: Frame,
    ) -> anyhow::Result<()> {
        let body = frame_body(&fr);
        let pid = body_u64(&body, fields::PRODUCER_ID);
        let req_id = fr.header.request_id;
        let reply_invalid = |msg: String| {
            wire_reply(
                types::BATCH_SEND_ERROR,
                req_id,
                Some(err::INVALID_FRAME),
                Some(json!({
                    (fields::PRODUCER_ID): pid,
                    (fields::CODE): err::INVALID_FRAME,
                    (fields::MESSAGE): msg,
                    (fields::RESULTS): Value::Array(vec![]),
                })),
            )
        };
        let (items, bodies) = match parse_batch_send_frame(&body, &fr.payload) {
            Ok(v) => v,
            Err(e) => return sess.write_header(&reply_invalid(e.to_string())).await,
        };
        let payloads = match unpack_batch_bytes(&bodies, &items) {
            Ok(v) => v,
            Err(e) => return sess.write_header(&reply_invalid(e.to_string())).await,
        };
        let (topic, name, idem) = sess.producers.get(&pid).cloned().unwrap_or_default();
        let messages: Vec<(u64, MessageHeader, Bytes)> = items
            .into_iter()
            .zip(payloads)
            .map(|(it, p)| (it.sequence_id, it.header, p))
            .collect();
        let permit = sess.send_limit.clone().acquire_owned().await?;
        self.produce_pool
            .submit(ProduceWork::Batch(BatchProduceJob {
                broker: Arc::clone(self),
                write: Arc::clone(&sess.write),
                topic,
                name,
                idem,
                messages,
                pid,
                req_id,
                _permit: permit,
            }))
            .await
            .map_err(|_| anyhow::anyhow!("produce pool shut down"))?;
        Ok(())
    }

    /// Attach a consumer to a subscription dispatcher and start the delivery pump.
    ///
    /// Steps:
    /// 1. If `requireExisting` and the topic index is missing → `TopicNotFound`.
    /// 2. Load topic (NotOwner / Unavailable → SubscribeSuccess).
    /// 3. Assign `consumerId` if `0`; reject duplicate with ConsumerBusy.
    /// 4. Ensure subscription (mode mismatch → IncompatibleSubscriptionMode; other → Unavailable).
    /// 5. Build ConsumerState, subscribe dispatcher, spawn MESSAGE writer; reply SubscribeSuccess.
    async fn on_subscribe(
        self: &Arc<Self>,
        sess: &mut ConnSession,
        fr: &Frame,
    ) -> anyhow::Result<()> {
        let body = frame_body(fr);
        let topic = body_str(&body, fields::TOPIC, "");
        let sub = body_str(&body, fields::SUBSCRIPTION, defaults::SUBSCRIPTION);
        let mode = body_str(&body, fields::MODE, modes::EXCLUSIVE);
        let initial = body_str(&body, fields::INITIAL_POSITION, initial_position::EARLIEST);
        let require_existing = body_bool(&body, fields::REQUIRE_EXISTING);
        let mut cid = body_u64(&body, fields::CONSUMER_ID);
        let req_id = fr.header.request_id;

        // Parse the topic name.
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        if require_existing {
            match self.topic_index_exists(&tn).await {
                Ok(false) => {
                    return sess
                        .write_header(&wire_reply(
                            types::SUBSCRIBE_SUCCESS,
                            req_id,
                            Some(err::TOPIC_NOT_FOUND),
                            None,
                        ))
                        .await;
                }
                Err(_) => {
                    return sess
                        .write_header(&wire_reply(
                            types::SUBSCRIBE_SUCCESS,
                            req_id,
                            Some(err::UNAVAILABLE),
                            None,
                        ))
                        .await;
                }
                Ok(true) => {}
            }
        }
        // Get or load the topic runtime.
        let rt = match self.get_or_load_topic(&tn).await {
            Ok(rt) => rt,
            Err(e) => {
                return sess
                    .write_header(&wire_reply(
                        types::SUBSCRIBE_SUCCESS,
                        req_id,
                        Some(load_topic_err(&e)),
                        None,
                    ))
                    .await;
            }
        };

        cid = sess.take_consumer_id(cid);
        let broker_err = if sess.consumers.contains_key(&cid) {
            Some(err::CONSUMER_BUSY)
        } else {
            // Create the subscription.
            let sub_rt = match self
                .get_or_create_subscription(&rt, sub, mode, initial)
                .await
            {
                Ok(s) => s,
                Err(e) if e.to_string().contains(fail::MODE_MISMATCH) => {
                    return sess
                        .write_header(&wire_reply(
                            types::SUBSCRIBE_SUCCESS,
                            req_id,
                            Some(err::INCOMPATIBLE_SUBSCRIPTION_MODE),
                            Some(json!({
                                (fields::CONSUMER_ID): cid,
                                (fields::SUBSCRIPTION): sub,
                            })),
                        ))
                        .await;
                }
                Err(_) => {
                    return sess
                        .write_header(&wire_reply(
                            types::SUBSCRIBE_SUCCESS,
                            req_id,
                            Some(err::UNAVAILABLE),
                            None,
                        ))
                        .await;
                }
            };

            let (tx, mut rx) = mpsc::channel::<Delivered>(4096);
            let priority = body_i64(&body, fields::PRIORITY) as i32;
            let key_ranges = parse_key_ranges(body.get(fields::KEY_RANGES));
            // Create consumer state.
            let cs = Arc::new(Mutex::new(ConsumerState {
                id: cid,
                sub: sub.into(),
                permits: 0,
                tx,
                read: Position {
                    ledger_id: 0,
                    entry_id: -1,
                },
                mode: mode.into(),
                started: false,
                priority,
                key_ranges,
            }));

            // Attach the consumer.
            if sub_rt.disp.subscribe(Arc::clone(&cs)).is_err() {
                Some(err::CONSUMER_BUSY)
            } else {
                // Insert the consumer id.
                sess.consumers
                    .insert(cid, (topic.into(), sub.to_string(), Arc::clone(&cs)));
                // Record the consumer id.
                sess.note_consumer_id(cid);
                self.metrics.consumer_open();
                let write = Arc::clone(&sess.write);
                let metrics_broker = Arc::clone(self);
                let topic_fqn = tn.as_str();
                // Start writing messages to the consumer.
                tokio::spawn(async move {
                    let batch_max = consume_write_batch();
                    while let Some(first) = rx.recv().await {
                        let mut batch = Vec::with_capacity(batch_max);
                        batch.push(first);
                        while batch.len() < batch_max {
                            match rx.try_recv() {
                                Ok(more) => batch.push(more),
                                Err(_) => break,
                            }
                        }
                        let mut raw = Vec::new();
                        let mut wrote: Vec<(usize, u32)> = Vec::with_capacity(batch.len());
                        for d in &batch {
                            let mut body = json!({
                                (fields::CONSUMER_ID): cid,
                                (fields::LEDGER_ID): d.ledger_id,
                                (fields::ENTRY_ID): d.entry_id,
                                (fields::REDELIVERY): d.redelivery,
                            });
                            if d.num_messages > 1 {
                                body[fields::NUM_MESSAGES] = json!(d.num_messages);
                                if !d.ack_set.is_empty() {
                                    body[fields::ACK_SET] = json!(d.ack_set);
                                }
                            } else {
                                if let Some(bi) = d.batch_index {
                                    body[fields::BATCH_INDEX] = json!(bi);
                                }
                                if let Some(obj) = body.as_object_mut() {
                                    d.header.write_into(obj);
                                }
                            }
                            let header = wire_reply(types::MESSAGE, 0, None, Some(body));
                            match encode(&header, &d.payload) {
                                Ok(frame) => {
                                    raw.extend_from_slice(&frame);
                                    wrote.push((d.payload.len(), d.redelivery));
                                }
                                Err(_) => break,
                            }
                        }
                        if raw.is_empty() {
                            continue;
                        }
                        let mut w = write.lock().await;
                        if write_raw(&mut *w, &raw).await.is_ok() {
                            for ((nbytes, redelivery), d) in wrote.iter().zip(batch.iter()) {
                                let n = d.num_messages.max(1);
                                metrics_broker.metrics.consume_messages(
                                    *nbytes as u64,
                                    *redelivery,
                                    n,
                                );
                                metrics_broker.topic_meters_for(&topic_fqn).consume_n(
                                    *nbytes as u64,
                                    *redelivery,
                                    n,
                                );
                            }
                        }
                    }
                });
                None
            }
        };

        // Write SubscribeSuccess.
        sess.write_header(&wire_reply(
            types::SUBSCRIBE_SUCCESS,
            req_id,
            broker_err,
            Some(json!({ (fields::CONSUMER_ID): cid })),
        ))
        .await
    }

    /// Credit Flow permits to the consumer's subscription dispatcher.
    ///
    /// Steps: resolve consumer → load topic/sub → `Dispatcher::flow`; missing state is a no-op.
    async fn on_flow(self: &Arc<Self>, sess: &mut ConnSession, fr: &Frame) -> anyhow::Result<()> {
        let body = frame_body(fr);
        let cid = body_u64(&body, fields::CONSUMER_ID);
        let permits = body_i64(&body, fields::PERMITS) as i32;
        let Some((topic, sub, cs)) = sess.consumers.get(&cid) else {
            return Ok(());
        };
        let Ok(tn) = TopicName::parse(topic) else {
            return Ok(());
        };
        let Ok(rt) = self.get_or_load_topic(&tn).await else {
            return Ok(());
        };
        if let Some(sr) = rt.get_sub(sub) {
            sr.disp.flow(cs, permits);
        }
        Ok(())
    }

    /// Negative-ack: re-read entry and ask dispatcher to redeliver.
    ///
    /// Steps:
    /// 1. Resolve consumer / topic / subscription; missing state is a no-op.
    /// 2. Read the nacked entry; take Broker-stored redelivery (else client `redelivery`).
    /// 3. Clear Shared pending (keep the redelivery count and packed `ackSet`), then always re-queue.
    ///
    /// Overflow is **not** written to a DLQ topic; an enabled client SDK does that using
    /// `Message.redelivery`.
    async fn on_nack(self: &Arc<Self>, sess: &mut ConnSession, fr: &Frame) -> anyhow::Result<()> {
        self.metrics.nack();
        let body = frame_body(fr);
        let cid = body_u64(&body, fields::CONSUMER_ID);
        let Some((topic, sub, _cs)) = sess.consumers.get(&cid).cloned() else {
            return Ok(());
        };
        let Ok(tn) = TopicName::parse(&topic) else {
            return Ok(());
        };
        self.topic_meters_for(&tn.as_str()).nack();
        let Ok(rt) = self.get_or_load_topic(&tn).await else {
            return Ok(());
        };
        let Some(sr) = rt.get_sub(&sub) else {
            return Ok(());
        };

        let lid = body_u64(&body, fields::LEDGER_ID);
        let eid = body_u64(&body, fields::ENTRY_ID);
        let client_prev = body_u64(&body, fields::REDELIVERY) as u32;
        let prev = sr.disp.redelivery_count(lid, eid).unwrap_or(client_prev);
        let Ok(payload) = rt.ml.read_entry(lid, eid).await else {
            return Ok(());
        };
        let ack_set = sr.disp.batch_ack_set(lid, eid);
        let d = Delivered {
            ledger_id: lid,
            entry_id: eid,
            payload,
            header: MessageHeader::default(),
            redelivery: prev,
            batch_index: None,
            num_messages: 0,
            ack_set,
        };
        // Drop from pending so ackTimeout cannot double-queue the same entry.
        // Keep redelivery_counts: nack_redeliver increments from the stored value.
        sr.disp
            .clear_pending_keep_redelivery(om_metadata::Position {
                ledger_id: lid,
                entry_id: eid as i64,
            });
        sr.disp.nack_redeliver(d);
        Ok(())
    }

    /// Enqueue cumulative/individual acks into [`CursorFlusher`] and clear Shared pending.
    ///
    /// Steps:
    /// 1. Resolve consumer / topic / subscription when present (missing state skips enqueue).
    /// 2. Cumulative: enqueue cursor advance; clear Shared/Key_Shared pending ≤ that position;
    ///    release recorded namespace backlog bytes for entries ≤ that position (once).
    /// 3. Individual: clear each pending entry, release that entry's backlog bytes once, and
    ///    enqueue individual cursor updates.
    /// 4. Reply `AckResponse` only when `request_id != 0` (fire-and-forget acks skip the reply
    ///    so the client does not decode a useless twin frame per message).
    async fn on_ack(self: &Arc<Self>, sess: &mut ConnSession, fr: &Frame) -> anyhow::Result<()> {
        self.metrics.ack();
        let body = frame_body(fr);
        let cid = body_u64(&body, fields::CONSUMER_ID);

        if let Some((topic, sub, _cs)) = sess.consumers.get(&cid).cloned() {
            if let Ok(tn) = TopicName::parse(&topic) {
                self.topic_meters_for(&tn.as_str()).ack();
                if let Ok(rt) = self.get_or_load_topic(&tn).await {
                    let sr = rt.get_sub(&sub);
                    // Deleted subscriptions must not recreate a cursor via a late Ack flush.
                    if sr.is_some() {
                        if let Some(cum) = body.get(fields::CUMULATIVE) {
                            let pos = position_from_json(cum);
                            if let Some(sr) = &sr {
                                sr.disp.ack_cumulative_pending(pos.clone());
                                sr.disp.note_cumulative_ack(pos.clone());
                            }
                            self.quota.release_acked_cumulative(
                                &tn.as_str(),
                                pos.ledger_id,
                                pos.entry_id,
                            );
                            self.flush
                                .enqueue(&tn.tenant, &tn.namespace, &tn.topic, &sub, pos);
                        }
                        if let Some(inds) = body.get(fields::INDIVIDUAL).and_then(|v| v.as_array())
                        {
                            for ind in inds {
                                let pos = position_from_json(ind);
                                let batch_index = ind
                                    .get(fields::BATCH_INDEX)
                                    .and_then(|v| v.as_u64())
                                    .map(|n| n as u32);
                                let ack_set = parse_ack_set(ind);
                                if let Some(sr) = &sr {
                                    if !sr.disp.ack_individual_pending(
                                        pos.clone(),
                                        batch_index,
                                        &ack_set,
                                    ) {
                                        // Partial packed ack: keep the entry pending; do not persist.
                                        continue;
                                    }
                                }
                                self.quota.release_acked_entry(
                                    &tn.as_str(),
                                    pos.ledger_id,
                                    pos.entry_id,
                                );
                                self.flush.enqueue_individual(
                                    &tn.tenant,
                                    &tn.namespace,
                                    &tn.topic,
                                    &sub,
                                    pos,
                                );
                            }
                        }
                    }
                }
            }
        }

        // request_id 0 = unassociated / pipelined fire-and-forget (wire 21); no AckResponse.
        if fr.header.request_id == 0 {
            return Ok(());
        }
        sess.write_header(&wire_reply(
            types::ACK_RESPONSE,
            fr.header.request_id,
            None,
            Some(json!({ (fields::CONSUMER_ID): cid })),
        ))
        .await
    }

    /// Drop a producer id from this connection.
    ///
    /// Steps:
    /// 1. Read `producerId` from the body.
    /// 2. Remove it from the session map (missing id is a no-op; close is idempotent).
    /// 3. Reply `CloseProducerSuccess` echoing the id.
    async fn on_close_producer(
        self: &Arc<Self>,
        sess: &mut ConnSession,
        fr: &Frame,
    ) -> anyhow::Result<()> {
        let pid = body_u64(&frame_body(fr), fields::PRODUCER_ID);
        if sess.producers.remove(&pid).is_some() {
            self.metrics.producer_close_n(1);
        }
        sess.write_header(&wire_reply(
            types::CLOSE_PRODUCER_SUCCESS,
            fr.header.request_id,
            None,
            Some(json!({ (fields::PRODUCER_ID): pid })),
        ))
        .await
    }

    /// Detach one consumer from this connection and its subscription dispatcher.
    ///
    /// Steps:
    /// 1. Read `consumerId` and take the session entry (missing id is a no-op).
    /// 2. Unsubscribe the consumer Arc from the topic dispatcher so Exclusive can attach again.
    /// 3. Reply `CloseConsumerSuccess` echoing the id.
    ///
    /// The per-consumer Message writer exits when the last `ConsumerState` Arc drops and its
    /// delivery channel closes.
    async fn on_close_consumer(
        self: &Arc<Self>,
        sess: &mut ConnSession,
        fr: &Frame,
    ) -> anyhow::Result<()> {
        let cid = body_u64(&frame_body(fr), fields::CONSUMER_ID);
        if let Some((topic, sub, cs)) = sess.consumers.remove(&cid) {
            self.metrics.consumer_close_n(1);
            if let Ok(tn) = TopicName::parse(&topic) {
                let key = tn.as_str();
                if let Some(rt) = self.topics.lock().get(&key).cloned() {
                    if let Some(sr) = rt.get_sub(&sub) {
                        sr.disp.unsubscribe(&cs);
                    }
                }
            }
        }
        sess.write_header(&wire_reply(
            types::CLOSE_CONSUMER_SUCCESS,
            fr.header.request_id,
            None,
            Some(json!({ (fields::CONSUMER_ID): cid })),
        ))
        .await
    }

    /// Echo UnsupportedVersion for unrecognized frame types.
    async fn on_unsupported(
        self: &Arc<Self>,
        sess: &mut ConnSession,
        fr: &Frame,
    ) -> anyhow::Result<()> {
        sess.write_header(&wire_reply(
            fr.header.type_.as_str(),
            fr.header.request_id,
            Some(err::UNSUPPORTED_VERSION),
            None,
        ))
        .await
    }

    /// Detach all connection-local consumers from their subscription dispatchers.
    fn detach_conn_consumers(self: &Arc<Self>, sess: &mut ConnSession) {
        for (_, (topic, sub, cs)) in sess.consumers.drain() {
            if let Ok(tn) = TopicName::parse(&topic) {
                let key = tn.as_str();
                if let Some(rt) = self.topics.lock().get(&key).cloned() {
                    if let Some(sr) = rt.get_sub(&sub) {
                        sr.disp.unsubscribe(&cs);
                    }
                }
            }
        }
    }
}

/// Purpose: After cluster merge, mark nested namespace/topic objects `scope=cluster`.
///
/// Steps: walk `namespaces[]` and `topics[]`; rewrite `scope` when the object already has it.
fn stamp_cluster_scope(v: &mut serde_json::Value) {
    use crate::keys::topic_stats as ts;
    let Some(obj) = v.as_object_mut() else {
        return;
    };
    if obj.contains_key(ts::SCOPE) {
        obj.insert(ts::SCOPE.to_string(), json!(ts::SCOPE_CLUSTER));
    }
    if let Some(Value::Array(arr)) = obj.get_mut(ts::NAMESPACES) {
        for item in arr {
            stamp_cluster_scope(item);
        }
    }
    if let Some(Value::Array(arr)) = obj.get_mut(ts::TOPICS) {
        for item in arr {
            stamp_cluster_scope(item);
        }
    }
}

/// Purpose: Sum RED counters from a peer stats JSON into `dst`.
///
/// Steps:
/// 1. Add scalar produce/consume/unacked fields.
/// 2. Recurse into `namespaces[]` / `topics[]` matched by name.
fn merge_counter_fields(dst: &mut serde_json::Value, src: &serde_json::Value) {
    use crate::keys::topic_stats as ts;
    const UKEYS: &[&str] = &[
        ts::PRODUCE_OK,
        ts::PRODUCE_ERR,
        ts::PRODUCE_BYTES,
        ts::CONSUME_MESSAGES,
        ts::CONSUME_BYTES,
        ts::ACK,
        ts::NACK,
        ts::REDELIVER,
    ];
    for k in UKEYS {
        if dst.get(*k).is_some() || src.get(*k).is_some() {
            let a = dst.get(*k).and_then(|v| v.as_u64()).unwrap_or(0);
            let b = src.get(*k).and_then(|v| v.as_u64()).unwrap_or(0);
            dst[*k] = json!(a + b);
        }
    }
    if dst.get(ts::UNACKED).is_some() || src.get(ts::UNACKED).is_some() {
        let a = dst.get(ts::UNACKED).and_then(|v| v.as_i64()).unwrap_or(0);
        let b = src.get(ts::UNACKED).and_then(|v| v.as_i64()).unwrap_or(0);
        dst[ts::UNACKED] = json!(a + b);
    }
    if dst.get(ts::SUBSCRIPTIONS).is_some() || src.get(ts::SUBSCRIPTIONS).is_some() {
        let a = dst
            .get(ts::SUBSCRIPTIONS)
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let b = src
            .get(ts::SUBSCRIPTIONS)
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        dst[ts::SUBSCRIPTIONS] = json!(a + b);
    }
    if dst.get(ts::PREFETCH).is_some() || src.get(ts::PREFETCH).is_some() {
        let a = dst.get(ts::PREFETCH).and_then(|v| v.as_i64()).unwrap_or(0);
        let b = src.get(ts::PREFETCH).and_then(|v| v.as_i64()).unwrap_or(0);
        dst[ts::PREFETCH] = json!(a + b);
    }
    if dst.get(ts::BACKLOG_BYTES).is_some() || src.get(ts::BACKLOG_BYTES).is_some() {
        let a = dst
            .get(ts::BACKLOG_BYTES)
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let b = src
            .get(ts::BACKLOG_BYTES)
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        dst[ts::BACKLOG_BYTES] = json!(a + b);
    }
    // Cursor lag is cluster-visible; take max so peer fan-out does not double-count.
    if dst.get(ts::BACKLOG_MESSAGES).is_some() || src.get(ts::BACKLOG_MESSAGES).is_some() {
        let a = dst
            .get(ts::BACKLOG_MESSAGES)
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let b = src
            .get(ts::BACKLOG_MESSAGES)
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        dst[ts::BACKLOG_MESSAGES] = json!(a.max(b));
    }
    merge_named_array(dst, src, ts::NAMESPACES, ts::NAMESPACE);
    merge_named_array(dst, src, ts::TOPICS, ts::TOPIC);
}

fn merge_named_array(
    dst: &mut serde_json::Value,
    src: &serde_json::Value,
    arr_key: &str,
    name_key: &str,
) {
    let Some(src_arr) = src.get(arr_key).and_then(|v| v.as_array()) else {
        return;
    };
    let Some(dst_arr) = dst.get_mut(arr_key).and_then(|v| v.as_array_mut()) else {
        return;
    };
    for item in src_arr {
        let Some(name) = item.get(name_key).and_then(|v| v.as_str()) else {
            continue;
        };
        if let Some(existing) = dst_arr
            .iter_mut()
            .find(|d| d.get(name_key).and_then(|v| v.as_str()) == Some(name))
        {
            merge_counter_fields(existing, item);
        } else {
            dst_arr.push(item.clone());
        }
    }
}

/// Connection-scoped producer/consumer maps and the shared write half.
struct ConnSession {
    write: Arc<tokio::sync::Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    /// producerId → (topic, producer_name, idempotent).
    producers: HashMap<u64, (String, String, bool)>,
    /// consumerId → (topic, subscription, state).
    consumers: HashMap<u64, (String, String, Arc<Mutex<ConsumerState>>)>,
    next_prod: u64,
    next_cons: u64,
    send_limit: Arc<tokio::sync::Semaphore>,
    metrics: Arc<BrokerMetrics>,
    /// Last request `Header.type` on this connection, used to label reply errors.
    current_op: String,
}

impl ConnSession {
    /// Build a fresh session: empty id maps and `OM_SEND_PIPELINE` (default 64) semaphore.
    fn new(w: tokio::net::tcp::OwnedWriteHalf, metrics: Arc<BrokerMetrics>) -> Self {
        let pipeline = env_usize(wire_env::SEND_PIPELINE, DEFAULT_SEND_PIPELINE);
        Self {
            write: Arc::new(tokio::sync::Mutex::new(w)),
            producers: HashMap::new(),
            consumers: HashMap::new(),
            next_prod: 1,
            next_cons: 1,
            send_limit: Arc::new(tokio::sync::Semaphore::new(pipeline)),
            metrics,
            current_op: String::new(),
        }
    }

    /// Lock the write half and send a header-only frame.
    ///
    /// Replies that carry `broker_err` increment `om_wire_errors_total{op,code}`.
    async fn write_header(&self, h: &Header) -> anyhow::Result<()> {
        if let Some(code) = h.broker_err.as_deref() {
            self.metrics.wire_error(&self.current_op, code);
        }
        let mut w = self.write.lock().await;
        write_frame(&mut *w, h, &[]).await?;
        Ok(())
    }

    /// Return `requested`, or the next auto id when the client sends `0` (bumps `next_prod`).
    fn take_producer_id(&mut self, requested: u64) -> u64 {
        if requested == 0 {
            let id = self.next_prod;
            self.next_prod += 1;
            id
        } else {
            requested
        }
    }

    /// After a successful producer registration, advance `next_prod` past an explicit id.
    fn note_producer_id(&mut self, pid: u64) {
        if pid >= self.next_prod {
            self.next_prod = pid + 1;
        }
    }

    /// Return `requested`, or the next auto id when the client sends `0` (bumps `next_cons`).
    fn take_consumer_id(&mut self, requested: u64) -> u64 {
        if requested == 0 {
            let id = self.next_cons;
            self.next_cons += 1;
            id
        } else {
            requested
        }
    }

    /// After a successful consumer attach, advance `next_cons` past an explicit id.
    fn note_consumer_id(&mut self, cid: u64) {
        if cid >= self.next_cons {
            self.next_cons = cid + 1;
        }
    }
}

/// Max Message frames coalesced onto one consumer write (`OM_CONSUME_WRITE_BATCH`, default 32).
fn consume_write_batch() -> usize {
    std::env::var(broker_env::CONSUME_WRITE_BATCH)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(32)
}

/// Clone frame body JSON, or `{}` when absent.
fn frame_body(fr: &Frame) -> Value {
    fr.header.body.clone().unwrap_or(json!({}))
}

/// Read a string field from a JSON body, or `default` when missing/non-string.
fn body_str<'a>(body: &'a Value, key: &str, default: &'a str) -> &'a str {
    body.get(key).and_then(|v| v.as_str()).unwrap_or(default)
}

/// Read a u64 field from a JSON body, or `0` when missing/non-number.
fn body_u64(body: &Value, key: &str) -> u64 {
    body.get(key).and_then(|v| v.as_u64()).unwrap_or(0)
}

/// Read an i64 field from a JSON body, or `0` when missing/non-number.
fn body_i64(body: &Value, key: &str) -> i64 {
    body.get(key).and_then(|v| v.as_i64()).unwrap_or(0)
}

/// Read a bool field from a JSON body, or `false` when missing/non-bool.
fn body_bool(body: &Value, key: &str) -> bool {
    body.get(key).and_then(|v| v.as_bool()).unwrap_or(false)
}

/// Build a correlation-free response [`Header`] for connection handlers.
fn wire_reply(
    type_: impl Into<String>,
    request_id: u64,
    broker_err: Option<&str>,
    body: Option<Value>,
) -> Header {
    Header {
        type_: type_.into(),
        request_id,
        correlation: None,
        broker_err: broker_err.map(str::to_string),
        body,
    }
}

/// Map topic-load failures to wire `broker_err` tokens (NotOwner vs Unavailable).
fn load_topic_err(e: &anyhow::Error) -> &'static str {
    if e.to_string().contains(fail::NOT_OWNER) {
        err::NOT_OWNER
    } else {
        err::UNAVAILABLE
    }
}

/// Map produce failures to wire `broker_err` / body `code` tokens.
fn send_fail_code(e: &anyhow::Error) -> &'static str {
    let s = e.to_string();
    if s.contains(fail::NOT_OWNER) {
        err::NOT_OWNER
    } else if s.contains(fail::FENCED) {
        err::FENCED
    } else if s.contains(fail::DRAINING) {
        err::UNAVAILABLE
    } else if s.contains(fail::QUOTA) {
        err::QUOTA_EXCEEDED
    } else if s.contains(fail::INVALID_FRAME) {
        err::INVALID_FRAME
    } else {
        err::UNAVAILABLE
    }
}

/// Parse Key_Shared sticky ranges from Subscribe body `keyRanges`.
///
/// Steps: treat missing/non-array as empty; map each `{from,to}` object to a u32 pair.
fn parse_key_ranges(v: Option<&Value>) -> Vec<(u32, u32)> {
    let Some(arr) = v.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|r| {
            let from = r.get(fields::FROM).and_then(|v| v.as_u64())? as u32;
            let to = r.get(fields::TO).and_then(|v| v.as_u64())? as u32;
            Some((from, to))
        })
        .collect()
}

/// Build a [`Position`] from cumulative/individual ack JSON object.
fn position_from_json(v: &Value) -> Position {
    Position {
        ledger_id: body_u64(v, fields::LEDGER_ID),
        entry_id: body_i64(v, fields::ENTRY_ID),
    }
}

/// Parse optional packed-entry `ackSet` (`batchIndex` list) from an Ack individual item.
///
/// Missing / non-array → empty. Non-integer elements are skipped.
fn parse_ack_set(v: &Value) -> Vec<u32> {
    v.get(fields::ACK_SET)
        .and_then(|a| a.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_u64().map(|n| n as u32))
                .collect()
        })
        .unwrap_or_default()
}

/// Decrements `inflight` when a produce future completes (success or error).
struct InflightGuard<'a>(&'a AtomicI64);
impl Drop for InflightGuard<'_> {
    /// Steps: subtract one from the shared inflight counter (Relaxed).
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

// Keep Frame / write-half flush symbols referenced for compile-time wire coupling.
#[allow(dead_code)]
fn _frame(_f: Frame) {}
#[async_trait]
impl CursorChainLookup for Broker {
    /// Purpose: supply chain+OL spans so cursor flush can compact across CLOSED ledgers.
    ///
    /// Steps: delegate to [`Broker::ledger_spans`] (Owner memory chain when loaded).
    async fn ledger_spans(&self, tenant: &str, ns: &str, topic: &str) -> Vec<LedgerSpan> {
        Broker::ledger_spans(self, tenant, ns, topic).await
    }
}

#[allow(dead_code)]
async fn _flush(w: &mut tokio::net::tcp::OwnedWriteHalf) {
    let _ = w.flush().await;
}
