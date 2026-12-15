//! Wire server and broker lifecycle: ownership lease, produce/consume, drain/stop.
//!
//! Serves OM framing on the data port, renews bundle leases, and coordinates
//! managed-ledger load with dispatcher modes. Drain stops accept, waits for
//! inflight produce, flushes cursors, then unloads owned bundles.

use crate::admin::serve_admin;
use crate::cursor_flush::CursorFlusher;
use crate::dispatcher::{ConsumerState, Delivered, Dispatcher};
use crate::keys::{fail, stats as stats_keys, status};
use crate::loadmgr::LoadManager;
use crate::managed::ManagedLedger;
use crate::quota::{allow_scale_in, Limiter, Policy};
use crate::topic::TopicName;
use crate::{derive_admin_http, BrokerDeps, Config};
use om_metadata::{BrokerNode, Position, Store};
use om_ol::OlClient;
use om_wire::{
    defaults, env as wire_env, err, fields, initial_position, modes, read_frame, types, write_frame,
    Frame, Header,
};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

/// Locally held ownership lease for one namespace bundle.
struct OwnedBundle {
    tenant: String,
    namespace: String,
    bundle_id: String,
    /// Ownership epoch required for renew / unload CAS.
    epoch: u64,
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

/// One subscription on a loaded topic (Pulsar PersistentSubscription analogue).
struct SubscriptionRuntime {
    name: String,
    mode: String,
    disp: Arc<Dispatcher>,
}

/// Loaded topic: managed ledger + per-subscription dispatchers (Pulsar PersistentTopic).
struct TopicRuntime {
    name: TopicName,
    ml: Arc<ManagedLedger>,
    /// Subscription name → runtime (independent cursor + dispatcher each).
    subs: Mutex<HashMap<String, Arc<SubscriptionRuntime>>>,
    bundle: String,
    epoch: u64,
}

impl TopicRuntime {
    /// Wake every subscription dispatcher after a successful produce.
    fn poke_all(&self) {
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

/// In-memory idempotency receipt for `(producer_name, sequence_id)`.
struct Dedup {
    seq: u64,
    ledger_id: u64,
    entry_id: u64,
}

/// Broker process handle: lease renew, wire serve, produce path, drain/stop.
pub struct Broker {
    cfg: Config,
    meta: Arc<Store>,
    ol: Arc<dyn OlClient>,
    /// Serving | Draining | Stopped.
    status: Mutex<String>,// 状态   
    owned: Mutex<HashMap<String, OwnedBundle>>,// 所有者    
    topics: Mutex<HashMap<String, Arc<TopicRuntime>>>,// 主题
    seq_dedup: Mutex<HashMap<String, Dedup>>,// 序列去重
    /// Cleared on drain so new TCP accepts are dropped.接受
    accepting: AtomicBool,// 接受
    /// In-flight produce calls; drain waits until zero.正在进行的生产
    inflight: AtomicI64,// 正在进行的生产
    produce_ok: AtomicU64,// 成功的生产
    produce_err: AtomicU64,// 错误的生产
    not_owner: AtomicU64,// 不是所有者
    idempotent_hit: AtomicU64,// 幂等命中
    orphan_marked: AtomicU64,// 孤儿标记
    stop_tx: Mutex<Option<oneshot::Sender<()>>>,// 停止发送
    quota: Limiter,// 配额
    load: LoadManager,// 负载
    flush: Arc<CursorFlusher>,// 刷新
}

impl Broker {
    /// Purpose: Construct a broker handle with empty ownership/topic maps and a live cursor flusher.
    ///
    /// Steps:
    /// 1. Create a [`CursorFlusher`] bound to the injected metadata store.
    /// 2. Initialize status to `"Serving"`, `accepting=true`, and zero counters.
    /// 3. Install default quota limiter and load manager (density cap 100).
    /// 4. Return an `Arc` so accept/renew/admin tasks can share the same instance.
    pub fn new(cfg: Config, deps: BrokerDeps) -> Arc<Self> {
        let flush = CursorFlusher::new(Arc::clone(&deps.meta));
        let rebalance_cooldown = cfg.rebalance_cooldown;
        Arc::new(Self {
            cfg,
            meta: deps.meta,
            ol: deps.ol,
            status: Mutex::new(status::SERVING.into()),
            owned: Mutex::new(HashMap::new()),
            topics: Mutex::new(HashMap::new()),
            seq_dedup: Mutex::new(HashMap::new()),
            accepting: AtomicBool::new(true),
            inflight: AtomicI64::new(0),
            produce_ok: AtomicU64::new(0),
            produce_err: AtomicU64::new(0),
            not_owner: AtomicU64::new(0),
            idempotent_hit: AtomicU64::new(0),
            orphan_marked: AtomicU64::new(0),
            stop_tx: Mutex::new(None),
            quota: Limiter::new(),
            load: LoadManager::new(100, rebalance_cooldown),
            flush,
        })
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
    /// 1. Write a Serving heartbeat into metadata (`put_node`).
    /// 2. Bind the data TCP listener on `cfg.listen_addr`.
    /// 3. Store a oneshot stop sender so [`Self::stop`] can tear down the accept loop.
    /// 4. Spawn the accept loop: while not stopped, accept connections; drop new sockets when `accepting` is false (drain); otherwise spawn [`Self::serve_conn`].
    /// 5. Spawn [`Self::renew_loop`] for node heartbeat + owned-bundle lease renewals.
    /// 6. If `admin_addr` is non-empty, spawn the HTTP admin server.
    ///
    /// Failure: bind / `put_node` errors abort start; accept errors log and end the accept task.
    pub async fn start(self: &Arc<Self>) -> anyhow::Result<()> {
        self.meta
            .put_node(&self.cfg.broker_id, &self.node_record(status::SERVING))
            .await?;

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

        if !self.cfg.admin_addr.is_empty() {
            let b = Arc::clone(self);
            let addr = self.cfg.admin_addr.clone();
            tokio::spawn(async move {
                if let Err(e) = serve_admin(b, &addr).await {
                    tracing::warn!(error=%e, "admin");
                }
            });
        }
        Ok(())
    }

    /// Purpose: Keep the broker node heartbeat fresh and renew every owned-bundle lease until Stopped.
    ///
    /// Steps:
    /// 1. Tick on `cfg.renew_every`.
    /// 2. Exit when status is `"Stopped"`; continue renewing while Serving or Draining so unload can finish safely.
    /// 3. Heartbeat `put_node` with the current status string.
    /// 4. Snapshot owned `(namespace, bundle_id, epoch)` tuples.
    /// 5. For each, CAS-renew the lease; on failure, unload that bundle (fence topics, release ownership).
    ///
    /// Invariant: renew uses the epoch captured at acquire/promote; a failed renew implies another owner or expired lease.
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
            let _ = self
                .meta
                .put_node(&self.cfg.broker_id, &self.node_record(&status))
                .await;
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
                    )
                })
                .collect();
            for (tenant, ns, bid, epoch) in owned {
                if let Err(e) = self
                    .meta
                    .renew(
                        &tenant,
                        &ns,
                        &bid,
                        &self.cfg.broker_id,
                        epoch,
                        self.cfg.lease_ttl.as_millis() as i64,
                    )
                    .await
                {
                    tracing::warn!(error=%e, bundle=%bid, "renew failed");
                    let _ = self.unload_bundle(&tenant, &ns, &bid).await;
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
    /// 6. Snapshot owned bundles and [`Self::unload_bundle`] each (errors logged, drain still returns Ok).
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
        let bundle_id = tn.bundle_id(self.cfg.num_bundles);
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
                // Surface live owner so Admin/Console can hop (same shape as placement redirect).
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
                    },
                );
                Ok(rec.epoch)
            }
            Err(om_metadata::Error::CasRejected) => {
                self.not_owner.fetch_add(1, Ordering::Relaxed);
                anyhow::bail!("{}", fail::NOT_OWNER)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: Return a ready topic runtime, loading managed ledger on first use (no dispatcher yet).
    ///
    /// Steps:
    /// 1. [`Self::ensure_owner`] to obtain/confirm the bundle lease epoch.
    /// 2. If `topics` already has a ready runtime for this key, return it.
    /// 3. Construct [`ManagedLedger`], call `load()` (fence/recover open ledger, open successor).
    /// 4. Insert into `topics` with empty `subs` map; observe density; return the runtime.
    ///
    /// Subscriptions / dispatchers are created lazily via [`Self::get_or_create_subscription`].
    /// Failure: ownership or ledger load errors propagate to callers (produce / Subscribe / etc.).
    async fn get_or_load_topic(&self, tn: &TopicName) -> anyhow::Result<Arc<TopicRuntime>> {
        let epoch = self.ensure_owner(tn).await?;
        let key = tn.as_str();
        if let Some(rt) = self.topics.lock().get(&key).cloned() {
            if rt.ml.ready() {
                return Ok(rt);
            }
        }
        let quorum = self.policy(&tn.tenant, &tn.namespace).quorum_or(self.cfg.quorum);
        let ml = Arc::new(ManagedLedger::new(
            &tn.tenant,
            &tn.namespace,
            &tn.topic,
            Arc::clone(&self.meta),
            Arc::clone(&self.ol),
            quorum,
        ));
        ml.load().await?;
        let rt: Arc<TopicRuntime> = Arc::new(TopicRuntime {
            name: tn.clone(),
            ml,
            subs: Mutex::new(HashMap::new()),
            bundle: tn.bundle_id(self.cfg.num_bundles),
            epoch,
        });
        self.topics.lock().insert(key, Arc::clone(&rt));
        let n = self.topics.lock().len() as i32;
        self.load.observe(&self.cfg.broker_id, n);
        Ok(rt)
    }

    /// Purpose: Get or create a per-subscription dispatcher seeded from CursorStore.
    ///
    /// Steps:
    /// 1. If `rt.subs` already has `sub`, require matching `mode` else bail `mode mismatch`.
    /// 2. Else compute initial markDelete (Earliest = before first ledger entry; Latest = LAC).
    /// 3. [`Store::ensure_cursor`] so Meta holds the durable cursor.
    /// 4. `Dispatcher::new(ml, mode)`, [`Dispatcher::seed_read_head`], insert into `subs`.
    ///
    /// Returns the shared [`SubscriptionRuntime`].
    async fn get_or_create_subscription(
        &self,
        rt: &TopicRuntime,
        sub: &str,
        mode: &str,
        initial: &str,
    ) -> anyhow::Result<Arc<SubscriptionRuntime>> {
        if let Some(existing) = rt.get_sub(sub) {
            if existing.mode != mode {
                anyhow::bail!("{}", fail::MODE_MISMATCH);
            }
            return Ok(existing);
        }
        let mark = self
            .initial_mark_delete(rt, initial)
            .await
            .unwrap_or(Position {
                ledger_id: 0,
                entry_id: -1,
            });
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
        let disp = Dispatcher::new(Arc::clone(&rt.ml), mode);
        disp.seed_read_head(mark);
        let sr = Arc::new(SubscriptionRuntime {
            name: sub.into(),
            mode: mode.into(),
            disp,
        });
        let mut g = rt.subs.lock();
        // Race: another Subscribe may have inserted first.
        if let Some(existing) = g.get(sub) {
            if existing.mode != mode {
                anyhow::bail!("{}", fail::MODE_MISMATCH);
            }
            return Ok(Arc::clone(existing));
        }
        g.insert(sub.into(), Arc::clone(&sr));
        Ok(sr)
    }

    /// Compute initial markDelete for a new subscription (Earliest vs Latest).
    ///
    /// Steps:
    /// 1. Earliest (default): `(first_ledger_or_0, -1)` so next read is entry 0.
    /// 2. Latest: last ledger's `last_entry_id` as mark (next read is after LAC).
    async fn initial_mark_delete(
        &self,
        rt: &TopicRuntime,
        initial: &str,
    ) -> anyhow::Result<Position> {
        let ids = rt.ml.ledger_ids().await.unwrap_or_default();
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
                    rt.bundle == bundle_id
                        && rt.name.tenant == tenant
                        && rt.name.namespace == ns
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
            },
        );
        Ok(())
    }

    /// Purpose: Ensure ownership and load for every partition of a base topic (`base-partition-{0..n-1}`).
    ///
    /// Steps:
    /// 1. Parse the base topic name.
    /// 2. For `i` in `0..n`, build `{topic}-partition-{i}` and [`Self::get_or_load_topic`].
    /// 3. Stop on the first load/ownership failure.
    pub async fn ensure_partitioned_topic(&self, base: &str, n: i32) -> anyhow::Result<()> {
        let tn = TopicName::parse(base).map_err(|e| anyhow::anyhow!(e))?;
        for i in 0..n {
            let pt = TopicName {
                tenant: tn.tenant.clone(),
                namespace: tn.namespace.clone(),
                topic: format!("{}-partition-{i}", tn.topic),
            };
            self.get_or_load_topic(&pt).await?;
        }
        Ok(())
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
        p.validate_persistence()
            .map_err(|e| anyhow::anyhow!(e))?;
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
                self.meta
                    .force_clear_ownership(tenant, ns, bundle)
                    .await?;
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
        let remote = target_broker
            .filter(|t| !t.is_empty() && *t != self.cfg.broker_id.as_str());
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
            om_metadata::Error::NotFound => anyhow::anyhow!("{}: {target_id}", admin::REMOTE_UNAVAILABLE),
            other => other.into(),
        })?;
        if rec.value.status != status::SERVING {
            anyhow::bail!("{}: {target_id} status={}", admin::REMOTE_UNAVAILABLE, rec.value.status);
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
            .ok_or_else(|| anyhow::anyhow!("{}: {target_id} missing admin_http", admin::REMOTE_UNAVAILABLE))?;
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

    /// Purpose: Ensure a non-partitioned topic is owned and loaded on this broker (Admin PUT).
    ///
    /// Steps: parse topic → [`Self::get_or_load_topic`].
    pub async fn ensure_topic(&self, topic: &str) -> anyhow::Result<()> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        self.get_or_load_topic(&tn).await?;
        Ok(())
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

    
    /// Purpose: Delete topic index after closing the open ledger (Admin DELETE lifecycle).
    ///
    /// Steps:
    /// 1. Parse topic; if loaded locally, fence + `close_for_unload` and drop runtime.
    /// 2. Load index; if open id set, OL close + `clear_open_ledger`.
    /// 3. Without `force`: refuse when `ledger_ids` still non-empty (trim not run).
    /// 4. With `force`: `mark_orphan` each remaining id, then `delete_index`.
    /// 5. When chain already empty, delete the index key.
    pub async fn delete_topic(&self, topic: &str, force: bool) -> anyhow::Result<()> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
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
        let Some(rec) = self.get_index_opt(&tn).await? else {
            return Ok(());
        };
        if let Some(open) = rec.value.open_ledger_id {
            let _ = self.ol.close(open).await;
            let _ = self
                .meta
                .clear_open_ledger(&tn.tenant, &tn.namespace, &tn.topic, open)
                .await;
        }
        // Re-read after clear_open_ledger so delete_index uses the current version.
        let Some(rec) = self.get_index_opt(&tn).await? else {
            return Ok(());
        };
        if !rec.value.ledger_ids.is_empty() && !force {
            anyhow::bail!(
                "topic still has {} ledger(s); trim/cursors first or DELETE ?force=1",
                rec.value.ledger_ids.len()
            );
        }
        if force {
            for id in &rec.value.ledger_ids {
                let _ = self.ol.mark_orphan(*id).await;
            }
        }
        self.meta
            .delete_index(&tn.tenant, &tn.namespace, &tn.topic, rec.version)
            .await?;
        Ok(())
    }

    /// Purpose: Topic operational stats (Pulsar `topics stats` analogue; design/25).
    ///
    /// Returns owner / load / open LAC / chain length — not the full ledger id list.
    /// Full chains use [`Self::topic_internal_stats_json`].
    ///
    /// Steps:
    /// 1. Build [`TopicIndexSnap`] (parse, owner, index, local load, open LAC).
    /// 2. Serialize summary fields only (`ledgerCount`, not `ledgerIds[]`).
    pub async fn topic_stats_json(&self, topic: &str) -> anyhow::Result<String> {
        use crate::keys::topic_stats as ts;
        let snap = self.topic_index_snapshot(topic).await?;
        Ok(json!({
            (ts::TOPIC): snap.key,
            (ts::OWNER): snap.owner,
            (ts::LEDGER_COUNT): snap.ledger_ids.len(),
            (ts::OPEN_LEDGER_ID): snap.open_ledger_id,
            (ts::OPEN_LAC): snap.open_lac,
            (ts::LOADED_LOCALLY): snap.loaded,
            (ts::READY): snap.ready,
        })
        .to_string())
    }

    /// Purpose: Topic managed-ledger internal stats (Pulsar `stats-internal` analogue).
    ///
    /// Returns the ordered `ledgers[]` for one topic on demand (not catalog/list).
    /// Per-ledger `entries`/`size` stay null until OL exposes them; `offloaded` is false.
    ///
    /// Steps:
    /// 1. Build [`TopicIndexSnap`].
    /// 2. Map each ledger id into `{ledgerId, entries, size, offloaded}`.
    /// 3. Stamp `state` and `lastConfirmedEntry` from open ledger + LAC.
    pub async fn topic_internal_stats_json(&self, topic: &str) -> anyhow::Result<String> {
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
            (ts::CURSORS): json!({}),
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
        let bundle_id = tn.bundle_id(self.cfg.num_bundles);
        let owner = match self.meta.lookup(&tn.tenant, &tn.namespace, &bundle_id).await {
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
                "brokerId": id,
                "addr": rec.value.addr,
                "status": rec.value.status,
                "lastHeartbeatAt": rec.value.last_heartbeat_at,
                "isolationGroups": rec.value.isolation_groups,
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
        self.ol.delete(ledger_id).await.map_err(Into::into)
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
    /// 2. If a non-empty owner exists and the lease has not expired, return `broker_addr` (or local advertise if addr empty).
    /// 3. Otherwise attempt [`Self::ensure_owner`]; on success return this broker's advertise address.
    /// 4. If acquire fails with `"not preferred:id:addr"`, return that preferred advertise address (lazy placement).
    /// 5. Other acquire failures → `"unavailable"`.
    pub async fn lookup(&self, topic: &str) -> anyhow::Result<String> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        let bundle_id = tn.bundle_id(self.cfg.num_bundles);
        match self.meta.lookup(&tn.tenant, &tn.namespace, &bundle_id).await {
            Ok(rec)
                if !rec.broker_id.is_empty()
                    && self.meta.clock.now_unix_milli() <= rec.lease_expire_at =>
            {
                if rec.broker_addr.is_empty() {
                    Ok(self.cfg.advertise.clone())
                } else {
                    Ok(rec.broker_addr)
                }
            }
            _ => match self.ensure_owner(&tn).await {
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
            },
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
        let cluster_min = loads
            .iter()
            .map(|l| l.owned_bundles)
            .min()
            .unwrap_or(0);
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
    /// 3. If idempotent: check durable metadata receipt (when `persist_idem`) then in-memory `seq_dedup`; on hit return prior `(ledger, entry)`.
    /// 4. Enforce backlog + publish-rate quota; reject with `"quota"` when exceeded.
    /// 5. [`Self::get_or_load_topic`] and require managed ledger `ready`.
    /// 6. Append via managed ledger; on success update backlog accounting.
    /// 7. Record idempotency receipt in memory (evict map if >4096) and optionally persist to metadata.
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
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        self.inflight.fetch_add(1, Ordering::Relaxed);
        let _guard = InflightGuard(&self.inflight);
        if self.status.lock().as_str() != status::SERVING {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("{}", fail::DRAINING);
        }
        if idempotent && !producer_name.is_empty() {
            if self.cfg.persist_idem {
                if let Ok(Some(m)) = self
                    .meta
                    .lookup_idem(&tn.tenant, &tn.namespace, &tn.topic, producer_name, sequence_id)
                    .await
                {
                    self.idempotent_hit.fetch_add(1, Ordering::Relaxed);
                    return Ok((m.ledger_id, m.entry_id));
                }
            }
            let key = format!("{producer_name}/{sequence_id}");
            if let Some(d) = self.seq_dedup.lock().get(&key) {
                self.idempotent_hit.fetch_add(1, Ordering::Relaxed);
                return Ok((d.ledger_id, d.entry_id));
            }
        }
        if !self.quota.backlog_ok(&tn.ns_id()) || !self.quota.allow_publish(&tn.ns_id(), payload.len())
        {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("{}", fail::QUOTA);
        }
        let rt = self.get_or_load_topic(&tn).await.map_err(|e| {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            e
        })?;
        if !rt.ml.ready() {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("{}", fail::NOT_READY);
        }
        let (lid, eid) = rt.ml.append(payload).await.map_err(|e| {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            e
        })?;

        self.quota.add_backlog(&tn.ns_id(), payload.len() as i64);

        if idempotent && !producer_name.is_empty() {
            let key = format!("{producer_name}/{sequence_id}");
            {
                let mut g = self.seq_dedup.lock();
                g.insert(
                    key.clone(),
                    Dedup {
                        seq: sequence_id,
                        ledger_id: lid,
                        entry_id: eid,
                    },
                );
                if g.len() > 4096 {
                    g.clear();
                    g.insert(
                        key,
                        Dedup {
                            seq: sequence_id,
                            ledger_id: lid,
                            entry_id: eid,
                        },
                    );
                }
            }
            if self.cfg.persist_idem {
                let _ = self
                    .meta
                    .put_idem_receipt(
                        &tn.tenant,
                        &tn.namespace,
                        &tn.topic,
                        producer_name,
                        sequence_id,
                        lid,
                        eid,
                    )
                    .await;
            }
        }
        rt.poke_all();
        self.produce_ok.fetch_add(1, Ordering::Relaxed);
        Ok((lid, eid))
    }

    /// Purpose: Build compact JSON counters for admin `/stats` and `/metrics`.
    ///
    /// Steps:
    /// 1. Snapshot owned-bundle count and status string under their locks.
    /// 2. Emit brokerId, status, owned, produceOk/Err, notOwner, topics, idempotentHit, orphanMarked.
    pub fn stats_json(&self) -> String {
        let owned = self.owned.lock().len();
        let status = self.status.lock().clone();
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
        })
        .to_string()
    }

    /// Purpose: Per-connection OM wire loop—dispatch Connect / Lookup / Producer / Send / Subscribe / Flow / Ack frames.
    ///
    /// Steps:
    /// 1. Split the TCP stream; allocate per-connection producer/consumer maps and a Send pipeline semaphore (`OM_SEND_PIPELINE`, default 64).
    /// 2. Read frames forever; for each type:
    ///    - **Connect**: optional Bearer auth vs `auth_token`; reply Connected or AuthFailed.
    ///    - **Ping**: reply Pong.
    ///    - **Lookup**: [`Self::lookup`] → LookupResponse (`brokerUrl` or Unavailable).
    ///    - **Producer**: client-generated `producerId` (unique within this connection; `0` → server assigns); duplicate → ProducerBusy; reply ProducerSuccess / NotOwner / Unavailable.
    ///    - **Send**: look up producer state, acquire send permit, spawn [`Self::produce`]; write SendReceipt or SendError (NotOwner / Unavailable / QuotaExceeded).
    ///    - **Subscribe**: client-generated `consumerId` (connection-scoped; `0` → server assigns); duplicate → ConsumerBusy; attach Arc to dispatcher; reply SubscribeSuccess / NotOwner.
    ///    - **Flow**: resolve connection map → dispatcher.flow(Arc).
    ///    - **Ack**: enqueue cumulative/individual into [`CursorFlusher`] (batched Meta); clear Shared pending in memory; reply AckResponse.
    ///    - **other**: UnsupportedVersion error echo.
    /// 3. On connection end, detach all consumer Arcs from topic dispatchers (peer close / IO error).
    async fn serve_conn(self: Arc<Self>, stream: TcpStream) -> anyhow::Result<()> {
        let (r, w) = stream.into_split();
        let mut r = BufReader::new(r);
        let write = Arc::new(tokio::sync::Mutex::new(w));
        // Pulsar ServerCnx style: ids unique within this TCP connection only.
        let mut producers: HashMap<u64, (String, String, bool)> = HashMap::new();
        let mut consumers: HashMap<u64, (String, String, Arc<Mutex<ConsumerState>>)> = HashMap::new();
        let mut next_prod = 1u64;
        let mut next_cons = 1u64;
        // Bound in-flight Sends so one connection cannot unbounded-queue OL work.
        let send_limit = Arc::new(tokio::sync::Semaphore::new(
            std::env::var(wire_env::SEND_PIPELINE)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(64),
        ));

        let result = async {
        loop {
            let fr = read_frame(&mut r).await?;
            match fr.header.type_.as_str() {
                types::CONNECT => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let token = body
                        .get(fields::AUTH_TOKEN)
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let mut out = Header {
                        type_: types::CONNECTED.into(),
                        request_id: fr.header.request_id,
                        correlation: None,
                        broker_err: None,
                        body: Some(json!({
                            (fields::PROTOCOL_VERSION): 1,
                            (fields::MAX_MESSAGE_SIZE): 5 << 20,
                            (fields::SERVER_VERSION): defaults::SERVER_VERSION,
                        })),
                    };
                    if !self.cfg.auth_token.is_empty() && token != self.cfg.auth_token {
                        out.broker_err = Some(err::AUTH_FAILED.into());
                        out.body = None;
                    }
                    let mut w = write.lock().await;
                    write_frame(&mut *w, &out, &[]).await?;
                }
                types::PING => {
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: types::PONG.into(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err: None,
                            body: None,
                        },
                        &[],
                    )
                    .await?;
                }
                types::LOOKUP => {
                    let topic = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get(fields::TOPIC))
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let (url, broker_err) = match self.lookup(topic).await {
                        Ok(u) => (u, None),
                        Err(_) => (String::new(), Some(err::UNAVAILABLE.into())),
                    };
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: types::LOOKUP_RESPONSE.into(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err,
                            body: Some(json!({
                                (fields::TOPIC): topic,
                                (fields::BROKER_URL): url,
                            })),
                        },
                        &[],
                    )
                    .await?;
                }
                types::PRODUCER => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let topic = body.get(fields::TOPIC).and_then(|v| v.as_str()).unwrap_or("");
                    let name = body
                        .get(fields::PRODUCER_NAME)
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let idem = body
                        .get(fields::ENABLE_IDEMPOTENCY)
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let mut pid = body
                        .get(fields::PRODUCER_ID)
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    let broker_err = match TopicName::parse(topic) {
                        Ok(tn) => match self.get_or_load_topic(&tn).await {
                            Ok(_) => None,
                            Err(e) if e.to_string().contains(fail::NOT_OWNER) => Some(err::NOT_OWNER),
                            Err(_) => Some(err::UNAVAILABLE),
                        },
                        Err(_) => Some(err::INVALID_FRAME),
                    };
                    let mut broker_err = broker_err;
                    if broker_err.is_none() {
                        if pid == 0 {
                            pid = next_prod;
                            next_prod += 1;
                        }
                        // putIfAbsent: same connection must not reuse producerId.
                        if producers.contains_key(&pid) {
                            broker_err = Some(err::PRODUCER_BUSY);
                        } else {
                            producers.insert(pid, (topic.into(), name.into(), idem));
                            if pid >= next_prod {
                                next_prod = pid + 1;
                            }
                        }
                    }
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: types::PRODUCER_SUCCESS.into(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err: broker_err.map(str::to_string),
                            body: Some(json!({
                                (fields::PRODUCER_ID): pid,
                                (fields::PRODUCER_NAME): name,
                            })),
                        },
                        &[],
                    )
                    .await?;
                }
                types::SEND => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let pid = body
                        .get(fields::PRODUCER_ID)
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    let seq = body
                        .get(fields::SEQUENCE_ID)
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    let req_id = fr.header.request_id;
                    let (topic, name, idem) = producers
                        .get(&pid)
                        .cloned()
                        .unwrap_or_default();
                    let payload = fr.payload;
                    let b = Arc::clone(&self);
                    let write = Arc::clone(&write);
                    let permit = send_limit.clone().acquire_owned().await?;
                    tokio::spawn(async move {
                        let _permit = permit;
                        let out = b.produce(&topic, &name, seq, idem, &payload).await;
                        let mut w = write.lock().await;
                        match out {
                            Ok((lid, eid)) => {
                                let _ = write_frame(
                                    &mut *w,
                                    &Header {
                                        type_: types::SEND_RECEIPT.into(),
                                        request_id: req_id,
                                        correlation: None,
                                        broker_err: None,
                                        body: Some(json!({
                                            (fields::PRODUCER_ID): pid,
                                            (fields::SEQUENCE_ID): seq,
                                            (fields::LEDGER_ID): lid,
                                            (fields::ENTRY_ID): eid,
                                        })),
                                    },
                                    &[],
                                )
                                .await;
                            }
                            Err(e) => {
                                let code = if e.to_string().contains(fail::NOT_OWNER) {
                                    err::NOT_OWNER
                                } else if e.to_string().contains(fail::DRAINING) {
                                    err::UNAVAILABLE
                                } else if e.to_string().contains(fail::QUOTA) {
                                    err::QUOTA_EXCEEDED
                                } else {
                                    err::UNAVAILABLE
                                };
                                let _ = write_frame(
                                    &mut *w,
                                    &Header {
                                        type_: types::SEND_ERROR.into(),
                                        request_id: req_id,
                                        correlation: None,
                                        broker_err: Some(code.into()),
                                        body: Some(json!({
                                            (fields::PRODUCER_ID): pid,
                                            (fields::SEQUENCE_ID): seq,
                                            (fields::CODE): code,
                                            (fields::MESSAGE): e.to_string(),
                                        })),
                                    },
                                    &[],
                                )
                                .await;
                            }
                        }
                    });
                }
                types::SUBSCRIBE => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let topic = body.get(fields::TOPIC).and_then(|v| v.as_str()).unwrap_or("");
                    let sub = body
                        .get(fields::SUBSCRIPTION)
                        .and_then(|v| v.as_str())
                        .unwrap_or(defaults::SUBSCRIPTION);
                    let mode = body
                        .get(fields::MODE)
                        .and_then(|v| v.as_str())
                        .unwrap_or(modes::EXCLUSIVE);
                    let initial = body
                        .get(fields::INITIAL_POSITION)
                        .and_then(|v| v.as_str())
                        .unwrap_or(initial_position::EARLIEST);
                    let mut cid = body
                        .get(fields::CONSUMER_ID)
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
                    match self.get_or_load_topic(&tn).await {
                        Ok(rt) => {
                            if cid == 0 {
                                cid = next_cons;
                                next_cons += 1;
                            }
                            let broker_err = if consumers.contains_key(&cid) {
                                Some(err::CONSUMER_BUSY)
                            } else {
                                let sub_rt = match self
                                    .get_or_create_subscription(&rt, sub, mode, initial)
                                    .await
                                {
                                    Ok(s) => s,
                                    Err(e) if e.to_string().contains(fail::MODE_MISMATCH) => {
                                        // Mode conflict for existing subscription.
                                        let mut w = write.lock().await;
                                        write_frame(
                                            &mut *w,
                                            &Header {
                                                type_: types::SUBSCRIBE_SUCCESS.into(),
                                                request_id: fr.header.request_id,
                                                correlation: None,
                                                broker_err: Some(
                                                    err::INCOMPATIBLE_SUBSCRIPTION_MODE.into(),
                                                ),
                                                body: Some(json!({
                                                    (fields::CONSUMER_ID): cid,
                                                    (fields::SUBSCRIPTION): sub,
                                                })),
                                            },
                                            &[],
                                        )
                                        .await?;
                                        continue;
                                    }
                                    Err(_) => {
                                        let mut w = write.lock().await;
                                        write_frame(
                                            &mut *w,
                                            &Header {
                                                type_: types::SUBSCRIBE_SUCCESS.into(),
                                                request_id: fr.header.request_id,
                                                correlation: None,
                                                broker_err: Some(err::UNAVAILABLE.into()),
                                                body: None,
                                            },
                                            &[],
                                        )
                                        .await?;
                                        continue;
                                    }
                                };
                                let (tx, mut rx) = mpsc::channel::<Delivered>(4096);
                                let priority = body
                                    .get(fields::PRIORITY)
                                    .and_then(|v| v.as_i64())
                                    .unwrap_or(0) as i32;
                                let key_ranges = body
                                    .get(fields::KEY_RANGES)
                                    .and_then(|v| v.as_array())
                                    .map(|arr| {
                                        arr.iter()
                                            .filter_map(|r| {
                                                let from = r
                                                    .get(fields::FROM)
                                                    .and_then(|v| v.as_u64())?
                                                    as u32;
                                                let to = r
                                                    .get(fields::TO)
                                                    .and_then(|v| v.as_u64())?
                                                    as u32;
                                                Some((from, to))
                                            })
                                            .collect()
                                    })
                                    .unwrap_or_default();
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
                                if sub_rt.disp.subscribe(Arc::clone(&cs)).is_err() {
                                    Some(err::CONSUMER_BUSY)
                                } else {
                                    consumers.insert(
                                        cid,
                                        (topic.into(), sub.to_string(), Arc::clone(&cs)),
                                    );
                                    if cid >= next_cons {
                                        next_cons = cid + 1;
                                    }
                                    let w2 = Arc::clone(&write);
                                    tokio::spawn(async move {
                                        while let Some(d) = rx.recv().await {
                                            let mut w = w2.lock().await;
                                            let _ = write_frame(
                                                &mut *w,
                                                &Header {
                                                    type_: types::MESSAGE.into(),
                                                    request_id: 0,
                                                    correlation: None,
                                                    broker_err: None,
                                                    body: Some(json!({
                                                        (fields::CONSUMER_ID): cid,
                                                        (fields::LEDGER_ID): d.ledger_id,
                                                        (fields::ENTRY_ID): d.entry_id,
                                                        (fields::REDELIVERY): d.redelivery,
                                                    })),
                                                },
                                                &d.payload,
                                            )
                                            .await;
                                        }
                                    });
                                    None
                                }
                            };
                            let mut w = write.lock().await;
                            write_frame(
                                &mut *w,
                                &Header {
                                    type_: types::SUBSCRIBE_SUCCESS.into(),
                                    request_id: fr.header.request_id,
                                    correlation: None,
                                    broker_err: broker_err.map(str::to_string),
                                    body: Some(json!({ (fields::CONSUMER_ID): cid })),
                                },
                                &[],
                            )
                            .await?;
                        }
                        Err(e) => {
                            let code = if e.to_string().contains(fail::NOT_OWNER) {
                                err::NOT_OWNER
                            } else {
                                err::UNAVAILABLE
                            };
                            let mut w = write.lock().await;
                            write_frame(
                                &mut *w,
                                &Header {
                                    type_: types::SUBSCRIBE_SUCCESS.into(),
                                    request_id: fr.header.request_id,
                                    correlation: None,
                                    broker_err: Some(code.into()),
                                    body: None,
                                },
                                &[],
                            )
                            .await?;
                        }
                    }
                }
                types::FLOW => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let cid = body
                        .get(fields::CONSUMER_ID)
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    let permits = body
                        .get(fields::PERMITS)
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0) as i32;
                    if let Some((topic, sub, cs)) = consumers.get(&cid) {
                        if let Ok(tn) = TopicName::parse(topic) {
                            if let Ok(rt) = self.get_or_load_topic(&tn).await {
                                if let Some(sr) = rt.get_sub(sub) {
                                    sr.disp.flow(cs, permits);
                                }
                            }
                        }
                    }
                }
                types::NACK => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let cid = body
                        .get(fields::CONSUMER_ID)
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    if let Some((topic, sub, _cs)) = consumers.get(&cid) {
                        if let Ok(tn) = TopicName::parse(topic) {
                            if let Ok(rt) = self.get_or_load_topic(&tn).await {
                                if let Some(sr) = rt.get_sub(sub) {
                                    let lid = body
                                        .get(fields::LEDGER_ID)
                                        .and_then(|v| v.as_u64())
                                        .unwrap_or(0);
                                    let eid = body
                                        .get(fields::ENTRY_ID)
                                        .and_then(|v| v.as_u64())
                                        .unwrap_or(0);
                                    let prev = body
                                        .get(fields::REDELIVERY)
                                        .and_then(|v| v.as_u64())
                                        .unwrap_or(0) as u32;
                                    // Best-effort re-read for redelivery payload.
                                    if let Ok(payload) = rt.ml.read_entry(lid, eid).await {
                                        let d = Delivered {
                                            ledger_id: lid,
                                            entry_id: eid,
                                            payload: payload.clone(),
                                            redelivery: prev,
                                        };
                                        match sr.disp.nack_redeliver(
                                            d,
                                            crate::dispatcher::DEFAULT_MAX_REDELIVERIES,
                                        ) {
                                            Ok(()) => {}
                                            Err(dead) => {
                                                // DLQ stub: append to `{topic}-dlq` (design 18 M2).
                                                let dlq = format!("{}-dlq", tn.as_str());
                                                let _ = self
                                                    .produce(
                                                        &dlq,
                                                        "dlq",
                                                        dead.entry_id,
                                                        false,
                                                        &dead.payload,
                                                    )
                                                    .await;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                types::ACK => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let cid = body
                        .get(fields::CONSUMER_ID)
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    if let Some((topic, sub, _cs)) = consumers.get(&cid) {
                        if let Ok(tn) = TopicName::parse(topic) {
                            if let Ok(rt) = self.get_or_load_topic(&tn).await {
                                let sr = rt.get_sub(sub);
                                if let Some(cum) = body.get(fields::CUMULATIVE) {
                                    let pos = Position {
                                        ledger_id: cum
                                            .get(fields::LEDGER_ID)
                                            .and_then(|v| v.as_u64())
                                            .unwrap_or(0),
                                        entry_id: cum
                                            .get(fields::ENTRY_ID)
                                            .and_then(|v| v.as_i64())
                                            .unwrap_or(0),
                                    };
                                    // Memory enqueue only; Meta CAS is coalesced (~50ms).
                                    self.flush.enqueue(
                                        &tn.tenant,
                                        &tn.namespace,
                                        &tn.topic,
                                        sub,
                                        pos,
                                    );
                                }
                                if let Some(inds) =
                                    body.get(fields::INDIVIDUAL).and_then(|v| v.as_array())
                                {
                                    for ind in inds {
                                        let pos = Position {
                                            ledger_id: ind
                                                .get(fields::LEDGER_ID)
                                                .and_then(|v| v.as_u64())
                                                .unwrap_or(0),
                                            entry_id: ind
                                                .get(fields::ENTRY_ID)
                                                .and_then(|v| v.as_i64())
                                                .unwrap_or(0),
                                        };
                                        if let Some(sr) = &sr {
                                            sr.disp.ack_individual_pending(pos.clone());
                                        }
                                        self.flush.enqueue_individual(
                                            &tn.tenant,
                                            &tn.namespace,
                                            &tn.topic,
                                            sub,
                                            pos,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: types::ACK_RESPONSE.into(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err: None,
                            body: Some(json!({ (fields::CONSUMER_ID): cid })),
                        },
                        &[],
                    )
                    .await?;
                }
                _ => {
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: fr.header.type_.clone(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err: Some(err::UNSUPPORTED_VERSION.into()),
                            body: None,
                        },
                        &[],
                    )
                    .await?;
                }
            }
        }
        }.await;

        // Detach consumers from subscription dispatchers (wire ids are connection-local).
        for (_, (topic, sub, cs)) in consumers.drain() {
            if let Ok(tn) = TopicName::parse(&topic) {
                let key = tn.as_str();
                if let Some(rt) = self.topics.lock().get(&key).cloned() {
                    if let Some(sr) = rt.get_sub(&sub) {
                        sr.disp.unsubscribe(&cs);
                    }
                }
            }
        }
        result
    }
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
#[allow(dead_code)]
async fn _flush(w: &mut tokio::net::tcp::OwnedWriteHalf) {
    let _ = w.flush().await;
}
