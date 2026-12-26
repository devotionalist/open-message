//! Managed ledger: topic-scoped open-ledger writer with index CAS and fence/roll.
//!
//! On load, recovers (or orphans + resets) the open ledger from metadata, then
//! creates a new open fragment. The successor OPEN ledger is pre-created in the
//! background after the topic has written (or when roll is near), while the
//! current ledger stays writable. Create stays off the produce wait path.
//! On roll, Index attach switches new writes to the prepared successor
//! immediately; the previous ledger accepts no new assigns, drains in-flight
//! writes, then auto-closes. Unload closes the open ledger plus any draining
//! predecessors, orphans an unused successor, and clears the index open pointer.

use crate::e1_policy::{self, E1LossPolicy};
use crate::entry_cache::{EntryCache, SharedEntryCache};
use crate::inject::FaultInject;
use crate::quota::Limiter;
use bytes::Bytes;
use om_metadata::{E1WaitRecord, Store};
use om_ol::{QuorumPolicy, RemoteOl};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, Notify};

/// Max Close retries when OL still reports pending adds after drain.
const CLOSE_PENDING_RETRIES: u32 = 32;
/// Sleep between Close retries while pending adds finish.
const CLOSE_PENDING_SLEEP_MS: u64 = 2;

/// RAII slot that keeps per-ledger in-flight count incremented for one OL write.
///
/// Drop always calls [`ManagedLedger::end_append`], including inject and error paths.
struct InflightGuard<'a> {
    ledger: &'a ManagedLedger,
    ledger_id: u64,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.ledger.end_append(self.ledger_id);
    }
}

/// Per-topic OL writer bound to a metadata ledger index.
///
/// Invariant: `ready && !fenced` iff there is a usable `open_id` for append.
/// `prepared_id` is an OPEN successor that is **not** on the Index until roll.
#[derive(Clone)]
pub struct ManagedLedger {
    pub tenant: String,
    pub namespace: String,
    pub topic: String,
    meta: Arc<Store>,
    ol: Arc<RemoteOl>,
    policy: QuorumPolicy,
    /// Broker quota cache; Create reads namespace `MinBookies` from here.
    quota: Arc<Limiter>,
    inject: Arc<FaultInject>,
    /// Shared with Broker so MarkOrphan inject path bumps `orphan_marked`.
    orphan_marked: Arc<std::sync::atomic::AtomicU64>,
    inner: Arc<Mutex<Inner>>,
    /// Serializes roll / unload against each other.
    roll_lock: Arc<AsyncMutex<()>>,
    /// Serializes successor Create so load/roll/background share one Create.
    prepare_lock: Arc<AsyncMutex<()>>,
    /// Wakes appends waiting while the topic is not yet writable.
    write_ready: Arc<Notify>,
    /// Wakes drain waiters after the last in-flight append on a ledger completes.
    drain: Arc<Notify>,
    /// In-flight OL writes keyed by ledger id (old ledger may still drain after switch).
    inflight: Arc<Mutex<HashMap<u64, u32>>>,
    /// E=1 continue-service policy; default on.
    e1_loss: E1LossPolicy,
    /// Broker-wide (or test-local) tailing cache; not durable authority.
    cache: SharedEntryCache,
}

/// Consume action for an E=1 ledger under [`E1LossPolicy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum E1ConsumeHint {
    /// Normal read path.
    Read,
    /// Unique replica is down; retry later and do not skip.
    Wait,
    /// Timed out; skip remaining entries on this ledger.
    Lost,
}

struct Inner {
    ready: bool,
    open_id: Option<u64>,
    /// Pre-created successor OPEN ledger; absent from Index until attached.
    prepared_id: Option<u64>,
    /// Ledgers that no longer receive new assigns; drain then auto-close.
    closing: Vec<u64>,
    /// Set during unload / local fence so produce fails fast before OL close completes.
    fenced: bool,
    /// Topic ledger chain mirrored from the index; updated on load/open/roll.
    /// Avoids a Meta `get_index` round-trip on every dispatcher read.
    ledger_ids: Vec<u64>,
    /// E=1 wait records mirrored from the index. Consume hint reads this map
    /// instead of `get_index` on the hot path.
    e1_wait: BTreeMap<u64, E1WaitRecord>,
}

impl ManagedLedger {
    /// Purpose: Create an unloaded managed ledger bound to metadata + OL for one topic.
    ///
    /// Steps:
    /// 1. Copy tenant/namespace/topic identity strings.
    /// 2. Initialize inner state as not-ready with no open ledger and not fenced.
    /// 3. Share the broker quota cache so each Create reads the latest local `MinBookies`.
    /// 4. Callers must invoke [`Self::load`] before append.
    pub fn new(
        tenant: &str,
        ns: &str,
        topic: &str,
        meta: Arc<Store>,
        ol: Arc<RemoteOl>,
        policy: QuorumPolicy,
        quota: Arc<Limiter>,
        inject: Arc<FaultInject>,
        orphan_marked: Arc<std::sync::atomic::AtomicU64>,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            namespace: ns.into(),
            topic: topic.into(),
            meta,
            ol,
            policy,
            quota,
            inject,
            orphan_marked,
            inner: Arc::new(Mutex::new(Inner {
                ready: false,
                open_id: None,
                prepared_id: None,
                closing: Vec::new(),
                fenced: false,
                ledger_ids: Vec::new(),
                e1_wait: BTreeMap::new(),
            })),
            roll_lock: Arc::new(AsyncMutex::new(())),
            prepare_lock: Arc::new(AsyncMutex::new(())),
            write_ready: Arc::new(Notify::new()),
            drain: Arc::new(Notify::new()),
            inflight: Arc::new(Mutex::new(HashMap::new())),
            e1_loss: E1LossPolicy::default(),
            cache: Arc::new(EntryCache::from_env()),
        }
    }

    /// Install the broker E=1 loss policy (call before wrapping in [`Arc`]).
    pub fn with_e1_loss_policy(mut self, policy: E1LossPolicy) -> Self {
        self.e1_loss = policy;
        self
    }

    /// Share a broker-wide [`EntryCache`] (call before wrapping in [`Arc`]).
    ///
    /// Steps: replace the per-ledger default cache with `cache`.
    pub fn with_entry_cache(mut self, cache: SharedEntryCache) -> Self {
        self.cache = cache;
        self
    }

    /// Shared EntryCache handle (metrics / tests).
    pub fn entry_cache(&self) -> SharedEntryCache {
        Arc::clone(&self.cache)
    }

    /// Current open ledger id, if loaded and not cleared.
    ///
    /// Steps: lock inner → copy `open_id`.
    pub fn open_id(&self) -> Option<u64> {
        self.inner.lock().open_id
    }

    /// Pre-created successor ledger id, if Create has finished and it is not yet attached.
    ///
    /// Steps: lock inner → copy `prepared_id`.
    ///
    /// The id is absent from LedgerIndex until [`Self::roll`] attaches it.
    pub fn prepared_id(&self) -> Option<u64> {
        self.inner.lock().prepared_id
    }

    /// True when appends are allowed (loaded and not locally fenced).
    ///
    /// Steps: lock inner → `ready && !fenced`. Roll windows keep this true so
    /// produce can wait and resume on the successor.
    pub fn ready(&self) -> bool {
        let g = self.inner.lock();
        g.ready && !g.fenced
    }

    /// Purpose: Mark not-ready without closing OL (first step of unload / drain).
    ///
    /// Steps:
    /// 1. Set `fenced = true` and `ready = false` under the inner lock.
    /// 2. Wake appends waiting on a roll so they observe the fence.
    /// 3. Subsequent [`Self::append`] calls fail with `"topic not ready"` until a new load/open.
    ///
    /// Invariant: local fence precedes wait-inflight and OL close so dual-writer windows shrink.
    pub fn fence_local(&self) {
        {
            let mut g = self.inner.lock();
            g.fenced = true;
            g.ready = false;
        }
        self.write_ready.notify_waiters();
    }

    /// Purpose: Fence/recover prior open ledger (or reset index on failure), then open a new one.
    ///
    /// Steps:
    /// 1. Read the topic ledger index from metadata.
    /// 2. If an `open_ledger_id` exists, `fence_and_recover` it. On failure, record E=1 wait
    ///    when that ledger applies; otherwise mark orphan and [`Self::reset_index_and_open`].
    /// 3. Recover leftover OPEN ledgers still listed on the chain (roll close missed).
    /// 4. [`Self::open_and_prepare`] after recover, E=1 wait, no open id, or NotFound index.
    /// 5. [`Self::warm_ledger_meta`] so later consume/flush reads hit the process cache.
    /// 6. Propagate other metadata errors.
    pub async fn load(&self) -> anyhow::Result<()> {
        match self
            .meta
            .get_index(&self.tenant, &self.namespace, &self.topic)
            .await
        {
            Ok(rec) => {
                {
                    let mut g = self.inner.lock();
                    g.ledger_ids = rec.value.ledger_ids.clone();
                    g.e1_wait = rec.value.e1_wait.clone();
                }
                let keep_open = rec.value.open_ledger_id;
                if let Some(open) = keep_open {
                    if let Err(e) = self.ol.fence_and_recover(open).await {
                        // E=1 unique replica down: keep the chain, record wait, open a successor.
                        if self.ledger_e1_applies(open).await {
                            let lac = self.ol.last_entry_id(open).await.unwrap_or(-1);
                            self.note_e1_wait(open, lac).await?;
                        } else {
                            let _ = self.ol.mark_orphan(open).await;
                            self.reset_index_and_open(rec.version)
                                .await
                                .map_err(|e2| anyhow::anyhow!("{e}; reset: {e2}"))?;
                            self.warm_ledger_meta().await;
                            return Ok(());
                        }
                    }
                }
                self.recover_stale_open_chain(&rec.value.ledger_ids, keep_open)
                    .await;
                self.open_and_prepare().await?;
                self.warm_ledger_meta().await;
                Ok(())
            }
            Err(om_metadata::Error::NotFound) => {
                self.open_and_prepare().await?;
                self.warm_ledger_meta().await;
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: Prefetch LedgerMeta for every id on the local chain into the OL process cache.
    ///
    /// Steps:
    /// 1. Clone [`Self::ledger_ids_cached`].
    /// 2. [`RemoteOl::ledger_meta`] each id (writer slot, cache, or one Oxia get).
    /// 3. Ignore per-ledger errors so load still succeeds; consume may retry later.
    ///
    /// Used after [`Self::load`] so dispatch / cursor flush do not `spawn_blocking`
    /// a Meta get on the first read of a CLOSED ledger this Owner did not write.
    async fn warm_ledger_meta(&self) {
        for id in self.ledger_ids_cached() {
            if let Err(e) = self.ol.ledger_meta(id).await {
                tracing::debug!(ledger_id = id, error = %e, "warm LedgerMeta skipped");
            }
        }
    }

    /// Purpose: On load, fence leftover chain ledgers that are not CLOSED.
    ///
    /// Steps:
    /// 1. For each chain id except `keep_open`, skip when OL meta is already CLOSED.
    /// 2. `fence_and_recover` remaining ids (including when the closed check errors) so consume LAC can advance.
    ///
    /// Failure: recover errors are logged; load still opens a new writer.
    async fn recover_stale_open_chain(&self, ledger_ids: &[u64], keep_open: Option<u64>) {
        for &id in ledger_ids {
            if keep_open == Some(id) {
                continue;
            }
            if matches!(self.ol.ledger_is_closed(id).await, Ok(true)) {
                continue;
            }
            if let Err(e) = self.ol.fence_and_recover(id).await {
                tracing::warn!(
                    ledger_id = id,
                    error = %e,
                    "stale OPEN chain ledger recover failed"
                );
            }
        }
    }

    /// Purpose: Recover leftover OPEN chain ledgers and retry Close of draining predecessors
    /// while this broker stays Serving (trim must not wait for the next topic load).
    ///
    /// Steps:
    /// 1. Refresh the Index chain; fall back to the in-memory chain on error.
    /// 2. [`Self::recover_stale_open_chain`] except the current writable `open_id`.
    /// 3. Retry [`Self::drain_and_close`] for every id still in `closing`.
    ///
    /// Failure: recover / close errors are logged; the trim tick continues.
    pub async fn recover_stale_opens(&self) {
        if self.inner.lock().fenced {
            return;
        }
        let (cached, keep, closing) = {
            let g = self.inner.lock();
            (g.ledger_ids.clone(), g.open_id, g.closing.clone())
        };
        let ids = match self.refresh_ledger_ids().await {
            Ok(v) if !v.is_empty() => v,
            _ => cached,
        };
        self.recover_stale_open_chain(&ids, keep).await;
        for id in closing {
            if keep == Some(id) {
                continue;
            }
            if let Err(e) = self.drain_and_close(id).await {
                tracing::warn!(
                    ledger_id = id,
                    error = %e,
                    "trim-path close of draining ledger failed"
                );
            }
        }
    }

    /// Purpose: Open a new ledger for load/failover.
    ///
    /// Steps:
    /// 1. [`Self::open_new`] (Create + Index attach).
    /// 2. If the new open ledger already has entries, [`Self::spawn_prepare`].
    ///    Idle topics do not hold an unused successor (design 02: Create stays
    ///    off the produce path; pre-create starts once the ledger is in use).
    async fn open_and_prepare(&self) -> anyhow::Result<()> {
        self.open_new().await?;
        self.prepare_if_open_has_entries().await;
        Ok(())
    }

    /// Purpose: Start background successor Create when the open ledger already has data.
    ///
    /// Steps: read last entry id; if `>= 0`, [`Self::spawn_prepare`].
    async fn prepare_if_open_has_entries(&self) {
        let Some(open) = self.open_id() else {
            return;
        };
        if self.last_entry_id(open).await.unwrap_or(-1) >= 0 {
            self.spawn_prepare();
        }
    }

    /// Purpose: Kick successor pre-create from the trim/roll scanner.
    ///
    /// Steps: [`Self::spawn_prepare`] (no-op when a successor already exists).
    pub fn kick_prepare(&self) {
        self.spawn_prepare();
    }

    /// Purpose: Create an OL ledger and CAS-append it as the topic's open ledger.
    ///
    /// Steps:
    /// 1. [`Self::create_open_ledger`] (inject gate, then quota-cache `MinBookies` + OL Create).
    /// 2. Metadata `append_open_ledger` to link the new id into the index.
    /// 3. Store `open_id`, set `ready=true`, clear `fenced`.
    ///
    /// Used on load / failover. Graceful roll attaches a pre-created successor instead.
    async fn open_new(&self) -> anyhow::Result<()> {
        let id = self.create_open_ledger().await?;
        self.attach_open(id).await
    }

    /// Purpose: Create the load/failover open ledger, honoring the OL-down inject arm.
    ///
    /// Steps:
    /// 1. Consume an `ol_down` inject arm and fail without Create when armed.
    /// 2. [`Self::create_ledger`].
    ///
    /// Failure: inject, not enough bookies, or OL meta errors.
    async fn create_open_ledger(&self) -> anyhow::Result<u64> {
        if self.inject.take_ol_down() {
            anyhow::bail!("{}", crate::keys::fail::INJECT_OL);
        }
        self.create_ledger().await
    }

    /// Purpose: Read namespace `minBookies` from the broker quota cache for the next Create.
    ///
    /// Steps:
    /// 1. Look up `tenant/ns` in the in-memory limiter.
    /// 2. Return `0` on cache miss or when `min_bookies <= 0` so Create uses E / cluster `MIN_BOOKIES` / ratio.
    fn cached_ns_min_bookies(&self) -> usize {
        cached_ns_min_bookies(self.quota.as_ref(), &self.tenant, &self.namespace)
    }

    /// Purpose: Create one OPEN ledger in open-ledger (writer slot installed locally).
    ///
    /// Steps:
    /// 1. [`Self::cached_ns_min_bookies`] so Admin `MinBookies` updates apply after the local cache refresh.
    /// 2. `RemoteOl::create` with this topic's quorum policy and that namespace floor.
    ///
    /// Failure: Create admission, not enough bookies, or OL meta errors. Pre-create uses
    /// this path so it does not consume produce-path inject arms.
    async fn create_ledger(&self) -> anyhow::Result<u64> {
        let ns_min = self.cached_ns_min_bookies();
        Ok(self.ol.create(self.policy, ns_min).await?)
    }

    /// Purpose: Publish `id` as the local open writer after Index already names it open.
    ///
    /// Steps:
    /// 1. Set `open_id`, `ready=true`, clear `fenced`.
    /// 2. Drop `prepared_id` when it is `id`; push `id` onto the cached chain if missing.
    /// 3. Wake appends waiting for a writable ledger.
    fn publish_open(&self, id: u64) {
        {
            let mut g = self.inner.lock();
            g.open_id = Some(id);
            g.ready = true;
            g.fenced = false;
            if g.prepared_id == Some(id) {
                g.prepared_id = None;
            }
            if g.ledger_ids.last().copied() != Some(id) {
                g.ledger_ids.push(id);
            }
        }
        self.write_ready.notify_waiters();
    }

    /// Purpose: Re-read Index after an attach error to resolve timeout ambiguity.
    ///
    /// Steps:
    /// 1. Retry `get_index` a few times on transient errors.
    /// 2. Return true only when `open_ledger_id == id` and the chain contains `id`.
    /// 3. NotFound or a different open id → false.
    ///
    /// If every read fails, return false so the caller does not switch writes on a guess.
    async fn index_already_open(&self, id: u64) -> bool {
        for _ in 0..8 {
            match self
                .meta
                .get_index(&self.tenant, &self.namespace, &self.topic)
                .await
            {
                Ok(rec) => {
                    return rec.value.open_ledger_id == Some(id)
                        && rec.value.ledger_ids.iter().any(|x| *x == id);
                }
                Err(om_metadata::Error::NotFound) => return false,
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            }
        }
        false
    }

    /// Purpose: CAS-attach `id` as the sole open ledger and publish it locally.
    ///
    /// Steps:
    /// 1. Honor Index-CAS / OM-meta inject: MarkOrphan(`id`) and fail (design 12 §3).
    /// 2. Refuse attach when OL already MarkOrphaned `id`.
    /// 3. Metadata `append_open_ledger`.
    /// 4. On append error, re-read Index: if `id` is already open, treat as success
    ///    (CAS may have committed despite timeout / lost reply).
    /// 5. [`Self::publish_open`], [`Self::refresh_ledger_ids`] so the local chain
    ///    matches Index, and drop the prep record.
    ///
    /// Failure: Index still does not name `id` open → MarkOrphan(`id`) and error;
    /// local writer stays on the previous ledger.
    async fn attach_open(&self, id: u64) -> anyhow::Result<()> {
        // Design 12 §3: OL Create succeeded but Index CAS permanently fails → MarkOrphan(L').
        if self.inject.take_index_cas_fail() {
            return self
                .abandon_unlinked(id, crate::keys::fail::INJECT_INDEX_CAS)
                .await;
        }
        if self.inject.take_om_meta_down() {
            // Leave L' unlinked; MarkOrphan so GC can reclaim (same as permanent CAS abandon).
            return self
                .abandon_unlinked(id, crate::keys::fail::INJECT_OM_META)
                .await;
        }
        if self.ol.is_orphan(id).await.unwrap_or(false) {
            return self
                .abandon_unlinked(id, crate::keys::fail::ORPHAN_ATTACH)
                .await;
        }
        if let Err(e) = self
            .meta
            .append_open_ledger(&self.tenant, &self.namespace, &self.topic, id)
            .await
        {
            if self.index_already_open(id).await {
                self.publish_open(id);
                let _ = self.refresh_ledger_ids().await;
                let _ = self
                    .meta
                    .delete_prepared_ledger(&self.tenant, &self.namespace, &self.topic)
                    .await;
                return Ok(());
            }
            // Permanent attach abandon after append_open_ledger retries + re-read.
            self.orphan_ledger(id).await;
            self.clear_prepared_if(id);
            let _ = self
                .meta
                .delete_prepared_ledger(&self.tenant, &self.namespace, &self.topic)
                .await;
            return Err(e.into());
        }
        self.publish_open(id);
        // Index is authoritative: keep the local chain aligned after attach so a
        // predecessor already on Index cannot disappear from Earliest / dispatch.
        let _ = self.refresh_ledger_ids().await;
        let _ = self
            .meta
            .delete_prepared_ledger(&self.tenant, &self.namespace, &self.topic)
            .await;
        Ok(())
    }

    /// Purpose: Mark an unattached ledger orphan and bump the shared counter.
    ///
    /// Steps: best-effort `mark_orphan`; increment `orphan_marked`.
    async fn orphan_ledger(&self, id: u64) {
        let _ = self.ol.mark_orphan(id).await;
        self.orphan_marked.fetch_add(1, Ordering::Relaxed);
    }

    /// Purpose: MarkOrphan an unlinked ledger, drop it from `prepared_id` if present, and fail.
    ///
    /// Steps:
    /// 1. [`Self::orphan_ledger`].
    /// 2. [`Self::clear_prepared_if`].
    /// 3. Return `fail` as the caller-visible error.
    async fn abandon_unlinked(&self, id: u64, fail: &str) -> anyhow::Result<()> {
        self.orphan_ledger(id).await;
        self.clear_prepared_if(id);
        let _ = self
            .meta
            .delete_prepared_ledger(&self.tenant, &self.namespace, &self.topic)
            .await;
        anyhow::bail!("{fail}")
    }

    /// Purpose: Drop `prepared_id` when that ledger was abandoned.
    ///
    /// Steps: lock inner; if `prepared_id == id`, set it to `None`.
    fn clear_prepared_if(&self, id: u64) {
        let mut g = self.inner.lock();
        if g.prepared_id == Some(id) {
            g.prepared_id = None;
        }
    }

    /// Purpose: Replace a broken index with a fresh ledger (orphan path after fence failure).
    ///
    /// Steps:
    /// 1. Create a new OL ledger.
    /// 2. CAS the entire index to a single-id chain with that ledger open (`expect` version).
    /// 3. Mark inner ready with the new `open_id`.
    /// 4. Start background successor pre-create.
    ///
    /// Failure: CAS reject means a concurrent writer updated the index; caller sees the error.
    async fn reset_index_and_open(&self, expect: u64) -> anyhow::Result<()> {
        let id = self.create_open_ledger().await?;
        let v = om_metadata::LedgerIndexValue {
            ledger_ids: vec![id],
            open_ledger_id: Some(id),
            open_state_hint: Some(om_metadata::open_hint::OPEN.into()),
            ..Default::default()
        };
        if let Err(e) = self
            .meta
            .cas_index(&self.tenant, &self.namespace, &self.topic, expect, &v)
            .await
        {
            if !self.index_already_open(id).await {
                self.orphan_ledger(id).await;
                return Err(e.into());
            }
        }
        {
            let mut g = self.inner.lock();
            g.open_id = Some(id);
            g.ready = true;
            g.fenced = false;
            g.ledger_ids = vec![id];
            g.e1_wait.clear();
        }
        self.prepare_if_open_has_entries().await;
        Ok(())
    }

    /// Purpose: Kick off successor Create without blocking the caller.
    ///
    /// Steps:
    /// 1. Clone this handle so the task shares `prepare_lock` and `prepared_id`.
    /// 2. `tokio::spawn` [`Self::ensure_prepared`]; log failures (roll will retry Create).
    fn spawn_prepare(&self) {
        let handle = self.clone();
        tokio::spawn(async move {
            if let Err(e) = handle.ensure_prepared().await {
                tracing::warn!(error=%e, "ledger pre-create failed");
            }
        });
    }

    /// Purpose: Ensure a successor OPEN ledger exists while the current ledger stays writable.
    ///
    /// Steps:
    /// 1. Return immediately if `prepared_id` is already set or the ledger is fenced.
    /// 2. Take `prepare_lock` and re-check.
    /// 3. Create a new OL ledger (no produce-path inject).
    /// 4. Store it as `prepared_id` if still writable and unset; otherwise MarkOrphan the new id.
    /// 5. Publish the id at `prep/{tenant}/{ns}/{topic}`. If publish fails, MarkOrphan
    ///    and clear `prepared_id` so full reconcile cannot treat a live successor as garbage.
    ///
    /// Failure: Create errors propagate; Index is unchanged. Roll may call this again.
    /// Invariant: prepared ledger is never written as `openLedgerId` until roll attaches it.
    pub async fn ensure_prepared(&self) -> anyhow::Result<()> {
        self.drop_dead_prepared().await;
        {
            let g = self.inner.lock();
            if g.prepared_id.is_some() || g.fenced {
                return Ok(());
            }
        }
        let _guard = self.prepare_lock.lock().await;
        self.drop_dead_prepared().await;
        {
            let g = self.inner.lock();
            if g.prepared_id.is_some() || g.fenced || !g.ready {
                return Ok(());
            }
        }
        let id = self.create_ledger().await?;
        let keep = {
            let mut g = self.inner.lock();
            let writable = !g.fenced && g.ready;
            if writable && g.prepared_id.is_none() {
                g.prepared_id = Some(id);
                true
            } else {
                writable && g.prepared_id == Some(id)
            }
        };
        if !keep {
            self.orphan_ledger(id).await;
            return Ok(());
        }
        // Unpublished successors are invisible to full reconcile; after grace it
        // would MarkOrphan a ledger this owner still holds. Drop it and retry later.
        if let Err(e) = self
            .meta
            .put_prepared_ledger(&self.tenant, &self.namespace, &self.topic, id)
            .await
        {
            tracing::warn!(
                ledger_id = id,
                error = %e,
                "publish prepared successor failed"
            );
            self.clear_prepared_if(id);
            self.orphan_ledger(id).await;
        }
        Ok(())
    }

    /// Purpose: Snapshot whether appends may proceed on the current open ledger.
    ///
    /// Steps:
    /// 1. Lock inner and reject fenced / not-ready with `topic not ready`.
    /// 2. Return the current `open_id` (error if missing).
    ///
    /// Roll does not pause new assigns: after attach they go to the successor.
    fn try_writable_id(&self) -> anyhow::Result<u64> {
        let g = self.inner.lock();
        if g.fenced || !g.ready {
            anyhow::bail!("{}", crate::keys::fail::TOPIC_NOT_READY);
        }
        g.open_id.ok_or_else(|| anyhow::anyhow!("no open ledger"))
    }

    /// Purpose: Wait until this topic is writable (ready and unfenced).
    ///
    /// Steps:
    /// 1. [`Self::try_writable_id`]; return immediately when an id is available.
    /// 2. If not ready yet, register for `write_ready`, re-check, then await.
    /// 3. Loop until writable or fenced.
    async fn wait_writable(&self) -> anyhow::Result<u64> {
        loop {
            match self.try_writable_id() {
                Ok(open_id) => return Ok(open_id),
                Err(e) => {
                    let g = self.inner.lock();
                    if g.fenced || !g.ready {
                        return Err(e);
                    }
                }
            }
            let notified = self.write_ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.try_writable_id() {
                Ok(open_id) => return Ok(open_id),
                Err(e) => {
                    let g = self.inner.lock();
                    if g.fenced || !g.ready {
                        return Err(e);
                    }
                }
            }
            notified.await;
        }
    }

    /// Purpose: Claim an in-flight append slot on `open_id` if that ledger is still the open writer.
    ///
    /// Steps:
    /// 1. Under the inner lock, reject if fenced, not ready, or `open_id` changed.
    /// 2. Increment per-ledger `inflight` while still holding the lock so drain cannot miss this write.
    /// 3. Return true so the caller may OL-append; false means retry wait/claim.
    fn begin_append(&self, open_id: u64) -> bool {
        let g = self.inner.lock();
        if g.fenced || !g.ready || g.open_id != Some(open_id) {
            return false;
        }
        *self.inflight.lock().entry(open_id).or_insert(0) += 1;
        true
    }

    /// Purpose: Wait for a writable ledger and claim an in-flight write slot.
    ///
    /// Steps:
    /// 1. [`Self::wait_writable`] until a candidate `open_id` is available.
    /// 2. [`Self::begin_append`]; if roll started between wait and claim, loop.
    async fn claim_writable(&self) -> anyhow::Result<u64> {
        loop {
            let open_id = self.wait_writable().await?;
            if self.begin_append(open_id) {
                return Ok(open_id);
            }
        }
    }

    /// Purpose: Decrement in-flight append count for `ledger_id` and wake drain waiters when it hits zero.
    ///
    /// Steps: decrement map entry; remove at zero; `drain.notify_waiters`.
    fn end_append(&self, ledger_id: u64) {
        let mut m = self.inflight.lock();
        if let Some(n) = m.get_mut(&ledger_id) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                m.remove(&ledger_id);
            }
        }
        drop(m);
        self.drain.notify_waiters();
    }

    /// Purpose: In-flight count for one ledger.
    ///
    /// Steps: lock map → copy count or 0.
    fn ledger_inflight(&self, ledger_id: u64) -> u32 {
        self.inflight.lock().get(&ledger_id).copied().unwrap_or(0)
    }

    /// Purpose: Total in-flight OL writes across open and draining ledgers.
    ///
    /// Steps: sum map values.
    fn total_inflight(&self) -> u32 {
        self.inflight.lock().values().copied().sum()
    }

    /// Purpose: Wait until `ledger_id` has no in-flight OL writes.
    ///
    /// Steps:
    /// 1. If count is 0, return.
    /// 2. Else register on `drain`, re-check, await, and loop.
    async fn wait_ledger_drained(&self, ledger_id: u64) {
        loop {
            if self.ledger_inflight(ledger_id) == 0 {
                return;
            }
            let notified = self.drain.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.ledger_inflight(ledger_id) == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Purpose: Wait until no append holds an in-flight OL write on any ledger.
    ///
    /// Steps:
    /// 1. If total in-flight is 0, return.
    /// 2. Else register on `drain`, re-check, await, and loop.
    async fn wait_inflight_appends(&self) {
        loop {
            if self.total_inflight() == 0 {
                return;
            }
            let notified = self.drain.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.total_inflight() == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Purpose: OL-append `payload` after claiming a writable slot; always releases the in-flight count.
    ///
    /// Steps:
    /// 1. [`Self::claim_writable`] for a usable `open_id`.
    /// 2. Hold an [`InflightGuard`] across inject and OL append.
    /// 3. Return `(open_id, OL result)` so the caller can decide whether to roll.
    async fn append_once(
        &self,
        payload: Bytes,
    ) -> anyhow::Result<(u64, Result<u64, om_ol::Error>)> {
        let open_id = self.claim_writable().await?;
        let _inflight = InflightGuard {
            ledger: self,
            ledger_id: open_id,
        };
        if self.inject.take_ol_down() {
            anyhow::bail!("{}", crate::keys::fail::INJECT_OL);
        }
        let result = self.ol.append_bytes(open_id, payload).await;
        Ok((open_id, result))
    }

    /// Purpose: Append payload to the open ledger; wait through roll; retry once after fence/seal.
    ///
    /// Steps:
    /// 1. [`Self::append_once`] on the current open ledger.
    /// 2. On success return `(open_id, entry_id)`.
    /// 3. On Fenced/Sealed/Unavailable: advance ensemble, [`Self::roll`], [`Self::append_once`] once more.
    /// 4. Other OL errors propagate without retry.
    ///
    /// Invariant: Create of the successor is not performed on this path when pre-create already ran.
    pub async fn append(&self, payload: &[u8]) -> anyhow::Result<(u64, u64)> {
        self.append_bytes(Bytes::copy_from_slice(payload)).await
    }

    /// Same as [`Self::append`] with a shared payload buffer.
    ///
    /// Steps: [`Self::append_once`]; on fence/seal/unavailable roll and retry once;
    /// write-through the EntryCache after Qa success.
    pub async fn append_bytes(&self, payload: Bytes) -> anyhow::Result<(u64, u64)> {
        let (open_id, result) = self.append_once(payload.clone()).await?;
        match result {
            Ok(eid) => {
                self.cache.insert(open_id, eid, payload);
                self.spawn_prepare();
                Ok((open_id, eid))
            }
            Err(om_ol::Error::Fenced)
            | Err(om_ol::Error::Sealed)
            | Err(om_ol::Error::Unavailable(_)) => {
                self.ol.advance_ensemble(self.policy.e as usize);
                self.roll().await?;
                let (open_id, result) = self.append_once(payload.clone()).await?;
                let eid = result?;
                self.cache.insert(open_id, eid, payload);
                Ok((open_id, eid))
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: Switch new writes to the pre-created successor; drain and auto-close the old ledger.
    ///
    /// Steps:
    /// 1. Take `roll_lock` so only one switch runs.
    /// 2. Refuse the switch when Create admission fails (design 07 §4.1): do not attach a
    ///    successor that was pre-created before the outage onto the remaining bookies.
    /// 3. [`Self::ensure_prepared`] while L_old is still writable.
    /// 4. Attach the prepared id to Index and publish it as `open_id` so new assigns go to L_new.
    /// 5. Record L_old in `closing` (no new assigns), drain in-flight, then auto Close.
    /// 6. Spawn pre-create of the next successor. Produce does not wait on step 5.
    ///
    /// Failure: Create admission, prepared Create, or Index attach fails → L_old stays the open writer.
    /// Close of L_old is not on the produce path; in-flight writes on L_old finish first.
    pub async fn roll(&self) -> anyhow::Result<()> {
        let _guard = self.roll_lock.lock().await;
        if self.inner.lock().fenced {
            anyhow::bail!("{}", crate::keys::fail::TOPIC_NOT_READY);
        }
        // Design 07 §4.1: size/time roll is skipped and recovery roll must fail when
        // writable bookies are below the Create floor. A successor created before the
        // outage must not be attached, or writes would concentrate on the survivors.
        self.ol
            .admit_create_capacity(self.policy, self.cached_ns_min_bookies())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        // Create while L_old is still writable (design 02 §3.1 pre-create).
        self.drop_dead_prepared().await;
        self.ensure_prepared().await?;
        let (old, next) = {
            let g = self.inner.lock();
            let old = g.open_id.ok_or_else(|| anyhow::anyhow!("no open ledger"))?;
            let next = g
                .prepared_id
                .ok_or_else(|| anyhow::anyhow!("no prepared ledger"))?;
            (old, next)
        };
        self.attach_open(next).await?;
        {
            let mut g = self.inner.lock();
            if !g.closing.contains(&old) {
                g.closing.push(old);
            }
        }
        // New writes already target L_new; waiting here does not block produce.
        if let Err(e) = self.drain_and_close(old).await {
            if self.defer_e1_close(old).await {
                tracing::info!(
                    ledger_id = old,
                    error=%e,
                    "E=1 replica down; leaving old ledger unclosed"
                );
            } else {
                tracing::debug!(ledger_id = old, error=%e, "auto-close after roll failed");
                self.spawn_drain_close(old);
            }
        }
        self.spawn_prepare();
        Ok(())
    }

    /// Purpose: Retry drain-and-close of `old` without blocking the roll caller.
    ///
    /// Steps:
    /// 1. Clone this handle and `tokio::spawn` a retry loop.
    /// 2. Call [`Self::drain_and_close`] until it succeeds or the topic is locally fenced.
    /// 3. Sleep with backoff (50ms … 1s) between failures so a transient OL error cannot
    ///    leave the predecessor OPEN for the rest of the Serving lifetime.
    fn spawn_drain_close(&self, old: u64) {
        let handle = self.clone();
        tokio::spawn(async move {
            let mut sleep_ms = 50u64;
            loop {
                if handle.inner.lock().fenced {
                    return;
                }
                match handle.drain_and_close(old).await {
                    Ok(()) => return,
                    Err(e) => {
                        tracing::debug!(
                            ledger_id = old,
                            error = %e,
                            sleep_ms,
                            "auto-close retry failed"
                        );
                        tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                        sleep_ms = (sleep_ms.saturating_mul(2)).min(1000);
                    }
                }
            }
        });
    }

    /// Purpose: Drain in-flight writes on a ledger that no longer takes new assigns, then Close.
    ///
    /// Steps:
    /// 1. [`Self::wait_ledger_drained`].
    /// 2. If the topic is fenced, return so unload can Close.
    /// 3. [`Self::close_current`] with recover on persistent Close failure.
    /// 4. Drop `old` from `closing`.
    async fn drain_and_close(&self, old: u64) -> anyhow::Result<()> {
        self.wait_ledger_drained(old).await;
        if self.inner.lock().fenced {
            return Ok(());
        }
        self.close_current(old, true).await?;
        let mut g = self.inner.lock();
        g.closing.retain(|id| *id != old);
        Ok(())
    }

    /// Purpose: Close `old`, retrying while OL still has pending adds.
    ///
    /// Steps:
    /// 1. Call `ol.close`.
    /// 2. On `Unavailable` (pending adds, or recover while LAC is still unknown): sleep and retry up to [`CLOSE_PENDING_RETRIES`].
    /// 3. If `force_recover` or Close fails for a non-pending reason: `fence_and_recover`.
    ///
    /// Failure: exhausted pending retries without `force_recover` → error (caller keeps OPEN).
    /// `force_recover=true` (roll drain and unload): after retries, fence so the ledger cannot stay half-open.
    async fn close_current(&self, old: u64, force_recover: bool) -> anyhow::Result<()> {
        let mut last_unavail = None;
        for _ in 0..CLOSE_PENDING_RETRIES {
            match self.ol.close(old).await {
                Ok(_) => return Ok(()),
                Err(om_ol::Error::Unavailable(msg)) => {
                    last_unavail = Some(msg);
                    tokio::time::sleep(Duration::from_millis(CLOSE_PENDING_SLEEP_MS)).await;
                }
                Err(e) => {
                    if self.defer_e1_close(old).await {
                        return Ok(());
                    }
                    self.recover_after_close(old, &e.to_string()).await?;
                    return Ok(());
                }
            }
        }
        if force_recover {
            if self.defer_e1_close(old).await {
                return Ok(());
            }
            let msg = last_unavail.as_deref().unwrap_or("close pending");
            self.recover_after_close(old, msg).await?;
            return Ok(());
        }
        anyhow::bail!(
            "close blocked: {}",
            last_unavail.unwrap_or_else(|| "pending adds".into())
        )
    }

    /// Purpose: Fence-recover `old` after Close could not finish.
    ///
    /// Steps: `fence_and_recover`; map a recover failure to `close={reason} recover={err}`.
    async fn recover_after_close(&self, old: u64, reason: &str) -> anyhow::Result<()> {
        self.ol
            .fence_and_recover(old)
            .await
            .map_err(|r| anyhow::anyhow!("close={reason} recover={r}"))?;
        Ok(())
    }

    /// Purpose: Fence locally, close/recover open and draining ledgers, orphan unused successor, clear index open pointer.
    ///
    /// Steps:
    /// 1. Under lock: set fenced/not-ready and take `open_id`, `prepared_id`, and `closing`.
    /// 2. Wait in-flight appends on every ledger; OL close each open/closing id (pending retries, then fence-recover).
    /// 3. MarkOrphan the unused prepared ledger if any (not on Index).
    /// 4. Best-effort metadata `clear_open_ledger` so a future owner does not inherit a stale open pointer.
    pub async fn close_for_unload(&self) -> anyhow::Result<()> {
        let _guard = self.roll_lock.lock().await;
        let (old, prepared, closing) = {
            let mut g = self.inner.lock();
            g.fenced = true;
            g.ready = false;
            g.ledger_ids.clear();
            g.e1_wait.clear();
            let closing = std::mem::take(&mut g.closing);
            (g.open_id.take(), g.prepared_id.take(), closing)
        };
        self.write_ready.notify_waiters();
        self.wait_inflight_appends().await;
        for id in closing {
            if Some(id) != old {
                if self.defer_e1_close(id).await {
                    continue;
                }
                self.close_current(id, true).await?;
            }
        }
        if let Some(old) = old {
            if !self.defer_e1_close(old).await {
                self.close_current(old, true).await?;
            }
            let _ = self
                .meta
                .clear_open_ledger(&self.tenant, &self.namespace, &self.topic, old)
                .await;
        }
        if let Some(prepared) = prepared {
            self.orphan_ledger(prepared).await;
        }
        let _ = self
            .meta
            .delete_prepared_ledger(&self.tenant, &self.namespace, &self.topic)
            .await;
        Ok(())
    }

    /// Read one entry: EntryCache first, then OL.
    ///
    /// Steps:
    /// 1. Return a cache hit without contacting bookies.
    /// 2. On miss, [`RemoteOl::read`] (async bookie ReadEntry).
    /// 3. Insert the payload into the cache and return it.
    ///
    /// Failure: OL errors propagate; a miss is not treated as absence.
    pub async fn read_entry(&self, ledger_id: u64, entry_id: u64) -> anyhow::Result<Bytes> {
        if let Some(hit) = self.cache.get(ledger_id, entry_id) {
            return Ok(hit);
        }
        let payload = Bytes::from(self.ol.read(ledger_id, entry_id).await?);
        self.cache.insert(ledger_id, entry_id, payload.clone());
        Ok(payload)
    }

    /// Read a contiguous prefix starting at `from_entry_id`, at most `max` entries.
    ///
    /// Steps:
    /// 1. Serve a fully cached prefix without OL when every id in `[from, from+max)` hits.
    /// 2. Otherwise [`RemoteOl::read_entries`] for the window (range Bookie read).
    ///    A range error is logged and treated as an empty fetch so step 4 can run.
    /// 3. Insert each returned payload into the cache.
    /// 4. If the range fails or is shorter than `max` but the first id should exist,
    ///    fall back to [`Self::read_entry`] for remaining ids until a miss.
    ///    A fallback miss is logged with the ledger and entry id.
    ///
    /// Returns pairs in log order. An empty vec means the first id was not readable
    /// (caller must not skip the ledger).
    pub async fn read_entries(
        &self,
        ledger_id: u64,
        from_entry_id: u64,
        max: usize,
    ) -> anyhow::Result<Vec<(u64, Bytes)>> {
        if max == 0 {
            return Ok(Vec::new());
        }
        let mut cached = Vec::with_capacity(max);
        for i in 0..max {
            let eid = from_entry_id.saturating_add(i as u64);
            match self.cache.get(ledger_id, eid) {
                Some(p) => cached.push((eid, p)),
                None => break,
            }
        }
        if cached.len() == max {
            return Ok(cached);
        }
        let start = from_entry_id.saturating_add(cached.len() as u64);
        let need = max - cached.len();
        // Range RPC can fail on an oversized frame or a transient replica error.
        // Fall back to single ReadEntry so consume still drains.
        let fetched = match self.ol.read_entries(ledger_id, start, need).await {
            Ok(entries) => entries,
            Err(e) => {
                tracing::warn!(
                    ledger_id,
                    start,
                    need,
                    error = %e,
                    "range read failed; falling back to ReadEntry"
                );
                Vec::new()
            }
        };
        let mut expect = start;
        for (eid, payload) in fetched {
            if eid != expect {
                tracing::warn!(
                    ledger_id,
                    expect,
                    got = eid,
                    "range read returned a non-contiguous id; falling back to ReadEntry"
                );
                break;
            }
            let bytes = Bytes::from(payload);
            self.cache.insert(ledger_id, eid, bytes.clone());
            cached.push((eid, bytes));
            expect = expect.saturating_add(1);
        }
        // Range merge can stop early on a striped miss; fill remaining ids with
        // single reads. Caller caps `max` by last entry id so a miss means stop.
        while cached.len() < max {
            let eid = from_entry_id.saturating_add(cached.len() as u64);
            match self.read_entry(ledger_id, eid).await {
                Ok(p) => cached.push((eid, p)),
                Err(e) => {
                    tracing::warn!(
                        ledger_id,
                        entry_id = eid,
                        filled = cached.len(),
                        max,
                        error = %e,
                        "single read fallback stopped"
                    );
                    break;
                }
            }
        }
        Ok(cached)
    }

    /// True when OL confirmed `entry_id` is absent on every reachable replica.
    ///
    /// Steps:
    /// 1. [`RemoteOl::entry_confirmed_absent`].
    /// 2. `Ok(true)` only for confirmed absence; present → `Ok(false)`.
    ///
    /// Failure: quorum / transport errors propagate so callers must not skip the ledger.
    pub async fn entry_confirmed_absent(
        &self,
        ledger_id: u64,
        entry_id: u64,
    ) -> anyhow::Result<bool> {
        Ok(self.ol.entry_confirmed_absent(ledger_id, entry_id).await?)
    }

    /// Consume hint for `ledger_id` under the E=1 loss policy.
    ///
    /// Steps:
    /// 1. Policy off → [`E1ConsumeHint::Read`].
    /// 2. Look up the in-memory `e1_wait` cache (no Meta round-trip on the hot path).
    /// 3. Missing wait → Read. `lost` → Lost.
    /// 4. Replica writable → Read; otherwise Wait (do not skip).
    ///
    /// `E > 1` ledgers are never recorded in `e1_wait`, so they return Read.
    pub async fn e1_consume_hint(&self, ledger_id: u64) -> E1ConsumeHint {
        if !self.e1_loss.enabled {
            return E1ConsumeHint::Read;
        }
        let wait = self.inner.lock().e1_wait.get(&ledger_id).cloned();
        let Some(wait) = wait else {
            return E1ConsumeHint::Read;
        };
        if wait.lost {
            return E1ConsumeHint::Lost;
        }
        if self.ensemble_writable(ledger_id).await {
            E1ConsumeHint::Read
        } else {
            E1ConsumeHint::Wait
        }
    }

    /// Recover / close returned E=1 ledgers, or mark them lost after timeout.
    ///
    /// No-op when the policy is off. `E > 1` ledgers are never recorded in `e1_wait`.
    pub async fn tick_e1_wait(&self) -> anyhow::Result<()> {
        if !self.e1_loss.enabled {
            return Ok(());
        }
        let rec = match self
            .meta
            .get_index(&self.tenant, &self.namespace, &self.topic)
            .await
        {
            Ok(r) => r,
            Err(om_metadata::Error::NotFound) => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let now = self.meta.clock.now_unix_milli();
        let waits: Vec<(u64, E1WaitRecord)> = rec
            .value
            .e1_wait
            .iter()
            .map(|(id, w)| (*id, w.clone()))
            .collect();
        for (id, wait) in waits {
            if self.ensemble_writable(id).await {
                if self.ol.fence_and_recover(id).await.is_ok() {
                    let _ = self.ol.close(id).await;
                    if !wait.lost {
                        self.clear_e1_wait(id).await?;
                    }
                }
                continue;
            }
            if !wait.lost && e1_policy::timed_out(self.e1_loss, wait.since_ms, now) {
                self.mark_e1_lost(id, wait.lac).await?;
            }
        }
        Ok(())
    }

    /// Last contiguous durable entry id for a ledger (`-1` if none), via OL.
    ///
    /// Steps: delegate to [`RemoteOl::last_entry_id`], which scans bookies when writer/meta LAC is still `-1`.
    pub async fn last_entry_id(&self, ledger_id: u64) -> anyhow::Result<i64> {
        Ok(self.ol.last_entry_id(ledger_id).await?)
    }

    /// True when OL LedgerMeta is CLOSED (authoritative; Index hint is unused).
    ///
    /// Steps: delegate to [`RemoteOl::ledger_is_closed`].
    ///
    /// OPEN / IN_RECOVERY return `false`. Missing meta or store errors propagate.
    pub async fn ledger_is_closed(&self, ledger_id: u64) -> anyhow::Result<bool> {
        Ok(self.ol.ledger_is_closed(ledger_id).await?)
    }

    /// Purpose: Return the topic ledger id chain (cached; empty if unknown / unloaded).
    ///
    /// Steps:
    /// 1. If the in-memory chain is non-empty, return a clone (hot path for dispatch).
    /// 2. Else refresh from metadata via [`Self::refresh_ledger_ids`].
    ///
    /// Callers that need a successor after the cached tip should use
    /// [`Self::refresh_ledger_ids`] when the local chain looks exhausted.
    ///
    /// The prepared successor is **not** included until roll attaches it.
    pub async fn ledger_ids(&self) -> anyhow::Result<Vec<u64>> {
        let cached = self.ledger_ids_cached();
        if !cached.is_empty() {
            return Ok(cached);
        }
        self.refresh_ledger_ids().await
    }

    /// Clone the in-memory ledger chain without a metadata round-trip.
    ///
    /// Used when a refresh failed and the caller can still seed from cache.
    pub fn ledger_ids_cached(&self) -> Vec<u64> {
        self.inner.lock().ledger_ids.clone()
    }

    /// Purpose: Reload the ledger chain from metadata into the local cache.
    ///
    /// Steps:
    /// 1. Metadata `get_index` for this topic.
    /// 2. On Ok, store and return `ledger_ids`; on NotFound clear cache and return `[]`.
    /// 3. Other errors propagate without mutating the cache.
    ///
    /// Used when dispatch needs a ledger beyond the cached tip (concurrent roll),
    /// or when the cache was empty after load races.
    pub async fn refresh_ledger_ids(&self) -> anyhow::Result<Vec<u64>> {
        match self
            .meta
            .get_index(&self.tenant, &self.namespace, &self.topic)
            .await
        {
            Ok(rec) => {
                let ids = rec.value.ledger_ids;
                let mut g = self.inner.lock();
                g.ledger_ids = ids.clone();
                g.e1_wait = rec.value.e1_wait;
                Ok(ids)
            }
            Err(om_metadata::Error::NotFound) => {
                let mut g = self.inner.lock();
                g.ledger_ids.clear();
                g.e1_wait.clear();
                Ok(vec![])
            }
            Err(e) => Err(e.into()),
        }
    }

    /// True when policy is on and this ledger's ensemble size is 1.
    async fn ledger_e1_applies(&self, ledger_id: u64) -> bool {
        if !self.e1_loss.enabled {
            return false;
        }
        match self.ol.ledger_meta(ledger_id).await {
            Ok(meta) => e1_policy::applies(self.e1_loss, meta.quorum.e),
            Err(_) => e1_policy::applies(self.e1_loss, self.policy.e),
        }
    }

    /// True when every ensemble member is in the live writable set.
    async fn ensemble_writable(&self, ledger_id: u64) -> bool {
        let Ok(meta) = self.ol.ledger_meta(ledger_id).await else {
            return false;
        };
        meta.fragments
            .iter()
            .all(|frag| frag.ensemble.iter().all(|id| self.ol.bookie_writable(id)))
    }

    /// Orphan a pre-created successor whose E=1 replica is no longer writable.
    async fn drop_dead_prepared(&self) {
        let Some(pid) = self.inner.lock().prepared_id else {
            return;
        };
        if !self.ledger_e1_applies(pid).await {
            return;
        }
        if self.ensemble_writable(pid).await {
            return;
        }
        self.orphan_ledger(pid).await;
        self.clear_prepared_if(pid);
    }

    /// Record E=1 wait and skip recover/close while the unique replica is down.
    async fn defer_e1_close(&self, ledger_id: u64) -> bool {
        if !self.ledger_e1_applies(ledger_id).await {
            return false;
        }
        if self.ensemble_writable(ledger_id).await {
            return false;
        }
        let lac = self.ol.last_entry_id(ledger_id).await.unwrap_or(-1);
        if let Err(e) = self.note_e1_wait(ledger_id, lac).await {
            tracing::warn!(ledger_id, error=%e, "E=1 wait record failed");
        }
        true
    }

    /// CAS `e1_wait[ledger_id]` if absent; keep the first `since_ms`.
    async fn note_e1_wait(&self, ledger_id: u64, lac: i64) -> anyhow::Result<()> {
        let now = self.meta.clock.now_unix_milli();
        for _ in 0..16 {
            let rec = self
                .meta
                .get_index(&self.tenant, &self.namespace, &self.topic)
                .await?;
            let mut v = rec.value;
            v.e1_wait.entry(ledger_id).or_insert(E1WaitRecord {
                since_ms: now,
                lac,
                lost: false,
            });
            match self
                .meta
                .cas_index(&self.tenant, &self.namespace, &self.topic, rec.version, &v)
                .await
            {
                Ok(_) => {
                    self.inner.lock().e1_wait = v.e1_wait;
                    return Ok(());
                }
                Err(om_metadata::Error::VersionConflict) => continue,
                Err(e) => return Err(e.into()),
            }
        }
        anyhow::bail!("e1 wait cas exhausted")
    }

    /// Drop wait state after the original bookie recovered and the ledger closed.
    async fn clear_e1_wait(&self, ledger_id: u64) -> anyhow::Result<()> {
        for _ in 0..16 {
            let rec = self
                .meta
                .get_index(&self.tenant, &self.namespace, &self.topic)
                .await?;
            let mut v = rec.value;
            if v.e1_wait.remove(&ledger_id).is_none() {
                return Ok(());
            }
            match self
                .meta
                .cas_index(&self.tenant, &self.namespace, &self.topic, rec.version, &v)
                .await
            {
                Ok(_) => {
                    self.inner.lock().e1_wait = v.e1_wait;
                    return Ok(());
                }
                Err(om_metadata::Error::VersionConflict) => continue,
                Err(e) => return Err(e.into()),
            }
        }
        anyhow::bail!("e1 wait clear cas exhausted")
    }

    /// Mark the ledger lost; close meta with the recorded LAC when known.
    async fn mark_e1_lost(&self, ledger_id: u64, lac: i64) -> anyhow::Result<()> {
        // Pin CLOSED only when LAC is known; `-1` on OPEN meta would drop unread entries.
        if lac >= 0 {
            let _ = self.ol.close_at(ledger_id, lac).await;
        }
        for _ in 0..16 {
            let rec = self
                .meta
                .get_index(&self.tenant, &self.namespace, &self.topic)
                .await?;
            let mut v = rec.value;
            let entry = v.e1_wait.entry(ledger_id).or_insert(E1WaitRecord {
                since_ms: self.meta.clock.now_unix_milli(),
                lac,
                lost: true,
            });
            entry.lost = true;
            match self
                .meta
                .cas_index(&self.tenant, &self.namespace, &self.topic, rec.version, &v)
                .await
            {
                Ok(_) => {
                    self.inner.lock().e1_wait = v.e1_wait;
                    tracing::warn!(ledger_id, lac, "E=1 ledger marked lost");
                    return Ok(());
                }
                Err(om_metadata::Error::VersionConflict) => continue,
                Err(e) => return Err(e.into()),
            }
        }
        anyhow::bail!("e1 lost cas exhausted")
    }
}

/// Purpose: Resolve namespace `minBookies` for Create from the broker quota cache.
///
/// Steps:
/// 1. `Limiter::get_policy` for `tenant/ns`.
/// 2. On miss, return `0` (unset: do not raise the Create floor).
/// 3. Return the stored floor when `min_bookies > 0`; otherwise `0`.
fn cached_ns_min_bookies(quota: &Limiter, tenant: &str, ns: &str) -> usize {
    let Some(policy) = quota.get_policy(&om_metadata::ns_id(tenant, ns)) else {
        return 0;
    };
    if policy.min_bookies > 0 {
        policy.min_bookies as usize
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quota::Policy;

    #[test]
    fn cached_ns_min_bookies_follows_quota_set() {
        let quota = Limiter::new();
        // Cache miss / unset: do not raise the Create floor.
        assert_eq!(cached_ns_min_bookies(&quota, "t", "ns"), 0);
        let mut policy = Policy::default();
        policy.min_bookies = 5;
        quota.set_policy(&om_metadata::ns_id("t", "ns"), policy.clone());
        assert_eq!(cached_ns_min_bookies(&quota, "t", "ns"), 5);
        policy.min_bookies = 2;
        quota.set_policy(&om_metadata::ns_id("t", "ns"), policy.clone());
        assert_eq!(cached_ns_min_bookies(&quota, "t", "ns"), 2);
        policy.min_bookies = 0;
        quota.set_policy(&om_metadata::ns_id("t", "ns"), policy);
        assert_eq!(cached_ns_min_bookies(&quota, "t", "ns"), 0);
    }
}
