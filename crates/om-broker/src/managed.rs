//! Managed ledger: topic-scoped open-ledger writer with index CAS and fence/roll.
//!
//! On load, recovers (or orphans + resets) the open ledger from metadata, then
//! creates a new open fragment. Appends roll on fence/seal/unavailable; unload
//! closes the open ledger and clears the index open pointer.

use crate::inject::FaultInject;
use om_metadata::Store;
use om_ol::{QuorumPolicy, RemoteOl};
use parking_lot::Mutex;
use std::sync::Arc;

/// Per-topic OL writer bound to a metadata ledger index.
///
/// Invariant: `ready && !fenced` iff there is a usable `open_id` for append.
pub struct ManagedLedger {
    pub tenant: String,
    pub namespace: String,
    pub topic: String,
    meta: Arc<Store>,
    ol: Arc<RemoteOl>,
    policy: QuorumPolicy,
    inject: Arc<FaultInject>,
    /// Shared with Broker so MarkOrphan inject path bumps `orphan_marked`.
    orphan_marked: Arc<std::sync::atomic::AtomicU64>,
    inner: Mutex<Inner>,
}

struct Inner {
    ready: bool,
    open_id: Option<u64>,
    /// Set during unload / local fence so produce fails fast before OL close completes.
    fenced: bool,
    /// Topic ledger chain mirrored from the index; updated on load/open/roll.
    /// Avoids a Meta `get_index` round-trip on every dispatcher read.
    ledger_ids: Vec<u64>,
}

impl ManagedLedger {
    /// Purpose: Create an unloaded managed ledger bound to metadata + OL for one topic.
    ///
    /// Steps:
    /// 1. Copy tenant/namespace/topic identity strings.
    /// 2. Initialize inner state as not-ready with no open ledger and not fenced.
    /// 3. Callers must invoke [`Self::load`] before append.
    pub fn new(
        tenant: &str,
        ns: &str,
        topic: &str,
        meta: Arc<Store>,
        ol: Arc<RemoteOl>,
        policy: QuorumPolicy,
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
            inject,
            orphan_marked,
            inner: Mutex::new(Inner {
                ready: false,
                open_id: None,
                fenced: false,
                ledger_ids: Vec::new(),
            }),
        }
    }

    /// Current open ledger id, if loaded and not cleared.
    ///
    /// Steps: lock inner → copy `open_id`.
    pub fn open_id(&self) -> Option<u64> {
        self.inner.lock().open_id
    }

    /// True when appends are allowed (loaded and not locally fenced).
    ///
    /// Steps: lock inner → `ready && !fenced`.
    pub fn ready(&self) -> bool {
        let g = self.inner.lock();
        g.ready && !g.fenced
    }

    /// Purpose: Mark not-ready without closing OL (first step of unload / drain).
    ///
    /// Steps:
    /// 1. Set `fenced = true` and `ready = false` under the inner lock.
    /// 2. Subsequent [`Self::append`] calls fail with `"topic not ready"` until a new load/open.
    ///
    /// Invariant: local fence precedes wait-inflight and OL close so dual-writer windows shrink.
    pub fn fence_local(&self) {
        let mut g = self.inner.lock();
        g.fenced = true;
        g.ready = false;
    }

    /// Purpose: Fence/recover prior open ledger (or reset index on failure), then open a new one.
    ///
    /// Steps:
    /// 1. Read the topic ledger index from metadata.
    /// 2. If an `open_ledger_id` exists, `fence_and_recover` it; on failure mark orphan and [`Self::reset_index_and_open`].
    /// 3. On successful recover (or no open id / NotFound index), call [`Self::open_new`].
    /// 4. Propagate other metadata errors.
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
                }
                if let Some(open) = rec.value.open_ledger_id {
                    match self.ol.fence_and_recover(open).await {
                        Ok(_) => {}
                        Err(e) => {
                            let _ = self.ol.mark_orphan(open).await;
                            return self
                                .reset_index_and_open(rec.version)
                                .await
                                .map_err(|e2| anyhow::anyhow!("{e}; reset: {e2}"));
                        }
                    }
                    return self.open_new().await;
                }
                self.open_new().await
            }
            Err(om_metadata::Error::NotFound) => self.open_new().await,
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: Create an OL ledger and CAS-append it as the topic's open ledger.
    ///
    /// Steps:
    /// 1. OL `create` with the configured quorum policy.
    /// 2. Metadata `append_open_ledger` to link the new id into the index.
    /// 3. Store `open_id`, set `ready=true`, clear `fenced`.
    async fn open_new(&self) -> anyhow::Result<()> {
        if self.inject.take_ol_down() {
            anyhow::bail!("{}", crate::keys::fail::INJECT_OL);
        }
        let id = self.ol.create(self.policy).await?;
        // Design 12 §3: OL Create succeeded but Index CAS permanently fails → MarkOrphan(L').
        if self.inject.take_index_cas_fail() {
            let _ = self.ol.mark_orphan(id).await;
            self.orphan_marked
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            anyhow::bail!("{}", crate::keys::fail::INJECT_INDEX_CAS);
        }
        if self.inject.take_om_meta_down() {
            // Leave L' unlinked; MarkOrphan so GC can reclaim (same as permanent CAS abandon).
            let _ = self.ol.mark_orphan(id).await;
            self.orphan_marked
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            anyhow::bail!("{}", crate::keys::fail::INJECT_OM_META);
        }
        self.meta
            .append_open_ledger(&self.tenant, &self.namespace, &self.topic, id)
            .await?;
        let mut g = self.inner.lock();
        g.open_id = Some(id);
        g.ready = true;
        g.fenced = false;
        if g.ledger_ids.last().copied() != Some(id) {
            g.ledger_ids.push(id);
        }
        Ok(())
    }

    /// Purpose: Replace a broken index with a fresh ledger (orphan path after fence failure).
    ///
    /// Steps:
    /// 1. Create a new OL ledger.
    /// 2. CAS the entire index to a single-id chain with that ledger open (`expect` version).
    /// 3. Mark inner ready with the new `open_id`.
    ///
    /// Failure: CAS reject means a concurrent writer updated the index; caller sees the error.
    async fn reset_index_and_open(&self, expect: u64) -> anyhow::Result<()> {
        let id = self.ol.create(self.policy).await?;
        let v = om_metadata::LedgerIndexValue {
            ledger_ids: vec![id],
            open_ledger_id: Some(id),
            open_state_hint: Some(om_metadata::open_hint::OPEN.into()),
            ..Default::default()
        };
        self.meta
            .cas_index(&self.tenant, &self.namespace, &self.topic, expect, &v)
            .await?;
        let mut g = self.inner.lock();
        g.open_id = Some(id);
        g.ready = true;
        g.fenced = false;
        g.ledger_ids = vec![id];
        Ok(())
    }

    /// Purpose: Append payload to the open ledger; on fence/seal/unavailable, roll and retry once.
    ///
    /// Steps:
    /// 1. Under lock, require ready+unfenced and a known `open_id`.
    /// 2. OL append; on success return `(open_id, entry_id)`.
    /// 3. On Fenced/Sealed/Unavailable: advance ensemble, [`Self::roll`], append once more on the successor.
    /// 4. Other OL errors propagate without retry.
    pub async fn append(&self, payload: &[u8]) -> anyhow::Result<(u64, u64)> {
        let open_id = {
            let g = self.inner.lock();
            if !g.ready || g.fenced {
                anyhow::bail!("{}", crate::keys::fail::TOPIC_NOT_READY);
            }
            g.open_id.ok_or_else(|| anyhow::anyhow!("no open ledger"))?
        };

        if self.inject.take_ol_down() {
            anyhow::bail!("{}", crate::keys::fail::INJECT_OL);
        }
        // Append the payload on the open ledger.
        match self.ol.append(open_id, payload.to_vec()).await {
            Ok(eid) => Ok((open_id, eid)),
            Err(om_ol::Error::Fenced)
            | Err(om_ol::Error::Sealed)
            | Err(om_ol::Error::Unavailable(_)) => {
                self.ol.advance_ensemble(self.policy.e as usize);
                self.roll().await?;
                let open_id = self.inner.lock().open_id.unwrap();
                let eid = self.ol.append(open_id, payload.to_vec()).await?;
                Ok((open_id, eid))
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Purpose: Close (or fence-recover) the current open ledger and open a successor.
    ///
    /// Steps:
    /// 1. Read the current `open_id` (error if none).
    /// 2. Attempt OL close; on failure fall back to `fence_and_recover`.
    /// 3. [`Self::open_new`] to install a fresh open ledger in the index.
    pub async fn roll(&self) -> anyhow::Result<()> {
        let old = {
            let g = self.inner.lock();
            g.open_id.ok_or_else(|| anyhow::anyhow!("no open ledger"))?
        };
        if let Err(e) = self.ol.close(old).await {
            let _ = self
                .ol
                .fence_and_recover(old)
                .await
                .map_err(|r| anyhow::anyhow!("close={e} recover={r}"))?;
        }
        self.open_new().await
    }

    /// Purpose: Fence locally, close/recover the open ledger, and clear the index open pointer.
    ///
    /// Steps:
    /// 1. Under lock: set fenced/not-ready and take `open_id`.
    /// 2. If an open id existed: OL close (or fence-recover on close failure).
    /// 3. Best-effort metadata `clear_open_ledger` so a future owner does not inherit a stale open pointer.
    pub async fn close_for_unload(&self) -> anyhow::Result<()> {
        let old = {
            let mut g = self.inner.lock();
            g.fenced = true;
            g.ready = false;
            g.ledger_ids.clear();
            g.open_id.take()
        };
        if let Some(old) = old {
            if let Err(e) = self.ol.close(old).await {
                let _ = self
                    .ol
                    .fence_and_recover(old)
                    .await
                    .map_err(|r| anyhow::anyhow!("close={e} recover={r}"))?;
            }
            let _ = self
                .meta
                .clear_open_ledger(&self.tenant, &self.namespace, &self.topic, old)
                .await;
        }
        Ok(())
    }

    /// Read one entry from OL by ledger/entry id.
    ///
    /// Steps: delegate to [`RemoteOl::read`] (async bookie ReadEntry) and map errors.
    pub async fn read_entry(&self, ledger_id: u64, entry_id: u64) -> anyhow::Result<Vec<u8>> {
        Ok(self.ol.read(ledger_id, entry_id).await?)
    }

    /// Last committed entry id for a ledger (`-1` if empty), via OL.
    ///
    /// Steps: delegate to [`RemoteOl::last_entry_id`].
    pub async fn last_entry_id(&self, ledger_id: u64) -> anyhow::Result<i64> {
        Ok(self.ol.last_entry_id(ledger_id).await?)
    }

    /// Purpose: Return the topic ledger id chain (cached; empty if unknown / unloaded).
    ///
    /// Steps:
    /// 1. If the in-memory chain is non-empty, return a clone (hot path for dispatch).
    /// 2. Else refresh from metadata via [`Self::refresh_ledger_ids`].
    ///
    /// Callers that need a successor after the cached tip should use
    /// [`Self::refresh_ledger_ids`] when the local chain looks exhausted.
    pub async fn ledger_ids(&self) -> anyhow::Result<Vec<u64>> {
        let cached = self.inner.lock().ledger_ids.clone();
        if !cached.is_empty() {
            return Ok(cached);
        }
        self.refresh_ledger_ids().await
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
                self.inner.lock().ledger_ids = ids.clone();
                Ok(ids)
            }
            Err(om_metadata::Error::NotFound) => {
                self.inner.lock().ledger_ids.clear();
                Ok(vec![])
            }
            Err(e) => Err(e.into()),
        }
    }
}
