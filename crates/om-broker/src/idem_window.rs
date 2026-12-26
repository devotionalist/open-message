//! Per-producer in-memory idempotency window with coalesced Meta persist.
//!
//! Hot-path lookup hydrates the durable window once per `(topic, producer)` on
//! this Owner, then serves hits from memory. Receipt persist batches dirty seqs
//! into one CAS so BatchSend and pipeline Sends do not write Meta per message.

use om_metadata::{MsgId, Store, IDEM_RECEIPT_WINDOW};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;

/// In-memory receipts for one `(topic, producer)`.
struct ProducerWindow {
    receipts: HashMap<u64, (u64, u64)>,
    /// True after a successful durable hydrate (or when persist is off).
    hydrated: bool,
}

impl ProducerWindow {
    fn new() -> Self {
        Self {
            receipts: HashMap::new(),
            hydrated: false,
        }
    }

    /// Insert or replace `seq`; evict the lowest seq past [`IDEM_RECEIPT_WINDOW`].
    fn insert(&mut self, seq: u64, ledger_id: u64, entry_id: u64) {
        self.receipts.insert(seq, (ledger_id, entry_id));
        while self.receipts.len() > IDEM_RECEIPT_WINDOW {
            let Some(old) = self.receipts.keys().copied().min() else {
                break;
            };
            self.receipts.remove(&old);
        }
    }

    fn get(&self, seq: u64) -> Option<(u64, u64)> {
        self.receipts.get(&seq).copied()
    }

    /// Lowest seq still in the window, if any.
    fn floor(&self) -> Option<u64> {
        self.receipts.keys().copied().min()
    }

    /// Merge a durable snapshot without dropping newer in-memory receipts.
    fn merge_durable(&mut self, receipts: &HashMap<String, MsgId>) {
        for (k, mid) in receipts {
            if let Ok(seq) = k.parse::<u64>() {
                self.insert(seq, mid.ledger_id, mid.entry_id);
            }
        }
        self.hydrated = true;
    }
}

/// Owner-local idempotency cache keyed by `tenant/ns/topic/producer`.
pub struct IdemCache {
    windows: Mutex<HashMap<String, ProducerWindow>>,
    hydrate_locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    persist_locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    dirty: Mutex<HashMap<String, HashSet<u64>>>,
}

impl IdemCache {
    /// Empty cache; producers hydrate on first idempotent Send when persist is on.
    pub fn new() -> Self {
        Self {
            windows: Mutex::new(HashMap::new()),
            hydrate_locks: Mutex::new(HashMap::new()),
            persist_locks: Mutex::new(HashMap::new()),
            dirty: Mutex::new(HashMap::new()),
        }
    }

    /// Purpose: memory key for one producer on one physical topic.
    ///
    /// Steps: join tenant / namespace / topic / producer with `/`.
    pub fn producer_key(tenant: &str, ns: &str, topic: &str, producer: &str) -> String {
        format!("{tenant}/{ns}/{topic}/{producer}")
    }

    fn lock_for(
        map: &Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
        key: &str,
    ) -> Arc<AsyncMutex<()>> {
        let mut g = map.lock();
        g.entry(key.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    /// Purpose: return a cached MessageID for `seq` after optional durable hydrate.
    ///
    /// Steps:
    /// 1. When `persist` is true, [`Self::ensure_hydrated`] once per producer key.
    /// 2. Return the in-memory receipt when present.
    /// 3. On miss after hydrate: if `seq` is still inside the ring floor, treat as
    ///    new (no Meta). Only a seq older than the floor may [`Store::lookup_idem`]
    ///    in case it was evicted, then remember a durable hit.
    ///
    /// Failure: Meta errors propagate so a persist-on produce does not treat a
    /// down store as a miss and Append a duplicate.
    pub async fn lookup(
        &self,
        meta: &Store,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
        seq: u64,
        persist: bool,
    ) -> anyhow::Result<Option<(u64, u64)>> {
        let key = Self::producer_key(tenant, ns, topic, producer);
        if persist {
            self.ensure_hydrated(meta, tenant, ns, topic, producer, &key)
                .await?;
        }
        if let Some(hit) = self.windows.lock().get(&key).and_then(|w| w.get(seq)) {
            return Ok(Some(hit));
        }
        if persist {
            let below_floor = self
                .windows
                .lock()
                .get(&key)
                .and_then(|w| w.floor())
                .map(|floor| seq < floor)
                .unwrap_or(false);
            if below_floor {
                if let Some(mid) = meta
                    .lookup_idem(tenant, ns, topic, producer, seq)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?
                {
                    self.remember(&key, seq, mid.ledger_id, mid.entry_id);
                    return Ok(Some((mid.ledger_id, mid.entry_id)));
                }
            }
        }
        Ok(None)
    }

    /// Purpose: load the durable window into memory once per producer key.
    ///
    /// Steps:
    /// 1. Return immediately when the window is already hydrated.
    /// 2. Take the per-key hydrate mutex and re-check.
    /// 3. [`Store::load_idem`]; merge receipts; mark hydrated even when missing.
    async fn ensure_hydrated(
        &self,
        meta: &Store,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
        key: &str,
    ) -> anyhow::Result<()> {
        if self
            .windows
            .lock()
            .get(key)
            .map(|w| w.hydrated)
            .unwrap_or(false)
        {
            return Ok(());
        }
        let lock = Self::lock_for(&self.hydrate_locks, key);
        let _guard = lock.lock().await;
        if self
            .windows
            .lock()
            .get(key)
            .map(|w| w.hydrated)
            .unwrap_or(false)
        {
            return Ok(());
        }
        let loaded = meta
            .load_idem(tenant, ns, topic, producer)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        let mut g = self.windows.lock();
        let w = g.entry(key.to_string()).or_insert_with(ProducerWindow::new);
        if let Some(v) = loaded {
            w.merge_durable(&v.receipts);
        } else {
            w.hydrated = true;
        }
        Ok(())
    }

    fn remember(&self, key: &str, seq: u64, ledger_id: u64, entry_id: u64) {
        self.windows
            .lock()
            .entry(key.to_string())
            .or_insert_with(ProducerWindow::new)
            .insert(seq, ledger_id, entry_id);
    }

    /// Purpose: record receipts in memory and, when persist is on, flush dirty seqs.
    ///
    /// Steps:
    /// 1. Insert every `(seq, ledger, entry)` into the producer window.
    /// 2. When `persist` is false, return after the memory write.
    /// 3. Mark those seqs dirty and [`Self::persist_coalesced`] so concurrent
    ///    Sends of the same producer share one Meta CAS.
    ///
    /// Failure: Meta CAS errors propagate; memory still holds the receipt so a
    /// client retry hits the window and retries persist without a second Append.
    pub async fn record(
        &self,
        meta: &Store,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
        seqs: &[u64],
        ledger_id: u64,
        entry_id: u64,
        persist: bool,
    ) -> anyhow::Result<()> {
        let key = Self::producer_key(tenant, ns, topic, producer);
        {
            let mut g = self.windows.lock();
            let w = g.entry(key.clone()).or_insert_with(ProducerWindow::new);
            if !persist {
                w.hydrated = true;
            }
            for &seq in seqs {
                w.insert(seq, ledger_id, entry_id);
            }
        }
        if !persist || seqs.is_empty() {
            return Ok(());
        }
        {
            let mut d = self.dirty.lock();
            d.entry(key.clone())
                .or_default()
                .extend(seqs.iter().copied());
        }
        self.persist_coalesced(meta, tenant, ns, topic, producer, &key)
            .await
    }

    /// Purpose: CAS every dirty seq for `key` until the dirty set is empty.
    ///
    /// Steps:
    /// 1. Take the per-producer persist mutex (singleflight).
    /// 2. Snapshot dirty seqs and their in-memory MessageIDs.
    /// 3. [`Store::put_idem_receipts`]; on success drop those seqs from dirty.
    /// 4. Repeat while more seqs arrived during the CAS.
    async fn persist_coalesced(
        &self,
        meta: &Store,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
        key: &str,
    ) -> anyhow::Result<()> {
        let lock = Self::lock_for(&self.persist_locks, key);
        let _guard = lock.lock().await;
        loop {
            let batch = {
                let dirty = self.dirty.lock();
                let Some(seqs) = dirty.get(key) else {
                    return Ok(());
                };
                if seqs.is_empty() {
                    return Ok(());
                }
                let windows = self.windows.lock();
                let Some(w) = windows.get(key) else {
                    return Ok(());
                };
                seqs.iter()
                    .filter_map(|seq| {
                        w.get(*seq).map(|(lid, eid)| {
                            (
                                *seq,
                                MsgId {
                                    ledger_id: lid,
                                    entry_id: eid,
                                },
                            )
                        })
                    })
                    .collect::<Vec<_>>()
            };
            if batch.is_empty() {
                self.dirty.lock().remove(key);
                return Ok(());
            }
            meta.put_idem_receipts(tenant, ns, topic, producer, &batch)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let done: HashSet<u64> = batch.iter().map(|(s, _)| *s).collect();
            let mut dirty = self.dirty.lock();
            if let Some(set) = dirty.get_mut(key) {
                set.retain(|s| !done.contains(s));
                if set.is_empty() {
                    dirty.remove(key);
                    return Ok(());
                }
            } else {
                return Ok(());
            }
        }
    }

    /// Purpose: persist every dirty producer window (drain / unload).
    ///
    /// Steps:
    /// 1. Snapshot dirty producer keys.
    /// 2. Split each key back into tenant/ns/topic/producer.
    /// 3. [`Self::persist_coalesced`] each key; first error is returned after
    ///    remaining keys are attempted.
    pub async fn flush_all(&self, meta: &Store) -> anyhow::Result<()> {
        let keys: Vec<String> = self.dirty.lock().keys().cloned().collect();
        let mut first_err = None;
        for key in keys {
            let parts: Vec<&str> = key.splitn(4, '/').collect();
            if parts.len() != 4 {
                continue;
            }
            if let Err(e) = self
                .persist_coalesced(meta, parts[0], parts[1], parts[2], parts[3], &key)
                .await
            {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use om_metadata::Store;

    #[tokio::test]
    async fn lookup_hydrates_once_then_hits_memory() {
        let meta = Store::with_memory();
        meta.put_idem_receipt("t", "n", "tp", "p", 9, 3, 4)
            .await
            .unwrap();
        let cache = IdemCache::new();
        let hit = cache
            .lookup(&meta, "t", "n", "tp", "p", 9, true)
            .await
            .unwrap();
        assert_eq!(hit, Some((3, 4)));
        let miss = cache
            .lookup(&meta, "t", "n", "tp", "p", 10, true)
            .await
            .unwrap();
        assert_eq!(miss, None);
    }

    #[tokio::test]
    async fn record_batch_persists_and_same_owner_retry_hits() {
        let meta = Store::with_memory();
        let cache = IdemCache::new();
        cache
            .record(&meta, "t", "n", "tp", "p", &[1, 2, 3], 8, 1, true)
            .await
            .unwrap();
        let loaded = meta.load_idem("t", "n", "tp", "p").await.unwrap().unwrap();
        assert_eq!(loaded.receipts.len(), 3);
        let hit = cache
            .lookup(&meta, "t", "n", "tp", "p", 2, true)
            .await
            .unwrap();
        assert_eq!(hit, Some((8, 1)));
    }

    #[test]
    fn window_evicts_oldest_not_whole_map() {
        let mut w = ProducerWindow::new();
        for seq in 0..(IDEM_RECEIPT_WINDOW as u64 + 3) {
            w.insert(seq, 1, seq);
        }
        assert_eq!(w.receipts.len(), IDEM_RECEIPT_WINDOW);
        assert!(w.get(0).is_none());
        assert!(w.get(IDEM_RECEIPT_WINDOW as u64 + 2).is_some());
    }
}
