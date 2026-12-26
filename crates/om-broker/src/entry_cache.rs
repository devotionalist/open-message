//! Broker-wide disposable EntryCache for tailing reads.
//!
//! The cache is **not** durable authority. Bookies remain the source of truth.
//! Entries are inserted write-through after a successful Append (Qa) and on
//! consume-path reads. Eviction is FIFO by insert order when the byte budget
//! is exceeded. Unload / trim may drop a ledger's keys without affecting durability.

use crate::keys::env as broker_env;
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Default cache budget when `OM_ENTRY_CACHE_BYTES` is unset (64 MiB).
pub const DEFAULT_ENTRY_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Shared payload cache keyed by `(ledger_id, entry_id)`.
pub struct EntryCache {
    max_bytes: usize,
    inner: Mutex<CacheInner>,
    hits: AtomicU64,
    misses: AtomicU64,
}

struct CacheInner {
    map: HashMap<(u64, u64), Bytes>,
    order: VecDeque<(u64, u64)>,
    bytes: usize,
}

impl EntryCache {
    /// Purpose: Build a cache with an explicit byte budget.
    ///
    /// Steps:
    /// 1. Clamp `max_bytes` to at least 1 so a zero env value cannot disable inserts
    ///    in a way that looks like a silent miss-only cache with no budget.
    /// 2. Start empty; counters at 0.
    pub fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            max_bytes: max_bytes.max(1),
            inner: Mutex::new(CacheInner {
                map: HashMap::new(),
                order: VecDeque::new(),
                bytes: 0,
            }),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Purpose: Build a cache from `OM_ENTRY_CACHE_BYTES`, else [`DEFAULT_ENTRY_CACHE_BYTES`].
    ///
    /// Steps: parse the env var; ignore missing / non-positive values.
    pub fn from_env() -> Self {
        let max = std::env::var(broker_env::ENTRY_CACHE_BYTES)
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_ENTRY_CACHE_BYTES);
        Self::with_max_bytes(max)
    }

    /// Lookup `(ledger_id, entry_id)`.
    ///
    /// Steps:
    /// 1. Lock the map; on hit clone the [`Bytes`] (refcount) and bump `hits`.
    /// 2. On miss bump `misses` and return `None`.
    ///
    /// Does not contact OL. Callers fill the cache after a successful read.
    pub fn get(&self, ledger_id: u64, entry_id: u64) -> Option<Bytes> {
        let g = self.inner.lock();
        match g.map.get(&(ledger_id, entry_id)) {
            Some(b) => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(b.clone())
            }
            None => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Insert or replace one payload, then evict FIFO until under budget.
    ///
    /// Steps:
    /// 1. If the key already exists, subtract the old length.
    /// 2. Insert the new payload and record insert order for a new key.
    /// 3. While `bytes > max_bytes` and the cache is non-empty, drop the oldest key.
    ///
    /// A single payload larger than `max_bytes` is stored, then older keys are
    /// dropped; the new entry itself stays until a later insert needs room.
    pub fn insert(&self, ledger_id: u64, entry_id: u64, payload: Bytes) {
        let key = (ledger_id, entry_id);
        let add = payload.len();
        let mut g = self.inner.lock();
        if let Some(old) = g.map.insert(key, payload) {
            g.bytes = g.bytes.saturating_sub(old.len());
        } else {
            g.order.push_back(key);
        }
        g.bytes = g.bytes.saturating_add(add);
        while g.bytes > self.max_bytes {
            let Some(victim) = g.order.pop_front() else {
                break;
            };
            if victim == key {
                // Keep the just-inserted entry even if it alone exceeds the budget.
                g.order.push_back(victim);
                if g.order.len() == 1 {
                    break;
                }
                continue;
            }
            if let Some(old) = g.map.remove(&victim) {
                g.bytes = g.bytes.saturating_sub(old.len());
            }
        }
    }

    /// Drop every cached entry for `ledger_id` (trim / delete).
    ///
    /// Steps: retain keys whose ledger id differs; rebuild `bytes` from remaining payloads.
    pub fn drop_ledger(&self, ledger_id: u64) {
        let mut g = self.inner.lock();
        g.map.retain(|(lid, _), _| *lid != ledger_id);
        g.order.retain(|(lid, _)| *lid != ledger_id);
        g.bytes = g.map.values().map(|b| b.len()).sum();
    }

    /// Current payload bytes held in the cache.
    pub fn bytes(&self) -> usize {
        self.inner.lock().bytes
    }

    /// Number of cached entries.
    pub fn len(&self) -> usize {
        self.inner.lock().map.len()
    }

    /// Hit counter since process start.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Miss counter since process start.
    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }
}

/// Shared handle used by Broker, ManagedLedger, and Dispatcher.
pub type SharedEntryCache = Arc<EntryCache>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hit_after_insert_and_miss_before() {
        let c = EntryCache::with_max_bytes(1024);
        assert!(c.get(1, 0).is_none());
        c.insert(1, 0, Bytes::from_static(b"abc"));
        assert_eq!(c.get(1, 0).unwrap().as_ref(), b"abc");
        assert_eq!(c.hits(), 1);
        assert_eq!(c.misses(), 1);
    }

    #[test]
    fn evicts_oldest_when_over_budget() {
        let c = EntryCache::with_max_bytes(8);
        c.insert(1, 0, Bytes::from_static(b"aaaa"));
        c.insert(1, 1, Bytes::from_static(b"bbbb"));
        c.insert(1, 2, Bytes::from_static(b"cccc"));
        assert!(c.get(1, 0).is_none());
        assert_eq!(c.get(1, 2).unwrap().as_ref(), b"cccc");
        assert!(c.bytes() <= 8);
    }

    #[test]
    fn drop_ledger_removes_only_that_id() {
        let c = EntryCache::with_max_bytes(1024);
        c.insert(1, 0, Bytes::from_static(b"a"));
        c.insert(2, 0, Bytes::from_static(b"b"));
        c.drop_ledger(1);
        assert!(c.get(1, 0).is_none());
        assert_eq!(c.get(2, 0).unwrap().as_ref(), b"b");
    }
}
