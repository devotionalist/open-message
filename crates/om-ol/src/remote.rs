//! Remote open-ledger via [open-ledger-client](https://github.com/devotionalist/open-ledger-client-rust)
//! `GrpcBookie` + Oxia LedgerMeta (`OXIA_ADDR`, prefix `/open-ledger/`).
//!
//! Hot path mirrors [`PipelineWriter`](open_ledger_client::PipelineWriter):
//! cached [`LedgerMeta`], background write-set append, contiguous LAC release.

use crate::oxia_meta::OxiaLedgerMetaStore;
use crate::{Error, OlClient, QuorumPolicy, Result};
use async_trait::async_trait;
use open_ledger_client::{
    advance_lac, append_entry, bookie_refs, close_ledger, create_open_ledger, dial_bookie,
    read_entry, recover_ledger, Bookie, BookieId, Ensemble, LedgerId, LedgerMeta, LedgerMetaStore,
    Quorum,
};
use parking_lot::Mutex;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use tokio::sync::Notify;

struct WriterSlot {
    meta: LedgerMeta,
    next_entry: u64,
    lac: i64,
    open: bool,
    pending: BTreeSet<u64>,
    completed: BTreeSet<u64>,
    notify: Arc<Notify>,
}

struct Inner {
    metas: Arc<OxiaLedgerMetaStore>,
    bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
    bookie_ids: Vec<BookieId>,
    ens_start: AtomicU64,
    writers: Mutex<HashMap<u64, WriterSlot>>,
    orphans: Mutex<HashSet<u64>>,
    offload: Mutex<HashMap<u64, String>>,
    master_key: Vec<u8>,
}

/// Production OL adapter: dial openledgerd bookies, CAS LedgerMeta via Oxia.
#[derive(Clone)]
pub struct RemoteOl {
    inner: Arc<Inner>,
}

impl RemoteOl {
    /// Build from `BOOKIE_ADDRS` (+ optional `BOOKIE_IDS`).
    pub fn from_env() -> Result<Arc<Self>> {
        let addrs = std::env::var("BOOKIE_ADDRS")
            .map_err(|_| Error::Unavailable("BOOKIE_ADDRS required for remote OL".into()))?;
        let addrs: Vec<String> = addrs
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if addrs.is_empty() {
            return Err(Error::Unavailable("BOOKIE_ADDRS empty".into()));
        }
        let ids: Vec<BookieId> = match std::env::var("BOOKIE_IDS") {
            Ok(v) => v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            Err(_) => addrs
                .iter()
                .map(|a| {
                    let host = a.split(':').next().unwrap_or(a);
                    host.split('.').next().unwrap_or(host).to_string()
                })
                .collect(),
        };
        if ids.len() != addrs.len() {
            return Err(Error::Unavailable(format!(
                "BOOKIE_IDS ({}) != BOOKIE_ADDRS ({})",
                ids.len(),
                addrs.len()
            )));
        }
        Self::connect(ids, addrs)
    }

    pub fn connect(ids: Vec<BookieId>, addrs: Vec<String>) -> Result<Arc<Self>> {
        // GrpcBookie::dial builds a nested Tokio runtime; never call it on a
        // worker already driving #[tokio::main].
        let dial_ids = ids.clone();
        let dial_addrs = addrs.clone();
        let owned = std::thread::spawn(move || -> Result<HashMap<BookieId, Arc<dyn Bookie>>> {
            let mut owned: HashMap<BookieId, Arc<dyn Bookie>> = HashMap::new();
            for (id, addr) in dial_ids.iter().zip(dial_addrs.iter()) {
                let b = dial_bookie(addr)
                    .map_err(|e| Error::Unavailable(format!("dial bookie {id} ({addr}): {e}")))?;
                owned.insert(id.clone(), Arc::new(b) as Arc<dyn Bookie>);
            }
            Ok(owned)
        })
        .join()
        .map_err(|_| Error::Other("dial bookie thread panicked".into()))??;

        let addr = std::env::var("OXIA_ADDR")
            .or_else(|_| std::env::var("OL_OXIA_ADDR"))
            .unwrap_or_else(|_| "oxia.open-ledger.svc.cluster.local:6648".into());
        let prefix = std::env::var("OL_OXIA_PREFIX").unwrap_or_else(|_| "/open-ledger/".into());
        let metas = Arc::new(
            OxiaLedgerMetaStore::connect(&addr, &prefix)
                .map_err(|e| Error::Unavailable(format!("oxia ledger meta: {e}")))?,
        );
        Ok(Arc::new(Self {
            inner: Arc::new(Inner {
                metas,
                bookies: Arc::new(owned),
                bookie_ids: ids,
                ens_start: AtomicU64::new(0),
                writers: Mutex::new(HashMap::new()),
                orphans: Mutex::new(HashSet::new()),
                offload: Mutex::new(HashMap::new()),
                master_key: b"open-message-ol-key".to_vec(),
            }),
        }))
    }
}

fn map_err(e: open_ledger_client::Error) -> Error {
    use open_ledger_client::ErrorKind;
    match e.kind() {
        ErrorKind::Fenced => Error::Fenced,
        ErrorKind::Unauthorized | ErrorKind::Conflict => Error::Fenced,
        _ => {
            let s = e.to_string().to_lowercase();
            if s.contains("fence") {
                Error::Fenced
            } else if s.contains("seal") || s.contains("closed") {
                Error::Sealed
            } else if s.contains("not enough") || s.contains("unavailable") {
                Error::Unavailable(e.to_string())
            } else {
                Error::Other(e.to_string())
            }
        }
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Other(format!("join: {e}")))?
}

#[async_trait]
impl OlClient for RemoteOl {
    async fn create(&self, policy: QuorumPolicy) -> Result<u64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let q = Quorum {
                e: policy.e.max(1),
                qw: policy.qw.max(1),
                qa: policy.qa.max(1),
            };
            q.validate().map_err(|e| Error::Other(e.to_string()))?;
            let ensemble = {
                let n = inner.bookie_ids.len();
                let e = q.e as usize;
                if e > n {
                    return Err(Error::Unavailable(format!("need {e} bookies, have {n}")));
                }
                let start = inner.ens_start.fetch_add(1, Ordering::Relaxed) as usize % n;
                (0..e)
                    .map(|i| inner.bookie_ids[(start + i) % n].clone())
                    .collect::<Ensemble>()
            };
            let ledger_id = inner.metas.alloc_ledger_id().map_err(map_err)?;
            let refs = bookie_refs(&inner.bookies);
            let meta = create_open_ledger(
                inner.metas.as_ref() as &dyn LedgerMetaStore,
                &refs,
                ledger_id as LedgerId,
                q,
                ensemble,
                &inner.master_key,
            )
            .map_err(map_err)?;
            inner.writers.lock().insert(
                ledger_id,
                WriterSlot {
                    meta,
                    next_entry: 0,
                    lac: -1,
                    open: true,
                    pending: BTreeSet::new(),
                    completed: BTreeSet::new(),
                    notify: Arc::new(Notify::new()),
                },
            );
            Ok(ledger_id)
        })
        .await
    }

    async fn append(&self, ledger_id: u64, payload: Vec<u8>) -> Result<u64> {
        let inner = Arc::clone(&self.inner);
        let (entry_id, rx, notify) = {
            let mut writers = inner.writers.lock();
            let slot = writers
                .get_mut(&ledger_id)
                .ok_or_else(|| Error::Unavailable("no writer".into()))?;
            if !slot.open {
                return Err(Error::Sealed);
            }
            let entry_id = slot.next_entry;
            slot.next_entry = entry_id
                .checked_add(1)
                .ok_or_else(|| Error::Other("entry id overflow".into()))?;
            slot.pending.insert(entry_id);
            let meta = slot.meta.clone();
            let lac = slot.lac;
            let notify = Arc::clone(&slot.notify);
            let bookies = Arc::clone(&inner.bookies);
            let (tx, rx) = mpsc::channel();
            std::thread::Builder::new()
                .name(format!("ol-add-{ledger_id}-{entry_id}"))
                .spawn(move || {
                    let refs = bookie_refs(&bookies);
                    let res = append_entry(&refs, &meta, entry_id, lac, &payload).map_err(map_err);
                    let _ = tx.send(res);
                })
                .map_err(|e| Error::Other(e.to_string()))?;
            (entry_id, rx, notify)
        };

        let qa = tokio::task::spawn_blocking(move || {
            rx.recv()
                .unwrap_or_else(|_| Err(Error::Other("append worker dropped".into())))
        })
        .await
        .map_err(|e| Error::Other(format!("join: {e}")))?;

        if let Err(e) = qa {
            let mut writers = inner.writers.lock();
            if let Some(slot) = writers.get_mut(&ledger_id) {
                slot.pending.remove(&entry_id);
                slot.notify.notify_waiters();
            }
            return Err(e);
        }

        loop {
            let released = {
                let mut writers = inner.writers.lock();
                let Some(slot) = writers.get_mut(&ledger_id) else {
                    return Err(Error::Unavailable("writer gone".into()));
                };
                if slot.pending.contains(&entry_id) {
                    slot.pending.remove(&entry_id);
                    slot.completed.insert(entry_id);
                    slot.lac = advance_lac(slot.lac, &slot.completed);
                    slot.completed.retain(|id| (*id as i64) > slot.lac);
                    slot.notify.notify_waiters();
                }
                slot.lac >= entry_id as i64
            };
            if released {
                return Ok(entry_id);
            }
            notify.notified().await;
        }
    }

    async fn close(&self, ledger_id: u64) -> Result<i64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let lac = {
                let mut w = inner.writers.lock();
                if let Some(s) = w.get_mut(&ledger_id) {
                    if !s.pending.is_empty() {
                        return Err(Error::Unavailable(format!(
                            "close blocked by {} pending adds",
                            s.pending.len()
                        )));
                    }
                    s.open = false;
                    s.lac
                } else {
                    inner
                        .metas
                        .as_ref()
                        .get(ledger_id as LedgerId)
                        .map(|m| m.last_entry_id)
                        .unwrap_or(-1)
                }
            };
            let last = close_ledger(
                inner.metas.as_ref() as &dyn LedgerMetaStore,
                ledger_id as LedgerId,
                lac,
            )
            .map_err(map_err)?;
            if let Some(s) = inner.writers.lock().get_mut(&ledger_id) {
                if let Ok(meta) = inner.metas.as_ref().get(ledger_id as LedgerId) {
                    s.meta = meta;
                }
                s.lac = last;
            }
            Ok(last)
        })
        .await
    }

    async fn fence_and_recover(&self, ledger_id: u64) -> Result<i64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let refs = bookie_refs(&inner.bookies);
            let lac = recover_ledger(
                inner.metas.as_ref() as &dyn LedgerMetaStore,
                &refs,
                ledger_id as LedgerId,
            )
            .map_err(map_err)?;
            let mut writers = inner.writers.lock();
            if let Some(s) = writers.get_mut(&ledger_id) {
                s.open = false;
                s.lac = lac;
                s.pending.clear();
                s.completed.clear();
                if let Ok(meta) = inner.metas.as_ref().get(ledger_id as LedgerId) {
                    s.meta = meta;
                }
                s.notify.notify_waiters();
            }
            Ok(lac)
        })
        .await
    }

    async fn read(&self, ledger_id: u64, entry_id: u64) -> Result<Vec<u8>> {
        let meta = {
            let writers = self.inner.writers.lock();
            writers.get(&ledger_id).map(|s| s.meta.clone())
        };
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let meta = match meta {
                Some(m) => m,
                None => inner
                    .metas
                    .as_ref()
                    .get(ledger_id as LedgerId)
                    .map_err(map_err)?,
            };
            let refs = bookie_refs(&inner.bookies);
            let e = read_entry(&refs, &meta, entry_id).map_err(map_err)?;
            Ok(e.payload)
        })
        .await
    }

    async fn mark_orphan(&self, ledger_id: u64) -> Result<()> {
        self.inner.orphans.lock().insert(ledger_id);
        self.inner.metas.mark_orphan(ledger_id).map_err(map_err)
    }

    async fn is_orphan(&self, ledger_id: u64) -> Result<bool> {
        if self.inner.orphans.lock().contains(&ledger_id) {
            return Ok(true);
        }
        self.inner.metas.is_orphan(ledger_id).map_err(map_err)
    }

    async fn last_entry_id(&self, ledger_id: u64) -> Result<i64> {
        if let Some(s) = self.inner.writers.lock().get(&ledger_id) {
            return Ok(s.lac);
        }
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            Ok(inner
                .metas
                .as_ref()
                .get(ledger_id as LedgerId)
                .map_err(map_err)?
                .last_entry_id)
        })
        .await
    }

    fn advance_ensemble(&self, stride: usize) {
        self.inner
            .ens_start
            .fetch_add(stride.max(1) as u64, Ordering::Relaxed);
    }

    async fn offload_closed(&self, ledger_id: u64, location: String) -> Result<()> {
        let _ = self.last_entry_id(ledger_id).await?;
        self.inner.offload.lock().insert(ledger_id, location);
        Ok(())
    }

    async fn offload_location(&self, ledger_id: u64) -> Result<Option<String>> {
        Ok(self.inner.offload.lock().get(&ledger_id).cloned())
    }
}
