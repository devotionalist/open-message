//! Remote open-ledger via [open-ledger-client](https://github.com/devotionalist/open-ledger-client-rust)
//! `GrpcBookie` + Oxia LedgerMeta (`OXIA_ADDR`, prefix `/open-ledger/`).

use crate::oxia_meta::OxiaLedgerMetaStore;
use crate::{Error, OlClient, QuorumPolicy, Result};
use async_trait::async_trait;
use open_ledger_client::{
    append_entry, bookie_refs, close_ledger, create_open_ledger, dial_bookie, read_entry,
    recover_ledger, Bookie, BookieId, Ensemble, LedgerId, LedgerMetaStore, MemoryMetaStore, Quorum,
};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

struct WriterSlot {
    next_entry: u64,
    lac: i64,
    open: bool,
}

enum MetaBackend {
    Oxia(Arc<OxiaLedgerMetaStore>),
    Memory(Arc<MemoryMetaStore>),
}

impl MetaBackend {
    fn as_store(&self) -> &dyn LedgerMetaStore {
        match self {
            Self::Oxia(s) => s.as_ref(),
            Self::Memory(s) => s.as_ref(),
        }
    }

    fn alloc_id(&self, local: &AtomicU64) -> Result<u64> {
        match self {
            Self::Oxia(s) => s.alloc_ledger_id().map_err(map_err),
            Self::Memory(_) => Ok(local.fetch_add(1, Ordering::Relaxed)),
        }
    }

    fn mark_orphan(&self, id: u64) -> Result<()> {
        match self {
            Self::Oxia(s) => s.mark_orphan(id).map_err(map_err),
            Self::Memory(_) => Ok(()),
        }
    }

    fn is_orphan(&self, id: u64) -> Result<bool> {
        match self {
            Self::Oxia(s) => s.is_orphan(id).map_err(map_err),
            Self::Memory(_) => Ok(false),
        }
    }
}

struct Inner {
    metas: MetaBackend,
    bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
    bookie_ids: Vec<BookieId>,
    ens_start: AtomicU64,
    next_id: AtomicU64,
    writers: Mutex<HashMap<u64, WriterSlot>>,
    orphans: Mutex<HashSet<u64>>,
    offload: Mutex<HashMap<u64, String>>,
    master_key: Vec<u8>,
}

/// Production OL adapter: dial openledgerd bookies, CAS LedgerMeta via HTTP or memory.
#[derive(Clone)]
pub struct RemoteOl {
    inner: Arc<Inner>,
}

impl RemoteOl {
    /// Build from `BOOKIE_ADDRS` (+ optional `BOOKIE_IDS`, `OL_META_URL`).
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
        Self::connect(ids, addrs, std::env::var("OL_META_URL").ok())
    }

    pub fn connect(
        ids: Vec<BookieId>,
        addrs: Vec<String>,
        meta_url: Option<String>,
    ) -> Result<Arc<Self>> {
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
        let _ = meta_url;
        let addr = std::env::var("OXIA_ADDR")
            .or_else(|_| std::env::var("OL_OXIA_ADDR"))
            .unwrap_or_else(|_| "oxia.open-ledger.svc.cluster.local:6648".into());
        let prefix = std::env::var("OL_OXIA_PREFIX").unwrap_or_else(|_| "/open-ledger/".into());
        let s = OxiaLedgerMetaStore::connect(&addr, &prefix)
            .map_err(|e| Error::Unavailable(format!("oxia ledger meta: {e}")))?;
        let metas = MetaBackend::Oxia(Arc::new(s));
        Ok(Arc::new(Self {
            inner: Arc::new(Inner {
                metas,
                bookies: Arc::new(owned),
                bookie_ids: ids,
                ens_start: AtomicU64::new(0),
                next_id: AtomicU64::new(1),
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
            let ledger_id = inner.metas.alloc_id(&inner.next_id)?;
            let refs = bookie_refs(&inner.bookies);
            create_open_ledger(
                inner.metas.as_store(),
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
                    next_entry: 0,
                    lac: -1,
                    open: true,
                },
            );
            Ok(ledger_id)
        })
        .await
    }

    async fn append(&self, ledger_id: u64, payload: Vec<u8>) -> Result<u64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let (entry_id, lac) = {
                let mut w = inner.writers.lock();
                let slot = w
                    .get_mut(&ledger_id)
                    .ok_or_else(|| Error::Unavailable("no writer".into()))?;
                if !slot.open {
                    return Err(Error::Sealed);
                }
                (slot.next_entry, slot.lac)
            };
            let meta = inner
                .metas
                .as_store()
                .get(ledger_id as LedgerId)
                .map_err(map_err)?;
            let refs = bookie_refs(&inner.bookies);
            append_entry(&refs, &meta, entry_id, lac, &payload).map_err(map_err)?;
            if let Some(slot) = inner.writers.lock().get_mut(&ledger_id) {
                slot.next_entry = entry_id + 1;
                slot.lac = entry_id as i64;
            }
            Ok(entry_id)
        })
        .await
    }

    async fn close(&self, ledger_id: u64) -> Result<i64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let lac = {
                let mut w = inner.writers.lock();
                if let Some(s) = w.get_mut(&ledger_id) {
                    s.open = false;
                    s.lac
                } else {
                    inner
                        .metas
                        .as_store()
                        .get(ledger_id as LedgerId)
                        .map(|m| m.last_entry_id)
                        .unwrap_or(-1)
                }
            };
            close_ledger(inner.metas.as_store(), ledger_id as LedgerId, lac).map_err(map_err)?;
            Ok(lac)
        })
        .await
    }

    async fn fence_and_recover(&self, ledger_id: u64) -> Result<i64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let refs = bookie_refs(&inner.bookies);
            let lac = recover_ledger(inner.metas.as_store(), &refs, ledger_id as LedgerId)
                .map_err(map_err)?;
            if let Some(s) = inner.writers.lock().get_mut(&ledger_id) {
                s.open = false;
                s.lac = lac;
            }
            Ok(lac)
        })
        .await
    }

    async fn read(&self, ledger_id: u64, entry_id: u64) -> Result<Vec<u8>> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let meta = inner
                .metas
                .as_store()
                .get(ledger_id as LedgerId)
                .map_err(map_err)?;
            let refs = bookie_refs(&inner.bookies);
            let e = read_entry(&refs, &meta, entry_id).map_err(map_err)?;
            Ok(e.payload)
        })
        .await
    }

    async fn mark_orphan(&self, ledger_id: u64) -> Result<()> {
        self.inner.orphans.lock().insert(ledger_id);
        self.inner.metas.mark_orphan(ledger_id)
    }

    async fn is_orphan(&self, ledger_id: u64) -> Result<bool> {
        if self.inner.orphans.lock().contains(&ledger_id) {
            return Ok(true);
        }
        self.inner.metas.is_orphan(ledger_id)
    }

    async fn last_entry_id(&self, ledger_id: u64) -> Result<i64> {
        if let Some(s) = self.inner.writers.lock().get(&ledger_id) {
            return Ok(s.lac);
        }
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            Ok(inner
                .metas
                .as_store()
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
