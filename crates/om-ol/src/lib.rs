//! Broker-facing open-ledger facade.
//!
//! - [`MemoryOl`]: in-process bookie + meta (unit / chaos tests).
//! - [`RemoteOl`]: [open-ledger-client-rust](https://github.com/devotionalist/open-ledger-client-rust)
//!   `GrpcBookie` + Oxia LedgerMeta (`BOOKIE_ADDRS` / `OXIA_ADDR`).

mod oxia_meta;
mod remote;

pub use remote::RemoteOl;

use async_trait::async_trait;
use open_ledger_client::{
    close_ledger, create_open_ledger, read_entry, recover_ledger, Bookie, BookieId, Ensemble,
    LedgerId, LedgerMetaStore, MemoryBookie, MemoryMetaStore, Quorum,
};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("fenced")]
    Fenced,
    #[error("unavailable: {0}")]
    Unavailable(String),
    #[error("sealed")]
    Sealed,
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug)]
pub struct QuorumPolicy {
    pub e: u32,
    pub qw: u32,
    pub qa: u32,
}

impl Default for QuorumPolicy {
    fn default() -> Self {
        Self {
            e: 1,
            qw: 1,
            qa: 1,
        }
    }
}

#[async_trait]
pub trait OlClient: Send + Sync {
    async fn create(&self, policy: QuorumPolicy) -> Result<u64>;
    async fn append(&self, ledger_id: u64, payload: Vec<u8>) -> Result<u64>;
    async fn close(&self, ledger_id: u64) -> Result<i64>;
    async fn fence_and_recover(&self, ledger_id: u64) -> Result<i64>;
    async fn read(&self, ledger_id: u64, entry_id: u64) -> Result<Vec<u8>>;
    async fn mark_orphan(&self, ledger_id: u64) -> Result<()>;
    async fn is_orphan(&self, ledger_id: u64) -> Result<bool>;
    async fn last_entry_id(&self, ledger_id: u64) -> Result<i64>;
    fn advance_ensemble(&self, stride: usize);
    /// Record a cold location for a sealed ledger. The location is not written to the OM index.
    async fn offload_closed(&self, ledger_id: u64, location: String) -> Result<()>;
    async fn offload_location(&self, ledger_id: u64) -> Result<Option<String>>;
}

struct WriterSlot {
    next_entry: u64,
    lac: i64,
    open: bool,
}

/// In-process E=Qw=Qa=1 (or configured) OL using open-ledger-client memory bookie.
pub struct MemoryOl {
    metas: Arc<MemoryMetaStore>,
    bookie: Arc<MemoryBookie>,
    bookie_id: BookieId,
    next_id: AtomicU64,
    ens_start: AtomicU64,
    writers: Mutex<HashMap<u64, WriterSlot>>,
    orphans: Mutex<HashSet<u64>>,
    payloads: Mutex<HashMap<(u64, u64), Vec<u8>>>,
    offload: Mutex<HashMap<u64, String>>,
}

impl MemoryOl {
    pub fn qa1() -> Arc<Self> {
        Arc::new(Self {
            metas: Arc::new(MemoryMetaStore::default()),
            bookie: Arc::new(MemoryBookie::default()),
            bookie_id: "b0".into(),
            next_id: AtomicU64::new(1),
            ens_start: AtomicU64::new(0),
            writers: Mutex::new(HashMap::new()),
            orphans: Mutex::new(HashSet::new()),
            payloads: Mutex::new(HashMap::new()),
            offload: Mutex::new(HashMap::new()),
        })
    }

    fn bookies_map(&self) -> HashMap<BookieId, &dyn Bookie> {
        let mut m: HashMap<BookieId, &dyn Bookie> = HashMap::new();
        m.insert(self.bookie_id.clone(), self.bookie.as_ref() as &dyn Bookie);
        m
    }

    fn map_err(e: open_ledger_client::Error) -> Error {
        let s = e.to_string().to_lowercase();
        if s.contains("fence") {
            Error::Fenced
        } else if s.contains("seal") || s.contains("closed") {
            Error::Sealed
        } else {
            Error::Other(e.to_string())
        }
    }
}

#[async_trait]
impl OlClient for MemoryOl {
    async fn create(&self, _policy: QuorumPolicy) -> Result<u64> {
        // Single in-process bookie → only E=Qw=Qa=1 is valid.
        let q = Quorum::ONE;
        let ensemble: Ensemble = vec![self.bookie_id.clone()];
        let ledger_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let bookies = self.bookies_map();
        let key = [0u8; 16];
        create_open_ledger(
            self.metas.as_ref() as &dyn LedgerMetaStore,
            &bookies,
            ledger_id as LedgerId,
            q,
            ensemble,
            &key,
        )
        .map_err(Self::map_err)?;
        self.writers.lock().insert(
            ledger_id,
            WriterSlot {
                next_entry: 0,
                lac: -1,
                open: true,
            },
        );
        let _ = self.ens_start.fetch_add(1, Ordering::Relaxed);
        Ok(ledger_id)
    }

    async fn append(&self, ledger_id: u64, payload: Vec<u8>) -> Result<u64> {
        let bookies = self.bookies_map();
        let meta = self
            .metas
            .get(ledger_id as LedgerId)
            .map_err(Self::map_err)?;
        let mut writers = self.writers.lock();
        let slot = writers
            .get_mut(&ledger_id)
            .ok_or_else(|| Error::Unavailable("no writer".into()))?;
        if !slot.open {
            return Err(Error::Sealed);
        }
        let entry_id = slot.next_entry;
        open_ledger_client::append_entry(&bookies, &meta, entry_id, slot.lac, &payload)
            .map_err(Self::map_err)?;
        slot.next_entry += 1;
        slot.lac = entry_id as i64;
        self.payloads.lock().insert((ledger_id, entry_id), payload);
        Ok(entry_id)
    }

    async fn close(&self, ledger_id: u64) -> Result<i64> {
        let lac = {
            let mut w = self.writers.lock();
            if let Some(s) = w.get_mut(&ledger_id) {
                s.open = false;
                s.lac
            } else {
                -1
            }
        };
        close_ledger(
            self.metas.as_ref() as &dyn LedgerMetaStore,
            ledger_id as LedgerId,
            lac,
        )
        .map_err(Self::map_err)?;
        Ok(lac)
    }

    async fn fence_and_recover(&self, ledger_id: u64) -> Result<i64> {
        let bookies = self.bookies_map();
        let lac = recover_ledger(
            self.metas.as_ref() as &dyn LedgerMetaStore,
            &bookies,
            ledger_id as LedgerId,
        )
        .map_err(Self::map_err)?;
        if let Some(s) = self.writers.lock().get_mut(&ledger_id) {
            s.open = false;
            s.lac = lac;
        }
        Ok(lac)
    }

    async fn read(&self, ledger_id: u64, entry_id: u64) -> Result<Vec<u8>> {
        if let Some(p) = self.payloads.lock().get(&(ledger_id, entry_id)) {
            return Ok(p.clone());
        }
        let bookies = self.bookies_map();
        let meta = self
            .metas
            .get(ledger_id as LedgerId)
            .map_err(Self::map_err)?;
        let e = read_entry(&bookies, &meta, entry_id).map_err(Self::map_err)?;
        Ok(e.payload)
    }

    async fn mark_orphan(&self, ledger_id: u64) -> Result<()> {
        self.orphans.lock().insert(ledger_id);
        Ok(())
    }

    async fn is_orphan(&self, ledger_id: u64) -> Result<bool> {
        Ok(self.orphans.lock().contains(&ledger_id))
    }

    async fn last_entry_id(&self, ledger_id: u64) -> Result<i64> {
        if let Some(s) = self.writers.lock().get(&ledger_id) {
            return Ok(s.lac);
        }
        let meta = self
            .metas
            .get(ledger_id as LedgerId)
            .map_err(Self::map_err)?;
        Ok(meta.last_entry_id)
    }

    fn advance_ensemble(&self, stride: usize) {
        self.ens_start.fetch_add(stride as u64, Ordering::Relaxed);
    }

    async fn offload_closed(&self, ledger_id: u64, location: String) -> Result<()> {
        let _ = self.last_entry_id(ledger_id).await?;
        self.offload.lock().insert(ledger_id, location);
        Ok(())
    }

    async fn offload_location(&self, ledger_id: u64) -> Result<Option<String>> {
        Ok(self.offload.lock().get(&ledger_id).cloned())
    }
}

/// Prefer remote OL when `BOOKIE_ADDRS` is set; otherwise in-process memory.
pub fn open_from_env() -> Result<Arc<dyn OlClient>> {
    if std::env::var("BOOKIE_ADDRS").is_ok() {
        let remote = RemoteOl::from_env()?;
        tracing::info!("open-ledger remote client ready (open-ledger-client-rust GrpcBookie)");
        Ok(remote)
    } else {
        Ok(MemoryOl::qa1())
    }
}
