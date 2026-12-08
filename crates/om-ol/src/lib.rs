//! Broker-facing open-ledger (OL) facade.
//!
//! Brokers talk to storage through [`OlClient`] rather than bookie/meta APIs
//! directly. Two backends are provided:
//!
//! - [`MemoryOl`]: in-process bookie + meta for unit / chaos tests.
//! - [`RemoteOl`]: [open-ledger-client-rust](https://github.com/devotionalist/open-ledger-client-rust)
//!   `GrpcBookie` + Oxia LedgerMeta (`BOOKIE_ADDRS` / `OXIA_ADDR`).
//!
//! Use [`open_from_env`] to pick the backend from environment variables.

mod constants;
mod oxia_meta;
mod remote;

pub use constants::{
    defaults as ol_defaults, env as ol_env, err_tag, identity as ol_identity, kv as ol_kv,
    meta_state,
};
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

/// Errors surfaced by [`OlClient`] implementations.
#[derive(Debug, Error)]
pub enum Error {
    /// Ledger was fenced by another writer / recovery.
    #[error("fenced")]
    Fenced,
    /// Transient or configuration failure (missing bookies, dial errors, etc.).
    #[error("unavailable: {0}")]
    Unavailable(String),
    /// Ledger is already sealed / closed for appends.
    #[error("sealed")]
    Sealed,
    /// Unmapped OL-client errors, join failures, overflows, and similar.
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Ensemble / write / ack quorum for ledger creation.
///
/// - `e`: ensemble size (bookies that hold fragments)
/// - `qw`: write quorum (bookies that must accept an append)
/// - `qa`: ack quorum (bookies that must ack before the entry is durable)
///
/// [`MemoryOl`] ignores the policy and always uses `E=Qw=Qa=1`. [`RemoteOl`]
/// validates and applies the values against dialed bookies.
#[derive(Clone, Copy, Debug)]
pub struct QuorumPolicy {
    pub e: u32,
    pub qw: u32,
    pub qa: u32,
}

impl Default for QuorumPolicy {
    /// Default single-replica policy `E=Qw=Qa=1`.
    ///
    /// Steps: return `QuorumPolicy { e: 1, qw: 1, qa: 1 }`.
    fn default() -> Self {
        Self {
            e: 1,
            qw: 1,
            qa: 1,
        }
    }
}

/// Broker-facing open-ledger operations (create / append / seal / recover / read).
#[async_trait]
pub trait OlClient: Send + Sync {
    /// Allocate and open a new ledger under `policy`. Returns the ledger id.
    ///
    /// Steps:
    /// 1. Validate / apply quorum policy (backend-specific).
    /// 2. Allocate a ledger id and create open LedgerMeta + bookie fragments.
    /// 3. Install a local writer slot and return the id.
    ///
    /// Failure: unavailable bookies, invalid quorum, meta CAS conflicts.
    async fn create(&self, policy: QuorumPolicy) -> Result<u64>;
    /// Append `payload` to an open ledger; returns the assigned entry id.
    ///
    /// Steps:
    /// 1. Require an open writer slot for `ledger_id`.
    /// 2. Assign the next entry id and durable-append to the ensemble.
    /// 3. Advance LAC (contiguously when pipelined) and return the entry id.
    ///
    /// Failure: `Sealed` if closed; `Fenced` / `Unavailable` from bookies; missing writer.
    async fn append(&self, ledger_id: u64, payload: Vec<u8>) -> Result<u64>;
    /// Seal the ledger and persist last-add-confirmed (LAC). Returns LAC.
    ///
    /// Steps:
    /// 1. Mark the local writer closed (or read LAC from meta if no slot).
    /// 2. Persist closed LedgerMeta with the LAC.
    /// 3. Return the sealed LAC (`-1` if no entries).
    ///
    /// Failure: pending in-flight adds (remote), meta CAS / bookie errors.
    async fn close(&self, ledger_id: u64) -> Result<i64>;
    /// Fence other writers and recover durable LAC for `ledger_id`.
    ///
    /// Steps:
    /// 1. Run ledger recovery against bookies + meta (fences writers).
    /// 2. Update / close the local writer slot to the recovered LAC.
    /// 3. Return recovered LAC.
    async fn fence_and_recover(&self, ledger_id: u64) -> Result<i64>;
    /// Read a single entry payload by `(ledger_id, entry_id)`.
    ///
    /// Steps:
    /// 1. Optionally hit a local payload cache (memory backend).
    /// 2. Load LedgerMeta and `read_entry` from the ensemble.
    /// 3. Return the entry payload bytes.
    async fn read(&self, ledger_id: u64, entry_id: u64) -> Result<Vec<u8>>;
    /// Mark a ledger as orphaned (abandoned open writer / GC candidate).
    ///
    /// Steps: record orphan in local set and/or durable meta store.
    async fn mark_orphan(&self, ledger_id: u64) -> Result<()>;
    /// Whether `ledger_id` is currently marked orphan.
    ///
    /// Steps: check local cache, then durable meta if applicable.
    async fn is_orphan(&self, ledger_id: u64) -> Result<bool>;
    /// List ledger ids currently marked orphan (Admin / GC listing).
    ///
    /// Steps: union local cache with durable orphan keys when present.
    async fn list_orphans(&self) -> Result<Vec<u64>>;
    /// Force-delete a ledger (Admin / GC): bookie fragments + meta + orphan mark.
    ///
    /// Steps:
    /// 1. Best-effort fence/close when still open.
    /// 2. Delete bookie copies for known ensemble members.
    /// 3. Remove LedgerMeta and orphan mark from the OL meta store.
    ///
    /// Failure: bookie/meta errors after best-effort cleanup may still return Err.
    async fn delete(&self, ledger_id: u64) -> Result<()>;
    /// Last add confirmed entry id, or `-1` if none.
    ///
    /// Steps: prefer local writer LAC; else read `LedgerMeta::last_entry_id`.
    async fn last_entry_id(&self, ledger_id: u64) -> Result<i64>;
    /// Rotate the ensemble start cursor used when picking bookies for new ledgers.
    ///
    /// Steps: atomically add `stride` (or at least 1 on remote) to `ens_start`.
    fn advance_ensemble(&self, stride: usize);
    /// Record a cold location for a sealed ledger. The location is not written to the OM index.
    ///
    /// Steps:
    /// 1. Ensure the ledger is known via `last_entry_id` (fails if missing).
    /// 2. Store `location` in the in-process offload map.
    async fn offload_closed(&self, ledger_id: u64, location: String) -> Result<()>;
    /// Look up a previously recorded cold offload location, if any.
    ///
    /// Steps: read the in-process offload map for `ledger_id`.
    async fn offload_location(&self, ledger_id: u64) -> Result<Option<String>>;
}

/// Per-ledger in-memory writer state for [`MemoryOl`].
struct WriterSlot {
    next_entry: u64,
    lac: i64,
    open: bool,
}

/// In-process OL using open-ledger-client memory bookie + meta.
///
/// Suitable for unit and chaos tests. Always creates ledgers with
/// `Quorum::ONE` regardless of the [`QuorumPolicy`] passed to [`OlClient::create`].
/// Entry payloads are mirrored in `payloads` so reads can skip bookie round-trips
/// when the same process wrote the entry.
pub struct MemoryOl {
    metas: Arc<MemoryMetaStore>,
    bookie: Arc<MemoryBookie>,
    bookie_id: BookieId,
    next_id: AtomicU64,
    /// Cursor advanced on create / `advance_ensemble` (API parity with [`RemoteOl`]).
    ens_start: AtomicU64,
    writers: Mutex<HashMap<u64, WriterSlot>>,
    orphans: Mutex<HashSet<u64>>,
    payloads: Mutex<HashMap<(u64, u64), Vec<u8>>>,
    offload: Mutex<HashMap<u64, String>>,
}

impl MemoryOl {
    /// Construct a single-bookie memory OL (`qa1` naming reflects E=Qw=Qa=1).
    ///
    /// Steps:
    /// 1. Allocate default [`MemoryMetaStore`] and [`MemoryBookie`].
    /// 2. Fix bookie id `"b0"`; start ledger ids at `1` and ensemble cursor at `0`.
    /// 3. Initialize empty writers / orphans / payloads / offload maps and wrap in `Arc`.
    pub fn qa1() -> Arc<Self> {
        Arc::new(Self {
            metas: Arc::new(MemoryMetaStore::default()),
            bookie: Arc::new(MemoryBookie::default()),
            bookie_id: ol_identity::MEMORY_BOOKIE_ID.into(),
            next_id: AtomicU64::new(1),
            ens_start: AtomicU64::new(0),
            writers: Mutex::new(HashMap::new()),
            orphans: Mutex::new(HashSet::new()),
            payloads: Mutex::new(HashMap::new()),
            offload: Mutex::new(HashMap::new()),
        })
    }

    /// Build the single-entry bookie map used by open-ledger-client helpers.
    ///
    /// Steps: insert `bookie_id → &dyn Bookie` for the in-process memory bookie.
    fn bookies_map(&self) -> HashMap<BookieId, &dyn Bookie> {
        let mut m: HashMap<BookieId, &dyn Bookie> = HashMap::new();
        m.insert(self.bookie_id.clone(), self.bookie.as_ref() as &dyn Bookie);
        m
    }

    /// Map open-ledger-client errors into the broker-facing [`Error`] taxonomy.
    ///
    /// Steps:
    /// 1. Lowercase the error display string.
    /// 2. Substring `"fence"` → [`Error::Fenced`].
    /// 3. `"seal"` / `"closed"` → [`Error::Sealed`]; otherwise [`Error::Other`].
    fn map_err(e: open_ledger_client::Error) -> Error {
        let s = e.to_string().to_lowercase();
        if s.contains(err_tag::FENCE) {
            Error::Fenced
        } else if s.contains(err_tag::SEAL) || s.contains(err_tag::CLOSED) {
            Error::Sealed
        } else {
            Error::Other(e.to_string())
        }
    }
}

#[async_trait]
impl OlClient for MemoryOl {
    /// Create an open ledger on the single in-process bookie.
    ///
    /// Ignores `policy`; always uses `Quorum::ONE` and ensemble `[b0]`.
    ///
    /// Steps:
    /// 1. Allocate the next ledger id from `next_id`.
    /// 2. Call `create_open_ledger` with a zeroed 16-byte master key.
    /// 3. Insert an open [`WriterSlot`] (`next_entry=0`, `lac=-1`) and bump `ens_start`.
    ///
    /// Failure: meta/bookie errors mapped via [`Self::map_err`].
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

    /// Synchronously append one entry on the memory bookie.
    ///
    /// Steps:
    /// 1. Load LedgerMeta; require an open writer slot (else `Unavailable` / `Sealed`).
    /// 2. `append_entry` with current `lac`; bump `next_entry` and set `lac = entry_id`.
    /// 3. Mirror `payload` into `payloads` for fast local reads; return `entry_id`.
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

    /// Seal the ledger in meta using the writer LAC (or `-1` if no slot).
    ///
    /// Steps:
    /// 1. Mark the writer `open=false` and capture `lac` (default `-1`).
    /// 2. `close_ledger` on the memory meta store.
    /// 3. Return the sealed LAC.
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

    /// Recover LAC via memory bookie/meta and close the local writer.
    ///
    /// Steps:
    /// 1. `recover_ledger` against the in-process bookie map.
    /// 2. If a writer slot exists, set `open=false` and `lac` to recovered value.
    /// 3. Return recovered LAC.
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

    /// Read an entry, preferring the local payload mirror.
    ///
    /// Steps:
    /// 1. If `(ledger_id, entry_id)` is in `payloads`, clone and return it.
    /// 2. Else load LedgerMeta and `read_entry` from the memory bookie.
    /// 3. Return `e.payload`.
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

    /// Record an orphan mark in the in-process set.
    ///
    /// Steps: insert `ledger_id` into `orphans` → `Ok(())`.
    async fn mark_orphan(&self, ledger_id: u64) -> Result<()> {
        self.orphans.lock().insert(ledger_id);
        Ok(())
    }

    /// Check the in-process orphan set.
    ///
    /// Steps: `orphans.contains(ledger_id)`.
    async fn is_orphan(&self, ledger_id: u64) -> Result<bool> {
        Ok(self.orphans.lock().contains(&ledger_id))
    }

    /// Snapshot the in-process orphan set as a sorted vec.
    ///
    /// Steps: clone ids from `orphans` → sort → return.
    async fn list_orphans(&self) -> Result<Vec<u64>> {
        let mut ids: Vec<u64> = self.orphans.lock().iter().copied().collect();
        ids.sort_unstable();
        Ok(ids)
    }

    /// Force-delete a memory ledger (bookie + local maps; meta left closed if present).
    ///
    /// Steps:
    /// 1. Best-effort `close` / ignore sealed.
    /// 2. `bookie.delete_ledger`.
    /// 3. Drop writer slot, payloads for this id, orphan mark, offload entry.
    async fn delete(&self, ledger_id: u64) -> Result<()> {
        let _ = self.close(ledger_id).await;
        let _ = self.bookie.delete_ledger(ledger_id as LedgerId);
        self.writers.lock().remove(&ledger_id);
        self.orphans.lock().remove(&ledger_id);
        self.offload.lock().remove(&ledger_id);
        self.payloads.lock().retain(|&(lid, _), _| lid != ledger_id);
        Ok(())
    }

    /// Return writer LAC, or meta `last_entry_id` if no local slot.
    ///
    /// Steps:
    /// 1. If a writer slot exists, return its `lac`.
    /// 2. Else `metas.get` and return `last_entry_id`.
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

    /// Advance the ensemble start cursor (API parity with remote).
    ///
    /// Steps: `ens_start.fetch_add(stride)`.
    fn advance_ensemble(&self, stride: usize) {
        self.ens_start.fetch_add(stride as u64, Ordering::Relaxed);
    }

    /// Store a cold offload location after verifying the ledger exists.
    ///
    /// Steps:
    /// 1. `last_entry_id(ledger_id)` to ensure meta/writer presence.
    /// 2. Insert `(ledger_id, location)` into `offload`.
    async fn offload_closed(&self, ledger_id: u64, location: String) -> Result<()> {
        let _ = self.last_entry_id(ledger_id).await?;
        self.offload.lock().insert(ledger_id, location);
        Ok(())
    }

    /// Look up a cold offload location from the in-process map.
    ///
    /// Steps: clone `offload.get(ledger_id)` if present.
    async fn offload_location(&self, ledger_id: u64) -> Result<Option<String>> {
        Ok(self.offload.lock().get(&ledger_id).cloned())
    }
}

/// Prefer remote OL when `BOOKIE_ADDRS` is set; otherwise in-process memory.
///
/// Steps:
/// 1. If `BOOKIE_ADDRS` is set, [`RemoteOl::from_env`] and log readiness.
/// 2. Otherwise return [`MemoryOl::qa1`] as `Arc<dyn OlClient>`.
///
/// Failure: remote dial / Oxia connect errors from [`RemoteOl::from_env`].
pub fn open_from_env() -> Result<Arc<dyn OlClient>> {
    if std::env::var(ol_env::BOOKIE_ADDRS).is_ok() {
        let remote = RemoteOl::from_env()?;
        tracing::info!("open-ledger remote client ready (open-ledger-client-rust GrpcBookie)");
        Ok(remote)
    } else {
        Ok(MemoryOl::qa1())
    }
}
