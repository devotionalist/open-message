//! Remote open-ledger via [open-ledger-client](https://github.com/devotionalist/open-ledger-client-rust)
//! `GrpcBookie` + Oxia LedgerMeta (`OXIA_ADDR`, prefix `/open-ledger/`).
//!
//! Hot path mirrors [`PipelineWriter`](open_ledger_client::PipelineWriter):
//! cached [`LedgerMeta`], background write-set append, contiguous LAC release.
//!
//! `GrpcBookie::dial` must run off the Tokio runtime (nested runtime). Other
//! blocking bookie/meta calls use dedicated threads or `spawn_blocking` so
//! workers are not stalled on gRPC I/O.

use crate::oxia_meta::OxiaLedgerMetaStore;
use crate::{err_tag, ol_defaults, ol_env, Error, OlClient, QuorumPolicy, Result};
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

/// Per-ledger writer pipeline state (cached meta + pending/completed entry sets).
struct WriterSlot {
    meta: LedgerMeta,
    next_entry: u64,
    lac: i64,
    open: bool,
    /// Entry ids whose append is still in flight.
    pending: BTreeSet<u64>,
    /// Successfully appended ids awaiting contiguous LAC advancement.
    completed: BTreeSet<u64>,
    /// Wakes waiters when LAC may have advanced past a completed entry.
    notify: Arc<Notify>,
}

/// Shared remote OL state behind [`RemoteOl`].
struct Inner {
    metas: Arc<OxiaLedgerMetaStore>,
    bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
    bookie_ids: Vec<BookieId>,
    /// Round-robin cursor for ensemble selection on create.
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
    ///
    /// When `BOOKIE_IDS` is unset, ids are derived from the host portion of each
    /// address (first DNS label). Also reads `OXIA_ADDR` / `OL_OXIA_ADDR` and
    /// `OL_OXIA_PREFIX` via [`Self::connect`].
    ///
    /// Steps:
    /// 1. Parse comma-separated `BOOKIE_ADDRS`; reject missing/empty.
    /// 2. Resolve bookie ids from `BOOKIE_IDS` or host DNS labels; require equal lengths.
    /// 3. Delegate to [`Self::connect`].
    pub fn from_env() -> Result<Arc<Self>> {
        let addrs = std::env::var(ol_env::BOOKIE_ADDRS).map_err(|_| {
            Error::Unavailable(format!("{} required for remote OL", ol_env::BOOKIE_ADDRS))
        })?;
        let addrs: Vec<String> = addrs
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if addrs.is_empty() {
            return Err(Error::Unavailable(format!("{} empty", ol_env::BOOKIE_ADDRS)));
        }
        let ids: Vec<BookieId> = match std::env::var(ol_env::BOOKIE_IDS) {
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
                "{} ({}) != {} ({})",
                ol_env::BOOKIE_IDS,
                ids.len(),
                ol_env::BOOKIE_ADDRS,
                addrs.len()
            )));
        }
        Self::connect(ids, addrs)
    }

    /// Dial bookies and connect Oxia meta (`OXIA_ADDR` / `OL_OXIA_ADDR`,
    /// `OL_OXIA_PREFIX`, with cluster-local defaults).
    ///
    /// Steps:
    /// 1. On a dedicated OS thread, `dial_bookie` each `(id, addr)` into `Arc<dyn Bookie>`.
    /// 2. Resolve Oxia addr/prefix from env (defaults: cluster svc / `/open-ledger/`).
    /// 3. [`OxiaLedgerMetaStore::connect`], install fixed `master_key`, return `Arc<RemoteOl>`.
    ///
    /// Invariant: never dial on a Tokio worker (nested runtime inside `GrpcBookie::dial`).
    /// Failure: dial/join panic → `Unavailable`/`Other`; Oxia connect → `Unavailable`.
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

        let addr = std::env::var(ol_env::OXIA_ADDR)
            .or_else(|_| std::env::var(ol_env::OL_OXIA_ADDR))
            .unwrap_or_else(|_| ol_defaults::OXIA_ADDR.into());
        let prefix = std::env::var(ol_env::OL_OXIA_PREFIX)
            .unwrap_or_else(|_| ol_defaults::OL_OXIA_PREFIX.into());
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
                master_key: crate::ol_identity::MASTER_KEY.to_vec(),
            }),
        }))
    }
}

/// Map open-ledger-client errors into the broker-facing [`Error`] taxonomy.
///
/// Steps:
/// 1. Match `ErrorKind::Fenced` / `Unauthorized` / `Conflict` → [`Error::Fenced`].
/// 2. Else scan lowercase display for fence / seal|closed / unavailable substrings.
/// 3. Fall back to [`Error::Other`].
fn map_err(e: open_ledger_client::Error) -> Error {
    use open_ledger_client::ErrorKind;
    match e.kind() {
        ErrorKind::Fenced => Error::Fenced,
        ErrorKind::Unauthorized | ErrorKind::Conflict => Error::Fenced,
        _ => {
            let s = e.to_string().to_lowercase();
            if s.contains(err_tag::FENCE) {
                Error::Fenced
            } else if s.contains(err_tag::SEAL) || s.contains(err_tag::CLOSED) {
                Error::Sealed
            } else if s.contains(err_tag::NOT_ENOUGH) || s.contains(err_tag::UNAVAILABLE) {
                Error::Unavailable(e.to_string())
            } else {
                Error::Other(e.to_string())
            }
        }
    }
}

/// Run a synchronous OL call off the async runtime.
///
/// Steps:
/// 1. `tokio::task::spawn_blocking(f)`.
/// 2. Await join; map join failure to [`Error::Other`].
/// 3. Propagate the inner `Result<T>`.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Other(format!("join: {e}")))?
}

#[async_trait]
impl OlClient for RemoteOl {
    /// Allocate a ledger id, create open meta on Oxia, and install a pipeline writer.
    ///
    /// Steps:
    /// 1. On a blocking task: clamp/validate quorum; pick round-robin ensemble of size `e`.
    /// 2. `alloc_ledger_id` + `create_open_ledger` with the shared master key.
    /// 3. Insert [`WriterSlot`] (`lac=-1`, empty pending/completed, fresh `Notify`) and return id.
    ///
    /// Failure: not enough bookies → `Unavailable`; invalid quorum / meta errors mapped.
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

    /// Pipelined append: background bookie write, async contiguous LAC release.
    ///
    /// Mirrors `PipelineWriter`: assign id under lock, append on a dedicated OS
    /// thread, then wait until LAC advances through this entry via `Notify`.
    ///
    /// Steps:
    /// 1. Under writers lock: require open slot; assign `entry_id`, insert into `pending`,
    ///    spawn named `ol-add-*` thread running `append_entry`.
    /// 2. `spawn_blocking` recv of the append result; on Err remove pending and notify.
    /// 3. Loop: move id to `completed`, `advance_lac`, prune completed ≤ LAC, notify;
    ///    return when `lac >= entry_id`, else `notify.notified().await`.
    ///
    /// Failure: sealed / missing writer; entry id overflow; append/worker/join errors.
    /// Invariant: LAC only advances through contiguous completed entry ids.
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
            // Append runs on a dedicated OS thread so gRPC I/O does not block
            // the Tokio worker; LAC wait below is async via Notify.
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

        // Release only when LAC advances contiguously through this entry
        // (later completes may already be in `completed`).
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

    /// Seal after draining in-flight adds; persist closed meta with LAC.
    ///
    /// Steps:
    /// 1. Blocking: if writer exists, reject when `pending` non-empty; mark closed and take LAC
    ///    (else read meta `last_entry_id` or `-1`).
    /// 2. `close_ledger` on Oxia meta; refresh cached meta/LAC on the slot.
    /// 3. Return sealed LAC.
    ///
    /// Failure: pending adds → `Unavailable`; meta CAS / mapping errors.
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

    /// Fence writers via recovery and reset the local pipeline slot.
    ///
    /// Steps:
    /// 1. Blocking: `recover_ledger` against dialed bookies + Oxia meta.
    /// 2. Close writer slot: set LAC, clear pending/completed, refresh meta, notify waiters.
    /// 3. Return recovered LAC.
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

    /// Read one entry using cached writer meta when available.
    ///
    /// Steps:
    /// 1. Snapshot cached `LedgerMeta` from the writer slot if present.
    /// 2. Blocking: else `metas.get`; then `read_entry` via bookie refs.
    /// 3. Return entry payload.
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

    /// Mark orphan locally and persist best-effort on Oxia.
    ///
    /// Steps: insert into local set → [`OxiaLedgerMetaStore::mark_orphan`].
    async fn mark_orphan(&self, ledger_id: u64) -> Result<()> {
        self.inner.orphans.lock().insert(ledger_id);
        self.inner.metas.mark_orphan(ledger_id).map_err(map_err)
    }

    /// Orphan check: local set first, then Oxia.
    ///
    /// Steps:
    /// 1. If local `orphans` contains id → `true`.
    /// 2. Else [`OxiaLedgerMetaStore::is_orphan`].
    async fn is_orphan(&self, ledger_id: u64) -> Result<bool> {
        if self.inner.orphans.lock().contains(&ledger_id) {
            return Ok(true);
        }
        self.inner.metas.is_orphan(ledger_id).map_err(map_err)
    }

    /// List orphan ids (local ∪ Oxia `orphan/` prefix).
    ///
    /// Steps: blocking [`OxiaLedgerMetaStore::list_orphans`].
    async fn list_orphans(&self) -> Result<Vec<u64>> {
        let inner = Arc::clone(&self.inner);
        blocking(move || inner.metas.list_orphans().map_err(map_err)).await
    }

    /// Force-delete: fence/close → bookie delete_ledger → drop Oxia meta/orphan.
    ///
    /// Steps:
    /// 1. Best-effort `fence_and_recover` then `close` (ignore sealed/missing).
    /// 2. Load meta ensemble; call `delete_ledger` on each unique bookie (best-effort).
    /// 3. Drop local writer/offload slots; [`OxiaLedgerMetaStore::delete_ledger_records`].
    async fn delete(&self, ledger_id: u64) -> Result<()> {
        let _ = self.fence_and_recover(ledger_id).await;
        let _ = self.close(ledger_id).await;
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            if let Ok(meta) = inner.metas.as_ref().get(ledger_id as LedgerId) {
                let mut seen = HashSet::new();
                for bid in meta.fragments.iter().flat_map(|f| f.ensemble.iter()) {
                    if !seen.insert(bid.as_str()) {
                        continue;
                    }
                    if let Some(b) = inner.bookies.get(bid) {
                        let _ = b.delete_ledger(ledger_id as LedgerId);
                    }
                }
            }
            inner.writers.lock().remove(&ledger_id);
            inner.offload.lock().remove(&ledger_id);
            // Orphan mark + local orphan cache cleared inside delete_ledger_records.
            inner.metas.delete_ledger_records(ledger_id).map_err(map_err)
        })
        .await
    }

    /// Prefer pipeline LAC; else read meta on a blocking task.
    ///
    /// Steps:
    /// 1. If writer slot exists, return `slot.lac`.
    /// 2. Else blocking `metas.get` → `last_entry_id`.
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

    /// Rotate ensemble start by at least one bookie.
    ///
    /// Steps: `ens_start.fetch_add(stride.max(1))`.
    fn advance_ensemble(&self, stride: usize) {
        self.inner
            .ens_start
            .fetch_add(stride.max(1) as u64, Ordering::Relaxed);
    }

    /// Record cold offload location after verifying the ledger is known.
    ///
    /// Steps:
    /// 1. `last_entry_id(ledger_id)` (fails if meta missing).
    /// 2. Insert into in-process `offload` map (not OM index).
    async fn offload_closed(&self, ledger_id: u64, location: String) -> Result<()> {
        let _ = self.last_entry_id(ledger_id).await?;
        self.inner.offload.lock().insert(ledger_id, location);
        Ok(())
    }

    /// Look up a cold offload location from the in-process map.
    ///
    /// Steps: clone `offload.get(ledger_id)` if present.
    async fn offload_location(&self, ledger_id: u64) -> Result<Option<String>> {
        Ok(self.inner.offload.lock().get(&ledger_id).cloned())
    }
}
