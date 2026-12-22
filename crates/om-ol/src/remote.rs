//! Remote open-ledger via [open-ledger-client](https://github.com/devotionalist/open-ledger-client-rust)
//! `GrpcBookie` + Oxia LedgerMeta (`OXIA_ADDR`, prefix `/open-ledger/`).
//!
//! Hot path: cached [`LedgerMeta`] + [`append_entry_async`] / [`read_entry_async`]
//! on the broker Tokio runtime (true await AddEntry / ReadEntry); Qa durable Receipt.
//! Dial / recover / fence stay on blocking edges (`spawn_blocking` / dedicated threads).

use crate::bookie_pool::{spawn_reconcile_loop, BookiePool, BookiePoolStats};
use crate::create_guard::{admit_create, DEFAULT_CREATE_RATIO_PCT};
use crate::oxia_meta::OxiaLedgerMetaStore;
use crate::oxia_registry::OxiaBookieRegistry;
use crate::{err_tag, ol_defaults, ol_env, Error, QuorumPolicy, Result};
use open_ledger_client::BookieRegistry;
use open_ledger_client::{
    advance_lac, append_entry_async, close_ledger, create_open_ledger, read_entry_async,
    recover_ledger, BookieId, Ensemble, LedgerId, LedgerMeta, LedgerMetaStore, Quorum,
};
use parking_lot::Mutex;
use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Per-ledger writer pipeline state (cached meta + pending/completed entry sets).
struct WriterSlot {
    meta: LedgerMeta,
    next_entry: u64,
    lac: i64,
    open: bool,
    /// Entry ids whose append is still in flight.
    pending: BTreeSet<u64>,
    /// Successfully appended ids; drives contiguous LAC for readers.
    completed: BTreeSet<u64>,
    /// Wakes waiters when pending/completed/LAC may have changed.
    notify: Arc<Notify>,
}

/// Shared remote OL state behind [`RemoteOl`].
struct Inner {
    metas: Arc<OxiaLedgerMetaStore>,
    /// Hot-refreshable connections + Create candidates (design/20 §3.1).
    pool: Arc<BookiePool>,
    /// Round-robin cursor for ensemble selection on create.
    ens_start: AtomicU64,
    writers: Mutex<std::collections::HashMap<u64, WriterSlot>>,
    orphans: Mutex<HashSet<u64>>,
    offload: Mutex<std::collections::HashMap<u64, String>>,
    master_key: Vec<u8>,
    /// Cluster Create floor from `MIN_BOOKIES` (design/07).
    min_bookies: AtomicUsize,
    /// Percent of writable high-water required before Create (default 80).
    create_ratio_pct: AtomicU32,
    /// Ledger Create refused by bookie admission (design/07 §4.1).
    create_refused: AtomicU64,
    /// Append results mapped to [`Error::Fenced`].
    fenced: AtomicU64,
    /// Append attempts that returned an error.
    append_errors: AtomicU64,
    /// Cached durable-tail probes when writer/meta LAC is still `-1`.
    lac_probe: Mutex<std::collections::HashMap<u64, (i64, Instant)>>,
}

impl Inner {
    /// Cached durable-tail probe for `ledger_id`, if any.
    fn cached_lac_probe(&self, ledger_id: u64) -> Option<(i64, Instant)> {
        self.lac_probe.lock().get(&ledger_id).copied()
    }

    /// Record a durable-tail probe result for later [`RemoteOl::last_entry_id`] reuse.
    fn remember_lac_probe(&self, ledger_id: u64, last: i64) {
        self.lac_probe
            .lock()
            .insert(ledger_id, (last, Instant::now()));
    }

    /// Drop a cached probe after a durable append may have moved the tail.
    fn forget_lac_probe(&self, ledger_id: u64) {
        self.lac_probe.lock().remove(&ledger_id);
    }
}

/// How long a durable-tail probe may be reused while writer/meta LAC is still `-1`.
///
/// Namespace stats and `/metrics/topics` call [`RemoteOl::last_entry_id`] per ledger;
/// without reuse a cluster of unknown-LAC ledgers rescans bookies on every scrape.
const LAC_PROBE_TTL: Duration = Duration::from_secs(2);
/// Hard stop for a contiguous durable-tail scan.
const LAC_SCAN_CAP: u64 = 1_000_000;

/// Production OL adapter: dial openledgerd bookies, CAS LedgerMeta via Oxia.
#[derive(Clone)]
pub struct RemoteOl {
    inner: Arc<Inner>,
}

impl RemoteOl {
    /// Build from bootstrap `BOOKIE_ADDRS` (+ optional `BOOKIE_IDS`), then watch registry.
    ///
    /// When `BOOKIE_IDS` is unset, ids are derived from the host portion of each
    /// address (first DNS label). Also reads `OXIA_ADDR` / `OL_OXIA_ADDR` and
    /// `OL_OXIA_PREFIX` via [`Self::connect`]. Runtime Create candidates follow the
    /// OL bookie registry (design/20 §3.1); `BOOKIE_ADDRS` is seed only.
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
            return Err(Error::Unavailable(format!(
                "{} empty",
                ol_env::BOOKIE_ADDRS
            )));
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

    /// Dial seed bookies, connect Oxia meta, start registry reconcile.
    ///
    /// Steps:
    /// 1. On a dedicated OS thread, [`BookiePool::from_seed`] (nested runtime in dial).
    /// 2. Resolve Oxia addr/prefix from env (defaults: cluster svc / `/open-ledger/`).
    /// 3. [`OxiaLedgerMetaStore::connect`], install fixed `master_key`.
    /// 4. Spawn background reconcile: list `/open-ledger/bookies/` → smooth pool update.
    /// 5. Return `Arc<RemoteOl>`.
    ///
    /// Invariant: never dial on a Tokio worker (nested runtime inside `GrpcBookie::dial`).
    /// Failure: dial/join panic → `Unavailable`/`Other`; Oxia connect → `Unavailable`.
    pub fn connect(ids: Vec<BookieId>, addrs: Vec<String>) -> Result<Arc<Self>> {
        // GrpcBookie::dial builds a nested Tokio runtime; never call it on a
        // worker already driving #[tokio::main].
        let dial_ids = ids;
        let dial_addrs = addrs;
        let pool = std::thread::spawn(move || BookiePool::from_seed(&dial_ids, &dial_addrs))
            .join()
            .map_err(|_| Error::Other("dial bookie thread panicked".into()))??;
        let pool = Arc::new(pool);

        let addr = std::env::var(ol_env::OXIA_ADDR)
            .or_else(|_| std::env::var(ol_env::OL_OXIA_ADDR))
            .unwrap_or_else(|_| ol_defaults::OXIA_ADDR.into());
        let prefix = std::env::var(ol_env::OL_OXIA_PREFIX)
            .unwrap_or_else(|_| ol_defaults::OL_OXIA_PREFIX.into());
        let metas = Arc::new(
            OxiaLedgerMetaStore::connect(&addr, &prefix)
                .map_err(|e| Error::Unavailable(format!("oxia ledger meta: {e}")))?,
        );

        let registry: Arc<dyn BookieRegistry> = Arc::new(OxiaBookieRegistry::new(metas.kv()));
        let isolation = std::env::var(ol_env::OL_ISOLATION_GROUP)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        // Best-effort first sync before serving Creates against a stale seed-only pool.
        match registry.list_alive() {
            Ok(rows) if !rows.is_empty() => {
                let pool_bg = Arc::clone(&pool);
                let iso = isolation.clone();
                let _ = std::thread::spawn(move || {
                    pool_bg.reconcile_registry(&rows, iso.as_deref());
                })
                .join();
            }
            Ok(_) => {
                tracing::info!("bookie registry empty at connect; using BOOKIE_ADDRS seed");
            }
            Err(err) => {
                tracing::warn!(%err, "bookie registry list at connect failed; using seed");
            }
        }

        spawn_reconcile_loop(Arc::clone(&pool), Arc::clone(&registry), addr.clone());

        Ok(Arc::new(Self {
            inner: Arc::new(Inner {
                metas,
                pool,
                ens_start: AtomicU64::new(0),
                writers: Mutex::new(std::collections::HashMap::new()),
                orphans: Mutex::new(HashSet::new()),
                offload: Mutex::new(std::collections::HashMap::new()),
                master_key: crate::ol_identity::MASTER_KEY.to_vec(),
                min_bookies: AtomicUsize::new(1),
                create_ratio_pct: AtomicU32::new(DEFAULT_CREATE_RATIO_PCT),
                create_refused: AtomicU64::new(0),
                fenced: AtomicU64::new(0),
                append_errors: AtomicU64::new(0),
                lac_probe: Mutex::new(std::collections::HashMap::new()),
            }),
        }))
    }

    /// Snapshot bookie pool sizes (known conns / Create-writable / high-water).
    pub fn bookie_pool_stats(&self) -> BookiePoolStats {
        self.inner.pool.stats()
    }

    /// Writable bookie ids currently eligible for Create (registry snapshot).
    pub fn writable_ids(&self) -> Vec<BookieId> {
        self.inner.pool.writable_ids()
    }

    /// True when `bookie_id` is in the live writable set.
    pub fn bookie_writable(&self, bookie_id: &str) -> bool {
        self.inner
            .pool
            .writable_ids()
            .iter()
            .any(|id| id == bookie_id)
    }

    /// Load LedgerMeta for `ledger_id` (Oxia / blocking).
    pub async fn ledger_meta(&self, ledger_id: u64) -> Result<LedgerMeta> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            inner
                .metas
                .as_ref()
                .get(ledger_id as LedgerId)
                .map_err(map_err)
        })
        .await
    }

    /// Purpose: Install cluster Create admission floors from broker config.
    ///
    /// Steps:
    /// 1. Store `min_bookies` (at least 1).
    /// 2. Store `ratio_pct` capped at 100 (`0` disables the high-water ratio).
    pub fn configure_create_admission(&self, min_bookies: usize, ratio_pct: u32) {
        self.inner
            .min_bookies
            .store(min_bookies.max(1), Ordering::Relaxed);
        self.inner
            .create_ratio_pct
            .store(ratio_pct.min(100), Ordering::Relaxed);
    }

    /// Purpose: Raise the Create high-water from durable Meta or a live pool peak.
    ///
    /// Steps: [`BookiePool::raise_writable_highwater`].
    pub fn raise_writable_highwater(&self, n: usize) {
        self.inner.pool.raise_writable_highwater(n);
    }

    /// Purpose: Set the Create high-water after planned bookie scale-in.
    ///
    /// Steps: [`BookiePool::set_writable_highwater`]. Callers refuse values below live writable.
    pub fn set_writable_highwater(&self, n: usize) {
        self.inner.pool.set_writable_highwater(n);
    }

    /// Purpose: Snapshot the Create writable floor for stats using this process quorum.
    ///
    /// Steps: [`create_writable_floor`] with `ensemble`/`qa`, cluster `min_bookies`, and high-water ratio.
    /// Create refusals since process start (admission floor not met).
    pub fn create_refused_total(&self) -> u64 {
        self.inner.create_refused.load(Ordering::Relaxed)
    }

    /// OL Fenced append observations since process start.
    pub fn fenced_total(&self) -> u64 {
        self.inner.fenced.load(Ordering::Relaxed)
    }

    /// Failed OL append attempts since process start.
    pub fn append_errors_total(&self) -> u64 {
        self.inner.append_errors.load(Ordering::Relaxed)
    }

    pub fn create_capacity_floor(&self, ensemble: usize, qa: usize) -> usize {
        let stats = self.inner.pool.stats();
        crate::create_writable_floor(
            ensemble,
            qa,
            self.inner.min_bookies.load(Ordering::Relaxed),
            0,
            stats.writable_highwater,
            self.inner.create_ratio_pct.load(Ordering::Relaxed),
        )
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

impl RemoteOl {
    /// Allocate a ledger id, create open meta on Oxia, and install a pipeline writer.
    ///
    /// Steps:
    /// 1. On a blocking task: clamp/validate quorum; refuse Create when writable is below
    ///    `max(E, Qa, min_bookies, ns_min_bookies, ceil(highwater * ratio))`.
    /// 2. Pick a round-robin ensemble of size `e`.
    /// 3. `alloc_ledger_id` + `create_open_ledger` with the shared master key.
    /// 4. Insert [`WriterSlot`] (`lac=-1`, empty pending/completed, fresh `Notify`) and return id.
    ///
    /// Failure: Create admission or not enough bookies → `Unavailable`; invalid quorum / meta errors mapped.
    /// Existing OPEN ledgers are not closed by this check.
    pub async fn create(&self, policy: QuorumPolicy, ns_min_bookies: usize) -> Result<u64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let q = Quorum {
                e: policy.e.max(1),
                qw: policy.qw.max(1),
                qa: policy.qa.max(1),
            };
            q.validate().map_err(|e| Error::Other(e.to_string()))?;
            let writable = inner.pool.writable_ids();
            let bookies = inner.pool.conns_arc();
            let ensemble = {
                let n = writable.len();
                let e = q.e as usize;
                let highwater = inner.pool.writable_highwater();
                let min_bookies = inner.min_bookies.load(Ordering::Relaxed);
                let ratio_pct = inner.create_ratio_pct.load(Ordering::Relaxed);
                if let Err(need) = admit_create(
                    n,
                    e,
                    q.qa as usize,
                    min_bookies,
                    ns_min_bookies,
                    highwater,
                    ratio_pct,
                ) {
                    inner.create_refused.fetch_add(1, Ordering::Relaxed);
                    return Err(Error::Unavailable(format!(
                        "need {need} writable bookies to create, have {n} (highwater {highwater})"
                    )));
                }
                let start = inner.ens_start.fetch_add(1, Ordering::Relaxed) as usize % n;
                (0..e)
                    .map(|i| writable[(start + i) % n].clone())
                    .collect::<Ensemble>()
            };
            let ledger_id = inner.metas.alloc_ledger_id().map_err(map_err)?;
            let meta = create_open_ledger(
                inner.metas.as_ref() as &dyn LedgerMetaStore,
                bookies.as_ref(),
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

    /// Pipelined append: Qa durable Receipt, contiguous LAC advanced in the background.
    ///
    /// Mirrors design/20: Receipt after Client confirms Qa (not after LAC). Contiguous
    /// LAC still advances so readers catch up when holes fill; produce does not wait.
    ///
    /// Steps:
    /// 1. Under writers lock: require open slot; assign `entry_id`, insert into `pending`,
    ///    snapshot meta/LAC/bookie map; drop the lock.
    /// 2. `await append_entry_async` on this Tokio runtime (true gRPC await; no OS pipe pool).
    /// 3. On Err remove pending and notify. On Ok, Receipt only if `pending` still held this
    ///    id (then `advance_lac`) or recover already advanced LAC through it.
    /// 4. If recover/close already cleared `pending` and LAC does not cover this id, refuse
    ///    the Receipt. Drop any cached `-1` probe so readers rescan the tail.
    ///
    /// Failure: sealed / missing writer; entry id overflow; append errors; writer reset.
    /// Invariant: LAC only advances through contiguous completed entry ids.
    pub async fn append(&self, ledger_id: u64, payload: Vec<u8>) -> Result<u64> {
        let t0 = Instant::now();
        let inner = Arc::clone(&self.inner);
        let (entry_id, meta, lac, bookies) = {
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
            // Snapshot Arc: stays valid if reconcile publishes a newer map.
            let bookies = inner.pool.conns_arc();
            (entry_id, meta, lac, bookies)
        };
        let queued_us = t0.elapsed().as_micros();

        let t_qa = Instant::now();
        if let Err(e) = append_entry_async(bookies.as_ref(), &meta, entry_id, lac, &payload)
            .await
            .map_err(map_err)
        {
            inner.append_errors.fetch_add(1, Ordering::Relaxed);
            if matches!(e, Error::Fenced) {
                inner.fenced.fetch_add(1, Ordering::Relaxed);
            }
            let mut writers = inner.writers.lock();
            if let Some(slot) = writers.get_mut(&ledger_id) {
                slot.pending.remove(&entry_id);
                slot.notify.notify_waiters();
            }
            return Err(e);
        }
        let qa_us = t_qa.elapsed().as_micros();

        // Qa durable: release Receipt. Advance contiguous LAC for readers without
        // blocking this produce on holes (design/20; readable catches up via LAC).
        {
            let mut writers = inner.writers.lock();
            let Some(slot) = writers.get_mut(&ledger_id) else {
                return Err(Error::Unavailable("writer gone".into()));
            };
            if slot.pending.remove(&entry_id) {
                slot.completed.insert(entry_id);
                slot.lac = advance_lac(slot.lac, &slot.completed);
                slot.completed.retain(|id| (*id as i64) > slot.lac);
                slot.notify.notify_waiters();
            } else if (entry_id as i64) > slot.lac {
                // Recover/close cleared pending before LAC covered this id: do not Receipt.
                return Err(Error::Unavailable(
                    "writer reset before LAC covered append".into(),
                ));
            }
        }
        inner.forget_lac_probe(ledger_id);
        tracing::debug!(
            target: "om_ol::produce_timing",
            ledger_id,
            entry_id,
            queued_us,
            qa_us,
            total_us = t0.elapsed().as_micros(),
            "append qa receipt"
        );
        Ok(entry_id)
    }

    /// Seal after draining in-flight adds; persist closed meta with LAC.
    ///
    /// Steps:
    /// 1. Blocking: if writer exists, reject when `pending` non-empty; take writer LAC
    ///    (else read meta `last_entry_id` or `-1`).
    /// 2. When that LAC is still `-1`, [`Self::fence_and_recover`] (fence, scan bookie tails,
    ///    CAS CLOSED at the recovered last, which may still be `-1` if the ledger is empty).
    /// 3. Otherwise `close_ledger` at the writer/meta LAC and refresh the slot.
    ///
    /// Failure: pending adds → `Unavailable`; recover / meta CAS / mapping errors.
    /// Invariant: never CAS CLOSED at `-1` without a recover scan of bookie tails.
    pub async fn close(&self, ledger_id: u64) -> Result<i64> {
        let lac = {
            let inner = Arc::clone(&self.inner);
            blocking(move || {
                let writers = inner.writers.lock();
                if let Some(s) = writers.get(&ledger_id) {
                    if !s.pending.is_empty() {
                        return Err(Error::Unavailable(format!(
                            "close blocked by {} pending adds",
                            s.pending.len()
                        )));
                    }
                    Ok(s.lac)
                } else {
                    Ok(inner
                        .metas
                        .as_ref()
                        .get(ledger_id as LedgerId)
                        .map(|m| m.last_entry_id)
                        .unwrap_or(-1))
                }
            })
            .await?
        };
        if lac < 0 {
            return self.fence_and_recover(ledger_id).await;
        }
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            if let Some(s) = inner.writers.lock().get_mut(&ledger_id) {
                s.open = false;
            }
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
            inner.remember_lac_probe(ledger_id, last);
            Ok(last)
        })
        .await
    }

    /// CAS LedgerMeta to CLOSED at `last_entry_id` without requiring a local writer slot.
    ///
    /// Used when an E=1 replica is gone and the owner already recorded LAC.
    pub async fn close_at(&self, ledger_id: u64, last_entry_id: i64) -> Result<i64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let last = close_ledger(
                inner.metas.as_ref() as &dyn LedgerMetaStore,
                ledger_id as LedgerId,
                last_entry_id,
            )
            .map_err(map_err)?;
            if let Some(s) = inner.writers.lock().get_mut(&ledger_id) {
                s.open = false;
                s.lac = last;
                if let Ok(meta) = inner.metas.as_ref().get(ledger_id as LedgerId) {
                    s.meta = meta;
                }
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
    pub async fn fence_and_recover(&self, ledger_id: u64) -> Result<i64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let bookies = inner.pool.conns_arc();
            let lac = recover_ledger(
                inner.metas.as_ref() as &dyn LedgerMetaStore,
                bookies.as_ref(),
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
            inner.remember_lac_probe(ledger_id, lac);
            Ok(lac)
        })
        .await
    }

    /// Read one entry using cached writer meta when available.
    ///
    /// Steps:
    /// 1. Snapshot cached `LedgerMeta` from the writer slot if present.
    /// 2. Else load meta on a blocking task (`metas.get`).
    /// 3. [`read_entry_async`] on this Tokio runtime (true gRPC await; no OS pipe pool).
    /// 4. Return entry payload.
    pub async fn read(&self, ledger_id: u64, entry_id: u64) -> Result<Vec<u8>> {
        let meta = {
            let writers = self.inner.writers.lock();
            writers.get(&ledger_id).map(|s| s.meta.clone())
        };
        let meta = match meta {
            Some(m) => m,
            None => {
                let inner = Arc::clone(&self.inner);
                blocking(move || {
                    inner
                        .metas
                        .as_ref()
                        .get(ledger_id as LedgerId)
                        .map_err(map_err)
                })
                .await?
            }
        };
        let bookies = self.inner.pool.conns_arc();
        let e = read_entry_async(bookies.as_ref(), &meta, entry_id)
            .await
            .map_err(map_err)?;
        Ok(e.payload)
    }

    /// Mark orphan locally and persist best-effort on Oxia.
    ///
    /// Steps: insert into local set → [`OxiaLedgerMetaStore::mark_orphan`].
    pub async fn mark_orphan(&self, ledger_id: u64) -> Result<()> {
        self.inner.orphans.lock().insert(ledger_id);
        self.inner.metas.mark_orphan(ledger_id).map_err(map_err)
    }

    /// Stamp `created_at_ms` when LedgerMeta has no create time.
    ///
    /// Steps: blocking [`OxiaLedgerMetaStore::stamp_created_at_if_missing`].
    /// Does not MarkOrphan. Used by full Index reconcile so OPEN rows with
    /// unknown age can start the grace clock.
    pub async fn stamp_created_at_if_missing(&self, ledger_id: u64) -> Result<u64> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            inner
                .metas
                .stamp_created_at_if_missing(ledger_id)
                .map_err(map_err)
        })
        .await
    }

    /// Orphan check: local set first, then Oxia.
    ///
    /// Steps:
    /// 1. If local `orphans` contains id → `true`.
    /// 2. Else [`OxiaLedgerMetaStore::is_orphan`].
    pub async fn is_orphan(&self, ledger_id: u64) -> Result<bool> {
        if self.inner.orphans.lock().contains(&ledger_id) {
            return Ok(true);
        }
        self.inner.metas.is_orphan(ledger_id).map_err(map_err)
    }

    /// List orphan ids (local ∪ Oxia `orphan/` prefix).
    ///
    /// Steps: blocking [`OxiaLedgerMetaStore::list_orphans`].
    pub async fn list_orphans(&self) -> Result<Vec<u64>> {
        let inner = Arc::clone(&self.inner);
        blocking(move || inner.metas.list_orphans().map_err(map_err)).await
    }

    /// Full LedgerMeta aging scan for orphan reconcile.
    ///
    /// Steps: blocking [`OxiaLedgerMetaStore::list_ledger_gc_views`].
    pub async fn list_ledger_gc_views(&self) -> Result<Vec<crate::LedgerGcView>> {
        let inner = Arc::clone(&self.inner);
        blocking(move || inner.metas.list_ledger_gc_views().map_err(map_err)).await
    }

    /// Force-delete: fence/close → bookie delete_ledger → drop Oxia meta/orphan.
    ///
    /// Steps:
    /// 1. Best-effort `fence_and_recover` then `close` (ignore sealed/missing).
    /// 2. Load meta ensemble; call `delete_ledger` on each unique bookie (best-effort).
    /// 3. Drop local writer/offload slots; [`OxiaLedgerMetaStore::delete_ledger_records`].
    pub async fn delete(&self, ledger_id: u64) -> Result<()> {
        let _ = self.fence_and_recover(ledger_id).await;
        let _ = self.close(ledger_id).await;
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            if let Ok(meta) = inner.metas.as_ref().get(ledger_id as LedgerId) {
                let bookies = inner.pool.conns_arc();
                let mut seen = HashSet::new();
                for bid in meta.fragments.iter().flat_map(|f| f.ensemble.iter()) {
                    if !seen.insert(bid.as_str()) {
                        continue;
                    }
                    if let Some(b) = bookies.get(bid) {
                        let _ = b.delete_ledger(ledger_id as LedgerId);
                    }
                }
            }
            inner.writers.lock().remove(&ledger_id);
            inner.offload.lock().remove(&ledger_id);
            // Orphan mark + local orphan cache cleared inside delete_ledger_records.
            inner
                .metas
                .delete_ledger_records(ledger_id)
                .map_err(map_err)
        })
        .await
    }

    /// True when OL LedgerMeta state is CLOSED (authoritative; Index hint is not used).
    ///
    /// Steps: blocking `metas.get` → compare `MetaState::Closed`.
    ///
    /// Failure: missing meta or store errors. OPEN / IN_RECOVERY return `false`.
    pub async fn ledger_is_closed(&self, ledger_id: u64) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let meta = inner
                .metas
                .as_ref()
                .get(ledger_id as LedgerId)
                .map_err(map_err)?;
            Ok(meta.state == open_ledger_client::MetaState::Closed)
        })
        .await
    }

    /// Prefer pipeline LAC; else meta. When that hint is still `-1`, scan bookies.
    ///
    /// Steps:
    /// 1. If a writer slot exists, take `slot.lac`; else blocking `metas.get`.
    /// 2. If the hint is `>= 0`, return it (writer/meta already know the tail).
    /// 3. If the hint is still `-1`: reuse any cached probe younger than [`LAC_PROBE_TTL`];
    ///    after TTL, scan forward from a cached last `>= 0`, otherwise scan from `-1`.
    /// 4. [`Self::scan_durable_from`] so a stale `-1` cannot hide Receipted entries.
    ///
    /// Failure: meta missing, or a bookie read that is not a confirmed absence.
    pub async fn last_entry_id(&self, ledger_id: u64) -> Result<i64> {
        let writer_lac = self
            .inner
            .writers
            .lock()
            .get(&ledger_id)
            .map(|slot| slot.lac);
        let hint = if let Some(lac) = writer_lac {
            lac
        } else {
            let inner = Arc::clone(&self.inner);
            blocking(move || {
                Ok(inner
                    .metas
                    .as_ref()
                    .get(ledger_id as LedgerId)
                    .map_err(map_err)?
                    .last_entry_id)
            })
            .await?
        };
        if hint >= 0 {
            return Ok(hint);
        }
        if let Some((cached, at)) = self.inner.cached_lac_probe(ledger_id) {
            if at.elapsed() < LAC_PROBE_TTL {
                return Ok(cached);
            }
            if cached >= 0 {
                let scanned = self.scan_durable_from(ledger_id, cached).await?;
                self.inner.remember_lac_probe(ledger_id, scanned);
                return Ok(scanned);
            }
        }
        let scanned = self.scan_durable_from(ledger_id, -1).await?;
        self.inner.remember_lac_probe(ledger_id, scanned);
        if scanned >= 0 {
            tracing::warn!(
                ledger_id,
                scanned,
                "ledger LAC hint was -1 but bookies hold durable entries"
            );
        }
        Ok(scanned)
    }

    /// Purpose: Walk contiguous bookie entries after `known_last` while LAC hint is unknown.
    ///
    /// Steps:
    /// 1. Start at `known_last+1` (`0` when `known_last < 0`).
    /// 2. Read until a confirmed absence or [`LAC_SCAN_CAP`].
    /// 3. Return the last successful entry id, or `known_last` when the next id is absent.
    ///
    /// Failure: a read error that is not [`err_tag::NO_SUCH_ENTRY`] propagates so callers
    /// do not treat an unavailable replica set as an empty ledger.
    async fn scan_durable_from(&self, ledger_id: u64, known_last: i64) -> Result<i64> {
        let mut last = known_last;
        let start = if known_last < 0 {
            0
        } else {
            (known_last as u64).saturating_add(1)
        };
        for eid in start..LAC_SCAN_CAP {
            match self.read(ledger_id, eid).await {
                Ok(_) => last = eid as i64,
                Err(e) if missing_entry(&e) => return Ok(last),
                Err(e) => return Err(e),
            }
        }
        Ok(last)
    }

    /// Rotate ensemble start by at least one bookie.
    ///
    /// Steps: `ens_start.fetch_add(stride.max(1))`.
    pub fn advance_ensemble(&self, stride: usize) {
        self.inner
            .ens_start
            .fetch_add(stride.max(1) as u64, Ordering::Relaxed);
    }

    /// Record cold offload location after verifying the ledger is known.
    ///
    /// Steps:
    /// 1. `last_entry_id(ledger_id)` (fails if meta missing).
    /// 2. Insert into in-process `offload` map (not OM index).
    pub async fn offload_closed(&self, ledger_id: u64, location: String) -> Result<()> {
        let _ = self.last_entry_id(ledger_id).await?;
        self.inner.offload.lock().insert(ledger_id, location);
        Ok(())
    }

    /// Look up a cold offload location from the in-process map.
    ///
    /// Steps: clone `offload.get(ledger_id)` if present.
    pub async fn offload_location(&self, ledger_id: u64) -> Result<Option<String>> {
        Ok(self.inner.offload.lock().get(&ledger_id).cloned())
    }
}

/// True when a bookie read failed because the entry is confirmed absent.
///
/// Steps: match [`Error`] display against [`err_tag::NO_SUCH_ENTRY`].
fn missing_entry(err: &Error) -> bool {
    err.to_string()
        .to_lowercase()
        .contains(err_tag::NO_SUCH_ENTRY)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_entry_matches_client_absence() {
        let err = Error::Other("ledger 939 entry 1 not on this bookie".into());
        assert!(missing_entry(&err));
        let other = Error::Unavailable("dial bookie".into());
        assert!(!missing_entry(&other));
    }
}
