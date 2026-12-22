//! Coalesce acks in memory and persist each subscription cursor on a per-sub interval.
//!
//! Wire Ack paths only enqueue in memory. Meta CAS is rate-limited per `(topic, sub)`
//! so 20k subscriptions in total do not turn ack QPS into Meta QPS (design/02 §7, design/04).
//! Distinct due subscriptions flush concurrently (bounded) to use Meta shard parallelism.

use crate::keys::env as broker_env;
use async_trait::async_trait;
use futures::stream::{self, StreamExt};
use om_metadata::{position_after, LedgerSpan, Position, Store};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Supplies the topic ledger chain so Shared compact can cross CLOSED ledgers.
#[async_trait]
pub trait CursorChainLookup: Send + Sync {
    /// Purpose: ledger id, last entry, and closed flag for compact / trim.
    ///
    /// Steps: resolve the topic Index chain and OL last-entry ids; return empty when
    /// the chain cannot be loaded (compact then stays on the current ledger).
    async fn ledger_spans(&self, tenant: &str, ns: &str, topic: &str) -> Vec<LedgerSpan>;
}

/// Default per-subscription persist interval when `OM_CURSOR_FLUSH_MS` is unset.
const DEFAULT_FLUSH_MS: u64 = 1000;
/// Default max subscriptions persisted in one scan when `OM_CURSOR_FLUSH_MAX` is unset.
const DEFAULT_FLUSH_MAX: u64 = 1024;
/// Default parallel subscription flushes when `OM_CURSOR_FLUSH_CONCURRENCY` is unset.
const DEFAULT_FLUSH_CONCURRENCY: usize = 64;
/// Background scan period; due checks still honor the per-sub persist interval.
const SCAN_TICK_MS: u64 = 50;
/// Polls while [`CursorFlusher::flush_now`] waits for in-flight CAS to finish.
const FLUSH_NOW_POLLS: usize = 200;
/// Wait between [`CursorFlusher::flush_now`] polls, in milliseconds.
const FLUSH_NOW_WAIT_MS: u64 = 5;

/// Tunables for cursor Meta persist (from env or defaults).
#[derive(Clone, Copy, Debug)]
pub struct CursorFlushConfig {
    /// Minimum time between durable writes of the same `(topic, sub)`.
    pub interval: Duration,
    /// Max dirty subscriptions persisted in one scan tick.
    pub max_pending: u64,
    /// Max concurrent Meta CAS across different `(topic, sub)` keys.
    pub concurrency: usize,
}

impl CursorFlushConfig {
    /// Purpose: Load persist interval / scan budget / concurrency from broker env.
    ///
    /// Steps:
    /// 1. Parse `OM_CURSOR_FLUSH_MS` (default 1000); clamp to ≥1ms. This is the per-sub interval.
    /// 2. Parse `OM_CURSOR_FLUSH_MAX` (default 1024); clamp to ≥1. This is the per-scan sub budget.
    /// 3. Parse `OM_CURSOR_FLUSH_CONCURRENCY` (default 64); clamp to ≥1.
    pub fn from_env() -> Self {
        let ms = std::env::var(broker_env::CURSOR_FLUSH_MS)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(DEFAULT_FLUSH_MS)
            .max(1);
        let max_pending = std::env::var(broker_env::CURSOR_FLUSH_MAX)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(DEFAULT_FLUSH_MAX)
            .max(1);
        let concurrency = std::env::var(broker_env::CURSOR_FLUSH_CONCURRENCY)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(DEFAULT_FLUSH_CONCURRENCY)
            .max(1);
        Self {
            interval: Duration::from_millis(ms),
            max_pending,
            concurrency,
        }
    }
}

impl Default for CursorFlushConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_millis(DEFAULT_FLUSH_MS),
            max_pending: DEFAULT_FLUSH_MAX,
            concurrency: DEFAULT_FLUSH_CONCURRENCY,
        }
    }
}

/// In-memory coalesce state for one `(topic, sub)`.
struct SubPending {
    cumulative: Option<Position>,
    individuals: HashSet<Position>,
    /// When the current dirty window started; `None` when nothing is waiting to persist.
    dirty_since: Option<Instant>,
    /// Last successful durable write; `None` until the first persist.
    last_persist: Option<Instant>,
    /// True while a CAS for this key is outstanding.
    in_flight: bool,
}

impl SubPending {
    fn new() -> Self {
        Self {
            cumulative: None,
            individuals: HashSet::new(),
            dirty_since: None,
            last_persist: None,
            in_flight: false,
        }
    }

    fn is_dirty(&self) -> bool {
        self.cumulative.is_some() || !self.individuals.is_empty()
    }
}

/// One subscription's pending work taken out of the coalesce map for a flush.
struct FlushJob {
    key: String,
    tenant: String,
    ns: String,
    topic: String,
    sub: String,
    cumulative: Option<Position>,
    individuals: HashSet<Position>,
}

/// Background coalescer for subscription cursor advances.
pub struct CursorFlusher {
    meta: Arc<Store>,
    cfg: CursorFlushConfig,
    /// Keyed by `tenant/ns/topic/sub`.
    pending: Mutex<HashMap<String, SubPending>>,
    /// Dirty subscription count (drives the admin `cursor_pending` gauge).
    pending_events: AtomicU64,
    /// Meta `cas_flush_acks` failures (conflict or transport).
    cas_conflicts: Arc<AtomicU64>,
    /// Wakes the loop on stop.
    wake: tokio::sync::Notify,
    stopped: AtomicBool,
    /// Optional topic-chain lookup installed after [`crate::Broker`] is wrapped in `Arc`.
    chain: Mutex<Option<Arc<dyn CursorChainLookup>>>,
}

impl CursorFlusher {
    /// Purpose: Construct a flusher with env tunables and spawn the persist loop.
    ///
    /// Steps:
    /// 1. Load [`CursorFlushConfig::from_env`].
    /// 2. Allocate an empty pending map and wake notify.
    /// 3. Spawn [`Self::loop_run`] on Tokio; return the shared `Arc`.
    pub fn new(meta: Arc<Store>) -> Arc<Self> {
        Self::with_config(meta, CursorFlushConfig::from_env())
    }

    /// Purpose: Construct with an explicit config (tests / custom wiring).
    ///
    /// Steps: same as [`Self::new`] but skip env parse.
    pub fn with_config(meta: Arc<Store>, cfg: CursorFlushConfig) -> Arc<Self> {
        let f = Arc::new(Self {
            meta,
            cfg,
            pending: Mutex::new(HashMap::new()),
            pending_events: AtomicU64::new(0),
            cas_conflicts: Arc::new(AtomicU64::new(0)),
            wake: tokio::sync::Notify::new(),
            stopped: AtomicBool::new(false),
            chain: Mutex::new(None),
        });
        let f2 = Arc::clone(&f);
        tokio::spawn(async move { f2.loop_run().await });
        f
    }

    /// Purpose: Install the broker chain lookup used during flush compact.
    ///
    /// Steps: store `lookup` so later [`Self::flush_due`] can pass [`LedgerSpan`]s into
    /// [`Store::cas_flush_acks_on_chain`]. Tests that never call this keep same-ledger compact.
    pub fn set_chain_lookup(&self, lookup: Arc<dyn CursorChainLookup>) {
        *self.chain.lock() = Some(lookup);
    }

    /// Purpose: Keep only the farthest cumulative position for each subscription key.
    ///
    /// Steps:
    /// 1. Build key `tenant/ns/topic/sub`.
    /// 2. Replace pending only when `pos` is after the current one (or insert).
    /// 3. Mark the subscription dirty so a later scan can persist it.
    ///
    /// Invariant: coalesce never moves a cursor backwards relative to queued positions.
    /// Hot path: memory only — no Meta I/O.
    pub fn enqueue(&self, tenant: &str, ns: &str, topic: &str, sub: &str, pos: Position) {
        let k = sub_key(tenant, ns, topic, sub);
        let mut g = self.pending.lock();
        let st = g.entry(k).or_insert_with(SubPending::new);
        let changed = match &st.cumulative {
            Some(cur) if !position_after(&pos, cur) => false,
            _ => {
                st.cumulative = Some(pos);
                true
            }
        };
        if changed {
            mark_dirty(st);
            self.refresh_pending_count(&g);
        }
    }

    /// Purpose: Queue an individual ack for batched Meta flush (deduped per position).
    ///
    /// Steps:
    /// 1. Build key `tenant/ns/topic/sub`.
    /// 2. Insert `pos`; if newly inserted, mark the subscription dirty.
    ///
    /// Hot path: memory only — no Meta I/O. Dispatcher pending clear stays separate.
    pub fn enqueue_individual(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        pos: Position,
    ) {
        let k = sub_key(tenant, ns, topic, sub);
        let mut g = self.pending.lock();
        let st = g.entry(k).or_insert_with(SubPending::new);
        if st.individuals.insert(pos) {
            mark_dirty(st);
            self.refresh_pending_count(&g);
        }
    }

    /// Purpose: Drop coalesced acks for a subscription that is being deleted.
    ///
    /// Steps: remove that key from the pending map.
    ///
    /// Call after [`Self::flush_now`] so a later flush cannot recreate a deleted cursor.
    pub fn drop_pending(&self, tenant: &str, ns: &str, topic: &str, sub: &str) {
        let k = sub_key(tenant, ns, topic, sub);
        let mut g = self.pending.lock();
        g.remove(&k);
        self.refresh_pending_count(&g);
    }

    /// Drop every coalesced ack for one physical topic (topic delete).
    ///
    /// Steps: remove pending keys whose prefix is `tenant/ns/topic/`.
    pub fn drop_pending_topic(&self, tenant: &str, ns: &str, topic: &str) {
        let prefix = format!("{tenant}/{ns}/{topic}/");
        let mut g = self.pending.lock();
        g.retain(|k, _| !k.starts_with(&prefix));
        self.refresh_pending_count(&g);
    }

    /// Dirty subscriptions not yet persisted.
    pub fn pending_events(&self) -> u64 {
        self.pending_events.load(Ordering::Relaxed)
    }

    /// Cursor Meta flush failures since process start.
    pub fn cas_conflicts(&self) -> u64 {
        self.cas_conflicts.load(Ordering::Relaxed)
    }

    /// Purpose: Drain every pending advance immediately (used before unload during drain).
    ///
    /// Steps:
    /// 1. Persist all dirty subscriptions, ignoring the per-sub interval.
    /// 2. Repeat while a concurrent enqueue or in-flight CAS left work behind.
    ///
    /// Unload / trim / stop must not wait for the 1s persist window.
    pub async fn flush_now(&self) {
        for _ in 0..FLUSH_NOW_POLLS {
            self.flush_due(true).await;
            let idle = {
                let g = self.pending.lock();
                g.values().all(|st| !st.is_dirty() && !st.in_flight)
            };
            if idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(FLUSH_NOW_WAIT_MS)).await;
        }
        self.flush_due(true).await;
    }

    /// Purpose: Signal the background loop to exit after a final flush.
    ///
    /// Steps:
    /// 1. Set `stopped`.
    /// 2. Notify waiters so the loop wakes, force-flushes, and breaks.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
        self.wake.notify_waiters();
    }

    /// Purpose: Scan dirty subscriptions and persist those whose interval has elapsed.
    ///
    /// Steps:
    /// 1. Wait on the scan tick or stop.
    /// 2. Call [`Self::flush_due`] (`force=false`) so only due keys write Meta.
    /// 3. On stop: [`Self::flush_now`] and exit.
    async fn loop_run(self: Arc<Self>) {
        let scan = Duration::from_millis(SCAN_TICK_MS).min(self.cfg.interval);
        let mut tick = tokio::time::interval(scan.max(Duration::from_millis(1)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = self.wake.notified() => {}
            }
            if self.stopped.load(Ordering::Relaxed) {
                self.flush_now().await;
                break;
            }
            self.flush_due(false).await;
        }
    }

    /// Purpose: Put a failed flush job back so a later tick can persist the same acks.
    ///
    /// Steps:
    /// 1. Re-insert the farthest cumulative position when present.
    /// 2. Re-insert every individual ack position.
    /// 3. Clear `in_flight` and keep the subscription dirty.
    ///
    /// A concurrent enqueue of a newer cumulative wins via [`Self::enqueue`].
    /// Call only after [`Store::cas_flush_acks_on_chain`] returned an error (missing cursor is Ok and must not requeue).
    fn requeue_job(&self, job: FlushJob) {
        let mut g = self.pending.lock();
        let st = g.entry(job.key).or_insert_with(SubPending::new);
        if let Some(pos) = job.cumulative {
            match &st.cumulative {
                Some(cur) if !position_after(&pos, cur) => {}
                _ => st.cumulative = Some(pos),
            }
        }
        st.individuals.extend(job.individuals);
        st.in_flight = false;
        mark_dirty(st);
        self.refresh_pending_count(&g);
    }

    /// Purpose: Persist due (or all, when `force`) dirty subscriptions concurrently.
    ///
    /// Steps:
    /// 1. Select dirty, not-in-flight keys that are due, up to [`CursorFlushConfig::max_pending`]
    ///    unless `force` is set.
    /// 2. Take each selected key's pending acks and mark it in-flight.
    /// 3. `for_each_concurrent(concurrency)` → [`Store::cas_flush_acks_on_chain`] per job.
    /// 4. On success, record `last_persist`; on CAS / transport failure, increment
    ///    `cas_conflicts` and [`Self::requeue_job`].
    async fn flush_due(&self, force: bool) {
        let jobs = self.take_due_jobs(force);
        if jobs.is_empty() {
            return;
        }
        let meta = Arc::clone(&self.meta);
        let cas_conflicts = Arc::clone(&self.cas_conflicts);
        let concurrency = self.cfg.concurrency;
        let chain_lookup = self.chain.lock().clone();
        let flusher = self;
        stream::iter(jobs)
            .for_each_concurrent(concurrency, |job| {
                let meta = Arc::clone(&meta);
                let cas_conflicts = Arc::clone(&cas_conflicts);
                let chain_lookup = chain_lookup.clone();
                async move {
                    let spans = if let Some(lookup) = chain_lookup {
                        lookup.ledger_spans(&job.tenant, &job.ns, &job.topic).await
                    } else {
                        Vec::new()
                    };
                    let retry = FlushJob {
                        key: job.key.clone(),
                        tenant: job.tenant.clone(),
                        ns: job.ns.clone(),
                        topic: job.topic.clone(),
                        sub: job.sub.clone(),
                        cumulative: job.cumulative.clone(),
                        individuals: job.individuals.clone(),
                    };
                    match meta
                        .cas_flush_acks_on_chain(
                            &job.tenant,
                            &job.ns,
                            &job.topic,
                            &job.sub,
                            job.cumulative,
                            job.individuals,
                            &spans,
                        )
                        .await
                    {
                        Ok(()) => flusher.finish_job(&job.key),
                        Err(_) => {
                            cas_conflicts.fetch_add(1, Ordering::Relaxed);
                            flusher.requeue_job(retry);
                        }
                    }
                }
            })
            .await;
    }

    /// Purpose: Snapshot due dirty keys and take their pending acks.
    ///
    /// Steps:
    /// 1. Under lock, collect keys that are dirty, not in-flight, and (`force` or persist-due).
    /// 2. Cap the batch at `max_pending` unless `force`.
    /// 3. Move cumulative / individual acks into [`FlushJob`]s and set `in_flight`.
    fn take_due_jobs(&self, force: bool) -> Vec<FlushJob> {
        let now = Instant::now();
        let mut g = self.pending.lock();
        let mut keys: Vec<(String, Instant)> = g
            .iter()
            .filter(|(k, st)| {
                st.is_dirty()
                    && !st.in_flight
                    && (force || persist_due(k, st, now, self.cfg.interval))
            })
            .map(|(k, st)| (k.clone(), st.dirty_since.unwrap_or(now)))
            .collect();
        keys.sort_by_key(|(_, since)| *since);
        if !force {
            keys.truncate(self.cfg.max_pending as usize);
        }
        let keys: Vec<String> = keys.into_iter().map(|(k, _)| k).collect();
        let mut jobs = Vec::with_capacity(keys.len());
        for k in keys {
            let Some((tenant, ns, topic, sub)) = split_key(&k) else {
                continue;
            };
            let Some(st) = g.get_mut(&k) else {
                continue;
            };
            let job = FlushJob {
                key: k.clone(),
                tenant: tenant.to_string(),
                ns: ns.to_string(),
                topic: topic.to_string(),
                sub: sub.to_string(),
                cumulative: st.cumulative.take(),
                individuals: std::mem::take(&mut st.individuals),
            };
            st.in_flight = true;
            jobs.push(job);
        }
        self.refresh_pending_count(&g);
        jobs
    }

    /// Purpose: Mark a successful persist and keep later acks dirty.
    ///
    /// Steps:
    /// 1. Clear `in_flight` and set `last_persist` to now.
    /// 2. If acks arrived during the CAS, keep `dirty_since`; otherwise clear it.
    fn finish_job(&self, key: &str) {
        let mut g = self.pending.lock();
        if let Some(st) = g.get_mut(key) {
            st.in_flight = false;
            st.last_persist = Some(Instant::now());
            if st.is_dirty() {
                if st.dirty_since.is_none() {
                    st.dirty_since = Some(Instant::now());
                }
            } else {
                st.dirty_since = None;
            }
        }
        self.refresh_pending_count(&g);
    }

    fn refresh_pending_count(&self, pending: &HashMap<String, SubPending>) {
        let n = pending
            .values()
            .filter(|st| st.is_dirty() || st.in_flight)
            .count() as u64;
        self.pending_events.store(n, Ordering::Relaxed);
    }
}

/// Purpose: Record the start of a dirty window when a subscription first needs persist.
fn mark_dirty(st: &mut SubPending) {
    if st.dirty_since.is_none() {
        st.dirty_since = Some(Instant::now());
    }
}

/// Purpose: True when this subscription may write CursorStore.
///
/// Steps:
/// 1. After a persist, wait a full [`CursorFlushConfig::interval`].
/// 2. Before the first persist, wait a hash-staggered fraction of the interval so
///    20k subscriptions in total do not CAS in the same scan.
fn persist_due(key: &str, st: &SubPending, now: Instant, interval: Duration) -> bool {
    if let Some(last) = st.last_persist {
        return now.duration_since(last) >= interval;
    }
    let Some(since) = st.dirty_since else {
        return false;
    };
    now.duration_since(since) >= first_persist_delay(key, interval)
}

/// Spread the first persist of `key` across `[0, interval]`.
fn first_persist_delay(key: &str, interval: Duration) -> Duration {
    let span = interval.as_millis().max(1) as u64;
    Duration::from_millis(fnv1a64(key.as_bytes()) % span)
}

fn fnv1a64(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in data {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

fn sub_key(tenant: &str, ns: &str, topic: &str, sub: &str) -> String {
    format!("{tenant}/{ns}/{topic}/{sub}")
}

fn split_key(k: &str) -> Option<(&str, &str, &str, &str)> {
    let mut parts = k.splitn(4, '/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(t), Some(n), Some(topic), Some(sub)) => Some((t, n, topic, sub)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use om_metadata::Store;

    fn test_cfg(interval_ms: u64) -> CursorFlushConfig {
        CursorFlushConfig {
            interval: Duration::from_millis(interval_ms),
            max_pending: 1024,
            concurrency: 8,
        }
    }

    async fn seed(meta: &Store, sub: &str) {
        meta.ensure_cursor(
            "public",
            "default",
            "flush-t",
            sub,
            Position {
                ledger_id: 1,
                entry_id: -1,
            },
        )
        .await
        .unwrap();
    }

    async fn mark_entry(meta: &Store, sub: &str) -> i64 {
        meta.get_cursor("public", "default", "flush-t", sub)
            .await
            .unwrap()
            .value
            .mark_delete
            .entry_id
    }

    /// Pick a subscription whose first persist is delayed by at least `min_ms`.
    fn delayed_sub(interval_ms: u64, min_ms: u64) -> String {
        let interval = Duration::from_millis(interval_ms);
        for i in 0..10_000 {
            let sub = format!("s{i}");
            let key = sub_key("public", "default", "flush-t", &sub);
            if first_persist_delay(&key, interval) >= Duration::from_millis(min_ms) {
                return sub;
            }
        }
        panic!("no subscription with first persist delay >= {min_ms}ms");
    }

    #[tokio::test]
    async fn persist_waits_for_per_sub_interval() {
        let meta = Arc::new(Store::with_memory());
        let sub = delayed_sub(250, 80);
        seed(&meta, &sub).await;
        let f = CursorFlusher::with_config(Arc::clone(&meta), test_cfg(250));
        f.enqueue(
            "public",
            "default",
            "flush-t",
            &sub,
            Position {
                ledger_id: 1,
                entry_id: 3,
            },
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(mark_entry(&meta, &sub).await, -1);
        f.flush_now().await;
        assert_eq!(mark_entry(&meta, &sub).await, 3);
        f.stop();
    }

    #[tokio::test]
    async fn background_persist_after_interval() {
        let meta = Arc::new(Store::with_memory());
        seed(&meta, "s").await;
        let f = CursorFlusher::with_config(Arc::clone(&meta), test_cfg(80));
        f.enqueue(
            "public",
            "default",
            "flush-t",
            "s",
            Position {
                ledger_id: 1,
                entry_id: 2,
            },
        );
        let start = Instant::now();
        loop {
            if mark_entry(&meta, "s").await == 2 {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_millis(800),
                "cursor did not persist after the per-sub interval"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        f.stop();
    }

    #[tokio::test]
    async fn hot_acks_do_not_persist_on_every_enqueue() {
        let meta = Arc::new(Store::with_memory());
        let sub = delayed_sub(400, 120);
        seed(&meta, &sub).await;
        let f = CursorFlusher::with_config(Arc::clone(&meta), test_cfg(400));
        for i in 0..50 {
            f.enqueue(
                "public",
                "default",
                "flush-t",
                &sub,
                Position {
                    ledger_id: 1,
                    entry_id: i,
                },
            );
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(mark_entry(&meta, &sub).await, -1);
        f.flush_now().await;
        assert_eq!(mark_entry(&meta, &sub).await, 49);
        f.stop();
    }
}
