//! Coalesce acks and CasAdvance by time and/or pending count.
//!
//! Wire Ack paths only enqueue in memory; the flusher batches metadata CAS so
//! ack QPS does not become Meta QPS (design/02 §7, design/04: 时间/条数合并).
//! Distinct subscriptions flush concurrently (bounded) to use Meta shard parallelism.

use crate::keys::env as broker_env;
use async_trait::async_trait;
use futures::stream::{self, StreamExt};
use om_metadata::{position_after, LedgerSpan, Position, Store};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Supplies the topic ledger chain so Shared compact can cross CLOSED ledgers.
#[async_trait]
pub trait CursorChainLookup: Send + Sync {
    /// Purpose: ledger id, last entry, and closed flag for compact / trim.
    ///
    /// Steps: resolve the topic Index chain and OL last-entry ids; return empty when
    /// the chain cannot be loaded (compact then stays on the current ledger).
    async fn ledger_spans(&self, tenant: &str, ns: &str, topic: &str) -> Vec<LedgerSpan>;
}

/// Default coalesce interval when `OM_CURSOR_FLUSH_MS` is unset.
const DEFAULT_FLUSH_MS: u64 = 50;
/// Default pending-event threshold when `OM_CURSOR_FLUSH_MAX` is unset.
const DEFAULT_FLUSH_MAX: u64 = 256;
/// Default parallel subscription flushes when `OM_CURSOR_FLUSH_CONCURRENCY` is unset.
const DEFAULT_FLUSH_CONCURRENCY: usize = 16;

/// Tunables for cursor Meta coalesce (from env or defaults).
#[derive(Clone, Copy, Debug)]
pub struct CursorFlushConfig {
    /// Max wait before a flush tick.
    pub interval: Duration,
    /// Flush early once this many enqueue events accumulate since last flush.
    pub max_pending: u64,
    /// Max concurrent Meta CAS across different `(topic, sub)` keys.
    pub concurrency: usize,
}

impl CursorFlushConfig {
    /// Purpose: Load coalesce interval / threshold / concurrency from broker env.
    ///
    /// Steps:
    /// 1. Parse `OM_CURSOR_FLUSH_MS` (default 50); clamp to ≥1ms.
    /// 2. Parse `OM_CURSOR_FLUSH_MAX` (default 256); clamp to ≥1.
    /// 3. Parse `OM_CURSOR_FLUSH_CONCURRENCY` (default 16); clamp to ≥1.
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

/// One subscription's pending work taken out of the coalesce maps for a flush.
struct FlushJob {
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
    /// Keyed by `tenant/ns/topic/sub` → highest pending cumulative position.
    pend_cum: Mutex<HashMap<String, Position>>,
    /// Keyed by `tenant/ns/topic/sub` → pending individual ack positions (deduped).
    pend_ind: Mutex<HashMap<String, HashSet<Position>>>,
    /// Enqueue events since last successful take (drives count-based flush).
    pending_events: AtomicU64,
    /// Meta `cas_flush_acks` failures (conflict or transport).
    cas_conflicts: Arc<AtomicU64>,
    /// Wakes the loop for count-based flush or stop.
    wake: tokio::sync::Notify,
    stopped: AtomicBool,
    /// Optional topic-chain lookup installed after [`crate::Broker`] is wrapped in `Arc`.
    chain: Mutex<Option<Arc<dyn CursorChainLookup>>>,
}

impl CursorFlusher {
    /// Purpose: Construct a flusher with env tunables and spawn the coalesce loop.
    ///
    /// Steps:
    /// 1. Load [`CursorFlushConfig::from_env`].
    /// 2. Allocate empty pending maps and wake notify.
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
            pend_cum: Mutex::new(HashMap::new()),
            pend_ind: Mutex::new(HashMap::new()),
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
    /// Steps: store `lookup` so later [`Self::flush_all`] can pass [`LedgerSpan`]s into
    /// [`Store::cas_flush_acks_on_chain`]. Tests that never call this keep same-ledger compact.
    pub fn set_chain_lookup(&self, lookup: Arc<dyn CursorChainLookup>) {
        *self.chain.lock() = Some(lookup);
    }

    /// Purpose: Keep only the farthest cumulative position for each subscription key.
    ///
    /// Steps:
    /// 1. Build key `tenant/ns/topic/sub`.
    /// 2. Replace pending only when `pos` is after the current one (or insert).
    /// 3. On real change, bump pending-event counter; wake if threshold reached.
    ///
    /// Invariant: coalesce never moves a cursor backwards relative to queued positions.
    /// Hot path: memory only — no Meta I/O.
    pub fn enqueue(&self, tenant: &str, ns: &str, topic: &str, sub: &str, pos: Position) {
        let k = format!("{tenant}/{ns}/{topic}/{sub}");
        let changed = {
            let mut g = self.pend_cum.lock();
            if let Some(cur) = g.get(&k) {
                if position_after(&pos, cur) {
                    g.insert(k, pos);
                    true
                } else {
                    false
                }
            } else {
                g.insert(k, pos);
                true
            }
        };
        if changed {
            self.note_enqueue();
        }
    }

    /// Purpose: Queue an individual ack for batched Meta flush (deduped per position).
    ///
    /// Steps:
    /// 1. Build key `tenant/ns/topic/sub`.
    /// 2. Insert `pos`; if newly inserted, bump counter and maybe wake.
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
        let k = format!("{tenant}/{ns}/{topic}/{sub}");
        let inserted = self.pend_ind.lock().entry(k).or_default().insert(pos);
        if inserted {
            self.note_enqueue();
        }
    }

    /// Purpose: Drop coalesced acks for a subscription that is being deleted.
    ///
    /// Steps:
    /// 1. Build key `tenant/ns/topic/sub`.
    /// 2. Remove that key from both pending cumulative and individual maps.
    ///
    /// Call after [`Self::flush_now`] so a later flush cannot recreate a deleted cursor.
    pub fn drop_pending(&self, tenant: &str, ns: &str, topic: &str, sub: &str) {
        let k = format!("{tenant}/{ns}/{topic}/{sub}");
        self.pend_cum.lock().remove(&k);
        self.pend_ind.lock().remove(&k);
    }

    /// Drop every coalesced ack for one physical topic (topic delete).
    ///
    /// Steps: remove pending keys whose prefix is `tenant/ns/topic/`.
    pub fn drop_pending_topic(&self, tenant: &str, ns: &str, topic: &str) {
        let prefix = format!("{tenant}/{ns}/{topic}/");
        self.pend_cum.lock().retain(|k, _| !k.starts_with(&prefix));
        self.pend_ind.lock().retain(|k, _| !k.starts_with(&prefix));
    }

    /// Pending ack events not yet taken by a flush tick.
    pub fn pending_events(&self) -> u64 {
        self.pending_events.load(Ordering::Relaxed)
    }

    /// Cursor Meta flush failures since process start.
    pub fn cas_conflicts(&self) -> u64 {
        self.cas_conflicts.load(Ordering::Relaxed)
    }

    /// Purpose: Drain pending advances immediately (used before unload during drain).
    ///
    /// Steps: delegate to [`Self::flush_all`] so metadata CAS runs before ownership release.
    pub async fn flush_now(&self) {
        self.flush_all().await;
    }

    /// Purpose: Signal the background loop to exit after a final flush.
    ///
    /// Steps:
    /// 1. Set `stopped`.
    /// 2. Notify waiters so the loop wakes, flushes, and breaks.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
        self.wake.notify_waiters();
    }

    /// Bump enqueue counter and wake early when `max_pending` is reached.
    fn note_enqueue(&self) {
        let n = self.pending_events.fetch_add(1, Ordering::Relaxed) + 1;
        if n >= self.cfg.max_pending {
            self.wake.notify_one();
        }
    }

    /// Purpose: Flush on interval, pending threshold, or stop.
    ///
    /// Steps:
    /// 1. Wait on coalesce timer, early-wake (`max_pending`), or stop.
    /// 2. Call [`Self::flush_all`] (no-op when maps empty).
    /// 3. On stop / `stopped`: final flush and exit.
    async fn loop_run(self: Arc<Self>) {
        let mut tick = tokio::time::interval(self.cfg.interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = self.wake.notified() => {}
            }
            self.flush_all().await;
            if self.stopped.load(Ordering::Relaxed) {
                self.flush_all().await;
                break;
            }
        }
    }

    /// Purpose: Put a failed flush job back so a later tick can persist the same acks.
    ///
    /// Steps:
    /// 1. Re-insert the farthest cumulative position when present.
    /// 2. Re-insert every individual ack position.
    ///
    /// A concurrent enqueue of a newer cumulative wins via [`Self::enqueue`]; individuals are a set union.
    /// Call only after [`Store::cas_flush_acks_on_chain`] returned an error (missing cursor is Ok and must not requeue).
    fn requeue_job(&self, job: FlushJob) {
        if let Some(pos) = job.cumulative {
            self.enqueue(&job.tenant, &job.ns, &job.topic, &job.sub, pos);
        }
        for pos in job.individuals {
            self.enqueue_individual(&job.tenant, &job.ns, &job.topic, &job.sub, pos);
        }
    }

    /// Purpose: Take pending maps and flush subscriptions concurrently (bounded).
    ///
    /// Steps:
    /// 1. If both maps empty, return (skip Meta).
    /// 2. `mem::take` pending; reset event counter; build one [`FlushJob`] per key.
    /// 3. `for_each_concurrent(concurrency)` → [`Store::cas_flush_acks_on_chain`] per job.
    /// 4. On CAS / transport failure, increment `cas_conflicts` and [`Self::requeue_job`]
    ///    so durable marks do not stall until a later client ack.
    async fn flush_all(&self) {
        let cum = std::mem::take(&mut *self.pend_cum.lock());
        let mut ind = std::mem::take(&mut *self.pend_ind.lock());
        if cum.is_empty() && ind.is_empty() {
            return;
        }
        self.pending_events.store(0, Ordering::Relaxed);

        let mut keys: HashSet<String> = cum.keys().cloned().collect();
        keys.extend(ind.keys().cloned());

        let mut jobs = Vec::with_capacity(keys.len());
        for k in keys {
            let Some((tenant, ns, topic, sub)) = split_key(&k) else {
                continue;
            };
            jobs.push(FlushJob {
                tenant: tenant.to_string(),
                ns: ns.to_string(),
                topic: topic.to_string(),
                sub: sub.to_string(),
                cumulative: cum.get(&k).cloned(),
                individuals: ind.remove(&k).unwrap_or_default(),
            });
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
                        tenant: job.tenant.clone(),
                        ns: job.ns.clone(),
                        topic: job.topic.clone(),
                        sub: job.sub.clone(),
                        cumulative: job.cumulative.clone(),
                        individuals: job.individuals.clone(),
                    };
                    if meta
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
                        .is_err()
                    {
                        cas_conflicts.fetch_add(1, Ordering::Relaxed);
                        flusher.requeue_job(retry);
                    }
                }
            })
            .await;
    }
}

fn split_key(k: &str) -> Option<(&str, &str, &str, &str)> {
    let mut parts = k.splitn(4, '/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(t), Some(n), Some(topic), Some(sub)) => Some((t, n, topic, sub)),
        _ => None,
    }
}
