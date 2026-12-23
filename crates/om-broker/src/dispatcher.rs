//! Exclusive / Failover / Shared / Key_Shared dispatch (Pulsar-aligned).
//!
//! **One [`Dispatcher`] = one subscription** on a topic's [`ManagedLedger`].
//! A topic may host many subscriptions; each has its own dispatcher + cursor.
//!
//! Wire `consumerId` is connection-scoped (Pulsar-style). The dispatcher indexes
//! consumers by [`Arc`] identity so two connections may reuse the same wire id.

use crate::cursor_flush::CursorFlusher;
use crate::keys::{env as broker_env, fail};
use crate::managed::ManagedLedger;
use crate::metrics::BrokerMetrics;
use crate::quota::Limiter;
use futures::future::join_all;
use om_metadata::{Position, Store};
use om_wire::{
    modes, unpack_stored_entry, MessageHeader, ENTRY_BATCH_HEADER_MAGIC, ENTRY_BATCH_MAGIC,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Default prefetched ledger entries per dispatcher when `OM_DISPATCH_PREFETCH` is unset.
const DEFAULT_DISPATCH_PREFETCH: usize = 32;

fn dispatch_prefetch_depth() -> usize {
    std::env::var(broker_env::DISPATCH_PREFETCH)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_DISPATCH_PREFETCH)
}

/// Next `(ledger_id, entry_id)` to fetch after `fetch` / `started`.
fn next_fetch_ids(fetch: &Position, started: bool, ids: &[u64]) -> Option<(u64, u64)> {
    if ids.is_empty() {
        return None;
    }
    if !started {
        return Some((ids[0], 0));
    }
    if fetch.entry_id < 0 {
        // Chain order, not numeric id: a trimmed mark must resume at the new head.
        if ids.iter().any(|id| *id == fetch.ledger_id) {
            return Some((fetch.ledger_id, 0));
        }
        return Some((ids[0], 0));
    }
    Some((fetch.ledger_id, (fetch.entry_id + 1) as u64))
}

/// One message handed to a consumer's delivery channel (wire `Message` payload).
///
/// For packed ledger entries (`OMB1` / `OMB2`), the dispatcher expands to N [`Delivered`]
/// values sharing `(ledger_id, entry_id)` with distinct [`Self::batch_index`].
#[derive(Clone)]
pub struct Delivered {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub payload: bytes::Bytes,
    /// Durable message header (partitionKey / orderingKey / properties).
    pub header: MessageHeader,
    /// How many times this entry has been redelivered (Nack / timeout). Client DLQ reads this count.
    pub redelivery: u32,
    /// Index within a packed entry (`0..N-1`); `None` for legacy single-message entries.
    pub batch_index: Option<u32>,
}

/// True when `payload` starts with a packed-batch ledger magic (`OMB1` / `OMB2`).
fn is_packed_entry(payload: &[u8]) -> bool {
    if payload.len() < 4 {
        return false;
    }
    let magic = u32::from_be_bytes(payload[0..4].try_into().unwrap());
    magic == ENTRY_BATCH_MAGIC || magic == ENTRY_BATCH_HEADER_MAGIC
}

/// Decode a ledger payload into one or more single-message [`Delivered`] values.
///
/// Steps: [`unpack_stored_entry`]; packed N≥2 (or packed magic) get `batch_index`;
/// a single headed/raw message keeps `batch_index` unset.
pub(crate) fn expand_stored_delivered(
    ledger_id: u64,
    entry_id: u64,
    payload: &[u8],
    redelivery: u32,
) -> om_wire::Result<Vec<Delivered>> {
    let msgs = unpack_stored_entry(payload)?;
    let packed = is_packed_entry(payload) || msgs.len() > 1;
    Ok(msgs
        .into_iter()
        .enumerate()
        .map(|(i, m)| Delivered {
            ledger_id,
            entry_id,
            payload: m.payload,
            header: m.header,
            redelivery,
            batch_index: if packed { Some(i as u32) } else { None },
        })
        .collect())
}

/// Default unacked ack timeout for every subscribe mode (design 18); `0` via env disables.
pub const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// Read `OM_ACK_TIMEOUT_MS` (milliseconds). Missing → [`DEFAULT_ACK_TIMEOUT`]; `0` → disabled.
pub(crate) fn ack_timeout_from_env() -> Option<Duration> {
    match std::env::var(broker_env::ACK_TIMEOUT_MS) {
        Ok(v) => match v.parse::<u64>() {
            Ok(0) => None,
            Ok(ms) => Some(Duration::from_millis(ms)),
            Err(_) => Some(DEFAULT_ACK_TIMEOUT),
        },
        Err(_) => Some(DEFAULT_ACK_TIMEOUT),
    }
}

/// Per-consumer flow/cursor state held under a mutex inside the dispatcher.
pub struct ConsumerState {
    /// Wire id (unique within the owning TCP connection only).
    pub id: u64,
    pub sub: String,
    /// Remaining flow permits; dispatch stops when all consumers are at zero.
    pub permits: i32,
    pub tx: mpsc::Sender<Delivered>,
    /// Last delivered position for Exclusive/Failover (or Shared cursor head).
    pub read: Position,
    pub mode: String,
    /// False until the first successful delivery sets the read cursor.
    pub started: bool,
    /// Lower wins in Failover active selection.
    pub priority: i32,
    /// Inclusive hash ranges for Key_Shared sticky assignment.
    pub key_ranges: Vec<(u32, u32)>,
}

/// Dispatcher runtime: ordered consumer Arcs for selection (not keyed by wire id).
struct DispState {
    /// Fixed at construction (subscription type); not changed by later consumers.
    mode: String,
    /// Subscribe order; `active` / `rr` index into this list.
    cons: Vec<Arc<Mutex<ConsumerState>>>,
    /// Index of the active Failover/Exclusive consumer; `-1` when none.
    active: i32,
    /// Round-robin cursor for Shared mode.
    rr: usize,
    /// Unacked individual entries for Shared / Key_Shared → delivery instant (ackTimeout).
    pending: HashMap<(u64, u64), Instant>,
    /// Authoritative redelivery count per `(ledger, entry)` until ack (design 18 §5.1).
    redelivery_counts: HashMap<(u64, u64), u32>,
    /// In-memory cumulative mark for Exclusive / Failover (may lead durable CursorStore).
    mark_delete: Position,
    /// When the current Exclusive / Failover unacked window started; `None` if fully acked.
    ordered_unacked_since: Option<Instant>,
    /// After an ordered timeout rewind, bump `redelivery` for entries through this position.
    ordered_redeliver_until: Option<Position>,
    /// Last delivered position; next ledger dispatch is after this.
    read_head: Position,
    read_started: bool,
    /// Last ledger position successfully read into [`Self::prefetch`] (may lead `read_head`).
    fetch_head: Position,
    fetch_started: bool,
    /// Prefetched ledger entries not yet handed to a consumer (FIFO).
    prefetch: std::collections::VecDeque<Delivered>,
    /// Nack / ackTimeout redelivery queue (front first).
    redelivery: std::collections::VecDeque<Delivered>,
    /// Remaining sub-messages from a packed entry already advanced past `read_head`.
    batch_tail: std::collections::VecDeque<Delivered>,
}

/// Where a [`Delivered`] came from inside [`Dispatcher::dispatch_one`].
enum DispatchSrc {
    Redelivery,
    BatchTail,
    Ledger,
}

impl DispState {
    fn is_empty(&self) -> bool {
        self.cons.is_empty()
    }

    fn len(&self) -> usize {
        self.cons.len()
    }

    fn get_at(&self, idx: usize) -> Option<Arc<Mutex<ConsumerState>>> {
        self.cons.get(idx).cloned()
    }

    /// Put an undelivered message back on the right queue.
    ///
    /// Steps:
    /// 1. Redelivery / batch_tail → push_front onto that queue.
    /// 2. Ledger-sourced: push onto redelivery, then move any sibling `batch_tail`
    ///    items for the same `(ledger, entry)` onto redelivery (preserve pack order).
    fn requeue_undelivered(&mut self, src: DispatchSrc, d: Delivered) {
        match src {
            DispatchSrc::Redelivery => self.redelivery.push_front(d),
            DispatchSrc::BatchTail => self.batch_tail.push_front(d),
            DispatchSrc::Ledger => {
                let lid = d.ledger_id;
                let eid = d.entry_id;
                self.redelivery.push_front(d);
                while let Some(t) = self.batch_tail.pop_front() {
                    if t.ledger_id == lid && t.entry_id == eid {
                        self.redelivery.push_back(t);
                    } else {
                        self.batch_tail.push_front(t);
                        break;
                    }
                }
            }
        }
    }

    fn active_consumer(&self) -> Option<Arc<Mutex<ConsumerState>>> {
        if self.active < 0 {
            return None;
        }
        self.get_at(self.active as usize)
    }

    fn insert(&mut self, c: Arc<Mutex<ConsumerState>>) {
        self.cons.push(c);
    }

    fn set_only(&mut self, c: Arc<Mutex<ConsumerState>>) {
        self.cons.clear();
        self.cons.push(c);
    }

    /// Remove by Arc pointer equality (connection-scoped detach).
    fn remove_arc(&mut self, c: &Arc<Mutex<ConsumerState>>) {
        self.cons.retain(|x| !Arc::ptr_eq(x, c));
        if !self.cons.is_empty() {
            self.rr %= self.cons.len();
        }
    }

    fn values(&self) -> impl Iterator<Item = &Arc<Mutex<ConsumerState>>> {
        self.cons.iter()
    }
}

/// Background reader that fans managed-ledger entries out to subscribed consumers.
///
/// Durable cursor writes go through [`crate::cursor_flush::CursorFlusher`], not this type.
pub struct Dispatcher {
    ml: Arc<ManagedLedger>,
    state: Mutex<DispState>,
    notify: tokio::sync::Notify,
    stopped: std::sync::atomic::AtomicBool,
    /// When set, unacked deliveries older than this are redelivered (design 18 ackTimeout).
    ack_timeout: Option<Duration>,
    /// Max ledger entries held in the prefetch queue (pipeline depth).
    prefetch_depth: usize,
    metrics: Arc<BrokerMetrics>,
    /// Namespace TTL / ack flush binding; unset in unit tests.
    ttl: Mutex<Option<TtlBind>>,
}

/// Cursor flush + quota + Meta used to force-ack expired messages.
#[derive(Clone)]
struct TtlBind {
    tenant: String,
    ns: String,
    topic: String,
    sub: String,
    flush: Arc<CursorFlusher>,
    quota: Arc<Limiter>,
    meta: Arc<Store>,
}

impl Dispatcher {
    /// Purpose: Construct a per-subscription dispatcher and spawn its background loop.
    ///
    /// Steps:
    /// 1. Default empty `mode` to `"Exclusive"`; mode is fixed for this subscription.
    /// 2. Initialize empty consumer list, `active=0`, Shared round-robin at 0, empty pending/redelivery.
    /// 3. Read head and ordered `mark_delete` start unset until [`Self::seed_read_head`].
    /// 4. Store `ack_timeout` (`None` disables unacked redelivery).
    /// 5. Spawn [`Self::loop_run`] on a Tokio task and return the shared `Arc`.
    pub fn new(
        ml: Arc<ManagedLedger>,
        mode: &str,
        metrics: Arc<BrokerMetrics>,
        ack_timeout: Option<Duration>,
    ) -> Arc<Self> {
        let empty = Position {
            ledger_id: 0,
            entry_id: -1,
        };
        let d = Arc::new(Self {
            ml,
            metrics,
            state: Mutex::new(DispState {
                mode: if mode.is_empty() {
                    modes::EXCLUSIVE.into()
                } else {
                    mode.into()
                },
                cons: vec![],
                active: 0,
                rr: 0,
                pending: HashMap::new(),
                redelivery_counts: HashMap::new(),
                mark_delete: empty.clone(),
                ordered_unacked_since: None,
                ordered_redeliver_until: None,
                read_head: empty.clone(),
                read_started: false,
                fetch_head: empty,
                fetch_started: false,
                prefetch: std::collections::VecDeque::new(),
                redelivery: std::collections::VecDeque::new(),
                batch_tail: std::collections::VecDeque::new(),
            }),
            notify: tokio::sync::Notify::new(),
            stopped: std::sync::atomic::AtomicBool::new(false),
            ack_timeout,
            prefetch_depth: dispatch_prefetch_depth(),
            ttl: Mutex::new(None),
        });
        let d2 = Arc::clone(&d);
        tokio::spawn(async move { d2.loop_run().await });
        d
    }

    /// Purpose: Bind namespace TTL force-ack to this subscription's flusher and quota.
    ///
    /// Steps: store topic identity plus shared flush / quota / Meta handles so
    /// [`Self::skip_expired`] can advance the durable mark without delivering.
    pub fn bind_ttl(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        flush: Arc<CursorFlusher>,
        quota: Arc<Limiter>,
        meta: Arc<Store>,
    ) {
        *self.ttl.lock() = Some(TtlBind {
            tenant: tenant.into(),
            ns: ns.into(),
            topic: topic.into(),
            sub: sub.into(),
            flush,
            quota,
            meta,
        });
    }

    /// Subscription dispatch mode fixed at construction.
    pub fn mode(&self) -> String {
        self.state.lock().mode.clone()
    }

    /// Shared/Key_Shared unacked pending entries waiting for Ack.
    pub fn pending_len(&self) -> usize {
        self.state.lock().pending.len()
    }

    /// Prefetched ledger entries not yet handed to a consumer.
    pub fn prefetch_len(&self) -> usize {
        self.state.lock().prefetch.len()
    }

    /// Purpose: Seed the read head from CursorStore `markDelete` (Subscribe path).
    ///
    /// Steps:
    /// 1. Under lock, set `read_head` / `fetch_head` / ordered `mark_delete` to `mark`
    ///    and both started flags so the next entry is strictly after `mark`.
    /// 2. Clear ordered unacked timers and any stale prefetch / rewind window.
    /// 3. Wake the loop.
    ///
    /// Call once when the subscription runtime is created / restored.
    pub fn seed_read_head(&self, mark: Position) {
        let mut st = self.state.lock();
        st.mark_delete = mark.clone();
        st.read_head = mark.clone();
        st.read_started = true;
        st.fetch_head = mark;
        st.fetch_started = true;
        st.ordered_unacked_since = None;
        st.ordered_redeliver_until = None;
        st.prefetch.clear();
        drop(st);
        self.notify.notify_one();
    }

    /// Purpose: True when namespace TTL is set and every message in `d` is past that age.
    ///
    /// Steps:
    /// 1. Return false when TTL is unbound or `ttl_ms <= 0`.
    /// 2. Unpack the ledger payload; every message must carry `publishTimeMs`.
    /// 3. Require `now >= publishTimeMs + ttl_ms` for each message.
    /// 4. On expiry, enqueue a durable ack, release backlog bytes, and return true.
    ///
    /// Legacy entries without a timestamp are never treated as expired.
    async fn skip_expired(&self, d: &Delivered) -> bool {
        let Some(bind) = self.ttl.lock().clone() else {
            return false;
        };
        let ttl_ms = bind
            .quota
            .policy(&om_metadata::ns_id(&bind.tenant, &bind.ns))
            .ttl_ms;
        if ttl_ms <= 0 {
            return false;
        }
        let Ok(msgs) = unpack_stored_entry(&d.payload) else {
            return false;
        };
        if msgs.is_empty() {
            return false;
        }
        let now = bind.meta.clock.now_unix_milli();
        let expired = msgs.iter().all(|m| match m.header.publish_time_ms {
            Some(t) => now.saturating_sub(t) >= ttl_ms,
            None => false,
        });
        if !expired {
            return false;
        }
        let pos = Position {
            ledger_id: d.ledger_id,
            entry_id: d.entry_id as i64,
        };
        let mode = self.state.lock().mode.clone();
        if mode == modes::SHARED || mode == modes::KEY_SHARED {
            bind.flush.enqueue_individual(
                &bind.tenant,
                &bind.ns,
                &bind.topic,
                &bind.sub,
                pos.clone(),
            );
        } else {
            bind.flush
                .enqueue(&bind.tenant, &bind.ns, &bind.topic, &bind.sub, pos.clone());
            self.note_cumulative_ack(pos.clone());
        }
        bind.quota.release_acked_entry(
            &format!("{}/{}/{}", bind.tenant, bind.ns, bind.topic),
            d.ledger_id,
            pos.entry_id,
        );
        true
    }

    /// Purpose: Re-queue a nacked / timed-out message and bump the authoritative redelivery count.
    ///
    /// Steps:
    /// 1. Take `max(stored count, d.redelivery)` for `(ledger, entry)`, then saturating-add 1.
    /// 2. Store the new count and set it on `d`.
    /// 3. Push onto the redelivery deque and wake the loop.
    ///
    /// The Broker never drops the message for overflow; client DLQ uses `Message.redelivery`.
    pub fn nack_redeliver(&self, mut d: Delivered) {
        let key = (d.ledger_id, d.entry_id);
        let mut st = self.state.lock();
        let prev = st
            .redelivery_counts
            .get(&key)
            .copied()
            .unwrap_or(d.redelivery)
            .max(d.redelivery);
        d.redelivery = prev.saturating_add(1);
        st.redelivery_counts.insert(key, d.redelivery);
        st.redelivery.push_back(d);
        drop(st);
        self.notify.notify_one();
    }

    /// Purpose: Return the stored redelivery count for `(ledger, entry)`, if any.
    ///
    /// Used by Nack / ackTimeout so a reconnecting client that omits `redelivery` still
    /// increments from the Broker count. Missing key → `None`.
    pub fn redelivery_count(&self, ledger_id: u64, entry_id: u64) -> Option<u32> {
        self.state
            .lock()
            .redelivery_counts
            .get(&(ledger_id, entry_id))
            .copied()
    }

    /// Purpose: Stop the background loop (used on unload / drain).
    ///
    /// Steps:
    /// 1. Set `stopped` so the next loop iteration exits.
    /// 2. Notify waiters so the loop does not sleep until the next tick.
    pub fn stop(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.notify.notify_waiters();
    }

    /// Wake the loop after produce / flow so pending work is not delayed by the tick.
    pub fn poke(&self) {
        self.notify.notify_one();
    }

    /// Purpose: Attach a consumer under this subscription's fixed mode rules.
    ///
    /// Steps:
    /// 1. Exclusive: reject with `"busy"` when a consumer already exists; else set as sole active.
    /// 2. Failover: append and recompute active via [`pick_active`] (lowest priority wins).
    /// 3. Shared / Key_Shared: append without changing active selection.
    /// 4. Unknown mode: replace the consumer set with this single consumer.
    /// 5. Unlock, then wake the dispatch loop.
    ///
    /// Mode is **not** changed here (set at [`Self::new`]). Caller must reject
    /// incompatible Subscribe modes before calling.
    ///
    /// Note: identity is the `Arc`, not wire `consumerId` (Pulsar ServerCnx style).
    pub fn subscribe(&self, c: Arc<Mutex<ConsumerState>>) -> Result<(), &'static str> {
        let mut st = self.state.lock();
        match st.mode.as_str() {
            modes::EXCLUSIVE => {
                if !st.is_empty() {
                    return Err(fail::BUSY);
                }
                st.insert(c);
                st.active = 0;
            }
            modes::FAILOVER => {
                st.insert(c);
                pick_active(&mut st);
            }
            modes::SHARED | modes::KEY_SHARED => st.insert(c),
            _ => {
                st.set_only(c);
                st.active = 0;
            }
        }
        drop(st);
        self.notify.notify_one();
        Ok(())
    }

    /// Purpose: Detach a consumer by Arc identity and refresh Failover active selection.
    ///
    /// Steps:
    /// 1. Remove matching Arc from `cons` (`ptr_eq`).
    /// 2. If mode is Failover, recompute `active` with [`pick_active`].
    /// 3. Unlock, then wake the dispatch loop.
    pub fn unsubscribe(&self, c: &Arc<Mutex<ConsumerState>>) {
        let mut st = self.state.lock();
        st.remove_arc(c);
        if st.mode == modes::FAILOVER {
            pick_active(&mut st);
        }
        drop(st);
        self.notify.notify_one();
    }

    /// Purpose: Add flow permits on a concrete consumer Arc and wake dispatch.
    ///
    /// Steps:
    /// 1. Increment `permits` on the given consumer (connection already resolved wire id → Arc).
    /// 2. Notify the loop so delivery resumes without waiting for the 500ms tick.
    pub fn flow(&self, c: &Arc<Mutex<ConsumerState>>, n: i32) {
        c.lock().permits += n;
        self.notify.notify_one();
    }

    /// Purpose: Clear a pending individual entry in memory after the client acks it.
    ///
    /// Steps:
    /// 1. Under the state lock, remove `(ledger_id, entry_id)` from `pending`.
    /// 2. Durable Meta write is **not** done here — caller enqueues [`CursorFlusher`].
    ///
    /// Hot path: memory only so Shared ack QPS does not become Meta QPS.
    pub fn ack_individual_pending(&self, pos: Position) {
        let mut st = self.state.lock();
        let key = (pos.ledger_id, pos.entry_id as u64);
        st.pending.remove(&key);
        st.redelivery_counts.remove(&key);
    }

    /// Purpose: Drop Shared pending for a nacked entry without clearing its redelivery count.
    ///
    /// Steps: remove `(ledger, entry)` from `pending` so ackTimeout cannot double-queue it.
    /// [`Self::nack_redeliver`] then increments the stored count.
    pub fn clear_pending_keep_redelivery(&self, pos: Position) {
        self.state
            .lock()
            .pending
            .remove(&(pos.ledger_id, pos.entry_id as u64));
    }

    /// Purpose: Clear Shared/Key_Shared pending entries up to a cumulative ack position.
    ///
    /// Steps:
    /// 1. Under the state lock, drop every `(ledger, entry)` that is not strictly after `pos`
    ///    (see [`retain_pending_after_cumulative`]).
    /// 2. Durable Meta write is **not** done here — caller enqueues [`CursorFlusher`].
    ///
    /// Design 18 prefers individual ack for Shared; clearing on cumulative still prevents
    /// ackTimeout redelivery when a client sends only cumulative frames.
    pub fn ack_cumulative_pending(&self, pos: Position) {
        let mut st = self.state.lock();
        retain_pending_after_cumulative(&mut st.pending, &pos);
        retain_counts_after_cumulative(&mut st.redelivery_counts, &pos);
    }

    /// Purpose: Record an Exclusive / Failover cumulative ack so timeout rewind uses the new mark.
    ///
    /// Steps:
    /// 1. Ignore Shared / Key_Shared (those modes keep individual pending).
    /// 2. If `pos` is after the in-memory `mark_delete`, advance the mark and drop
    ///    redelivery counts at or before `pos`.
    /// 3. When `read_head` is no longer after the mark, clear the unacked timer and
    ///    any ordered replay window.
    /// 4. When a prefix was acked but later deliveries remain unacked, restart the
    ///    timer so a live consumer is not rewound immediately after a partial ack.
    ///
    /// Does not write CursorStore; the caller still enqueues [`CursorFlusher`].
    pub fn note_cumulative_ack(&self, pos: Position) {
        let mut st = self.state.lock();
        if !is_ordered_mode(&st.mode) {
            return;
        }
        if om_metadata::position_after(&pos, &st.mark_delete) {
            st.mark_delete = pos.clone();
            retain_counts_after_cumulative(&mut st.redelivery_counts, &pos);
        }
        if !ordered_has_unacked(&st) {
            st.ordered_unacked_since = None;
            st.ordered_redeliver_until = None;
            return;
        }
        if st.ordered_unacked_since.is_some() {
            st.ordered_unacked_since = Some(Instant::now());
        }
    }

    /// Purpose: Background loop that drains available entries until stopped.
    ///
    /// Steps:
    /// 1. Wake on 500ms tick or [`Self::poke`] / flow / produce notify.
    /// 2. Sweep ackTimeout: Shared/Key_Shared pending, or Exclusive/Failover ordered rewind.
    /// 3. Prefetch ledger entries up to [`Self::prefetch_depth`], then dispatch until idle.
    async fn loop_run(self: Arc<Self>) {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(500));
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = self.notify.notified() => {}
            }
            if self.stopped.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
            self.sweep_ack_timeout().await;
            // Drain already-prefetched entries before waiting on the next OL read window.
            while self.dispatch_one().await {}
            self.fill_prefetch().await;
            while self.dispatch_one().await {}
        }
    }

    /// Purpose: Redeliver unacked messages that exceeded [`Self::ack_timeout`].
    ///
    /// Steps:
    /// 1. If ackTimeout is disabled, return.
    /// 2. Exclusive / Failover: when the ordered unacked window is older than the
    ///    timeout, rewind to the in-memory cumulative mark and redeliver in log order
    ///    to the same Exclusive consumer or current Failover active. Do not switch standby.
    /// 3. Shared / Key_Shared: collect pending entries older than the timeout, read
    ///    each from the managed ledger, and push [`Delivered`] onto the redelivery queue.
    ///    A failed re-read puts the entry back in `pending` so a later sweep retries.
    ///
    /// Timeout is **not** an ack: the durable cursor stays put until the client acks.
    async fn sweep_ack_timeout(&self) {
        let Some(timeout) = self.ack_timeout else {
            return;
        };
        let mode = self.state.lock().mode.clone();
        if is_ordered_mode(&mode) {
            self.sweep_ordered_ack_timeout(timeout);
            return;
        }
        if mode != modes::SHARED && mode != modes::KEY_SHARED {
            return;
        }
        let now = Instant::now();
        let expired: Vec<(u64, u64)> = {
            let mut st = self.state.lock();
            let mut out = Vec::new();
            st.pending.retain(|&(lid, eid), at| {
                if now.duration_since(*at) >= timeout {
                    out.push((lid, eid));
                    false
                } else {
                    true
                }
            });
            out
        };
        for (lid, eid) in expired {
            match self.ml.read_entry(lid, eid).await {
                Ok(payload) => {
                    let prev = self.redelivery_count(lid, eid).unwrap_or(0);
                    self.nack_redeliver(Delivered {
                        ledger_id: lid,
                        entry_id: eid,
                        payload: bytes::Bytes::from(payload),
                        header: MessageHeader::default(),
                        redelivery: prev,
                        batch_index: None,
                    });
                }
                Err(e) => {
                    // Keep the pending slot so the next sweep retries the re-read.
                    tracing::debug!(
                        ledger_id = lid,
                        entry_id = eid,
                        error = %e,
                        "ackTimeout redelivery read failed; pending kept"
                    );
                    self.state.lock().pending.insert((lid, eid), Instant::now());
                }
            }
        }
    }

    /// Purpose: Rewind Exclusive / Failover dispatch to the cumulative mark after ackTimeout.
    ///
    /// Steps:
    /// 1. Under lock, return unless there is an unacked window older than `timeout`.
    /// 2. Save the current `read_head` as the replay ceiling so later deliveries can
    ///    bump `redelivery`.
    /// 3. Reset `read_head` / `fetch_head` to `mark_delete`, drop prefetch / batch tail /
    ///    single-entry redelivery, and clear the unacked timer (restarted on next deliver).
    /// 4. Wake the loop. Failover `active` is unchanged.
    ///
    /// No durable cursor write: timeout redelivery is at-least-once, not success.
    fn sweep_ordered_ack_timeout(&self, timeout: Duration) {
        let mut st = self.state.lock();
        let Some(since) = st.ordered_unacked_since else {
            return;
        };
        if Instant::now().duration_since(since) < timeout {
            return;
        }
        if !ordered_has_unacked(&st) {
            st.ordered_unacked_since = None;
            return;
        }
        rewind_ordered_unacked(&mut st);
        drop(st);
        self.notify.notify_one();
    }

    /// Purpose: Deliver at most one message (redelivery, batch tail, or ledger) to a consumer.
    ///
    /// Steps:
    /// 1. Under lock, ensure consumers exist and at least one has permits, unless an
    ///    Exclusive / Failover ackTimeout replay is in progress (original delivery
    ///    already consumed those permits).
    /// 2. Prefer nack redelivery, then packed-entry `batch_tail`, else pop a prefetched ledger entry
    ///    (filling the prefetch window first when empty).
    /// 3. If ledger/redelivery payload is packed or headed, expand: deliver first, queue rest on `batch_tail`.
    /// 4. Advance `read_head` when taking a new ledger entry (before draining `batch_tail`).
    /// 5. Pick consumer (Key_Shared hashes `orderingKey`, else `partitionKey`, else payload); decrement permit
    ///    except for an ordered timeout replay of an already-delivered entry.
    /// 6. Shared pending stays keyed by `(ledger, entry)` for the whole packed entry.
    /// 7. `send().await` [`Delivered`] (backpressure; no spawn).
    async fn dispatch_one(&self) -> bool {
        {
            let st = self.state.lock();
            if st.is_empty() {
                return false;
            }
            match st.mode.as_str() {
                modes::EXCLUSIVE | modes::FAILOVER => {
                    let Some(active) = st.active_consumer() else {
                        return false;
                    };
                    if active.lock().permits <= 0 && !ordered_replay_open(&st) {
                        return false;
                    }
                }
                _ => {
                    if !st.values().any(|c| c.lock().permits > 0) {
                        return false;
                    }
                }
            }
        }

        // Source: redelivery → batch_tail → ledger read.
        let (mut d, src) = if let Some(d) = {
            let mut st = self.state.lock();
            st.redelivery.pop_front()
        } {
            (d, DispatchSrc::Redelivery)
        } else if let Some(d) = {
            let mut st = self.state.lock();
            st.batch_tail.pop_front()
        } {
            (d, DispatchSrc::BatchTail)
        } else if let Some(d) = {
            let mut st = self.state.lock();
            st.prefetch.pop_front()
        } {
            (d, DispatchSrc::Ledger)
        } else {
            self.fill_prefetch().await;
            let Some(d) = self.state.lock().prefetch.pop_front() else {
                return false;
            };
            (d, DispatchSrc::Ledger)
        };

        // Namespace TTL: skip delivery and force-ack when every message in the entry is expired.
        if !matches!(src, DispatchSrc::BatchTail) && self.skip_expired(&d).await {
            if matches!(src, DispatchSrc::Ledger) {
                let mut st = self.state.lock();
                st.read_head = Position {
                    ledger_id: d.ledger_id,
                    entry_id: d.entry_id as i64,
                };
                st.read_started = true;
                finish_ordered_replay_if_done(&mut st);
            }
            return true;
        }

        // Expand packed / headed ledger payloads once (batch_tail items are already single msgs).
        if !matches!(src, DispatchSrc::BatchTail) {
            match expand_stored_delivered(d.ledger_id, d.entry_id, &d.payload, d.redelivery) {
                Ok(mut msgs) if !msgs.is_empty() => {
                    d = msgs.remove(0);
                    if !msgs.is_empty() {
                        let mut st = self.state.lock();
                        for r in msgs.into_iter().rev() {
                            st.batch_tail.push_front(r);
                        }
                    }
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(
                        ledger_id = d.ledger_id,
                        entry_id = d.entry_id,
                        error = %e,
                        "packed entry unpack failed; skip"
                    );
                    if matches!(src, DispatchSrc::Ledger) {
                        let mut st = self.state.lock();
                        st.read_head = Position {
                            ledger_id: d.ledger_id,
                            entry_id: d.entry_id as i64,
                        };
                        st.read_started = true;
                    }
                    return true;
                }
            }
        }

        let lid = d.ledger_id;
        let eid = d.entry_id;
        let from_ledger = matches!(src, DispatchSrc::Ledger);
        // Advance past this ledger entry before consumer pick so a failed handoff
        // (messages moved to redelivery) cannot re-read the same entry.
        if from_ledger {
            let mut st = self.state.lock();
            st.read_head = Position {
                ledger_id: lid,
                entry_id: eid as i64,
            };
            st.read_started = true;
        }
        let route_hash = if let Some(k) = d.header.sticky_key() {
            fnv1a32(k)
        } else {
            fnv1a32(&d.payload)
        };

        let tx = {
            let mut st = self.state.lock();
            let mode = st.mode.clone();
            let replay_delivery = is_ordered_mode(&mode) && ordered_entry_in_replay(&st, lid, eid);
            let chosen = match mode.as_str() {
                modes::EXCLUSIVE | modes::FAILOVER => st
                    .active_consumer()
                    .filter(|c| c.lock().permits > 0 || replay_delivery),
                modes::KEY_SHARED => pick_key_shared(&st, route_hash),
                _ => pick_shared(&mut st),
            };
            let Some(c) = chosen else {
                st.requeue_undelivered(src, d);
                return false;
            };
            let tx = {
                let mut g = c.lock();
                if g.permits <= 0 && !replay_delivery {
                    st.requeue_undelivered(src, d);
                    return false;
                }
                if !replay_delivery {
                    g.permits -= 1;
                }
                g.started = true;
                if let Some(c) = st.redelivery_counts.get(&(lid, eid)).copied() {
                    d.redelivery = c;
                }
                g.read = Position {
                    ledger_id: lid,
                    entry_id: eid as i64,
                };
                g.tx.clone()
            };
            let pos = Position {
                ledger_id: lid,
                entry_id: eid as i64,
            };
            if is_ordered_mode(&mode) {
                for x in st.values() {
                    let mut g = x.lock();
                    g.started = true;
                    g.read = pos.clone();
                }
                note_ordered_delivery(&mut st, lid, eid, d.batch_index, &mut d);
            } else {
                st.pending.insert((lid, eid), Instant::now());
            }
            tx
        };
        let _ = tx.send(d).await;
        {
            let mut st = self.state.lock();
            finish_ordered_replay_if_done(&mut st);
        }
        true
    }

    /// Purpose: Fill [`DispState::prefetch`] with concurrent OL reads up to [`Self::prefetch_depth`].
    ///
    /// Steps:
    /// 1. Snapshot fetch cursor and current prefetch length; return when already full.
    /// 2. Load last entry id; on error, stop this fill (do not treat the ledger as empty).
    /// 3. Cap the window by LAC / last entry id so we never ReadEntry past the confirmed tail.
    ///    Empty (`last < 0`) ledgers roll only when OL reports CLOSED, a successor exists,
    ///    and entry 0 is confirmed absent. A readable entry 0 stops this fill.
    /// 4. `join_all` [`ManagedLedger::read_entry`] for that window (async bookie reads).
    /// 5. Push successes in entry order and advance `fetch_head`. Stop at the first miss.
    /// 6. When the fetch cursor is past LAC, roll only if a successor ledger exists; otherwise wait.
    ///
    /// Does not deliver to consumers; [`Self::dispatch_one`] pops the queue. Prefetch may run
    /// with zero permits so Flow credit can be served from memory. No-op when no consumer is attached.
    async fn fill_prefetch(&self) {
        loop {
            let (started, fetch, have) = {
                let st = self.state.lock();
                if st.is_empty() {
                    return;
                }
                (st.fetch_started, st.fetch_head.clone(), st.prefetch.len())
            };
            if have >= self.prefetch_depth {
                return;
            }
            let need = self.prefetch_depth - have;
            let mut ids = match self.ml.ledger_ids().await {
                Ok(ids) if !ids.is_empty() => ids,
                _ => return,
            };
            // After trim, markDelete may still name a deleted ledger; resume at the new head.
            if started && !ids.iter().any(|id| *id == fetch.ledger_id) {
                match self.ml.refresh_ledger_ids().await {
                    Ok(fresh) if !fresh.is_empty() => ids = fresh,
                    _ => return,
                }
                if !ids.iter().any(|id| *id == fetch.ledger_id) {
                    let mut st = self.state.lock();
                    st.fetch_head = Position {
                        ledger_id: ids[0],
                        entry_id: -1,
                    };
                    st.read_head = Position {
                        ledger_id: ids[0],
                        entry_id: -1,
                    };
                    continue;
                }
            }
            let Some((lid, eid)) = next_fetch_ids(&fetch, started, &ids) else {
                return;
            };
            match self.ml.e1_consume_hint(lid).await {
                crate::managed::E1ConsumeHint::Wait => return,
                crate::managed::E1ConsumeHint::Lost => {
                    if let Some((nlid, neid)) =
                        self.next_ledger_after_miss(lid, eid, &mut ids).await
                    {
                        let mut st = self.state.lock();
                        st.fetch_head = Position {
                            ledger_id: nlid,
                            entry_id: neid as i64 - 1,
                        };
                        st.fetch_started = true;
                        continue;
                    }
                    // Lost tip with no successor: treat as past this ledger.
                    if let Some(i) = ids.iter().position(|id| *id == lid) {
                        if i + 1 < ids.len() {
                            let mut st = self.state.lock();
                            st.fetch_head = Position {
                                ledger_id: ids[i + 1],
                                entry_id: -1,
                            };
                            st.fetch_started = true;
                            continue;
                        }
                    }
                    return;
                }
                crate::managed::E1ConsumeHint::Read => {}
            }
            let last = match self.ml.last_entry_id(lid).await {
                Ok(v) => v,
                Err(e) => {
                    tracing::debug!(
                        ledger_id = lid,
                        error = %e,
                        "dispatch last_entry_id failed; not skipping ledger"
                    );
                    return;
                }
            };
            if last < 0 {
                match self.ml.ledger_is_closed(lid).await {
                    Ok(true) => {
                        // CLOSED last=-1 is skippable only when entry 0 is confirmed absent.
                        match self.ml.entry_confirmed_absent(lid, 0).await {
                            Ok(true) => {}
                            Ok(false) => {
                                tracing::warn!(
                                    ledger_id = lid,
                                    "dispatch CLOSED last=-1 but entry 0 readable; not skipping"
                                );
                                return;
                            }
                            Err(e) => {
                                tracing::debug!(
                                    ledger_id = lid,
                                    error = %e,
                                    "dispatch CLOSED last=-1 entry 0 unconfirmed; not skipping"
                                );
                                return;
                            }
                        }
                    }
                    Ok(false) | Err(_) => return,
                }
            }
            if last < 0 || (eid as i64) > last {
                // Past this ledger's confirmed tail: advance only when a successor exists.
                if let Some((nlid, neid)) = self.next_ledger_after_miss(lid, eid, &mut ids).await {
                    let mut st = self.state.lock();
                    st.fetch_head = Position {
                        ledger_id: nlid,
                        entry_id: neid as i64 - 1,
                    };
                    st.fetch_started = true;
                    continue;
                }
                return;
            }
            let room_in_ledger = (last as u64).saturating_sub(eid).saturating_add(1) as usize;
            let take = need.min(room_in_ledger).max(1);
            let mut batch = Vec::with_capacity(take);
            for i in 0..take {
                batch.push((lid, eid + i as u64));
            }
            let reads = batch.iter().map(|&(l, e)| {
                let ml = Arc::clone(&self.ml);
                let metrics = Arc::clone(&self.metrics);
                async move {
                    let started = Instant::now();
                    let res = tokio::time::timeout(
                        std::time::Duration::from_secs(2),
                        ml.read_entry(l, e),
                    )
                    .await
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("read timeout")));
                    metrics.observe_consume_read(started.elapsed());
                    if res.is_err() {
                        metrics.consume_read_error();
                    }
                    (l, e, res)
                }
            });
            let results = join_all(reads).await;
            let mut progressed = false;
            for (lid, eid, res) in results {
                match res {
                    Ok(payload) => {
                        let mut st = self.state.lock();
                        st.prefetch.push_back(Delivered {
                            ledger_id: lid,
                            entry_id: eid,
                            payload: bytes::Bytes::from(payload),
                            header: MessageHeader::default(),
                            redelivery: 0,
                            batch_index: None,
                        });
                        st.fetch_head = Position {
                            ledger_id: lid,
                            entry_id: eid as i64,
                        };
                        st.fetch_started = true;
                        progressed = true;
                    }
                    Err(_) => {
                        // Confirmed range miss: retry on the next tick; do not skip or roll.
                        break;
                    }
                }
            }
            if !progressed {
                return;
            }
        }
    }

    /// Purpose: When `read_entry(lid, eid)` missed, decide whether the dispatcher should roll ledgers.
    ///
    /// Steps:
    /// 1. Load LAC / last entry id. On error, return `None` (do not treat the ledger as empty).
    ///    If the ledger is non-empty and `eid` is not past it, the entry is not readable yet → `None`.
    ///    Empty (`last < 0`) ledgers may roll only when OL reports CLOSED and entry 0 is absent.
    /// 2. Find `lid` in `ids`; if it is the cached tip, [`ManagedLedger::refresh_ledger_ids`] once.
    /// 3. Return `(next_ledger, 0)` when a successor exists; else `None` (tip: wait for more appends).
    async fn next_ledger_after_miss(
        &self,
        lid: u64,
        eid: u64,
        ids: &mut Vec<u64>,
    ) -> Option<(u64, u64)> {
        if self.ml.e1_consume_hint(lid).await == crate::managed::E1ConsumeHint::Lost {
            // Lost E=1 ledger: skip remaining entries even when LAC is unknown.
        } else {
            let last = match self.ml.last_entry_id(lid).await {
                Ok(v) => v,
                Err(_) => return None,
            };
            if last >= 0 && (eid as i64) <= last {
                return None;
            }
            if last < 0 {
                match self.ml.ledger_is_closed(lid).await {
                    Ok(true) => match self.ml.entry_confirmed_absent(lid, 0).await {
                        Ok(true) => {}
                        Ok(false) | Err(_) => return None,
                    },
                    Ok(false) | Err(_) => return None,
                }
            }
        }
        let mut i = match ids.iter().position(|id| *id == lid) {
            Some(i) => i,
            None => {
                match self.ml.refresh_ledger_ids().await {
                    Ok(fresh) if !fresh.is_empty() => {
                        *ids = fresh;
                    }
                    _ => return None,
                }
                // Trimmed ledger: continue at the current chain head.
                return Some((ids[0], 0));
            }
        };
        if i + 1 >= ids.len() {
            match self.ml.refresh_ledger_ids().await {
                Ok(fresh) if fresh.len() > ids.len() => {
                    *ids = fresh;
                    i = ids.iter().position(|id| *id == lid)?;
                }
                _ => return None,
            }
        }
        if i + 1 >= ids.len() {
            return None;
        }
        Some((ids[i + 1], 0))
    }
}

fn pick_active(st: &mut DispState) {
    if st.is_empty() {
        st.active = -1;
        return;
    }
    let mut best = 0usize;
    let mut best_p = st.get_at(0).map(|c| c.lock().priority).unwrap_or(0);
    for i in 1..st.len() {
        let p = st.get_at(i).map(|c| c.lock().priority).unwrap_or(i32::MAX);
        if p < best_p {
            best = i;
            best_p = p;
        }
    }
    st.active = best as i32;
}

fn pick_shared(st: &mut DispState) -> Option<Arc<Mutex<ConsumerState>>> {
    let n = st.len();
    if n == 0 {
        return None;
    }
    for i in 0..n {
        let idx = (st.rr + i) % n;
        let Some(c) = st.get_at(idx) else {
            continue;
        };
        if c.lock().permits > 0 {
            st.rr = idx + 1;
            return Some(c);
        }
    }
    None
}

fn pick_key_shared(st: &DispState, h: u32) -> Option<Arc<Mutex<ConsumerState>>> {
    for c in st.values() {
        let g = c.lock();
        if g.key_ranges.is_empty() {
            return Some(Arc::clone(c));
        }
        if g.key_ranges.iter().any(|(from, to)| h >= *from && h <= *to) && g.permits > 0 {
            return Some(Arc::clone(c));
        }
    }
    if st.is_empty() {
        return None;
    }
    let c = st.get_at((h as usize) % st.len())?;
    if c.lock().permits <= 0 {
        return None;
    }
    Some(c)
}

fn fnv1a32(data: &[u8]) -> u32 {
    let mut h: u32 = 0x811c_9dc5;
    for b in data {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

/// True for Exclusive / Failover, which redeliver by rewinding to the cumulative mark.
fn is_ordered_mode(mode: &str) -> bool {
    mode == modes::EXCLUSIVE || mode == modes::FAILOVER
}

/// True when Exclusive / Failover has delivered past the in-memory cumulative mark.
fn ordered_has_unacked(st: &DispState) -> bool {
    st.read_started && om_metadata::position_after(&st.read_head, &st.mark_delete)
}

/// True while Exclusive / Failover still has timeout-replay entries (or packed tail) to send.
fn ordered_replay_open(st: &DispState) -> bool {
    let Some(until) = st.ordered_redeliver_until.as_ref() else {
        return false;
    };
    !st.batch_tail.is_empty()
        || !st.read_started
        || om_metadata::position_after(until, &st.read_head)
        || st.read_head == *until
}

/// True when `(lid, eid)` is inside the current ordered timeout replay window.
fn ordered_entry_in_replay(st: &DispState, lid: u64, eid: u64) -> bool {
    let Some(until) = st.ordered_redeliver_until.as_ref() else {
        return false;
    };
    let pos = Position {
        ledger_id: lid,
        entry_id: eid as i64,
    };
    om_metadata::position_after(&pos, &st.mark_delete) && !om_metadata::position_after(&pos, until)
}

/// Purpose: Drop the ordered replay ceiling once the previous `read_head` has been fully delivered.
///
/// Packed entries keep the ceiling until [`DispState::batch_tail`] no longer holds that entry.
fn finish_ordered_replay_if_done(st: &mut DispState) {
    let Some(until) = st.ordered_redeliver_until.as_ref() else {
        return;
    };
    if !st.batch_tail.is_empty() {
        return;
    }
    if st.read_started && !om_metadata::position_after(until, &st.read_head) {
        st.ordered_redeliver_until = None;
    }
}

/// Purpose: Record an Exclusive / Failover delivery for ackTimeout and ordered replay counts.
///
/// Steps:
/// 1. Start the unacked timer on the first delivery after a fully-acked window.
/// 2. During a timeout replay, bump the per-entry redelivery count once (first
///    sub-message of a packed entry) and stamp it on `d`.
/// 3. Clear the replay ceiling after delivering the previous `read_head`.
fn note_ordered_delivery(
    st: &mut DispState,
    lid: u64,
    eid: u64,
    batch_index: Option<u32>,
    d: &mut Delivered,
) {
    if st.ordered_unacked_since.is_none() {
        st.ordered_unacked_since = Some(Instant::now());
    }
    let pos = Position {
        ledger_id: lid,
        entry_id: eid as i64,
    };
    let Some(until) = st.ordered_redeliver_until.clone() else {
        if let Some(c) = st.redelivery_counts.get(&(lid, eid)).copied() {
            d.redelivery = c;
        }
        return;
    };
    let in_replay = om_metadata::position_after(&pos, &st.mark_delete)
        && !om_metadata::position_after(&pos, &until);
    if in_replay && batch_index.unwrap_or(0) == 0 {
        let prev = st
            .redelivery_counts
            .get(&(lid, eid))
            .copied()
            .unwrap_or(d.redelivery)
            .max(d.redelivery);
        let next = prev.saturating_add(1);
        st.redelivery_counts.insert((lid, eid), next);
        d.redelivery = next;
    } else if let Some(c) = st.redelivery_counts.get(&(lid, eid)).copied() {
        d.redelivery = c;
    }
}

/// Purpose: Reset Exclusive / Failover read state to the cumulative mark for ordered replay.
///
/// Steps:
/// 1. Remember the current `read_head` as [`DispState::ordered_redeliver_until`].
/// 2. Point `read_head` and `fetch_head` at `mark_delete` so the next fetch is the
///    first unacked entry.
/// 3. Drop prefetch, packed `batch_tail`, and the single-entry redelivery queue.
/// 4. Clear `ordered_unacked_since` so the next delivery starts a new timeout window.
fn rewind_ordered_unacked(st: &mut DispState) {
    st.ordered_redeliver_until = Some(st.read_head.clone());
    st.read_head = st.mark_delete.clone();
    st.read_started = true;
    st.fetch_head = st.mark_delete.clone();
    st.fetch_started = true;
    st.prefetch.clear();
    st.batch_tail.clear();
    st.redelivery.clear();
    st.ordered_unacked_since = None;
}

/// Keep only pending entries strictly after `pos` (ledger then entry order).
fn retain_pending_after_cumulative(pending: &mut HashMap<(u64, u64), Instant>, pos: &Position) {
    pending.retain(|&(lid, eid), _| {
        om_metadata::position_after(
            &Position {
                ledger_id: lid,
                entry_id: eid as i64,
            },
            pos,
        )
    });
}

/// Drop redelivery counts at or before `pos` after a cumulative ack.
fn retain_counts_after_cumulative(counts: &mut HashMap<(u64, u64), u32>, pos: &Position) {
    counts.retain(|&(lid, eid), _| {
        om_metadata::position_after(
            &Position {
                ledger_id: lid,
                entry_id: eid as i64,
            },
            pos,
        )
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use om_ol::{QuorumPolicy, RemoteOl};

    fn test_dispatcher(mode: &str) -> Option<Arc<Dispatcher>> {
        let ol = match RemoteOl::from_env() {
            Ok(ol) => ol,
            Err(e) => {
                eprintln!("skip dispatcher test: remote OL unavailable ({e})");
                return None;
            }
        };
        let meta = Arc::new(om_metadata::Store::with_memory());
        let ml = Arc::new(ManagedLedger::new(
            "t",
            "ns",
            "topic",
            meta,
            ol,
            QuorumPolicy::default(),
            Arc::new(crate::quota::Limiter::new()),
            Arc::new(crate::inject::FaultInject::from_env()),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
        ));
        Some(Dispatcher::new(
            ml,
            mode,
            Arc::new(crate::metrics::BrokerMetrics::new()),
            ack_timeout_from_env(),
        ))
    }

    fn dummy_consumer(id: u64, mode: &str) -> Arc<Mutex<ConsumerState>> {
        let (tx, _rx) = mpsc::channel(8);
        Arc::new(Mutex::new(ConsumerState {
            id,
            sub: "sub".into(),
            permits: 0,
            tx,
            read: Position {
                ledger_id: 0,
                entry_id: -1,
            },
            mode: mode.into(),
            started: false,
            priority: id as i32,
            key_ranges: vec![],
        }))
    }

    #[tokio::test]
    async fn flow_targets_arc_not_wire_id() {
        let Some(d) = test_dispatcher(modes::SHARED) else {
            return;
        };
        let a = dummy_consumer(1, modes::SHARED);
        let b = dummy_consumer(1, modes::SHARED); // same wire id, different Arc
        d.subscribe(Arc::clone(&a)).unwrap();
        d.subscribe(Arc::clone(&b)).unwrap();
        d.flow(&a, 5);
        d.flow(&b, 3);
        assert_eq!(a.lock().permits, 5);
        assert_eq!(b.lock().permits, 3);
        assert_eq!(d.state.lock().len(), 2);
    }

    #[tokio::test]
    async fn failover_picks_lowest_priority() {
        let Some(d) = test_dispatcher(modes::FAILOVER) else {
            return;
        };
        let c1 = dummy_consumer(1, modes::FAILOVER);
        c1.lock().priority = 10;
        let c2 = dummy_consumer(2, modes::FAILOVER);
        c2.lock().priority = 1;
        d.subscribe(Arc::clone(&c1)).unwrap();
        d.subscribe(Arc::clone(&c2)).unwrap();
        let st = d.state.lock();
        assert_eq!(st.active, 1);
        assert!(Arc::ptr_eq(&st.cons[1], &c2));
    }

    #[test]
    fn next_fetch_ids_starts_at_first_ledger() {
        let ids = [7u64, 9];
        let p = Position {
            ledger_id: 0,
            entry_id: -1,
        };
        assert_eq!(next_fetch_ids(&p, false, &ids), Some((7, 0)));
        assert_eq!(
            next_fetch_ids(
                &Position {
                    ledger_id: 7,
                    entry_id: 3
                },
                true,
                &ids
            ),
            Some((7, 4))
        );
        assert_eq!(
            next_fetch_ids(
                &Position {
                    ledger_id: 99,
                    entry_id: -1
                },
                true,
                &ids
            ),
            Some((7, 0))
        );
    }

    #[test]
    fn cumulative_ack_clears_shared_pending_up_to_pos() {
        let mut pending = HashMap::new();
        let now = Instant::now();
        pending.insert((1, 0), now);
        pending.insert((1, 1), now);
        pending.insert((1, 2), now);
        pending.insert((2, 0), now);
        retain_pending_after_cumulative(
            &mut pending,
            &Position {
                ledger_id: 1,
                entry_id: 1,
            },
        );
        assert!(!pending.contains_key(&(1, 0)));
        assert!(!pending.contains_key(&(1, 1)));
        assert!(pending.contains_key(&(1, 2)));
        assert!(pending.contains_key(&(2, 0)));
    }

    #[tokio::test]
    async fn unsubscribe_by_arc() {
        let Some(d) = test_dispatcher(modes::SHARED) else {
            return;
        };
        let a = dummy_consumer(1, modes::SHARED);
        let b = dummy_consumer(1, modes::SHARED);
        d.subscribe(Arc::clone(&a)).unwrap();
        d.subscribe(Arc::clone(&b)).unwrap();
        d.unsubscribe(&a);
        let st = d.state.lock();
        assert_eq!(st.len(), 1);
        assert!(Arc::ptr_eq(&st.cons[0], &b));
    }

    #[test]
    fn ordered_timeout_rewind_returns_to_cumulative_mark() {
        let mut st = DispState {
            mode: modes::EXCLUSIVE.into(),
            cons: vec![],
            active: 0,
            rr: 0,
            pending: HashMap::new(),
            redelivery_counts: HashMap::new(),
            mark_delete: Position {
                ledger_id: 7,
                entry_id: 1,
            },
            ordered_unacked_since: Some(Instant::now()),
            ordered_redeliver_until: None,
            read_head: Position {
                ledger_id: 7,
                entry_id: 4,
            },
            read_started: true,
            fetch_head: Position {
                ledger_id: 7,
                entry_id: 6,
            },
            fetch_started: true,
            prefetch: std::collections::VecDeque::new(),
            redelivery: std::collections::VecDeque::new(),
            batch_tail: std::collections::VecDeque::new(),
        };
        rewind_ordered_unacked(&mut st);
        assert_eq!(st.read_head.entry_id, 1);
        assert_eq!(st.fetch_head.entry_id, 1);
        assert_eq!(
            st.ordered_redeliver_until.as_ref().map(|p| p.entry_id),
            Some(4)
        );
        assert!(st.ordered_unacked_since.is_none());
        assert!(!ordered_has_unacked(&st));
    }

    #[test]
    fn ordered_replay_bumps_redelivery_once_per_entry() {
        let mut st = DispState {
            mode: modes::FAILOVER.into(),
            cons: vec![],
            active: 0,
            rr: 0,
            pending: HashMap::new(),
            redelivery_counts: HashMap::new(),
            mark_delete: Position {
                ledger_id: 3,
                entry_id: 0,
            },
            ordered_unacked_since: None,
            ordered_redeliver_until: Some(Position {
                ledger_id: 3,
                entry_id: 2,
            }),
            read_head: Position {
                ledger_id: 3,
                entry_id: 0,
            },
            read_started: true,
            fetch_head: Position {
                ledger_id: 3,
                entry_id: 0,
            },
            fetch_started: true,
            prefetch: std::collections::VecDeque::new(),
            redelivery: std::collections::VecDeque::new(),
            batch_tail: std::collections::VecDeque::new(),
        };
        let mut first = Delivered {
            ledger_id: 3,
            entry_id: 1,
            payload: bytes::Bytes::from_static(b"a"),
            header: MessageHeader::default(),
            redelivery: 0,
            batch_index: Some(0),
        };
        note_ordered_delivery(&mut st, 3, 1, Some(0), &mut first);
        assert_eq!(first.redelivery, 1);
        let mut second = first.clone();
        second.batch_index = Some(1);
        note_ordered_delivery(&mut st, 3, 1, Some(1), &mut second);
        assert_eq!(second.redelivery, 1);
        let mut last = Delivered {
            ledger_id: 3,
            entry_id: 2,
            payload: bytes::Bytes::from_static(b"b"),
            header: MessageHeader::default(),
            redelivery: 0,
            batch_index: None,
        };
        note_ordered_delivery(&mut st, 3, 2, None, &mut last);
        assert_eq!(last.redelivery, 1);
        st.read_head = Position {
            ledger_id: 3,
            entry_id: 2,
        };
        finish_ordered_replay_if_done(&mut st);
        assert!(st.ordered_redeliver_until.is_none());
        assert!(!ordered_replay_open(&st));
    }

    #[test]
    fn ordered_replay_stays_open_for_packed_tail() {
        let mut st = DispState {
            mode: modes::EXCLUSIVE.into(),
            cons: vec![],
            active: 0,
            rr: 0,
            pending: HashMap::new(),
            redelivery_counts: HashMap::new(),
            mark_delete: Position {
                ledger_id: 3,
                entry_id: 0,
            },
            ordered_unacked_since: None,
            ordered_redeliver_until: Some(Position {
                ledger_id: 3,
                entry_id: 1,
            }),
            read_head: Position {
                ledger_id: 3,
                entry_id: 1,
            },
            read_started: true,
            fetch_head: Position {
                ledger_id: 3,
                entry_id: 1,
            },
            fetch_started: true,
            prefetch: std::collections::VecDeque::new(),
            redelivery: std::collections::VecDeque::new(),
            batch_tail: std::collections::VecDeque::from([Delivered {
                ledger_id: 3,
                entry_id: 1,
                payload: bytes::Bytes::from_static(b"tail"),
                header: MessageHeader::default(),
                redelivery: 1,
                batch_index: Some(1),
            }]),
        };
        finish_ordered_replay_if_done(&mut st);
        assert!(ordered_replay_open(&st));
        assert!(ordered_entry_in_replay(&st, 3, 1));
        st.batch_tail.clear();
        finish_ordered_replay_if_done(&mut st);
        assert!(st.ordered_redeliver_until.is_none());
    }
}
