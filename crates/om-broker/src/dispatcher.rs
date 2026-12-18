//! Exclusive / Failover / Shared / Key_Shared dispatch (Pulsar-aligned).
//!
//! **One [`Dispatcher`] = one subscription** on a topic's [`ManagedLedger`].
//! A topic may host many subscriptions; each has its own dispatcher + cursor.
//!
//! Wire `consumerId` is connection-scoped (Pulsar-style). The dispatcher indexes
//! consumers by [`Arc`] identity so two connections may reuse the same wire id.

use crate::keys::{env as broker_env, fail};
use crate::managed::ManagedLedger;
use om_metadata::Position;
use om_wire::modes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// One message handed to a consumer's delivery channel (wire `Message` payload).
///
/// For packed ledger entries (`OMB1`), the dispatcher expands to N [`Delivered`]
/// values sharing `(ledger_id, entry_id)` with distinct [`Self::batch_index`].
#[derive(Clone)]
pub struct Delivered {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub payload: Vec<u8>,
    /// How many times this entry has been redelivered (Nack / timeout); DLQ when ≥ max.
    pub redelivery: u32,
    /// Index within a packed entry (`0..N-1`); `None` for legacy single-message entries.
    pub batch_index: Option<u32>,
}

/// Default max redeliveries before DLQ stub (design 18 M2).
pub const DEFAULT_MAX_REDELIVERIES: u32 = 16;

/// Default Shared/Key_Shared ack timeout (design 18); `0` via env disables.
pub const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// Read `OM_ACK_TIMEOUT_MS` (milliseconds). Missing → [`DEFAULT_ACK_TIMEOUT`]; `0` → disabled.
fn ack_timeout_from_env() -> Option<Duration> {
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
    /// Subscription read head (markDelete); next dispatch is after this position.
    read_head: Position,
    read_started: bool,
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
    /// When set, Shared/Key_Shared pending older than this is redelivered (design 18 ackTimeout).
    ack_timeout: Option<Duration>,
}

impl Dispatcher {
    /// Purpose: Construct a per-subscription dispatcher and spawn its background loop.
    ///
    /// Steps:
    /// 1. Default empty `mode` to `"Exclusive"`; mode is fixed for this subscription.
    /// 2. Initialize empty consumer list, `active=0`, Shared round-robin at 0, empty pending/redelivery.
    /// 3. Read head starts unset (`read_started=false`) until [`Self::seed_read_head`].
    /// 4. Spawn [`Self::loop_run`] on a Tokio task and return the shared `Arc`.
    pub fn new(ml: Arc<ManagedLedger>, mode: &str) -> Arc<Self> {
        let d = Arc::new(Self {
            ml,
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
                read_head: Position {
                    ledger_id: 0,
                    entry_id: -1,
                },
                read_started: false,
                redelivery: std::collections::VecDeque::new(),
                batch_tail: std::collections::VecDeque::new(),
            }),
            notify: tokio::sync::Notify::new(),
            stopped: std::sync::atomic::AtomicBool::new(false),
            ack_timeout: ack_timeout_from_env(),
        });
        let d2 = Arc::clone(&d);
        tokio::spawn(async move { d2.loop_run().await });
        d
    }

    /// Subscription dispatch mode fixed at construction.
    pub fn mode(&self) -> String {
        self.state.lock().mode.clone()
    }

    /// Purpose: Seed the read head from CursorStore `markDelete` (Subscribe path).
    ///
    /// Steps:
    /// 1. Under lock, set `read_head = mark` and `read_started = true` so the next
    ///    entry is strictly after `mark` (entry_id+1, or ledger roll).
    /// 2. Wake the loop.
    ///
    /// Call once when the subscription runtime is created / restored.
    pub fn seed_read_head(&self, mark: Position) {
        let mut st = self.state.lock();
        st.read_head = mark;
        st.read_started = true;
        drop(st);
        self.notify.notify_one();
    }

    /// Purpose: Re-queue a nacked / timed-out message, or signal DLQ when over the limit.
    ///
    /// Steps:
    /// 1. Increment `d.redelivery`.
    /// 2. If `redelivery > max_redeliveries`, return `Err(d)` so the caller can append to DLQ.
    /// 3. Else push onto the redelivery deque and wake the loop.
    ///
    /// Returns `Ok(())` when queued; `Err(Delivered)` when the caller should DLQ.
    pub fn nack_redeliver(
        &self,
        mut d: Delivered,
        max_redeliveries: u32,
    ) -> Result<(), Delivered> {
        d.redelivery = d.redelivery.saturating_add(1);
        if d.redelivery > max_redeliveries {
            return Err(d);
        }
        self.state.lock().redelivery.push_back(d);
        self.notify.notify_one();
        Ok(())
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
        st.pending
            .remove(&(pos.ledger_id, pos.entry_id as u64));
    }

    /// Purpose: Background loop that drains available entries until stopped.
    ///
    /// Steps:
    /// 1. Wake on 500ms tick or [`Self::poke`] / flow / produce notify.
    /// 2. Sweep Shared/Key_Shared ackTimeout pending into the redelivery queue.
    /// 3. Dispatch until no more work.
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
            while self.dispatch_one().await {}
        }
    }

    /// Purpose: Move Shared/Key_Shared pending past [`Self::ack_timeout`] onto redelivery.
    ///
    /// Steps:
    /// 1. If ackTimeout disabled or mode is Exclusive/Failover, return.
    /// 2. Under lock, collect `(ledger, entry)` older than the timeout and remove from pending.
    /// 3. Read each entry from the managed ledger; push [`Delivered`] with redelivery+1.
    async fn sweep_ack_timeout(&self) {
        let Some(timeout) = self.ack_timeout else {
            return;
        };
        let mode = self.state.lock().mode.clone();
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
            let Ok(payload) = self.ml.read_entry(lid, eid).await else {
                continue;
            };
            let _ = self.nack_redeliver(
                Delivered {
                    ledger_id: lid,
                    entry_id: eid,
                    payload,
                    redelivery: 0,
                    batch_index: None,
                },
                DEFAULT_MAX_REDELIVERIES,
            );
        }
    }

    /// Purpose: Deliver at most one message (redelivery, batch tail, or ledger) to a consumer.
    ///
    /// Steps:
    /// 1. Under lock, ensure consumers exist and at least one has permits.
    /// 2. Prefer nack redelivery, then packed-entry `batch_tail`, else read next ledger entry.
    /// 3. If ledger/redelivery payload is `OMB1`-packed, expand: deliver first, queue rest on `batch_tail`.
    /// 4. Advance `read_head` when taking a new ledger entry (before draining `batch_tail`).
    /// 5. Pick consumer (Key_Shared hashes the **first** sub-message body); decrement permit.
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
                    if active.lock().permits <= 0 {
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
        } else {
            let (read, started) = {
                let st = self.state.lock();
                (st.read_head.clone(), st.read_started)
            };
            let ids = match self.ml.ledger_ids().await {
                Ok(ids) if !ids.is_empty() => ids,
                _ => return false,
            };
            let (mut lid, mut eid) = if !started {
                (ids[0], 0u64)
            } else if read.entry_id < 0 {
                (read.ledger_id.max(ids[0]), 0u64)
            } else {
                (read.ledger_id, (read.entry_id + 1) as u64)
            };
            let payload = match self.ml.read_entry(lid, eid).await {
                Ok(p) => p,
                Err(_) => {
                    let last = self.ml.last_entry_id(lid).await.unwrap_or(-1);
                    let past = last >= 0 && (eid as i64) > last;
                    if !past {
                        return false;
                    }
                    let Some(i) = ids.iter().position(|id| *id == lid) else {
                        return false;
                    };
                    if i + 1 >= ids.len() {
                        return false;
                    }
                    lid = ids[i + 1];
                    eid = 0;
                    match self.ml.read_entry(lid, eid).await {
                        Ok(p) => p,
                        Err(_) => return false,
                    }
                }
            };
            (
                Delivered {
                    ledger_id: lid,
                    entry_id: eid,
                    payload,
                    redelivery: 0,
                    batch_index: None,
                },
                DispatchSrc::Ledger,
            )
        };

        // Expand packed ledger/redelivery payloads once (batch_tail items are already single msgs).
        if !matches!(src, DispatchSrc::BatchTail) {
            match om_wire::try_unpack_entry_payload(&d.payload) {
                Ok(Some(parts)) if !parts.is_empty() => {
                    let lid = d.ledger_id;
                    let eid = d.entry_id;
                    let red = d.redelivery;
                    let mut msgs = parts.into_iter().enumerate().map(|(i, p)| Delivered {
                        ledger_id: lid,
                        entry_id: eid,
                        payload: p,
                        redelivery: red,
                        batch_index: Some(i as u32),
                    });
                    d = msgs.next().expect("parts non-empty");
                    let rest: std::collections::VecDeque<_> = msgs.collect();
                    if !rest.is_empty() {
                        let mut st = self.state.lock();
                        for r in rest.into_iter().rev() {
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
        let route_payload = d.payload.clone();

        let tx = {
            let mut st = self.state.lock();
            let mode = st.mode.clone();
            let chosen = match mode.as_str() {
                modes::EXCLUSIVE | modes::FAILOVER => {
                    st.active_consumer().filter(|c| c.lock().permits > 0)
                }
                modes::KEY_SHARED => pick_key_shared(&st, fnv1a32(&route_payload)),
                _ => pick_shared(&mut st),
            };
            let Some(c) = chosen else {
                st.requeue_undelivered(src, d);
                return false;
            };
            let tx = {
                let mut g = c.lock();
                if g.permits <= 0 {
                    st.requeue_undelivered(src, d);
                    return false;
                }
                g.permits -= 1;
                g.started = true;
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
            if mode == modes::EXCLUSIVE || mode == modes::FAILOVER {
                for x in st.values() {
                    let mut g = x.lock();
                    g.started = true;
                    g.read = pos.clone();
                }
            } else {
                st.pending.insert((lid, eid), Instant::now());
            }
            tx
        };
        let _ = tx.send(d).await;
        true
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
            Arc::new(crate::inject::FaultInject::from_env()),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
        ));
        Some(Dispatcher::new(ml, mode))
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
}
