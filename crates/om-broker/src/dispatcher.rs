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
use om_metadata::{Position, Store};
use om_wire::{is_packed_batch_payload, modes, unpack_stored_entry, MessageHeader};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Default prefetched ledger entries per dispatcher when `OM_DISPATCH_PREFETCH` is unset.
const DEFAULT_DISPATCH_PREFETCH: usize = 500;
/// Default prefetched payload bytes per dispatcher when `OM_DISPATCH_PREFETCH_BYTES` is unset.
const DEFAULT_DISPATCH_PREFETCH_BYTES: usize = 5 * 1024 * 1024;
/// First range-read window when no payload size is known yet. Keeps one Bookie
/// `ReadEntries` from materializing hundreds of large packed entries.
const PREFETCH_UNKNOWN_SIZE_TAKE: usize = 8;
/// Per-range OL read timeout. Large packed entries need more than a couple of seconds.
const PREFETCH_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Stay under tonic's default 4 MiB frame so a Bookie that was not rebuilt still
/// accepts one `ReadEntries` response.
const PREFETCH_RANGE_RPC_BYTES: usize = 3 * 1024 * 1024;

fn dispatch_prefetch_depth() -> usize {
    std::env::var(broker_env::DISPATCH_PREFETCH)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_DISPATCH_PREFETCH)
}

fn dispatch_prefetch_bytes() -> usize {
    std::env::var(broker_env::DISPATCH_PREFETCH_BYTES)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_DISPATCH_PREFETCH_BYTES)
}

/// Cap one `ReadEntries` window by remaining prefetch slots and bytes.
///
/// Steps:
/// 1. Start from `min(need, room_in_ledger)`, at least 1.
/// 2. When a previous payload size is known, shrink so `take * size` fits the
///    remaining prefetch bytes and [`PREFETCH_RANGE_RPC_BYTES`].
/// 3. When size is unknown, cap at [`PREFETCH_UNKNOWN_SIZE_TAKE`] so the first
///    Bookie range cannot allocate hundreds of large packed entries.
fn prefetch_take(
    need: usize,
    room_in_ledger: usize,
    remain_bytes: usize,
    last_payload_len: usize,
) -> usize {
    let mut take = need.min(room_in_ledger).max(1);
    let budget = remain_bytes.min(PREFETCH_RANGE_RPC_BYTES).max(1);
    if last_payload_len > 0 {
        let by_bytes = (budget / last_payload_len).max(1);
        take = take.min(by_bytes);
    } else {
        take = take.min(PREFETCH_UNKNOWN_SIZE_TAKE);
    }
    take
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

/// One ledger entry handed to a consumer's delivery channel (wire `Message`).
///
/// Packed `OMB1` / `OMB2` payloads stay packed: the client unpacks. Single raw /
/// `OMH1` entries are unpacked onto [`Self::header`] + business [`Self::payload`].
#[derive(Clone)]
pub struct Delivered {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub payload: bytes::Bytes,
    /// Durable message header (partitionKey / orderingKey / properties). Empty on packed deliveries.
    pub header: MessageHeader,
    /// How many times this entry has been redelivered (Nack / timeout). Client DLQ reads this count.
    pub redelivery: u32,
    /// Unused on the packed-delivery path; kept so older call sites can still construct a value.
    pub batch_index: Option<u32>,
    /// Unpacked business-message count. `0` means the payload is still the stored ledger bytes.
    pub num_messages: u32,
    /// Already-acked batch indexes to skip on redelivery (Pulsar `ack_set`).
    pub ack_set: Vec<u32>,
}

/// In-memory Shared / Key_Shared ack state for one packed entry.
#[derive(Clone, Debug, Default)]
struct BatchAck {
    num_messages: u32,
    acked: HashSet<u32>,
}

impl BatchAck {
    fn complete(&self) -> bool {
        self.num_messages > 0 && self.acked.len() as u32 >= self.num_messages
    }

    fn ack_set(&self) -> Vec<u32> {
        let mut v: Vec<u32> = self.acked.iter().copied().collect();
        v.sort_unstable();
        v
    }
}

/// Prepare a stored ledger payload for wire delivery (Pulsar-style packed push).
///
/// Steps:
/// 1. No-op when [`Delivered::num_messages`] is already set.
/// 2. Packed `OMB1`/`OMB2`: keep payload bytes, set `num_messages`, leave header empty.
/// 3. Single raw / `OMH1`: unpack onto header + business payload, `num_messages = 1`.
///
/// Returns unpack errors so the dispatcher can skip a corrupt entry.
pub(crate) fn prepare_delivered(d: &mut Delivered) -> om_wire::Result<()> {
    if d.num_messages > 0 {
        return Ok(());
    }
    if is_packed_batch_payload(&d.payload) {
        let msgs = unpack_stored_entry(&d.payload)?;
        d.num_messages = msgs.len().max(1) as u32;
        d.header = MessageHeader::default();
        d.batch_index = None;
        return Ok(());
    }
    let msgs = unpack_stored_entry(&d.payload)?;
    let Some(one) = msgs.into_iter().next() else {
        d.num_messages = 1;
        return Ok(());
    };
    d.header = one.header;
    d.payload = one.payload;
    d.num_messages = 1;
    d.batch_index = None;
    Ok(())
}

/// Unacked message count charged against Flow permits (at least 1).
fn permit_cost(d: &Delivered) -> i32 {
    let n = d.num_messages.max(1);
    let skipped = d.ack_set.len() as u32;
    n.saturating_sub(skipped).max(1) as i32
}

/// Key_Shared routing hash for one delivery.
///
/// Packed entries hash the first sub-message sticky key (else its payload). Singles
/// hash [`Delivered::header`] sticky key, else the business payload.
fn route_hash_for(d: &Delivered) -> u32 {
    if d.num_messages > 1 {
        if let Ok(msgs) = unpack_stored_entry(&d.payload) {
            if let Some(first) = msgs.first() {
                if let Some(k) = first.header.sticky_key() {
                    return fnv1a32(k);
                }
                return fnv1a32(&first.payload);
            }
        }
    }
    if let Some(k) = d.header.sticky_key() {
        fnv1a32(k)
    } else {
        fnv1a32(&d.payload)
    }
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
    /// Packed-entry batch-index acks until every index is confirmed.
    batch_acks: HashMap<(u64, u64), BatchAck>,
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
    /// Sum of [`Delivered::payload`] lengths currently in [`Self::prefetch`].
    prefetch_bytes: usize,
    /// Last packed payload length seen on this subscription; 0 until the first read.
    /// Kept after prefetch drains so the next range window can size by bytes.
    last_payload_len: usize,
    /// Nack / ackTimeout redelivery queue (front first).
    redelivery: std::collections::VecDeque<Delivered>,
    /// Unused after packed whole-entry delivery; kept so older test inits compile.
    batch_tail: std::collections::VecDeque<Delivered>,
}

/// Where a [`Delivered`] came from inside [`Dispatcher::dispatch_one`].
enum DispatchSrc {
    Redelivery,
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

    /// Put an undelivered entry back on the right queue.
    ///
    /// Steps:
    /// 1. Redelivery-sourced: push_front onto `redelivery`.
    /// 2. Ledger-sourced: push_front onto `redelivery` so a failed handoff cannot
    ///    re-read the same entry after `read_head` advanced.
    fn requeue_undelivered(&mut self, src: DispatchSrc, d: Delivered) {
        match src {
            DispatchSrc::Redelivery | DispatchSrc::Ledger => self.redelivery.push_front(d),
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
    /// Max payload bytes held in the prefetch queue.
    prefetch_byte_limit: usize,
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
                batch_acks: HashMap::new(),
                redelivery_counts: HashMap::new(),
                mark_delete: empty.clone(),
                ordered_unacked_since: None,
                ordered_redeliver_until: None,
                read_head: empty.clone(),
                read_started: false,
                fetch_head: empty,
                fetch_started: false,
                prefetch: std::collections::VecDeque::new(),
                prefetch_bytes: 0,
                last_payload_len: 0,
                redelivery: std::collections::VecDeque::new(),
                batch_tail: std::collections::VecDeque::new(),
            }),
            notify: tokio::sync::Notify::new(),
            stopped: std::sync::atomic::AtomicBool::new(false),
            ack_timeout,
            prefetch_depth: dispatch_prefetch_depth(),
            prefetch_byte_limit: dispatch_prefetch_bytes(),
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
        st.prefetch_bytes = 0;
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

    /// Purpose: Record a Shared / Key_Shared individual ack and report whether the entry is fully acked.
    ///
    /// Steps:
    /// 1. Under the state lock, look up packed `batch_acks` for `(ledger, entry)`.
    /// 2. If `batch_index` is set and the entry is packed, mark that index; return false until every index is acked.
    /// 3. If `ack_set` is non-empty, mark those indexes the same way.
    /// 4. When the entry is complete (or was a single / whole-entry ack), drop pending, batch state, and redelivery count.
    /// 5. Durable Meta write is **not** done here — caller enqueues [`CursorFlusher`] only on a true return.
    ///
    /// Hot path: memory only so Shared ack QPS does not become Meta QPS.
    /// Missing `batch_index` on a packed entry acks the **whole** entry (legacy clients).
    pub fn ack_individual_pending(
        &self,
        pos: Position,
        batch_index: Option<u32>,
        ack_set: &[u32],
    ) -> bool {
        let mut st = self.state.lock();
        let key = (pos.ledger_id, pos.entry_id as u64);
        if let Some(batch) = st.batch_acks.get_mut(&key) {
            if batch.num_messages > 1 {
                if !ack_set.is_empty() {
                    for &i in ack_set {
                        if i < batch.num_messages {
                            batch.acked.insert(i);
                        }
                    }
                } else if let Some(i) = batch_index {
                    if i < batch.num_messages {
                        batch.acked.insert(i);
                    }
                } else {
                    // Whole-entry ack (no batchIndex): treat every index as confirmed.
                    batch.acked = (0..batch.num_messages).collect();
                }
                if !batch.complete() {
                    return false;
                }
            }
        }
        st.batch_acks.remove(&key);
        st.pending.remove(&key);
        st.redelivery_counts.remove(&key);
        true
    }

    /// Purpose: Copy already-acked batch indexes for a pending packed entry.
    ///
    /// Used when redelivering so the client can skip indexes the application already acked.
    pub fn batch_ack_set(&self, ledger_id: u64, entry_id: u64) -> Vec<u32> {
        self.state
            .lock()
            .batch_acks
            .get(&(ledger_id, entry_id))
            .map(BatchAck::ack_set)
            .unwrap_or_default()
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
        // Keep `batch_acks` so the redelivery Message can attach `ackSet`.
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
        retain_batch_acks_after_cumulative(&mut st.batch_acks, &pos);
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
            // Keep batch_acks so redelivery can attach ackSet for already-acked indexes.
            out
        };
        for (lid, eid) in expired {
            match self.ml.read_entry(lid, eid).await {
                Ok(payload) => {
                    let prev = self.redelivery_count(lid, eid).unwrap_or(0);
                    let ack_set = self.batch_ack_set(lid, eid);
                    self.nack_redeliver(Delivered {
                        ledger_id: lid,
                        entry_id: eid,
                        payload,
                        header: MessageHeader::default(),
                        redelivery: prev,
                        batch_index: None,
                        num_messages: 0,
                        ack_set,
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

    /// Purpose: Deliver at most one ledger entry (redelivery or ledger) to a consumer.
    ///
    /// Steps:
    /// 1. Under lock, ensure consumers exist and at least one has permits, unless an
    ///    Exclusive / Failover ackTimeout replay is in progress (original delivery
    ///    already consumed those permits).
    /// 2. Prefer nack redelivery, else pop a prefetched ledger entry (filling prefetch when empty).
    /// 3. [`prepare_delivered`]: packed `OMB1`/`OMB2` stay packed; singles unpack onto header + payload.
    /// 4. Advance `read_head` when taking a new ledger entry.
    /// 5. Pick consumer (Key_Shared hashes first sub-message key, else payload); decrement permits by
    ///    unpacked count except for an ordered timeout replay of an already-delivered entry.
    /// 6. Shared pending stays keyed by `(ledger, entry)`; packed entries also open [`BatchAck`].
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

        // Source: redelivery → ledger read. Packed entries are not split onto batch_tail.
        let (mut d, src) = if let Some(d) = {
            let mut st = self.state.lock();
            st.redelivery.pop_front()
        } {
            (d, DispatchSrc::Redelivery)
        } else if let Some(d) = {
            let mut st = self.state.lock();
            let d = st.prefetch.pop_front();
            if let Some(ref got) = d {
                st.prefetch_bytes = st.prefetch_bytes.saturating_sub(got.payload.len());
            }
            d
        } {
            (d, DispatchSrc::Ledger)
        } else {
            self.fill_prefetch().await;
            let d = {
                let mut st = self.state.lock();
                let d = st.prefetch.pop_front();
                if let Some(ref got) = d {
                    st.prefetch_bytes = st.prefetch_bytes.saturating_sub(got.payload.len());
                }
                d
            };
            let Some(d) = d else {
                return false;
            };
            (d, DispatchSrc::Ledger)
        };

        // Namespace TTL: skip delivery and force-ack when every message in the entry is expired.
        if self.skip_expired(&d).await {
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

        if d.ack_set.is_empty() {
            d.ack_set = self.batch_ack_set(d.ledger_id, d.entry_id);
        }
        if let Err(e) = prepare_delivered(&mut d) {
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
        let route_hash = route_hash_for(&d);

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
                    g.permits -= permit_cost(&d);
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
                if d.num_messages > 1 {
                    st.batch_acks.entry((lid, eid)).or_insert_with(|| BatchAck {
                        num_messages: d.num_messages,
                        acked: d.ack_set.iter().copied().collect(),
                    });
                }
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
    /// 4. [`ManagedLedger::read_entries`] for that window (cache + async Bookie range read).
    ///    Window size uses the last packed payload length even after prefetch drains.
    ///    If a multi-entry window returns empty or errors while `eid` is still `<= last`,
    ///    retry a one-entry read before giving up.
    /// 5. Push successes in entry order and advance `fetch_head`. Stop at the first miss
    ///    or when [`Self::prefetch_byte_limit`] is reached.
    /// 6. When the fetch cursor is past LAC, roll only if a successor ledger exists; otherwise wait.
    ///
    /// Does not deliver to consumers; [`Self::dispatch_one`] pops the queue. Prefetch may run
    /// with zero permits so Flow credit can be served from memory. No-op when no consumer is attached.
    async fn fill_prefetch(&self) {
        loop {
            let (started, fetch, have, have_bytes) = {
                let st = self.state.lock();
                if st.is_empty() {
                    return;
                }
                (
                    st.fetch_started,
                    st.fetch_head.clone(),
                    st.prefetch.len(),
                    st.prefetch_bytes,
                )
            };
            if have >= self.prefetch_depth || have_bytes >= self.prefetch_byte_limit {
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
            let (remain_bytes, last_payload_len) = {
                let st = self.state.lock();
                (
                    self.prefetch_byte_limit.saturating_sub(st.prefetch_bytes),
                    st.last_payload_len,
                )
            };
            let mut take =
                prefetch_take(need, room_in_ledger, remain_bytes.max(1), last_payload_len);
            let started = Instant::now();
            let mut range =
                tokio::time::timeout(PREFETCH_READ_TIMEOUT, self.ml.read_entries(lid, eid, take))
                    .await
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("read timeout")));
            // A multi-entry window can fail or return empty while the first id is
            // still readable; retry one entry so consume does not stall at the
            // unknown-size cap.
            let window_missed = take > 1
                && match &range {
                    Ok(entries) => entries.is_empty(),
                    Err(_) => true,
                };
            if window_missed {
                tracing::warn!(
                    ledger_id = lid,
                    entry_id = eid,
                    take,
                    last,
                    error = range.as_ref().err().map(|e| e.to_string()),
                    empty = matches!(&range, Ok(entries) if entries.is_empty()),
                    "prefetch window missed; retrying one entry"
                );
                take = 1;
                range = tokio::time::timeout(
                    PREFETCH_READ_TIMEOUT,
                    self.ml.read_entries(lid, eid, take),
                )
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("read timeout")));
            }
            self.metrics.observe_consume_read(started.elapsed());
            if range.is_err() {
                self.metrics.consume_read_error();
            }
            let mut progressed = false;
            match range {
                Ok(entries) => {
                    if entries.is_empty() {
                        tracing::warn!(
                            ledger_id = lid,
                            entry_id = eid,
                            take,
                            last,
                            "prefetch read returned no entries at or before LAC"
                        );
                    }
                    let mut expect = eid;
                    for (got_id, payload) in entries {
                        if got_id != expect {
                            break;
                        }
                        let nbytes = payload.len();
                        let mut st = self.state.lock();
                        if st.prefetch.len() >= self.prefetch_depth
                            || (st.prefetch_bytes > 0
                                && st.prefetch_bytes.saturating_add(nbytes)
                                    > self.prefetch_byte_limit)
                        {
                            break;
                        }
                        st.prefetch_bytes = st.prefetch_bytes.saturating_add(nbytes);
                        st.last_payload_len = nbytes;
                        st.prefetch.push_back(Delivered {
                            ledger_id: lid,
                            entry_id: got_id,
                            payload,
                            header: MessageHeader::default(),
                            redelivery: 0,
                            batch_index: None,
                            num_messages: 0,
                            ack_set: Vec::new(),
                        });
                        st.fetch_head = Position {
                            ledger_id: lid,
                            entry_id: got_id as i64,
                        };
                        st.fetch_started = true;
                        progressed = true;
                        expect = expect.saturating_add(1);
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        ledger_id = lid,
                        entry_id = eid,
                        take,
                        last,
                        error = %e,
                        "prefetch read failed; will retry"
                    );
                    // Confirmed range miss: retry on the next tick; do not skip or roll.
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

/// True while Exclusive / Failover still has timeout-replay entries to send.
fn ordered_replay_open(st: &DispState) -> bool {
    let Some(until) = st.ordered_redeliver_until.as_ref() else {
        return false;
    };
    !st.read_started || om_metadata::position_after(until, &st.read_head) || st.read_head == *until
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
fn finish_ordered_replay_if_done(st: &mut DispState) {
    let Some(until) = st.ordered_redeliver_until.as_ref() else {
        return;
    };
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
    st.prefetch_bytes = 0;
    st.batch_tail.clear();
    st.redelivery.clear();
    st.batch_acks.clear();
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

/// Drop packed-entry batch ack state at or before `pos` after a cumulative ack.
fn retain_batch_acks_after_cumulative(acks: &mut HashMap<(u64, u64), BatchAck>, pos: &Position) {
    acks.retain(|&(lid, eid), _| {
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
            batch_acks: HashMap::new(),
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
            prefetch_bytes: 0,
            last_payload_len: 0,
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
            batch_acks: HashMap::new(),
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
            prefetch_bytes: 0,
            last_payload_len: 0,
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
            num_messages: 1,
            ack_set: Vec::new(),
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
            num_messages: 1,
            ack_set: Vec::new(),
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
    fn ordered_replay_finishes_after_packed_entry() {
        let mut st = DispState {
            mode: modes::EXCLUSIVE.into(),
            cons: vec![],
            active: 0,
            rr: 0,
            pending: HashMap::new(),
            batch_acks: HashMap::new(),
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
            prefetch_bytes: 0,
            last_payload_len: 0,
            redelivery: std::collections::VecDeque::new(),
            batch_tail: std::collections::VecDeque::from([Delivered {
                ledger_id: 3,
                entry_id: 1,
                payload: bytes::Bytes::from_static(b"tail"),
                header: MessageHeader::default(),
                redelivery: 1,
                batch_index: Some(1),
                num_messages: 1,
                ack_set: Vec::new(),
            }]),
        };
        // Packed whole-entry delivery: replay ends once read_head reaches the ceiling.
        finish_ordered_replay_if_done(&mut st);
        assert!(st.ordered_redeliver_until.is_none());
        assert!(!ordered_replay_open(&st));
    }

    #[test]
    fn prepare_delivered_keeps_packed_payload() {
        let packed = om_wire::pack_stored_entry(&[
            om_wire::StoredMessage {
                header: MessageHeader::default(),
                payload: bytes::Bytes::from_static(b"a"),
            },
            om_wire::StoredMessage {
                header: MessageHeader::default(),
                payload: bytes::Bytes::from_static(b"b"),
            },
        ])
        .unwrap();
        let mut d = Delivered {
            ledger_id: 1,
            entry_id: 2,
            payload: packed.clone().into(),
            header: MessageHeader::default(),
            redelivery: 0,
            batch_index: None,
            num_messages: 0,
            ack_set: Vec::new(),
        };
        prepare_delivered(&mut d).unwrap();
        assert_eq!(d.num_messages, 2);
        assert_eq!(d.payload.as_ref(), packed.as_slice());
        assert!(d.header.is_empty());
        assert_eq!(permit_cost(&d), 2);
        d.ack_set = vec![0];
        assert_eq!(permit_cost(&d), 1);
    }

    #[test]
    fn prepare_delivered_unpacks_single_raw() {
        let mut d = Delivered {
            ledger_id: 1,
            entry_id: 3,
            payload: bytes::Bytes::from_static(b"hello"),
            header: MessageHeader::default(),
            redelivery: 0,
            batch_index: None,
            num_messages: 0,
            ack_set: Vec::new(),
        };
        prepare_delivered(&mut d).unwrap();
        assert_eq!(d.num_messages, 1);
        assert_eq!(d.payload.as_ref(), b"hello");
        assert_eq!(permit_cost(&d), 1);
    }

    #[test]
    fn prefetch_take_caps_unknown_and_byte_budget() {
        assert_eq!(prefetch_take(500, 500, 5 * 1024 * 1024, 0), 8);
        // 128 KiB packed entries: 3 MiB RPC budget → 24 entries.
        assert_eq!(prefetch_take(500, 500, 5 * 1024 * 1024, 128 * 1024), 24);
        assert_eq!(prefetch_take(3, 10, 5 * 1024 * 1024, 128 * 1024), 3);
        assert_eq!(prefetch_take(500, 2, 5 * 1024 * 1024, 0), 2);
    }
}
