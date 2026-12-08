//! Exclusive / Failover / Shared / Key_Shared dispatch (same rules as the Go broker).
//!
//! One dispatcher per loaded topic reads the managed-ledger chain, applies flow
//! permits, and pushes [`Delivered`] entries to the chosen consumer channel.

use crate::keys::fail;
use crate::managed::ManagedLedger;
use crate::topic::TopicName;
use om_metadata::{Position, Store};
use om_wire::modes;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc;

/// One entry handed to a consumer's delivery channel (wire `Message` payload).
#[derive(Clone)]
pub struct Delivered {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub payload: Vec<u8>,
}

/// Per-consumer flow/cursor state held under a mutex inside the dispatcher.
pub struct ConsumerState {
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

struct DispState {
    mode: String,
    cons: Vec<Arc<Mutex<ConsumerState>>>,
    /// Index of the active Failover/Exclusive consumer; `-1` when none.
    active: i32,
    /// Round-robin cursor for Shared mode.
    rr: usize,
    /// Unacked individual entries for Shared / Key_Shared.
    pending: HashMap<u64, HashSet<u64>>,
}

/// Background reader that fans managed-ledger entries out to subscribed consumers.
pub struct Dispatcher {
    ml: Arc<ManagedLedger>,
    meta: Arc<Store>,
    tn: TopicName,
    state: Mutex<DispState>,
    notify: tokio::sync::Notify,
    stopped: std::sync::atomic::AtomicBool,
}

impl Dispatcher {
    /// Purpose: Construct a dispatcher and spawn its background dispatch loop.
    ///
    /// Steps:
    /// 1. Default empty `mode` to `"Exclusive"`.
    /// 2. Initialize empty consumer list, `active=0`, Shared round-robin at 0, empty pending set.
    /// 3. Spawn [`Self::loop_run`] on a Tokio task and return the shared `Arc`.
    pub fn new(ml: Arc<ManagedLedger>, meta: Arc<Store>, tn: TopicName, mode: &str) -> Arc<Self> {
        let d = Arc::new(Self {
            ml,
            meta,
            tn,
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
            }),
            notify: tokio::sync::Notify::new(),
            stopped: std::sync::atomic::AtomicBool::new(false),
        });
        let d2 = Arc::clone(&d);
        tokio::spawn(async move { d2.loop_run().await });
        d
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
    ///
    /// Steps: notify all waiters on the shared `Notify` (no state change).
    pub fn poke(&self) {
        self.notify.notify_one();
    }

    /// Purpose: Attach a consumer under the topic's subscription mode rules.
    ///
    /// Steps:
    /// 1. If this is the first consumer and it carries a mode string, adopt that mode.
    /// 2. Exclusive: reject with `"busy"` when a consumer already exists; else set as sole active.
    /// 3. Failover: append and recompute active via [`pick_active`] (lowest priority wins).
    /// 4. Shared / Key_Shared: append without changing active selection.
    /// 5. Unknown mode: replace the consumer list with this single consumer.
    /// 6. Wake the dispatch loop.
    pub fn subscribe(&self, c: Arc<Mutex<ConsumerState>>) -> Result<(), &'static str> {
        let mut st = self.state.lock();
        let mode_in = c.lock().mode.clone();
        if st.cons.is_empty() && !mode_in.is_empty() {
            st.mode = mode_in;
        }
        match st.mode.as_str() {
            modes::EXCLUSIVE => {
                if !st.cons.is_empty() {
                    return Err(fail::BUSY);
                }
                st.cons.push(c);
                st.active = 0;
            }
            modes::FAILOVER => {
                st.cons.push(c);
                pick_active(&mut st);
            }
            modes::SHARED | modes::KEY_SHARED => st.cons.push(c),
            _ => {
                st.cons = vec![c];
                st.active = 0;
            }
        }
        drop(st);
        self.notify.notify_one();
        Ok(())
    }

    /// Purpose: Detach a consumer by id and refresh Failover active selection.
    ///
    /// Steps:
    /// 1. Retain consumers whose id differs from `id`.
    /// 2. If mode is Failover, recompute `active` with [`pick_active`].
    /// 3. Wake the dispatch loop.
    pub fn unsubscribe(&self, id: u64) {
        let mut st = self.state.lock();
        st.cons.retain(|c| c.lock().id != id);
        if st.mode == modes::FAILOVER {
            pick_active(&mut st);
        }
        drop(st);
        self.notify.notify_one();
    }

    /// Purpose: Add flow permits for `consumer_id` and wake dispatch.
    ///
    /// Steps:
    /// 1. Find the matching consumer under the state lock.
    /// 2. Increment its `permits` by `n`.
    /// 3. Notify the loop so delivery resumes without waiting for the 500ms tick.
    ///
    /// Edge: unknown `consumer_id` is a no-op.
    pub fn flow(&self, consumer_id: u64, n: i32) {
        let st = self.state.lock();
        for c in &st.cons {
            let mut g = c.lock();
            if g.id == consumer_id {
                g.permits += n;
                drop(g);
                drop(st);
                self.notify.notify_one();
                return;
            }
        }
    }

    /// Purpose: Persist a cumulative cursor advance for the consumer's subscription.
    ///
    /// Steps:
    /// 1. Resolve the subscription name via [`Self::sub_of`]; no-op if the consumer is gone.
    /// 2. Metadata `cas_advance` to the given position (monotonic CAS).
    pub async fn ack_cumulative(&self, consumer_id: u64, pos: Position) -> anyhow::Result<()> {
        let sub = self.sub_of(consumer_id);
        if sub.is_empty() {
            return Ok(());
        }
        self.meta
            .cas_advance(&self.tn.tenant, &self.tn.namespace, &self.tn.topic, &sub, pos)
            .await?;
        Ok(())
    }

    /// Purpose: Clear a pending individual entry and CAS-advance the individual ack set.
    ///
    /// Steps:
    /// 1. Under the state lock, remove `(ledger_id, entry_id)` from `pending` and resolve the subscription name.
    /// 2. No-op if the consumer/subscription is unknown.
    /// 3. Metadata `cas_advance_individual` for durable individual-ack tracking.
    pub async fn ack_individual(&self, consumer_id: u64, pos: Position) -> anyhow::Result<()> {
        let sub = {
            let mut st = self.state.lock();
            if let Some(set) = st.pending.get_mut(&pos.ledger_id) {
                set.remove(&(pos.entry_id as u64));
            }
            st.cons
                .iter()
                .find(|c| c.lock().id == consumer_id)
                .map(|c| c.lock().sub.clone())
                .unwrap_or_default()
        };
        if sub.is_empty() {
            return Ok(());
        }
        self.meta
            .cas_advance_individual(
                &self.tn.tenant,
                &self.tn.namespace,
                &self.tn.topic,
                &sub,
                pos,
            )
            .await?;
        Ok(())
    }

    /// Look up the subscription name for a consumer id (empty if not attached).
    ///
    /// Steps: lock consumers map → clone `sub` for `consumer_id`, or return `""`.
    fn sub_of(&self, consumer_id: u64) -> String {
        let st = self.state.lock();
        st.cons
            .iter()
            .find(|c| c.lock().id == consumer_id)
            .map(|c| c.lock().sub.clone())
            .unwrap_or_default()
    }

    /// Purpose: Background loop that drains available entries until stopped.
    ///
    /// Steps:
    /// 1. Wait on a 500ms tick or a poke/flow/subscribe notify.
    /// 2. Exit when `stopped` is set.
    /// 3. Repeatedly call [`Self::dispatch_one`] until it returns false (idle).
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
            while self.dispatch_one().await {}
        }
    }

    /// Purpose: Deliver at most one managed-ledger entry to the mode-selected consumer.
    ///
    /// Steps:
    /// 1. Under lock, ensure consumers exist and at least one has permits (Exclusive/Failover: active consumer).
    /// 2. Snapshot the cursor head (`read` / `started`) from the active or first consumer.
    /// 3. Load ledger id chain; compute next `(ledger_id, entry_id)` (first entry if not started, else next after `read`).
    /// 4. Read the entry; on miss past end-of-ledger, advance to the next ledger id and retry once.
    /// 5. Re-lock and pick the target consumer (Exclusive/Failover active, Key_Shared hash ranges, Shared round-robin).
    /// 6. Decrement a permit, mark started, update read cursor; Exclusive/Failover sync all consumers; Shared tracks pending.
    /// 7. `try_send` the [`Delivered`]; on full channel, spawn a blocking send.
    ///
    /// Returns false when idle (no consumers, no permits, empty ledger chain, or read/selection failure).
    async fn dispatch_one(&self) -> bool {
        let (read, started) = {
            let st = self.state.lock();
            if st.cons.is_empty() {
                return false;
            }
            match st.mode.as_str() {
                modes::EXCLUSIVE | modes::FAILOVER => {
                    if st.active < 0 || st.active as usize >= st.cons.len() {
                        return false;
                    }
                    if st.cons[st.active as usize].lock().permits <= 0 {
                        return false;
                    }
                }
                _ => {
                    if !st.cons.iter().any(|c| c.lock().permits > 0) {
                        return false;
                    }
                }
            }
            let base = if st.mode == modes::EXCLUSIVE || st.mode == modes::FAILOVER {
                st.cons[st.active as usize].clone()
            } else {
                st.cons[0].clone()
            };
            let g = base.lock();
            (g.read.clone(), g.started)
        };

        let ids = match self.ml.ledger_ids().await {
            Ok(ids) if !ids.is_empty() => ids,
            _ => return false,
        };
        let (mut lid, mut eid) = if !started {
            (ids[0], 0u64)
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

        let tx = {
            let mut st = self.state.lock();
            let mode = st.mode.clone();
            let chosen: Option<Arc<Mutex<ConsumerState>>> = match mode.as_str() {
                modes::EXCLUSIVE | modes::FAILOVER => {
                    if st.active < 0 || st.active as usize >= st.cons.len() {
                        None
                    } else if st.cons[st.active as usize].lock().permits <= 0 {
                        None
                    } else {
                        Some(st.cons[st.active as usize].clone())
                    }
                }
                modes::KEY_SHARED => pick_key_shared(&st, fnv1a32(&payload)),
                _ => {
                    let n = st.cons.len();
                    if n == 0 {
                        None
                    } else {
                        let mut found = None;
                        for i in 0..n {
                            let idx = (st.rr + i) % n;
                            if st.cons[idx].lock().permits > 0 {
                                found = Some(st.cons[idx].clone());
                                st.rr = idx + 1;
                                break;
                            }
                        }
                        found
                    }
                }
            };
            let Some(c) = chosen else {
                return false;
            };
            let tx = {
                let mut g = c.lock();
                if g.permits <= 0 {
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
            if mode == modes::EXCLUSIVE || mode == modes::FAILOVER {
                let pos = c.lock().read.clone();
                for x in &st.cons {
                    let mut g = x.lock();
                    g.started = true;
                    g.read = pos.clone();
                }
            } else if !st.cons.is_empty() {
                let pos = c.lock().read.clone();
                {
                    let mut g = st.cons[0].lock();
                    g.started = true;
                    g.read = pos;
                }
                st.pending.entry(lid).or_default().insert(eid);
            }
            tx
        };
        let d = Delivered {
            ledger_id: lid,
            entry_id: eid,
            payload,
        };
        if tx.try_send(d.clone()).is_err() {
            let tx2 = tx.clone();
            tokio::spawn(async move {
                let _ = tx2.send(d).await;
            });
        }
        true
    }
}

/// Purpose: Select the Failover consumer with the lowest priority value.
///
/// Steps:
/// 1. If no consumers, set `active = -1`.
/// 2. Otherwise scan priorities and set `active` to the index of the lowest priority.
fn pick_active(st: &mut DispState) {
    if st.cons.is_empty() {
        st.active = -1;
        return;
    }
    let mut best = 0usize;
    let mut best_p = st.cons[0].lock().priority;
    for (i, c) in st.cons.iter().enumerate().skip(1) {
        let p = c.lock().priority;
        if p < best_p {
            best = i;
            best_p = p;
        }
    }
    st.active = best as i32;
}

/// Purpose: Prefer a Key_Shared consumer whose ranges cover hash `h`; fall back to hash modulo.
///
/// Steps:
/// 1. If any consumer has empty `key_ranges`, treat it as catch-all and return it.
/// 2. Else return the first consumer whose inclusive ranges cover `h` and that has permits.
/// 3. Fallback: pick `cons[h % len]` when it has permits; otherwise None.
fn pick_key_shared(st: &DispState, h: u32) -> Option<Arc<Mutex<ConsumerState>>> {
    for c in &st.cons {
        let g = c.lock();
        if g.key_ranges.is_empty() {
            return Some(Arc::clone(c));
        }
        if g.key_ranges.iter().any(|(from, to)| h >= *from && h <= *to) && g.permits > 0 {
            return Some(Arc::clone(c));
        }
    }
    if st.cons.is_empty() {
        return None;
    }
    let c = Arc::clone(&st.cons[(h as usize) % st.cons.len()]);
    if c.lock().permits <= 0 {
        return None;
    }
    Some(c)
}

/// Purpose: FNV-1a 32-bit hash used for Key_Shared sticky routing over payload bytes.
///
/// Steps:
/// 1. Start from offset basis `0x811c9dc5`.
/// 2. For each byte, XOR then multiply by the FNV prime.
fn fnv1a32(data: &[u8]) -> u32 {
    let mut h: u32 = 0x811c_9dc5;
    for b in data {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}
