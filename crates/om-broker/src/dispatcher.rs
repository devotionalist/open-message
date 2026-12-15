//! Exclusive / Failover / Shared / Key_Shared dispatch (same rules as the Go broker).
//!
//! One dispatcher per loaded topic reads the managed-ledger chain, applies flow
//! permits, and pushes [`Delivered`] entries to the chosen consumer channel.
//!
//! Wire `consumerId` is connection-scoped (Pulsar-style). The dispatcher indexes
//! consumers by [`Arc`] identity so two connections may reuse the same wire id.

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
    mode: String,
    /// Subscribe order; `active` / `rr` index into this list.
    cons: Vec<Arc<Mutex<ConsumerState>>>,
    /// Index of the active Failover/Exclusive consumer; `-1` when none.
    active: i32,
    /// Round-robin cursor for Shared mode.
    rr: usize,
    /// Unacked individual entries for Shared / Key_Shared.
    pending: HashMap<u64, HashSet<u64>>,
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
    /// 5. Unknown mode: replace the consumer set with this single consumer.
    /// 6. Unlock, then wake the dispatch loop.
    ///
    /// Note: identity is the `Arc`, not wire `consumerId` (Pulsar ServerCnx style).
    pub fn subscribe(&self, c: Arc<Mutex<ConsumerState>>) -> Result<(), &'static str> {
        let mut st = self.state.lock();
        let mode_in = c.lock().mode.clone();
        if st.is_empty() && !mode_in.is_empty() {
            st.mode = mode_in;
        }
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

    /// Purpose: Persist a cumulative cursor advance for the consumer's subscription.
    ///
    /// Steps:
    /// 1. Read `sub` from the consumer Arc; no-op if empty.
    /// 2. Metadata `cas_advance` to the given position (monotonic CAS).
    pub async fn ack_cumulative(
        &self,
        c: &Arc<Mutex<ConsumerState>>,
        pos: Position,
    ) -> anyhow::Result<()> {
        let sub = c.lock().sub.clone();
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
    /// 1. Under the state lock, remove `(ledger_id, entry_id)` from `pending`.
    /// 2. Read subscription name from the consumer Arc.
    /// 3. Metadata `cas_advance_individual` for durable individual-ack tracking.
    pub async fn ack_individual(
        &self,
        c: &Arc<Mutex<ConsumerState>>,
        pos: Position,
    ) -> anyhow::Result<()> {
        let sub = {
            let mut st = self.state.lock();
            if let Some(set) = st.pending.get_mut(&pos.ledger_id) {
                set.remove(&(pos.entry_id as u64));
            }
            c.lock().sub.clone()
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

    /// Purpose: Background loop that drains available entries until stopped.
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
    /// 3. Load ledger id chain; compute next `(ledger_id, entry_id)`.
    /// 4. Read the entry; on miss past end-of-ledger, advance to the next ledger id and retry once.
    /// 5. Re-lock and pick the target consumer (Exclusive/Failover active, Key_Shared, Shared RR).
    /// 6. Decrement a permit, mark started, update read cursor; Exclusive/Failover sync all; Shared tracks pending.
    /// 7. `try_send` the [`Delivered`]; on full channel, spawn a blocking send.
    async fn dispatch_one(&self) -> bool {
        let (read, started) = {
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
            let base = if st.mode == modes::EXCLUSIVE || st.mode == modes::FAILOVER {
                st.active_consumer()
            } else {
                st.get_at(0)
            };
            let Some(base) = base else {
                return false;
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
            let chosen = match mode.as_str() {
                modes::EXCLUSIVE | modes::FAILOVER => {
                    st.active_consumer().filter(|c| c.lock().permits > 0)
                }
                modes::KEY_SHARED => pick_key_shared(&st, fnv1a32(&payload)),
                _ => pick_shared(&mut st),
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
                for x in st.values() {
                    let mut g = x.lock();
                    g.started = true;
                    g.read = pos.clone();
                }
            } else if !st.is_empty() {
                let pos = c.lock().read.clone();
                if let Some(head) = st.get_at(0) {
                    let mut g = head.lock();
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
    use om_ol::{MemoryOl, QuorumPolicy};

    fn test_dispatcher(mode: &str) -> Arc<Dispatcher> {
        let meta = Arc::new(Store::with_memory());
        let ol: Arc<dyn om_ol::OlClient> = MemoryOl::qa1();
        let ml = Arc::new(ManagedLedger::new(
            "t",
            "ns",
            "topic",
            Arc::clone(&meta),
            ol,
            QuorumPolicy::default(),
        ));
        let tn = TopicName {
            tenant: "t".into(),
            namespace: "ns".into(),
            topic: "topic".into(),
        };
        Dispatcher::new(ml, meta, tn, mode)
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
        let d = test_dispatcher(modes::SHARED);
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
        let d = test_dispatcher(modes::FAILOVER);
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
        let d = test_dispatcher(modes::SHARED);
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
