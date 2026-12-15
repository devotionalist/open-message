//! Coalesce acks and CasAdvance on a ~50ms timer.
//!
//! Wire Ack paths only enqueue in memory; the flusher batches metadata CAS so
//! ack QPS does not become Meta QPS (design/04: 刷盘与消息 QPS 解耦).

use om_metadata::{position_after, Position, Store};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

/// Background coalescer for subscription cursor advances.
pub struct CursorFlusher {
    meta: Arc<Store>,
    /// Keyed by `tenant/ns/topic/sub` → highest pending cumulative position.
    pend_cum: Mutex<HashMap<String, Position>>,
    /// Keyed by `tenant/ns/topic/sub` → pending individual ack positions.
    pend_ind: Mutex<HashMap<String, Vec<Position>>>,
    stop: tokio::sync::Notify,
    stopped: std::sync::atomic::AtomicBool,
}

impl CursorFlusher {
    /// Purpose: Construct a flusher and spawn the 50ms coalescing loop immediately.
    ///
    /// Steps:
    /// 1. Allocate empty pending maps and stop notify.
    /// 2. Spawn [`Self::loop_run`] on Tokio.
    /// 3. Return the shared `Arc` used by ack and drain paths.
    pub fn new(meta: Arc<Store>) -> Arc<Self> {
        let f = Arc::new(Self {
            meta,
            pend_cum: Mutex::new(HashMap::new()),
            pend_ind: Mutex::new(HashMap::new()),
            stop: tokio::sync::Notify::new(),
            stopped: std::sync::atomic::AtomicBool::new(false),
        });
        let f2 = Arc::clone(&f);
        tokio::spawn(async move { f2.loop_run().await });
        f
    }

    /// Purpose: Keep only the farthest cumulative position for each subscription key.
    ///
    /// Steps:
    /// 1. Build key `tenant/ns/topic/sub`.
    /// 2. If a pending position exists, replace it only when `pos` is after the current one.
    /// 3. Otherwise insert `pos` as the first pending advance for that key.
    ///
    /// Invariant: coalesce never moves a cursor backwards relative to queued positions.
    /// Hot path: memory only — no Meta I/O.
    pub fn enqueue(&self, tenant: &str, ns: &str, topic: &str, sub: &str, pos: Position) {
        let k = format!("{tenant}/{ns}/{topic}/{sub}");
        let mut g = self.pend_cum.lock();
        if let Some(cur) = g.get(&k) {
            if position_after(&pos, cur) {
                g.insert(k, pos);
            }
        } else {
            g.insert(k, pos);
        }
    }

    /// Purpose: Queue an individual ack for batched Meta flush.
    ///
    /// Steps:
    /// 1. Build key `tenant/ns/topic/sub`.
    /// 2. Append `pos` to that subscription's pending individual list.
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
        self.pend_ind.lock().entry(k).or_default().push(pos);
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
        self.stopped
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.stop.notify_waiters();
    }

    /// Purpose: Periodically flush pending cursor advances until stop is requested.
    ///
    /// Steps:
    /// 1. On each 50ms tick, call [`Self::flush_all`].
    /// 2. On stop notify: flush once more and exit.
    /// 3. Also exit if `stopped` was set between ticks (with a final flush).
    async fn loop_run(self: Arc<Self>) {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(50));
        loop {
            tokio::select! {
                _ = tick.tick() => self.flush_all().await,
                _ = self.stop.notified() => {
                    self.flush_all().await;
                    break;
                }
            }
            if self.stopped.load(std::sync::atomic::Ordering::Relaxed) {
                self.flush_all().await;
                break;
            }
        }
    }

    /// Purpose: Take pending maps and CAS-advance each subscription cursor in metadata.
    ///
    /// Steps:
    /// 1. `mem::take` cumulative and individual pending under their locks.
    /// 2. Split each key into tenant/ns/topic/sub; skip malformed keys.
    /// 3. Best-effort `cas_advance` / `cas_advance_individual` (one failure does not block others).
    async fn flush_all(&self) {
        let cum = std::mem::take(&mut *self.pend_cum.lock());
        let ind = std::mem::take(&mut *self.pend_ind.lock());
        for (k, pos) in cum {
            let Some((tenant, ns, topic, sub)) = split_key(&k) else {
                continue;
            };
            let _ = self.meta.cas_advance(tenant, ns, topic, sub, pos).await;
        }
        for (k, positions) in ind {
            let Some((tenant, ns, topic, sub)) = split_key(&k) else {
                continue;
            };
            for pos in positions {
                let _ = self
                    .meta
                    .cas_advance_individual(tenant, ns, topic, sub, pos)
                    .await;
            }
        }
    }
}

fn split_key(k: &str) -> Option<(&str, &str, &str, &str)> {
    let mut parts = k.splitn(4, '/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(t), Some(n), Some(topic), Some(sub)) => Some((t, n, topic, sub)),
        _ => None,
    }
}
