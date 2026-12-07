//! Coalesce cumulative acks and CasAdvance every 50ms.

use om_metadata::{position_after, Position, Store};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

pub struct CursorFlusher {
    meta: Arc<Store>,
    pend: Mutex<HashMap<String, Position>>,
    stop: tokio::sync::Notify,
    stopped: std::sync::atomic::AtomicBool,
}

impl CursorFlusher {
    pub fn new(meta: Arc<Store>) -> Arc<Self> {
        let f = Arc::new(Self {
            meta,
            pend: Mutex::new(HashMap::new()),
            stop: tokio::sync::Notify::new(),
            stopped: std::sync::atomic::AtomicBool::new(false),
        });
        let f2 = Arc::clone(&f);
        tokio::spawn(async move { f2.loop_run().await });
        f
    }

    pub fn enqueue(&self, tenant: &str, ns: &str, topic: &str, sub: &str, pos: Position) {
        let k = format!("{tenant}/{ns}/{topic}/{sub}");
        let mut g = self.pend.lock();
        if let Some(cur) = g.get(&k) {
            if position_after(&pos, cur) {
                g.insert(k, pos);
            }
        } else {
            g.insert(k, pos);
        }
    }

    pub async fn flush_now(&self) {
        self.flush_all().await;
    }

    pub fn stop(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.stop.notify_waiters();
    }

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

    async fn flush_all(&self) {
        let batch = std::mem::take(&mut *self.pend.lock());
        for (k, pos) in batch {
            let mut parts = k.splitn(4, '/');
            let (Some(tenant), Some(ns), Some(topic), Some(sub)) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            let _ = self.meta.cas_advance(tenant, ns, topic, sub, pos).await;
        }
    }
}
