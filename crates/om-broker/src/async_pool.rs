//! Bounded Tokio worker pool: fixed workers + multi-consumer queue.
//!
//! Concurrency is the worker count (no per-job `spawn`). The queue mutex is only
//! held for push/pop — never across `recv`/`handler` awaits.

use parking_lot::Mutex;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

struct QueueInner<T> {
    buf: VecDeque<T>,
    cap: usize,
}

struct Shared<T> {
    inner: Mutex<QueueInner<T>>,
    /// Set when the last [`AsyncPool`] clone is dropped.
    closed: AtomicBool,
    /// Wakes workers after a push (or close).
    pushed: Notify,
    /// Wakes submitters after a pop frees a slot.
    popped: Notify,
}

impl<T> Shared<T> {
    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.pushed.notify_waiters();
        self.popped.notify_waiters();
    }

    fn try_push(&self, job: T) -> Result<(), T> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(job);
        }
        let mut g = self.inner.lock();
        if self.closed.load(Ordering::SeqCst) {
            return Err(job);
        }
        if g.buf.len() >= g.cap {
            return Err(job);
        }
        g.buf.push_back(job);
        drop(g);
        self.pushed.notify_one();
        Ok(())
    }

    /// Pop one job, or `None` if empty (caller should wait), or shut down.
    fn try_pop(&self) -> Pop<T> {
        let mut g = self.inner.lock();
        if let Some(job) = g.buf.pop_front() {
            drop(g);
            self.popped.notify_one();
            return Pop::Job(job);
        }
        if self.closed.load(Ordering::SeqCst) {
            Pop::Closed
        } else {
            Pop::Empty
        }
    }
}

enum Pop<T> {
    Job(T),
    Empty,
    Closed,
}

/// Submit handle for a bounded async job pool (cloneable).
#[derive(Clone)]
pub struct AsyncPool<T: Send + 'static> {
    shared: Arc<Shared<T>>,
}

impl<T: Send + 'static> Drop for AsyncPool<T> {
    fn drop(&mut self) {
        if Arc::strong_count(&self.shared) == 1 {
            self.shared.close();
        }
    }
}

impl<T: Send + 'static> AsyncPool<T> {
    /// Purpose: Start `workers` long-lived tasks that pull from a bounded shared queue.
    ///
    /// Steps:
    /// 1. Build a capacity-`queue` deque guarded by a short critical section.
    /// 2. Spawn `workers` loops: try pop → on empty await `pushed` → run `handler`.
    /// 3. Return a cloneable [`AsyncPool`]; last clone drop closes the queue and wakes waiters.
    ///
    /// Invariant: at most `workers` handlers run at once; the queue lock is never held
    /// across an await. Submit blocks (via `popped`) when the queue is full.
    pub fn spawn<F, Fut>(workers: usize, queue: usize, handler: F) -> Self
    where
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let workers = workers.max(1);
        let queue = queue.max(1);
        let shared = Arc::new(Shared {
            inner: Mutex::new(QueueInner {
                buf: VecDeque::with_capacity(queue),
                cap: queue,
            }),
            closed: AtomicBool::new(false),
            pushed: Notify::new(),
            popped: Notify::new(),
        });
        let handler = Arc::new(handler);
        for _ in 0..workers {
            let shared = Arc::clone(&shared);
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                loop {
                    match shared.try_pop() {
                        Pop::Job(job) => handler(job).await,
                        Pop::Closed => break,
                        Pop::Empty => shared.pushed.notified().await,
                    }
                }
            });
        }
        Self { shared }
    }

    /// Purpose: Enqueue a job; wait when the bounded queue is full (backpressure).
    ///
    /// Steps:
    /// 1. Try push under the queue lock; on success wake one worker.
    /// 2. If full, await `popped` and retry.
    /// 3. Return `Err(job)` if the pool has been closed.
    pub async fn submit(&self, job: T) -> Result<(), T> {
        let mut job = job;
        loop {
            match self.shared.try_push(job) {
                Ok(()) => return Ok(()),
                Err(j) => {
                    if self.shared.closed.load(Ordering::SeqCst) {
                        return Err(j);
                    }
                    job = j;
                    self.shared.popped.notified().await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    #[tokio::test]
    async fn bounded_workers_run_all_jobs() {
        let done = Arc::new(AtomicUsize::new(0));
        let d2 = Arc::clone(&done);
        let pool = AsyncPool::spawn(4, 8, move |_| {
            let d2 = Arc::clone(&d2);
            async move {
                d2.fetch_add(1, Ordering::SeqCst);
            }
        });
        for i in 0..20u32 {
            pool.submit(i).await.expect("submit");
        }
        for _ in 0..50 {
            if done.load(Ordering::SeqCst) == 20 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(done.load(Ordering::SeqCst), 20);
    }

    /// Fixed workers must overlap in time (not serialize on a recv mutex).
    #[tokio::test]
    async fn workers_run_concurrently() {
        let gate = Arc::new(Notify::new());
        let entered = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let e2 = Arc::clone(&entered);
        let p2 = Arc::clone(&peak);
        let g2 = Arc::clone(&gate);
        let pool = AsyncPool::spawn(4, 8, move |_| {
            let e2 = Arc::clone(&e2);
            let p2 = Arc::clone(&p2);
            let g2 = Arc::clone(&g2);
            async move {
                let n = e2.fetch_add(1, Ordering::SeqCst) + 1;
                p2.fetch_max(n, Ordering::SeqCst);
                g2.notified().await;
                e2.fetch_sub(1, Ordering::SeqCst);
            }
        });
        for i in 0..4u32 {
            pool.submit(i).await.expect("submit");
        }
        for _ in 0..50 {
            if peak.load(Ordering::SeqCst) >= 4 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            peak.load(Ordering::SeqCst) >= 4,
            "expected 4 overlapping handlers, peak={}",
            peak.load(Ordering::SeqCst)
        );
        gate.notify_waiters();
        for _ in 0..50 {
            if entered.load(Ordering::SeqCst) == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn submit_backpressures_when_queue_full() {
        let gate = Arc::new(Notify::new());
        let g2 = Arc::clone(&gate);
        let pool = AsyncPool::spawn(1, 1, move |_| {
            let g2 = Arc::clone(&g2);
            async move {
                g2.notified().await;
            }
        });
        pool.submit(1u32).await.expect("first");
        // Worker holds the only slot; fill the single queue slot.
        pool.submit(2u32).await.expect("queued");
        let submit3 = tokio::spawn({
            let pool = pool.clone();
            async move { pool.submit(3u32).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !submit3.is_finished(),
            "third submit should wait while queue is full"
        );
        gate.notify_waiters();
        submit3.await.expect("join").expect("third");
        gate.notify_waiters();
    }
}
