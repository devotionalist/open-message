//! Bounded Tokio worker pool: fixed workers drain a bounded mpsc queue.
//!
//! Replaces unbounded `tokio::spawn` on hot paths (produce, delayed deliver).

use std::future::Future;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};

/// Submit handle for a bounded async job pool.
#[derive(Clone)]
pub struct AsyncPool<T: Send + 'static> {
    tx: mpsc::Sender<T>,
}

impl<T: Send + 'static> AsyncPool<T> {
    /// Purpose: Start `workers` tasks that pull jobs from a channel of capacity `queue`.
    ///
    /// Steps:
    /// 1. Create an mpsc channel with `queue` slots (at least 1).
    /// 2. Wrap the single receiver in a mutex so multiple workers can poll it.
    /// 3. Spawn `workers` (at least 1) loops: lock → `recv` → run `handler` → repeat.
    /// 4. Return a cloneable [`AsyncPool`] that only exposes [`Self::submit`].
    ///
    /// When all submitters drop and the queue drains, workers exit on `None`.
    pub fn spawn<F, Fut>(workers: usize, queue: usize, handler: F) -> Self
    where
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let workers = workers.max(1);
        let queue = queue.max(1);
        let (tx, rx) = mpsc::channel::<T>(queue);
        let rx = Arc::new(Mutex::new(rx));
        let handler = Arc::new(handler);
        for _ in 0..workers {
            let rx = Arc::clone(&rx);
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                while let Some(job) = {
                    let mut g = rx.lock().await;
                    g.recv().await
                } {
                    handler(job).await;
                }
            });
        }
        Self { tx }
    }

    /// Purpose: Enqueue a job; wait when the bounded queue is full (backpressure).
    ///
    /// Steps:
    /// 1. `send` on the pool channel.
    /// 2. Return `Err` if all workers have exited (receiver dropped).
    pub async fn submit(&self, job: T) -> Result<(), mpsc::error::SendError<T>> {
        self.tx.send(job).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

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
        // Allow workers to drain after last submit.
        for _ in 0..50 {
            if done.load(Ordering::SeqCst) == 20 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(done.load(Ordering::SeqCst), 20);
    }
}
