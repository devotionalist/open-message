//! Process Tokio runtime sized for modest OS thread use.
//!
//! Policy: dedicated OS thread counts stay ≤ **`2×CPU`**. Async workers use
//! `1×CPU`; the blocking pool (`spawn_blocking`) is capped at `2×CPU` so meta /
//! cold OL bridges cannot grow toward Tokio's default hundreds of blocking threads.

use std::thread;

use tokio::runtime::{Builder, Runtime};

/// Host parallelism (at least 1).
pub fn cpu_count() -> usize {
    thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(1)
        .max(1)
}

/// Cap for OS bridge / blocking pools: `2×CPU` (at least 2).
pub fn max_os_workers() -> usize {
    cpu_count().saturating_mul(2).max(2)
}

/// Build the process multi-thread runtime with capped OS threads.
///
/// Steps:
/// 1. Resolve `cpu_count` and `max_os_workers` (= `2×CPU`).
/// 2. Configure `worker_threads = cpu_count` (async schedulers).
/// 3. Configure `max_blocking_threads = 2×CPU` (spawn_blocking ceiling).
/// 4. Enable all drivers; return the runtime for `block_on`.
///
/// Failure: panics only if the Tokio builder cannot start (fatal process error).
pub fn build_capped() -> Runtime {
    let cpus = cpu_count();
    let blocking = max_os_workers();
    Builder::new_multi_thread()
        .enable_all()
        .worker_threads(cpus)
        .max_blocking_threads(blocking)
        .thread_name("tokio-rt-worker")
        .build()
        .expect("tokio runtime")
}
