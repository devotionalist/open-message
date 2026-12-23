//! Process Tokio runtime for Broker and Proxy.
//!
//! Uses Tokio's default multi-thread sizing so worker and blocking pools follow
//! the runtime defaults. `cpu_count` / `max_os_workers` remain available for
//! dedicated OS bridge pools that still cap at `2×CPU`.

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

/// Build the process multi-thread runtime.
///
/// Steps:
/// 1. Create a Tokio multi-thread runtime with default worker and blocking-pool sizes.
/// 2. Enable all drivers and name worker threads `tokio-rt-worker`.
/// 3. Return the runtime for `block_on`.
///
/// Failure: panics only if the Tokio builder cannot start (fatal process error).
pub fn build_capped() -> Runtime {
    Builder::new_multi_thread()
        .enable_all()
        .thread_name("tokio-rt-worker")
        .build()
        .expect("tokio runtime")
}
