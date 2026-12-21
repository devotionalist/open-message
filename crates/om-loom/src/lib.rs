//! Loom models for OM concurrency invariants.
//!
//! Compile and run with `--cfg loom`. Default `cargo test` skips these models
//! so the rest of the workspace does not pick up loom atomics.

/// Advance `mark` to `pos` when `pos` is strictly greater.
///
/// Steps: load; return if `pos` is not after the current mark; otherwise CAS
/// and retry on conflict. Invariant: the stored mark never decreases.
#[cfg(loom)]
pub fn cas_advance(mark: &loom::sync::atomic::AtomicU64, pos: u64) {
    use loom::sync::atomic::Ordering;
    loop {
        let cur = mark.load(Ordering::SeqCst);
        if pos <= cur {
            return;
        }
        if mark
            .compare_exchange(cur, pos, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            return;
        }
    }
}
