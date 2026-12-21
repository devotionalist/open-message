//! Loom model of subscription mark-delete CAS.
//!
//! Concurrent advances must never rewind the mark. Run:
//! `RUSTFLAGS='--cfg tokio_unstable --cfg loom' cargo test -p om-loom --test cursor`
#![cfg(loom)]

use loom::sync::atomic::{AtomicU64, Ordering};
use loom::sync::Arc;
use loom::thread;
use om_loom::cas_advance;

#[test]
fn concurrent_mark_advance_never_rewinds() {
    loom::model(|| {
        let mark = Arc::new(AtomicU64::new(0));
        let a = {
            let mark = Arc::clone(&mark);
            thread::spawn(move || cas_advance(&mark, 1))
        };
        let b = {
            let mark = Arc::clone(&mark);
            thread::spawn(move || cas_advance(&mark, 2))
        };
        a.join().unwrap();
        b.join().unwrap();
        assert_eq!(mark.load(Ordering::SeqCst), 2);
    });
}
