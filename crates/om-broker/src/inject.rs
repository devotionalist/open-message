//! Under-traffic fault injectors (design 12 §3, design 27 §3).
//!
//! Armed only when `OM_FAULT_INJECT=1` (or `true`). Admin
//! `POST /admin/v1/debug/fault` decrements per-kind counters; production
//! clusters leave the env unset so all arms are no-ops.

use crate::keys::{env, fail};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Fault kinds accepted by the debug admin API.
pub mod kind {
    pub const INDEX_CAS_FAIL: &str = "index_cas_fail";
    pub const OM_META_DOWN: &str = "om_meta_down";
    pub const OL_DOWN: &str = "ol_down";
}

/// Shared inject state for one broker process.
#[derive(Debug, Default)]
pub struct FaultInject {
    enabled: AtomicBool,
    index_cas_fail: AtomicU64,
    om_meta_down: AtomicU64,
    ol_down: AtomicU64,
}

impl FaultInject {
    /// Purpose: Build inject state with arms honored, without reading env.
    ///
    /// Steps: set `enabled`; counters start at 0. Tests use this to avoid process-wide env races.
    pub fn enabled_for_test() -> Self {
        Self {
            enabled: AtomicBool::new(true),
            ..Default::default()
        }
    }

    /// Purpose: Build inject state from `OM_FAULT_INJECT` (default off).
    ///
    /// Steps: parse env; if `1`/`true`, set `enabled`; counters start at 0.
    pub fn from_env() -> Self {
        let enabled = match std::env::var(env::FAULT_INJECT) {
            Ok(v) => v == env::PERSIST_IDEM_ONE || v.eq_ignore_ascii_case(env::PERSIST_IDEM_TRUE),
            Err(_) => false,
        };
        Self {
            enabled: AtomicBool::new(enabled),
            ..Default::default()
        }
    }

    /// Whether inject arms are honored.
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// Purpose: Arm a fault kind for `times` consumptions (requires enabled).
    ///
    /// Steps:
    /// 1. Reject if inject is disabled.
    /// 2. Store `times` into the matching counter (overwrite, not add).
    ///
    /// Failure: unknown kind → `Err`.
    pub fn arm(&self, kind: &str, times: u64) -> Result<(), String> {
        if !self.enabled() {
            return Err(fail::INJECT_DISABLED.into());
        }
        match kind {
            kind::INDEX_CAS_FAIL => self.index_cas_fail.store(times, Ordering::SeqCst),
            kind::OM_META_DOWN => self.om_meta_down.store(times, Ordering::SeqCst),
            kind::OL_DOWN => self.ol_down.store(times, Ordering::SeqCst),
            _ => return Err(format!("unknown inject kind {kind}")),
        }
        Ok(())
    }

    /// Clear all armed counters.
    pub fn clear(&self) {
        self.index_cas_fail.store(0, Ordering::SeqCst);
        self.om_meta_down.store(0, Ordering::SeqCst);
        self.ol_down.store(0, Ordering::SeqCst);
    }

    /// Snapshot remaining counts for admin GET.
    pub fn snapshot(&self) -> (bool, u64, u64, u64) {
        (
            self.enabled(),
            self.index_cas_fail.load(Ordering::SeqCst),
            self.om_meta_down.load(Ordering::SeqCst),
            self.ol_down.load(Ordering::SeqCst),
        )
    }

    fn take(counter: &AtomicU64) -> bool {
        loop {
            let cur = counter.load(Ordering::SeqCst);
            if cur == 0 {
                return false;
            }
            if counter
                .compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Consume one `index_cas_fail` arm if available.
    pub fn take_index_cas_fail(&self) -> bool {
        self.enabled() && Self::take(&self.index_cas_fail)
    }

    /// Consume one `om_meta_down` arm if available.
    pub fn take_om_meta_down(&self) -> bool {
        self.enabled() && Self::take(&self.om_meta_down)
    }

    /// Consume one `ol_down` arm if available.
    pub fn take_ol_down(&self) -> bool {
        self.enabled() && Self::take(&self.ol_down)
    }
}
