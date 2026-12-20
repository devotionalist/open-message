//! E=1 loss policy: keep serving on other bookies when the unique replica is down.
//!
//! Default on. Only ledgers with `E=1` are affected; `E > 1` keeps the existing
//! recover / rereplicate behaviour. Set `OM_E1_LOSS_POLICY=false` to restore the
//! previous load/reset and recover-before-close path.

use std::time::Duration;

/// Broker-side E=1 continue-service / lost-timeout knobs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct E1LossPolicy {
    /// When false, ManagedLedger / Dispatcher ignore E=1 wait state.
    pub enabled: bool,
    /// How long to wait for the original bookie before marking the ledger lost.
    ///
    /// [`Duration::ZERO`] means never auto-mark lost (wait until the disk returns).
    pub lost_after: Duration,
}

impl Default for E1LossPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            lost_after: Duration::ZERO,
        }
    }
}

/// True when this process should apply the E=1 policy to a ledger with ensemble size `e`.
pub fn applies(policy: E1LossPolicy, ensemble_e: u32) -> bool {
    policy.enabled && ensemble_e == 1
}

/// True when a waiting E=1 ledger has exceeded `lost_after`.
pub fn timed_out(policy: E1LossPolicy, since_ms: i64, now_ms: i64) -> bool {
    if !policy.enabled || policy.lost_after.is_zero() {
        return false;
    }
    let wait_ms = policy.lost_after.as_millis() as i64;
    now_ms.saturating_sub(since_ms) >= wait_ms
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_on_applies_only_to_e1() {
        let p = E1LossPolicy::default();
        assert!(p.enabled);
        assert!(applies(p, 1));
        assert!(!applies(p, 3));
        assert!(!timed_out(p, 0, 10_000));
    }

    #[test]
    fn disabled_never_applies() {
        let p = E1LossPolicy {
            enabled: false,
            lost_after: Duration::from_secs(10),
        };
        assert!(!applies(p, 1));
        assert!(!applies(p, 3));
        assert!(!timed_out(p, 0, 20_000));
    }

    #[test]
    fn enabled_applies_only_to_e1() {
        let p = E1LossPolicy {
            enabled: true,
            lost_after: Duration::from_secs(10),
        };
        assert!(applies(p, 1));
        assert!(!applies(p, 2));
        assert!(!applies(p, 3));
        assert!(!timed_out(p, 1_000, 5_000));
        assert!(timed_out(p, 1_000, 11_000));
    }

    #[test]
    fn zero_timeout_never_marks_lost() {
        let p = E1LossPolicy {
            enabled: true,
            lost_after: Duration::ZERO,
        };
        assert!(!timed_out(p, 0, i64::MAX));
    }
}
