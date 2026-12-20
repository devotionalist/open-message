//! Namespace publish rate and backlog limits (same rules as the Go quota package).

use parking_lot::Mutex;
use std::collections::HashMap;
use std::time::Instant;

/// Per-namespace limits; zero rate/backlog fields mean “unlimited”.
#[derive(Clone, Debug)]
pub struct Policy {
    /// Tokens refilled per second for publish admission (`<= 0` disables).
    pub publish_rate_msg: i64,
    /// Reject a single publish larger than this when `> 0`.
    pub publish_rate_byte: i64,
    /// Soft backlog ceiling in bytes when `> 0`.
    pub backlog_bytes: i64,
    /// Floor used by [`allow_scale_in`].
    pub min_brokers: i32,
    /// Namespace Create floor; `<= 0` means unset (Create uses E / cluster `MIN_BOOKIES` / ratio).
    pub min_bookies: i32,
    pub isolation_group: String,
    /// Retention after mark-delete (ms); `0` = unset.
    pub retention_ms: i64,
    /// Message TTL (ms); `0` = unset.
    pub ttl_ms: i64,
    /// Dispatch rate hint (msg/s); `<=0` unlimited.
    pub dispatch_rate_msg: i64,
    /// Persistence for new ledgers; `0` means use broker process quorum.
    pub persistence_e: u32,
    pub persistence_qw: u32,
    pub persistence_qa: u32,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            publish_rate_msg: 0,
            publish_rate_byte: 0,
            backlog_bytes: 0,
            min_brokers: 1,
            min_bookies: 0,
            isolation_group: String::new(),
            retention_ms: 0,
            ttl_ms: 0,
            dispatch_rate_msg: 0,
            persistence_e: 0,
            persistence_qw: 0,
            persistence_qa: 0,
        }
    }
}

impl Policy {
    /// Map from durable Meta [`om_metadata::NamespacePolicyValue`].
    pub fn from_meta(v: &om_metadata::NamespacePolicyValue) -> Self {
        Self {
            publish_rate_msg: v.publish_rate_msg,
            publish_rate_byte: v.publish_rate_byte,
            backlog_bytes: v.backlog_bytes,
            min_brokers: v.min_brokers,
            min_bookies: v.min_bookies,
            isolation_group: v.isolation_group.clone(),
            retention_ms: v.retention_ms,
            ttl_ms: v.ttl_ms,
            dispatch_rate_msg: v.dispatch_rate_msg,
            persistence_e: v.persistence_e,
            persistence_qw: v.persistence_qw,
            persistence_qa: v.persistence_qa,
        }
    }

    /// Convert to durable Meta value for Admin PUT.
    pub fn to_meta(&self) -> om_metadata::NamespacePolicyValue {
        om_metadata::NamespacePolicyValue {
            retention_ms: self.retention_ms,
            backlog_bytes: self.backlog_bytes,
            persistence_e: self.persistence_e,
            persistence_qw: self.persistence_qw,
            persistence_qa: self.persistence_qa,
            publish_rate_msg: self.publish_rate_msg,
            publish_rate_byte: self.publish_rate_byte,
            dispatch_rate_msg: self.dispatch_rate_msg,
            ttl_ms: self.ttl_ms,
            min_brokers: self.min_brokers,
            min_bookies: self.min_bookies,
            isolation_group: self.isolation_group.clone(),
        }
    }

    /// Quorum for new ledgers: namespace persistence when fully set, else `fallback`.
    pub fn quorum_or(&self, fallback: om_ol::QuorumPolicy) -> om_ol::QuorumPolicy {
        let set = self.persistence_e > 0 && self.persistence_qw > 0 && self.persistence_qa > 0;
        if !set {
            return fallback;
        }
        om_ol::QuorumPolicy {
            e: self.persistence_e,
            qw: self.persistence_qw,
            qa: self.persistence_qa,
        }
    }

    /// Validate persistence E/Qw/Qa before durable Admin PUT.
    ///
    /// Steps:
    /// 1. All-zero → Ok (means “use broker process quorum”).
    /// 2. Otherwise require each ≥ 1 and `E >= Qw >= Qa`.
    ///
    /// Failure: partial zeros or inverted quorum (e.g. Qw=0 with E>0).
    pub fn validate_persistence(&self) -> Result<(), String> {
        let e = self.persistence_e;
        let qw = self.persistence_qw;
        let qa = self.persistence_qa;
        if e == 0 && qw == 0 && qa == 0 {
            return Ok(());
        }
        if e == 0 || qw == 0 || qa == 0 {
            return Err("persistence E/Qw/Qa must all be 0 (broker default) or all >= 1".into());
        }
        if !(e >= qw && qw >= qa) {
            return Err(format!(
                "persistence must satisfy E >= Qw >= Qa (got E={e} Qw={qw} Qa={qa})"
            ));
        }
        Ok(())
    }
}

/// Token-bucket + backlog counters for one namespace.
struct NsState {
    tokens: f64,
    last: Option<Instant>,
    backlog: i64,
}

/// In-memory namespace limiter consulted on the produce path.
pub struct Limiter {
    policies: Mutex<HashMap<String, Policy>>,
    state: Mutex<HashMap<String, NsState>>,
}

impl Limiter {
    /// Empty limiter with no policies or namespace state yet.
    ///
    /// Steps: allocate empty policy and state maps under mutexes.
    pub fn new() -> Self {
        Self {
            policies: Mutex::new(HashMap::new()),
            state: Mutex::new(HashMap::new()),
        }
    }

    /// Install or replace the policy for `ns`.
    ///
    /// Steps: lock policies → insert/overwrite `ns`.
    pub fn set_policy(&self, ns: &str, p: Policy) {
        self.policies.lock().insert(ns.to_string(), p);
    }

    /// Policy for `ns`, or [`Policy::default`] when unset.
    ///
    /// Steps: lock policies → clone entry or return default (unlimited).
    pub fn policy(&self, ns: &str) -> Policy {
        self.policies.lock().get(ns).cloned().unwrap_or_default()
    }

    /// Stored policy for `ns`, if the cache has an entry.
    ///
    /// Steps: lock policies → clone the entry when present.
    ///
    /// Returns `None` on cache miss so callers can treat unset `MinBookies` as no extra Create floor.
    pub fn get_policy(&self, ns: &str) -> Option<Policy> {
        self.policies.lock().get(ns).cloned()
    }

    /// Purpose: Consume one message token (and enforce per-message byte cap when set).
    ///
    /// Steps:
    /// 1. Load policy; if `publish_rate_msg <= 0`, admit unconditionally.
    /// 2. Ensure a namespace [`NsState`] exists; refill tokens by elapsed seconds × rate, capped at rate.
    /// 3. Reject when fewer than 1.0 tokens are available.
    /// 4. Reject when `publish_rate_byte > 0` and `bytes` exceeds that cap (tokens unchanged beyond refill).
    /// 5. Otherwise decrement one token and admit.
    pub fn allow_publish(&self, ns: &str, bytes: usize) -> bool {
        let p = self.policy(ns);
        if p.publish_rate_msg <= 0 {
            return true;
        }
        let mut st = self.state.lock();
        let slot = st.entry(ns.to_string()).or_insert(NsState {
            tokens: 0.0,
            last: None,
            backlog: 0,
        });
        let now = Instant::now();
        let mut tok = match slot.last {
            None => p.publish_rate_msg as f64,
            Some(last) => {
                let add = now.duration_since(last).as_secs_f64() * p.publish_rate_msg as f64;
                (slot.tokens + add).min(p.publish_rate_msg as f64)
            }
        };
        slot.last = Some(now);
        if tok < 1.0 {
            slot.tokens = tok;
            return false;
        }
        if p.publish_rate_byte > 0 && bytes as i64 > p.publish_rate_byte {
            slot.tokens = tok;
            return false;
        }
        tok -= 1.0;
        slot.tokens = tok;
        true
    }

    /// Purpose: Adjust the soft backlog counter after a successful produce.
    ///
    /// Steps:
    /// 1. Ensure namespace state exists.
    /// 2. Add `delta` (typically payload length) to `backlog`.
    pub fn add_backlog(&self, ns: &str, delta: i64) {
        let mut st = self.state.lock();
        let slot = st.entry(ns.to_string()).or_insert(NsState {
            tokens: 0.0,
            last: None,
            backlog: 0,
        });
        slot.backlog += delta;
    }

    /// Purpose: True when backlog is under the policy ceiling (or unlimited).
    ///
    /// Steps:
    /// 1. If `backlog_bytes <= 0`, treat as unlimited and return true.
    /// 2. Otherwise compare stored backlog against the ceiling (missing state ⇒ true).
    pub fn backlog_ok(&self, ns: &str) -> bool {
        let p = self.policy(ns);
        if p.backlog_bytes <= 0 {
            return true;
        }
        self.state
            .lock()
            .get(ns)
            .map(|s| s.backlog < p.backlog_bytes)
            .unwrap_or(true)
    }

    /// Current produce backlog bytes for `ns`, or `0` when unset.
    ///
    /// Steps: lock state → read `backlog` or return 0.
    pub fn backlog(&self, ns: &str) -> i64 {
        self.state
            .lock()
            .get(ns)
            .map(|s| s.backlog)
            .unwrap_or(0)
    }
}

/// Purpose: Whether scale-in would leave at least `policy.min_brokers` (default 1).
///
/// Steps:
/// 1. Treat `min_brokers <= 0` as 1.
/// 2. Return true iff `brokers_after >= min`.
pub fn allow_scale_in(policy: &Policy, brokers_after: i32) -> bool {
    let min = if policy.min_brokers <= 0 {
        1
    } else {
        policy.min_brokers
    };
    brokers_after >= min
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistence_all_zero_ok() {
        assert!(Policy::default().validate_persistence().is_ok());
    }

    #[test]
    fn persistence_rejects_partial_zero() {
        let mut p = Policy::default();
        p.persistence_e = 3;
        p.persistence_qw = 0;
        p.persistence_qa = 2;
        assert!(p.validate_persistence().is_err());
    }

    #[test]
    fn persistence_requires_e_ge_qw_ge_qa() {
        let mut p = Policy::default();
        p.persistence_e = 2;
        p.persistence_qw = 3;
        p.persistence_qa = 2;
        assert!(p.validate_persistence().is_err());
        p.persistence_e = 3;
        p.persistence_qw = 3;
        p.persistence_qa = 2;
        assert!(p.validate_persistence().is_ok());
    }
}
