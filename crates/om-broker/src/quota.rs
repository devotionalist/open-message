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
    pub min_bookies: i32,
    pub isolation_group: String,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            publish_rate_msg: 0,
            publish_rate_byte: 0,
            backlog_bytes: 0,
            min_brokers: 1,
            min_bookies: 1,
            isolation_group: String::new(),
        }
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
        self.policies
            .lock()
            .get(ns)
            .cloned()
            .unwrap_or_default()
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
