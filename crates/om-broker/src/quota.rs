//! Namespace publish rate and backlog limits (same rules as the Go quota package).

use parking_lot::Mutex;
use std::collections::HashMap;
use std::time::Instant;

#[derive(Clone, Debug)]
pub struct Policy {
    pub publish_rate_msg: i64,
    pub publish_rate_byte: i64,
    pub backlog_bytes: i64,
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

struct NsState {
    tokens: f64,
    last: Option<Instant>,
    backlog: i64,
}

pub struct Limiter {
    policies: Mutex<HashMap<String, Policy>>,
    state: Mutex<HashMap<String, NsState>>,
}

impl Limiter {
    pub fn new() -> Self {
        Self {
            policies: Mutex::new(HashMap::new()),
            state: Mutex::new(HashMap::new()),
        }
    }

    pub fn set_policy(&self, ns: &str, p: Policy) {
        self.policies.lock().insert(ns.to_string(), p);
    }

    pub fn policy(&self, ns: &str) -> Policy {
        self.policies
            .lock()
            .get(ns)
            .cloned()
            .unwrap_or_default()
    }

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

    pub fn add_backlog(&self, ns: &str, delta: i64) {
        let mut st = self.state.lock();
        let slot = st.entry(ns.to_string()).or_insert(NsState {
            tokens: 0.0,
            last: None,
            backlog: 0,
        });
        slot.backlog += delta;
    }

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

pub fn allow_scale_in(policy: &Policy, brokers_after: i32) -> bool {
    let min = if policy.min_brokers <= 0 {
        1
    } else {
        policy.min_brokers
    };
    brokers_after >= min
}
