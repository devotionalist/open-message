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

/// Per-ledger produce sizes still counted until the first Ack of each entry.
///
/// Index is `entry_id`; `None` means the slot was never recorded or has already been released.
struct LedgerQuota {
    ns: String,
    sizes: Vec<Option<i64>>,
    /// Number of slots that still hold a recorded size.
    live: usize,
}

/// In-memory namespace limiter consulted on the produce path.
pub struct Limiter {
    policies: Mutex<HashMap<String, Policy>>,
    state: Mutex<HashMap<String, NsState>>,
    /// Compact unacked sizes: `(topic_fqn, ledger_id)` → per-entry bytes.
    /// Namespace backlog itself is the scalar in [`NsState::backlog`].
    unacked: Mutex<HashMap<(String, u64), LedgerQuota>>,
}

impl Limiter {
    /// Empty limiter with no policies or namespace state yet.
    ///
    /// Steps: allocate empty policy, state, and per-ledger unacked-size maps under mutexes.
    pub fn new() -> Self {
        Self {
            policies: Mutex::new(HashMap::new()),
            state: Mutex::new(HashMap::new()),
            unacked: Mutex::new(HashMap::new()),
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

    /// Purpose: Adjust the soft backlog counter after produce or Ack.
    ///
    /// Steps:
    /// 1. Ensure namespace state exists.
    /// 2. Add `delta` (payload length, or negative on Ack release) to `backlog`.
    /// 3. Floor the counter at 0 so a restart or double Ack cannot go negative.
    pub fn add_backlog(&self, ns: &str, delta: i64) {
        let mut st = self.state.lock();
        let slot = st.entry(ns.to_string()).or_insert(NsState {
            tokens: 0.0,
            last: None,
            backlog: 0,
        });
        slot.backlog = (slot.backlog + delta).max(0);
    }

    /// Purpose: Count a newly appended entry toward namespace backlog bytes.
    ///
    /// Steps:
    /// 1. Store `bytes` in the `(topic, ledger)` size vector at `entry_id`.
    /// 2. If that slot was already live, keep the first size and do not add again.
    /// 3. Add `bytes` to the namespace backlog counter after the map lock is released.
    ///
    /// Idempotent produce hits skip this path at the caller; a duplicate record is a no-op.
    pub fn record_produce(&self, ns: &str, topic: &str, ledger_id: u64, entry_id: u64, bytes: i64) {
        let Ok(idx) = usize::try_from(entry_id) else {
            return;
        };
        let added = {
            let mut map = self.unacked.lock();
            let slot = map
                .entry((topic.to_string(), ledger_id))
                .or_insert_with(|| LedgerQuota {
                    ns: ns.to_string(),
                    sizes: Vec::new(),
                    live: 0,
                });
            if idx >= slot.sizes.len() {
                slot.sizes.resize(idx + 1, None);
            }
            if slot.sizes[idx].is_some() {
                false
            } else {
                slot.sizes[idx] = Some(bytes);
                slot.live = slot.live.saturating_add(1);
                true
            }
        };
        if added {
            self.add_backlog(ns, bytes);
        }
    }

    /// Purpose: Subtract one physical entry from namespace backlog after it is acked.
    ///
    /// Steps:
    /// 1. Take the recorded size for `(topic, ledger, entry)` and clear that slot.
    /// 2. Missing / already-cleared slot is a no-op (duplicate Ack, restart, or never recorded).
    /// 3. Drop the ledger record when no live slots remain.
    /// 4. Subtract the stored bytes; [`Self::add_backlog`] floors the counter at 0.
    ///
    /// The first Ack of any subscription releases the entry so multi-sub Acks cannot
    /// double-subtract.
    pub fn release_acked_entry(&self, topic: &str, ledger_id: u64, entry_id: i64) {
        let Some(released) = self.take_entry(topic, ledger_id, entry_id) else {
            return;
        };
        self.add_backlog(&released.0, -released.1);
    }

    /// Purpose: Subtract every recorded entry on `topic` at or before a cumulative Ack.
    ///
    /// Steps:
    /// 1. For each ledger of `topic`, release live slots with `ledger_id < cum_ledger`,
    ///    or `ledger_id == cum_ledger` and `entry_id <= cum_entry`.
    /// 2. Apply the collected `(ns, bytes)` totals after the map lock is released.
    ///
    /// Ledger ids are globally increasing, so numeric id order matches chain order.
    /// Walk cost is the topic's live ledger records, not one lookup per historical key scan
    /// of a global per-entry map.
    pub fn release_acked_cumulative(&self, topic: &str, cum_ledger: u64, cum_entry: i64) {
        let released = {
            let mut map = self.unacked.lock();
            let mut out: Vec<(String, i64)> = Vec::new();
            let mut empty: Vec<(String, u64)> = Vec::new();
            for ((t, lid), slot) in map.iter_mut() {
                if t != topic {
                    continue;
                }
                let end = if *lid < cum_ledger {
                    slot.sizes.len() as i64 - 1
                } else if *lid == cum_ledger {
                    cum_entry
                } else {
                    continue;
                };
                if end < 0 {
                    continue;
                }
                let last = (end as usize).min(slot.sizes.len().saturating_sub(1));
                if slot.sizes.is_empty() {
                    continue;
                }
                for slot_size in slot.sizes.iter_mut().take(last + 1) {
                    let Some(size) = slot_size.take() else {
                        continue;
                    };
                    out.push((slot.ns.clone(), size));
                    slot.live = slot.live.saturating_sub(1);
                }
                if slot.live == 0 {
                    empty.push((t.clone(), *lid));
                }
            }
            for key in empty {
                map.remove(&key);
            }
            out
        };
        for (ns, bytes) in released {
            self.add_backlog(&ns, -bytes);
        }
    }

    /// Take one live entry size out of the per-ledger vector.
    ///
    /// Steps:
    /// 1. Return `None` when `entry_id < 0`, the ledger is missing, or the slot is already empty.
    /// 2. Clear the slot, decrement `live`, and remove the ledger record when `live` hits 0.
    fn take_entry(&self, topic: &str, ledger_id: u64, entry_id: i64) -> Option<(String, i64)> {
        if entry_id < 0 {
            return None;
        }
        let idx = entry_id as usize;
        let mut map = self.unacked.lock();
        let key = (topic.to_string(), ledger_id);
        let slot = map.get_mut(&key)?;
        let size = slot.sizes.get_mut(idx).and_then(|s| s.take())?;
        slot.live = slot.live.saturating_sub(1);
        let ns = slot.ns.clone();
        if slot.live == 0 {
            map.remove(&key);
        }
        Some((ns, size))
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
        self.state.lock().get(ns).map(|s| s.backlog).unwrap_or(0)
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

    #[test]
    fn backlog_releases_once_on_first_ack() {
        let lim = Limiter::new();
        lim.record_produce(
            "public/default",
            "public/default/orders-partition-0",
            9,
            0,
            40,
        );
        lim.record_produce(
            "public/default",
            "public/default/orders-partition-0",
            9,
            1,
            10,
        );
        assert_eq!(lim.backlog("public/default"), 50);
        lim.release_acked_entry("public/default/orders-partition-0", 9, 0);
        assert_eq!(lim.backlog("public/default"), 10);
        lim.release_acked_entry("public/default/orders-partition-0", 9, 0);
        assert_eq!(lim.backlog("public/default"), 10);
        lim.release_acked_cumulative("public/default/orders-partition-0", 9, 1);
        assert_eq!(lim.backlog("public/default"), 0);
        lim.release_acked_cumulative("public/default/orders-partition-0", 9, 1);
        assert_eq!(lim.backlog("public/default"), 0);
    }

    #[test]
    fn cumulative_ack_releases_earlier_ledgers_without_per_entry_keys() {
        let lim = Limiter::new();
        let topic = "public/default/orders-partition-0";
        lim.record_produce("public/default", topic, 9, 0, 4);
        lim.record_produce("public/default", topic, 9, 1, 6);
        lim.record_produce("public/default", topic, 10, 0, 8);
        lim.record_produce("public/default", topic, 10, 1, 2);
        // Out-of-order individual ack on the later ledger must not drop the hole.
        lim.release_acked_entry(topic, 10, 1);
        assert_eq!(lim.backlog("public/default"), 18);
        lim.release_acked_cumulative(topic, 10, 0);
        assert_eq!(lim.backlog("public/default"), 0);
        assert!(lim.unacked.lock().is_empty());
    }

    #[test]
    fn duplicate_produce_record_does_not_double_count() {
        let lim = Limiter::new();
        lim.record_produce("public/default", "t", 1, 0, 7);
        lim.record_produce("public/default", "t", 1, 0, 7);
        assert_eq!(lim.backlog("public/default"), 7);
    }
}
