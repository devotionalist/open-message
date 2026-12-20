//! Density alerts, placement hints, and semi-auto rebalance (design/05 LoadManager).

use parking_lot::Mutex;
use serde::Serialize;
use std::time::{Duration, Instant};

/// Recorded when a broker's loaded topic/bundle count exceeds a density threshold.
#[derive(Clone, Serialize)]
pub struct Alert {
    pub at_unix_ms: i64,
    pub broker: String,
    pub topics: i32,
    pub message: String,
}

/// Suggested left/right bundle range split for an overloaded namespace bundle.
#[derive(Clone, Serialize)]
pub struct SplitSuggestion {
    pub namespace: String,
    pub bundle_id: String,
    pub left: String,
    pub right: String,
    pub reason: String,
}

/// One Serving broker's live ownership weight for least-loaded placement.
#[derive(Clone, Debug)]
pub struct BrokerLoad {
    pub broker_id: String,
    pub broker_addr: String,
    pub owned_bundles: usize,
}

/// Tracks topic density, placement preference, and unload cool-down.
pub struct LoadManager {
    max_topics: i32,
    alerts: Mutex<Vec<Alert>>,
    last_rebalance: Mutex<Option<Instant>>,
    cooldown: Duration,
}

impl LoadManager {
    /// Purpose: Create a load manager with topic-density threshold and rebalance cool-down.
    ///
    /// Steps:
    /// 1. If `max_topics == 0`, fall back to 100.
    /// 2. Start with empty alerts and no prior rebalance timestamp.
    pub fn new(max_topics: i32, cooldown: Duration) -> Self {
        Self {
            max_topics: if max_topics == 0 { 100 } else { max_topics },
            alerts: Mutex::new(Vec::new()),
            last_rebalance: Mutex::new(None),
            cooldown,
        }
    }

    /// Purpose: Append an alert when `topic_count` exceeds the configured density cap.
    ///
    /// Steps:
    /// 1. No-op when `topic_count <= max_topics`.
    /// 2. Otherwise push an alert with current unix-ms timestamp and a split/unload hint message.
    pub fn observe(&self, broker_id: &str, topic_count: i32) {
        if topic_count <= self.max_topics {
            return;
        }
        self.alerts.lock().push(Alert {
            at_unix_ms: now_unix_ms(),
            broker: broker_id.into(),
            topics: topic_count,
            message: "bundle density high; suggest unload/split".into(),
        });
    }

    /// Purpose: Record a semi-auto rebalance unload decision for operators.
    ///
    /// Steps: push an alert naming the unloaded bundle and stamp last-rebalance time.
    pub fn observe_rebalance(&self, broker_id: &str, bundle: &str, owned_after_intent: usize) {
        self.alerts.lock().push(Alert {
            at_unix_ms: now_unix_ms(),
            broker: broker_id.into(),
            topics: owned_after_intent as i32,
            message: format!("semi-auto unload {bundle} for load balance"),
        });
        *self.last_rebalance.lock() = Some(Instant::now());
    }

    /// Snapshot of recorded density / rebalance alerts.
    ///
    /// Steps: lock alert list → clone vector for admin/HTTP readers.
    pub fn alerts(&self) -> Vec<Alert> {
        self.alerts.lock().clone()
    }

    /// Purpose: Whether cool-down allows another semi-auto unload.
    ///
    /// Steps: true when never rebalanced, or elapsed ≥ configured cool-down.
    pub fn can_rebalance(&self) -> bool {
        match *self.last_rebalance.lock() {
            None => true,
            Some(t) => t.elapsed() >= self.cooldown,
        }
    }

    /// Purpose: Whether `topic_count` is currently above the density cap.
    ///
    /// Steps: compare against `max_topics` (the same threshold [`Self::observe`] uses).
    /// Historical [`Self::alerts`] stay available for Admin; this is live state only.
    pub fn over_density(&self, topic_count: i32) -> bool {
        topic_count > self.max_topics
    }

    /// Purpose: Pick the least-loaded Serving broker (bundle count, then id).
    ///
    /// Steps:
    /// 1. No-op / `None` when `loads` is empty.
    /// 2. Prefer minimum `owned_bundles`; break ties with lexicographically smallest `broker_id`.
    pub fn pick_least_loaded(loads: &[BrokerLoad]) -> Option<&BrokerLoad> {
        loads.iter().min_by(|a, b| {
            a.owned_bundles
                .cmp(&b.owned_bundles)
                .then_with(|| a.broker_id.cmp(&b.broker_id))
        })
    }

    /// Purpose: Whether this broker should shed a bundle (cap or imbalance).
    ///
    /// Steps:
    /// 1. Refuse when cool-down active.
    /// 2. Unload when `local_owned > max_bundles`.
    /// 3. Else unload when `local_owned > cluster_min + 1` (spread toward cooler peers).
    pub fn should_unload(
        &self,
        local_owned: usize,
        max_bundles: usize,
        cluster_min_owned: usize,
    ) -> bool {
        if !self.can_rebalance() {
            return false;
        }
        if local_owned > max_bundles {
            return true;
        }
        local_owned > cluster_min_owned.saturating_add(1)
    }

    /// Purpose: Placeholder mid-range split of the full hash space for an overloaded bundle.
    ///
    /// Steps:
    /// 1. Echo namespace and bundle id.
    /// 2. Suggest left `00000000-7fffffff` and right `80000000-ffffffff`.
    /// 3. Attach a density/load reason string for operators.
    pub fn suggest_split(&self, ns: &str, bundle_id: &str) -> SplitSuggestion {
        SplitSuggestion {
            namespace: ns.into(),
            bundle_id: bundle_id.into(),
            left: crate::keys::topic::SPLIT_LEFT.to_string(),
            right: crate::keys::topic::SPLIT_RIGHT.to_string(),
            reason: "density/load threshold".into(),
        }
    }
}

fn now_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn least_loaded_prefers_fewer_then_id() {
        let loads = vec![
            BrokerLoad {
                broker_id: "broker-1".into(),
                broker_addr: "b1".into(),
                owned_bundles: 1,
            },
            BrokerLoad {
                broker_id: "broker-0".into(),
                broker_addr: "b0".into(),
                owned_bundles: 1,
            },
            BrokerLoad {
                broker_id: "broker-2".into(),
                broker_addr: "b2".into(),
                owned_bundles: 0,
            },
        ];
        let p = LoadManager::pick_least_loaded(&loads).unwrap();
        assert_eq!(p.broker_id, "broker-2");
        let tied = &loads[..2];
        assert_eq!(
            LoadManager::pick_least_loaded(tied).unwrap().broker_id,
            "broker-0"
        );
    }

    #[test]
    fn over_density_tracks_live_count_not_alert_history() {
        let load = LoadManager::new(2, Duration::from_secs(1));
        load.observe("broker-0", 3);
        load.observe_rebalance("broker-0", "public/default/b0", 1);
        assert!(!load.alerts().is_empty());
        assert!(load.over_density(3));
        assert!(!load.over_density(2));
        assert!(!load.over_density(1));
    }
}
