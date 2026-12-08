//! Density alerts and split suggestions (same role as the Go LoadManager).

use parking_lot::Mutex;
use serde::Serialize;

/// Recorded when a broker's loaded topic count exceeds the density threshold.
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

/// Tracks topic density and emits unload/split hints for operators.
pub struct LoadManager {
    max_topics: i32,
    alerts: Mutex<Vec<Alert>>,
}

impl LoadManager {
    /// Purpose: Create a load manager with a topic-density threshold.
    ///
    /// Steps:
    /// 1. If `max_topics == 0`, fall back to 100.
    /// 2. Start with an empty alert list.
    pub fn new(max_topics: i32) -> Self {
        Self {
            max_topics: if max_topics == 0 { 100 } else { max_topics },
            alerts: Mutex::new(Vec::new()),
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
            at_unix_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0),
            broker: broker_id.into(),
            topics: topic_count,
            message: "bundle density high; suggest unload/split".into(),
        });
    }

    /// Snapshot of recorded density alerts.
    ///
    /// Steps: lock alert list → clone vector for admin/HTTP readers.
    pub fn alerts(&self) -> Vec<Alert> {
        self.alerts.lock().clone()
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
