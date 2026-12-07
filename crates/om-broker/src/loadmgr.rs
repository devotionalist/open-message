//! Density alerts and split suggestions (same role as the Go LoadManager).

use parking_lot::Mutex;
use serde::Serialize;

#[derive(Clone, Serialize)]
pub struct Alert {
    pub at_unix_ms: i64,
    pub broker: String,
    pub topics: i32,
    pub message: String,
}

#[derive(Clone, Serialize)]
pub struct SplitSuggestion {
    pub namespace: String,
    pub bundle_id: String,
    pub left: String,
    pub right: String,
    pub reason: String,
}

pub struct LoadManager {
    max_topics: i32,
    alerts: Mutex<Vec<Alert>>,
}

impl LoadManager {
    pub fn new(max_topics: i32) -> Self {
        Self {
            max_topics: if max_topics == 0 { 100 } else { max_topics },
            alerts: Mutex::new(Vec::new()),
        }
    }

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

    pub fn alerts(&self) -> Vec<Alert> {
        self.alerts.lock().clone()
    }

    pub fn suggest_split(&self, ns: &str, bundle_id: &str) -> SplitSuggestion {
        SplitSuggestion {
            namespace: ns.into(),
            bundle_id: bundle_id.into(),
            left: "00000000-7fffffff".into(),
            right: "80000000-ffffffff".into(),
            reason: "density/load threshold".into(),
        }
    }
}
