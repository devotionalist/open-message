//! Metered metadata [`RawStore`] wrapper (design/32 §7.2 Meta).
//!
//! Every Broker get/cas/delete/list is counted here so typed Ownership / Cursor /
//! Index helpers do not each need their own scrape hooks. Topic keys are never
//! used as Prometheus labels.

use crate::metrics::BrokerMetrics;
use async_trait::async_trait;
use om_admin::meta_op;
use om_metadata::{Error, RawStore, Result};
use std::sync::Arc;
use std::time::Instant;

/// [`RawStore`] that records RED series on [`BrokerMetrics`].
pub struct MeteredRawStore {
    inner: Arc<dyn RawStore>,
    metrics: Arc<BrokerMetrics>,
}

impl MeteredRawStore {
    /// Wrap `inner` so subsequent RawStore calls update Broker Meta series.
    ///
    /// Steps: store the inner store and metrics handle for later observe-on-return.
    pub fn new(inner: Arc<dyn RawStore>, metrics: Arc<BrokerMetrics>) -> Self {
        Self { inner, metrics }
    }
}

#[async_trait]
impl RawStore for MeteredRawStore {
    /// Time one Meta get and record success or a non-miss error.
    ///
    /// Steps:
    /// 1. Start a timer and call the inner store.
    /// 2. Always observe `om_meta_latency_seconds{op="get"}` and increment `om_meta_ops_total`.
    /// 3. On error other than `NotFound`, increment `om_meta_errors_total{op,code}`.
    ///
    /// `NotFound` is a miss, not a Meta outage, so it is not an error series.
    async fn get(&self, key: &str) -> Result<(Vec<u8>, u64)> {
        let start = Instant::now();
        let out = self.inner.get(key).await;
        self.metrics
            .observe_meta(meta_op::GET, start.elapsed(), out.as_ref().err());
        out
    }

    /// Time one Meta CAS and record success or a classified error.
    ///
    /// Steps: same observe path as [`Self::get`] with `op="cas"`.
    /// `VersionConflict` / `CasRejected` / `ShardMoving` / `Unavailable` are errors.
    async fn cas(&self, key: &str, expect_version: u64, value: Vec<u8>) -> Result<u64> {
        let start = Instant::now();
        let out = self.inner.cas(key, expect_version, value).await;
        self.metrics
            .observe_meta(meta_op::CAS, start.elapsed(), out.as_ref().err());
        out
    }

    /// Time one Meta delete and record success or a classified error.
    ///
    /// Steps: same observe path as [`Self::get`] with `op="delete"`.
    async fn delete(&self, key: &str, expect_version: u64) -> Result<()> {
        let start = Instant::now();
        let out = self.inner.delete(key, expect_version).await;
        self.metrics
            .observe_meta(meta_op::DELETE, start.elapsed(), out.as_ref().err());
        out
    }

    /// Time one Meta prefix list and record success or a classified error.
    ///
    /// Steps: same observe path as [`Self::get`] with `op="list"`.
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let start = Instant::now();
        let out = self.inner.list_prefix(prefix).await;
        self.metrics
            .observe_meta(meta_op::LIST, start.elapsed(), out.as_ref().err());
        out
    }

    /// Time one Meta prefix value scan and record success or a classified error.
    ///
    /// Steps: same observe path as [`Self::list_prefix`] with `op="list"`.
    async fn scan_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>, u64)>> {
        let start = Instant::now();
        let out = self.inner.scan_prefix(prefix).await;
        self.metrics
            .observe_meta(meta_op::LIST, start.elapsed(), out.as_ref().err());
        out
    }
}

/// Map a metadata error onto a scrape `code`, or `None` when the miss is expected.
///
/// Steps:
/// 1. `NotFound` → no error series.
/// 2. `VersionConflict` / `CasRejected` / `ShardMoving` keep those codes.
/// 3. Any other failure is `Unavailable` (timeout, disconnect, transport).
pub fn meta_error_code(err: &Error) -> Option<&'static str> {
    match err {
        Error::NotFound => None,
        Error::VersionConflict => Some(om_admin::meta_code::VERSION_CONFLICT),
        Error::CasRejected => Some(om_admin::meta_code::CAS_REJECTED),
        Error::ShardMoving => Some(om_admin::meta_code::SHARD_MOVING),
        Error::Other(_) => Some(om_admin::meta_code::UNAVAILABLE),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::BrokerMetrics;
    use om_admin::prom_broker as names;
    use om_metadata::{MemoryStore, Store};

    #[tokio::test]
    async fn metered_get_miss_counts_op_without_error() {
        let metrics = Arc::new(BrokerMetrics::new());
        let store = Store::new(
            Arc::new(MeteredRawStore::new(
                Arc::new(MemoryStore::new()),
                Arc::clone(&metrics),
            )),
            Arc::new(om_metadata::SystemClock),
        );
        let miss = store.raw.get("missing").await;
        assert!(matches!(miss, Err(Error::NotFound)));
        let text = metrics
            .encode(BrokerMetrics::empty_snap_for_test())
            .expect("encode");
        assert!(text.contains(names::META_OPS), "{text}");
        assert!(
            text.contains(&format!(
                "{}{{{}=\"{}\"}} 1",
                names::META_OPS,
                om_admin::labels::OP,
                meta_op::GET
            )),
            "{text}"
        );
        assert!(
            !text.contains(&format!(
                "{}{{{}=\"{}\",{}=\"{}\"}} 1",
                names::META_ERRORS,
                om_admin::labels::OP,
                meta_op::GET,
                om_admin::labels::CODE,
                om_admin::meta_code::UNAVAILABLE
            )),
            "{text}"
        );
    }
}
