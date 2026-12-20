//! Prometheus scrape names and content type (design/32 §7).
//!
//! `/metrics` is the time-series scrape face on each process metrics listen.
//! `/admin/v1/stats` stays JSON for `omctl` on Broker Admin.
//! Default labels stay low-cardinality (`code`, `reason`); topic / ledger / subscription
//! are not default labels.

/// Prometheus text exposition Content-Type.
pub const TEXT_CONTENT_TYPE: &str = "text/plain; version=0.0.4";

/// Default Proxy metrics listen when `OM_METRICS_ADDR` is unset in the Proxy binary.
pub const DEFAULT_PROXY_METRICS_ADDR: &str = ":9090";

/// Default Broker metrics listen when `OM_METRICS_ADDR` is unset in the Broker binary.
pub const DEFAULT_BROKER_METRICS_ADDR: &str = ":9091";

/// Default Broker metrics HTTP base used by ops CLI when unset.
pub const DEFAULT_BROKER_METRICS_URL: &str = "http://127.0.0.1:9091";

/// Label keys used by OM Prometheus series.
pub mod labels {
    /// Wire / produce error code (`NotOwner`, `QuotaExceeded`, …).
    pub const CODE: &str = "code";
    /// Why a bundle/topic load ran (`load`).
    pub const REASON: &str = "reason";
    /// OM wire `Header.type` (`Send`, `Ack`, `Subscribe`, …). Low cardinality.
    pub const OP: &str = "op";
}

/// Reason label values.
pub mod reason {
    /// Topic managed-ledger load on this owner (includes post-acquire recover).
    pub const LOAD: &str = "load";
}

/// Broker `/metrics` series (design/32 §7.2).
pub mod broker {
    pub const UP: &str = "om_broker_up";
    pub const READY: &str = "om_broker_ready";
    pub const OWNED_BUNDLES: &str = "om_owned_bundles";
    pub const TOPICS: &str = "om_topics";
    pub const PRODUCE_REQUESTS: &str = "om_produce_requests_total";
    pub const PRODUCE_ERRORS: &str = "om_produce_errors_total";
    pub const PRODUCE_LATENCY: &str = "om_produce_latency_seconds";
    pub const CONSUME_MESSAGES: &str = "om_consume_messages_total";
    pub const NOT_OWNER: &str = "om_not_owner_total";
    pub const FENCED: &str = "om_fenced_total";
    pub const QUOTA_EXCEEDED: &str = "om_quota_exceeded_total";
    pub const FAILOVER_DURATION: &str = "om_failover_duration_seconds";
    pub const FAILOVER: &str = "om_failover_total";
    pub const LEASE_RENEW_FAIL: &str = "om_lease_renew_fail_total";
    pub const IDEMPOTENT_HIT: &str = "om_idempotent_hit_total";
    pub const ORPHAN_MARKED: &str = "om_orphan_marked_total";
    pub const TRIM_DELETED: &str = "om_trim_deleted_total";
    pub const LEDGER_ROLLS: &str = "om_ledger_rolls_total";
    pub const BOOKIE_KNOWN: &str = "om_bookie_known";
    pub const BOOKIE_WRITABLE: &str = "om_bookie_writable";
    pub const BOOKIE_WRITABLE_HIGHWATER: &str = "om_bookie_writable_highwater";
    pub const BOOKIE_CREATE_FLOOR: &str = "om_bookie_create_floor";
    pub const CREATE_REFUSED: &str = "om_create_refused_total";
    pub const OL_APPEND_LATENCY: &str = "om_ol_append_latency_seconds";
    pub const OL_APPEND_ERRORS: &str = "om_ol_append_errors_total";
    pub const CURSOR_PENDING: &str = "om_cursor_flush_pending";
    pub const CURSOR_CAS_CONFLICT: &str = "om_cursor_cas_conflict_total";
    pub const LOAD_DENSITY_ALERT: &str = "om_load_density_alert";
    pub const CONNECTIONS: &str = "om_broker_connections";
    pub const PRODUCERS: &str = "om_broker_producers";
    pub const CONSUMERS: &str = "om_broker_consumers";
    pub const INFLIGHT_PRODUCE: &str = "om_broker_inflight_produce";
    pub const DRAINING: &str = "om_broker_draining";
    pub const WIRE_REQUESTS: &str = "om_wire_requests_total";
    pub const PRODUCE_BYTES: &str = "om_produce_bytes_total";
    pub const CONSUME_BYTES: &str = "om_consume_bytes_total";
    pub const ACKS: &str = "om_ack_total";
    pub const NACKS: &str = "om_nack_total";
    pub const REDELIVER: &str = "om_redeliver_total";
    pub const BATCH_SEND: &str = "om_batch_send_total";
}

/// Proxy `/metrics` series (design/32 §7.2).
pub mod proxy {
    pub const UP: &str = "om_proxy_up";
    pub const CONNECTIONS: &str = "om_proxy_connections";
    pub const LOOKUP_REFRESH: &str = "om_proxy_lookup_refresh_total";
    pub const LOOKUP_FAIL: &str = "om_proxy_lookup_fail_total";
    pub const UPSTREAM_ERRORS: &str = "om_proxy_upstream_errors_total";
    pub const ROSTER_REFRESH_FAIL: &str = "om_proxy_roster_refresh_fail_total";
    pub const PARTITION_PROBE_FAIL: &str = "om_proxy_partition_probe_fail_total";
    pub const FORWARD_LATENCY: &str = "om_proxy_forward_latency_seconds";
    pub const REQUESTS: &str = "om_proxy_requests_total";
    pub const REQUEST_LATENCY: &str = "om_proxy_request_latency_seconds";
    pub const PRODUCERS: &str = "om_proxy_producers";
    pub const CONSUMERS: &str = "om_proxy_consumers";
    pub const ROSTER: &str = "om_proxy_roster_brokers";
    pub const LOOKUP_CACHE: &str = "om_proxy_lookup_cache_entries";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrape_names_use_om_prefix() {
        assert!(broker::PRODUCE_REQUESTS.starts_with("om_"));
        assert!(proxy::CONNECTIONS.starts_with("om_"));
        assert_eq!(TEXT_CONTENT_TYPE, "text/plain; version=0.0.4");
    }
}
