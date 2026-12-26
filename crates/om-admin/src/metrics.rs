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
    /// Tenant name. Used only on `/metrics/topics`, never on default `/metrics`.
    pub const TENANT: &str = "tenant";
    /// Namespace name. Used only on `/metrics/topics`.
    pub const NAMESPACE: &str = "namespace";
    /// Topic leaf name. Used only on `/metrics/topics`.
    pub const TOPIC: &str = "topic";
}

/// Broker `/metrics/topics` series. Labels: `tenant`, `namespace`, `topic`.
pub mod topic {
    pub const PRODUCE_OK: &str = "om_topic_produce_ok_total";
    pub const PRODUCE_ERR: &str = "om_topic_produce_err_total";
    pub const PRODUCE_BYTES: &str = "om_topic_produce_bytes_total";
    pub const CONSUME_MESSAGES: &str = "om_topic_consume_messages_total";
    pub const CONSUME_BYTES: &str = "om_topic_consume_bytes_total";
    pub const ACKS: &str = "om_topic_ack_total";
    pub const NACKS: &str = "om_topic_nack_total";
    pub const REDELIVER: &str = "om_topic_redeliver_total";
    pub const IDEMPOTENT_HIT: &str = "om_topic_idempotent_hit_total";
    pub const QUOTA_EXCEEDED: &str = "om_topic_quota_exceeded_total";
    pub const LOADED: &str = "om_topic_loaded";
    pub const READY: &str = "om_topic_ready";
    pub const SUBSCRIPTIONS: &str = "om_topic_subscriptions";
    pub const UNACKED: &str = "om_topic_unacked";
    pub const PREFETCH: &str = "om_topic_prefetch";
    /// Max subscription lag (entries after mark-delete) on this topic.
    pub const BACKLOG_MESSAGES: &str = "om_topic_backlog_messages";
    /// Ledgers still on the topic Index chain.
    pub const LEDGERS: &str = "om_topic_ledgers";
    /// CLOSED ledgers still on the Index (chain members that are not OPEN).
    pub const CLOSED_LEDGERS: &str = "om_topic_closed_ledgers";
    /// Current OPEN ledger id (`0` when the Index has no OPEN).
    pub const OPEN_LEDGER_ID: &str = "om_topic_open_ledger_id";
    /// OPEN last confirmed entry id (`-1` when unknown, empty, or no OPEN).
    pub const OPEN_LAC: &str = "om_topic_open_lac";
    /// OPEN entry count (`lac+1` when lac >= 0, else 0). Size roll uses this.
    pub const OPEN_ENTRIES: &str = "om_topic_open_entries";
}

/// Broker `/metrics/topics` namespace series. Labels: `tenant`, `namespace`.
pub mod ns {
    pub const TOPICS: &str = "om_ns_topics";
    pub const BACKLOG_BYTES: &str = "om_ns_backlog_bytes";
    pub const BACKLOG_LIMIT: &str = "om_ns_backlog_limit_bytes";
    pub const PRODUCE_OK: &str = "om_ns_produce_ok_total";
    pub const PRODUCE_ERR: &str = "om_ns_produce_err_total";
    pub const PRODUCE_BYTES: &str = "om_ns_produce_bytes_total";
    pub const CONSUME_MESSAGES: &str = "om_ns_consume_messages_total";
    pub const CONSUME_BYTES: &str = "om_ns_consume_bytes_total";
    pub const UNACKED: &str = "om_ns_unacked";
    /// Sum of per-topic max subscription lag in this namespace.
    pub const BACKLOG_MESSAGES: &str = "om_ns_backlog_messages";
    /// Index ledger count summed over namespace topics.
    pub const LEDGERS: &str = "om_ns_ledgers";
}

/// Broker `/metrics/topics` tenant series. Label: `tenant`.
pub mod tenant {
    pub const NAMESPACES: &str = "om_tenant_namespaces";
    pub const TOPICS: &str = "om_tenant_topics";
    pub const PRODUCE_OK: &str = "om_tenant_produce_ok_total";
    pub const PRODUCE_ERR: &str = "om_tenant_produce_err_total";
    pub const PRODUCE_BYTES: &str = "om_tenant_produce_bytes_total";
    pub const CONSUME_MESSAGES: &str = "om_tenant_consume_messages_total";
    pub const CONSUME_BYTES: &str = "om_tenant_consume_bytes_total";
    pub const UNACKED: &str = "om_tenant_unacked";
    /// Sum of per-topic max subscription lag for this tenant.
    pub const BACKLOG_MESSAGES: &str = "om_tenant_backlog_messages";
    /// Index ledger count summed over tenant topics.
    pub const LEDGERS: &str = "om_tenant_ledgers";
}

/// Reason label values.
pub mod reason {
    /// Topic managed-ledger load on this owner (includes post-acquire recover).
    pub const LOAD: &str = "load";
}

/// Metadata RawStore `op` label values (low cardinality; not topic names).
pub mod meta_op {
    pub const GET: &str = "get";
    pub const CAS: &str = "cas";
    pub const DELETE: &str = "delete";
    pub const LIST: &str = "list";
}

/// Metadata error `code` label values. `NotFound` is omitted: misses are normal.
pub mod meta_code {
    pub const VERSION_CONFLICT: &str = "VersionConflict";
    pub const CAS_REJECTED: &str = "CasRejected";
    pub const SHARD_MOVING: &str = "ShardMoving";
    pub const UNAVAILABLE: &str = "Unavailable";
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
    /// Unreferenced OL ledgers observed by the full Index reconcile job.
    pub const ORPHAN_PENDING: &str = "om_orphan_pending";
    /// Index ledger ids with no OL LedgerMeta, from the same reconcile job.
    pub const INDEX_LEDGER_MISSING_OL: &str = "om_index_ledger_missing_ol";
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
    pub const WIRE_ERRORS: &str = "om_wire_errors_total";
    pub const WIRE_LATENCY: &str = "om_wire_latency_seconds";
    pub const PRODUCE_BYTES: &str = "om_produce_bytes_total";
    pub const CONSUME_BYTES: &str = "om_consume_bytes_total";
    pub const CONSUME_LATENCY: &str = "om_consume_latency_seconds";
    pub const CONSUME_READ_ERRORS: &str = "om_consume_read_errors_total";
    pub const ENTRY_CACHE_HITS: &str = "om_entry_cache_hits_total";
    pub const ENTRY_CACHE_MISSES: &str = "om_entry_cache_misses_total";
    pub const ENTRY_CACHE_BYTES: &str = "om_entry_cache_bytes";
    pub const ENTRY_CACHE_ENTRIES: &str = "om_entry_cache_entries";
    pub const ACKS: &str = "om_ack_total";
    pub const NACKS: &str = "om_nack_total";
    pub const REDELIVER: &str = "om_redeliver_total";
    pub const BATCH_SEND: &str = "om_batch_send_total";
    pub const SUBSCRIPTIONS: &str = "om_broker_subscriptions";
    pub const UNACKED: &str = "om_broker_unacked";
    pub const PREFETCH: &str = "om_broker_prefetch";
    pub const RSS: &str = "om_broker_rss_bytes";
    pub const META_OPS: &str = "om_meta_ops_total";
    pub const META_ERRORS: &str = "om_meta_errors_total";
    pub const META_LATENCY: &str = "om_meta_latency_seconds";
    pub const META_UP: &str = "om_meta_up";
    pub const META_PROBE_FAIL: &str = "om_meta_probe_fail_total";
    pub const TOKIO_WORKERS: &str = "om_tokio_workers";
    pub const TOKIO_LIVE_TASKS: &str = "om_tokio_live_tasks";
    pub const TOKIO_GLOBAL_QUEUE: &str = "om_tokio_global_queue_depth";
    pub const TOKIO_BUSY_SECONDS: &str = "om_tokio_busy_seconds_total";
    pub const TOKIO_PARK: &str = "om_tokio_park_total";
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
    pub const LOOKUP_HIT: &str = "om_proxy_lookup_cache_hit_total";
    pub const LOOKUP_LATENCY: &str = "om_proxy_lookup_latency_seconds";
    pub const ERRORS: &str = "om_proxy_errors_total";
    pub const OWNER_CONNECTIONS: &str = "om_proxy_owner_connections";
    pub const RSS: &str = "om_proxy_rss_bytes";
    pub const TOKIO_WORKERS: &str = "om_proxy_tokio_workers";
    pub const TOKIO_LIVE_TASKS: &str = "om_proxy_tokio_live_tasks";
    pub const TOKIO_GLOBAL_QUEUE: &str = "om_proxy_tokio_global_queue_depth";
    pub const TOKIO_BUSY_SECONDS: &str = "om_proxy_tokio_busy_seconds_total";
    pub const TOKIO_PARK: &str = "om_proxy_tokio_park_total";
}

/// Resident set size of this process in bytes, or `0` when `/proc` is unavailable.
pub fn rss_bytes() -> i64 {
    let Ok(text) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in text.lines() {
        let Some(rest) = line.strip_prefix("VmRSS:") else {
            continue;
        };
        let kb: i64 = rest
            .split_whitespace()
            .next()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        return kb.saturating_mul(1024);
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrape_names_use_om_prefix() {
        assert!(broker::PRODUCE_REQUESTS.starts_with("om_"));
        assert!(proxy::CONNECTIONS.starts_with("om_"));
        assert!(topic::PRODUCE_OK.starts_with("om_topic_"));
        assert_eq!(TEXT_CONTENT_TYPE, "text/plain; version=0.0.4");
    }
}
