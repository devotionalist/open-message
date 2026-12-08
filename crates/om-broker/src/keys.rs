//! Shared string constants for broker status, admin JSON, and internal fail tags.
//!
//! Wire protocol frame/body strings live in `om_wire::{types, err, fields}` —
//! this module covers broker-local / Admin HTTP surfaces only.

/// Lifecycle status stored in-memory and published via Meta `put_node`.
pub mod status {
    pub const SERVING: &str = "Serving";
    pub const DRAINING: &str = "Draining";
    pub const STOPPED: &str = "Stopped";
}

/// Internal `anyhow::bail!` / `contains` tags mapped to wire [`om_wire::err`] codes.
pub mod fail {
    pub const DRAINING: &str = "draining";
    pub const NOT_OWNER: &str = "not owner";
    pub const QUOTA: &str = "quota";
    pub const NOT_READY: &str = "not ready";
    pub const UNAVAILABLE: &str = "unavailable";
    pub const BUSY: &str = "busy";
    pub const TOPIC_NOT_READY: &str = "topic not ready";
}

/// Topic / bundle defaults.
pub mod topic {
    pub const DEFAULT_NS: &str = "default";
    pub const DEFAULT_BROKER_ID: &str = "broker-0";
    /// Single-bundle id until multi-bundle lands.
    pub const FULL_RANGE_BUNDLE: &str = "00000000-ffffffff";
    pub const SPLIT_LEFT: &str = "00000000-7fffffff";
    pub const SPLIT_RIGHT: &str = "80000000-ffffffff";
}

/// Broker process environment variable names.
pub mod env {
    pub const BROKER_ID: &str = "BROKER_ID";
    pub const HOSTNAME: &str = "HOSTNAME";
    pub const ADVERTISE_ADDR: &str = "ADVERTISE_ADDR";
    pub const ADVERTISE_SUFFIX: &str = "ADVERTISE_SUFFIX";
    pub const LISTEN_ADDR: &str = "LISTEN_ADDR";
    pub const ADMIN_ADDR: &str = "ADMIN_ADDR";
    pub const AUTH_TOKEN: &str = "AUTH_TOKEN";
    pub const OL_E: &str = "OL_E";
    pub const OL_QW: &str = "OL_QW";
    pub const OL_QA: &str = "OL_QA";
    pub const MIN_BOOKIES: &str = "MIN_BOOKIES";
    pub const MIN_BROKERS: &str = "MIN_BROKERS";
    pub const PERSIST_IDEM: &str = "PERSIST_IDEM";
    pub const DEFAULT_ADVERTISE_SUFFIX: &str = ":6650";
    pub const PERSIST_IDEM_TRUE: &str = "true";
    pub const PERSIST_IDEM_ONE: &str = "1";
}

/// `/admin/v1/stats` and `/metrics` JSON field names.
pub mod stats {
    pub const BROKER_ID: &str = "brokerId";
    pub const STATUS: &str = "status";
    pub const OWNED: &str = "owned";
    pub const PRODUCE_OK: &str = "produceOk";
    pub const PRODUCE_ERR: &str = "produceErr";
    pub const NOT_OWNER: &str = "notOwner";
    pub const TOPICS: &str = "topics";
    pub const IDEMPOTENT_HIT: &str = "idempotentHit";
    pub const ORPHAN_MARKED: &str = "orphanMarked";
}

/// Admin HTTP route paths.
pub mod paths {
    pub const HEALTH: &str = "/admin/v1/health";
    pub const STATS: &str = "/admin/v1/stats";
    pub const DRAIN: &str = "/admin/v1/brokers/drain";
    pub const SCALE_IN_CHECK: &str = "/admin/v1/brokers/scale-in-check";
    pub const BROKERS: &str = "/admin/v1/brokers";
    pub const TENANT: &str = "/admin/v1/tenants/{tenant}";
    pub const NAMESPACE: &str = "/admin/v1/namespaces/{ns}";
    pub const UNLOAD: &str = "/admin/v1/namespaces/{ns}/bundles/{bundle}/unload";
    pub const LOAD: &str = "/admin/v1/namespaces/{ns}/bundles/{bundle}/load";
    pub const ASSIGN_STANDBY: &str = "/admin/v1/namespaces/{ns}/bundles/{bundle}/assign-standby";
    pub const PROMOTE: &str = "/admin/v1/namespaces/{ns}/bundles/{bundle}/promote";
    pub const POLICIES: &str = "/admin/v1/namespaces/{ns}/policies";
    pub const TOPICS: &str = "/admin/v1/topics/{*path}";
    pub const LEDGER_ORPHANS: &str = "/admin/v1/ledgers/orphans";
    pub const LEDGER_DELETE: &str = "/admin/v1/ledgers/{id}/delete";
    pub const LOAD_ALERTS: &str = "/admin/v1/load/alerts";
    pub const METRICS: &str = "/metrics";
    /// Topic admin path suffix for partition ensure.
    pub const TOPIC_PARTITIONS_SUFFIX: &str = "/partitions";
    /// Topic admin path suffix for orphan reconcile.
    pub const TOPIC_ORPHANS_RECONCILE_SUFFIX: &str = "/orphans/reconcile";
    /// Topic admin path suffix for stats.
    pub const TOPIC_STATS_SUFFIX: &str = "/stats";
    /// Topic admin path suffix for force-delete (skip trim wait).
    pub const TOPIC_FORCE_SUFFIX: &str = "/force";
}

/// Admin HTTP JSON / header / query keys (non-wire).
pub mod admin {
    pub const STATUS: &str = "status";
    pub const ALLOWED: &str = "allowed";
    pub const MIN_BROKERS: &str = "minBrokers";
    pub const UNLOADED: &str = "unloaded";
    pub const STANDBY: &str = "standby";
    pub const PROMOTED: &str = "promoted";
    pub const OK: &str = "ok";
    pub const PARTITIONS: &str = "partitions";
    pub const MARKED: &str = "Marked";
    pub const ORPHANS: &str = "Orphans";
    pub const BROKER: &str = "broker";
    pub const AUTHORIZATION: &str = "Authorization";
    pub const BEARER_PREFIX: &str = "Bearer ";
    pub const QUERY_N: &str = "n";
    pub const QUERY_BROKER: &str = "broker";
    pub const QUERY_FORCE: &str = "force";
    pub const QUERY_CONFIRM: &str = "confirm";
    /// Required confirm value for force ledger delete (design/22).
    pub const CONFIRM_DELETE: &str = "delete";
    pub const LOADED: &str = "loaded";
    pub const DELETED: &str = "deleted";
    pub const CREATED: &str = "created";
    /// Admin drain response status value (`{"status":"draining"}`).
    pub const STATUS_DRAINING: &str = super::fail::DRAINING;
    pub const UNAUTHORIZED: &str = "unauthorized";
    pub const NOT_FOUND: &str = "not found";
    pub const HEALTH_OK: &str = OK;
    pub const EMPTY_JSON_ARRAY: &str = "[]";
    pub const CONFIRM_REQUIRED: &str = "confirm=delete required";
}

/// Namespace policy JSON field names (Admin PUT body; PascalCase).
///
/// Keep `#[serde(rename = ...)]` literals identical to these constants (serde
/// attributes require string literals).
pub mod policy {
    pub const PUBLISH_RATE_MSG: &str = "PublishRateMsg";
    pub const PUBLISH_RATE_BYTE: &str = "PublishRateByte";
    pub const BACKLOG_BYTES: &str = "BacklogBytes";
    pub const MIN_BROKERS: &str = "MinBrokers";
    pub const MIN_BOOKIES: &str = "MinBookies";
    pub const ISOLATION_GROUP: &str = "IsolationGroup";
    pub const RETENTION_MS: &str = "RetentionMs";
    pub const TTL_MS: &str = "TtlMs";
    pub const DISPATCH_RATE_MSG: &str = "DispatchRateMsg";
    pub const PERSISTENCE_E: &str = "PersistenceE";
    pub const PERSISTENCE_QW: &str = "PersistenceQw";
    pub const PERSISTENCE_QA: &str = "PersistenceQa";
}
