//! Frozen Admin HTTP tokens: paths, JSON fields, query keys, auth headers.

/// `/admin/v1/stats` JSON field names (`/metrics` is Prometheus text, not this map).
pub mod stats {
    pub const BROKER_ID: &str = "brokerId";
    pub const STATUS: &str = "status";
    /// NodeStore advertise / OM client address (`host:port`).
    pub const ADDR: &str = "addr";
    /// Peer Admin HTTP base URL when present (`http://host:8080`).
    pub const ADMIN_HTTP: &str = "adminHttp";
    pub const LAST_HEARTBEAT_AT: &str = "lastHeartbeatAt";
    pub const ISOLATION_GROUPS: &str = "isolationGroups";
    pub const OWNED: &str = "owned";
    pub const PRODUCE_OK: &str = "produceOk";
    pub const PRODUCE_ERR: &str = "produceErr";
    pub const NOT_OWNER: &str = "notOwner";
    pub const TOPICS: &str = "topics";
    pub const IDEMPOTENT_HIT: &str = "idempotentHit";
    pub const ORPHAN_MARKED: &str = "orphanMarked";
    /// Dialed bookie connections retained by RemoteOl (incl. non-writable).
    pub const BOOKIE_KNOWN: &str = "bookieKnown";
    /// Bookies eligible for new Create ensembles (registry-reconciled).
    pub const BOOKIE_WRITABLE: &str = "bookieWritable";
    /// Largest writable bookie count observed (Create capacity high-water).
    pub const BOOKIE_WRITABLE_HIGHWATER: &str = "bookieWritableHighwater";
    /// Minimum writable bookies required to Create (min_bookies and high-water ratio).
    pub const BOOKIE_CREATE_FLOOR: &str = "bookieCreateFloor";
    /// CLOSED ledgers unlinked and deleted by the trim scheduler.
    pub const TRIM_DELETED: &str = "trimDeleted";
    /// Successful size/time ledger rolls.
    pub const LEDGER_ROLLS: &str = "ledgerRolls";
}

/// Admin HTTP route paths. Axum templates stay here; concrete URLs use [`crate::url`].
pub mod paths {
    pub const HEALTH: &str = "/admin/v1/health";
    pub const STATS: &str = "/admin/v1/stats";
    pub const DRAIN: &str = "/admin/v1/brokers/drain";
    pub const SCALE_IN_CHECK: &str = "/admin/v1/brokers/scale-in-check";
    /// GET/PUT durable Create high-water (`writableHighwater`).
    pub const BOOKIE_CREATE: &str = "/admin/v1/bookies/create-highwater";
    pub const BROKERS: &str = "/admin/v1/brokers";
    pub const TENANT: &str = "/admin/v1/tenants/{tenant}";
    pub const NAMESPACE: &str = "/admin/v1/namespaces/{tenant}/{ns}";
    pub const UNLOAD: &str = "/admin/v1/namespaces/{tenant}/{ns}/bundles/{bundle}/unload";
    pub const LOAD: &str = "/admin/v1/namespaces/{tenant}/{ns}/bundles/{bundle}/load";
    pub const ASSIGN_STANDBY: &str =
        "/admin/v1/namespaces/{tenant}/{ns}/bundles/{bundle}/assign-standby";
    pub const PROMOTE: &str = "/admin/v1/namespaces/{tenant}/{ns}/bundles/{bundle}/promote";
    pub const POLICIES: &str = "/admin/v1/namespaces/{tenant}/{ns}/policies";
    pub const TOPICS: &str = "/admin/v1/topics/{*path}";
    pub const TOPIC_PREFIX: &str = "/admin/v1/topics/";
    pub const LEDGER_ORPHANS: &str = "/admin/v1/ledgers/orphans";
    pub const LEDGER_DELETE: &str = "/admin/v1/ledgers/{id}/delete";
    pub const LOAD_ALERTS: &str = "/admin/v1/load/alerts";
    /// Prometheus text on the process metrics listen (`OM_METRICS_ADDR`), not Admin.
    pub const METRICS: &str = "/metrics";
    /// Per-tenant / namespace / topic Prometheus text on the metrics listen.
    pub const METRICS_TOPICS: &str = "/metrics/topics";
    /// Tenant operational stats (local or cluster-merged).
    pub const TENANT_STATS: &str = "/admin/v1/tenants/{tenant}/stats";
    /// Namespace operational stats (local or cluster-merged).
    pub const NAMESPACE_STATS: &str = "/admin/v1/namespaces/{tenant}/{ns}/stats";
    /// Topic admin path suffix for partition ensure.
    pub const TOPIC_PARTITIONS_SUFFIX: &str = "/partitions";
    /// Topic admin path suffix for orphan reconcile.
    pub const TOPIC_ORPHANS_RECONCILE_SUFFIX: &str = "/orphans/reconcile";
    /// Topic admin path suffix for operational stats (Pulsar `topics stats`).
    pub const TOPIC_STATS_SUFFIX: &str = "/stats";
    /// Topic admin path suffix for managed-ledger chain (Pulsar `stats-internal`).
    pub const TOPIC_INTERNAL_STATS_SUFFIX: &str = "/internalStats";
    /// Topic admin path suffix for force-delete (skip trim wait).
    pub const TOPIC_FORCE_SUFFIX: &str = "/force";
    /// Infix before the subscription name on topic Admin paths.
    pub const TOPIC_SUBSCRIPTIONS_INFIX: &str = "/subscriptions/";
    /// Topic admin path suffix for SchemaStore register/get.
    pub const TOPIC_SCHEMA_SUFFIX: &str = "/schema";
    /// Debug fault inject (gated by `OM_FAULT_INJECT`).
    pub const DEBUG_FAULT: &str = "/admin/v1/debug/fault";
}

/// Topic `/stats` and `/internalStats` JSON field names (Admin).
pub mod topic_stats {
    pub const TOPIC: &str = "topic";
    pub const OWNER: &str = "owner";
    pub const BROKER_ID: &str = "brokerId";
    pub const BROKER_ADDR: &str = "brokerAddr";
    pub const EPOCH: &str = "epoch";
    pub const LEDGER_COUNT: &str = "ledgerCount";
    pub const OPEN_LEDGER_ID: &str = "openLedgerId";
    pub const OPEN_LAC: &str = "openLac";
    pub const LOADED_LOCALLY: &str = "loadedLocally";
    pub const READY: &str = "ready";
    pub const STATE: &str = "state";
    pub const LAST_CONFIRMED_ENTRY: &str = "lastConfirmedEntry";
    pub const LEDGERS: &str = "ledgers";
    pub const LEDGER_ID: &str = "ledgerId";
    pub const ENTRY_ID: &str = "entryId";
    pub const ENTRIES: &str = "entries";
    pub const SIZE: &str = "size";
    pub const OFFLOADED: &str = "offloaded";
    pub const CURSORS: &str = "cursors";
    /// `state` when an open ledger id is set.
    pub const STATE_LEDGER_OPENED: &str = "LedgerOpened";
    /// `state` when no open ledger.
    pub const STATE_NO_OPEN: &str = "NoOpen";
    pub const TENANT: &str = "tenant";
    pub const NAMESPACE: &str = "namespace";
    pub const PRODUCE_OK: &str = "produceOk";
    pub const PRODUCE_ERR: &str = "produceErr";
    pub const PRODUCE_BYTES: &str = "produceBytes";
    pub const CONSUME_MESSAGES: &str = "consumeMessages";
    pub const CONSUME_BYTES: &str = "consumeBytes";
    pub const ACK: &str = "ack";
    pub const NACK: &str = "nack";
    pub const REDELIVER: &str = "redeliver";
    pub const IDEMPOTENT_HIT: &str = "idempotentHit";
    pub const QUOTA_EXCEEDED: &str = "quotaExceeded";
    pub const SUBSCRIPTIONS: &str = "subscriptions";
    /// One subscription name in Admin delete / stats payloads.
    pub const SUBSCRIPTION: &str = "subscription";
    pub const UNACKED: &str = "unacked";
    pub const PREFETCH: &str = "prefetch";
    /// Max subscription lag in entries (Admin stats; subscription names stay nested).
    pub const BACKLOG_MESSAGES: &str = "backlogMessages";
    pub const MARK_DELETE: &str = "markDelete";
    pub const INDIVIDUAL_ACKS: &str = "individualAcks";
    pub const TOPICS: &str = "topics";
    pub const NAMESPACES: &str = "namespaces";
    /// Logical topic partition count on topic stats.
    pub const PARTITIONS: &str = "partitions";
    /// Per-physical-shard stats nested under a logical topic.
    pub const PARTITION_STATS: &str = "partitionStats";
    pub const TOPIC_COUNT: &str = "topicCount";
    pub const NAMESPACE_COUNT: &str = "namespaceCount";
    pub const BACKLOG_BYTES: &str = "backlogBytes";
    pub const BACKLOG_LIMIT: &str = "backlogLimitBytes";
    pub const PUBLISH_RATE_MSG: &str = "publishRateMsg";
    pub const SCOPE: &str = "scope";
    pub const SCOPE_LOCAL: &str = "local";
    pub const SCOPE_CLUSTER: &str = "cluster";
    pub const BROKERS: &str = "brokers";
}

/// Admin HTTP JSON / header / query keys (non-wire).
pub mod admin {
    pub const STATUS: &str = "status";
    pub const ALLOWED: &str = "allowed";
    pub const MIN_BROKERS: &str = "minBrokers";
    /// Durable / live Create high-water JSON field.
    pub const WRITABLE_HIGHWATER: &str = "writableHighwater";
    /// Live writable bookie count on GET create-highwater.
    pub const BOOKIE_WRITABLE: &str = "bookieWritable";
    /// Create refused when PUT high-water is below live writable.
    pub const HIGHWATER_BELOW_WRITABLE: &str = "writableHighwater below live bookieWritable";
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
    pub const CONTENT_TYPE: &str = "Content-Type";
    pub const APPLICATION_JSON: &str = "application/json";
    /// Hop-count guard for cross-broker Admin load forward (design/05 internal control).
    pub const FORWARD_HEADER: &str = "X-OM-Load-Forwarded";
    pub const FORWARD_VALUE: &str = "1";
    pub const QUERY_N: &str = "n";
    pub const QUERY_BROKER: &str = "broker";
    pub const QUERY_FORCE: &str = "force";
    pub const QUERY_CONFIRM: &str = "confirm";
    pub const QUERY_TENANT: &str = "tenant";
    pub const QUERY_NS: &str = "ns";
    pub const QUERY_AFTER: &str = "after";
    /// Query value that enables cascade delete (`?force=true`).
    pub const QUERY_TRUE: &str = "true";
    /// `?local=true` returns only this Broker's counters (cluster fan-out hop).
    pub const QUERY_LOCAL: &str = "local";
    /// Required confirm value for force ledger delete (design/22).
    pub const CONFIRM_DELETE: &str = "delete";
    pub const LOADED: &str = "loaded";
    pub const DELETED: &str = "deleted";
    pub const CREATED: &str = "created";
    pub const TYPE: &str = "type";
    pub const DATA: &str = "data";
    /// Default SchemaStore type when Admin PUT schema omits `type`.
    pub const SCHEMA_TYPE_BYTES: &str = "Bytes";
    pub const VERSION: &str = "version";
    /// Remote target unknown / not Serving / missing admin_http.
    pub const REMOTE_UNAVAILABLE: &str = "remote broker unavailable";
    /// Nested `?broker=` forward refused (loop guard).
    pub const REMOTE_FORWARD_LOOP: &str = "remote load forward loop";
    /// Admin drain response status value (`{"status":"draining"}`).
    pub const STATUS_DRAINING: &str = "draining";
    pub const UNAUTHORIZED: &str = "unauthorized";
    pub const NOT_FOUND: &str = "not found";
    pub const HEALTH_OK: &str = OK;
    pub const EMPTY_JSON_ARRAY: &str = "[]";
    pub const CONFIRM_REQUIRED: &str = "confirm=delete required";
    /// Tenant delete refused when namespaces/topics/ownership remain (Pulsar-aligned).
    pub const TENANT_HAS_NAMESPACES: &str = "tenant still has active namespaces";
    /// Namespace delete refused when topics/ownership remain (Pulsar-aligned).
    pub const NS_NOT_EMPTY: &str = "namespace is not empty";
    /// Placement redirect when this broker should not acquire an unowned bundle.
    pub const ERROR: &str = "error";
    pub const PREFERRED_BROKER: &str = "preferredBroker";
    pub const PREFERRED_ADDR: &str = "preferredAddr";
    pub const NOT_PREFERRED_MSG: &str = "not preferred for placement";
    /// Admin refused to lower partition count.
    pub const PARTITION_SHRINK_MSG: &str = "partition shrink not allowed";
    pub const OWNED_BUNDLES: &str = "ownedBundles";
    /// Debug fault inject JSON fields.
    pub const ACTION: &str = "action";
    pub const KIND: &str = "kind";
    pub const TIMES: &str = "times";
    pub const ENABLED: &str = "enabled";
    pub const INDEX_CAS_FAIL: &str = "indexCasFail";
    pub const OM_META_DOWN: &str = "omMetaDown";
    pub const OL_DOWN: &str = "olDown";
    pub const ACTION_ARM: &str = "arm";
    pub const ACTION_CLEAR: &str = "clear";
    pub const ACTION_STATUS: &str = "status";
    /// Default Admin listen URL used by ops CLI when unset.
    pub const DEFAULT_ADMIN_URL: &str = "http://127.0.0.1:8080";
}

/// Environment variable names for Admin clients (ops CLI).
pub mod env {
    /// Broker Admin HTTP base URL (`http://host:8080`).
    pub const OM_ADMIN_URL: &str = "OM_ADMIN_URL";
    /// Broker Prometheus HTTP base URL (`http://host:9091`).
    pub const OM_METRICS_URL: &str = "OM_METRICS_URL";
    /// Bearer token matching Broker `AUTH_TOKEN`.
    pub const AUTH_TOKEN: &str = "AUTH_TOKEN";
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn published_paths_stay_under_admin_v1() {
        assert_eq!(paths::HEALTH, "/admin/v1/health");
        assert_eq!(paths::BOOKIE_CREATE, "/admin/v1/bookies/create-highwater");
        assert_eq!(paths::METRICS, "/metrics");
        assert_eq!(admin::CONFIRM_DELETE, "delete");
        assert_eq!(policy::MIN_BOOKIES, "MinBookies");
    }
}
