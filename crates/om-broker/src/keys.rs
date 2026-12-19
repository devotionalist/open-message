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
    /// Subscribe mode conflicts with an existing subscription.
    pub const MODE_MISMATCH: &str = "mode mismatch";
    /// This broker is not the least-loaded candidate for an unowned bundle.
    pub const NOT_PREFERRED: &str = "not preferred";
    /// Debug fault inject called while `OM_FAULT_INJECT` is off.
    pub const INJECT_DISABLED: &str = "fault inject disabled";
    /// Injected Index CAS failure after OL Create (design 12 §3).
    pub const INJECT_INDEX_CAS: &str = "injected index cas fail after create";
    /// Injected OM Metadata unavailable (design 27 §3).
    pub const INJECT_OM_META: &str = "injected om meta unavailable";
    /// Injected OL unavailable (design 27 §3).
    pub const INJECT_OL: &str = "injected ol unavailable";
    /// Packed BatchSend idempotency mixed hit / framing error.
    pub const INVALID_FRAME: &str = "invalid frame";
    /// Admin PUT partitions with `n` smaller than stored count (v1: shrink forbidden).
    pub const PARTITION_SHRINK: &str = "partition shrink not allowed";
}

/// Topic / bundle defaults.
pub mod topic {
    pub const DEFAULT_TENANT: &str = "public";
    pub const DEFAULT_NS: &str = "default";
    pub const DEFAULT_BROKER_ID: &str = "broker-0";
    /// Single-bundle id when `NUM_BUNDLES=1` (also [`om_metadata::FULL_RANGE_BUNDLE`]).
    pub const FULL_RANGE_BUNDLE: &str = om_metadata::FULL_RANGE_BUNDLE;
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
    /// Percent of writable bookie high-water required to Create a new ledger (default 80).
    pub const MIN_BOOKIE_CREATE_RATIO_PCT: &str = "MIN_BOOKIE_CREATE_RATIO_PCT";
    pub const PERSIST_IDEM: &str = "PERSIST_IDEM";
    /// When `1`/`true`, honor admin `/admin/v1/debug/fault` arms (design 12 / 27 chaos).
    pub const FAULT_INJECT: &str = "OM_FAULT_INJECT";
    /// Fixed namespace bundle count for topic→ownership routing (design/05).
    pub const NUM_BUNDLES: &str = "NUM_BUNDLES";
    /// Soft density cap; over this LoadManager semi-auto unloads (design/05).
    pub const MAX_BUNDLES_PER_BROKER: &str = "MAX_BUNDLES_PER_BROKER";
    /// Cool-down between semi-auto unloads (seconds).
    pub const REBALANCE_COOLDOWN_SECS: &str = "REBALANCE_COOLDOWN_SECS";
    /// Cursor Meta coalesce interval in milliseconds (design/04; default 50).
    pub const CURSOR_FLUSH_MS: &str = "OM_CURSOR_FLUSH_MS";
    /// Flush early once pending ack events reach this count (default 256).
    pub const CURSOR_FLUSH_MAX: &str = "OM_CURSOR_FLUSH_MAX";
    /// Max concurrent `cas_flush_acks` across subscriptions (default 16).
    pub const CURSOR_FLUSH_CONCURRENCY: &str = "OM_CURSOR_FLUSH_CONCURRENCY";
    /// Fixed Tokio workers for produce jobs (default `OM_SEND_PIPELINE * OM_PRODUCE_CONN_BUDGET`).
    pub const PRODUCE_WORKERS: &str = "OM_PRODUCE_WORKERS";
    /// Bounded produce job queue capacity (default `workers * 2`).
    pub const PRODUCE_QUEUE: &str = "OM_PRODUCE_QUEUE";
    /// Assumed max concurrent producer connections when sizing the produce pool (default 16).
    pub const PRODUCE_CONN_BUDGET: &str = "OM_PRODUCE_CONN_BUDGET";
    /// Shared/Key_Shared unacked redelivery timeout in milliseconds (`0` disables).
    pub const ACK_TIMEOUT_MS: &str = "OM_ACK_TIMEOUT_MS";
    /// Max prefetched ledger entries per subscription dispatcher (default 32).
    pub const DISPATCH_PREFETCH: &str = "OM_DISPATCH_PREFETCH";
    /// Seconds between time-based OPEN ledger rolls (`0` / unset disables).
    pub const ROLL_EVERY: &str = "ROLL_EVERY";
    /// Entry count that triggers a size-based roll (`0` disables; default 4096).
    pub const ROLL_MAX_ENTRIES: &str = "OM_ROLL_MAX_ENTRIES";
    /// Owner trim scan period in milliseconds (default 10000).
    pub const TRIM_EVERY_MS: &str = "OM_TRIM_EVERY_MS";
    pub const DEFAULT_ADVERTISE_SUFFIX: &str = ":6650";
    pub const PERSIST_IDEM_TRUE: &str = "true";
    pub const PERSIST_IDEM_ONE: &str = "1";
}

/// `/admin/v1/stats` and `/metrics` JSON field names.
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

/// Admin HTTP route paths.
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
    pub const LEDGER_ORPHANS: &str = "/admin/v1/ledgers/orphans";
    pub const LEDGER_DELETE: &str = "/admin/v1/ledgers/{id}/delete";
    pub const LOAD_ALERTS: &str = "/admin/v1/load/alerts";
    pub const METRICS: &str = "/metrics";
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
    pub const ENTRIES: &str = "entries";
    pub const SIZE: &str = "size";
    pub const OFFLOADED: &str = "offloaded";
    pub const CURSORS: &str = "cursors";
    /// `state` when an open ledger id is set.
    pub const STATE_LEDGER_OPENED: &str = "LedgerOpened";
    /// `state` when no open ledger.
    pub const STATE_NO_OPEN: &str = "NoOpen";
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
    /// Hop-count guard for cross-broker Admin load forward (design/05 internal control).
    pub const FORWARD_HEADER: &str = "X-OM-Load-Forwarded";
    pub const FORWARD_VALUE: &str = "1";
    pub const QUERY_N: &str = "n";
    pub const QUERY_BROKER: &str = "broker";
    pub const QUERY_FORCE: &str = "force";
    pub const QUERY_CONFIRM: &str = "confirm";
    /// Required confirm value for force ledger delete (design/22).
    pub const CONFIRM_DELETE: &str = "delete";
    pub const LOADED: &str = "loaded";
    pub const DELETED: &str = "deleted";
    pub const CREATED: &str = "created";
    pub const TYPE: &str = "type";
    pub const DATA: &str = "data";
    pub const VERSION: &str = "version";
    /// Remote target unknown / not Serving / missing admin_http.
    pub const REMOTE_UNAVAILABLE: &str = "remote broker unavailable";
    /// Nested `?broker=` forward refused (loop guard).
    pub const REMOTE_FORWARD_LOOP: &str = "remote load forward loop";
    /// Admin drain response status value (`{"status":"draining"}`).
    pub const STATUS_DRAINING: &str = super::fail::DRAINING;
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
