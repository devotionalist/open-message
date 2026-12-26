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
    /// OL append observed a fenced ledger (`om_ol::Error::Fenced` Display).
    pub const FENCED: &str = "fenced";
    /// Admin PUT partitions with `n` smaller than stored count (v1: shrink forbidden).
    pub const PARTITION_SHRINK: &str = "partition shrink not allowed";
    /// [`Broker::ensure_physical_topic`] called with a non-physical leaf.
    pub const NOT_PHYSICAL: &str = "ensure physical topic requires partition leaf";
    /// Attach refused because OL already MarkOrphaned this ledger (design 22).
    pub const ORPHAN_ATTACH: &str = "refuse attach of orphan-marked ledger";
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
    /// Prometheus HTTP listen (`host:port` or `:port`; empty disables).
    pub const METRICS_ADDR: &str = "OM_METRICS_ADDR";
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
    /// Topic→bundle mapping version (`1`/`v1` legacy, `2`/`v2` logical+stride; default v2).
    pub const BUNDLE_MAP_VERSION: &str = "BUNDLE_MAP_VERSION";
    /// Soft density cap; over this LoadManager semi-auto unloads (design/05).
    pub const MAX_BUNDLES_PER_BROKER: &str = "MAX_BUNDLES_PER_BROKER";
    /// Cool-down between semi-auto unloads (seconds).
    pub const REBALANCE_COOLDOWN_SECS: &str = "REBALANCE_COOLDOWN_SECS";
    /// Per-subscription CursorStore persist interval in milliseconds (design/04; default 1000).
    pub const CURSOR_FLUSH_MS: &str = "OM_CURSOR_FLUSH_MS";
    /// Max dirty subscriptions persisted in one scan tick (default 1024).
    pub const CURSOR_FLUSH_MAX: &str = "OM_CURSOR_FLUSH_MAX";
    /// Max concurrent `cas_flush_acks` across subscriptions (default 64).
    pub const CURSOR_FLUSH_CONCURRENCY: &str = "OM_CURSOR_FLUSH_CONCURRENCY";
    /// Fixed Tokio workers for produce jobs (default `OM_SEND_PIPELINE * OM_PRODUCE_CONN_BUDGET`).
    pub const PRODUCE_WORKERS: &str = "OM_PRODUCE_WORKERS";
    /// Bounded produce job queue capacity (default `workers * 2`).
    pub const PRODUCE_QUEUE: &str = "OM_PRODUCE_QUEUE";
    /// Assumed max concurrent producer connections when sizing the produce pool (default 16).
    pub const PRODUCE_CONN_BUDGET: &str = "OM_PRODUCE_CONN_BUDGET";
    /// Shared/Key_Shared unacked redelivery timeout in milliseconds (`0` disables).
    pub const ACK_TIMEOUT_MS: &str = "OM_ACK_TIMEOUT_MS";
    /// Max prefetched ledger entries per subscription dispatcher (default 500).
    pub const DISPATCH_PREFETCH: &str = "OM_DISPATCH_PREFETCH";
    /// Max prefetched payload bytes per subscription dispatcher (default 5 MiB).
    pub const DISPATCH_PREFETCH_BYTES: &str = "OM_DISPATCH_PREFETCH_BYTES";
    /// Broker-wide EntryCache byte budget (default 64 MiB).
    pub const ENTRY_CACHE_BYTES: &str = "OM_ENTRY_CACHE_BYTES";
    /// Max Message frames written to one consumer connection per lock (default 32).
    pub const CONSUME_WRITE_BATCH: &str = "OM_CONSUME_WRITE_BATCH";
    /// Seconds between time-based OPEN ledger rolls (`0` / unset disables).
    pub const ROLL_EVERY: &str = "ROLL_EVERY";
    /// Entry count that triggers a size-based roll (`0` disables; default [`DEFAULT_ROLL_MAX_ENTRIES`]).
    pub const ROLL_MAX_ENTRIES: &str = "OM_ROLL_MAX_ENTRIES";
    /// Default OPEN ledger size before a size-based roll (design 41).
    pub const DEFAULT_ROLL_MAX_ENTRIES: u64 = 100_000;
    /// Owner trim scan period in milliseconds (default 10000).
    pub const TRIM_EVERY_MS: &str = "OM_TRIM_EVERY_MS";
    /// E=1 bookie loss rolls a new ledger on remaining nodes (default on; `0`/`false` disables).
    pub const E1_LOSS_POLICY: &str = "OM_E1_LOSS_POLICY";
    /// Seconds to wait for the original E=1 bookie before marking the ledger lost (`0` = never).
    pub const E1_LOST_AFTER_SECS: &str = "OM_E1_LOST_AFTER_SECS";
    /// Seconds between full Index orphan reconcile passes (default 60).
    pub const ORPHAN_RECONCILE_SECS: &str = "OM_ORPHAN_RECONCILE_SECS";
    /// Grace before unreferenced OL ledgers may be MarkOrphaned (default 1h).
    pub const ORPHAN_RECONCILE_GRACE_MS: &str = "OM_ORPHAN_RECONCILE_GRACE_MS";
    pub const DEFAULT_ADVERTISE_SUFFIX: &str = ":6650";
    pub const PERSIST_IDEM_TRUE: &str = "true";
    pub const PERSIST_IDEM_ONE: &str = "1";
}

/// Published Admin HTTP tokens (design/25). Broker handlers keep using `crate::keys`.
pub use om_admin::{admin, paths, policy, stats, topic_stats};
pub use om_admin::{prom_ns, prom_tenant, prom_topic};
