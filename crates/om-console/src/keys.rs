//! String constants for Console BFF routes, env, and capability ids.

/// Process environment variable names.
pub mod env {
    pub const LISTEN_ADDR: &str = "LISTEN_ADDR";
    pub const CONSOLE_TOKEN: &str = "OM_CONSOLE_TOKEN";
    /// Bearer used when calling Broker Admin if the browser omitted Authorization.
    pub const UPSTREAM_TOKEN: &str = "OM_CONSOLE_UPSTREAM_TOKEN";
    pub const BROKER_ADMIN: &str = "OM_CONSOLE_BROKER_ADMIN";
    pub const DEFAULT_DEV_TOKEN: &str = "dev-token";
    pub const PROXY_URLS: &str = "PROXY_URLS";
    pub const BOOKIE_ADDRS: &str = "BOOKIE_ADDRS";
    pub const OXIA_ADDR: &str = "OXIA_ADDR";
    pub const STATIC_DIR: &str = "OM_CONSOLE_STATIC";
    pub const DEFAULT_LISTEN: &str = ":8090";
}

/// HTTP header / auth fragments.
pub mod http {
    pub const AUTHORIZATION: &str = "Authorization";
    pub const BEARER_PREFIX: &str = "Bearer ";
}

/// BFF route paths.
pub mod paths {
    pub const TOPOLOGY: &str = "/api/v1/topology";
    pub const CAPABILITIES: &str = "/api/v1/capabilities";
    pub const CATALOG: &str = "/api/v1/catalog";
    pub const ADMIN_PROXY: &str = "/api/v1/brokers/{broker_id}/admin/{*path}";
}

/// JSON field names for `GET /api/v1/catalog`.
pub mod json {
    pub const TENANTS: &str = "tenants";
    pub const NAMESPACES: &str = "namespaces";
    pub const BUNDLES: &str = "bundles";
    pub const TOPICS: &str = "topics";
    pub const GENERATED_AT: &str = "generatedAtUnixMs";
    pub const NAME: &str = "name";
    pub const VALUE: &str = "value";
    pub const NS: &str = "ns";
    pub const POLICY: &str = "policy";
    pub const BUNDLE: &str = "bundle";
    pub const OWNER: &str = "owner";
    pub const OWNER_ADDR: &str = "ownerAddr";
    pub const EPOCH: &str = "epoch";
    pub const LEASE_EXPIRE_AT: &str = "leaseExpireAt";
    pub const LEASE_ALIVE: &str = "leaseAlive";
    pub const STANDBY: &str = "standby";
    pub const TOPIC: &str = "topic";
    pub const TENANT: &str = "tenant";
    /// Catalog list summary only (Pulsar-style: full chain is topic internalStats).
    pub const LEDGER_COUNT: &str = "ledgerCount";
    pub const OPEN_LEDGER_ID: &str = "openLedgerId";
    pub const OPEN_STATE_HINT: &str = "openStateHint";
    /// Fixed namespace bundle count used for topic→owner join.
    pub const NUM_BUNDLES: &str = "numBundles";
}

/// Topology node `kind` values.
pub mod kind {
    pub const BROKER: &str = "broker";
    pub const PROXY: &str = "proxy";
    pub const BOOKIE: &str = "bookie";
    pub const META: &str = "meta";
}

/// Capability ids returned by `/api/v1/capabilities` (UI gating).
pub mod capability {
    pub const HEALTH: &str = "broker.health";
    pub const STATS: &str = "broker.stats";
    pub const METRICS: &str = "broker.metrics";
    pub const LOAD_ALERTS: &str = "broker.load_alerts";
    pub const DRAIN: &str = "broker.drain";
    pub const SCALE_IN_CHECK: &str = "broker.scale_in_check";
    pub const UNLOAD: &str = "broker.unload";
    pub const LOAD: &str = "broker.bundle_load";
    pub const ASSIGN_STANDBY: &str = "broker.assign_standby";
    pub const PROMOTE: &str = "broker.promote";
    pub const POLICIES: &str = "broker.policies";
    pub const NAMESPACES_FULL: &str = "broker.namespaces_full";
    pub const TENANTS: &str = "broker.put_tenants";
    pub const TOPIC_PARTITIONS: &str = "broker.topic_partitions";
    pub const TOPIC_CRUD: &str = "broker.topic_crud";
    pub const TOPIC_STATS: &str = "broker.topic_stats";
    pub const TOPIC_ORPHAN_RECONCILE: &str = "broker.topic_orphan_reconcile";
    pub const GET_BROKERS: &str = "broker.get_brokers";
    pub const LEDGER_ORPHANS: &str = "broker.ledger_orphans_global";
    pub const LEDGER_DELETE: &str = "broker.ledger_force_delete";
}

/// Implemented Broker Admin capability ids (design/25 §6.3).
pub const IMPLEMENTED: &[&str] = &[
    capability::HEALTH,
    capability::STATS,
    capability::METRICS,
    capability::LOAD_ALERTS,
    capability::DRAIN,
    capability::SCALE_IN_CHECK,
    capability::UNLOAD,
    capability::LOAD,
    capability::ASSIGN_STANDBY,
    capability::PROMOTE,
    capability::POLICIES,
    capability::NAMESPACES_FULL,
    capability::TENANTS,
    capability::TOPIC_PARTITIONS,
    capability::TOPIC_CRUD,
    capability::TOPIC_STATS,
    capability::TOPIC_ORPHAN_RECONCILE,
    capability::GET_BROKERS,
    capability::LEDGER_ORPHANS,
    capability::LEDGER_DELETE,
];

/// Remaining design/25 gaps (empty when the §2 surface is covered).
pub const GAPS: &[&str] = &[];
