//! Shared string constants for metadata backends, env, and ledger index hints.

/// Process environment variable names for metadata opening.
pub mod env {
    pub const METADATA_BACKEND: &str = "METADATA_BACKEND";
    pub const OXIA_ADDR: &str = "OXIA_ADDR";
    pub const OXIA_PREFIX: &str = "OXIA_PREFIX";
}

/// `METADATA_BACKEND` values (production: Oxia; tests: memory).
pub mod backend {
    pub const MEMORY: &str = "memory";
    pub const OXIA: &str = "oxia";
}

/// Defaults when env is unset.
pub mod defaults {
    pub const OXIA_ADDR: &str = "oxia.open-message.svc.cluster.local:6648";
    pub const OXIA_PREFIX: &str = "/om/";
}

/// Non-authoritative `LedgerIndex.open_state_hint` values (authoritative state is in OL).
pub mod open_hint {
    pub const OPEN: &str = "OPEN";
    pub const NONE: &str = "NONE";
}

/// Relative KV key path segments / prefixes under the Oxia `/om/` prefix.
pub mod kv {
    pub const OWN: &str = "own";
    pub const IDX: &str = "idx";
    pub const CUR: &str = "cur";
    pub const IDEM: &str = "idem";
    pub const NODE_BROKER_PREFIX: &str = "node/broker/";
    /// Tenant registry: `tenant/{tenant}`.
    pub const TENANT_PREFIX: &str = "tenant/";
    /// Namespace policy: `ns/policy/{tenant}/{ns}` (design/07; durable Admin PUT).
    pub const NS_POLICY_PREFIX: &str = "ns/policy/";
    /// Schema registry: `schema/{tenant}/{ns}/{topic}` (design/02 placeholder → L3).
    pub const SCHEMA_PREFIX: &str = "schema/";
    /// Partitioned-topic metadata: `part/{tenant}/{ns}/{topic}` (logical base name).
    pub const PART_PREFIX: &str = "part/";
    /// Owner-published unattached successor: `prep/{tenant}/{ns}/{topic}`.
    pub const PREP_PREFIX: &str = "prep/";
    /// Infix between logical topic leaf and partition index (`{topic}-partition-{i}`).
    pub const PARTITION_NAME_INFIX: &str = "-partition-";
    /// Durable Create-admission high-water: `meta/bookie-create`.
    pub const BOOKIE_CREATE: &str = "meta/bookie-create";
}
