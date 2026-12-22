//! Shared string constants for OL env, ledger meta state, and error-tag matching.

/// Process environment variable names for remote OL.
pub mod env {
    pub const BOOKIE_ADDRS: &str = "BOOKIE_ADDRS";
    pub const BOOKIE_IDS: &str = "BOOKIE_IDS";
    pub const OXIA_ADDR: &str = "OXIA_ADDR";
    pub const OL_OXIA_ADDR: &str = "OL_OXIA_ADDR";
    pub const OL_OXIA_PREFIX: &str = "OL_OXIA_PREFIX";
    /// Seconds between OL bookie-registry reconcile passes (default 5).
    pub const OL_BOOKIE_RECONCILE_SECS: &str = "OL_BOOKIE_RECONCILE_SECS";
    /// Preferred bookie isolation group for Create ensembles (optional).
    pub const OL_ISOLATION_GROUP: &str = "OL_ISOLATION_GROUP";
}

/// Defaults when env is unset.
pub mod defaults {
    pub const OXIA_ADDR: &str = "oxia.open-message.svc.cluster.local:6648";
    pub const OL_OXIA_PREFIX: &str = "/open-ledger/";
    pub const BOOKIE_RECONCILE_SECS: u64 = 5;
}

/// OL Bookie Registry keys / JSON (aligned with open-ledger `keys::bookies_*`).
pub mod bookie_reg {
    /// Inclusive start of ephemeral bookie registrations.
    pub const KEY_PREFIX: &str = "/open-ledger/bookies/";
    /// Exclusive end of the bookie key range.
    pub const KEY_PREFIX_END: &str = "/open-ledger/bookies/~";
    pub const FIELD_BOOKIE_ID: &str = "bookie_id";
    pub const FIELD_ADDRESS: &str = "address";
}

/// Durable ledger meta `state` strings stored in Oxia LedgerMeta JSON.
pub mod meta_state {
    pub const OPEN: &str = "OPEN";
    pub const IN_RECOVERY: &str = "IN_RECOVERY";
    pub const CLOSED: &str = "CLOSED";
}

/// Older Oxia LedgerMeta `state` strings (`Open` / `Closed` / `InRecovery`).
pub mod meta_state_legacy {
    pub const OPEN: &str = "Open";
    pub const IN_RECOVERY: &str = "InRecovery";
    pub const CLOSED: &str = "Closed";
}

/// Substrings matched when mapping open-ledger-client errors to [`crate::Error`].
pub mod err_tag {
    pub const FENCE: &str = "fence";
    pub const SEAL: &str = "seal";
    pub const CLOSED: &str = "closed";
    pub const NOT_ENOUGH: &str = "not enough";
    pub const UNAVAILABLE: &str = "unavailable";
    /// open-ledger-client `NoSuchEntry` display text.
    pub const NO_SUCH_ENTRY: &str = "not on this bookie";
}

/// Relative keys under the OL Oxia prefix.
pub mod kv {
    /// OL LedgerMeta prefix (`ledgers/{id}`).
    pub const LEDGERS: &str = "ledgers";
    pub const ORPHAN: &str = "orphan";
    pub const NEXT_LEDGER_ID: &str = "next-ledger-id";
    /// Bookie→ledger index prefix under the OL root: `idx/by-bookie/{bookie}/{ledger}`.
    pub const IDX_BY_BOOKIE: &str = "idx/by-bookie";
}

/// In-process / remote OL identity defaults.
pub mod identity {
    pub const MEMORY_BOOKIE_ID: &str = "b0";
    pub const MASTER_KEY: &[u8] = b"open-message-ol-key";
}
