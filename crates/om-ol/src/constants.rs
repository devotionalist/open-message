//! Shared string constants for OL env, ledger meta state, and error-tag matching.

/// Process environment variable names for remote OL.
pub mod env {
    pub const BOOKIE_ADDRS: &str = "BOOKIE_ADDRS";
    pub const BOOKIE_IDS: &str = "BOOKIE_IDS";
    pub const OXIA_ADDR: &str = "OXIA_ADDR";
    pub const OL_OXIA_ADDR: &str = "OL_OXIA_ADDR";
    pub const OL_OXIA_PREFIX: &str = "OL_OXIA_PREFIX";
}

/// Defaults when env is unset.
pub mod defaults {
    pub const OXIA_ADDR: &str = "oxia.open-ledger.svc.cluster.local:6648";
    pub const OL_OXIA_PREFIX: &str = "/open-ledger/";
}

/// Durable ledger meta `state` strings stored in Oxia LedgerMeta JSON.
pub mod meta_state {
    pub const OPEN: &str = "OPEN";
    pub const IN_RECOVERY: &str = "IN_RECOVERY";
    pub const CLOSED: &str = "CLOSED";
}

/// Substrings matched when mapping open-ledger-client errors to [`crate::Error`].
pub mod err_tag {
    pub const FENCE: &str = "fence";
    pub const SEAL: &str = "seal";
    pub const CLOSED: &str = "closed";
    pub const NOT_ENOUGH: &str = "not enough";
    pub const UNAVAILABLE: &str = "unavailable";
}

/// Relative keys under the OL Oxia prefix.
pub mod kv {
    pub const LED: &str = "led";
    pub const ORPHAN: &str = "orphan";
    pub const NEXT_LEDGER_ID: &str = "next-ledger-id";
}

/// In-process / remote OL identity defaults.
pub mod identity {
    pub const MEMORY_BOOKIE_ID: &str = "b0";
    pub const MASTER_KEY: &[u8] = b"open-message-ol-key";
}
