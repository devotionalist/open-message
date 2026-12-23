//! Broker-facing open-ledger (OL) facade.
//!
//! Brokers talk to storage through [`RemoteOl`] (open-ledger-client
//! `GrpcBookie` + Oxia LedgerMeta via `BOOKIE_ADDRS` seed / OL bookie registry).
//!
//! Use [`open_from_env`] / [`RemoteOl::from_env`] to open the client.

mod bookie_pool;
mod constants;
mod create_guard;
mod oxia_meta;
mod oxia_registry;
mod registry_watch;
mod remote;

pub use bookie_pool::BookiePoolStats;
pub use constants::{
    bookie_reg, defaults as ol_defaults, env as ol_env, err_tag, identity as ol_identity,
    kv as ol_kv, meta_state, meta_state_legacy,
};
pub use create_guard::{admit_create, create_writable_floor, DEFAULT_CREATE_RATIO_PCT};
pub use oxia_meta::LedgerGcView;
pub use remote::RemoteOl;

use thiserror::Error;

/// Errors surfaced by [`RemoteOl`].
#[derive(Debug, Error)]
pub enum Error {
    /// Ledger was fenced by another writer / recovery.
    #[error("fenced")]
    Fenced,
    /// Transient or configuration failure (missing bookies, dial errors, etc.).
    #[error("unavailable: {0}")]
    Unavailable(String),
    /// Ledger is already sealed / closed for appends.
    #[error("sealed")]
    Sealed,
    /// Every reachable replica confirmed this entry is absent.
    #[error("ledger {ledger_id} entry {entry_id} not on this bookie")]
    NoSuchEntry {
        /// Ledger id.
        ledger_id: u64,
        /// Missing entry id.
        entry_id: u64,
    },
    /// Unmapped OL-client errors, join failures, overflows, and similar.
    #[error("{0}")]
    Other(String),
}

impl Error {
    /// True when OL confirmed the entry is absent on every reachable replica.
    ///
    /// Steps: match [`Self::NoSuchEntry`]. Transport / quorum failures are not absence.
    pub fn is_confirmed_absence(&self) -> bool {
        matches!(self, Self::NoSuchEntry { .. })
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// Ensemble / write / ack quorum for ledger creation.
///
/// - `e`: ensemble size (bookies that hold fragments)
/// - `qw`: write quorum (bookies that must accept an append)
/// - `qa`: ack quorum (bookies that must ack before the entry is durable)
///
/// Applied by [`RemoteOl::create`] against dialed bookies.
#[derive(Clone, Copy, Debug)]
pub struct QuorumPolicy {
    pub e: u32,
    pub qw: u32,
    pub qa: u32,
}

impl Default for QuorumPolicy {
    /// Default single-replica policy `E=Qw=Qa=1`.
    ///
    /// Steps: return `QuorumPolicy { e: 1, qw: 1, qa: 1 }`.
    fn default() -> Self {
        Self { e: 1, qw: 1, qa: 1 }
    }
}

/// Open remote OL from env (`BOOKIE_ADDRS` required).
///
/// Steps:
/// 1. Require `BOOKIE_ADDRS`.
/// 2. [`RemoteOl::from_env`] and log readiness.
///
/// Failure: missing env or remote dial / Oxia connect errors.
pub fn open_from_env() -> Result<std::sync::Arc<RemoteOl>> {
    if std::env::var(ol_env::BOOKIE_ADDRS).is_err() {
        return Err(Error::Unavailable(format!(
            "{} required (memory OL removed)",
            ol_env::BOOKIE_ADDRS
        )));
    }
    let remote = RemoteOl::from_env()?;
    tracing::info!("open-ledger remote client ready (open-ledger-client-rust GrpcBookie)");
    Ok(remote)
}
