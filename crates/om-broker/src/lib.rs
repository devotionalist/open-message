//! Broker process: ownership lease, managed ledger, wire server, admin, drain/stop.
//!
//! Owns namespace bundles via metadata CAS leases, loads topics into
//! [`managed::ManagedLedger`] + [`dispatcher::Dispatcher`], serves the OM wire
//! protocol, and exposes HTTP admin for drain / unload / standby promote.

mod admin;
mod cursor_flush;
mod dispatcher;
mod loadmgr;
mod managed;
mod quota;
mod server;
mod topic;

pub use server::Broker;

use om_metadata::Store;
use om_ol::{OlClient, QuorumPolicy};
use std::sync::Arc;
use std::time::Duration;

/// Runtime configuration for a single broker instance.
#[derive(Clone, Debug)]
pub struct Config {
    pub broker_id: String,
    /// Address advertised in ownership records / Lookup responses.
    pub advertise: String,
    pub listen_addr: String,
    /// Empty disables the HTTP admin listener.
    pub admin_addr: String,
    /// When non-empty, wire Connect and admin Bearer auth require this token.
    pub auth_token: String,
    /// Ownership lease TTL written on acquire / renew.
    pub lease_ttl: Duration,
    /// How often the renew loop refreshes node heartbeat and bundle leases.
    pub renew_every: Duration,
    pub roll_every: Option<Duration>,
    pub quorum: QuorumPolicy,
    /// Persist producer idempotency receipts in metadata (in addition to memory).
    pub persist_idem: bool,
    pub min_brokers: usize,
    pub min_bookies: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            broker_id: "broker-0".into(),
            advertise: "127.0.0.1:6650".into(),
            listen_addr: "127.0.0.1:6650".into(),
            admin_addr: "127.0.0.1:8080".into(),
            auth_token: String::new(),
            lease_ttl: Duration::from_secs(15),
            renew_every: Duration::from_secs(3),
            roll_every: None,
            quorum: QuorumPolicy::default(),
            persist_idem: true,
            min_brokers: 1,
            min_bookies: 1,
        }
    }
}

/// External dependencies injected at construction (metadata store + OL client).
pub struct BrokerDeps {
    pub meta: Arc<Store>,
    pub ol: Arc<dyn OlClient>,
}

/// Purpose: Build [`Config`] from process environment (`BROKER_ID`, `LISTEN_ADDR`, `OL_*`, …).
///
/// Steps:
/// 1. Start from [`Config::default`].
/// 2. Override `broker_id` from `BROKER_ID` or else `HOSTNAME`.
/// 3. Set `advertise` from `ADVERTISE_ADDR`, else `{broker_id}{ADVERTISE_SUFFIX}` (default `:6650`).
/// 4. Normalize `LISTEN_ADDR` / `ADMIN_ADDR` via [`normalize_listen`].
/// 5. Optional overrides: `AUTH_TOKEN`, `OL_E` / `OL_QW` / `OL_QA`, `MIN_BOOKIES`, `MIN_BROKERS`, `PERSIST_IDEM`.
pub fn env_config() -> Config {
    let mut c = Config::default();
    if let Ok(v) = std::env::var("BROKER_ID") {
        c.broker_id = v;
    } else if let Ok(v) = std::env::var("HOSTNAME") {
        c.broker_id = v;
    }
    if let Ok(v) = std::env::var("ADVERTISE_ADDR") {
        c.advertise = v;
    } else {
        c.advertise = format!("{}{}", c.broker_id, std::env::var("ADVERTISE_SUFFIX").unwrap_or_else(|_| ":6650".into()));
    }
    if let Ok(v) = std::env::var("LISTEN_ADDR") {
        c.listen_addr = normalize_listen(&v);
    }
    if let Ok(v) = std::env::var("ADMIN_ADDR") {
        c.admin_addr = normalize_listen(&v);
    }
    if let Ok(v) = std::env::var("AUTH_TOKEN") {
        c.auth_token = v;
    }
    if let Ok(v) = std::env::var("OL_E") {
        if let Ok(n) = v.parse() {
            c.quorum.e = n;
        }
    }
    if let Ok(v) = std::env::var("OL_QW") {
        if let Ok(n) = v.parse() {
            c.quorum.qw = n;
        }
    }
    if let Ok(v) = std::env::var("OL_QA") {
        if let Ok(n) = v.parse() {
            c.quorum.qa = n;
        }
    }
    if let Ok(v) = std::env::var("MIN_BOOKIES") {
        if let Ok(n) = v.parse() {
            c.min_bookies = n;
        }
    }
    if let Ok(v) = std::env::var("MIN_BROKERS") {
        if let Ok(n) = v.parse() {
            c.min_brokers = n;
        }
    }
    if let Ok(v) = std::env::var("PERSIST_IDEM") {
        c.persist_idem = v == "1" || v.eq_ignore_ascii_case("true");
    }
    c
}

/// Purpose: Expand `:port` listen forms to `0.0.0.0:port` for container/K8s binds.
///
/// Steps:
/// 1. If `addr` starts with `:`, prefix `0.0.0.0`.
/// 2. Otherwise return the address unchanged.
fn normalize_listen(addr: &str) -> String {
    if addr.starts_with(':') {
        format!("0.0.0.0{addr}")
    } else {
        addr.to_string()
    }
}
