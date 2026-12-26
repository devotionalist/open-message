//! Broker process: ownership lease, managed ledger, wire server, admin, drain/stop.
//!
//! Owns namespace bundles via metadata CAS leases, loads topics into
//! [`managed::ManagedLedger`] + [`dispatcher::Dispatcher`], serves the OM wire
//! protocol, and exposes HTTP admin for drain / unload / standby promote.

mod admin;
mod async_pool;
mod cursor_flush;
mod dispatcher;
/// E=1 continue-service / lost-timeout policy (default on).
pub mod e1_policy;
mod entry_cache;
mod idem_window;
pub mod inject;
pub mod keys;
mod loadmgr;
mod managed;
mod meta_store;
mod metrics;
mod orphan_reconcile;
mod quota;
mod server;
mod topic;
mod topic_meters;
mod trim;

pub use e1_policy::E1LossPolicy;
pub use inject::FaultInject;
pub use managed::ManagedLedger;
pub use quota::Limiter;

pub use server::Broker;

use om_metadata::Store;
use om_ol::{QuorumPolicy, RemoteOl};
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
    /// Prometheus HTTP listen. Empty disables `/metrics`. Same process as Admin.
    pub metrics_addr: String,
    /// When non-empty, wire Connect and admin Bearer auth require this token.
    pub auth_token: String,
    /// Ownership lease TTL written on acquire / renew.
    pub lease_ttl: Duration,
    /// How often the renew loop refreshes node heartbeat and bundle leases.
    pub renew_every: Duration,
    pub roll_every: Option<Duration>,
    /// Close the OPEN ledger after this many entries (`0` disables size roll;
    /// default [`keys::env::DEFAULT_ROLL_MAX_ENTRIES`]).
    pub roll_max_entries: u64,
    /// Period of the owner trim scan.
    pub trim_every: Duration,
    pub quorum: QuorumPolicy,
    /// Persist producer idempotency receipts in metadata (in addition to memory).
    pub persist_idem: bool,
    pub min_brokers: usize,
    pub min_bookies: usize,
    /// Percent of writable high-water required before Create (design/07; default 80).
    pub create_ratio_pct: u32,
    /// Fixed number of hash ranges per namespace (design/05); default 4.
    pub num_bundles: u32,
    /// Topic→bundle mapping version (design/05); default v2 logical hash + partition stride.
    pub bundle_map_version: om_metadata::BundleMapVersion,
    /// Soft density cap for semi-auto unload (design/05 `max_bundles_per_broker`).
    pub max_bundles_per_broker: u32,
    /// Minimum seconds between semi-auto rebalance unloads.
    pub rebalance_cooldown: Duration,
    /// E=1 continue-service policy (default on; `E > 1` unchanged).
    pub e1_loss: E1LossPolicy,
    /// Full Index orphan reconcile period.
    pub orphan_reconcile_every: Duration,
    /// Aging window before unreferenced OL ledgers may be MarkOrphaned.
    pub orphan_reconcile_grace_ms: u64,
    /// Unacked delivery timeout (`None` disables). Exclusive/Failover rewind to the
    /// cumulative mark; Shared/Key_Shared redeliver the timed-out entry.
    pub ack_timeout: Option<Duration>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            broker_id: keys::topic::DEFAULT_BROKER_ID.into(),
            advertise: "127.0.0.1:6650".into(),
            listen_addr: "127.0.0.1:6650".into(),
            admin_addr: "127.0.0.1:8080".into(),
            metrics_addr: String::new(),
            auth_token: String::new(),
            lease_ttl: Duration::from_secs(15),
            renew_every: Duration::from_secs(3),
            roll_every: None,
            roll_max_entries: keys::env::DEFAULT_ROLL_MAX_ENTRIES,
            trim_every: Duration::from_secs(10),
            quorum: QuorumPolicy::default(),
            persist_idem: true,
            min_brokers: 1,
            min_bookies: 1,
            create_ratio_pct: om_ol::DEFAULT_CREATE_RATIO_PCT,
            num_bundles: om_metadata::DEFAULT_NUM_BUNDLES,
            bundle_map_version: om_metadata::BundleMapVersion::default(),
            max_bundles_per_broker: 32,
            rebalance_cooldown: Duration::from_secs(30),
            e1_loss: E1LossPolicy::default(),
            orphan_reconcile_every: Duration::from_secs(
                crate::orphan_reconcile::DEFAULT_RECONCILE_SECS,
            ),
            orphan_reconcile_grace_ms: crate::orphan_reconcile::DEFAULT_RECONCILE_GRACE_MS,
            ack_timeout: crate::dispatcher::ack_timeout_from_env(),
        }
    }
}

/// External dependencies injected at construction (metadata store + OL client).
pub struct BrokerDeps {
    pub meta: Arc<Store>,
    pub ol: Arc<RemoteOl>,
}

/// Purpose: Build [`Config`] from process environment (`BROKER_ID`, `LISTEN_ADDR`, `OL_*`, …).
///
/// Steps:
/// 1. Start from [`Config::default`].
/// 2. Override `broker_id` from `BROKER_ID` or else `HOSTNAME`.
/// 3. Set `advertise` from `ADVERTISE_ADDR`, else `{broker_id}{ADVERTISE_SUFFIX}` (default `:6650`).
/// 4. Normalize `LISTEN_ADDR` / `ADMIN_ADDR` / `OM_METRICS_ADDR` via [`normalize_listen`].
/// 5. Optional overrides: `AUTH_TOKEN`, `OL_E` / `OL_QW` / `OL_QA`, `MIN_BOOKIES`, `MIN_BROKERS`, `MIN_BOOKIE_CREATE_RATIO_PCT`, `PERSIST_IDEM`.
/// 6. Size roll `OM_ROLL_MAX_ENTRIES` (default [`keys::env::DEFAULT_ROLL_MAX_ENTRIES`]; `0` disables) and time roll `ROLL_EVERY` seconds.
/// 7. When `OM_METRICS_ADDR` is unset, listen on [`om_admin::DEFAULT_BROKER_METRICS_ADDR`]; empty disables.
/// 8. Optional `NUM_BUNDLES` and `BUNDLE_MAP_VERSION` (`1`/`v1` or `2`/`v2`; default v2).
/// 9. Unacked timeout `OM_ACK_TIMEOUT_MS` (default 30000; `0` disables).
/// 10. Cursor persist tunables (`OM_CURSOR_FLUSH_MS` per-sub interval default 1000,
///     `OM_CURSOR_FLUSH_MAX` subscriptions per scan default 1024,
///     `OM_CURSOR_FLUSH_CONCURRENCY` default 64) are applied when the Broker starts.
pub fn env_config() -> Config {
    use keys::env;
    let mut c = Config::default();
    if let Ok(v) = std::env::var(env::BROKER_ID) {
        c.broker_id = v;
    } else if let Ok(v) = std::env::var(env::HOSTNAME) {
        c.broker_id = v;
    }
    if let Ok(v) = std::env::var(env::ADVERTISE_ADDR) {
        c.advertise = v;
    } else {
        c.advertise = format!(
            "{}{}",
            c.broker_id,
            std::env::var(env::ADVERTISE_SUFFIX)
                .unwrap_or_else(|_| env::DEFAULT_ADVERTISE_SUFFIX.into())
        );
    }
    if let Ok(v) = std::env::var(env::LISTEN_ADDR) {
        c.listen_addr = normalize_listen(&v);
    }
    if let Ok(v) = std::env::var(env::ADMIN_ADDR) {
        c.admin_addr = normalize_listen(&v);
    }
    if let Ok(v) = std::env::var(env::METRICS_ADDR) {
        c.metrics_addr = if v.is_empty() {
            String::new()
        } else {
            normalize_listen(&v)
        };
    } else {
        c.metrics_addr = normalize_listen(om_admin::DEFAULT_BROKER_METRICS_ADDR);
    }
    if let Ok(v) = std::env::var(env::AUTH_TOKEN) {
        c.auth_token = v;
    }
    if let Some(n) = env_parse(env::OL_E) {
        c.quorum.e = n;
    }
    if let Some(n) = env_parse(env::OL_QW) {
        c.quorum.qw = n;
    }
    if let Some(n) = env_parse(env::OL_QA) {
        c.quorum.qa = n;
    }
    if let Some(n) = env_parse(env::MIN_BOOKIES) {
        c.min_bookies = n;
    }
    if let Some(n) = env_parse::<u32>(env::MIN_BOOKIE_CREATE_RATIO_PCT) {
        c.create_ratio_pct = n.min(100);
    }
    if let Some(n) = env_parse(env::MIN_BROKERS) {
        c.min_brokers = n;
    }
    if let Ok(v) = std::env::var(env::PERSIST_IDEM) {
        c.persist_idem =
            v == env::PERSIST_IDEM_ONE || v.eq_ignore_ascii_case(env::PERSIST_IDEM_TRUE);
    }
    if let Some(n) = env_parse::<u32>(env::NUM_BUNDLES) {
        c.num_bundles = n.max(1);
    }
    if let Ok(v) = std::env::var(env::BUNDLE_MAP_VERSION) {
        if let Some(ver) = om_metadata::BundleMapVersion::parse(&v) {
            c.bundle_map_version = ver;
        }
    }
    if let Some(n) = env_parse::<u32>(env::MAX_BUNDLES_PER_BROKER) {
        c.max_bundles_per_broker = n.max(1);
    }
    if let Some(secs) = env_parse::<u64>(env::REBALANCE_COOLDOWN_SECS) {
        c.rebalance_cooldown = Duration::from_secs(secs);
    }
    if let Some(secs) = env_parse::<u64>(env::ROLL_EVERY) {
        c.roll_every = if secs == 0 {
            None
        } else {
            Some(Duration::from_secs(secs))
        };
    }
    if let Some(n) = env_parse::<u64>(env::ROLL_MAX_ENTRIES) {
        c.roll_max_entries = n;
    }
    if let Some(ms) = env_parse::<u64>(env::TRIM_EVERY_MS) {
        c.trim_every = Duration::from_millis(ms.max(1));
    }
    if let Ok(v) = std::env::var(env::E1_LOSS_POLICY) {
        let off = v == "0" || v.eq_ignore_ascii_case("false");
        let on = v == env::PERSIST_IDEM_ONE || v.eq_ignore_ascii_case(env::PERSIST_IDEM_TRUE);
        if off {
            c.e1_loss.enabled = false;
        } else if on {
            c.e1_loss.enabled = true;
        }
    }
    if let Some(secs) = env_parse::<u64>(env::E1_LOST_AFTER_SECS) {
        c.e1_loss.lost_after = Duration::from_secs(secs);
    }
    if let Some(secs) = env_parse::<u64>(env::ORPHAN_RECONCILE_SECS) {
        c.orphan_reconcile_every = Duration::from_secs(secs.max(1));
    }
    if let Some(ms) = env_parse::<u64>(env::ORPHAN_RECONCILE_GRACE_MS) {
        c.orphan_reconcile_grace_ms = ms;
    }
    c
}

/// Parse an env var as `T` when present and well-formed; otherwise `None`.
fn env_parse<T: std::str::FromStr>(key: &str) -> Option<T> {
    std::env::var(key).ok().and_then(|v| v.parse().ok())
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

/// Purpose: Build the Admin HTTP base peers should dial (`http://host:port`).
///
/// Steps:
/// 1. Take the host from `advertise` (`host:wirePort`).
/// 2. Take the port from `admin_addr` (listen form `:8080` / `0.0.0.0:8080`).
/// 3. Return `http://{host}:{adminPort}` (default admin port 8080).
pub fn derive_admin_http(advertise: &str, admin_addr: &str) -> String {
    let host = advertise
        .rsplit_once(':')
        .map(|(h, _)| h)
        .unwrap_or(advertise);
    let port = admin_addr
        .rsplit_once(':')
        .and_then(|(_, p)| p.parse::<u16>().ok())
        .unwrap_or(8080);
    format!("http://{host}:{port}")
}

#[cfg(test)]
mod derive_admin_http_tests {
    use super::derive_admin_http;

    #[test]
    fn k8s_style_advertise() {
        assert_eq!(
            derive_admin_http(
                "broker-0.broker.open-message.svc.cluster.local:6650",
                ":8080"
            ),
            "http://broker-0.broker.open-message.svc.cluster.local:8080"
        );
    }

    #[test]
    fn default_size_roll_is_100k_entries() {
        assert_eq!(
            super::Config::default().roll_max_entries,
            crate::keys::env::DEFAULT_ROLL_MAX_ENTRIES
        );
        assert_eq!(crate::keys::env::DEFAULT_ROLL_MAX_ENTRIES, 100_000);
    }
}
