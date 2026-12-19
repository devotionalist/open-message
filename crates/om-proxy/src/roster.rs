//! Hot-refreshable Broker bootstrap roster (design/14 §6.1).
//!
//! Isomorphic to Bookie pool (design/20 §3.1):
//! - `DEFAULT_BROKER` is bootstrap seed only (optional headless DNS expand).
//! - Runtime SoT = OM NodeStore via Broker Admin `GET /admin/v1/brokers`.
//! - Reconcile: Oxia NodeStore **watch** pings + periodic list fallback.
//! - Empty / failed scans keep the prior snapshot; hot path only reads the snapshot.

use crate::node_watch::spawn_nodestore_watch;
use parking_lot::RwLock;
use serde_json::Value;
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::lookup_host;

/// NodeStore status value kept when filtering Serving brokers.
mod node_status {
    pub const SERVING: &str = "Serving";
}

/// Live bootstrap addresses used by [`crate::Proxy::dial_bootstrap`].
pub struct BrokerRoster {
    seeds: Vec<String>,
    live: RwLock<Vec<String>>,
    auth_token: String,
    admin_port: u16,
}

impl BrokerRoster {
    /// Build roster from seed list; live starts as a clone of seeds.
    ///
    /// Steps: store seeds/auth/admin_port → publish seed snapshot under `live`.
    pub fn new(seeds: Vec<String>, auth_token: String, admin_port: u16) -> Self {
        let live = seeds.clone();
        Self {
            seeds,
            live: RwLock::new(live),
            auth_token,
            admin_port,
        }
    }

    /// Snapshot of current bootstrap addresses (cheap clone).
    ///
    /// Steps: read-lock `live` → clone the vec.
    pub fn snapshot(&self) -> Vec<String> {
        self.live.read().clone()
    }

    /// Replace live roster when `next` is non-empty.
    ///
    /// Steps: if empty return; else write-lock and replace (sorted unique).
    fn publish(&self, next: BTreeSet<String>) {
        if next.is_empty() {
            return;
        }
        let v: Vec<String> = next.into_iter().collect();
        let n = v.len();
        *self.live.write() = v;
        tracing::info!(brokers = n, "proxy broker roster refreshed");
    }

    /// One refresh pass: DNS-expand seeds, then prefer NodeStore Admin list.
    ///
    /// Steps:
    /// 1. DNS `lookup_host` each seed; collect `host:port` strings.
    /// 2. Probe Admin `/admin/v1/brokers` from seed ∪ DNS ∪ current live.
    /// 3. Collect Serving `addr` (and follow `adminHttp` peers when present).
    /// 4. If NodeStore yielded addrs → publish those; else if DNS non-empty → publish DNS;
    ///    else keep prior (blip protection).
    ///
    /// Returns `true` when NodeStore published at least one Serving address.
    pub async fn refresh_once(&self, http: &reqwest::Client) -> bool {
        let mut dns = BTreeSet::new();
        for seed in &self.seeds {
            match lookup_host(seed.as_str()).await {
                Ok(iter) => {
                    for sa in iter {
                        dns.insert(socket_addr_string(sa));
                    }
                }
                Err(err) => {
                    tracing::debug!(%seed, %err, "broker seed DNS lookup failed");
                    if !seed.is_empty() {
                        dns.insert(seed.clone());
                    }
                }
            }
        }

        let mut probes: BTreeSet<String> = dns.clone();
        for a in self.snapshot() {
            probes.insert(a);
        }
        for s in &self.seeds {
            if !s.is_empty() {
                probes.insert(s.clone());
            }
        }

        let mut from_meta = BTreeSet::new();
        for probe in &probes {
            match fetch_serving_addrs(http, probe, self.admin_port, &self.auth_token).await {
                Ok(addrs) => {
                    for a in addrs {
                        from_meta.insert(a);
                    }
                }
                Err(err) => {
                    tracing::debug!(%probe, %err, "broker admin list failed");
                }
            }
        }

        if !from_meta.is_empty() {
            self.publish(from_meta);
            true
        } else if !dns.is_empty() {
            self.publish(dns);
            false
        } else {
            tracing::warn!("broker roster refresh empty; keeping prior snapshot");
            false
        }
    }
}

/// Format a resolved socket as `host:port` (IPv6 bracketed).
fn socket_addr_string(sa: SocketAddr) -> String {
    match sa {
        SocketAddr::V4(v4) => v4.to_string(),
        SocketAddr::V6(v6) => format!("[{}]:{}", v6.ip(), v6.port()),
    }
}

/// Derive Admin HTTP base from an OM advertise `host:port`.
///
/// Steps: split host/port → `http://{host}:{admin_port}`.
fn admin_base_from_om(om_addr: &str, admin_port: u16) -> Option<String> {
    let (host, _) = split_host_port(om_addr)?;
    Some(format!("http://{host}:{admin_port}"))
}

fn split_host_port(addr: &str) -> Option<(&str, &str)> {
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, port) = rest.split_once("]:")?;
        Some((host, port))
    } else {
        addr.rsplit_once(':')
    }
}

/// GET NodeStore broker list and return Serving advertise addresses.
///
/// Steps:
/// 1. Build Admin URL from `om_addr` + `admin_port` (or absolute if already http).
/// 2. Optional `Authorization: Bearer`.
/// 3. Parse JSON array; keep rows with `status=Serving` and non-empty `addr`.
async fn fetch_serving_addrs(
    http: &reqwest::Client,
    om_addr: &str,
    admin_port: u16,
    auth_token: &str,
) -> anyhow::Result<Vec<String>> {
    let base = if om_addr.starts_with("http://") || om_addr.starts_with("https://") {
        om_addr.trim_end_matches('/').to_string()
    } else {
        admin_base_from_om(om_addr, admin_port)
            .ok_or_else(|| anyhow::anyhow!("bad om addr {om_addr}"))?
    };
    let url = om_admin::join(&base, om_admin::paths::BROKERS);
    let mut req = http.get(&url);
    if !auth_token.is_empty() {
        req = req.header(
            om_admin::admin::AUTHORIZATION,
            format!("{}{auth_token}", om_admin::admin::BEARER_PREFIX),
        );
    }
    let body = req.send().await?.error_for_status()?.text().await?;
    let v: Value = serde_json::from_str(&body)?;
    let arr = v
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("brokers json not array"))?;
    let mut out = Vec::new();
    for row in arr {
        let status = row
            .get(om_admin::stats::STATUS)
            .and_then(|x| x.as_str())
            .unwrap_or("");
        if status != node_status::SERVING {
            continue;
        }
        if let Some(addr) = row.get(om_admin::stats::ADDR).and_then(|x| x.as_str()) {
            if !addr.is_empty() {
                out.push(addr.to_string());
            }
        }
    }
    Ok(out)
}

/// Optional Oxia endpoint for NodeStore watch (`addr`, key prefix).
pub struct OxiaWatchConfig {
    pub addr: String,
    pub prefix: String,
}

/// Spawn background roster refresh: Oxia watch pings + periodic list (design/14 §6.1).
///
/// Steps:
/// 1. If `period` is zero → return (tests / static seed only).
/// 2. If `oxia` is set, spawn NodeStore watch → ping channel (same shape as Bookie).
/// 3. Loop: `refresh_once` → wait ping or period timeout (drain coalesced pings).
/// 4. Exit when `stopping` is set or ping channel disconnects.
pub fn spawn_refresh_loop(
    roster: Arc<BrokerRoster>,
    period: Duration,
    stopping: Arc<AtomicBool>,
    oxia: Option<OxiaWatchConfig>,
    metrics: Arc<crate::metrics::ProxyMetrics>,
) {
    if period.is_zero() {
        tracing::info!("proxy broker roster refresh disabled (OM_BROKER_REFRESH_SECS=0)");
        return;
    }
    let (ping_tx, ping_rx) = mpsc::sync_channel::<()>(8);
    // Keep an optional local sender so period-only mode never sees Disconnected.
    let mut keep_tx = Some(ping_tx.clone());
    match oxia {
        Some(cfg) if !cfg.addr.is_empty() => {
            keep_tx = None;
            spawn_nodestore_watch(cfg.addr, cfg.prefix, ping_tx);
        }
        _ => {
            tracing::info!(
                "proxy nodestore watch disabled (OXIA_ADDR unset); period-only roster refresh"
            );
        }
    }
    let ping_rx = Arc::new(Mutex::new(ping_rx));
    tokio::spawn(async move {
        let _keep_tx = keep_tx;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        loop {
            if stopping.load(Ordering::Relaxed) {
                break;
            }
            if !roster.refresh_once(&http).await {
                metrics.roster_refresh_fail();
            }
            let rx = Arc::clone(&ping_rx);
            let alive = tokio::task::spawn_blocking(move || {
                let g = match rx.lock() {
                    Ok(g) => g,
                    Err(e) => e.into_inner(),
                };
                match g.recv_timeout(period) {
                    Ok(()) | Err(RecvTimeoutError::Timeout) => {
                        while g.try_recv().is_ok() {}
                        true
                    }
                    Err(RecvTimeoutError::Disconnected) => false,
                }
            })
            .await
            .unwrap_or(false);
            if !alive || stopping.load(Ordering::Relaxed) {
                break;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_publish_keeps_prior() {
        let r = BrokerRoster::new(vec!["127.0.0.1:6651".into()], String::new(), 8080);
        r.publish(BTreeSet::new());
        assert_eq!(r.snapshot(), vec!["127.0.0.1:6651".to_string()]);
    }

    #[test]
    fn admin_base_from_om_v4() {
        assert_eq!(
            admin_base_from_om("10.0.0.1:6650", 8080).as_deref(),
            Some("http://10.0.0.1:8080")
        );
    }
}
