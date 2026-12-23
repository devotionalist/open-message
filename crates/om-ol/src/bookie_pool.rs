//! Hot-refreshable bookie connection pool (design/20 §3.1).
//!
//! Smoothness invariants:
//! - Produce/consume never dials; reconcile dials on a background OS thread.
//! - Readers clone an `Arc` snapshot of `conns` so in-flight appends keep working
//!   while reconcile publishes a new map.
//! - Registry loss only shrinks **writable** (Create candidates); connections are
//!   retained for OPEN ledger ensembles (incl. Readonly bookies still dialed).
//! - Empty / failed registry scans do not clear the pool.

use open_ledger_client::bookie_registry::BookieInfo;
use open_ledger_client::{dial_bookie, Bookie, BookieId, BookieRegistry};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

/// TCP probe budget when deciding Create-writable membership.
const WRITABLE_PROBE_TIMEOUT: Duration = Duration::from_millis(200);

use crate::registry_watch::spawn_bookie_registry_watch;
use crate::{ol_defaults, ol_env, Error, Result};

/// Observable pool sizes for admin/stats.
#[derive(Clone, Debug, Default)]
pub struct BookiePoolStats {
    /// Connections retained (including non-writable).
    pub known: usize,
    /// Ids eligible for new Create ensembles.
    pub writable: usize,
    /// Largest writable count observed (Create capacity high-water).
    pub writable_highwater: usize,
}

/// Live bookie connections + Create candidate set.
struct PoolState {
    /// All dialed connections; reconcile does not remove entries.
    conns: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
    /// Last known address per id (detect change → re-dial).
    addrs: HashMap<BookieId, String>,
    /// Ordered ids for round-robin Create / fragment pick (Writable only).
    writable: Vec<BookieId>,
    /// High-water of `writable.len()`; never drops on bookie loss (Admin may lower).
    writable_highwater: usize,
}

/// Thread-safe pool with atomic publish of connection maps.
pub struct BookiePool {
    inner: RwLock<PoolState>,
}

impl BookiePool {
    /// Build from bootstrap seed addresses (process start).
    ///
    /// Steps:
    /// 1. Dial each `(id, addr)` on the **caller** thread (must not be a Tokio worker).
    /// 2. Install conns + writable = all successfully dialed seed ids (order preserved).
    ///
    /// Failure: any seed dial error → `Unavailable` (cold start still requires a base set).
    pub fn from_seed(ids: &[BookieId], addrs: &[String]) -> Result<Self> {
        let mut conns = HashMap::new();
        let mut addr_map = HashMap::new();
        let mut writable = Vec::new();
        for (id, addr) in ids.iter().zip(addrs.iter()) {
            let b = dial_bookie(addr)
                .map_err(|e| Error::Unavailable(format!("dial bookie {id} ({addr}): {e}")))?;
            conns.insert(id.clone(), Arc::new(b) as Arc<dyn Bookie>);
            addr_map.insert(id.clone(), addr.clone());
            writable.push(id.clone());
        }
        let highwater = writable.len();
        Ok(Self {
            inner: RwLock::new(PoolState {
                conns: Arc::new(conns),
                addrs: addr_map,
                writable,
                writable_highwater: highwater,
            }),
        })
    }

    /// Cheap clone of the connection map for append/read/recover hot paths.
    pub fn conns_arc(&self) -> Arc<HashMap<BookieId, Arc<dyn Bookie>>> {
        Arc::clone(&self.inner.read().conns)
    }

    /// Snapshot writable ids for Create ensemble selection.
    pub fn writable_ids(&self) -> Vec<BookieId> {
        self.inner.read().writable.clone()
    }

    /// Purpose: Drop unreachable bookies from the Create-writable set.
    ///
    /// Steps:
    /// 1. Snapshot writable ids and their last registry addresses.
    /// 2. TCP-probe each address with [`WRITABLE_PROBE_TIMEOUT`].
    /// 3. Publish the reachable subset. Connections stay for OPEN ledger I/O.
    ///
    /// Oxia ephemeral keys can linger until session timeout, so registry Writable
    /// alone would keep a force-deleted bookie in the Create pool. Unreachable
    /// members must leave writable even while the key is still listed.
    pub fn drop_unreachable_writable(&self) {
        let (writable, addrs) = {
            let g = self.inner.read();
            (g.writable.clone(), g.addrs.clone())
        };
        let reachable: Vec<BookieId> = writable
            .into_iter()
            .filter(|id| {
                addrs
                    .get(id)
                    .map(|addr| addr_reachable(addr))
                    .unwrap_or(false)
            })
            .collect();
        let mut g = self.inner.write();
        g.writable = reachable;
    }

    /// Pool sizes for stats.
    pub fn stats(&self) -> BookiePoolStats {
        let g = self.inner.read();
        BookiePoolStats {
            known: g.conns.len(),
            writable: g.writable.len(),
            writable_highwater: g.writable_highwater,
        }
    }

    /// Current writable high-water for Create admission.
    ///
    /// Steps: read-lock → copy `writable_highwater`.
    pub fn writable_highwater(&self) -> usize {
        self.inner.read().writable_highwater
    }

    /// Purpose: Raise the in-memory writable high-water if `n` is larger.
    ///
    /// Steps: write-lock → `writable_highwater = max(current, n)`.
    pub fn raise_writable_highwater(&self, n: usize) {
        let mut g = self.inner.write();
        if n > g.writable_highwater {
            g.writable_highwater = n;
        }
    }

    /// Purpose: Set the in-memory writable high-water (planned scale-in lower).
    ///
    /// Steps: write-lock → store `n`. Callers refuse `n` below live writable.
    pub fn set_writable_highwater(&self, n: usize) {
        self.inner.write().writable_highwater = n;
    }

    /// Apply a successful registry snapshot without disrupting live traffic.
    ///
    /// Steps:
    /// 1. If `alive` is empty → return (blip protection).
    /// 2. Dial every alive bookie (any state) when missing/address-changed; keep old
    ///    conn on dial failure.
    /// 3. `writable` = alive ∩ Writable ∩ isolation ∩ dialed.
    /// 4. If that set is empty → keep prior writable (do not wipe Create pool).
    /// 5. Publish new `conns` Arc under write lock.
    pub fn reconcile_registry(&self, alive: &[BookieInfo], isolation: Option<&str>) {
        if alive.is_empty() {
            tracing::warn!("bookie registry list empty; keeping prior writable pool");
            return;
        }

        let (mut conns, mut addrs) = {
            let g = self.inner.read();
            ((*g.conns).clone(), g.addrs.clone())
        };

        let mut seen = HashSet::new();
        let mut desired_writable = Vec::new();
        for info in alive {
            if !seen.insert(info.bookie_id.clone()) {
                continue;
            }
            let id = &info.bookie_id;
            let addr = &info.address;
            let need_dial = match addrs.get(id) {
                Some(prev) => prev != addr || !conns.contains_key(id),
                None => true,
            };
            if need_dial {
                match dial_bookie(addr) {
                    Ok(b) => {
                        tracing::info!(
                            bookie_id = %id,
                            %addr,
                            state = %info.state,
                            "bookie pool dialed (registry)"
                        );
                        conns.insert(id.clone(), Arc::new(b) as Arc<dyn Bookie>);
                        addrs.insert(id.clone(), addr.clone());
                    }
                    Err(err) => {
                        tracing::warn!(
                            bookie_id = %id,
                            %addr,
                            %err,
                            "bookie dial failed; keeping prior conn if any"
                        );
                    }
                }
            }
            if info.is_writable()
                && info.matches_isolation(isolation)
                && conns.contains_key(id)
                && addr_reachable(addr)
            {
                desired_writable.push(id.clone());
            }
        }

        if desired_writable.is_empty() {
            tracing::warn!(
                "registry reconcile yielded zero Writable dialable bookies; keeping prior writable"
            );
            // Still publish conn map growth (Readonly / new dials) without wiping writable.
            let mut g = self.inner.write();
            g.conns = Arc::new(conns);
            g.addrs = addrs;
            return;
        }

        let known = conns.len();
        let writable_n = desired_writable.len();
        let mut g = self.inner.write();
        g.conns = Arc::new(conns);
        g.addrs = addrs;
        g.writable = desired_writable;
        if writable_n > g.writable_highwater {
            g.writable_highwater = writable_n;
        }
        tracing::info!(
            known,
            writable = writable_n,
            isolation = isolation.unwrap_or(""),
            "bookie pool reconciled from registry"
        );
    }
}

/// Spawn registry reconcile: Oxia watch pings + periodic list fallback.
///
/// Steps:
/// 1. Read `OL_BOOKIE_RECONCILE_SECS` (default 5); `0` disables the loop.
/// 2. Optional isolation from `OL_ISOLATION_GROUP`.
/// 3. Spawn Oxia notification watch → ping channel.
/// 4. Loop: wait ping or timeout → `registry.list_alive` → `pool.reconcile_registry`.
pub fn spawn_reconcile_loop(
    pool: Arc<BookiePool>,
    registry: Arc<dyn BookieRegistry>,
    oxia_addr: String,
) {
    let secs = std::env::var(ol_env::OL_BOOKIE_RECONCILE_SECS)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(ol_defaults::BOOKIE_RECONCILE_SECS);
    if secs == 0 {
        tracing::info!("bookie registry reconcile disabled (OL_BOOKIE_RECONCILE_SECS=0)");
        return;
    }
    let isolation = std::env::var(ol_env::OL_ISOLATION_GROUP)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let (ping_tx, ping_rx) = mpsc::sync_channel::<()>(8);
    spawn_bookie_registry_watch(oxia_addr, ping_tx);

    std::thread::Builder::new()
        .name("ol-bookie-reconcile".into())
        .spawn(move || {
            let timeout = Duration::from_secs(secs);
            loop {
                match ping_rx.recv_timeout(timeout) {
                    Ok(()) | Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => {
                        tracing::warn!("bookie watch channel closed; reconcile loop exit");
                        return;
                    }
                }
                // Drain coalesced pings.
                while ping_rx.try_recv().is_ok() {}
                match registry.list_alive() {
                    Ok(rows) => {
                        pool.reconcile_registry(&rows, isolation.as_deref());
                    }
                    Err(err) => {
                        tracing::warn!(%err, "bookie registry list failed; keeping prior pool");
                    }
                }
            }
        })
        .expect("spawn ol-bookie-reconcile");
}

/// Purpose: Return true when `addr` accepts a TCP handshake within the probe budget.
///
/// Steps: resolve `host:port` → `connect_timeout` → true on success.
/// Failure: DNS miss, timeout, or connection refused → false.
fn addr_reachable(addr: &str) -> bool {
    let Ok(mut iter) = addr.to_socket_addrs() else {
        return false;
    };
    let Some(sock) = iter.next() else {
        return false;
    };
    TcpStream::connect_timeout(&sock, WRITABLE_PROBE_TIMEOUT).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use open_ledger_client::bookie_registry::state;

    #[test]
    fn empty_registry_does_not_clear_writable() {
        let pool = BookiePool {
            inner: RwLock::new(PoolState {
                conns: Arc::new(HashMap::new()),
                addrs: HashMap::new(),
                writable: vec!["bookie-0".into()],
                writable_highwater: 1,
            }),
        };
        pool.reconcile_registry(&[], None);
        assert_eq!(pool.writable_ids(), vec!["bookie-0".to_string()]);
    }

    #[test]
    fn readonly_not_added_to_writable_without_dial() {
        // No real dial: reconcile with Readonly-only list leaves prior writable when
        // desired_writable would be empty (bookie not in conns).
        let pool = BookiePool {
            inner: RwLock::new(PoolState {
                conns: Arc::new(HashMap::new()),
                addrs: HashMap::new(),
                writable: vec!["seed".into()],
                writable_highwater: 1,
            }),
        };
        let mut ro = BookieInfo::new("bookie-1", "127.0.0.1:1");
        ro.state = state::READONLY.into();
        pool.reconcile_registry(&[ro], None);
        assert_eq!(pool.writable_ids(), vec!["seed".to_string()]);
    }

    #[test]
    fn unreachable_writable_is_dropped() {
        let pool = BookiePool {
            inner: RwLock::new(PoolState {
                conns: Arc::new(HashMap::new()),
                addrs: HashMap::from([
                    ("dead".into(), "127.0.0.1:1".into()),
                    ("also-dead".into(), "127.0.0.1:1".into()),
                ]),
                writable: vec!["dead".into(), "also-dead".into()],
                writable_highwater: 2,
            }),
        };
        pool.drop_unreachable_writable();
        assert!(pool.writable_ids().is_empty());
        assert_eq!(pool.writable_highwater(), 2);
    }

    #[test]
    fn highwater_does_not_drop_when_writable_shrinks() {
        let pool = BookiePool {
            inner: RwLock::new(PoolState {
                conns: Arc::new(HashMap::new()),
                addrs: HashMap::new(),
                writable: vec!["a".into(), "b".into(), "c".into()],
                writable_highwater: 6,
            }),
        };
        pool.reconcile_registry(&[], None);
        assert_eq!(pool.writable_highwater(), 6);
        pool.set_writable_highwater(4);
        assert_eq!(pool.writable_highwater(), 4);
        pool.raise_writable_highwater(5);
        assert_eq!(pool.writable_highwater(), 5);
    }
}
