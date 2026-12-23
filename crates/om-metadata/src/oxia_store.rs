//! Native Oxia [`RawStore`] via [`oxia-client`](https://github.com/oxia-db/oxia-client-rust) 0.3.
//!
//! The client is single-threaded (compio). Calls from Tokio go through a channel
//! to a dedicated bridge thread, same pattern as open-ledger's OxiaCoord.

use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread;
use std::time::Duration;

use async_trait::async_trait;
use futures::TryStreamExt;
use oxia::{OxiaClient, OxiaError};

use crate::{Error, RawStore, Result};

enum Req {
    Get {
        key: String,
        resp: SyncSender<Result<(Vec<u8>, u64)>>,
    },
    Put {
        key: String,
        value: Vec<u8>,
        expect: u64,
        resp: SyncSender<Result<u64>>,
    },
    Delete {
        key: String,
        expect: u64,
        resp: SyncSender<Result<()>>,
    },
    Range {
        min: String,
        max: String,
        resp: SyncSender<Result<Vec<(String, Vec<u8>, u64)>>>,
    },
}

/// Sync handle to one Oxia session. Shared by OM metadata and OL ledger meta.
#[derive(Clone)]
pub struct OxiaKv {
    tx: SyncSender<Req>,
}

impl OxiaKv {
    /// Spawn the Oxia/compio bridge thread and wait until the client is ready.
    ///
    /// Steps:
    /// 1. Create request/ready sync channels.
    /// 2. Spawn named `oxia-om` thread running `run_bridge`.
    /// 3. Wait up to 30s for ready Ok; fail on timeout or connect error.
    pub fn connect(service_address: impl Into<String>) -> Result<Self> {
        let addr = service_address.into();
        let (tx, rx) = mpsc::sync_channel(256);
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        thread::Builder::new()
            .name("oxia-om".into())
            .spawn(move || run_bridge(addr, rx, ready_tx))
            .map_err(|e| Error::Other(e.into()))?;
        ready_rx
            .recv_timeout(Duration::from_secs(30))
            .map_err(|_| Error::Other(anyhow::anyhow!("oxia bridge start timeout")))?
            .map_err(|e| Error::Other(anyhow::anyhow!(e)))?;
        Ok(Self { tx })
    }

    /// Send one request to the bridge and block for the reply.
    ///
    /// Steps: build oneshot channel → enqueue `Req` → recv result.
    fn call<T>(&self, make: impl FnOnce(SyncSender<Result<T>>) -> Req) -> Result<T> {
        let (resp_tx, resp_rx) = mpsc::sync_channel(1);
        self.tx
            .send(make(resp_tx))
            .map_err(|_| Error::Other(anyhow::anyhow!("oxia bridge closed")))?;
        resp_rx
            .recv()
            .map_err(|_| Error::Other(anyhow::anyhow!("oxia bridge closed")))?
    }

    /// Blocking get on the bridge thread.
    ///
    /// Steps: enqueue `Req::Get` → map Oxia KeyNotFound / value+version.
    pub fn get_sync(&self, key: &str) -> Result<(Vec<u8>, u64)> {
        self.call(|resp| Req::Get {
            key: key.to_string(),
            resp,
        })
    }

    /// Blocking put with expected version.
    ///
    /// `expect == 0` means create-only (`expected_record_not_exists`).
    /// Callers pass the OM version (`Oxia version_id + 1`); see [`om_version`].
    /// Steps: enqueue `Req::Put` → return new OM version.
    pub fn put_sync(&self, key: &str, expect: u64, value: Vec<u8>) -> Result<u64> {
        self.call(|resp| Req::Put {
            key: key.to_string(),
            value,
            expect,
            resp,
        })
    }

    /// Blocking delete with expected version.
    ///
    /// Steps: enqueue `Req::Delete` → map Oxia errors.
    pub fn delete_sync(&self, key: &str, expect: u64) -> Result<()> {
        self.call(|resp| Req::Delete {
            key: key.to_string(),
            expect,
            resp,
        })
    }

    /// Blocking inclusive key range scan.
    ///
    /// Steps: enqueue `Req::Range` → collect `(key, value, version)` rows.
    pub fn range_sync(&self, min: &str, max: &str) -> Result<Vec<(String, Vec<u8>, u64)>> {
        self.call(|resp| Req::Range {
            min: min.to_string(),
            max: max.to_string(),
            resp,
        })
    }
}

/// Prefixed OM metadata store (`OXIA_PREFIX`, default `/om/`).
#[derive(Clone)]
pub struct OxiaStore {
    kv: OxiaKv,
    prefix: String,
}

impl OxiaStore {
    /// Connect and normalize `prefix` to end with `/`.
    ///
    /// Steps: normalize prefix → [`OxiaKv::connect`] → log and return store.
    pub fn connect(service_address: &str, prefix: &str) -> Result<Self> {
        let prefix = if prefix.is_empty() {
            "/om/".to_string()
        } else if prefix.ends_with('/') {
            prefix.to_string()
        } else {
            format!("{prefix}/")
        };
        let kv = OxiaKv::connect(service_address)?;
        tracing::info!(addr = service_address, %prefix, "using Oxia metadata");
        Ok(Self { kv, prefix })
    }

    /// Shared low-level Oxia handle (also used by OL ledger meta).
    ///
    /// Steps: return a reference to the bridged [`OxiaKv`].
    pub fn kv(&self) -> &OxiaKv {
        &self.kv
    }

    /// Prefix a logical OM key with the store prefix.
    ///
    /// Steps: concatenate `prefix` and `key`.
    fn full(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }
}

#[async_trait]
impl RawStore for OxiaStore {
    /// Steps: prefix key → `spawn_blocking` → `get_sync`.
    async fn get(&self, key: &str) -> Result<(Vec<u8>, u64)> {
        let s = self.clone();
        let key = self.full(key);
        tokio::task::spawn_blocking(move || s.kv.get_sync(&key))
            .await
            .map_err(|e| Error::Other(e.into()))?
    }

    /// Steps: prefix key → `spawn_blocking` → `put_sync` with expect version.
    async fn cas(&self, key: &str, expect_version: u64, value: Vec<u8>) -> Result<u64> {
        let s = self.clone();
        let key = self.full(key);
        tokio::task::spawn_blocking(move || s.kv.put_sync(&key, expect_version, value))
            .await
            .map_err(|e| Error::Other(e.into()))?
    }

    /// Steps: prefix key → `spawn_blocking` → `delete_sync`.
    async fn delete(&self, key: &str, expect_version: u64) -> Result<()> {
        let s = self.clone();
        let key = self.full(key);
        tokio::task::spawn_blocking(move || s.kv.delete_sync(&key, expect_version))
            .await
            .map_err(|e| Error::Other(e.into()))?
    }

    /// List keys under `prefix` (Oxia slash-aware / hierarchical order safe).
    ///
    /// Steps:
    /// 1. Range-scan from `full(prefix)` with an **unbounded** end key.
    ///    Oxia Legacy/Hierarchical order sorts fewer `/` before deeper keys, so
    ///    a shallow end like `prefix+\u{ff}` excludes nested keys such as
    ///    `own/{tenant}/{ns}/{bundle}` (see oxia-client `key::compare`).
    /// 2. Keep only keys that still `starts_with` the full prefix (unbounded
    ///    end can surface later keys from other trees).
    /// 3. Strip the store prefix and return logical OM keys.
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let s = self.clone();
        let min = self.full(prefix);
        let strip = self.prefix.clone();
        tokio::task::spawn_blocking(move || {
            // Empty exclusive end = no upper bound in oxia-client range_scan.
            let rows = s.kv.range_sync(&min, "")?;
            Ok(rows
                .into_iter()
                .filter(|(k, _, _)| k.starts_with(&min))
                .filter_map(|(k, _, _)| k.strip_prefix(&strip).map(|s| s.to_string()))
                .collect())
        })
        .await
        .map_err(|e| Error::Other(e.into()))?
    }

    /// Scan keys and values under `prefix` in one unbounded range.
    ///
    /// Steps:
    /// 1. Range-scan from `full(prefix)` with an unbounded end.
    /// 2. Keep rows whose key still starts with the full prefix.
    /// 3. Strip the store prefix and return logical key, value, and version.
    async fn scan_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>, u64)>> {
        let s = self.clone();
        let min = self.full(prefix);
        let strip = self.prefix.clone();
        tokio::task::spawn_blocking(move || {
            let rows = s.kv.range_sync(&min, "")?;
            Ok(rows
                .into_iter()
                .filter(|(k, _, _)| k.starts_with(&min))
                .filter_map(|(k, v, ver)| {
                    k.strip_prefix(&strip)
                        .map(|logical| (logical.to_string(), v, ver))
                })
                .collect())
        })
        .await
        .map_err(|e| Error::Other(e.into()))?
    }
}

/// Map an Oxia `version_id` onto the OM/OL CAS version.
///
/// Oxia can assign `version_id == 0` to the first record on a shard. OM treats
/// CAS expect `0` as create-if-absent, so a stored version of `0` would make
/// every later update look like a create and fail with `VersionConflict`.
/// Expose `version_id + 1` so existing records always have version `>= 1`.
fn om_version(version_id: i64) -> u64 {
    version_id.max(0) as u64 + 1
}

/// Convert an OM CAS expect-version back to the Oxia `version_id`.
///
/// Returns `None` when `expect == 0` (create-if-absent). Otherwise returns
/// `expect - 1`, including Oxia version `0`.
fn oxia_version_id(expect: u64) -> Option<i64> {
    if expect == 0 {
        None
    } else {
        Some((expect - 1) as i64)
    }
}

/// Map Oxia client errors onto metadata [`Error`].
///
/// Steps: `KeyNotFound` → `NotFound`; `UnexpectedVersionId` → `VersionConflict`;
/// `ShardMoved` → `ShardMoving`; else `Other`.
fn map_err(err: OxiaError) -> Error {
    match err {
        OxiaError::KeyNotFound => Error::NotFound,
        OxiaError::UnexpectedVersionId => Error::VersionConflict,
        OxiaError::ShardMoved => Error::ShardMoving,
        other => Error::Other(anyhow::anyhow!("oxia: {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_moved_maps_to_shard_moving() {
        assert!(matches!(map_err(OxiaError::ShardMoved), Error::ShardMoving));
    }

    #[test]
    fn oxia_version_zero_maps_to_om_version_one() {
        assert_eq!(om_version(0), 1);
        assert_eq!(oxia_version_id(1), Some(0));
        assert_eq!(oxia_version_id(0), None);
        assert_eq!(om_version(322), 323);
        assert_eq!(oxia_version_id(323), Some(322));
    }
}

/// True when an Oxia error means the client session is gone and must be rebuilt.
fn session_dead(err: &Error) -> bool {
    err.to_string().to_ascii_lowercase().contains("session")
}

/// Collect a range scan via stream so large prefixes are not bound by the 30s
/// `.await` collect timeout (full Index / LedgerMeta reconcile).
///
/// Steps:
/// 1. Open `range_scan(min, max).stream()`.
/// 2. Pull every record; map key/value/version.
/// 3. Map Oxia errors through [`map_err`].
async fn collect_range_scan(
    client: &OxiaClient,
    min: String,
    max: String,
) -> Result<Vec<(String, Vec<u8>, u64)>> {
    let mut stream = client
        .range_scan(min, max)
        .stream()
        .await
        .map_err(map_err)?;
    let mut out = Vec::new();
    while let Some(r) = stream.try_next().await.map_err(map_err)? {
        out.push((
            r.key,
            r.value.unwrap_or_default().to_vec(),
            om_version(r.version.version_id),
        ));
    }
    Ok(out)
}

/// Reconnect `OxiaClient` after session death. Retries until success.
async fn reconnect_client(addr: &str) -> OxiaClient {
    loop {
        match OxiaClient::connect(addr).await {
            Ok(c) => return c,
            Err(_) => {
                compio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// Compio runtime loop: connect Oxia, signal ready, then serve `Req` forever.
///
/// Steps:
/// 1. Build compio runtime; connect `OxiaClient`.
/// 2. Signal ready Ok/Err.
/// 3. For each request: Get/Put/Delete/Range against the client and reply.
/// 4. On session death, reconnect the client and retry that request once.
fn run_bridge(addr: String, rx: Receiver<Req>, ready: SyncSender<std::result::Result<(), String>>) {
    let rt = match compio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            let _ = ready.send(Err(e.to_string()));
            return;
        }
    };
    rt.block_on(async move {
        let mut client = match OxiaClient::connect(addr.clone()).await {
            Ok(c) => c,
            Err(err) => {
                let _ = ready.send(Err(err.to_string()));
                return;
            }
        };
        let _ = ready.send(Ok(()));
        while let Ok(req) = rx.recv() {
            match req {
                Req::Get { key, resp } => {
                    let mut out = match client.get(key.clone()).await {
                        Ok(rec) => Ok((
                            rec.value.unwrap_or_default().to_vec(),
                            om_version(rec.version.version_id),
                        )),
                        Err(e) => Err(map_err(e)),
                    };
                    if out.as_ref().err().is_some_and(session_dead) {
                        client = reconnect_client(&addr).await;
                        out = match client.get(key).await {
                            Ok(rec) => Ok((
                                rec.value.unwrap_or_default().to_vec(),
                                om_version(rec.version.version_id),
                            )),
                            Err(e) => Err(map_err(e)),
                        };
                    }
                    let _ = resp.send(out);
                }
                Req::Put {
                    key,
                    value,
                    expect,
                    resp,
                } => {
                    let put_once = |client: &OxiaClient, key: String, value: Vec<u8>| {
                        let mut put = client.put(key, value);
                        put = match oxia_version_id(expect) {
                            None => put.expected_record_not_exists(),
                            Some(id) => put.expected_version_id(id),
                        };
                        put
                    };
                    let mut out = put_once(&client, key.clone(), value.clone())
                        .await
                        .map(|r| om_version(r.version.version_id))
                        .map_err(map_err);
                    if out.as_ref().err().is_some_and(session_dead) {
                        client = reconnect_client(&addr).await;
                        out = put_once(&client, key, value)
                            .await
                            .map(|r| om_version(r.version.version_id))
                            .map_err(map_err);
                    }
                    let _ = resp.send(out);
                }
                Req::Delete { key, expect, resp } => {
                    let del_once = |client: &OxiaClient, key: String| {
                        let mut del = client.delete(key);
                        if let Some(id) = oxia_version_id(expect) {
                            del = del.expected_version_id(id);
                        }
                        del
                    };
                    let mut out = del_once(&client, key.clone()).await.map_err(map_err);
                    if out.as_ref().err().is_some_and(session_dead) {
                        client = reconnect_client(&addr).await;
                        out = del_once(&client, key).await.map_err(map_err);
                    }
                    let _ = resp.send(out);
                }
                Req::Range { min, max, resp } => {
                    let mut out = collect_range_scan(&client, min.clone(), max.clone()).await;
                    if out.as_ref().err().is_some_and(session_dead) {
                        client = reconnect_client(&addr).await;
                        out = collect_range_scan(&client, min, max).await;
                    }
                    let _ = resp.send(out);
                }
            }
        }
    });
}
