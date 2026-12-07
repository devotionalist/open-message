//! Native Oxia [`RawStore`] via [`oxia-client`](https://github.com/oxia-db/oxia-client-rust) 0.2.
//!
//! The client is single-threaded (compio). Calls from Tokio go through a channel
//! to a dedicated bridge thread, same pattern as open-ledger's OxiaCoord.

use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread;
use std::time::Duration;

use async_trait::async_trait;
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

    fn call<T>(&self, make: impl FnOnce(SyncSender<Result<T>>) -> Req) -> Result<T> {
        let (resp_tx, resp_rx) = mpsc::sync_channel(1);
        self.tx
            .send(make(resp_tx))
            .map_err(|_| Error::Other(anyhow::anyhow!("oxia bridge closed")))?;
        resp_rx
            .recv()
            .map_err(|_| Error::Other(anyhow::anyhow!("oxia bridge closed")))?
    }

    pub fn get_sync(&self, key: &str) -> Result<(Vec<u8>, u64)> {
        self.call(|resp| Req::Get {
            key: key.to_string(),
            resp,
        })
    }

    /// `expect == 0` means create-only (`expected_record_not_exists`).
    pub fn put_sync(&self, key: &str, expect: u64, value: Vec<u8>) -> Result<u64> {
        self.call(|resp| Req::Put {
            key: key.to_string(),
            value,
            expect,
            resp,
        })
    }

    pub fn delete_sync(&self, key: &str, expect: u64) -> Result<()> {
        self.call(|resp| Req::Delete {
            key: key.to_string(),
            expect,
            resp,
        })
    }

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

    pub fn kv(&self) -> &OxiaKv {
        &self.kv
    }

    fn full(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }
}

#[async_trait]
impl RawStore for OxiaStore {
    async fn get(&self, key: &str) -> Result<(Vec<u8>, u64)> {
        let s = self.clone();
        let key = self.full(key);
        tokio::task::spawn_blocking(move || s.kv.get_sync(&key))
            .await
            .map_err(|e| Error::Other(e.into()))?
    }

    async fn cas(&self, key: &str, expect_version: u64, value: Vec<u8>) -> Result<u64> {
        let s = self.clone();
        let key = self.full(key);
        tokio::task::spawn_blocking(move || s.kv.put_sync(&key, expect_version, value))
            .await
            .map_err(|e| Error::Other(e.into()))?
    }

    async fn delete(&self, key: &str, expect_version: u64) -> Result<()> {
        let s = self.clone();
        let key = self.full(key);
        tokio::task::spawn_blocking(move || s.kv.delete_sync(&key, expect_version))
            .await
            .map_err(|e| Error::Other(e.into()))?
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let s = self.clone();
        let min = self.full(prefix);
        let max = format!("{min}\u{ff}");
        let strip = self.prefix.clone();
        tokio::task::spawn_blocking(move || {
            let rows = s.kv.range_sync(&min, &max)?;
            Ok(rows
                .into_iter()
                .filter_map(|(k, _, _)| k.strip_prefix(&strip).map(|s| s.to_string()))
                .collect())
        })
        .await
        .map_err(|e| Error::Other(e.into()))?
    }
}

fn map_err(err: OxiaError) -> Error {
    match err {
        OxiaError::KeyNotFound => Error::NotFound,
        OxiaError::UnexpectedVersionId => Error::VersionConflict,
        other => Error::Other(anyhow::anyhow!("oxia: {other}")),
    }
}

fn run_bridge(addr: String, rx: Receiver<Req>, ready: SyncSender<std::result::Result<(), String>>) {
    let rt = match compio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            let _ = ready.send(Err(e.to_string()));
            return;
        }
    };
    rt.block_on(async move {
        let client = match OxiaClient::connect(addr).await {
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
                    let out = match client.get(key).await {
                        Ok(rec) => Ok((
                            rec.value.unwrap_or_default().to_vec(),
                            rec.version.version_id.max(0) as u64,
                        )),
                        Err(e) => Err(map_err(e)),
                    };
                    let _ = resp.send(out);
                }
                Req::Put {
                    key,
                    value,
                    expect,
                    resp,
                } => {
                    let mut put = client.put(key, value);
                    put = if expect == 0 {
                        put.expected_record_not_exists()
                    } else {
                        put.expected_version_id(expect as i64)
                    };
                    let out = put
                        .await
                        .map(|r| r.version.version_id.max(0) as u64)
                        .map_err(map_err);
                    let _ = resp.send(out);
                }
                Req::Delete { key, expect, resp } => {
                    let mut del = client.delete(key);
                    if expect != 0 {
                        del = del.expected_version_id(expect as i64);
                    }
                    let _ = resp.send(del.await.map_err(map_err));
                }
                Req::Range { min, max, resp } => {
                    let out = client
                        .range_scan(min, max)
                        .await
                        .map(|recs| {
                            recs.into_iter()
                                .map(|r| {
                                    (
                                        r.key,
                                        r.value.unwrap_or_default().to_vec(),
                                        r.version.version_id.max(0) as u64,
                                    )
                                })
                                .collect()
                        })
                        .map_err(map_err);
                    let _ = resp.send(out);
                }
            }
        }
    });
}
