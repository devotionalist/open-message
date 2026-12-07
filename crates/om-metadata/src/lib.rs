//! OM metadata: RawStore CAS KV + typed Ownership / Index / Cursor / Idem.

mod cursor;
mod http_store;
mod idem;
mod index;
mod memory;
mod node;
mod ownership;
mod oxia_store;
mod types;

pub use cursor::*;
pub use http_store::HttpStore;
pub use idem::*;
pub use index::*;
pub use memory::MemoryStore;
pub use node::*;
pub use ownership::*;
pub use oxia_store::{OxiaKv, OxiaStore};
pub use types::*;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("not found")]
    NotFound,
    #[error("version conflict")]
    VersionConflict,
    #[error("cas rejected")]
    CasRejected,
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

#[async_trait]
pub trait RawStore: Send + Sync {
    async fn get(&self, key: &str) -> Result<(Vec<u8>, u64)>;
    async fn cas(&self, key: &str, expect_version: u64, value: Vec<u8>) -> Result<u64>;
    async fn delete(&self, key: &str, expect_version: u64) -> Result<()>;
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>>;
}

pub trait Clock: Send + Sync {
    fn now_unix_milli(&self) -> i64;
}

pub struct SystemClock;
impl Clock for SystemClock {
    fn now_unix_milli(&self) -> i64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }
}

pub struct Store {
    pub raw: Arc<dyn RawStore>,
    pub clock: Arc<dyn Clock>,
}

impl Store {
    pub fn new(raw: Arc<dyn RawStore>, clock: Arc<dyn Clock>) -> Self {
        Self { raw, clock }
    }

    pub fn with_memory() -> Self {
        Self::new(Arc::new(MemoryStore::new()), Arc::new(SystemClock))
    }
}

pub fn ownership_key(ns: &str, bundle_id: &str) -> String {
    format!("own/{ns}/{bundle_id}")
}
pub fn index_key(tenant: &str, ns: &str, topic: &str) -> String {
    format!("idx/{tenant}/{ns}/{topic}")
}
pub fn cursor_key(tenant: &str, ns: &str, topic: &str, sub: &str) -> String {
    format!("cur/{tenant}/{ns}/{topic}/{sub}")
}
pub fn node_key(broker_id: &str) -> String {
    format!("node/broker/{broker_id}")
}
pub fn idem_key(tenant: &str, ns: &str, topic: &str, producer: &str) -> String {
    format!("idem/{tenant}/{ns}/{topic}/{producer}")
}

pub async fn get_json<T: DeserializeOwned>(raw: &dyn RawStore, key: &str) -> Result<Record<T>> {
    let (b, ver) = raw.get(key).await?;
    let v: T = serde_json::from_slice(&b).map_err(|e| Error::Other(e.into()))?;
    Ok(Record {
        value: v,
        version: ver,
    })
}

pub async fn cas_json<T: Serialize>(
    raw: &dyn RawStore,
    key: &str,
    expect: u64,
    v: &T,
) -> Result<u64> {
    let b = serde_json::to_vec(v).map_err(|e| Error::Other(e.into()))?;
    raw.cas(key, expect, b).await
}

/// Open metadata backend from env (`METADATA_BACKEND`).
pub async fn open_from_env() -> Result<Store> {
    let backend = std::env::var("METADATA_BACKEND")
        .unwrap_or_else(|_| "oxia".into())
        .to_lowercase();
    let raw: Arc<dyn RawStore> = match backend.as_str() {
        "memory" => Arc::new(MemoryStore::new()),
        "metakv" | "http" => {
            let url = std::env::var("METAKV_URL")
                .or_else(|_| std::env::var("OXIA_ADDR"))
                .unwrap_or_else(|_| "http://127.0.0.1:6700".into());
            let url = if url.starts_with("http") {
                url
            } else {
                format!("http://{url}")
            };
            Arc::new(HttpStore::new(url))
        }
        "oxia" | "" => {
            let addr = std::env::var("OXIA_ADDR")
                .unwrap_or_else(|_| "oxia.open-ledger.svc.cluster.local:6648".into());
            let prefix = std::env::var("OXIA_PREFIX").unwrap_or_else(|_| "/om/".into());
            Arc::new(OxiaStore::connect(&addr, &prefix)?)
        }
        "openkv" => {
            let url = std::env::var("OPENKV_HTTP")
                .unwrap_or_else(|_| "http://127.0.0.1:19000".into());
            tracing::warn!(%url, "METADATA_BACKEND=openkv using HTTP CAS");
            Arc::new(HttpStore::new(url))
        }
        other => {
            return Err(Error::Other(anyhow::anyhow!(
                "unknown METADATA_BACKEND={other}"
            )))
        }
    };
    Ok(Store::new(raw, Arc::new(SystemClock)))
}