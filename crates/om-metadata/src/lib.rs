//! OM metadata facade: CAS [`RawStore`] plus typed Ownership / Index / Cursor / Idem APIs.
//!
//! Backends: Oxia (production default) and in-memory (tests). OpenKV is not supported.

mod ackset;
mod bookie_create;
mod bundle;
mod constants;
mod cursor;
mod idem;
mod index;
mod memory;
mod node;
mod ns_policy;
mod ownership;
mod oxia_store;
mod partition;
mod prepared;
mod schema;
mod tenant;
mod types;

pub use ackset::AckSet;
pub use bookie_create::bookie_create_key;
pub use bundle::{
    bundle_id_for_topic, bundle_id_for_topic_version, bundle_ids, bundle_index_for_topic, fnv1a32,
    format_bundle_id, BundleMapVersion, BUNDLE_MAP_V1, BUNDLE_MAP_V2, DEFAULT_BUNDLE_MAP_VERSION,
    DEFAULT_NUM_BUNDLES, FULL_RANGE_BUNDLE,
};
pub use constants::{
    backend, defaults as meta_defaults, env as meta_env, kv as meta_kv, open_hint,
};

pub use cursor::*;
pub use idem::*;
pub use index::*;
pub use memory::MemoryStore;
pub use node::*;
pub use ns_policy::*;
pub use ownership::*;
pub use oxia_store::{OxiaKv, OxiaStore};
pub use partition::*;
pub use prepared::*;
pub use schema::*;
pub use tenant::*;
pub use types::*;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::Arc;
use thiserror::Error;

/// Metadata / CAS errors.
#[derive(Debug, Error)]
pub enum Error {
    #[error("not found")]
    NotFound,
    #[error("version conflict")]
    VersionConflict,
    /// Logical reject (e.g. not owner, standby not ready) distinct from KV version mismatch.
    #[error("cas rejected")]
    CasRejected,
    /// Oxia shard split/merge while the call was in flight (`ErrShardMoving`).
    #[error("shard moving")]
    ShardMoving,
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Byte-oriented compare-and-swap key/value store.
#[async_trait]
pub trait RawStore: Send + Sync {
    /// Read value and CAS version for `key`.
    ///
    /// Steps: lookup key → return `(bytes, version)` or `NotFound`.
    async fn get(&self, key: &str) -> Result<(Vec<u8>, u64)>;
    /// Compare-and-swap write.
    ///
    /// Steps: if current version == `expect_version`, store `value` and bump version;
    /// otherwise return `VersionConflict`. `expect_version == 0` means create-if-absent.
    async fn cas(&self, key: &str, expect_version: u64, value: Vec<u8>) -> Result<u64>;
    /// Delete when the stored version matches `expect_version`.
    ///
    /// Steps: lookup key → require version match → remove; else `NotFound` / `VersionConflict`.
    async fn delete(&self, key: &str, expect_version: u64) -> Result<()>;
    /// List keys under `prefix` (backend-defined ordering).
    ///
    /// Steps: scan keys with the given prefix → return logical key strings.
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>>;
    /// Scan keys and values under `prefix`.
    ///
    /// Purpose: full Index / prepared reconcile must finish quickly enough that
    /// two snapshots can match on a live cluster.
    ///
    /// Steps: default lists keys then `get`s each; backends that can range-scan
    /// values override this. Missing keys are skipped. Any other error fails
    /// the scan so callers cannot treat a partial listing as complete.
    async fn scan_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>, u64)>> {
        let keys = self.list_prefix(prefix).await?;
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            match self.get(&key).await {
                Ok((value, version)) => out.push((key, value, version)),
                Err(Error::NotFound) => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }
}

/// Injectable clock for lease expiry (tests may freeze time).
pub trait Clock: Send + Sync {
    /// Unix epoch milliseconds for lease math.
    ///
    /// Steps: return current time as milliseconds since UNIX epoch.
    fn now_unix_milli(&self) -> i64;
}

/// Wall-clock implementation of [`Clock`].
pub struct SystemClock;
impl Clock for SystemClock {
    /// Steps: read `SystemTime::now` → duration since UNIX_EPOCH → millis as i64.
    fn now_unix_milli(&self) -> i64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }
}

/// Typed metadata API over a shared [`RawStore`] + [`Clock`].
pub struct Store {
    pub raw: Arc<dyn RawStore>,
    pub clock: Arc<dyn Clock>,
}

impl Store {
    /// Wrap an existing raw store and clock.
    ///
    /// Steps: store the `Arc`s for typed Ownership / Index / Cursor / Idem helpers.
    pub fn new(raw: Arc<dyn RawStore>, clock: Arc<dyn Clock>) -> Self {
        Self { raw, clock }
    }

    /// Convenience constructor for unit tests.
    ///
    /// Steps: allocate [`MemoryStore`] + [`SystemClock`] → [`Store::new`].
    pub fn with_memory() -> Self {
        Self::new(Arc::new(MemoryStore::new()), Arc::new(SystemClock))
    }
}

/// Fully-qualified namespace id `tenant/ns` (design/07 tree).
///
/// Steps: join tenant and namespace with `/`.
pub fn ns_id(tenant: &str, ns: &str) -> String {
    format!("{tenant}/{ns}")
}

/// Key for bundle ownership.
///
/// Steps: format `own/{tenant}/{ns}/{bundle_id}`.
pub fn ownership_key(tenant: &str, ns: &str, bundle_id: &str) -> String {
    format!("{}/{tenant}/{ns}/{bundle_id}", meta_kv::OWN)
}
/// Key for topic ledger index.
///
/// Steps: format `idx/{tenant}/{ns}/{topic}`.
pub fn index_key(tenant: &str, ns: &str, topic: &str) -> String {
    format!("{}/{tenant}/{ns}/{topic}", meta_kv::IDX)
}
/// Per-ledger individual ack set key (design 04 M3: AckSet split by user ledger).
///
/// Steps: format `cur/{tenant}/{ns}/{topic}/{sub}/l/{ledger_id}`.
pub fn cursor_ledger_acks_key(
    tenant: &str,
    ns: &str,
    topic: &str,
    sub: &str,
    ledger_id: u64,
) -> String {
    format!("{}/{tenant}/{ns}/{topic}/{sub}/l/{ledger_id}", meta_kv::CUR)
}

/// Key for subscription cursor.
///
/// Steps: format `cur/{tenant}/{ns}/{topic}/{sub}`.
pub fn cursor_key(tenant: &str, ns: &str, topic: &str, sub: &str) -> String {
    format!("{}/{tenant}/{ns}/{topic}/{sub}", meta_kv::CUR)
}

/// Key for broker node registration.
///
/// Steps: format `node/broker/{broker_id}`.
pub fn node_key(broker_id: &str) -> String {
    format!("{}{broker_id}", meta_kv::NODE_BROKER_PREFIX)
}

/// Key for topic schema registry.
///
/// Steps: format `schema/{tenant}/{ns}/{topic}`.
pub fn schema_key(tenant: &str, ns: &str, topic: &str) -> String {
    format!("{}{}/{}/{}", meta_kv::SCHEMA_PREFIX, tenant, ns, topic)
}

pub fn idem_key(tenant: &str, ns: &str, topic: &str, producer: &str) -> String {
    format!("{}/{tenant}/{ns}/{topic}/{producer}", meta_kv::IDEM)
}

/// Key for partitioned-topic metadata (logical base name).
///
/// Steps: format `part/{tenant}/{ns}/{topic}`.
pub fn partition_key(tenant: &str, ns: &str, topic: &str) -> String {
    partition_meta_key(tenant, ns, topic)
}

/// Get JSON value + version from the raw store.
///
/// Steps:
/// 1. `raw.get(key)` for bytes + version.
/// 2. `serde_json::from_slice` into `T`.
/// 3. Return `Record { value, version }`.
pub async fn get_json<T: DeserializeOwned>(raw: &dyn RawStore, key: &str) -> Result<Record<T>> {
    let (b, ver) = raw.get(key).await?;
    let v: T = serde_json::from_slice(&b).map_err(|e| Error::Other(e.into()))?;
    Ok(Record {
        value: v,
        version: ver,
    })
}

/// Serialize `v` and CAS at `expect` version.
///
/// Steps:
/// 1. `serde_json::to_vec(v)`.
/// 2. `raw.cas(key, expect, bytes)` → new version.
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
///
/// Steps:
/// 1. Read `METADATA_BACKEND` (default `oxia`).
/// 2. `memory` → [`MemoryStore`]; `oxia` (or empty) → [`OxiaStore`] from
///    `OXIA_ADDR` / `OXIA_PREFIX`.
/// 3. Wrap in [`Store`] with [`SystemClock`].
///
/// Failure: unknown backend name (including removed `openkv`) → `Error::Other`.
pub async fn open_from_env() -> Result<Store> {
    let backend = std::env::var(meta_env::METADATA_BACKEND)
        .unwrap_or_else(|_| backend::OXIA.into())
        .to_lowercase();
    let raw: Arc<dyn RawStore> = match backend.as_str() {
        backend::MEMORY => Arc::new(MemoryStore::new()),
        backend::OXIA | "" => {
            let addr = std::env::var(meta_env::OXIA_ADDR)
                .unwrap_or_else(|_| meta_defaults::OXIA_ADDR.into());
            let prefix = std::env::var(meta_env::OXIA_PREFIX)
                .unwrap_or_else(|_| meta_defaults::OXIA_PREFIX.into());
            Arc::new(OxiaStore::connect(&addr, &prefix)?)
        }
        other => {
            return Err(Error::Other(anyhow::anyhow!(
                "unknown METADATA_BACKEND={other} (supported: oxia, memory)"
            )))
        }
    };
    Ok(Store::new(raw, Arc::new(SystemClock)))
}
