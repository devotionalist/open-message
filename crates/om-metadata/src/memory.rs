//! In-memory [`RawStore`] for unit and in-process flow tests.

use crate::{Error, RawStore, Result};
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::HashMap;

struct Entry {
    value: Vec<u8>,
    version: u64,
}

/// Process-local CAS KV. Not durable; not for production.
pub struct MemoryStore {
    data: Mutex<HashMap<String, Entry>>,
}

impl MemoryStore {
    /// Create an empty in-process map.
    ///
    /// Steps: allocate a mutex-guarded empty `HashMap`.
    pub fn new() -> Self {
        Self {
            data: Mutex::new(HashMap::new()),
        }
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl RawStore for MemoryStore {
    /// Steps: lock map → clone entry or `NotFound`.
    async fn get(&self, key: &str) -> Result<(Vec<u8>, u64)> {
        let g = self.data.lock();
        let e = g.get(key).ok_or(Error::NotFound)?;
        Ok((e.value.clone(), e.version))
    }

    /// Steps:
    /// 1. Lock map.
    /// 2. Missing key: only allow `expect_version == 0`, insert version 1.
    /// 3. Present: require version match, write value, return `version + 1`.
    async fn cas(&self, key: &str, expect_version: u64, value: Vec<u8>) -> Result<u64> {
        let mut g = self.data.lock();
        match g.get(key) {
            None => {
                if expect_version != 0 {
                    return Err(Error::VersionConflict);
                }
                g.insert(key.to_string(), Entry { value, version: 1 });
                Ok(1)
            }
            Some(e) if e.version != expect_version => Err(Error::VersionConflict),
            Some(e) => {
                let nv = e.version + 1;
                g.insert(key.to_string(), Entry { value, version: nv });
                Ok(nv)
            }
        }
    }

    /// Steps: lock → require key + version match → remove.
    async fn delete(&self, key: &str, expect_version: u64) -> Result<()> {
        let mut g = self.data.lock();
        let e = g.get(key).ok_or(Error::NotFound)?;
        if e.version != expect_version {
            return Err(Error::VersionConflict);
        }
        g.remove(key);
        Ok(())
    }

    /// Steps: lock → filter keys with `starts_with(prefix)` → collect.
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let g = self.data.lock();
        Ok(g.keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }

    /// Steps: lock → filter prefix → clone key, value, and version.
    async fn scan_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>, u64)>> {
        let g = self.data.lock();
        Ok(g.iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, e)| (k.clone(), e.value.clone(), e.version))
            .collect())
    }
}
