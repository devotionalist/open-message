//! Durable namespace policy CAS (`ns/policy/{ns}`).

use crate::{
    cas_json, get_json, meta_kv, Error, NamespacePolicyValue, Record, Result, Store,
};

/// Key for a namespace policy record.
///
/// Steps: format `ns/policy/{ns}`.
pub fn ns_policy_key(ns: &str) -> String {
    format!("{}{ns}", meta_kv::NS_POLICY_PREFIX)
}

impl Store {
    /// Fetch durable namespace policy.
    ///
    /// Steps: `get_json` at [`ns_policy_key`].
    pub async fn get_ns_policy(&self, ns: &str) -> Result<Record<NamespacePolicyValue>> {
        get_json(self.raw.as_ref(), &ns_policy_key(ns)).await
    }

    /// Create or replace durable namespace policy (CAS retry loop).
    ///
    /// Steps:
    /// 1. Load existing version or expect `0` when missing.
    /// 2. CAS up to 16 times on version conflict.
    pub async fn put_ns_policy(&self, ns: &str, value: &NamespacePolicyValue) -> Result<u64> {
        let key = ns_policy_key(ns);
        for _ in 0..16 {
            let expect = match get_json::<NamespacePolicyValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => rec.version,
                Err(Error::NotFound) => 0,
                Err(e) => return Err(e),
            };
            match cas_json(self.raw.as_ref(), &key, expect, value).await {
                Ok(v) => return Ok(v),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }
}
