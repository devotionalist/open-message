//! Durable namespace policy CAS (`ns/policy/{tenant}/{ns}`).

use crate::{
    cas_json, get_json, meta_kv, Error, NamespacePolicyValue, Record, Result, Store,
};

/// Key for a namespace policy record.
///
/// Steps: format `ns/policy/{tenant}/{ns}`.
pub fn ns_policy_key(tenant: &str, ns: &str) -> String {
    format!("{}{tenant}/{ns}", meta_kv::NS_POLICY_PREFIX)
}

impl Store {
    /// Fetch durable namespace policy.
    ///
    /// Steps: `get_json` at [`ns_policy_key`].
    pub async fn get_ns_policy(
        &self,
        tenant: &str,
        ns: &str,
    ) -> Result<Record<NamespacePolicyValue>> {
        get_json(self.raw.as_ref(), &ns_policy_key(tenant, ns)).await
    }

    /// Create or replace durable namespace policy (CAS retry loop).
    ///
    /// Steps:
    /// 1. Load existing version or expect `0` when missing.
    /// 2. CAS up to 16 times on version conflict.
    pub async fn put_ns_policy(
        &self,
        tenant: &str,
        ns: &str,
        value: &NamespacePolicyValue,
    ) -> Result<u64> {
        let key = ns_policy_key(tenant, ns);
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

    /// Delete durable namespace policy at the current version.
    ///
    /// Steps:
    /// 1. Load policy version (`NotFound` → Ok).
    /// 2. `raw.delete` with retries on version conflict.
    pub async fn delete_ns_policy(&self, tenant: &str, ns: &str) -> Result<()> {
        let key = ns_policy_key(tenant, ns);
        for _ in 0..16 {
            let expect = match get_json::<NamespacePolicyValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => rec.version,
                Err(Error::NotFound) => return Ok(()),
                Err(e) => return Err(e),
            };
            match self.raw.delete(&key, expect).await {
                Ok(()) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(Error::NotFound) => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// List durable namespace policies.
    ///
    /// Steps: `list_prefix("ns/policy/")` → parse `{tenant}/{ns}` → `get_ns_policy` (skip missing).
    pub async fn list_ns_policies(&self) -> Result<Vec<(String, String, NamespacePolicyValue)>> {
        let keys = self.raw.list_prefix(meta_kv::NS_POLICY_PREFIX).await?;
        let mut out = Vec::new();
        for k in keys {
            let Some(rest) = k.strip_prefix(meta_kv::NS_POLICY_PREFIX) else {
                continue;
            };
            let Some((tenant, ns)) = rest.split_once('/') else {
                continue;
            };
            if tenant.is_empty() || ns.is_empty() {
                continue;
            }
            match self.get_ns_policy(tenant, ns).await {
                Ok(rec) => out.push((tenant.to_string(), ns.to_string(), rec.value)),
                Err(Error::NotFound) => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }
}
