//! Tenant registry CAS (`tenant/{name}`).

use crate::{cas_json, get_json, meta_kv, Error, Record, Result, Store, TenantValue};

/// Key for a tenant registry record.
///
/// Steps: format `tenant/{tenant}`.
pub fn tenant_key(tenant: &str) -> String {
    format!("{}{tenant}", meta_kv::TENANT_PREFIX)
}

impl Store {
    /// Fetch a tenant record.
    ///
    /// Steps: `get_json` at [`tenant_key`].
    pub async fn get_tenant(&self, tenant: &str) -> Result<Record<TenantValue>> {
        get_json(self.raw.as_ref(), &tenant_key(tenant)).await
    }

    /// Create or replace a tenant (idempotent overwrite via CAS loop).
    ///
    /// Steps:
    /// 1. Load existing version or treat missing as expect `0`.
    /// 2. CAS `value` up to 16 times on version conflict.
    ///
    /// Returns the new store version.
    pub async fn put_tenant(&self, tenant: &str, value: &TenantValue) -> Result<u64> {
        let key = tenant_key(tenant);
        for _ in 0..16 {
            let expect = match get_json::<TenantValue>(self.raw.as_ref(), &key).await {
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

    /// List tenant names under the tenant prefix.
    ///
    /// Steps: `list_prefix("tenant/")` → strip prefix → return names.
    pub async fn list_tenants(&self) -> Result<Vec<String>> {
        let keys = self.raw.list_prefix(meta_kv::TENANT_PREFIX).await?;
        Ok(keys
            .into_iter()
            .filter_map(|k| {
                k.strip_prefix(meta_kv::TENANT_PREFIX)
                    .map(|s| s.to_string())
            })
            .collect())
    }

    /// Delete a tenant registry key at its current version.
    ///
    /// Steps:
    /// 1. `get_tenant` for the expect version (`NotFound` → Ok no-op).
    /// 2. `raw.delete` at that version; retry once on `VersionConflict` by re-reading.
    ///
    /// Does not cascade namespaces/topics — callers enforce emptiness or force-delete children first.
    pub async fn delete_tenant(&self, tenant: &str) -> Result<()> {
        let key = tenant_key(tenant);
        for _ in 0..16 {
            let expect = match get_json::<TenantValue>(self.raw.as_ref(), &key).await {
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
}
