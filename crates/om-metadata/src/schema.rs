//! Topic SchemaStore (design/02 L3): register and fetch schema by topic.

use crate::{cas_json, get_json, schema_key, Error, Record, Result, SchemaValue, Store};

impl Store {
    /// Load the schema record for `(tenant, ns, topic)`.
    ///
    /// Steps: `get_json` at [`schema_key`]; `NotFound` when absent.
    pub async fn get_schema(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
    ) -> Result<Record<SchemaValue>> {
        get_json(self.raw.as_ref(), &schema_key(tenant, ns, topic)).await
    }

    /// Create or replace the topic schema (CAS with bumping `version` when updating).
    ///
    /// Steps:
    /// 1. Load existing or start at version 0.
    /// 2. Set `type_name` / `data`; increment `version` on update (create stays 1).
    /// 3. CAS; retry up to 16 times on conflict.
    pub async fn put_schema(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        type_name: &str,
        data: &str,
    ) -> Result<u64> {
        let key = schema_key(tenant, ns, topic);
        for _ in 0..16 {
            let (expect, mut next) = match get_json::<SchemaValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => {
                    let mut v = rec.value;
                    v.type_name = type_name.into();
                    v.data = data.into();
                    v.version = v.version.saturating_add(1);
                    (rec.version, v)
                }
                Err(Error::NotFound) => (
                    0,
                    SchemaValue {
                        type_name: type_name.into(),
                        data: data.into(),
                        version: 1,
                    },
                ),
                Err(e) => return Err(e),
            };
            let ver = next.version;
            match cas_json(self.raw.as_ref(), &key, expect, &next).await {
                Ok(_) => return Ok(ver),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Delete the topic schema record.
    ///
    /// Purpose: topic delete must not leave a schema that a recreate would inherit.
    ///
    /// Steps: `get` current version → `delete`; missing is Ok; retry up to 16 times on conflict.
    pub async fn delete_schema(&self, tenant: &str, ns: &str, topic: &str) -> Result<()> {
        let key = schema_key(tenant, ns, topic);
        for _ in 0..16 {
            match self.raw.get(&key).await {
                Ok((_, ver)) => match self.raw.delete(&key, ver).await {
                    Ok(()) => return Ok(()),
                    Err(Error::VersionConflict) => continue,
                    Err(Error::NotFound) => return Ok(()),
                    Err(e) => return Err(e),
                },
                Err(Error::NotFound) => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }
}
