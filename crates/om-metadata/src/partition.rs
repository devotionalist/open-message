//! Topic partition metadata (`part/{tenant}/{ns}/{topic}`) and physical naming.
//!
//! One model only: every logical topic has N≥1 physical shards named
//! `{logical}-partition-{i}` (design/05).

use crate::{cas_json, get_json, meta_kv, Error, PartitionMetaValue, Record, Result, Store};

/// Key for logical-topic partition metadata.
///
/// Steps: format `part/{tenant}/{ns}/{topic}`.
pub fn partition_meta_key(tenant: &str, ns: &str, topic: &str) -> String {
    format!("{}{tenant}/{ns}/{topic}", meta_kv::PART_PREFIX)
}

/// Physical topic leaf for shard `index` of a logical topic leaf (no tenant/ns).
///
/// Example: `orders` + `0` → `orders-partition-0`.
pub fn physical_partition_leaf(logical_topic: &str, index: i32) -> String {
    format!("{logical_topic}{}{index}", meta_kv::PARTITION_NAME_INFIX)
}

/// Split a physical leaf `{logical}-partition-{i}` into `(logical, i)`.
///
/// Steps:
/// 1. Split on the last [`meta_kv::PARTITION_NAME_INFIX`].
/// 2. Require a non-empty logical prefix and a non-negative decimal index.
/// 3. Return `None` when the leaf is not a physical shard name.
pub fn split_physical_partition_leaf(topic_leaf: &str) -> Option<(&str, i32)> {
    let (logical, idx) = topic_leaf.rsplit_once(meta_kv::PARTITION_NAME_INFIX)?;
    if logical.is_empty() {
        return None;
    }
    let index: i32 = idx.parse().ok()?;
    if index < 0 {
        return None;
    }
    Some((logical, index))
}

/// True when `topic_leaf` looks like `{name}-partition-{i}` (physical shard name).
pub fn is_physical_partition_leaf(topic_leaf: &str) -> bool {
    split_physical_partition_leaf(topic_leaf).is_some()
}

impl Store {
    /// Load partition metadata for a logical base topic.
    ///
    /// Steps: `get_json` at [`partition_meta_key`]; `NotFound` when meta was never written
    /// (callers treat that as default N=1 — still physical `{topic}-partition-0`).
    pub async fn get_partition_meta(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
    ) -> Result<Record<PartitionMetaValue>> {
        get_json(self.raw.as_ref(), &partition_meta_key(tenant, ns, topic)).await
    }

    /// Create or increase partition count for a logical base topic (CAS).
    ///
    /// Steps:
    /// 1. Clamp `n` to ≥1 (single-shard default).
    /// 2. Load existing meta (or treat missing as create with `expect=0`).
    /// 3. If existing `partitions` > `n`, return `CasRejected` (shrink forbidden in v1).
    /// 4. If equal, return current KV version (no-op write).
    /// 5. Else CAS `{ partitions: n }`; retry up to 16 times on version conflict.
    ///
    /// Returns the KV version after a successful write (or the existing version on no-op).
    pub async fn put_partition_meta(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        n: i32,
    ) -> Result<u64> {
        let n = n.max(1);
        let key = partition_meta_key(tenant, ns, topic);
        for _ in 0..16 {
            let expect = match get_json::<PartitionMetaValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => {
                    if rec.value.partitions > n {
                        return Err(Error::CasRejected);
                    }
                    if rec.value.partitions == n {
                        return Ok(rec.version);
                    }
                    rec.version
                }
                Err(Error::NotFound) => 0,
                Err(e) => return Err(e),
            };
            let value = PartitionMetaValue { partitions: n };
            match cas_json(self.raw.as_ref(), &key, expect, &value).await {
                Ok(v) => return Ok(v),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Delete partition metadata (topic delete path).
    ///
    /// Steps: load version → `raw.delete`; `NotFound` is Ok; retry on version conflict.
    pub async fn delete_partition_meta(&self, tenant: &str, ns: &str, topic: &str) -> Result<()> {
        let key = partition_meta_key(tenant, ns, topic);
        for _ in 0..16 {
            let expect = match get_json::<PartitionMetaValue>(self.raw.as_ref(), &key).await {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_names() {
        assert_eq!(physical_partition_leaf("orders", 0), "orders-partition-0");
        assert_eq!(physical_partition_leaf("orders", 3), "orders-partition-3");
        assert!(is_physical_partition_leaf("orders-partition-0"));
        assert!(!is_physical_partition_leaf("orders"));
        assert!(!is_physical_partition_leaf("orders-partition-"));
        assert_eq!(
            split_physical_partition_leaf("orders-partition-2"),
            Some(("orders", 2))
        );
        assert_eq!(split_physical_partition_leaf("orders-partition--1"), None);
    }

    #[tokio::test]
    async fn put_get_and_refuse_shrink() {
        let s = Store::with_memory();
        s.put_partition_meta("public", "default", "demo", 4)
            .await
            .unwrap();
        let rec = s
            .get_partition_meta("public", "default", "demo")
            .await
            .unwrap();
        assert_eq!(rec.value.partitions, 4);

        // same n = no-op
        let v2 = s
            .put_partition_meta("public", "default", "demo", 4)
            .await
            .unwrap();
        assert_eq!(v2, rec.version);

        // increase
        s.put_partition_meta("public", "default", "demo", 8)
            .await
            .unwrap();
        assert_eq!(
            s.get_partition_meta("public", "default", "demo")
                .await
                .unwrap()
                .value
                .partitions,
            8
        );

        // shrink forbidden
        let err = s
            .put_partition_meta("public", "default", "demo", 2)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::CasRejected));
    }

    #[tokio::test]
    async fn missing_is_not_found() {
        let s = Store::with_memory();
        let err = s
            .get_partition_meta("public", "default", "none")
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound));
    }

    #[tokio::test]
    async fn delete_clears_meta() {
        let s = Store::with_memory();
        s.put_partition_meta("public", "default", "gone", 2)
            .await
            .unwrap();
        s.delete_partition_meta("public", "default", "gone")
            .await
            .unwrap();
        assert!(matches!(
            s.get_partition_meta("public", "default", "gone")
                .await
                .unwrap_err(),
            Error::NotFound
        ));
    }
}
