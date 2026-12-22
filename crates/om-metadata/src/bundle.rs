//! Namespace bundle ranges and topic→bundle mapping (design/05).
//!
//! Ownership is per `(tenant, ns, bundle_id)`. Mapping is versioned:
//! - v1 hashes the physical FQ name with FNV-1a (legacy; partition suffixes collapse).
//! - v2 hashes the logical FQ name, then strides by partition index so sibling
//!   partitions walk distinct bundles.

use crate::split_physical_partition_leaf;

/// Default fixed bundle count per namespace (M1/M2 until policy-driven N lands).
pub const DEFAULT_NUM_BUNDLES: u32 = 4;

/// Single full-range bundle id when `num_bundles == 1`.
pub const FULL_RANGE_BUNDLE: &str = "00000000-ffffffff";

/// Legacy mapping: FNV-1a of `tenant/ns/{physical-or-given leaf}`.
pub const BUNDLE_MAP_V1: u32 = 1;
/// Current mapping: FNV-1a of the logical FQ name, then `+ partition index`.
pub const BUNDLE_MAP_V2: u32 = 2;
/// Default topic→bundle mapping for new processes (design/05 v2).
pub const DEFAULT_BUNDLE_MAP_VERSION: u32 = BUNDLE_MAP_V2;

/// Version of the topic→bundle pure function (design/05).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BundleMapVersion {
    /// Hash the given topic leaf as-is (physical name included).
    V1,
    /// Hash the logical name and stride by partition index.
    V2,
}

impl BundleMapVersion {
    /// Purpose: Parse a process/env mapping version token.
    ///
    /// Steps: accept `1`/`v1` or `2`/`v2` (ASCII case-insensitive); otherwise `None`.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "v1" => Some(Self::V1),
            "2" | "v2" => Some(Self::V2),
            _ => None,
        }
    }

    /// Purpose: Convert the numeric constants [`BUNDLE_MAP_V1`] / [`BUNDLE_MAP_V2`].
    pub fn from_u32(n: u32) -> Option<Self> {
        match n {
            BUNDLE_MAP_V1 => Some(Self::V1),
            BUNDLE_MAP_V2 => Some(Self::V2),
            _ => None,
        }
    }

    /// Numeric form stored in config / env (`1` or `2`).
    pub fn as_u32(self) -> u32 {
        match self {
            Self::V1 => BUNDLE_MAP_V1,
            Self::V2 => BUNDLE_MAP_V2,
        }
    }
}

impl Default for BundleMapVersion {
    fn default() -> Self {
        Self::V2
    }
}

/// Purpose: Stable 32-bit FNV-1a used for topic→bundle placement (design/05 hash).
///
/// Steps:
/// 1. Start from FNV offset basis `0x811c9dc5`.
/// 2. For each byte: XOR into the hash, then multiply by the FNV prime.
///
/// Invariant: algorithm must stay versioned; silent changes break ownership routing.
pub fn fnv1a32(data: &[u8]) -> u32 {
    let mut h: u32 = 0x811c_9dc5;
    for b in data {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

/// Purpose: Format a closed hash range as the ownership bundle key.
///
/// Steps: render `start` and `end_inclusive` as zero-padded 8-digit lowercase hex
/// joined by `-` (e.g. `00000000-3fffffff`).
pub fn format_bundle_id(start: u32, end_inclusive: u32) -> String {
    format!("{start:08x}-{end_inclusive:08x}")
}

/// Purpose: List equal-width bundle ids covering the full 32-bit hash space.
///
/// Steps:
/// 1. Clamp `num_bundles` to at least 1.
/// 2. If `n == 1`, return only [`FULL_RANGE_BUNDLE`].
/// 3. Otherwise split `[0, 2^32)` into `n` contiguous ranges; the last range
///    always ends at `u32::MAX` so the space is fully covered.
pub fn bundle_ids(num_bundles: u32) -> Vec<String> {
    let n = num_bundles.max(1);
    if n == 1 {
        return vec![FULL_RANGE_BUNDLE.to_string()];
    }
    let span = (u64::from(u32::MAX) + 1) / u64::from(n);
    (0..n)
        .map(|idx| {
            let start = (u64::from(idx) * span) as u32;
            let end = if idx + 1 == n {
                u32::MAX
            } else {
                ((u64::from(idx) + 1) * span - 1) as u32
            };
            format_bundle_id(start, end)
        })
        .collect()
}

/// Purpose: Map `tenant/ns/topic` with the default mapping version ([`DEFAULT_BUNDLE_MAP_VERSION`]).
///
/// Steps: delegate to [`bundle_id_for_topic_version`] with v2.
///
/// Invariant: pure function of `(name, num_bundles, version)` — owner changes must not
/// change the mapping.
pub fn bundle_id_for_topic(tenant: &str, ns: &str, topic: &str, num_bundles: u32) -> String {
    bundle_id_for_topic_version(tenant, ns, topic, num_bundles, BundleMapVersion::default())
}

/// Purpose: Map `tenant/ns/topic` into one of `num_bundles` ownership ranges.
///
/// Steps:
/// 1. Clamp `num_bundles` to ≥ 1; `1` → [`FULL_RANGE_BUNDLE`].
/// 2. v1: FNV-1a the given FQ leaf (legacy physical-name hash).
/// 3. v2: if the leaf is `{logical}-partition-{i}`, FNV-1a `tenant/ns/{logical}`
///    and set index `(hash_index + i) mod n`; unsuffixed leaf uses `i = 0`.
/// 4. Format the equal-width range for that index.
///
/// Failure / edge: unknown version is not accepted here — callers pass [`BundleMapVersion`].
/// Negative partition indexes are not treated as physical names.
///
/// Invariant: sibling physical partitions of one logical topic occupy distinct
/// bundles under v2 whenever `n > 1` and the partition count is ≤ `n`; when the
/// partition count exceeds `n`, indexes wrap.
pub fn bundle_id_for_topic_version(
    tenant: &str,
    ns: &str,
    topic: &str,
    num_bundles: u32,
    version: BundleMapVersion,
) -> String {
    let n = num_bundles.max(1);
    if n == 1 {
        return FULL_RANGE_BUNDLE.to_string();
    }
    let idx = bundle_index_for_topic(tenant, ns, topic, n, version);
    bundle_id_for_index(idx, n)
}

/// Purpose: Equal-width bundle index in `0..num_bundles` for a topic leaf.
///
/// Steps: same hash/stride rules as [`bundle_id_for_topic_version`]; `num_bundles == 1` → 0.
pub fn bundle_index_for_topic(
    tenant: &str,
    ns: &str,
    topic: &str,
    num_bundles: u32,
    version: BundleMapVersion,
) -> u32 {
    let n = num_bundles.max(1);
    if n == 1 {
        return 0;
    }
    match version {
        BundleMapVersion::V1 => {
            range_index(fnv1a32(format!("{tenant}/{ns}/{topic}").as_bytes()), n)
        }
        BundleMapVersion::V2 => {
            let (logical, part) = split_physical_partition_leaf(topic).unwrap_or((topic, 0));
            let base = range_index(fnv1a32(format!("{tenant}/{ns}/{logical}").as_bytes()), n);
            (base + (part as u32 % n)) % n
        }
    }
}

/// Hash → equal-width range index; last incomplete bucket clamps to `n - 1`.
fn range_index(hash: u32, n: u32) -> u32 {
    let span = (u64::from(u32::MAX) + 1) / u64::from(n);
    (u64::from(hash) / span).min(u64::from(n - 1)) as u32
}

/// Format the bundle id for range `idx` of `n` equal buckets.
fn bundle_id_for_index(idx: u32, n: u32) -> String {
    let span = (u64::from(u32::MAX) + 1) / u64::from(n);
    let start = (u64::from(idx) * span) as u32;
    let end = if idx + 1 == n {
        u32::MAX
    } else {
        ((u64::from(idx) + 1) * span - 1) as u32
    };
    format_bundle_id(start, end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_bundle_is_full_range() {
        assert_eq!(
            bundle_id_for_topic("public", "default", "demo", 1),
            FULL_RANGE_BUNDLE
        );
        assert_eq!(bundle_ids(1), vec![FULL_RANGE_BUNDLE.to_string()]);
    }

    #[test]
    fn four_bundles_cover_space_and_are_stable() {
        let ids = bundle_ids(4);
        assert_eq!(ids.len(), 4);
        assert_eq!(ids[0], "00000000-3fffffff");
        assert_eq!(ids[3], "c0000000-ffffffff");
        let a = bundle_id_for_topic("public", "default", "demo", 4);
        let b = bundle_id_for_topic("public", "default", "demo", 4);
        assert_eq!(a, b);
        assert!(ids.contains(&a));
    }

    #[test]
    fn different_topics_can_land_on_different_bundles() {
        let ids: std::collections::HashSet<_> =
            ["demo", "demo1", "demo2", "demo3", "alpha", "beta"]
                .iter()
                .map(|t| bundle_id_for_topic("public", "default", t, 4))
                .collect();
        assert!(
            ids.len() >= 2,
            "expected hash scatter across bundles, got {ids:?}"
        );
    }

    #[test]
    fn v1_partition_suffix_collapses_onto_one_bundle() {
        let ids: std::collections::HashSet<_> = (0..3)
            .map(|i| {
                bundle_id_for_topic_version(
                    "public",
                    "default",
                    &format!("p3b256d-1m-1797905742-partition-{i}"),
                    4,
                    BundleMapVersion::V1,
                )
            })
            .collect();
        assert_eq!(ids.len(), 1, "legacy FNV suffix collapse, got {ids:?}");
    }

    #[test]
    fn v2_spreads_sibling_partitions_across_bundles() {
        let ids: Vec<_> = (0..3)
            .map(|i| {
                bundle_index_for_topic(
                    "public",
                    "default",
                    &format!("p3b256d-1m-1797905742-partition-{i}"),
                    4,
                    BundleMapVersion::V2,
                )
            })
            .collect();
        let uniq: std::collections::HashSet<_> = ids.iter().copied().collect();
        assert_eq!(uniq.len(), 3, "v2 must stride partitions, got {ids:?}");
        assert_eq!(ids[1], (ids[0] + 1) % 4);
        assert_eq!(ids[2], (ids[0] + 2) % 4);
    }

    #[test]
    fn v2_unsuffixed_leaf_matches_v1() {
        let a = bundle_id_for_topic_version("public", "default", "demo", 4, BundleMapVersion::V1);
        let b = bundle_id_for_topic_version("public", "default", "demo", 4, BundleMapVersion::V2);
        assert_eq!(a, b);
    }

    #[test]
    fn v2_default_export_is_v2() {
        let via_default = bundle_id_for_topic("public", "default", "orders-partition-1", 4);
        let via_v2 = bundle_id_for_topic_version(
            "public",
            "default",
            "orders-partition-1",
            4,
            BundleMapVersion::V2,
        );
        assert_eq!(via_default, via_v2);
    }

    #[test]
    fn parse_bundle_map_version_tokens() {
        assert_eq!(BundleMapVersion::parse("v2"), Some(BundleMapVersion::V2));
        assert_eq!(BundleMapVersion::parse("1"), Some(BundleMapVersion::V1));
        assert_eq!(BundleMapVersion::parse("nope"), None);
    }
}
