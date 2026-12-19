//! Namespace bundle ranges and topic→bundle mapping (design/05).
//!
//! Ownership is per `(tenant, ns, bundle_id)`. Topics map into a fixed number of
//! equal hash ranges via FNV-1a over the fully-qualified name.

/// Default fixed bundle count per namespace (M1/M2 until policy-driven N lands).
pub const DEFAULT_NUM_BUNDLES: u32 = 4;

/// Single full-range bundle id when `num_bundles == 1`.
pub const FULL_RANGE_BUNDLE: &str = "00000000-ffffffff";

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

/// Purpose: Map `tenant/ns/topic` into one of `num_bundles` ownership ranges.
///
/// Steps:
/// 1. Clamp `num_bundles` to ≥ 1; `1` → [`FULL_RANGE_BUNDLE`].
/// 2. Hash the fully-qualified name with [`fnv1a32`].
/// 3. Pick the range index by dividing the hash by the equal span; clamp to last.
/// 4. Return the formatted bundle id for that range.
///
/// Invariant: pure function of `(name, num_bundles)` — owner changes must not
/// change the mapping.
pub fn bundle_id_for_topic(tenant: &str, ns: &str, topic: &str, num_bundles: u32) -> String {
    let n = num_bundles.max(1);
    if n == 1 {
        return FULL_RANGE_BUNDLE.to_string();
    }
    let full = format!("{tenant}/{ns}/{topic}");
    let h = fnv1a32(full.as_bytes());
    let span = (u64::from(u32::MAX) + 1) / u64::from(n);
    let idx = (u64::from(h) / span).min(u64::from(n - 1)) as u32;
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
}
