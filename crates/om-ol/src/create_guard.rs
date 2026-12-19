//! Create admission: refuse new ledgers when too few bookies remain writable.
//!
//! Stops a multi-bookie outage from concentrating every new ensemble, AR copy,
//! and roll onto the survivors. Existing OPEN ledgers keep writing while Qa holds.

/// Default percent of the writable high-water mark required before Create.
pub const DEFAULT_CREATE_RATIO_PCT: u32 = 80;

/// Purpose: Compute the minimum writable bookie count required to Create a ledger.
///
/// Steps:
/// 1. Start from `max(E, Qa, cluster min_bookies, namespace min_bookies)`.
/// 2. When `highwater > 0` and `ratio_pct > 0`, add `ceil(highwater * ratio_pct / 100)`.
/// 3. Return that floor. Create is allowed only when current writable ≥ this value.
///
/// `ratio_pct == 0` disables the high-water ratio (E / min_bookies still apply).
pub fn create_writable_floor(
    ensemble: usize,
    qa: usize,
    min_bookies: usize,
    ns_min_bookies: usize,
    highwater: usize,
    ratio_pct: u32,
) -> usize {
    let mut floor = ensemble.max(qa).max(min_bookies).max(ns_min_bookies);
    if highwater > 0 && ratio_pct > 0 {
        let pct = ratio_pct.min(100) as usize;
        let ratio_floor = highwater.saturating_mul(pct).saturating_add(99) / 100;
        floor = floor.max(ratio_floor);
    }
    floor
}

/// Purpose: Decide whether Create may proceed for the current writable set.
///
/// Steps:
/// 1. Compute [`create_writable_floor`].
/// 2. Return `Ok(floor)` when `writable >= floor`.
/// 3. Otherwise return `Err(floor)` so the caller can report need vs have.
pub fn admit_create(
    writable: usize,
    ensemble: usize,
    qa: usize,
    min_bookies: usize,
    ns_min_bookies: usize,
    highwater: usize,
    ratio_pct: u32,
) -> Result<usize, usize> {
    let floor = create_writable_floor(
        ensemble,
        qa,
        min_bookies,
        ns_min_bookies,
        highwater,
        ratio_pct,
    );
    if writable >= floor {
        Ok(floor)
    } else {
        Err(floor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn six_bookies_lose_two_blocks_create() {
        // 6 writable high-water, 80% → need 5. Losing two leaves 4.
        assert_eq!(create_writable_floor(3, 2, 3, 0, 6, 80), 5);
        assert!(admit_create(5, 3, 2, 3, 0, 6, 80).is_ok());
        assert_eq!(admit_create(4, 3, 2, 3, 0, 6, 80), Err(5));
    }

    #[test]
    fn eight_bookies_lose_one_still_creates() {
        assert_eq!(create_writable_floor(3, 2, 3, 0, 8, 80), 7);
        assert!(admit_create(7, 3, 2, 3, 0, 8, 80).is_ok());
        assert_eq!(admit_create(6, 3, 2, 3, 0, 8, 80), Err(7));
    }

    #[test]
    fn ensemble_floor_still_applies_when_ratio_disabled() {
        assert_eq!(create_writable_floor(3, 2, 1, 0, 8, 0), 3);
        assert_eq!(admit_create(2, 3, 2, 1, 0, 8, 0), Err(3));
    }

    #[test]
    fn namespace_min_bookies_raises_floor() {
        assert_eq!(create_writable_floor(3, 2, 3, 6, 6, 80), 6);
        assert_eq!(admit_create(5, 3, 2, 3, 6, 6, 80), Err(6));
    }
}
