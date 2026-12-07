//! Subscription cursor CAS helpers (cumulative + individual ack).

use crate::{
    cas_json, cursor_key, get_json, position_after, CursorValue, Error, Position, Record, Result,
    Store,
};

impl Store {
    /// Load the cursor record for `(tenant, ns, topic, sub)`.
    ///
    /// Steps:
    /// 1. Build the cursor key.
    /// 2. `get_json` the `CursorValue` and its CAS version.
    ///
    /// Returns `NotFound` when the key is absent.
    pub async fn get_cursor(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
    ) -> Result<Record<CursorValue>> {
        get_json(self.raw.as_ref(), &cursor_key(tenant, ns, topic, sub)).await
    }

    /// Advance cumulative mark-delete to `pos` if and only if `pos` is after the current mark.
    ///
    /// Steps:
    /// 1. Build cursor key; loop up to 16 times for CAS retries.
    /// 2. Load existing `CursorValue`, or treat missing as empty cursor.
    /// 3. If `pos` is not strictly after `mark_delete`, return Ok (no rewind).
    /// 4. Set `mark_delete = pos` and CAS; on `VersionConflict`, retry from step 2.
    ///
    /// Returns `VersionConflict` if all retries fail.
    pub async fn cas_advance(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        pos: Position,
    ) -> Result<()> {
        let key = cursor_key(tenant, ns, topic, sub);
        for _ in 0..16 {
            let (expect, next) = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => {
                    if !position_after(&pos, &rec.value.mark_delete) {
                        return Ok(());
                    }
                    let mut next = rec.value;
                    next.mark_delete = pos.clone();
                    (rec.version, next)
                }
                Err(Error::NotFound) => (
                    0,
                    CursorValue {
                        mark_delete: pos.clone(),
                        individual_acks: vec![],
                    },
                ),
                Err(e) => return Err(e),
            };
            match cas_json(self.raw.as_ref(), &key, expect, &next).await {
                Ok(_) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Record an individual ack and compact contiguous acks into `mark_delete`.
    ///
    /// Steps:
    /// 1. Build cursor key; loop up to 16 times for CAS retries.
    /// 2. Load cursor or create empty (`mark_delete` before first entry).
    /// 3. If `pos` is already in `individual_acks`, return Ok (idempotent).
    /// 4. Push `pos`, then walk `mark_delete` forward while the next entry is acked.
    /// 5. CAS the updated value; retry on version conflict.
    ///
    /// Returns `VersionConflict` if all retries fail.
    pub async fn cas_advance_individual(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        pos: Position,
    ) -> Result<()> {
        let key = cursor_key(tenant, ns, topic, sub);
        for _ in 0..16 {
            let (expect, next) = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => {
                    let mut next = rec.value;
                    if next
                        .individual_acks
                        .iter()
                        .any(|p| p.ledger_id == pos.ledger_id && p.entry_id == pos.entry_id)
                    {
                        return Ok(());
                    }
                    next.individual_acks.push(pos.clone());
                    next.mark_delete =
                        advance_past_contiguous(&next.mark_delete, &next.individual_acks);
                    (rec.version, next)
                }
                Err(Error::NotFound) => (
                    0,
                    CursorValue {
                        mark_delete: Position {
                            ledger_id: 0,
                            entry_id: -1,
                        },
                        individual_acks: vec![pos.clone()],
                    },
                ),
                Err(e) => return Err(e),
            };
            match cas_json(self.raw.as_ref(), &key, expect, &next).await {
                Ok(_) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }
}

/// Walk mark-delete forward while the next contiguous entry is present in `acks`.
///
/// Steps:
/// 1. Start from `mark`.
/// 2. Compute the next expected `(ledger_id, entry_id)` (entry 0 if mark is before first).
/// 3. If that position is in `acks`, advance mark and repeat; otherwise stop.
fn advance_past_contiguous(mark: &Position, acks: &[Position]) -> Position {
    let mut next = mark.clone();
    loop {
        let (want_l, want_e) = if next.entry_id < 0 {
            (next.ledger_id, 0)
        } else {
            (next.ledger_id, next.entry_id + 1)
        };
        if let Some(a) = acks
            .iter()
            .find(|a| a.ledger_id == want_l && a.entry_id == want_e)
        {
            next = a.clone();
            continue;
        }
        break;
    }
    next
}
