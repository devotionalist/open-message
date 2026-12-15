//! Subscription cursor CAS helpers (cumulative + individual ack).

use crate::{
    cas_json, cursor_key, cursor_ledger_acks_key, get_json, position_after, CursorValue, Error,
    Position, Record, Result, Store,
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

    /// Create the cursor if missing; return the durable mark-delete (existing or newly written).
    ///
    /// Steps:
    /// 1. Try [`Self::get_cursor`]; on Ok return its `mark_delete`.
    /// 2. On NotFound, CAS-create with `initial` and empty `individual_acks` (expect version 0).
    /// 3. On create race (`VersionConflict`), re-read and return the winner's mark.
    ///
    /// Used on Subscribe so the dispatcher seeds from CursorStore (design 04).
    pub async fn ensure_cursor(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        initial: Position,
    ) -> Result<Position> {
        let key = cursor_key(tenant, ns, topic, sub);
        match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
            Ok(rec) => Ok(rec.value.mark_delete),
            Err(Error::NotFound) => {
                let v = CursorValue {
                    mark_delete: initial.clone(),
                    individual_acks: vec![],
                };
                match cas_json(self.raw.as_ref(), &key, 0, &v).await {
                    Ok(_) => Ok(initial),
                    Err(Error::VersionConflict) => {
                        let rec = get_json::<CursorValue>(self.raw.as_ref(), &key).await?;
                        Ok(rec.value.mark_delete)
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Advance cumulative mark-delete to `pos` if and only if `pos` is after the current mark.
    ///
    /// Steps:
    /// 1. Build cursor key; loop up to 16 times for CAS retries.
    /// 2. Load existing `CursorValue`, or treat missing as empty cursor.
    /// 3. If `pos` is not strictly after `mark_delete`, return Ok (no rewind).
    /// 4. When `individual_acks` is non-empty (Shared), clamp so markDelete never jumps a hole
    ///    (design 04 §7.4): only advance through contiguous individual acks / requested `pos`.
    /// 5. Drop individual acks at or before the new mark; CAS; retry on `VersionConflict`.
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
                    if next.individual_acks.is_empty() {
                        next.mark_delete = pos.clone();
                    } else {
                        // Hole-safe: never skip unacked gaps still implied by sparse individualAcks.
                        let compacted =
                            advance_past_contiguous(&next.mark_delete, &next.individual_acks);
                        next.mark_delete = if position_after(&pos, &compacted) {
                            compacted
                        } else {
                            pos.clone()
                        };
                        next.individual_acks
                            .retain(|p| position_after(p, &next.mark_delete));
                    }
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

    /// Persist a full cursor snapshot (Unload / Shared flush). Atomic replace of value.
    ///
    /// Steps:
    /// 1. Load current version (0 if missing).
    /// 2. CAS `value` at that version; retry up to 16 times on conflict.
    pub async fn cas_put_cursor(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        value: CursorValue,
    ) -> Result<()> {
        let key = cursor_key(tenant, ns, topic, sub);
        for _ in 0..16 {
            let expect = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => rec.version,
                Err(Error::NotFound) => 0,
                Err(e) => return Err(e),
            };
            match cas_json(self.raw.as_ref(), &key, expect, &value).await {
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
                    next.individual_acks
                        .retain(|p| position_after(p, &next.mark_delete));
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
                Ok(_) => {
                    // Also persist this ledger's remaining individual acks (M3 split).
                    let _ = self
                        .put_ledger_individual_acks(tenant, ns, topic, sub, &next)
                        .await;
                    return Ok(());
                }
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Persist individual acks for `pos.ledger_id` under the per-ledger cursor key.
    ///
    /// Steps:
    /// 1. Filter `value.individual_acks` for the ledger of interest (all ledgers present).
    /// 2. For each ledger with remaining acks, CAS-put `CursorValue`-shaped `{markDelete, acks}`.
    ///
    /// Best-effort: failures do not fail the main cursor CAS (already committed).
    async fn put_ledger_individual_acks(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        value: &CursorValue,
    ) -> Result<()> {
        use std::collections::HashMap;
        let mut by_ledger: HashMap<u64, Vec<Position>> = HashMap::new();
        for p in &value.individual_acks {
            by_ledger.entry(p.ledger_id).or_default().push(p.clone());
        }
        for (ledger_id, acks) in by_ledger {
            let key = cursor_ledger_acks_key(tenant, ns, topic, sub, ledger_id);
            let slice = CursorValue {
                mark_delete: value.mark_delete.clone(),
                individual_acks: acks,
            };
            let expect = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => rec.version,
                Err(Error::NotFound) => 0,
                Err(e) => return Err(e),
            };
            let _ = cas_json(self.raw.as_ref(), &key, expect, &slice).await;
        }
        Ok(())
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
