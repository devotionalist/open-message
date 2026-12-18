//! Subscription cursor CAS helpers (cumulative + individual ack).

use crate::{
    cas_json, cursor_key, cursor_ledger_acks_key, get_json, meta_kv, position_after, CursorValue,
    Error, Position, Record, Result, Store,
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

    /// Record one individual ack (thin wrapper over [`Self::cas_flush_acks`]).
    ///
    /// Steps: delegate to [`Self::cas_flush_acks`] with no cumulative and a single position.
    pub async fn cas_advance_individual(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        pos: Position,
    ) -> Result<()> {
        self.cas_flush_acks(tenant, ns, topic, sub, None, std::iter::once(pos))
            .await
    }

    /// Apply a coalesce window of cumulative and/or individual acks in **one** cursor CAS.
    ///
    /// Purpose: cut Meta QPS under high Ack rate — many wire acks → one durable write per
    /// `(topic, sub)` flush (design 04 §3.1 / §7.4; ledger-split AckSet on the side).
    ///
    /// Steps:
    /// 1. Dedup `individuals` by `(ledger_id, entry_id)`.
    /// 2. Load cursor (or empty); merge new individual positions; compact contiguous prefix.
    /// 3. If `cumulative` is set, hole-safe advance `mark_delete` (never jump unacked gaps).
    /// 4. Drop individuals ≤ mark; CAS main cursor once; retry up to 16 on conflict.
    /// 5. Best-effort [`Self::sync_ledger_individual_acks`] only for **dirty** ledgers
    ///    (put remaining acks, or delete split key when a ledger was fully compacted away).
    ///
    /// No-op when both cumulative is `None` and `individuals` is empty.
    /// Returns `VersionConflict` if CAS retries are exhausted.
    pub async fn cas_flush_acks(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        cumulative: Option<Position>,
        individuals: impl IntoIterator<Item = Position>,
    ) -> Result<()> {
        use std::collections::HashSet;
        let mut uniq: HashSet<(u64, i64)> = HashSet::new();
        let mut ind: Vec<Position> = Vec::new();
        for p in individuals {
            if uniq.insert((p.ledger_id, p.entry_id)) {
                ind.push(p);
            }
        }
        if cumulative.is_none() && ind.is_empty() {
            return Ok(());
        }

        let key = cursor_key(tenant, ns, topic, sub);
        for _ in 0..16 {
            let (expect, next, dirty) = match get_json::<CursorValue>(self.raw.as_ref(), &key).await
            {
                Ok(rec) => {
                    let prev = rec.value.clone();
                    let mut dirty: HashSet<u64> =
                        prev.individual_acks.iter().map(|p| p.ledger_id).collect();
                    for p in &ind {
                        dirty.insert(p.ledger_id);
                    }
                    let mut next = rec.value;
                    let mut have: HashSet<(u64, i64)> = next
                        .individual_acks
                        .iter()
                        .map(|p| (p.ledger_id, p.entry_id))
                        .collect();
                    for p in &ind {
                        if have.insert((p.ledger_id, p.entry_id)) {
                            next.individual_acks.push(p.clone());
                        }
                    }
                    apply_compact_and_cumulative(&mut next, cumulative.as_ref());
                    if next == prev {
                        return Ok(());
                    }
                    (rec.version, next, dirty)
                }
                Err(Error::NotFound) => {
                    let mut dirty: HashSet<u64> = ind.iter().map(|p| p.ledger_id).collect();
                    let mut next = CursorValue {
                        mark_delete: Position {
                            ledger_id: 0,
                            entry_id: -1,
                        },
                        individual_acks: ind.clone(),
                    };
                    apply_compact_and_cumulative(&mut next, cumulative.as_ref());
                    if next.individual_acks.is_empty() && cumulative.is_none() {
                        return Ok(());
                    }
                    // Cumulative-only create still needs no ledger side keys.
                    if next.individual_acks.is_empty() {
                        dirty.clear();
                    }
                    (0, next, dirty)
                }
                Err(e) => return Err(e),
            };
            match cas_json(self.raw.as_ref(), &key, expect, &next).await {
                Ok(_) => {
                    let _ = self
                        .sync_ledger_individual_acks(tenant, ns, topic, sub, &next, &dirty)
                        .await;
                    return Ok(());
                }
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Sync per-ledger AckSet keys for `dirty` ledgers only (design 04 M3).
    ///
    /// Steps:
    /// 1. Group remaining `value.individual_acks` by ledger.
    /// 2. For each dirty ledger with remaining acks → CAS-put split key.
    /// 3. For each dirty ledger with no remaining acks → best-effort delete split key.
    ///
    /// Best-effort: failures do not fail the main cursor CAS (already committed).
    /// No-op when `dirty` is empty (pure cumulative with no prior individual side keys).
    async fn sync_ledger_individual_acks(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        value: &CursorValue,
        dirty: &std::collections::HashSet<u64>,
    ) -> Result<()> {
        use std::collections::HashMap;
        if dirty.is_empty() {
            return Ok(());
        }
        let mut by_ledger: HashMap<u64, Vec<Position>> = HashMap::new();
        for p in &value.individual_acks {
            by_ledger.entry(p.ledger_id).or_default().push(p.clone());
        }
        for ledger_id in dirty {
            let key = cursor_ledger_acks_key(tenant, ns, topic, sub, *ledger_id);
            match by_ledger.get(ledger_id) {
                Some(acks) if !acks.is_empty() => {
                    let slice = CursorValue {
                        mark_delete: value.mark_delete.clone(),
                        individual_acks: acks.clone(),
                    };
                    let expect = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                        Ok(rec) => rec.version,
                        Err(Error::NotFound) => 0,
                        Err(_) => continue,
                    };
                    let _ = cas_json(self.raw.as_ref(), &key, expect, &slice).await;
                }
                _ => {
                    // Ledger fully compacted out of individualAcks — drop stale split key.
                    if let Ok(rec) = get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                        let _ = self.raw.delete(&key, rec.version).await;
                    }
                }
            }
        }
        Ok(())
    }

    /// List durable subscription cursors for one physical topic.
    ///
    /// Steps:
    /// 1. `list_prefix("cur/{tenant}/{ns}/{topic}/")`.
    /// 2. Skip per-ledger ack split keys (`…/{sub}/l/{ledgerId}`).
    /// 3. `get_cursor` each remaining sub; skip `NotFound`.
    ///
    /// Used by trim to require every durable cursor past a CLOSED ledger (design 04 / 41).
    pub async fn list_topic_cursors(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
    ) -> Result<Vec<(String, CursorValue)>> {
        let prefix = format!("{}/{tenant}/{ns}/{topic}/", meta_kv::CUR);
        let keys = self.raw.list_prefix(&prefix).await?;
        let mut out = Vec::new();
        for k in keys {
            let Some(rest) = k.strip_prefix(&prefix) else {
                continue;
            };
            if rest.is_empty() || rest.contains("/l/") {
                continue;
            }
            match self.get_cursor(tenant, ns, topic, rest).await {
                Ok(rec) => out.push((rest.to_string(), rec.value)),
                Err(Error::NotFound) => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }
}

/// Compact contiguous individual acks into `mark_delete`, then apply optional cumulative.
fn apply_compact_and_cumulative(next: &mut CursorValue, cumulative: Option<&Position>) {
    if !next.individual_acks.is_empty() {
        next.mark_delete = advance_past_contiguous(&next.mark_delete, &next.individual_acks);
    }
    if let Some(pos) = cumulative {
        if position_after(pos, &next.mark_delete) {
            if next.individual_acks.is_empty() {
                next.mark_delete = pos.clone();
            } else {
                let compacted = advance_past_contiguous(&next.mark_delete, &next.individual_acks);
                next.mark_delete = if position_after(pos, &compacted) {
                    compacted
                } else {
                    pos.clone()
                };
            }
        }
    }
    next.individual_acks
        .retain(|p| position_after(p, &next.mark_delete));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;

    #[tokio::test]
    async fn list_topic_cursors_skips_ledger_split_keys() {
        let s = Store::with_memory();
        s.ensure_cursor(
            "public",
            "default",
            "t",
            "sub-a",
            Position {
                ledger_id: 9,
                entry_id: -1,
            },
        )
        .await
        .unwrap();
        s.cas_advance_individual(
            "public",
            "default",
            "t",
            "sub-a",
            Position {
                ledger_id: 9,
                entry_id: 1,
            },
        )
        .await
        .unwrap();
        let rows = s
            .list_topic_cursors("public", "default", "t")
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "sub-a");
    }
}

/// Walk mark-delete forward while the next contiguous entry is present in `acks`.
///
/// Steps:
/// 1. Index `acks` into a set for O(1) membership.
/// 2. From `mark`, repeatedly take the next expected entry if present in the set.
fn advance_past_contiguous(mark: &Position, acks: &[Position]) -> Position {
    use std::collections::HashSet;
    let set: HashSet<(u64, i64)> = acks.iter().map(|a| (a.ledger_id, a.entry_id)).collect();
    let mut next = mark.clone();
    loop {
        let (want_l, want_e) = if next.entry_id < 0 {
            (next.ledger_id, 0)
        } else {
            (next.ledger_id, next.entry_id + 1)
        };
        if set.contains(&(want_l, want_e)) {
            next.ledger_id = want_l;
            next.entry_id = want_e;
            continue;
        }
        break;
    }
    next
}
