//! Subscription cursor CAS helpers (cumulative + individual ack).

use crate::{
    cas_json, cursor_key, cursor_ledger_acks_key, get_json, meta_kv, position_after, CursorValue,
    Error, LedgerSpan, Position, Record, Result, Store,
};
use std::collections::HashSet;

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
                    individual_acks: Default::default(),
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
    /// Steps: [`Self::cas_advance_on_chain`] with an empty chain (same-ledger compact only).
    pub async fn cas_advance(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        pos: Position,
    ) -> Result<()> {
        self.cas_advance_on_chain(tenant, ns, topic, sub, pos, &[])
            .await
    }

    /// Like [`Self::cas_advance`], compacting Shared holes with `chain` last-entry / closed flags.
    ///
    /// Steps:
    /// 1. Build cursor key; loop up to 16 times for CAS retries.
    /// 2. Load existing `CursorValue`, or treat missing as empty cursor.
    /// 3. If `pos` is not strictly after `mark_delete` on `chain` (or numeric order), return Ok.
    /// 4. When `individual_acks` is non-empty (Shared), clamp so markDelete never jumps a hole
    ///    (design 04 §7.4): only advance through contiguous individual acks / requested `pos`.
    /// 5. Drop individual acks at or before the new mark; CAS; retry on `VersionConflict`.
    ///
    /// Returns `VersionConflict` if all retries fail.
    pub async fn cas_advance_on_chain(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        pos: Position,
        chain: &[LedgerSpan],
    ) -> Result<()> {
        let key = cursor_key(tenant, ns, topic, sub);
        for _ in 0..16 {
            let (expect, next) = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => {
                    if !position_after_on_chain(&pos, &rec.value.mark_delete, chain) {
                        return Ok(());
                    }
                    let mut next = rec.value;
                    if next.individual_acks.is_empty() {
                        next.mark_delete = pos.clone();
                    } else {
                        // Hole-safe: never skip unacked gaps still implied by sparse individualAcks.
                        let compacted = advance_past_contiguous(
                            &next.mark_delete,
                            &next.individual_acks,
                            chain,
                        );
                        next.mark_delete = if position_after_on_chain(&pos, &compacted, chain) {
                            compacted
                        } else {
                            pos.clone()
                        };
                        next.individual_acks.retain_after(&next.mark_delete, chain);
                    }
                    (rec.version, next)
                }
                Err(Error::NotFound) => (
                    0,
                    CursorValue {
                        mark_delete: pos.clone(),
                        individual_acks: Default::default(),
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
    /// Steps: [`Self::cas_flush_acks_on_chain`] with an empty chain (same-ledger compact only).
    pub async fn cas_flush_acks(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        cumulative: Option<Position>,
        individuals: impl IntoIterator<Item = Position>,
    ) -> Result<()> {
        self.cas_flush_acks_on_chain(tenant, ns, topic, sub, cumulative, individuals, &[])
            .await
    }

    /// Apply a coalesce window and compact contiguous acks using `chain`.
    ///
    /// Purpose: cut Meta QPS under high Ack rate — many wire acks → one durable write per
    /// `(topic, sub)` flush (design 04 §3.1 / §7.4; ledger-split AckSet on the side).
    ///
    /// Steps:
    /// 1. Dedup `individuals` by `(ledger_id, entry_id)`.
    /// 2. Load cursor (or empty); merge new individual positions; compact contiguous prefix
    ///    (across CLOSED ledgers when `chain` is provided).
    /// 3. If `cumulative` is set, hole-safe advance `mark_delete` (never jump unacked gaps).
    /// 4. Drop individuals ≤ mark; CAS main cursor once; retry up to 16 on conflict.
    /// 5. Best-effort [`Self::sync_ledger_individual_acks`] only for **dirty** ledgers
    ///    (put remaining acks, or delete split key when a ledger was fully compacted away).
    ///
    /// No-op when both cumulative is `None` and `individuals` is empty, or when the
    /// cursor key is missing (deleted subscription must not be recreated by a late flush).
    /// Returns `VersionConflict` if CAS retries are exhausted.
    pub async fn cas_flush_acks_on_chain(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        cumulative: Option<Position>,
        individuals: impl IntoIterator<Item = Position>,
        chain: &[LedgerSpan],
    ) -> Result<()> {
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
                    let mut dirty: HashSet<u64> = prev.individual_acks.ledger_ids().collect();
                    for p in &ind {
                        dirty.insert(p.ledger_id);
                    }
                    let mut next = rec.value;
                    for p in &ind {
                        next.individual_acks.insert(p);
                    }
                    apply_compact_and_cumulative(&mut next, cumulative.as_ref(), chain);
                    if next == prev {
                        return Ok(());
                    }
                    (rec.version, next, dirty)
                }
                Err(Error::NotFound) => return Ok(()),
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

    /// Merge contiguous individual acks into `mark_delete` and rewrite range encoding.
    ///
    /// Purpose: shrink a durable Shared cursor without waiting for a new ack (legacy
    /// `Vec<Position>` values, or acks that fill a prefix across CLOSED ledgers).
    ///
    /// Steps:
    /// 1. Load the cursor; `NotFound` returns the default mark `(0, -1)`.
    /// 2. Compact with `chain`; rewrite when mark, ack set, or on-disk encoding changed.
    /// 3. CAS up to 16 times; sync dirty split keys after a successful write.
    ///
    /// Returns the mark after compact (unchanged when already compact).
    pub async fn cas_compact_cursor(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        chain: &[LedgerSpan],
    ) -> Result<Position> {
        let key = cursor_key(tenant, ns, topic, sub);
        for _ in 0..16 {
            let rec = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => rec,
                Err(Error::NotFound) => {
                    return Ok(Position {
                        ledger_id: 0,
                        entry_id: -1,
                    });
                }
                Err(e) => return Err(e),
            };
            let prev = rec.value.clone();
            let dirty: HashSet<u64> = prev.individual_acks.ledger_ids().collect();
            let mut next = rec.value;
            apply_compact_and_cumulative(&mut next, None, chain);
            let encoded_now = serde_json::to_vec(&next).map_err(|e| Error::Other(e.into()))?;
            let (stored, _) = self.raw.get(&key).await?;
            if next == prev && stored == encoded_now {
                return Ok(next.mark_delete);
            }
            match cas_json(self.raw.as_ref(), &key, rec.version, &next).await {
                Ok(_) => {
                    let _ = self
                        .sync_ledger_individual_acks(tenant, ns, topic, sub, &next, &dirty)
                        .await;
                    return Ok(next.mark_delete);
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
    /// 1. For each dirty ledger, take [`AckSet::ledger_slice`] of remaining acks.
    /// 2. Remaining acks → CAS-put split key as range-encoded `CursorValue`.
    /// 3. No remaining acks → best-effort delete split key.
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
        dirty: &HashSet<u64>,
    ) -> Result<()> {
        if dirty.is_empty() {
            return Ok(());
        }
        for ledger_id in dirty {
            let key = cursor_ledger_acks_key(tenant, ns, topic, sub, *ledger_id);
            let slice_acks = value.individual_acks.ledger_slice(*ledger_id);
            if !slice_acks.is_empty() {
                let slice = CursorValue {
                    mark_delete: value.mark_delete.clone(),
                    individual_acks: slice_acks,
                };
                let expect = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                    Ok(rec) => rec.version,
                    Err(Error::NotFound) => 0,
                    Err(_) => continue,
                };
                let _ = cas_json(self.raw.as_ref(), &key, expect, &slice).await;
            } else if let Ok(rec) = get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                // Ledger fully compacted out of individualAcks — drop stale split key.
                let _ = self.raw.delete(&key, rec.version).await;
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

    /// Delete one durable subscription cursor and its per-ledger AckSet split keys.
    ///
    /// Purpose: abandoned subscriptions must not keep pinning trim; CloseConsumer
    /// does **not** call this (durable reconnect still needs the mark).
    ///
    /// Steps:
    /// 1. `list_prefix` `{cursor_key}/` and delete every split key (`…/l/{ledgerId}`).
    /// 2. Delete the main `cur/{tenant}/{ns}/{topic}/{sub}` key.
    /// 3. Missing keys are Ok (idempotent).
    ///
    /// Failure: CAS version conflict after 16 retries → `VersionConflict`.
    pub async fn delete_cursor(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
    ) -> Result<()> {
        let main = cursor_key(tenant, ns, topic, sub);
        let split_prefix = format!("{main}/");
        let keys = self.raw.list_prefix(&split_prefix).await?;
        for k in keys {
            self.delete_existing(&k).await?;
        }
        self.delete_existing(&main).await
    }

    /// Delete every durable cursor (and split AckSet key) under one physical topic.
    ///
    /// Purpose: topic delete / force-delete must not leave `cur/` rows that would
    /// resurrect a stale mark if the same topic name is created again.
    ///
    /// Steps:
    /// 1. `list_prefix("cur/{tenant}/{ns}/{topic}/")`.
    /// 2. Delete each listed key (main cursor and `/l/` split keys).
    ///
    /// Missing prefix is Ok.
    pub async fn delete_topic_cursors(&self, tenant: &str, ns: &str, topic: &str) -> Result<()> {
        let prefix = format!("{}/{tenant}/{ns}/{topic}/", meta_kv::CUR);
        let keys = self.raw.list_prefix(&prefix).await?;
        for k in keys {
            self.delete_existing(&k).await?;
        }
        Ok(())
    }

    /// Delete `key` at its current version; retry on conflict; missing is Ok.
    ///
    /// Steps: `get` → `delete(version)`; `NotFound` returns Ok; retry up to 16 times.
    async fn delete_existing(&self, key: &str) -> Result<()> {
        for _ in 0..16 {
            match self.raw.get(key).await {
                Ok((_, ver)) => match self.raw.delete(key, ver).await {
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

/// Compact contiguous individual acks into `mark_delete`, then apply optional cumulative.
fn apply_compact_and_cumulative(
    next: &mut CursorValue,
    cumulative: Option<&Position>,
    chain: &[LedgerSpan],
) {
    if !next.individual_acks.is_empty() {
        next.mark_delete = advance_past_contiguous(&next.mark_delete, &next.individual_acks, chain);
    } else if !chain.is_empty() {
        // Empty ack set can still leave a fully-acked CLOSED ledger; jump so trim sees a later mark.
        next.mark_delete = advance_closed_empty_prefix(&next.mark_delete, chain);
    }
    if let Some(pos) = cumulative {
        if position_after_on_chain(pos, &next.mark_delete, chain) {
            if next.individual_acks.is_empty() {
                next.mark_delete = pos.clone();
            } else {
                let compacted =
                    advance_past_contiguous(&next.mark_delete, &next.individual_acks, chain);
                next.mark_delete = if position_after_on_chain(pos, &compacted, chain) {
                    compacted
                } else {
                    pos.clone()
                };
            }
        }
    }
    next.individual_acks.retain_after(&next.mark_delete, chain);
}

/// True when `a` is strictly after `b` in chain order, else numeric [`position_after`].
fn position_after_on_chain(a: &Position, b: &Position, chain: &[LedgerSpan]) -> bool {
    if chain.is_empty() {
        return position_after(a, b);
    }
    let ia = chain.iter().position(|s| s.ledger_id == a.ledger_id);
    let ib = chain.iter().position(|s| s.ledger_id == b.ledger_id);
    match (ia, ib) {
        (Some(i), Some(j)) if i != j => i > j,
        _ => {
            if a.ledger_id != b.ledger_id {
                position_after(a, b)
            } else {
                a.entry_id > b.entry_id
            }
        }
    }
}

/// Walk mark-delete forward while the next contiguous entry is present in `acks`.
///
/// Steps:
/// 1. From `mark`, take the next expected entry on the current ledger if it is acked
///    and (when last is known) not past `last_entry_id`.
/// 2. When `chain` is set and the current ledger is CLOSED and fully confirmed, move
///    the mark to `(next_ledger, -1)` and continue.
/// 3. Empty chain: same-ledger walk only (unit tests / callers without a topic chain).
fn advance_past_contiguous(
    mark: &Position,
    acks: &crate::AckSet,
    chain: &[LedgerSpan],
) -> Position {
    let mut next = mark.clone();
    loop {
        let span = chain.iter().find(|s| s.ledger_id == next.ledger_id);
        let last = span.map(|s| s.last_entry_id);
        let want_e = if next.entry_id < 0 {
            0
        } else {
            next.entry_id.saturating_add(1)
        };
        let within_last = match last {
            Some(l) if l >= 0 => want_e <= l,
            Some(_) => false,
            None => true,
        };
        if within_last && acks.contains(next.ledger_id, want_e) {
            next.entry_id = want_e;
            continue;
        }
        if !try_jump_closed_ledger(&mut next, chain) {
            break;
        }
    }
    next
}

/// Advance `mark` across CLOSED ledgers that have no remaining individual acks to fill.
fn advance_closed_empty_prefix(mark: &Position, chain: &[LedgerSpan]) -> Position {
    let mut next = mark.clone();
    while try_jump_closed_ledger(&mut next, chain) {}
    next
}

/// If `mark` has confirmed a CLOSED ledger, move to `(next.ledger_id, -1)`.
///
/// Returns false when the current ledger is missing, still OPEN, not fully confirmed,
/// or is the chain tip.
fn try_jump_closed_ledger(mark: &mut Position, chain: &[LedgerSpan]) -> bool {
    let Some(idx) = chain.iter().position(|s| s.ledger_id == mark.ledger_id) else {
        return false;
    };
    let span = &chain[idx];
    if !span.closed || idx + 1 >= chain.len() {
        return false;
    }
    let fully = if span.last_entry_id < 0 {
        mark.entry_id < 0
    } else {
        mark.entry_id >= span.last_entry_id
    };
    if !fully {
        return false;
    }
    mark.ledger_id = chain[idx + 1].ledger_id;
    mark.entry_id = -1;
    true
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

    #[tokio::test]
    async fn delete_cursor_drops_main_and_split_keys() {
        let s = Store::with_memory();
        s.ensure_cursor(
            "public",
            "default",
            "t",
            "gone",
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
            "gone",
            Position {
                ledger_id: 9,
                entry_id: 1,
            },
        )
        .await
        .unwrap();
        s.ensure_cursor(
            "public",
            "default",
            "t",
            "keep",
            Position {
                ledger_id: 9,
                entry_id: -1,
            },
        )
        .await
        .unwrap();
        s.delete_cursor("public", "default", "t", "gone")
            .await
            .unwrap();
        assert!(s
            .get_cursor("public", "default", "t", "gone")
            .await
            .is_err());
        let split = cursor_ledger_acks_key("public", "default", "t", "gone", 9);
        assert!(s.raw.get(&split).await.is_err());
        s.get_cursor("public", "default", "t", "keep")
            .await
            .unwrap();
        s.delete_topic_cursors("public", "default", "t")
            .await
            .unwrap();
        assert!(s
            .list_topic_cursors("public", "default", "t")
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn compact_crosses_closed_ledger_when_prefix_is_full() {
        let s = Store::with_memory();
        s.ensure_cursor(
            "public",
            "default",
            "xled",
            "s",
            Position {
                ledger_id: 10,
                entry_id: -1,
            },
        )
        .await
        .unwrap();
        let chain = [
            LedgerSpan {
                ledger_id: 10,
                last_entry_id: 1,
                closed: true,
            },
            LedgerSpan {
                ledger_id: 20,
                last_entry_id: 2,
                closed: false,
            },
        ];
        s.cas_flush_acks_on_chain(
            "public",
            "default",
            "xled",
            "s",
            None,
            [
                Position {
                    ledger_id: 10,
                    entry_id: 0,
                },
                Position {
                    ledger_id: 10,
                    entry_id: 1,
                },
                Position {
                    ledger_id: 20,
                    entry_id: 0,
                },
                Position {
                    ledger_id: 20,
                    entry_id: 2,
                },
            ],
            &chain,
        )
        .await
        .unwrap();
        let cur = s
            .get_cursor("public", "default", "xled", "s")
            .await
            .unwrap();
        assert_eq!(cur.value.mark_delete.ledger_id, 20);
        assert_eq!(cur.value.mark_delete.entry_id, 0);
        assert!(cur.value.individual_acks.contains(20, 2));
        assert_eq!(cur.value.individual_acks.len(), 1);
    }

    #[tokio::test]
    async fn compact_rewrites_legacy_position_list() {
        let s = Store::with_memory();
        let key = cursor_key("public", "default", "legacy", "s");
        let legacy = serde_json::json!({
            "markDelete": { "ledgerId": 1, "entryId": -1 },
            "individualAcks": [
                { "ledgerId": 1, "entryId": 0 },
                { "ledgerId": 1, "entryId": 1 },
                { "ledgerId": 1, "entryId": 3 }
            ]
        });
        s.raw
            .cas(&key, 0, serde_json::to_vec(&legacy).unwrap())
            .await
            .unwrap();
        let chain = [LedgerSpan {
            ledger_id: 1,
            last_entry_id: 3,
            closed: false,
        }];
        let mark = s
            .cas_compact_cursor("public", "default", "legacy", "s", &chain)
            .await
            .unwrap();
        assert_eq!(mark.entry_id, 1);
        let (bytes, _) = s.raw.get(&key).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(v["individualAcks"][0].get("ranges").is_some());
        assert!(v["individualAcks"][0].get("entryId").is_none());
        let cur = s
            .get_cursor("public", "default", "legacy", "s")
            .await
            .unwrap();
        assert!(cur.value.individual_acks.contains(1, 3));
        assert_eq!(cur.value.individual_acks.len(), 1);
    }
}
