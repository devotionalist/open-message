//! Full Index orphan reconcile (design 22 M2).
//!
//! Two same-generation full snapshots of Index + prepared successors. Unreferenced
//! OL ledgers past grace are MarkOrphaned. Partial scans abort. Broker `/metrics`
//! must not emit reconcile gauges until this job publishes a real result.

use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::server::Broker;

/// Default reconcile interval.
pub const DEFAULT_RECONCILE_SECS: u64 = 60;
/// Default aging window; matches OL `DEFAULT_ORPHAN_GRACE_MS` (1 hour).
pub const DEFAULT_RECONCILE_GRACE_MS: u64 = 60 * 60 * 1000;

/// Result of one successful full reconcile pass.
#[derive(Debug, Clone, Copy, Default)]
pub struct ReconcileStats {
    /// OL ledgers still waiting for MarkOrphan or GC.
    pub orphan_pending: i64,
    /// Index ledger ids with no OL meta.
    pub index_ledger_missing_ol: i64,
    /// Ledgers MarkOrphaned by this pass.
    pub marked: u64,
}

/// Purpose: Collect Index + prepared successor ids from two full scans.
///
/// Steps:
/// 1. `list_indexes` and `list_prepared_ledgers`.
/// 2. Union every `ledger_ids` / `open_ledger_id` / prepared id.
///
/// Failure: any list/get error (caller must abort; never sample).
pub async fn full_reference_set(b: &Broker) -> anyhow::Result<HashSet<u64>> {
    let indexes = b.meta_list_indexes().await?;
    let prepared = b.meta_list_prepared().await?;
    let mut refs = HashSet::new();
    for (_, _, _, idx) in indexes {
        for id in idx.ledger_ids {
            refs.insert(id);
        }
        if let Some(open) = idx.open_ledger_id {
            refs.insert(open);
        }
    }
    for (_, _, _, id) in prepared {
        refs.insert(id);
    }
    Ok(refs)
}

/// Purpose: MarkOrphan aged OL ledgers that two full snapshots agree are unreferenced.
///
/// Steps:
/// 1. Snapshot A = [`full_reference_set`].
/// 2. Scan every OL LedgerMeta aging view.
/// 3. Snapshot B = [`full_reference_set`]; retry up to 3 times if A != B, then abort.
/// 4. For each OL id not in the reference set: count pending; if past grace and
///    not already marked, MarkOrphan. OPEN rows missing `created_at_ms` are
///    stamped with now and left unmarked this pass so the grace clock can start
///    without poisoning an in-flight attach. CLOSED rows missing a timestamp
///    are treated as aged. A single MarkOrphan or stamp error is logged and
///    skipped so one ledger cannot stall the rest of the pass.
/// 5. Count Index ids whose OL meta is missing.
///
/// Failure: incomplete Index / prepared / OL scan.
pub async fn reconcile_once(b: &Broker, grace_ms: u64) -> anyhow::Result<ReconcileStats> {
    let mut snap_a = HashSet::new();
    let mut views = Vec::new();
    let mut matched = false;
    for _ in 0..3 {
        snap_a = full_reference_set(b).await?;
        views = b.ol_list_ledger_gc_views().await?;
        let snap_b = full_reference_set(b).await?;
        if snap_a == snap_b {
            matched = true;
            break;
        }
    }
    if !matched {
        anyhow::bail!("orphan reconcile aborted: reference snapshots differ");
    }
    let ol_ids: HashSet<u64> = views.iter().map(|v| v.ledger_id).collect();

    let now = unix_now_ms();
    let mut stats = ReconcileStats::default();
    for id in &snap_a {
        if !ol_ids.contains(id) {
            stats.index_ledger_missing_ol += 1;
        }
    }
    for mut view in views {
        if view.created_at_ms.is_none() {
            match b.ol_stamp_created_at_if_missing(view.ledger_id).await {
                Ok(created) => view.created_at_ms = Some(created),
                Err(e) if e.to_string().contains("not found") => continue,
                Err(e) => tracing::warn!(
                    ledger_id = view.ledger_id,
                    error = %e,
                    "orphan reconcile created_at stamp failed"
                ),
            }
        }
        if snap_a.contains(&view.ledger_id) {
            continue;
        }
        stats.orphan_pending += 1;
        if view.orphan_marked {
            continue;
        }
        if !aged_enough(&view, now, grace_ms) {
            stats.orphan_pending -= 1;
            continue;
        }
        if let Err(e) = b.ol_mark_orphan(view.ledger_id).await {
            if !e.to_string().contains("not found") {
                tracing::warn!(
                    ledger_id = view.ledger_id,
                    error = %e,
                    "orphan reconcile MarkOrphan failed"
                );
            }
            continue;
        }
        stats.marked += 1;
        b.bump_orphan_marked(1);
    }
    Ok(stats)
}

/// True when the ledger is old enough to MarkOrphan.
///
/// OPEN rows still missing a timestamp after the stamp attempt stay ineligible:
/// age is unknown, and MarkOrphan would block a concurrent attach.
fn aged_enough(view: &om_ol::LedgerGcView, now_ms: u64, grace_ms: u64) -> bool {
    match view.created_at_ms {
        Some(created) => now_ms.saturating_sub(created) >= grace_ms,
        None => view.closed,
    }
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use om_ol::LedgerGcView;

    #[test]
    fn open_without_timestamp_is_not_aged() {
        let view = LedgerGcView {
            ledger_id: 1,
            created_at_ms: None,
            orphan_marked: false,
            closed: false,
        };
        assert!(!aged_enough(&view, 10_000, 1_000));
    }

    #[test]
    fn closed_without_timestamp_is_aged() {
        let view = LedgerGcView {
            ledger_id: 1,
            created_at_ms: None,
            orphan_marked: false,
            closed: true,
        };
        assert!(aged_enough(&view, 10_000, 1_000));
    }
}
