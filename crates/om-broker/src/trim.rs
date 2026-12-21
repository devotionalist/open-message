//! Owner-side trim scheduler and CLOSED-prefix eligibility (design 41).
//!
//! OM decides which ledgers may be deleted (Index + durable cursors + retention).
//! OL only executes `Delete` after Index unlink. OPEN ledgers are never trimmed.

use crate::server::Broker;
use crate::topic::TopicName;
use om_metadata::{LedgerIndexValue, Position};
use std::sync::atomic::Ordering;

/// True when `mark` has confirmed every entry of `ledger_id` on `chain`.
///
/// Steps:
/// 1. Locate `mark.ledger_id` and `ledger_id` on the Index chain (chain order, not numeric id).
/// 2. If the mark is on a later ledger, the target ledger is fully past.
/// 3. If the mark is on an earlier ledger, it is not past.
/// 4. On the same ledger, require `mark.entry_id >= last_entry_id` (`-1` means empty CLOSED).
///
/// Missing chain positions return false (do not trim on a stale / foreign mark).
pub fn cursor_past_ledger(
    mark: &Position,
    ledger_id: u64,
    last_entry_id: i64,
    chain: &[u64],
) -> bool {
    let Some(mark_i) = chain.iter().position(|id| *id == mark.ledger_id) else {
        // Mark still names a trimmed ledger: cursor is behind the new chain head.
        return false;
    };
    let Some(led_i) = chain.iter().position(|id| *id == ledger_id) else {
        return false;
    };
    if mark_i > led_i {
        return true;
    }
    if mark_i < led_i {
        return false;
    }
    mark.entry_id >= last_entry_id
}

/// CLOSED prefix of `index.ledger_ids` that is not the current OPEN ledger.
///
/// Steps: walk from the chain head; stop at `open_ledger_id` or end.
pub fn closed_prefix_ids(index: &LedgerIndexValue) -> Vec<u64> {
    let mut out = Vec::new();
    for id in &index.ledger_ids {
        if index.open_ledger_id == Some(*id) {
            break;
        }
        out.push(*id);
    }
    out
}

/// True when every mark has passed `ledger_id`. Empty mark list is not eligible.
pub fn all_cursors_past(
    marks: &[Position],
    ledger_id: u64,
    last_entry_id: i64,
    chain: &[u64],
) -> bool {
    if marks.is_empty() {
        return false;
    }
    marks
        .iter()
        .all(|m| cursor_past_ledger(m, ledger_id, last_entry_id, chain))
}

/// Retention allows delete when `retention_ms <= 0` or `now >= acked_at + retention`.
///
/// Steps: unset / non-positive retention → immediate; missing clock → not yet.
pub fn retention_elapsed(retention_ms: i64, acked_at: Option<i64>, now_ms: i64) -> bool {
    if retention_ms <= 0 {
        return true;
    }
    match acked_at {
        Some(t) => now_ms >= t.saturating_add(retention_ms),
        None => false,
    }
}

impl Broker {
    /// Recover returned E=1 ledgers or mark timed-out waits lost (policy default on).
    pub(crate) async fn tick_e1_waits(&self) {
        if !self.cfg.e1_loss.enabled {
            return;
        }
        for rt in self.loaded_topics() {
            if let Err(e) = rt.ml.tick_e1_wait().await {
                tracing::warn!(topic=%rt.name.as_str(), error=%e, "E=1 wait tick");
            }
        }
    }

    /// Purpose: Scan owned topics, roll oversized OPEN ledgers, then trim eligible CLOSED prefixes.
    ///
    /// Steps:
    /// 1. Return immediately unless status is Serving.
    /// 2. Reload durable namespace policies so retention and Create `MinBookies` stay current.
    /// 3. Flush coalesced cursors so roll and trim read durable marks.
    /// 4. [`Self::roll_loaded_topics`] so consumed data can leave the OPEN ledger.
    /// 5. List every Index; skip topics whose bundle this broker does not own.
    /// 6. [`Self::trim_topic`] each owned topic; errors are logged and the scan continues.
    pub async fn trim_once(&self) {
        if self.status_serving() {
            self.reload_ns_policies_for_trim().await;
            self.flush_cursors_for_trim().await;
            self.roll_loaded_topics().await;
            let indexes = match self.meta_list_indexes().await {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(error=%e, "trim list indexes");
                    return;
                }
            };
            for (tenant, ns, topic, _) in indexes {
                let tn = TopicName {
                    tenant,
                    namespace: ns,
                    topic,
                };
                if !self.owns_topic_bundle(&tn) {
                    continue;
                }
                if let Err(e) = self.trim_topic(&tn).await {
                    tracing::warn!(topic=%tn.as_str(), error=%e, "trim topic");
                }
            }
        }
    }

    /// Purpose: Time/size roll loaded ready topics so trim can reclaim CLOSED prefixes.
    ///
    /// Steps:
    /// 1. Snapshot loaded topic runtimes.
    /// 2. Skip not-ready ledgers.
    /// 3. Size roll when `roll_max_entries > 0` and OPEN `last_entry_id+1` reaches the cap.
    /// 4. Time roll when `roll_every` is set and the topic's last-roll clock elapsed.
    /// 5. Fully-acked roll when every durable cursor has passed the non-empty OPEN ledger
    ///    so trim can reclaim that ledger after Close (OPEN itself is never deleted).
    async fn roll_loaded_topics(&self) {
        let topics = self.loaded_topics();
        let max_entries = self.cfg.roll_max_entries;
        let roll_every = self.cfg.roll_every;
        for rt in topics {
            if !rt.ml.ready() {
                continue;
            }
            let mut need = false;
            if max_entries > 0 {
                if let Some(open) = rt.ml.open_id() {
                    if let Ok(last) = rt.ml.last_entry_id(open).await {
                        if last >= 0 && (last as u64).saturating_add(1) >= max_entries {
                            need = true;
                        }
                    }
                }
            }
            if !need {
                if let Some(every) = roll_every {
                    if rt.last_roll.lock().elapsed() >= every {
                        if let Some(open) = rt.ml.open_id() {
                            if rt.ml.last_entry_id(open).await.unwrap_or(-1) >= 0 {
                                need = true;
                            }
                        }
                    }
                }
            }
            if !need {
                need = self.open_fully_acked(&rt).await;
            }
            if need {
                match rt.ml.roll().await {
                    Ok(()) => {
                        *rt.last_roll.lock() = std::time::Instant::now();
                        self.ledger_rolls.fetch_add(1, Ordering::Relaxed);
                        rt.poke_all();
                    }
                    Err(e) => tracing::debug!(topic=%rt.name.as_str(), error=%e, "roll skipped"),
                }
            }
        }
    }

    /// True when the OPEN ledger is non-empty and every durable cursor has passed it.
    ///
    /// Steps:
    /// 1. Require a ready open id and `last_entry_id >= 0`.
    /// 2. List durable cursors; empty list is not fully acked (unread data must stay).
    /// 3. Refresh the Index chain and apply [`all_cursors_past`] on the OPEN id.
    ///
    /// Failure / missing meta returns false so the OPEN ledger is left writable.
    async fn open_fully_acked(&self, rt: &crate::server::TopicRuntime) -> bool {
        let Some(open) = rt.ml.open_id() else {
            return false;
        };
        let last = match rt.ml.last_entry_id(open).await {
            Ok(v) => v,
            Err(_) => return false,
        };
        if last < 0 {
            return false;
        }
        let cursors = match self
            .meta
            .list_topic_cursors(&rt.name.tenant, &rt.name.namespace, &rt.name.topic)
            .await
        {
            Ok(v) => v,
            Err(_) => return false,
        };
        if cursors.is_empty() {
            return false;
        }
        let marks: Vec<Position> = cursors.into_iter().map(|(_, c)| c.mark_delete).collect();
        let chain = match rt.ml.refresh_ledger_ids().await {
            Ok(ids) if !ids.is_empty() => ids,
            _ => return false,
        };
        all_cursors_past(&marks, open, last, &chain)
    }

    /// Purpose: Trim one owned topic: CLOSED prefix, all durable cursors past, retention elapsed.
    ///
    /// Steps:
    /// 1. Load Index; list durable cursors — none ⇒ return (unread data must stay).
    /// 2. Compact each cursor (contiguous Shared prefix + range encoding) so mark can
    ///    cross CLOSED ledgers before the past-ledger check.
    /// 3. Walk [`closed_prefix_ids`]; stop at first ledger that is not CLOSED, missing OL meta,
    ///    not past every cursor, or still inside retention.
    /// 4. If `retention_ms > 0`, persist `fully_acked_at` for newly fully-acked ids and wait.
    /// 5. CAS-unlink the eligible prefix from Index, then `ol.delete` each id.
    /// 6. On delete failure, `mark_orphan` so OL GC can finish; refresh loaded ML cache.
    async fn trim_topic(&self, tn: &TopicName) -> anyhow::Result<()> {
        let rec = match self
            .meta
            .get_index(&tn.tenant, &tn.namespace, &tn.topic)
            .await
        {
            Ok(r) => r,
            Err(om_metadata::Error::NotFound) => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let listed = self
            .meta
            .list_topic_cursors(&tn.tenant, &tn.namespace, &tn.topic)
            .await?;
        if listed.is_empty() {
            return Ok(());
        }
        let spans = self
            .ledger_spans(&tn.tenant, &tn.namespace, &tn.topic)
            .await;
        for (sub, _) in &listed {
            let _ = self
                .meta
                .cas_compact_cursor(&tn.tenant, &tn.namespace, &tn.topic, sub, &spans)
                .await;
        }
        let cursors = self
            .meta
            .list_topic_cursors(&tn.tenant, &tn.namespace, &tn.topic)
            .await?;
        if cursors.is_empty() {
            return Ok(());
        }
        let marks: Vec<Position> = cursors.into_iter().map(|(_, c)| c.mark_delete).collect();
        let chain = rec.value.ledger_ids.clone();
        let prefix = closed_prefix_ids(&rec.value);
        let retention_ms = self.quota.policy(&tn.ns_id()).retention_ms;
        let now = self.meta.clock.now_unix_milli();

        let mut fully_acked = Vec::new();
        let mut eligible = Vec::new();
        for lid in prefix {
            let closed = match self.ol.ledger_is_closed(lid).await {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(ledger_id=lid, error=%e, "trim skip: OL meta missing");
                    break;
                }
            };
            if !closed {
                break;
            }
            let last = self.ol.last_entry_id(lid).await.unwrap_or(-1);
            if !all_cursors_past(&marks, lid, last, &chain) {
                break;
            }
            fully_acked.push(lid);
            let acked_at = rec.value.fully_acked_at.get(&lid).copied();
            if retention_elapsed(retention_ms, acked_at, now) {
                eligible.push(lid);
            } else {
                break;
            }
        }

        if retention_ms > 0 && !fully_acked.is_empty() {
            self.meta
                .mark_fully_acked_at(&tn.tenant, &tn.namespace, &tn.topic, &fully_acked, now)
                .await?;
        }
        if eligible.is_empty() {
            return Ok(());
        }

        // Re-read cursors immediately before unlink so a lagging or new durable sub blocks trim.
        let cursors = self
            .meta
            .list_topic_cursors(&tn.tenant, &tn.namespace, &tn.topic)
            .await?;
        if cursors.is_empty() {
            return Ok(());
        }
        let marks: Vec<Position> = cursors.into_iter().map(|(_, c)| c.mark_delete).collect();
        let rec = self
            .meta
            .get_index(&tn.tenant, &tn.namespace, &tn.topic)
            .await?;
        let chain = rec.value.ledger_ids.clone();
        for lid in &eligible {
            let last = self.ol.last_entry_id(*lid).await.unwrap_or(-1);
            if !all_cursors_past(&marks, *lid, last, &chain) {
                return Ok(());
            }
        }

        self.meta
            .unlink_trim_prefix(&tn.tenant, &tn.namespace, &tn.topic, &eligible)
            .await?;

        for lid in &eligible {
            if let Err(e) = self.ol.delete(*lid).await {
                tracing::warn!(ledger_id=*lid, error=%e, "trim delete failed; mark orphan");
                let _ = self.ol.mark_orphan(*lid).await;
                self.orphan_marked.fetch_add(1, Ordering::Relaxed);
            } else {
                self.trim_deleted.fetch_add(1, Ordering::Relaxed);
            }
        }

        if let Some(rt) = self.topic_runtime(&tn.as_str()) {
            let _ = rt.ml.refresh_ledger_ids().await;
            rt.poke_all();
        }
        tracing::info!(topic=%tn.as_str(), n=eligible.len(), "trimmed closed ledgers");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(ledger_id: u64, entry_id: i64) -> Position {
        Position {
            ledger_id,
            entry_id,
        }
    }

    #[test]
    fn cursor_past_uses_chain_order() {
        let chain = [10, 20, 30];
        assert!(cursor_past_ledger(&pos(20, 0), 10, 5, &chain));
        assert!(!cursor_past_ledger(&pos(10, 4), 10, 5, &chain));
        assert!(cursor_past_ledger(&pos(10, 5), 10, 5, &chain));
        assert!(cursor_past_ledger(&pos(10, -1), 10, -1, &chain));
    }

    #[test]
    fn no_subscription_is_not_eligible() {
        assert!(!all_cursors_past(&[], 10, 1, &[10, 20]));
    }

    #[test]
    fn lagging_cursor_blocks_prefix() {
        let marks = [pos(10, 9), pos(10, 3)];
        assert!(!all_cursors_past(&marks, 10, 9, &[10, 20]));
    }

    #[test]
    fn open_ledger_stops_closed_prefix() {
        let idx = LedgerIndexValue {
            ledger_ids: vec![1, 2, 3],
            open_ledger_id: Some(3),
            ..Default::default()
        };
        assert_eq!(closed_prefix_ids(&idx), vec![1, 2]);
    }

    #[test]
    fn retention_zero_is_immediate() {
        assert!(retention_elapsed(0, None, 100));
        assert!(!retention_elapsed(50, None, 100));
        assert!(!retention_elapsed(50, Some(80), 100));
        assert!(retention_elapsed(50, Some(40), 100));
    }
}
