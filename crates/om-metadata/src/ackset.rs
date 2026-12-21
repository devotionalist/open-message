//! Shared-subscription individual acks as per-ledger inclusive ranges.
//!
//! Durable JSON writes `[{ledgerId, ranges:[[start,end],...]}, ...]`.
//! Decode also accepts the legacy `[{ledgerId, entryId}, ...]` position list.

use crate::Position;
use serde::de::{self, Deserializer};
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Inclusive entry-id span on one ledger.
type EntryRange = (i64, i64);

/// Sparse individual-ack set: `ledger_id → merged inclusive ranges`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AckSet {
    ledgers: BTreeMap<u64, Vec<EntryRange>>,
}

/// One ledger's durable range encoding (`individualAcks` array element).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LedgerAckRanges {
    ledger_id: u64,
    ranges: Vec<EntryRange>,
}

impl AckSet {
    /// True when no individual ack is stored.
    pub fn is_empty(&self) -> bool {
        self.ledgers.values().all(|r| r.is_empty())
    }

    /// Number of individually acked entries (sum of range widths).
    ///
    /// Steps: add `(end - start + 1)` for every range; saturate at `usize::MAX`.
    pub fn len(&self) -> usize {
        let mut n: u64 = 0;
        for ranges in self.ledgers.values() {
            for &(start, end) in ranges {
                if end >= start {
                    n = n.saturating_add((end - start + 1) as u64);
                }
            }
        }
        usize::try_from(n).unwrap_or(usize::MAX)
    }

    /// True when `(ledger_id, entry_id)` is in the set.
    ///
    /// Steps: binary-search that ledger's merged ranges for a span covering `entry_id`.
    pub fn contains(&self, ledger_id: u64, entry_id: i64) -> bool {
        let Some(ranges) = self.ledgers.get(&ledger_id) else {
            return false;
        };
        ranges
            .binary_search_by(|&(start, end)| {
                if entry_id < start {
                    std::cmp::Ordering::Greater
                } else if entry_id > end {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .is_ok()
    }

    /// Insert one position; ignore `entry_id < 0`.
    ///
    /// Steps: append the singleton range on that ledger, then merge overlapping / adjacent spans.
    pub fn insert(&mut self, pos: &Position) {
        if pos.entry_id < 0 {
            return;
        }
        let ranges = self.ledgers.entry(pos.ledger_id).or_default();
        ranges.push((pos.entry_id, pos.entry_id));
        merge_ranges(ranges);
    }

    /// Ledger ids that currently hold at least one ack.
    pub fn ledger_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.ledgers.keys().copied()
    }

    /// Positions in ledger-id then entry-id order (tests / diagnostics).
    pub fn iter(&self) -> impl Iterator<Item = Position> + '_ {
        self.ledgers.iter().flat_map(|(&ledger_id, ranges)| {
            ranges.iter().flat_map(move |&(start, end)| {
                (start..=end).map(move |entry_id| Position {
                    ledger_id,
                    entry_id,
                })
            })
        })
    }

    /// Copy of acks that belong to `ledger_id` (empty when none remain).
    ///
    /// Steps: clone that ledger's ranges into a new set, or return default.
    pub fn ledger_slice(&self, ledger_id: u64) -> Self {
        let mut out = Self::default();
        if let Some(ranges) = self.ledgers.get(&ledger_id) {
            if !ranges.is_empty() {
                out.ledgers.insert(ledger_id, ranges.clone());
            }
        }
        out
    }

    /// Drop every ack that is not strictly after `mark` on `chain`.
    ///
    /// Steps:
    /// 1. For a ledger before `mark` on the chain, drop the whole ledger.
    /// 2. On the mark ledger, keep entries `> mark.entry_id`.
    /// 3. On a later chain ledger, keep every remaining ack.
    /// 4. When `chain` is empty or a ledger is missing from it, fall back to
    ///    numeric [`crate::position_after`].
    pub fn retain_after(&mut self, mark: &Position, chain: &[crate::LedgerSpan]) {
        let mark_idx = chain.iter().position(|s| s.ledger_id == mark.ledger_id);
        self.ledgers.retain(|&ledger_id, ranges| {
            if let (Some(mi), Some(li)) = (
                mark_idx,
                chain.iter().position(|s| s.ledger_id == ledger_id),
            ) {
                if li < mi {
                    return false;
                }
                if li > mi {
                    return !ranges.is_empty();
                }
                trim_ranges_after(ranges, mark.entry_id);
                return !ranges.is_empty();
            }
            if ledger_id < mark.ledger_id {
                return false;
            }
            if ledger_id > mark.ledger_id {
                return !ranges.is_empty();
            }
            trim_ranges_after(ranges, mark.entry_id);
            !ranges.is_empty()
        });
    }

    /// Build a set from a legacy position list (sort + merge).
    fn from_positions(positions: Vec<Position>) -> Self {
        let mut set = Self::default();
        for p in positions {
            set.insert(&p);
        }
        set
    }

    /// Build a set from durable range rows; drop inverted / negative spans.
    fn from_range_rows(rows: Vec<LedgerAckRanges>) -> Self {
        let mut set = Self::default();
        for row in rows {
            let mut ranges: Vec<EntryRange> = row
                .ranges
                .into_iter()
                .filter(|&(start, end)| end >= start && start >= 0)
                .collect();
            if ranges.is_empty() {
                continue;
            }
            merge_ranges(&mut ranges);
            set.ledgers.insert(row.ledger_id, ranges);
        }
        set
    }

    fn to_range_rows(&self) -> Vec<LedgerAckRanges> {
        self.ledgers
            .iter()
            .filter(|(_, ranges)| !ranges.is_empty())
            .map(|(&ledger_id, ranges)| LedgerAckRanges {
                ledger_id,
                ranges: ranges.clone(),
            })
            .collect()
    }
}

impl Serialize for AckSet {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_range_rows().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for AckSet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let values = Vec::<serde_json::Value>::deserialize(deserializer)?;
        if values.is_empty() {
            return Ok(Self::default());
        }
        // Range encoding always has `ranges`; legacy rows only have `entryId`.
        if values.iter().any(|v| v.get("ranges").is_some()) {
            let rows: Vec<LedgerAckRanges> = values
                .into_iter()
                .map(|v| serde_json::from_value(v).map_err(de::Error::custom))
                .collect::<Result<_, _>>()?;
            return Ok(Self::from_range_rows(rows));
        }
        let positions: Vec<Position> = values
            .into_iter()
            .map(|v| serde_json::from_value(v).map_err(de::Error::custom))
            .collect::<Result<_, _>>()?;
        Ok(Self::from_positions(positions))
    }
}

/// Sort and coalesce overlapping or adjacent inclusive ranges in place.
fn merge_ranges(ranges: &mut Vec<EntryRange>) {
    if ranges.len() <= 1 {
        return;
    }
    ranges.sort_unstable_by_key(|r| r.0);
    let mut merged: Vec<EntryRange> = Vec::with_capacity(ranges.len());
    for &(start, end) in ranges.iter() {
        if let Some(last) = merged.last_mut() {
            if start <= last.1.saturating_add(1) {
                if end > last.1 {
                    last.1 = end;
                }
                continue;
            }
        }
        merged.push((start, end));
    }
    *ranges = merged;
}

/// Keep only entries strictly greater than `mark_entry` inside `ranges`.
fn trim_ranges_after(ranges: &mut Vec<EntryRange>, mark_entry: i64) {
    ranges.retain_mut(|(start, end)| {
        if *end <= mark_entry {
            return false;
        }
        if *start <= mark_entry {
            *start = mark_entry.saturating_add(1);
        }
        *start <= *end
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Position;

    #[test]
    fn insert_merges_adjacent_and_overlapping_ranges() {
        let mut set = AckSet::default();
        set.insert(&Position {
            ledger_id: 7,
            entry_id: 2,
        });
        set.insert(&Position {
            ledger_id: 7,
            entry_id: 0,
        });
        set.insert(&Position {
            ledger_id: 7,
            entry_id: 1,
        });
        set.insert(&Position {
            ledger_id: 7,
            entry_id: 4,
        });
        assert_eq!(set.len(), 4);
        assert!(set.contains(7, 0));
        assert!(set.contains(7, 2));
        assert!(!set.contains(7, 3));
        let json = serde_json::to_value(&set).unwrap();
        assert_eq!(
            json,
            serde_json::json!([{ "ledgerId": 7, "ranges": [[0, 2], [4, 4]] }])
        );
    }

    #[test]
    fn deserialize_legacy_position_list() {
        let json = serde_json::json!([
            { "ledgerId": 3, "entryId": 1 },
            { "ledgerId": 3, "entryId": 2 },
            { "ledgerId": 4, "entryId": 0 }
        ]);
        let set: AckSet = serde_json::from_value(json).unwrap();
        assert_eq!(set.len(), 3);
        assert!(set.contains(3, 1));
        assert!(set.contains(4, 0));
        let encoded = serde_json::to_value(&set).unwrap();
        assert_eq!(
            encoded,
            serde_json::json!([
                { "ledgerId": 3, "ranges": [[1, 2]] },
                { "ledgerId": 4, "ranges": [[0, 0]] }
            ])
        );
    }

    #[test]
    fn dense_range_json_is_much_smaller_than_position_list() {
        let mut set = AckSet::default();
        for entry_id in 0..10_000 {
            set.insert(&Position {
                ledger_id: 9,
                entry_id,
            });
        }
        let range_bytes = serde_json::to_vec(&set).unwrap();
        let legacy: Vec<Position> = set.iter().collect();
        let legacy_bytes = serde_json::to_vec(&legacy).unwrap();
        assert!(
            range_bytes.len() * 20 < legacy_bytes.len(),
            "range={} legacy={}",
            range_bytes.len(),
            legacy_bytes.len()
        );
    }
}
