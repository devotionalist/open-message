# Ledger trim scheduling (OM)

> Language: [中文](../../../zh/develop/design/41-trim.md) | **English**

Upstream: [01](./01-ledger.md), [04](./04-cursor-subscription.md), [07](./07-multitenancy.md), [19](./19-open-ledger-integration.md), [22](./22-orphan-gc.md), [24](./24-offload.md).  
Rationale template: [37](./37-design-rationale.md).

## 0. Why this is reasonable

| Question | Answer |
|---|---|
| Problem | CLOSED ledgers keep disk after consume if nothing schedules deletion |
| Choice | **Schedule on the OM Broker owner**: Index + cursors + retention; unlink Index, then `Client.Delete` |
| Rejected | Schedule inside OL (OL does not interpret topics/subscriptions); Broker disk scan; Delete before Index unlink |
| Cost | Need CLOSED prefix via roll; retention>0 needs durable `fullyAckedAt`; unlink-then-delete failure becomes orphan |
| Accept | No subscription → keep; any lagging cursor → keep; never trim OPEN; Index before OL Delete; unit tests in `trim` / `unlink_trim_prefix` |
| Size roll | Default **100000** entries (`OM_ROLL_MAX_ENTRIES`). A smaller cap rolls (Create + Index CAS) too often; skipping roll leaves an unbounded OPEN tail and raises Recover cost ([15](./15-availability-failover-window.md) D). `0` disables size roll; fully-acked / time roll can still close. Accepted: consumed data on OPEN below 100000 entries waits for roll before trim. |

## 1. Boundary

| Role | Does | Does not |
|---|---|---|
| **OM Broker owner** | Periodic scan of owned topics; eligibility; Cas-unlink `LedgerIndex`; call OL Delete | Scan Bookie directories; delete OPEN; delete with no durable subscription |
| **OM Meta** | Index chain, `truncatedBefore`, `fullyAckedAt`; cursor markDelete | Store entry bytes |
| **OL Client / Bookie** | `Delete`; `MarkOrphan` after delete failure | Read `/om/` cursors or decide retention |
| **Nondurable reader** | — | Does not enter the trim gate ([40](./40-nondurable-reader.md)) |

## 2. Eligibility

A ledger may be trimmed only when:

1. It is a prefix member of the Index chain **before OPEN**;
2. OL LedgerMeta is **CLOSED** (authoritative; Index hint is unused; the blob must decode from current and legacy Oxia JSON, see [19](./19-open-ledger-integration.md));
3. The topic has **at least one** durable cursor, and **every remaining** `markDelete` has passed that ledger (chain order; empty CLOSED with `lastEntryId=-1` counts as passed when the mark is on that ledger and `entryId>=-1`). `lastEntryId` must come from a successful OL query; a query error or a ledger that is not CLOSED stops trim at that ledger. A failed query must not be treated as an empty `-1` “already passed”. If the query returns `-1` but entry 0 is still readable, or the entry 0 read fails without confirming absence, trim also stops at that ledger. An abandoned subscription must be removed with `DELETE .../subscriptions/{sub}` first, otherwise its cursor keeps blocking trim;
4. Namespace `retention_ms<=0` (unset: delete as soon as fully acked), or `now >= fullyAckedAt + retention_ms`.

`fullyAckedAt` is written on the Index the first time every durable cursor is observed past the ledger, so a broker restart does not reset the retention clock.

## 3. Steps (one topic)

```text
Owner tick
  → flush Cursor
  → roll when needed:
       size `OM_ROLL_MAX_ENTRIES` default 100000 (0 disables)
       time `ROLL_EVERY` seconds (0 disables)
       or OPEN is non-empty and every durable cursor has passed that OPEN
  → on the Serving path, recover leftover OPEN chain ledgers (except the current writable open) and retry Close of a rolled predecessor
  → no durable subscription? stop
  → on the CLOSED prefix: fence+recover any still-OPEN head, then for each ledger: CLOSED? every cursor past? retention?
  → re-read cursors; any lag stops the unlink
  → Cas-unlink Index prefix (must not include OPEN)
  → Client.Delete; MarkOrphan on failure
  → refresh local ledger chain; Dispatcher resumes at the new chain head if mark still names a trimmed ledger
```

Fixed order: **Index unlink first, then OL Delete**. The reverse leaves Index pointing at a deleted ledger (`index_ledger_missing_ol`).

## 4. Roll

Trim deletes CLOSED ledgers only. Consumed data still on OPEN must Close first. On the same tick the owner:

- rolls when OPEN `lastEntryId+1 >= OM_ROLL_MAX_ENTRIES` (`0` disables size roll): attach the **pre-created** successor and switch writes immediately; the old ledger drains in-flight then auto-Closes (Create must not run after Close). If Close fails, a background retry backs off from 50ms to 1s until success or local fence;
- or `ROLL_EVERY>0`, the last-roll clock elapsed, and OPEN is non-empty;
- or the topic has at least one durable cursor and every durable cursor has passed the non-empty OPEN ledger.

## 5. Config

| Env | Default | Meaning |
|---|---|---|
| `OM_TRIM_EVERY_MS` | 10000 | Owner scan period |
| `OM_ROLL_MAX_ENTRIES` | 100000 | Size roll; 0 disables |
| `ROLL_EVERY` | unset / 0 | Time-roll seconds |

Metrics: `trimDeleted`, `ledgerRolls` (`/admin/v1/stats`). Per-topic chain length, CLOSED count, and OPEN entries are on `/metrics/topics` (`om_topic_ledgers` / `om_topic_closed_ledgers` / `om_topic_open_entries`).

## 6. Phases

- This version: automatic trim schedule plus size/time/fully-acked roll. Offload state machine remains [24](./24-offload.md) (do not delete hot copies before verify).
