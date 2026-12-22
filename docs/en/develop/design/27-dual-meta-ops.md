# Dual Meta ops and reconciliation (decided)

> Language: [中文](../develop/design/27-dual-meta-ops.md) | **English**

Rationale template: [37](./37-design-rationale.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | OM and OL Meta cannot be atomic → face-split faults and reference holes are inevitable |
| Choice | Full same-generation reconciliation + face-split runbook + coupled release discipline |
| Rejected | Pretend single Meta; sampling export as delete basis |
| Cost | Reconciliation jobs and ops complexity |
| Acceptance | C13–C15; metric `index_ledger_missing_ol` |


Upstream: [19-open-ledger-integration.md](./19-open-ledger-integration.md), [02-metadata.md](./02-metadata.md), [22-orphan-gc.md](./22-orphan-gc.md).

## 1. Why a separate chapter

OM Metadata (Ownership / Index / Cursor / Node) and OL Metadata (LedgerMeta / registry / AR) are **necessarily** two systems. No cross-system atomicity; production HA depends on **reconciliation, face-split fault drills, coupled releases** — not roll prose alone.

## 2. Reconciliation job (M2 must do)

| Check | Metric / action |
|---|---|
| Every `ledgerId` in Index has Meta in OL | `index_ledger_missing_ol`; alert; ban trim collateral damage |
| OL has Meta but neither Index nor prep references it past grace | Follow [22](./22-orphan-gc.md) MarkOrphan/reconciliation delete |
| Index.`openLedgerId` in OL is not OPEN/IN_RECOVERY | Owner triggers Create+Cas or Recover compensation |
| `openStateHint` ≠ OL state | Metric only; authority is always OL |

The reference export must be **full Index ∪ full prep**, confirmed twice in the same generation (ban sampling as delete basis).

## 3. Face-split faults (runbook + chaos)

| Fault | Symptom | Expectation |
|---|---|---|
| **OM Meta down** | Lookup/Acquire/Cursor/Index Cas fail; renew fail → Owner stops writes | Bookie-acked data still present; after recovery Cas/Acquire self-heals |
| **OL Meta down** | Create/Close/Recover/Fence Meta fail; roll/failover seal blocked | Cached OPEN handle may briefly continue Append; **must not** pretend Recover completed |
| **Both down** | Control plane stops | Data-plane already-loaded Owner serves until lease/detection expires |

Suggested chaos scenarios: OM-only / OL-only / both down (land in `test/chaos`, against [31](../../zh/test/31-test-strategy.md)).

## 4. Deploy strategy

- Same Oxia cluster allowed; key-prefix isolation **required** (`/om/` vs `/open-ledger/`).  
- LedgerMeta uses only `/open-ledger/ledgers/{id}`. Broker and OL read and write that key only.  
- Version and scale-out: **coupled change window** (scale Meta backend first, then roll Broker / openledgerd).
- Ban “backup only one Meta set” as complete disaster recovery.

## 5. Acceptance

1. Deliberately create Index-has / OL-missing → metric fires; not silent.  
2. C13/C14: after corresponding face recovers, cluster writable/readable.  
3. Reconciliation job and Orphan GC share full export; no second sampling logic.  
