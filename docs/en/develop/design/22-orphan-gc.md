# Orphan ledger GC (decided)

> Language: [中文](../develop/design/22-orphan-gc.md) | **English**

Upstream: [02-metadata.md](./02-metadata.md) §3.1, [12-cross-failure-scenarios.md](./12-cross-failure-scenarios.md), [19-open-ledger-integration.md](./19-open-ledger-integration.md).  
Execution repo: **open-ledger** (see its `docs/design.md` §10); this repo only defines **judgment and collaboration**.  
Rationale template: [37](./37-design-rationale.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Three-step roll non-atomic → Create succeeds, Index not attached → disk leak |
| Choice | Explicit `MarkOrphan` + full reconciliation + grace; delete authority in OL |
| Rejected | Sample Index set-diff then delete; Broker self-scans Bookie dirs |
| Cost | Brief inconsistency window occupies disk; needs reconciliation job |
| Acceptance | Chapter 22 acceptance; sample-injection must not delete attached ledgers |

## 1. What is orphan

| State | Meaning |
|---|---|
| **Orphan** | open-ledger already has `LedgerMeta`, and has been explicitly `MarkOrphan`, or confirmed unreferenced via **complete** Index reference check |
| **Normal** | Index contains the id; authoritative state in OL LedgerMeta |
| **Brief inconsistency** | Create succeeded, Index Cas not yet succeeded — **do not delete immediately**; retry Cas first |

Root cause is almost always **cross-system non-atomicity**: pre-create or roll Create succeeds, OM Index not yet attached / Cas fails / Broker crashes / Unload drops an unused successor.

## 2. Duties

| Role | What to do |
|---|---|
| **ManagedLedger** | When Index Cas fails and attach is **permanently abandoned**, must `Client.MarkOrphan(ledgerId)`; **must not** self-scan-delete Bookie. MarkOrphan writes LedgerMeta `orphanMarked=true` (fills `createdAtMs` when missing) and the side key `/open-ledger/orphan/{id}` |
| **open-ledger GC** | AutoRecovery **leader** schedules `reap_orphans` periodically (default 60s, `--orphan-gc-secs`). Deletes only `orphanMarked=true` ledgers past grace; truly Delete Meta + bookie dirs. An empty bookie registry is treated as a Meta outage and the tick is skipped |
| **OM control plane** | Provides **complete** Index reference export (for reconciliation); **bans sampling** as delete basis |
| **Broker Admin** | List MarkOrphan / force delete (dangerous second confirmation: `POST .../ledgers/{id}/delete?confirm=delete`) |

## 3. Safety rules (decided)

1. **Ban** using “sampled / partial shard export” reference sets for set-diff delete.  
2. **By default ban** re-attaching orphan **back** into Index; when new owner finds old OPEN already CLOSED, **always Create L_new** then Cas Index.  
3. Delete path prefers recognizing **`MarkOrphan`** (deterministic signal from write path).  
4. Reconciliation delete (residue without MarkOrphan) only allowed when: `R = full Index snapshot ∪ full prepared-successor snapshot`, `orphan = candidates \ R`, and **second full confirmation** of same generation; mismatched snapshots retry immediately and abort only after three mismatches. Sampling is banned. Full Index / prepared listing must return values in one range scan, not a get per key, otherwise the scan window is long enough that two snapshots almost always differ on a live cluster. A prepared successor is off Index and must be in `R`, otherwise reconcile would mark a successor the Owner still holds.
5. If GC and any “re-attach” remain as ops exceptions: must first CAS OL Meta `claimedByTopic`; GC only deletes `orphanMarked && !claimed` (default impl may not provide re-attach).

## 4. Judgment flow

```text
A. Primary path (recommended)
   MarkOrphan(L) → age > grace → Fence(if OPEN) → Close/Delete → wipe bookie

B. Reconciliation path (catch MarkOrphan misses)
   1. grace = max(rollRetryWindow, leaseTTL * N)   // ≥ 5–15min
   2. candidates = OL age>grace and (OPEN long idle | explicitly suspicious)
   3. R = complete union(each topic LedgerIndex.ledgerIds)  // same-gen full; ban sampling
   4. Second same-gen confirm still unreferenced
   5. CAS OL Meta orphanMarked=true (if not yet) → then A
```

An OPEN ledger missing `createdAtMs` must not be MarkOrphaned immediately (age unknown; it may still be inside the attach window). Reconcile first CAS-fills `createdAtMs=now`, then MarkOrphans only after grace and a second full snapshot still shows no reference. CLOSED rows missing a timestamp are treated as past grace. Current Create writes `createdAtMs`; OPEN rows without a stamp are historical leftovers.

**Banned**: delete just because “some Broker locally does not know that id.”

## 5. Compensation with roll

| Step failure | Preferred action | GC |
|---|---|---|
| Close fails | Retry Close/Recover | Not involved |
| Pre-create / Create fails | Retry Create; L_old stays writable | No new ledger |
| Index Cas fails | **Retry Cas** (already contains L_new → success) | Permanent abandon → **MarkOrphan(L_new)** |
| Unload drops unattached pre-created ledger | MarkOrphan | Delete after grace |
| Index points at CLOSED open hint | Create **new** ledger and attach | Old ledger normal; **do not** re-attach other orphans |

## 6. LedgerMeta helper fields (open-ledger)

Reconciliation aging needs timestamps: OL `LedgerMeta` should have `createdAt` (or equivalent) and optional `orphanMarked` / `claimedByTopic`. See open-ledger `docs/design.md`.

## 7. Phases

| Phase | Deliverable |
|---|---|
| M1 | Admin MarkOrphan / Delete by id; drills |
| M2 | Auto: MarkOrphan primary path + full reconciliation path; metrics `orphan_pending` / `index_ledger_missing_ol`. Until the first successful reconcile pass, Broker **must not** emit fake zeros for those series |
| M3 | Coordinate with Offload / trim |

## 8. Acceptance

1. Interrupt roll step 3 → MarkOrphan → delete after grace; attached ledgers not deleted.  
2. **Injecting “sampled missing shard” must not trigger delete** (reconciliation rejects non-full snapshot).  
3. Killing GC process does not lose already-confirmed messages.  
