# Bookie replication and AutoRecovery

> Language: [中文](../develop/design/03-autorecovery.md) | **English**

Parent doc: architecture §14. Principles: [00-principles.md](./00-principles.md).  
**Decided**: AutoRecovery is **implemented and operated by open-ledger**; open-message Broker **does not implement Auditor/Worker**. Details: [19-open-ledger-integration.md](./19-open-ledger-integration.md) and open-ledger `docs/design.md` §9.

## 1. Why this is sound

Qw/Qa on the write path only guarantee replica count **at write time**. A later Bookie outage can leave actual replicas &lt; Qw. Without repair, a second failure can lose already-confirmed data. Hence AR closes the durability loop.

Difference from scale-out: scale-out by default does not move history; AR copies missing entries on demand.

## 2. Responsibilities (aligned with Pulsar/BK)

| Role | Ownership |
|---|---|
| Auditor / RecoveryQueue / ReplicationWorker | **open-ledger** (sidecar or equivalent process) |
| LedgerMeta / bookie registry / underreplicated | **open-ledger Metadata** |
| Broker / open-message Metadata | **does not** implement AR; does not write the above keys |

## 3. Broker contract for AR side effects (decided)

OL may **fence** an **OPEN** tail fragment after grace, then repair replicas (see OL design §9). While Broker is still Owner it may suddenly see `ErrFenced` / `IN_RECOVERY`.

**ManagedLedger rule (same Owner; Ownership unchanged)**:

```text
on Append/Close → ErrFenced or Meta.state ∈ {IN_RECOVERY, CLOSED}:
  1. stop allocating new entryIds on that openLedgerId
  2. Client.Recover(openLedgerId)     // or if already CLOSED, take lastEntryId
  3. L_new = the pre-created successor; if missing, Create now (must finish before attach)
  4. Cas LedgerIndex append L_new and Produce immediately on the new ledger  // failure → MarkOrphan
  5. Close/Recover the old ledger after drain; background-pre-create the next successor
```

Forbidden: ignore Fenced and blindly retry the same OPEN ledger; forbidden to open a new writable ledger without Recover pinning the tail.  
Client side: return retryable errors for in-flight Sends; rely on stage promises in [23](./23-producer-idempotency.md).

## 4. What Broker otherwise only needs to know

1. Produce/Recover go through open-ledger Client; under-replicated is repaired on the storage side.  
2. Drill O9 validates **open-ledger AR**. The worker resumes from entries already on the local bookie; `E=1` completes in place only when the returned bookie still holds the data. Oxia session death rebuilds the client; an empty registry is not treated as “every bookie died”; failed tasks back off exponentially. Details: open-ledger `docs/design.md` §9–10.  
3. Implementation plan F3.1 = **integration verification**; this repo does not rewrite Auditor.

## 5. Scale-out boundary

Add Bookie → register in open-ledger; new ledger/fragment can use the new node. Historical CLOSED by default is not moved.

## 6. Acceptance (integration)

1. Drop 1 Bookie (Qw≥2): confirmed data remains readable; AR → underreplicated=0.  
2. When AR fences an OPEN ledger: Owner **automatically rolls ledger on same primary**; topic becomes writable again; no dual-write.  
3. No AR scheduling thread inside Broker process; OM Meta has no `led/` / underreplicated keys.

## 7. E=1 loss policy (default on)

`OM_E1_LOSS_POLICY` defaults to on: continue-service when a ledger's unique replica is down. `E > 1` is unchanged. Pair with open-ledger `--e1-skip-underreplicated` (also default on). Set `OM_E1_LOSS_POLICY=false` to restore the previous load/reset path.

When `E=1`:

1. Produce rolls a new ledger on remaining writable bookies. Recover of the old ledger is deferred; the chain is not reset.
2. A pre-created successor on the dead bookie is orphaned and recreated.
3. Consume waits while the replica is down. If the bookie returns with disk, recover/close restores the old data.
4. `OM_E1_LOST_AFTER_SECS` (default `0` = never) marks the ledger lost after the timeout; consume then skips it.

`OM_E1_LOSS_POLICY=false` keeps the previous load/reset and recover-before-close behaviour.  
