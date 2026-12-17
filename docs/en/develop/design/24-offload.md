# Ledger Offload (thin chapter; M3 implementation)

> Language: [中文](../develop/design/24-offload.md) | **English**

Upstream: [architecture §3](../architecture.md), [20-broker-openledger-contract.md](./20-broker-openledger-contract.md), [22-orphan-gc.md](./22-orphan-gc.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Hot-disk cost; cold data needs unload to object storage |
| Choice | CLOSED-only offload; location only in OL; hot path bans direct object-store writes |
| Rejected | Produce primary-write to object store; Index stores OffloadLocation |
| Cost | Cold-read latency; state-machine order must be strict |
| Acceptance | Validate readable before deleting hot replicas |

## 1. Decided

| Item | Convention |
|---|---|
| Hot path | **Ban** Produce writing object store directly |
| Candidates | **CLOSED** ledgers only |
| Location field | **`OffloadLocation` only in open-ledger LedgerMeta**; OM LedgerIndex **does not store** |
| Read | Broker → OL Client Read; Client/OL sees location then fetches cold |
| Delete hot replicas | After Offload succeeds and validates, delay-delete bookie local; AR no longer repairs hot disks for already cold-deleted replicas (policy configurable) |

## 2. State machine (decided)

```text
HOT (CLOSED, hot replicas present)
  → OFFLOADED          // CAS offloadLocation; cold-read validation passed
  → HOT_DELETED        // delete bookie local; still readable via location fetch
  → INDEX_REMOVED      // all cursors past + retention; OM Index drops id
  → META_DELETED       // delete OL LedgerMeta (thereafter must still scan objects by retention or already OBJECT_GC)
  → OBJECT_GC          // delete object bytes
```

| Ban | Reason |
|---|---|
| HOT_DELETED before OFFLOADED validation | Cold-read failure → data loss |
| META_DELETED while Index still references | Lose location / unreadable |
| OBJECT_GC before META_DELETED without object retention policy | Same |

Broker **does not** write OffloadLocation; at most Admin triggers prefix offload.

## 3. Phases

| Phase | Deliverable |
|---|---|
| M1 | LedgerMeta field reserved (open-ledger already aligned) |
| M3 | Upload, cold fetch, delayed hot delete, metrics and fault retry |

## 4. Acceptance

1. Index has no OffloadLocation field.  
2. Killing Broker does not affect already-written location.  
3. Cold-fetch failure must not delete hot replicas early.  
