# Consistency and Fencing sequencing detail chapter

> Language: [中文](../develop/design/06-fencing-consistency.md) | **English**

Parent doc: §17. Principles: [00-principles.md](./00-principles.md). Related: [01-ledger.md](./01-ledger.md), [02-metadata.md](./02-metadata.md), [09-broker-lifecycle.md](./09-broker-lifecycle.md).

## 1. Why this is sound

In distributed systems an “old primary zombie” is more dangerous than a crash. Must use **epoch + fence** to guarantee:

- at most one bundle owner can write successfully;  
- at most one ledger writer can reach Qa;  
- after recovery the log tail is unique.

## 2. Generation tokens

| Token | Where stored | Use |
|---|---|---|
| `bundleEpoch` | OwnershipStore | serve/write generation; Renew/Unload check |
| `writerEpoch` | may equal bundleEpoch; optional Bookie-side check on write | reject old Append |
| `chainVersion` / `metaVersion` | LedgerIndex / LedgerMeta | prevent lost updates |

## 3. State machines

### 3.1 Bundle ownership

```text
Unowned --TryAcquire--> Owned(broker, epoch, lease)
Owned --Renew--> Owned(same epoch, new lease)
Owned --Unload/Expire--> Unowned
```

### 3.2 Ledger

```text
OPEN --Close--> CLOSED
OPEN --Fence--> IN_RECOVERY --Recover--> CLOSED
CLOSED --Delete--> Tombstone/GC
```

Illegal: CLOSED → OPEN (never); IN_RECOVERY → OPEN (forbidden; only open a **new** ledger after CLOSED).

## 4. Full primary-switch sequence (main self-heal path)

```text
T0  OldOwner holds epoch=e1, lease valid, writing OPEN ledger L
T1  OldOwner network cut / crash; renew stops
T2  leaseExpire < now
T3  NewOwner TryAcquire → epoch=e2
T4  NewOwner Fence(L); if OldOwner zombies Append → ErrFenced (cannot reach Qa)
T5  NewOwner Recover(L) → CLOSED(last)
T6  NewOwner Create(L'); CasIndex attach L'
T7  NewOwner serves externally with e2
T8  Client gets error/timeout → Lookup → connect NewOwner; unconfirmed messages may resend
```

**Safety condition**: T4 completes before T7’s successful external writes; otherwise a dual-write window exists. Implementation: **reject Client Produce until Recover + new chain attach finish** (brief unavailability acceptable).

## 5. Concurrent Acquire

Two Brokers TryAcquire at once: CAS one wins, one loses; loser GetOwner then redirects. No split-brain dual primary.

## 6. Read consistency

| Read type | Rule |
|---|---|
| Tail consume | only dispatch ≤ LAC; LAC from current owner memory; after failover recompute from Recover |
| Catch-up | CLOSED ledgers fully readable; OPEN only through LAC |
| Lookup | stale cache allowed; correct via NotOwner |

## 7. Failure matrix (fencing view)

| Scenario | Risk | Mechanism |
|---|---|---|
| Old primary wrote successfully to some bookies | fork | Fence so Qa unreachable; Recover read-repair |
| New primary writes new ledger without Fence | old primary still writes old L | **Forbidden**; must Fence/Recover first |
| Client connected to both primaries each writes successfully | dual-write | old primary must reject; Client single in-flight + Lookup |
| Meta shows new primary but old primary wall-clock lease not expired | allowed only for **valid Promote** ([16](./16-warm-standby.md) §3.1: probe holds and Renew already stopped) or Unload; **cold** `TryAcquire` still only on expiry/Unload | Promote CAS mutually exclusive with TryAcquire; clock uses Meta server time; forbid Promote while healthy Renew |

## 8. Consistency during scale-out

- Unload: voluntary handoff, equivalent to graceful failover (stop write → Fence/Close → release).  
- Split bundle: Unload atomic range first or hand off sub-ranges serially; avoid brief dual-owner overlap.  

## 9. Invariants (summary)

1. Valid epoch unique per bundle.  
2. Writer generation that successfully Appends an OPEN ledger is unique.  
3. CLOSED ledger lastEntryId is unique and set once (only grows once).  
4. Client-visible confirmed writes ⊆ writes that reached Qa.  

## 10. Phases

- M1: in-process fence flag + bundleEpoch; unit tests cover zombie.  
- M2: Bookie persists fenced state + writerEpoch.  
- M2: same-Owner produce idempotency; M3: Meta idempotency table shrinks cross-failover uncertainty window ([23](./23-producer-idempotency.md)).
