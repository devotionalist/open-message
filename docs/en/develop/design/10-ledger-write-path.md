# Deep dive: Ledger write path, LAC, ensemble change

> Language: [中文](../develop/design/10-ledger-write-path.md) | **English**

Upstream: [01-ledger.md](./01-ledger.md). Principles: [00-principles.md](./00-principles.md).  
**Executor**: quorum / fragment CAS all inside **open-ledger Client**; Broker ManagedLedger only calls Client and maintains LAC/Receipt semantics.

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | If “parallel Qw, wait Qa” steps are unclear → early Receipt or fork |
| Choice | Quorum inside Client; LAC contiguous release; on failure change fragment and write OL Meta |
| Rejected | Broker self-manages ensemble Meta; Receipt before reaching Qa |
| Cost | single-writer throughput ceiling; fragment-change latency |
| Acceptance | Receipt ⊆ Qa; LAC contiguous |

## 1. Goals

Make “parallel write Qw, wait Qa” into **implementable, falsifiable** steps covering:

- how an entry selects Write Quorum  
- how LAC advances and why it is readable  
- how mid-write bookie failure changes fragment (**Client** updates OL LedgerMeta)  
- which cases must never return successful Receipt to Client  

## 2. Config and replica selection (example)

Take `E=5, Qw=3, Qa=2`, current fragment ensemble:

```text
index:  0    1    2    3    4
bookie: B0   B1   B2   B3   B4
```

Write Quorum for entry `i` = `Qw` consecutive bookies starting at `i % E` (ring):

| entryId | start `i%5` | Write Quorum (Qw=3) |
|---|---|---|
| 0 | 0 | B0,B1,B2 |
| 1 | 1 | B1,B2,B3 |
| 2 | 2 | B2,B3,B4 |
| 3 | 3 | B3,B4,B0 |
| 4 | 4 | B4,B0,B1 |
| 5 | 0 | B0,B1,B2 |

Ack Quorum: any **2** journal successes within Write Quorum may confirm that entry upward (still subject to LAC order constraints below).

**Durability**: confirmed entry on at least Qa=2 bookies; can still lose 1 more and possibly read (depends on read strategy and whether replicas were repaired).

## 3. Writer-side state (Broker memory, discardable)

```text
LedgerHandle {
  ledgerId, ensemble/fragments mirror,
  nextEntryId,          // allocated to next entry
  lac,                  // max entryId confirmed to Client
  inFlight: map[entryId]→{acks, deadline, payload},
  writerEpoch,
  fenced: bool
}
```

Authority remains Bookie + **open-ledger LedgerMeta**; above is acceleration only. Fully rebuilt after Failover.

## 4. Single Append sequence

```mermaid
sequenceDiagram
  participant C as Client
  participant W as WriterBroker
  participant OL as open_ledger_Client
  participant Q as WriteQuorumBookies
  C->>W: Send(payload)
  W->>W: entryId=next++
  W->>OL: Append(ledgerId,entryId,lac,payload)
  OL->>Q: parallel AddEntry
  Q-->>OL: journal_ack x Qa
  OL-->>W: OK
  W->>W: if entryId==lac+1: lac=entryId; release contiguous
  W-->>C: SendReceipt(MessageID)
```

### 4.1 Strict rules

1. **Allocate entryId first, then write bookies** (single writer local monotonic is enough).  
2. Send to Qw **in parallel**; do not wait for serial dual-write.  
3. Count entry as “confirmable” only after **≥Qa** successes and **journal durable**.  
4. **LAC advances contiguously**: only when `entryId == lac+1` and confirmable, `lac++`; if entry 5 reaches Qa before 4, **do not yet give Client success for 5** (or hold Receipt until the hole fills). Preferred: **release Receipt in entryId order** so readers never see holes.  
5. Entries sent to bookies embed current `lac` (confirmed point at write time) to accelerate Recover.

### 4.2 When SendReceipt is forbidden

- `fenced == true` or `writerEpoch` invalid  
- Qa not reached  
- **OL** LedgerMeta no longer OPEN (race sees IN_RECOVERY/CLOSED)  
- local bundleEpoch renew failed  

## 5. Bookie side (single node)

```text
on AddEntry:
  if ledger fenced locally -> ErrFenced
  if ledger sealed -> ErrSealed
  append to Journal (fsync/group commit)
  ack writer
  async dump to ledger storage
```

- **Ack meaning**: journal durable, not “visible on all replicas”.  
- Fence: persist fenced mark; later normal AddEntry fails; Recover write-repair may use privileged path (or separate API).

## 6. Bookie failure mid-write: change Fragment

Scenario: writing entry 10, Qw={B1,B2,B3}, B2 times out.

### 6.1 Decision

- If Qa already reached (e.g. B1, B3 acked): **entry still confirmable**; Auditor may later repair B2.  
- If Qa not reached: entry **must not Receipt**; trigger ensemble change.

### 6.2 Ensemble change steps (**open-ledger Client**; same writer session)

1. Client picks replacement bookie B2' (alive, same affinity group, preferably not already in ensemble).  
2. Client **CAS OL LedgerMeta**: append fragment `{ firstEntryId: firstUnacked, ensemble: new list }`.  
3. Rewrite all **unconfirmed** entries (including failed 10) with the **new** Write Quorum (idempotent: same entryId overwrite/conflict reject; protocol guarantees same content).  
4. After Qa, Broker advances LAC / Receipt in order.  
Broker does **not** write LedgerMeta directly.

### 6.3 Anti-patterns (forbidden)

| Wrong approach | Consequence |
|---|---|
| Receipt before Qa | lose confirmed data |
| Rewrite historical fragment ensemble | old entry location chaos |
| After ensemble change, rewind entryId from 0 | MessageID semantics collapse |
| Multiple writers change fragment concurrently | fork; must be single writer |

## 7. Batching and reordering

- Broker may pipeline multiple in-flight entries (raise throughput).  
- **Receipt still released contiguously by entryId** (or Client protocol allows out-of-order Receipt but consume side only exposes through LAC—pick one; **decided: contiguous Receipt release**, simpler to implement).  
- **BatchSend (client coalesce, many messages → one entry)**: one frame with N messages → **one** ledger payload (`OMB1`); **one** Append; fail retries whole entry; MessageID carries `batchIndex`. Consume delivers that entry **as one** `Message`; the client unpacks. Bookie journal/index schema unchanged. See [21](./21-wire-protocol.md).

## 8. With scale-out

- New bookies appear only in **new fragments / new ledgers**.  
- Long-lived OPEN ledgers can **actively Close and roll** so subsequent writes hit ensembles that include new bookies.  
- Sticky read (E=Qw): read a fixed replica, good for cache; when E>Qw, read must find a bookie that holds that entry.

## 9. Failure summary (write path)

| Failure | Self-heal |
|---|---|
| Minority bookies slow | wait Qa; slow nodes may be replaced later |
| Qa not reached | timeout fail; change fragment retry or return retryable error to Client |
| Writer crash | see [11-ledger-recovery-deep.md](./11-ledger-recovery-deep.md) |
| Duplicate Send | M2 idempotency; M1 at-least-once may duplicate entries (business dedupe) |

## 10. Acceptance cases (design-level)

1. With `Qa=2`, kill 1 quorum member; still can Receipt.  
2. Kill writer after only 1 ack; after Recover that entry **may or may not** exist; Client without Receipt must be able to retry.  
3. Pipeline 10 entries, artificially delay entry 3: Receipt must not emit 4..9 first.  
4. After fragment change, old entryIds remain readable with unchanged content.
