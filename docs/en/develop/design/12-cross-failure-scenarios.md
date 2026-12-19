# Deep dive: cross-component combined failure scenarios

> Language: [中文](../develop/design/12-cross-failure-scenarios.md) | **English**

Chain Ledger / Meta / Ownership / Client together to verify “self-healing” is not each chapter talking to itself.

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Passing single-chapter self-heal matrices ≠ combined failures converge |
| Choice | Explicit combined scenarios + L0–L2 layered conclusions |
| Rejected | Only test single-point kill |
| Cost | scenario maintenance cost |
| Acceptance | enter Chaos C*; align with 15/23 idempotency stages |

## Scenario 1: Owner crash + unconfirmed write + client retry

```text
Initial: epoch=1, ledger L open, lac=9
Client Send entry10 → only 1 bookie succeeds → Broker crashes (no Receipt)
```

Self-heal:

1. lease expires → Broker2 Acquire epoch=2  
2. Fence+Recover(L): last may be 9 or 10  
3. open L'; Client Lookup then resends payload  
4. if last=10 and Client resends → another business duplicate on L' (**M2 in-memory idempotency not guaranteed after failover**; **M3** Meta idempotency closes the gap)  
5. if last=9 → only L' has the new MessageID; semantics clean  

**Design conclusion**: M1 at-least-once; M2 same-Owner dedupe; **exactly-once across crash failover = M3** (see [23](./23-producer-idempotency.md)).

## Scenario 2: Acquire during Meta shard migration

```text
Broker2 TryAcquire(bundle) → ErrShardMoving
```

Self-heal: backoff retry → Cas succeeds on new shard → continue Recover.  
**Forbidden**: locally insist you are primary and start writing.

## Scenario 3: Successor already Create’d (pre-create or after Close); Index Cas failed

```text
open-ledger: L=CLOSED, L'=OPEN
open-message Index: still open=L (L' not appended)
Broker crashes
```

Self-heal:

1. New primary reads Index: open=L  
2. OL.Recover/Open(L) already CLOSED → take lastEntryId  
3. Cas Index attach new ledger: **always Create L''** (decided default; forbid reattaching orphan, see [22](./22-orphan-gc.md))  
4. Unattached L' → `MarkOrphan` → **open-ledger orphan GC**  

**Design conclusion**: no cross-system atomicity; rely on Index Cas + MarkOrphan + OL GC. Forbid fantasizing CasCloseAndAppend.

## Scenario 4: Bookie disk loss + unrepaired + lose another (Qa=2)

```text
Qw=3,Qa=2; confirmed data on B0,B1,B2
B0 permanent disk loss and AutoRecovery unfinished; then lose B1
```

Result: may be unable to read confirmed data → **durability promise broken by second failure**.  

Self-heal / ops:

- Monitor underreplicated > 0 alerts  
- Recovery rate-limited but not silent failure  
- Strong tenants use larger Qa or isolated disks  

## Scenario 5: Slow consume + long backlog + Broker OOM

```text
permits still demanded by fast clients → memory prefetch explodes
```

Self-heal:

1. in-flight read limit stalls prefetch  
2. backlog quota rejects writes to protect disk  
3. still OOM → process crash → another takes over (cursor partially flushed) → at-least-once  

**Design conclusion**: backpressure at L0 must precede L2 failover; failover alone is not a backpressure plan.

## Scenario 6: Split Bundle with in-flight Produce

```text
While Unloading left half range, Client still Sends to old primary
```

Self-heal: old primary Unloading returns NotOwner; Client Lookup finds new primary.  
Release ownership only after in-progress Recover/Close completes ([09](./09-broker-lifecycle.md)).

## Scenario 7: Clock skew and lease

```text
Broker wall clock steps back so it believes lease still valid
```

Rule: leaseExpire compared using **Metadata server time**; Renew carries server-returned now.  
Client timeouts may use local monotonic clock.

## Matrix: which layer stops the failure

| Scenario | Primary self-heal layer |
|---|---|
| 1 | L2 Ownership + L1 Recover; same-connection idempotency M2; exactly-once across failover M3 |
| 2 | L0 retry |
| 3 | L1 Load compensation + GC |
| 4 | L2 AutoRecovery; prevention via ops/Qa |
| 5 | L0 backpressure; extreme L2 |
| 6 | L0 NotOwner + L1 Unload ordering |
| 7 | Meta server time |

## Design gap tracking (still open after deep dive)

| Gap | Lean conclusion | Phase |
|---|---|---|
| Produce idempotency (same Owner) | required | M2 |
| Produce idempotency (across failover) | required | M3 |
| Orphan ledger GC | background required | M1 manual OK, M2 automatic (MarkOrphan+full reconcile) |
| Rereplicate on OPEN ledger | default wait for Close | M3 |
| Cross-DC sync | no strong sync; async geo separate chapter | future |
