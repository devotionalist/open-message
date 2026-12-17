# Architecture goals: high availability · high concurrency · strong data consistency · fault/ops transparent to users

> Language: [中文](../develop/design/34-architecture-goals.md) | **English**

Hard constraints: [00-principles.md](./00-principles.md).  
Spec catalog: [29-architecture-spec-catalog.md](./29-architecture-spec-catalog.md).

**Purpose**: turn the four product-side goal phrases into **acceptably precise architecture contracts**—for each, state “which mechanisms,” “order-of-magnitude intuition,” and “what we explicitly do not promise.” Chat slogans are not authoritative; this doc + detailed chapters are.

---

## 0. Four goals overview

| Goal | One-line contract | Main means | User-facing feel |
|---|---|---|---|
| **High availability** | After single-process faults, L0–L2 auto-resume; planned changes nearly transparent | Stateless Broker, lease/Fence, Drain, Warm Standby, AR, Proxy | Crash: brief retry; Drain/scale: absorbed by SDK |
| **High concurrency** | Add Broker / Meta shard / Bookie / partitions to raise parallelism, **without moving historical message bodies** | Bundle parallelism, Meta sharding, new ledgers on new disks, Shared consume | Throughput rises with scale; hotspots via split, not disk moves |
| **Strong data consistency** | **Confirmed writes** and **single-primary ordering** are hard at declared tiers; dual-primary forks forbidden | Qa Receipt, Ownership linearization, Fence+Recover unique tail | No loss of Receipts; unique log after ownership switch |
| **Fault/ops transparent to users** | App default path needs **no human intervention**; ops actions must not require app code changes | Proxy, SDK retry/idempotency, graceful Unload, metrics on ops side | “Transparent” = no human babysitting, **not zero error frames** |

Conflict priority (decided):

```text
1. Do not force dual-primary for “instant availability” — consistency/anti-fork > masking ownership-switch windows
2. Do not move historical message bodies for a “scale-out done” feeling — concurrency via parallelism, not disk moves
3. “Transparent” must not be written as fake exactly-once or zero timeouts — user docs stay honest (33 / user)
```

---

## 1. High availability (HA)

### 1.1 Definition

| Includes | Does not include (accepted) |
|---|---|
| Auto restore after single Broker / Bookie / Meta-shard leader failure | Entire DC wipe still online (L3 / DR) |
| Planned rolling / scale / Unload has a graceful path | Byzantine malicious nodes |
| Receipts under Qa assumptions are not lost due to a single disk failure | Simultaneous permanent loss of ≥Qa replicas still no loss |

### 1.2 Mechanism map

| Fault surface | Detect | Isolate | Converge | Resume | Authoritative chapters |
|---|---|---|---|---|---|
| Broker Owner crash | lease / probe | epoch rejects old primary | Acquire+Fence+Recover | Write only after Ready | 06, 09, 11, 15 |
| Planned offline | Drain | stop new connections | Unload CAS | others Acquire | 09, 15, 32 |
| Warm standby | early-detect predicates | Fence | Promote ≠ wait full TTL | shorten window | 16, 26 |
| Bookie | underreplicated | remove from candidates | AutoRecovery | new writes may use new disks | 03, 11 |
| Meta shard | probe / ErrRetry | forbid pretending switch done | quorum restore | Lookup/lease restore | 02, 27, 32 |
| Client reachability | Proxy/SDK | NotOwner migrate connection | Lookup | retry | 14, 08, 21 |

Self-healing layers must stop at L0–L2 ([00 §2](./00-principles.md)); daily dependence on human disk moves = design failure.

### 1.3 Availability intuition (design constraint, not load-test numbers)

| Scenario | Target feel |
|---|---|
| Drain / rolling | Client nearly transparent or sub-second–few-second retry |
| Owner crash (cold cut) | Seconds–tens of seconds unwritable for that bundle; auto recovery |
| Warm Standby Promote | Significantly shorter than cold cut (M3) |
| Single Bookie down (Qa still met) | Writes continue; AR repairs in background |

Acceptance: fault matrix C* + drills O* ([31](../../zh/test/31-test-strategy.md) / [32](./32-operations.md)).

---

## 2. High concurrency (Scale / Throughput)

### 2.1 Definition

**Concurrency scales roughly horizontally with resources**: cross-bundle produce, cross-key Meta Cas, cross-ledger writes, Shared multi-consumer—parallelism rises after adding nodes.  
**Forbidden** to treat “moving historical message bodies” as a required scale-out path ([00 §1](./00-principles.md), architecture §6).

### 2.2 Four faces of parallelism

| Face | How concurrency rises | What not to do |
|---|---|---|
| **Broker** | Add nodes + Unload migrate bundles; many bundles → many writers | Message authority on Broker disk |
| **Meta** | **Add shards** to raise cross-key Cas; cursor batched flush | Stack only single-shard followers as write scale-out |
| **Bookie** | Register new nodes; **new** ledgers/fragments land there | Force-move CLOSED history on scale-out |
| **Consume** | Shared / Key_Shared / add partitions | Fantasy of infinite horizontal consume under single Exclusive |

Hotspots: split partition / split bundle / app scatter keys—**not** move disks. LoadManager and density caps: [05](./05-routing-bundle.md).

### 2.3 Performance companions (implementation gates)

Dev side: [30](./30-engineering-quality.md) (batching, no per-message Meta, backpressure, no hot-path lock amplification).  
Test side: stress layer S* builds baselines—“didn’t crash” is not a pass.

### 2.4 What we do not promise

- Unlimited write concurrency inside a single partition / single bundle (single-writer ordering bound).  
- Meta single-key write QPS linear in machine count (single-key serial CAS).  
- Cross-partition global order **and** unbounded parallelism at once.

---

## 3. Strong data consistency (Consistency)

### 3.1 Where “strong” lands—per object; no sloganizing

This system is **not** “all reads globally linearizable at every instant.” Strong consistency is tiered by object (extends [00 §6](./00-principles.md)):

| Object | Consistency contract | Mechanism |
|---|---|---|
| **Produce with Receipt** | Durable: on Qa replicas; tolerate Qa−1 disk loss without losing confirmed | Receipt only after Qa; Journal fsync assumption |
| **Ownership** | **Linearizable**: at most one primary; old-epoch writes fail | Meta CAS + lease + epoch |
| **Ledger tail** | After Recover, globally same `lastEntryId`; dual-primary forked logs forbidden | Fence → OL Recover → new ledger |
| **Message order under same Owner** | Single-writer total order; LAC contiguous release | 06, 10 |
| **Idempotency (when enabled)** | M2 same Owner; M3 across ownership switch—honest stages | 23, 33 |
| **Cursor** | Durable position; crash may redeliver (at-least-once) | 04 |
| **Lookup cache** | **Brief staleness allowed**; corrected via NotOwner | 14, 08 |

### 3.2 Hard bans (violation = Critical)

1. Successful external writes before Fence/Recover completes.  
2. Two Owners successfully Append on the same bundle at once.  
3. Fantasy of a single CAS across OM/OL; ledger roll must be three steps + compensation ([02](./02-metadata.md)).  
4. Using entryId across rolls to fake business dedup (requires producer idempotency).  
5. Claiming exactly-once beyond milestone / without idempotency enabled ([33](./33-customer-usage.md)).

### 3.3 Relation to “high availability”

Ownership-switch windows exist **precisely to** keep Ownership linearizable and the tail unique; trading dual-primary for zero timeouts = abandoning this goal.  
“Strong consistency” outranks “everyone can write instantly.”

---

## 4. Fault and ops transparent to users (User-transparent)

### 4.1 Precise definition of “transparent”

| Is | Is not |
|---|---|
| Apps **by default do not need humans** for Broker rolling, scale, ordinary ownership switches | Forever zero errors in app process logs |
| Ops actions have Drain/Unload; Client/SDK **auto-retry + Lookup** | No SDK, bare connect, and zero timeouts |
| Faults healed by cluster + ops runbooks; business keeps the same service URL | Business SSH / change Owner IP |
| User docs only require: retry, idempotency stage, pick subscription mode | Users read Fence/Orphan internal chapters |

**Honest bounds** (must enter [user/](../../zh/usage/user/README.md)):

- Crash ownership switch: brief `NotOwner` / timeout **allowed**; transparent = **auto recovery without human app changes**.  
- Planned changes: target “nearly transparent.”  
- Duplicates: default at-least-once; exactly-once by idempotency stage—no fake claims.

### 4.2 Transparent mechanism stack

```text
Ops side:    Drain → Unload → rolling / scale / Promote     (32, ops)
Cluster:     lease, Fence, Recover, AR, reconcile           (06, 11, 03, 27)
Entry:       Proxy unified URL, cache invalidate + re-Lookup (14)
App side:    SDK default retry + jitter; optional idempotency (08, 21, 23, 33)
```

Any missing layer ⇒ must not claim “fault/ops transparent to users”:

| Missing | Consequence |
|---|---|
| No Drain, only kill process | Users often feel crash windows |
| No SDK retry | Business must self-write fault tolerance to feel “transparent” |
| No Proxy | Address storms; Broker scale-out felt by users |
| Docs fake exactly-once | “Transparent” becomes semantic fraud |

### 4.3 Ops feels it; users preferably do not

Ops **must** feel it (alerts, runbooks, drills); users **preferably** do not.  
Division of labor: [32](./32-operations.md) and [33](./33-customer-usage.md)—alert-linked handbooks in ops; retry guidance in user.

---

## 5. Goal ↔ chapter index

| Goal | Required chapters |
|---|---|
| High availability | 00, 03, 09, 12, 15, 16, 27, 32 |
| High concurrency | 00 §5, 02, 05, architecture §5–§6, 08, 30 |
| Strong data consistency | 00 §6, 06, 10, 11, 19, 20, 23 |
| User-transparent | 14, 15, 08, 21, 23, 33, user/, 32 (ops contrast); flow §18 in [13](./13-flows-and-diagrams.md) |
| **All flows/diagrams** | [13-flows-and-diagrams.md](./13-flows-and-diagrams.md) (catalog + §19 cross-doc index) |
| **Component role functions** | [35-component-roles.md](./35-component-roles.md) |

---

## 6. Architect self-check (when changing design)

```text
[ ] Does this change weaken any of the four goals? If yes, write the tradeoff and propagation chapters
[ ] Dual-primary / skip Fence for “more transparent”? → forbidden
[ ] Does scale-out imply moving historical message bodies? → forbidden
[ ] External wording beyond 00§6 / 23 / 33? → forbidden
[ ] Do faults still stop at L0–L2? Is L3 only disasters?
[ ] Dev 30 / test 31 / ops 32 / customer 33 have matching acceptance hooks?
```

---

## 7. Related docs

| Doc | Use |
|---|---|
| [00](./00-principles.md) | Hard constraints and checklists |
| [architecture.md](../architecture.md) | Overview and delivery scope |
| [29](./29-architecture-spec-catalog.md) | Problem → solution catalog |
| [30](./30-engineering-quality.md) | Implementation four qualities |
| [15](./15-availability-failover-window.md) / [16](./16-warm-standby.md) | Availability windows |
| [32](./32-operations.md) / [33](./33-customer-usage.md) | Ops feels it / user transparent |
