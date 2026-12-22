# open-message architecture design document

> Language: [中文](../../zh/develop/architecture.md) | **English**

Hub: [English docs](../README.md) · [中文](../../zh/README.md); organization: [language hub](../../README.md).  
Read L1 first ([design/00](./design/00-principles.md) / [34](./design/34-architecture-goals.md) / [37](./design/37-design-rationale.md)); details go to L3 chapters; this file stays summary and pointers.

## 1. Goals and delivery scope

### 1.1 Goals

Realize Pulsar-style **compute/storage separation**, and simultaneously deliver the four architecture contracts (authoritative detail [`design/34`](./design/34-architecture-goals.md)):

| Contract | Meaning (summary) |
|---|---|
| **High availability** | Single-point faults self-heal at L0–L2; planned Drain nearly transparent; crash windows auto-converge |
| **High concurrency** | Broker / Meta shard / Bookie / partitions scale out to raise parallelism; **do not move historical message bodies** |
| **Strong data consistency** | Receipts durable (Qa); Ownership linearized to at most one primary; Fence+Recover unique tail; dual-primary forks forbidden |
| **Fault/ops transparent to users** | Apps by default absorb changes and ownership switches via Proxy+SDK retry/idempotency; **transparent ≠ zero error frames ≠ fake exactly-once** |

And satisfy:

1. **Broker is stateless w.r.t. message data**: does not persist message bodies locally; failover / scale-out only migrate ownership.  
2. **Message metadata is stateful, external, and shardable**: ownership, ledger index, cursor in Metadata Store; **add shards to raise cross-key concurrency** (§5).  
3. **Primary store uses Pulsar/BookKeeper ledger model**: append-only Ledger + Ensemble/WriteQuorum/AckQuorum; object store as cold tier for **closed ledgers** (offload mandatory; see milestones).  
4. **All three faces online horizontal scale-out**: adding Broker / Metadata / Ledger (Bookie) nodes does not interrupt service; **do not treat moving historical message bodies as a scale-out prerequisite**.  
5. **Production ingress defaults via Proxy**: Client only connects to a unified entry; Proxy has no durable message state and forwards to the bundle owner (see [design/14-proxy.md](./design/14-proxy.md)).  
6. **Availability delivered in two phases**: phase one (graceful ownership switch, retry, idempotency, lease, ledger roll) + phase two **Warm Standby** ([15](./design/15-availability-failover-window.md) / [16](./design/16-warm-standby.md)); order is phase one first, then warm standby—**not cutting warm standby**.  
7. **Full routine consume dispatch**: multi-subscription pub-sub + Exclusive / Failover / Shared / Key_Shared ([18](./design/18-dispatch-modes.md)).  
8. **Full durability closed loop**: multi-replica write + **open-ledger AutoRecovery**; business **Metadata defaults to Oxia, and supports OpenKV** ([design/02 §9](./design/02-metadata.md)); ledger Meta does not enter Broker ([design/19](./design/19-open-ledger-integration.md)).

### 1.2 Delivery principles (decided)

- **Every capability already decided in `docs/zh/develop/design/*` must land**; there is no “designed but not doing / optional cut.”  
- Only **milestone phasing** is allowed (M0→M3…); “non-goals” may not cut chapter scope.  
- **User data plane must go through Proxy** (no direct Broker); **four subscription modes, AutoRecovery, Warm Standby, cold-tier offload** are all on the delivery list and will be implemented on plan.  
- Architecture constraints (still binding—not “don’t build features”): single partition single writer; message bodies do not land on Broker disk; primary write is not object store.

One line: **capabilities in design scope all get built; phasing is order, not scope reduction.**

**Architecture four goals (HA / concurrency / strong consistency / user-transparent)** → [`docs/zh/develop/design/34-architecture-goals.md`](./design/34-architecture-goals.md).  
**Component roles and functions (what each role does/does not)** → [`docs/zh/develop/design/35-component-roles.md`](./design/35-component-roles.md).  
**Six-role production-grade work bar** → [`docs/zh/develop/design/36-production-grade-bar.md`](./design/36-production-grade-bar.md).  
**Design rationale (mandatory for roles/flows/components/features)** → [`docs/zh/develop/design/37-design-rationale.md`](./design/37-design-rationale.md).  
**Detailed design (sound / fault self-heal / scalable)** in [`docs/zh/develop/design/`](./design/00-principles.md): each block has motive, model, happy path, fault matrix, scale-out, invariants, stages. The main doc keeps overview and summaries; **reviews treat `docs/zh/develop/design/*` chapters as authoritative.**

**End-to-end flows and design-diagram catalog** (Produce/Consume/Proxy/ownership switch/warm standby/scale/Orphan/Offload/dual Meta/user-transparent) → [`docs/zh/develop/design/13-flows-and-diagrams.md`](./design/13-flows-and-diagrams.md).  
**Proxy** → [`docs/zh/develop/design/14-proxy.md`](./design/14-proxy.md).  
**Why Broker death briefly errors, and how to mitigate** → [`docs/zh/develop/design/15-availability-failover-window.md`](./design/15-availability-failover-window.md).  
**Warm Standby hot failover** → [`docs/zh/develop/design/16-warm-standby.md`](./design/16-warm-standby.md).  
**Primary store vs BookKeeper differences** → [`docs/zh/develop/design/17-storage-vs-bookkeeper.md`](./design/17-storage-vs-bookkeeper.md); implementation repo **[open-ledger](../../../open-ledger/)** (Rust).  
**Duties (decided)**: ledger metadata / AR self-managed by open-ledger; Broker only business Meta → [`design/19`](./design/19-open-ledger-integration.md).  
**Integration contract** (ledgerId / ensemble / error codes) → [`design/20`](./design/20-broker-openledger-contract.md).  
**Wire protocol frame format** → [`design/21`](./design/21-wire-protocol.md).  
**Consume dispatch modes** (Exclusive / Failover / Shared / Key_Shared / multi-subscription pub-sub) → [`docs/zh/develop/design/18-dispatch-modes.md`](./design/18-dispatch-modes.md).  
**Test / ops gates** → [`design/31`](../../zh/test/31-test-strategy.md) · [`design/32`](./design/32-operations.md) · [`ops/`](./ops/README.md).  
**Ops specs (install / deploy / scale / drill / observe / recover)** → [`docs/zh/develop/design/32-operations.md`](./design/32-operations.md); handbooks [`docs/zh/usage/ops/`](./ops/README.md).  
**Customer usage** → [`docs/zh/develop/design/33-customer-usage.md`](./design/33-customer-usage.md); user docs [`docs/zh/usage/user/`](./user/README.md).  
**Local K8s test deploy (hostPath CSI)** → [`docs/zh/test/deploy/local-k8s.md`](./deploy/local-k8s.md).

### 1.3 Terminology (aligned with Pulsar)

| open-message / this doc | Pulsar / BookKeeper |
|---|---|
| Ledger | BookKeeper Ledger |
| Bookie / LedgerNode | Bookie |
| ManagedLedger | Managed Ledger (a topic’s logical log) |
| Ledger chain / LedgerIndex | ML-held list of ledger **ids** (per-ledger detail in open-ledger) |
| Ensemble / W / A | Ensemble size E, Write Quorum Qw, Ack Quorum Qa |
| LAC | LastAddConfirmed |
| Fence + Recovery | Ledger fencing & recovery |
| OffloadLocation | Cold-tier URI of a sealed ledger (lives in **open-ledger LedgerMeta**) |

Below, if “Segment” appears, it always means an alias for a **CLOSED Ledger** in hot/cold tiering context; the hot path uniformly says **Ledger**.

---

## 2. Overview

```mermaid
flowchart TB
  subgraph clients [Clients]
    P[Producer]
    C[Consumer]
  end

  subgraph compute [Compute_Stateless]
    B1[Broker]
    B2[Broker]
  end

  subgraph meta [Metadata_Stateful_Shardable]
    MS[MetadataStore]
  end

  subgraph storage [LedgerStore_Stateful]
    BK1[Bookie]
    BK2[Bookie]
  end

  P --> B1
  C --> B2
  B1 --> MS
  B2 --> MS
  B1 -->|append_read_ledger| BK1
  B1 --> BK2
  B2 --> BK1
  B2 --> BK2
```

| Face | State nature | Holds | Does not hold |
|---|---|---|---|
| **Broker** | Service state disposable | Hot cache, connections, permits, inflight | Message bodies, authoritative cursor, authoritative ledger list |
| **Metadata** | Stateful, shardable | ownership, ManagedLedger→ledger chain, cursor, node registry | Message payload |
| **LedgerStore (Bookie)** | Stateful, durable | Ledger entry bytes (journal + ledger storage) | Routing and tenant policy |

**Precise meaning of Broker “stateless”** (easy to misread—nail it here):

- Broker **has runtime state, mostly in memory** (soft state): connections, EntryCache, current OPEN ledger handles and LAC, unflushed cursor, held bundle epoch, Dispatcher queues, etc.  
- Broker **does not** have message-authority state that “must land on local disk and require file moves on migration”; authority is in **Metadata + Bookie**.  
- Therefore killing the process = memory state gone → new Owner **rebuilds** the memory view, **without moving ledger data**; it is not “the process is empty and any node is instantly equivalent.”

---

## 3. Primary-store choice

| Dimension | BK ledger primary store (**chosen primary write**) | Object store (**CLOSED cold-tier offload only; not primary write**) |
|---|---|---|
| Produce latency | Journal to disk; millisecond-class achievable | Higher object RTT |
| Ordering | Fits owner single-writer + single ledger writer | Tends toward leaderless |
| Metadata | Meta holds ledger chain; BK holds ledger metadata/fragments | Meta often must carry sequencer |
| Scale-out | Add bookies; **new ledgers** land on new nodes; history not moved | Another system |

Hot path: **forbid Produce writing object store directly**. Only **CLOSED** ledgers may offload; `OffloadLocation` hangs on **open-ledger LedgerMeta** (this repo’s Index **does not store** it).

---

## 4. Ledger design — aligned with Pulsar/BookKeeper

This is the storage-layer core. open-message’s durability unit is not a “Broker-local partition file,” but a **BookKeeper-semantic Ledger**.

### 4.1 What a ledger is

A Ledger is:

- An **append-only** ordered entry sequence  
- **Single-writer / multi-reader (SWMR)**  
- Written replicated to a set of Bookies (ensemble)  
- After close/seal **immutable**, read-only or whole-ledger delete  
- After faults, **fencing + recovery** converges a unique tail, then a new writer opens a **new** ledger to continue  

A topic’s logical log = **ManagedLedger** = a time-rolling **Ledger chain** (not one unbounded file).

```mermaid
flowchart LR
  subgraph ml [ManagedLedger_topic]
    L1[Ledger_1_CLOSED]
    L2[Ledger_2_CLOSED]
    L3[Ledger_3_OPEN]
  end
  L1 --> L2 --> L3
  MLMeta[LedgerIndex_in_Metadata] -.indexes.-> ml
  L3 -->|append| Bookies[Bookie_ensemble]
```

### 4.2 Ledger metadata (must persist)

Each Ledger’s metadata is **self-managed by open-ledger** (Broker does not write); shape aligns with BK:

| Field | Meaning |
|---|---|
| `ledgerId` | Cluster-unique ID |
| `E` | Ensemble size: candidate bookie count for the ledger |
| `Qw` | Write Quorum: bookies that actually receive each entry |
| `Qa` | Ack Quorum: replicas that must durable-ack before confirm; constraint `E ≥ Qw ≥ Qa` |
| `state` | `OPEN` / `IN_RECOVERY` / `CLOSED` |
| `lastEntryId` | Final entry after `CLOSED`; unset while open |
| `fragments[]` | Each fragment: `firstEntryId` + ensemble (bookie list) at that time |
| `OffloadLocation?` | Cold-tier object location (CLOSED only; empty in early phase) |

**Fragment**: when ensemble changes (a bookie write fails and is replaced), append a new fragment; **do not rewrite historical fragments**. One ledger may have multiple ensemble segments, but each entry belongs to exactly one fragment.

### 4.3 Ensemble / Write Quorum / Ack Quorum

For entry `i`, Write Quorum takes `Qw` consecutive bookies starting at index `i % E` on the current fragment ensemble (round-robin striping).

- Writer sends the **full** entry **in parallel** to these `Qw` bookies (not striping split, not primary-backup serial dual-write)  
- After any `Qa` durable acks, and all smaller entryIds confirmed → confirm upward and advance **LAC (LastAddConfirmed)**  
- Durability: tolerate `Qa - 1` bookie failures without losing **confirmed** data  

| Config intuition | Meaning |
|---|---|
| `Qa = 1` | Single-replica confirm returns; high throughput, higher disk-loss risk |
| `Qa ≥ 2` | At least dual-replica confirm, stabler |
| `E == Qw` | No striping; sticky read possible |
| `E > Qw` | Entries rotate across ensemble; spreads I/O |

Early embedded impl may use `E=Qw=Qa=1`, but **API and metadata must carry E/Qw/Qa** to avoid breaking the interface later.

### 4.4 Entry content and LAC

Entries written to bookies at least contain:

- `ledgerId`, `entryId`  
- `lastAddConfirmed` (max entryId already confirmed to clients when writing this entry)  
- `payload` (message bytes; may include batch)  

Rules:

- Safe readable range for readers: `entryId ≤ LAC`  
- Data after LAC may exist on only some bookies; **must not treat as committed before recovery**  

External `MessageID` = `(ledgerId, entryId[, batchIndex])`.

### 4.5 Ledger lifecycle

```mermaid
stateDiagram-v2
  [*] --> OPEN: Create
  OPEN --> OPEN: Append
  OPEN --> IN_RECOVERY: Writer_crash_or_fencing
  OPEN --> CLOSED: Writer_Close_Seal
  IN_RECOVERY --> CLOSED: Recovery_CAS_lastEntry
  CLOSED --> [*]: Delete_when_cursors_past
```

| Stage | Behavior |
|---|---|
| **Create** | **open-ledger Client** issues id + picks ensemble, writes OL LedgerMeta=`OPEN`; ML then Cas **LedgerIndex** to hang chain tail |
| **Append** | Sole writer appends via Client; parallel Qw, wait Qa; update in-memory LAC |
| **Close/Seal (normal)** | Client Close → OL LedgerMeta `CLOSED`+lastEntryId; then read-only |
| **Fence + Recovery (fault)** | Client Fence/Recover → OL Meta pins tail; see next section |
| **Delete** | After cursors past and retention allows: owner unlinks Index then Client.Delete (OL); see [41](./design/41-trim.md) |

**Why roll multiple ledgers**:  
1) After faults the old ledger can only close; must open a new one to continue;  
2) Size/time rolls ease delete and offload;  
3) Whole-ledger delete is simpler than punching holes in a giant file.

### 4.6 Fencing and Recovery (aligned with BK protocol)

On Owner switch or writer crash, the new writer **must not** append to the old OPEN ledger directly; it must:

All steps executed by **open-ledger Client** against **OL LedgerMeta + Bookie** (Broker does not CAS ledger Meta directly):

1. OL Meta CAS → `IN_RECOVERY`  
2. **Fence** bookies; after covering `(Qw-Qa)+1`, old writer cannot gather Qa → `LedgerFenced` (treat as timeout)  
3. **Recovery** read-repair tail to Qw  
4. OL Meta CAS → `CLOSED` + `lastEntryId`  
5. Client.**Create** new ledger; ManagedLedger **Cas LedgerIndex** hangs new id then continues writing  

This guarantees: readers see the same ledger tail; single-writer failure does not fork the log.

### 4.7 Inside Bookie: Journal and ledger storage

Aligned with BookKeeper bookie disk layout (embedded may simplify; semantics kept):

| Region | Role |
|---|---|
| **Journal** | Write-path WAL; entry enters journal to disk before ack; low-latency disk |
| **Ledger storage** | Long-term entry data; may be separate from journal to avoid catch-up reads dragging write tails |

Bookie has **no topic concept**: only `ledgerId + entryId`. Topic/subscription/ownership all live in Broker + Metadata.

### 4.8 How ManagedLedger uses ledgers

ManagedLedger (orchestrated in Broker; authoritative index in Metadata):

1. Open topic → read `LedgerIndex` (ledger chain)  
2. If chain tail is `OPEN` and this node is new owner → Recover to close first, then open new ledger  
3. Produce → write current `OPEN` ledger; full/timer/switch → Close current + Create next, **CAS update chain**  
4. Read → locate ledger by MessageID, then `LedgerStore.Read`  
5. Trim → prefix `CLOSED` ledgers past all cursors may Delete  

Cursor persists in Metadata (or a separate cursor ledger; early CursorStore OK); **do not keep consume position only in Broker memory**.

### 4.9 Relation to cold tier

- Only **CLOSED** ledgers may offload (immutable)  
- After offload, update **open-ledger** `LedgerMeta.OffloadLocation`, then lazily delete bookie local copies  
- Read path: open-ledger / Client sees OffloadLocation then fetches; M3 implements upload  

---

## 5. Metadata component design (shardable · high concurrency)

Metadata is the **stateful** face and the face most prone to becoming a global bottleneck. Design goals:

1. **Correctness**: CAS semantics for ownership / ledger chain / cursor do not lose or dual-primary.  
2. **Scale raises concurrency**: after adding metadata nodes, **read/write parallelism on unrelated keys rises roughly linearly**.  
3. **Short hot path**: Lookup (find owner) must not depend on whole-cluster consensus or full-table scan.

Anti-pattern (explicitly forbidden): stuffing all metadata into a “fixed small quorum, globally serial” single coordination cluster as the end state (classic ZK single-ensemble carrying tens of millions of keys). Interface and sharding shape follow **horizontally scalable sharded KV + per-key conditional update** (spirit aligned with Oxia / sharded Meta, not ZK directory trees).

### 5.1 Logical subsystems and partition keys

All APIs **must carry a partition key**; routing depends only on the key—forbid “list then find.”

| Subsystem | Stores | Partition Key | Concurrency character |
|---|---|---|---|
| **OwnershipStore** | topic/bundle → `{brokerID, epoch, leaseExpire}` | `bundleID` (early may = topic) | Lookup reads extremely hot; Acquire/Unload writes fewer but need strong consistency |
| **LedgerIndex** | topic → ordered `ledgerId[]` + `openLedgerId` (**id chain only**) | `topic` | Cas on roll; ledger detail not here |
| **CursorStore** | `(topic, sub) → position(ledgerId, entryId)` | `topic` (secondary `sub`) | Batched flush; higher after Shared individual |
| **NodeStore** | **Broker only** registration, addresses | Global small table | Bookie registration in **open-ledger** |
| **SchemaStore** (placeholder) | schema version | `topic` | Cold |

Per-ledger **LedgerMeta / AutoRecovery / bookie registry** → **open-ledger Metadata** (Broker does not write). See [design/19](./design/19-open-ledger-integration.md).

**Ledger data (payload) does not enter Metadata**—only LedgerStore. Metadata is only the **index** side of index/data split.

```mermaid
flowchart TB
  subgraph brokers [Brokers]
    B[Broker]
  end
  subgraph metaCluster [MetadataCluster]
    R[Router_by_key_hash]
    S0[Shard_0]
    S1[Shard_1]
    S2[Shard_N]
  end
  B -->|"GetOwner(topic)"| R
  B -->|"CasLedgerChain(topic)"| R
  B -->|"AckCursor(topic,sub)"| R
  R --> S0
  R --> S1
  R --> S2
```

### 5.2 Sharding and routing

- **Hash ring / fixed hash slots**: `shard = hash(partitionKey) % numShards` (or consistent hashing + virtual nodes).  
- **Online split**: on hotspot or capacity, a shard’s key range / slot set splits to a new node; during migrate allow:  
  - **Dual read**: new-then-old or old-then-new, version stamp wins;  
  - **Extremely short write block**: only migrating keys return `ErrRetry` / `ErrShardMoving`; Broker/Client retry.  
- **Forbidden**: stop the whole Metadata cluster during migrate; forbid full export/import downtime windows for scale-out.

Scale-out vs concurrency:

| Action | Effect on concurrency |
|---|---|
| Increase shard count (add nodes and split) | Cross-key CAS/Get **parallelism ↑** (more lock/raft groups) |
| Only add followers to one shard | **Read** concurrency ↑; writes still limited by that raft-group leader |
| Add machines sharing one primary without more shards | **Almost no write-concurrency gain** (still single-leader serial) |

Therefore: **to support higher concurrency, the main scale-out path is adding shards (scale-out shards), not stacking followers on one shard.**

### 5.3 Consistency and concurrency model inside a shard

Each shard is an independent consistency domain (recommend one replicated state machine / Raft-like per shard; embedded may simulate with mutexes):

| Capability | Convention |
|---|---|
| **Per-key CAS** | `Cas(key, expectVersion, newValue) → (ok, current)`; Ownership / LedgerIndex / Cursor all versioned |
| **Same-key serial** | Writes on the same partition key are linearized (single owner; ledger chain does not fork) |
| **Cross-key parallel** | Different keys in a shard may run in parallel (multi raft groups better; single group may batch commit but semantics remain per-key) |
| **Reads** | Strong reads via leader; `GetOwner` may use **in-lease local cache** (below) to cut Meta QPS |

No cross-topic distributed transactions (early). Operations needing atomicity narrow to **single key** (one ownership, one ledger chain, one cursor).

### 5.4 Hot path: Lookup and write-amplification control

Hitting Metadata on every Produce/Consume will explode Meta first. Conventions:

1. **Broker-side Owner cache**: `topic → (brokerID, epoch, expireAt)`, TTL / lease heartbeat refresh.  
2. Lookup hits OwnershipStore only on cache miss, redirect, or produce receiving `NotOwner/Fenced`.  
3. **LedgerIndex cached in owner Broker memory**: authority still in Meta; after successful CAS on roll, update local view.  
4. Cursor: **batched flush (decided)**—forbid default sync Meta write per ack; persist each subscription at most once per 1000ms by default, or force-flush before Unload (see [design/02 §7](./design/02-metadata.md)).  
5. **Read/write split**: Ownership Get may be served by followers (slightly stale OK); Acquire must be leader; clients tolerate brief stale reads + redirect (M3+ tracks with Standby).

Concurrency budget intuition (design constraint, not impl numbers):

- Meta write QPS ≈ `O(ledger-roll frequency + ownership changes + cursor flush frequency)`, **should not** ≈ `O(message QPS)`.  
- Meta read QPS ≈ `O(lookup misses + recover/admin)`, pressed far below message QPS via cache.

### 5.5 Operation semantics per subsystem

#### OwnershipStore

```text
GetOwner(key) -> (brokerID, epoch, version)
TryAcquire(key, brokerID, lease) -> CAS: succeed if free or lease expired or same-broker renew; epoch++
Unload(key, brokerID, epoch) -> CAS: only current-epoch holder may release
```

- **fencing token** = `epoch`: Broker carries it when writing ledgers/serving; expired epoch rejected.  
- Lease expires without renew → others may Acquire (supports crash failover).  
- Concurrency: Acquire on different bundles land on different shards → parallel; same bundle serial CAS → prevent dual primary.

#### LedgerIndex

```text
GetChain(topic) -> (ledgers[], version)
CasAppendLedger(topic, expectVer, newLedgerId) -> append at chain tail (after open-ledger Create succeeded)
```

- **Ledger roll**: first open-ledger Close/Recover + Create, then **one Cas LedgerIndex** hangs new id (see [design/02 §3.1](./design/02-metadata.md), [design/19](./design/19-open-ledger-integration.md)).  
- Index **only stores ledgerId**; ensemble/state authority in open-ledger. Create succeeds but Index Cas fails → orphan, GC’d by open-ledger.

#### CursorStore

```text
Get(topic, sub) -> CursorValue, version
CasAdvance(topic, sub, expectVer, newValue) ->
  Exclusive/Failover: markDelete only advances (cumulative)
  Shared/Key_Shared: atomically write {markDelete, individualAcks};
                     markDelete must not skip holes still in individualAcks (see design/04, 18)
```

- Shard on `topic`; multiple subs of same topic share shard, easing later “delete prefix ledgers by topic” scanning same-shard cursors (still forbid cluster-wide scan).  
- Unload must flush full CursorValue.  
- Higher concurrency: cursor flush decoupled from message path (async); crash window accepted as at-least-once.

#### NodeStore

- **Broker only** registration, heartbeat; few changes. Bookie registration in **open-ledger**.  
- May be strongly consistent single shard; GetAll for admin plane only, not produce hot path.

### 5.6 Scale-out runbook (design layer)

```mermaid
sequenceDiagram
  participant Ops
  participant Meta
  participant ShardA
  participant ShardB
  Ops->>Meta: AddNode_and_Split(ShardA)
  Meta->>ShardB: CreateEmptyShard
  Meta->>ShardA: Quiesce_key_range
  ShardA-->>Meta: RangeFence
  Meta->>ShardB: Copy_key_range
  Meta->>Meta: Publish_new_routing_table
  Meta->>ShardA: Drop_migrated_keys
  Note over Meta: In-flight Cas get ErrRetry then re-route
```

Acceptance intuition:

- During Split, Get/Cas latency and success rate for **unmigrated keys** do not worsen materially.  
- Migrating keys briefly `ErrRetry`; Broker retries succeed.  
- After Split, Cas throughput on **uniform random keys** rises roughly with shard count (proves scale-out raises concurrency).

### 5.7 Boundary with the ledger face

| Data | Location |
|---|---|
| entry payload, journal | open-ledger Bookie |
| Per-ledger state, ensemble, OffloadLocation | **open-ledger** LedgerMeta |
| topic→ledger **id chain** | open-message LedgerIndex |
| Hot LAC | Owner Broker memory; pinned-tail write into open-ledger Meta |
| cursor | open-message CursorStore |

Broker **must not** maintain authoritative Ownership / LedgerIndex / Cursor on local disk; **must not** write open-ledger LedgerMeta keys.

### 5.8 Early phase and evolution

| Stage | Metadata shape | Still must obey |
|---|---|---|
| Unit test | In-process map + per-key version | All APIs carry partition key; no full-table Lookup |
| **Default (decided)** | **Apache Oxia** + this-repo adapter | Cas; add shards to raise cross-key concurrency; Lookup cache |
| **Optional (decided)** | **OpenKV** + same adapter | `METADATA_BACKEND=openkv`; PutCAS ↔ Cas |
| Not doing | ZK single ensemble as end-state capacity plan | — |

---

## 6. Three-face online scale-out

“Unbounded” means: throughput/capacity scale roughly horizontally with nodes; **no step that must move historical message bodies**; Metadata expands by §5 sharding.

### 6.1 Broker

- New broker registers → Unload some ownership → new node Acquire  
- **Only migrate ownership + memory**; ledger data stays  
- When parallelism insufficient, first add logical partitions/bundles (metadata ops)

### 6.2 LedgerStore / Bookie

- New bookie joins ensemble **candidate pool**  
- **Default: do not move historical ledgers**; **newly Created ledgers** may pick the new bookie  
- Writes to a single OPEN ledger still limited by its ensemble members’ capacity → rely on **Close + new ledger** to scatter subsequent writes  
- After multi-bookie loss, do not place new ledgers on the survivors: Create must meet the writable floor in [07 §4.1](./design/07-multitenancy.md); OPEN ledgers that still meet Qa keep writing  
- Replica repair (AutoRecovery) is not a scale-out prerequisite, but is a **durability closed-loop must (M3)**; M1 may start with `E=Qw=Qa=1`, true quorum from M2

### 6.3 Metadata

See **§5**. Points: add shards to raise cross-key concurrency; followers mainly raise reads; Lookup/cursor must not fill Meta at message-QPS scale.

### 6.4 Scale-out invariants

1. At most one write owner per topic at any time; at most one writer per OPEN ledger  
2. Expanding brokers recover from CursorStore + LedgerIndex; positions not lost  
3. CLOSED ledgers remain readable if ensemble unchanged  
4. During Meta shard migrate, Lookup/Cas are retryable  
5. **Forbid** treating “move historical ledger data” as a required scale-out path  

---

## 7. Component responsibility detail

**Authoritative role handbook (function / do·don’t / authoritative state / collaboration per role)** → [`design/35-component-roles.md`](./design/35-component-roles.md).  
Below is summary; on conflict with 35, 35 + related chapter invariants win.

```mermaid
flowchart TB
  Client[Client_SDK]
  Proxy[Proxy]
  Lookup[LookupService]
  BrokerAPI[BrokerAPI]
  Owner[OwnershipService]
  TopicMgr[TopicManager]
  ML[ManagedLedger]
  Disp[Dispatcher]
  CursorSvc[CursorService]
  MetaOwn[OwnershipStore]
  MetaLed[LedgerIndex]
  MetaCur[CursorStore]
  LedStore[open_ledger_Client]
  EntryCache[EntryCache]

  Client --> Proxy
  Proxy --> Lookup
  Lookup --> MetaOwn
  Proxy --> BrokerAPI
  BrokerAPI --> Owner
  Owner --> MetaOwn
  BrokerAPI --> TopicMgr
  TopicMgr --> ML
  TopicMgr --> Disp
  TopicMgr --> CursorSvc
  ML --> MetaLed
  ML --> LedStore
  ML --> EntryCache
  Disp --> EntryCache
  Disp --> LedStore
  CursorSvc --> MetaCur
```

| Component | Does | Does not | Authoritative state |
|---|---|---|---|
| **Client SDK** | Lookup, Produce, Subscribe, Ack, default retryable | Ops the cluster; depend on internal Meta keys | None |
| **Proxy** | Unified entry, forward, Lookup cache | Assign order, durable messages | None |
| **LookupService** | Find owner / redirect | Bypass CAS to “assign” ownership | Reads OwnershipStore |
| **BrokerAPI** | Validate owner, decode frames | Authoritative store of messages/cursor | Soft state |
| **OwnershipService** | Acquire / Unload / Promote / epoch | Move ledgers, change cursor | OwnershipStore |
| **TopicManager** | Lazy-load ML/Dispatcher; unload | Storage replication | Memory runtime |
| **ManagedLedger** | Assign order, roll ledgers; call OL Client; Cas LedgerIndex | Write LedgerMeta, run AR | Chain in OM; entry+LedgerMeta in OL |
| **open-ledger Client** | Create/Append/Fence/Recover/Close/Read | Self-manage business Ownership/Cursor | Writes OL Meta via it |
| **LedgerIndex** | topic→ledger **id** chain CAS | Store payload / ensemble / OffloadLocation | OM Metadata |
| **CursorService** | Subscribe, ack, recover, flush | Message bodies; Standby overwrite authority | CursorStore |
| **Dispatcher** | Four-mode dispatch ([18](./design/18-dispatch-modes.md)) | Persist | Memory |
| **EntryCache** | Tailing acceleration | Act as authority | Disposable |
| **Owner / Standby** | Single write / warm-standby warm-up | Dual-primary successful write; skip Fence | See [35](./design/35-component-roles.md) §2 |
| **Bookie / AR** | Store bytes / repair replicas | Interpret topic; write OM Meta | OL |
| **MetadataStore** | Sharded KV; Oxia/OpenKV; cross-key Cas | Store messages; full-table Lookup | Oxia or OpenKV |
| **Admin / LoadManager** | Unload, policy, semi-auto migrate; **Admin HTTP hosted only on the Broker process** | Fake migrate bypassing CAS; move historical message bodies; standalone Admin service | See 25 / 05 / 35 §6 |

Outside product boundary / later chapters: Functions, IO, SQL, cross-topic transactions, Geo.  
The following are **phased delivery (not cut items)**: LoadManager **semi-auto (M2 exit)** / auto split (M3), open-ledger AutoRecovery integration acceptance, Tiered offload, dual-Meta reconcile ([design/27](./design/27-dual-meta-ops.md)).  
**Proxy: sole user entry, mandatory; includes partition routing** ([14-proxy.md](./design/14-proxy.md)).

---

## 8. State classification

### 8.1 Must persist

**open-message Metadata:**

- topic/bundle → owner + epoch  
- topic → **LedgerIndex** (only `ledgerIds[]` + `openLedgerId`)  
- topic+subscription → cursor  
- broker registration  

**open-ledger Metadata (Broker does not write):**

- Per-ledger LedgerMeta (incl. E/Qw/Qa, state, fragments, lastEntryId, **OffloadLocation**)  
- bookie registration / AR queue  

### 8.2 Broker soft state (disposable)

- EntryCache, connections, permits, inflight, current OPEN ledger handles and in-memory LAC (recovery wins)  
- Local caches of Owner / LedgerIndex (Metadata CAS version wins)

---

## 9. Key paths

### 9.1 Produce

1. Lookup → owner (prefer local owner cache; miss then hit OwnershipStore)  
2. Owner / ManagedLedger assign `entryId` on current OPEN ledger  
3. `LedgerStore.Append`: parallel write Qw, wait Qa, advance LAC  
4. Return `MessageID=(ledgerId, entryId)`  
5. Roll: pre-create the successor while the current ledger stays writable; when due, `CasLedgerIndex` attaches it and writes switch immediately; the old ledger auto-Closes after drain; new ledger may include new bookies  

### 9.2 Consume / Ack

1. Read `(ledgerId, entryId)` after cursor (cache first)  
2. Cumulative Ack → advance in memory then **batched flush** CursorStore (forbid sync Meta per ack)  
3. Unload: only change Ownership; new owner Recovery + pull cursor  

### 9.3 Failover (incl. ledger recovery)

1. Old owner crash or Unload  
2. New broker Acquire (higher epoch)  
3. For chain-tail OPEN ledger: `IN_RECOVERY` → Fence → Recovery → `CLOSED`  
4. Create new OPEN ledger; continue Produce  
5. Continue Consume from cursor; client retries Lookup  

---

## 10. open-ledger Client API shape (Broker view)

Authoritative detail: [design/20](./design/20-broker-openledger-contract.md). Broker **does not** self-pick ensemble, **does not** self-assign ledgerId.

```text
Create(E, Qw, Qa, placementHints?) -> ledgerId   // Client issues id + picks ensemble, writes OL LedgerMeta
Append(ledgerId, entryId, lac, payload) error    // ErrFenced / ErrSealed / Timeout
Fence(ledgerId) error
Recover(ledgerId) -> lastEntryId                 // pin tail CLOSED (OL Meta)
Close(ledgerId, lastEntryId) error
Read(ledgerId, fromEntryId, max) -> []Entry
Delete(ledgerId) error
```

M1 may use `E=Qw=Qa=1`; Fence/Recover interfaces retained.

---

## 11. Repo layout

**This repo open-message (control / compute plane)**:

```
docs/zh/develop/architecture.md          # this document
bins/broker/                  # Broker process entry (Rust)
crates/om-broker/             # Lookup, Ownership, ManagedLedger, Dispatcher, Admin, Drain
crates/om-metadata/           # Ownership, LedgerIndex, Cursor, Broker Node (no LedgerMeta)
crates/om-ol/                 # open-ledger **Client** adapter
crates/om-wire/               # OM binary frames
crates/om-proxy/              # Proxy
```

**Primary-store independent repo**: [open-ledger](../../../open-ledger/) — Bookie, **self-managed LedgerMeta**, `openledgerd`, **AutoRecovery**. See [design/17](./design/17-storage-vs-bookkeeper.md), [design/19](./design/19-open-ledger-integration.md).

Hot path forbids Broker-local message WAL and Produce→S3.

---

## 12. Acceptance criteria

- This document is the sole authority for implementation boundaries; **storage layer follows the Ledger model**; **metadata follows the §5 sharded high-concurrency model**  
- Interfaces: Broker → Metadata + LedgerStore; Meta APIs **all carry shard keys**; no full-table Lookup  
- Ledger metadata includes E/Qw/Qa, state, fragments shape; MessageID=`(ledgerId, entryId)`  
- Meta scale-out: after adding shards, cross-key Cas throughput can rise; migrating keys only brief ErrRetry  
- Tests: owner switch triggers ledger recovery/close then new ledger; restore write and cursor **without copying message files**  
- Tests/docs: after adding bookies, **new ledgers** may land on new nodes; adding brokers only migrates ownership  
- Hot-path constraint: Metadata write QPS not same order as message QPS (owner cache + cursor batched flush)  
- §13–§19 consistent with `docs/zh/develop/design/*` conclusions; each chapter has fault matrix and scale-out notes  
- Code stays skeleton-level; do not balloon into full Pulsar/BK (no code before architecture freezes)  
- Any component review must pass the [design/00-principles](./design/00-principles.md) self-heal/scale-out checklist

---

## 13. Business-metadata reinforcement: LedgerIndex, CAS, leases

§5 general rules. Per-ledger **LedgerMeta is not in this chapter** (open-ledger self-manages; see [design/19](./design/19-open-ledger-integration.md)).

### 13.1 LedgerIndex (this repo) vs LedgerMeta (open-ledger)

| | LedgerIndex (open-message) | LedgerMeta (open-ledger) |
|---|---|---|
| Key | `topic` | `ledgerId` |
| Value | `ledgerIds[]` + `openLedgerId` + `chainVersion` | E/Qw/Qa, state, fragments, lastEntryId… |
| Who writes | ManagedLedger Cas | open-ledger Client |

**Roll (decided)**:

0. Pre-create successor (Index still points at the old ledger)  
1. **One** `CasLedgerIndex` attaches the already-created successor; writes switch immediately  
2. Close/Recover the old ledger after in-flight drains  

Step 2 fails: new ledger orphan → open-ledger GC.

### 13.2 CAS conventions (business Meta)

- `Cas(key, expect, new)`; no cross-key transactions.  
- Ownership / LedgerIndex / Cursor all versioned.

### 13.3 Ownership lease

```text
record = { brokerID, epoch, leaseExpireAt, version }
```

- Renew / expire steal / Lookup cache TTL ≤ remaining lease: as before.

---

## 14. Bookie replication and AutoRecovery

**Decided: implemented by open-ledger** (Auditor + Worker + its Metadata). Broker **does not implement**. Summary: [design/03](./design/03-autorecovery.md), open-ledger `docs/design.md` §9.

### 14.1 Write-path replication

- Client parallel-writes `Qw`, waits `Qa`; ensemble change updates LedgerMeta via **open-ledger Client**.

### 14.2 Under-replication repair

Goal: under-replicated → restore to `Qw`; params like `lostBookieRecoveryDelay` configured in open-ledger.

### 14.3 Stages (impl in open-ledger; this repo integration acceptance)

| Stage | Scope |
|---|---|
| M1 | `E=Qw=Qa=1`; Broker only calls Client |
| M2 | `Qa≥2` write replication |
| M3 | open-ledger Auditor + Worker; this repo runs O9 drills |

**Scale-out still does not depend on** moving historical ledgers; AR only repairs insufficient replicas.

---

## 15. Subscriptions, Cursor, and dispatch

Chapters: **Cursor** → [04](./design/04-cursor-subscription.md); **dispatch modes** → [18](./design/18-dispatch-modes.md).

### 15.1 Routine dispatch modes (decided first-class)

| Mode | Semantics | Typical use |
|---|---|---|
| **Multi Subscription** | Independent cursors per group; full same log | Pub-sub / broadcast multi business groups |
| **Exclusive** | Single Consumer; partition globally ordered | Single-active pipeline |
| **Failover** | Multi Consumer primary/backup; only active receives | Ordered + consumer-side HA |
| **Shared** | Multi Consumer compete; round-robin + individual ack | Point-to-point queue |
| **Key_Shared** | hash(key) sticky; same key ordered | Parallel by user/order |

Impl phasing: M1 Exclusive → M2 Failover → M3 Shared + Key_Shared; **all four modes on the delivery list**; Dispatcher reserves four modes from M1.

### 15.2 Cursor and Ack evolution

| Stage | Subscription type | Ack |
|---|---|---|
| M1 | **Exclusive** | **Cumulative only** |
| M2 | Failover | Cumulative |
| M3 | Shared / Key_Shared | **Individual ack** (bitmap/holes) |

Data model **already reserves individual**:

```text
Cursor = {
  topic, subscription,
  markDelete: (ledgerId, entryID),
  individualAcks: sparse bitmap or range-set,  // always empty in M1
  version
}
```

- M1: only advance `markDelete`.  
- M3: individual writes hole set; contiguous prefix merges into `markDelete`; split store by user ledger (PIP-81).

### 15.3 Semantics summary

- New subscriptions default **latest**; configurable earliest.  
- Delete ledger: after **all** topic cursors past and retention allows; owner schedule in [41](./design/41-trim.md).  
- Nack / ackTimeout / client-side DLQ (off by default): M2+.  
- Cursor flush decoupled from message QPS; crash window at-least-once.  
- Ownership switch: rebuild Dispatcher; unacked redeliver.

---

## 16. Lookup and routing: Bundle / Partition

### 16.1 Naming and hierarchy

```text
persistent://{tenant}/{namespace}/{topic}
partitioned: persistent://{tenant}/{namespace}/{topic}-partition-{i}
```

- **Tenant / Namespace**: multi-tenant and policy boundary (§18).  
- **Topic**: logical name; physical MLs are `{topic}-partition-{i}` (default N=1).  
- **Partitioned topic**: N independent partitions, **each with its own ML / ledger chain / ownership** (same as Pulsar).

### 16.2 Bundle (scheduling unit)

- Namespace 32-bit hash space divided into multiple **bundles** (half-open intervals).  
- **v2 (default)**: `bundle = (hash(logical topic name) + partition index) mod N`, so sibling partitions of one logical topic stride across bundles/brokers. Legacy **v1** hashes the physical full name (partition suffixes can collapse). See [05](./design/05-routing-bundle.md).
- **Ownership key = bundleID** (not a single topic): one Unload migrates all loaded topics in the interval.  
- Bundle count limits “how many brokers one namespace can spread across”; too few → hotspots; too many → ownership metadata bloat.

### 16.3 Lookup flow

```mermaid
sequenceDiagram
  participant C as Client
  participant Any as AnyBroker
  participant Meta as OwnershipStore
  participant Own as OwnerBroker
  C->>Any: Lookup(topic)
  Any->>Meta: GetOwner(bundleOf(topic))
  alt no_owner
    Any->>Meta: TryAcquire(bundle)
  end
  Any-->>C: brokerAddr_or_redirect
  C->>Own: Produce_or_Subscribe
```

- Non-owner Broker: return redirect (address + epoch); **production via Proxy has Proxy forward to owner**; Client does not perceive Broker addresses.  
- Partitioned produce: Client picks partition by key/round-robin, then Lookup that partition topic.

### 16.4 Relation to scale-out

- Add broker: Unload some bundles → new node Acquire (ledgers not moved).  
- Bundle too coarse / dense: M2 **semi-auto LoadManager** Unload; M3 **auto split** (metadata changes intervals; ledgers not moved).

---

## 17. Consistency and Fencing timing (state machines)

### 17.1 Roles and epoch

- `bundleEpoch`: Ownership increments on each successful Acquire.  
- `ledgerWriterEpoch`: may equal bundleEpoch, or ledger-level fence generation; Append carries it; Bookie rejects old generation (M2; M1 simulates with in-process fence flag).

### 17.2 Ownership state machine

```mermaid
stateDiagram-v2
  [*] --> Unowned
  Unowned --> Owned: TryAcquire_CAS
  Owned --> Owned: RenewLease
  Owned --> Unowned: Unload_CAS
  Owned --> Unowned: LeaseExpired
  Unowned --> Owned: OtherBroker_TryAcquire
```

Invariant: at most one `(brokerID, epoch)` valid for a bundle at any time.

### 17.3 Topic write-path fencing timing (Owner switch)

```mermaid
sequenceDiagram
  participant Old as OldOwner
  participant Meta as OM_Metadata
  participant New as NewOwner
  participant OL as open_ledger_Client
  Note over Old: crash_or_Unload
  New->>Meta: TryAcquire(bundle) epoch=e2
  Meta-->>New: OK
  New->>Meta: GetChain(topic)
  New->>OL: Fence then Recover(openLedger)
  Note over OL: LedgerMeta CLOSED in open-ledger
  New->>OL: Create(newLedger)
  New->>Meta: Cas LedgerIndex append newId
  New-->>New: serve_Produce_with_epoch_e2
  Old->>OL: Append
  OL-->>Old: ErrFenced
```

- If old owner not dead: after lease stolen or Unload, local must stop writing; late Append must fail due to fence/epoch.  
- Client receiving `NotOwner` / `Fenced` → re-Lookup → hit new owner; **treat as timeout**; same-Owner dedup M2, exact-once across ownership switch M3 ([design/23](./design/23-producer-idempotency.md)).

### 17.4 Ledger state machine (consistent with §4.5; write-path constraints)

| State | Allowed |
|---|---|
| OPEN | Sole writer Append; Close; Fence→IN_RECOVERY |
| IN_RECOVERY | Only Recover write-repair; forbid ordinary Append |
| CLOSED | Read-only; may Offload/Delete |

### 17.5 Read consistency

- Prefix visible to Client: `entryId ≤ LAC` (and belonging ledger visible to readers).  
- Before Recovery completes, new owner does not expose unconverged tail to Client.  
- Cursor must not advance past max position visible to the subscription.

---

## 18. Multi-tenancy / quotas / isolation

### 18.1 Hierarchy

```text
Tenant → Namespace → Topic / Bundle
```

| Level | Controls |
|---|---|
| **Tenant** | Allowed clusters, admins, coarse resource quotas |
| **Namespace** | retention, backlog quota, persistency(E/Qw/Qa), replication (reserved), dispatch/publish rate, auth, isolation binding |
| **Topic** | partition count etc.; policies inherit namespace by default |

### 18.2 Quota and backpressure policy (Namespace)

| Mechanism | Role | Over-quota behavior (configurable) |
|---|---|---|
| **Backlog quota** | Cap unacked backlog size/time | `producer_request_hold` / `producer_exception` / `consumer_backlog_eviction` |
| **Retention** | Keep confirmed messages | Expired ledgers may delete |
| **TTL** | Message lifetime | On expiry treat as confirmable (careful with long delay) |
| **Publish / Dispatch rate** | Rate limit | Reject or delay |

### 18.3 Isolation

| Level | Meaning |
|---|---|
| **Broker isolation** | Namespace → broker group; topics Acquire only on these brokers |
| **Bookie affinity** | Namespace → bookie group; new ledger ensembles only from the group |

Isolation is a means for scale-out and multi-tenant stability; it does not change the “do not move historical messages” scale-out principle.

### 18.4 Stages

- M1: Tenant/Namespace string prefixes + default policy structs; no forced isolation.  
- M2: backlog quota + rate.  
- M3: broker/bookie isolation groups.

---

## 19. Client protocol and backpressure

### 19.1 Channel model (decided)

- **Data plane**: custom binary frames (magic `OM` + Protobuf header + payload), long-lived connections; **frame format in [design/21](./design/21-wire-protocol.md)**.  
- **Admin/Lookup**: Lookup commands on same connection (HTTP Admin optional, M2).  
- M1 may use in-process API; M2 must land real frames.

### 19.2 Command set (minimum)

| Command | Direction | Role |
|---|---|---|
| `Connect` / `Connected` | C↔B | Version, auth placeholder |
| `Lookup` / `LookupResponse` | C↔B | Return owner address or redirect |
| `Producer` / `ProducerSuccess` | C↔B | Open produce on owner |
| `Send` / `SendReceipt` / `SendError` | C↔B | Produce; Receipt carries MessageID |
| `Subscribe` / `SubscribeSuccess` | C↔B | Exclusive subscribe |
| `Flow(permits)` | C→B | Grant push quota |
| `Message` | B→C | Push messages |
| `Ack` / `AckResponse` | C↔B | Cumulative ack |
| `Close*` | Bidirectional | Close produce/consume |

Error codes at least: `NotOwner`, `Fenced`, `Timeout`, `QuotaExceeded`, `ShardMoving` (Meta).

### 19.3 Produce backpressure

- Client maintains `maxPendingSends`; if Receipts lag past window, **block / return backpressure error**—no unbounded send.  
- Broker returns `QuotaExceeded` when rejecting namespace publish rate / backlog quota.  
- Unrelated to Meta: backpressure first at Broker↔Client to avoid killing Metadata.

### 19.4 Consume backpressure (Push + Permits)

- Broker **push** model (aligned with Pulsar), rate-limited by `Flow(messagePermits)`.  
- Client replenishes permits after consuming over half the receiver queue (typical).  
- Without permits Broker does not dispatch, preventing slow consumers exploding memory; cooperates with Dispatcher / `managedLedgerMaxReadsInFlight`-class limits (parameterized in impl).

### 19.5 Cooperation with Lookup

- Connections should land on **owner**; on `NotOwner` → Lookup → connect to new owner.  
- Brief wrong-node connections allowed, but writes must fail—must not dual-write successfully.

### 19.6 Stages

| Stage | Delivery |
|---|---|
| M1 | In-process Client API with equivalent semantics (pending window + permits) |
| M2 | Real binary protocol + single-language Client |
| M3 | Batching, compression, chunking, auth |

---

## 20. Document index

**Layered hub (recommended)**: [README.md](../../zh/README.md). Flat table below for old-link compatibility; day-to-day use L0–L5 navigation.

### 20.1 Main document (this)

| Section | Content |
|---|---|
| §1–2 | Goals, overview |
| §3–4 | Primary-store choice, Ledger summary |
| §5 / §13 | Metadata sharding summary |
| §6 | Three-face scale-out summary |
| §7–12 | Components, state, paths, API, repo, acceptance |
| §14–§19 | Domain summaries (chapters below) |

### 20.2 Detailed design (required reading)

| Doc | Covers |
|---|---|
| [design/00-principles.md](./design/00-principles.md) | **Principles**: self-heal layers, fault model, scale/self-heal checklists |
| [design/01-ledger.md](./design/01-ledger.md) | Ledger model, Recover, scale-out, invariants |
| [design/02-metadata.md](./design/02-metadata.md) | Business Meta (no LedgerMeta); Oxia/OpenKV |
| [design/03-autorecovery.md](./design/03-autorecovery.md) | AR owned by open-ledger; this repo only integration acceptance |
| [design/04-cursor-subscription.md](./design/04-cursor-subscription.md) | Subscription evolution, cursor self-heal, trim |
| [design/05-routing-bundle.md](./design/05-routing-bundle.md) | Bundle/Partition, Lookup, split |
| [design/06-fencing-consistency.md](./design/06-fencing-consistency.md) | epoch/fence timing, dual-primary prevention |
| [design/07-multitenancy.md](./design/07-multitenancy.md) | Quotas, isolation, noisy neighbors |
| [design/08-client-backpressure.md](./design/08-client-backpressure.md) | Protocol, pending, permits |
| [design/09-broker-lifecycle.md](./design/09-broker-lifecycle.md) | Load/Unload/Drain, crash recovery |
| [design/10-ledger-write-path.md](./design/10-ledger-write-path.md) | **Deep dive** Append/LAC/fragment change, contiguous Receipt release |
| [design/11-ledger-recovery-deep.md](./design/11-ledger-recovery-deep.md) | **Deep dive** Fence quorum, Recover pseudocode, zombies/dual Recover |
| [design/12-cross-failure-scenarios.md](./design/12-cross-failure-scenarios.md) | **Deep dive** cross-component combined faults and self-heal layers |
| [design/13-flows-and-diagrams.md](./design/13-flows-and-diagrams.md) | **Flows and design-diagram catalog**: G0–UX + cross-doc diagram index |
| [design/14-proxy.md](./design/14-proxy.md) | **Proxy** sole user entry; partition routing + forward to owner |
| [design/15-availability-failover-window.md](./design/15-availability-failover-window.md) | **Availability** ownership-switch window; graceful restart vs crash; retry/Proxy/idempotency mitigation |
| [design/16-warm-standby.md](./design/16-warm-standby.md) | **Warm Standby** soft-state sync, Promote+Fence, short-path Recover, stages |
| [design/17-storage-vs-bookkeeper.md](./design/17-storage-vs-bookkeeper.md) | Primary store vs BookKeeper; ledger Meta in open-ledger |
| [design/18-dispatch-modes.md](./design/18-dispatch-modes.md) | **Consume dispatch**: Exclusive/Failover/Shared/Key_Shared, Dispatcher, ack/redeliver |
| [design/19-open-ledger-integration.md](./design/19-open-ledger-integration.md) | **Duties decided**: OL self-manages LedgerMeta/AR; Broker only business Meta |
| [design/20-broker-openledger-contract.md](./design/20-broker-openledger-contract.md) | ledgerId/ensemble/error mapping/OffloadLocation |
| [design/21-wire-protocol.md](./design/21-wire-protocol.md) | Client/Proxy binary frames, multiplexing, version negotiation, idempotency fields |
| [design/22-orphan-gc.md](./design/22-orphan-gc.md) | **Orphan ledger GC**: collaborate with OL, grace, acceptance |
| [design/23-producer-idempotency.md](./design/23-producer-idempotency.md) | **Produce idempotency** producerName+sequenceId |
| [design/24-offload.md](./design/24-offload.md) | Offload; OffloadLocation only in OL LedgerMeta |
| [design/41-trim.md](./design/41-trim.md) | **OM owner trim**: CLOSED prefix, all cursors, retention, Index unlink first |
| [design/25-admin-api.md](./design/25-admin-api.md) | Admin HTTP: topic/bundle/unload |
| [design/26-standby-wire.md](./design/26-standby-wire.md) | Warm Standby Broker↔Broker sync stream |
| [design/27-dual-meta-ops.md](./design/27-dual-meta-ops.md) | **Dual Meta** reconcile, per-face faults, coupled release |
| [design/28-design-audit-requirements.md](./design/28-design-audit-requirements.md) | **Design audit requirements**: six-dimension checklist, propagation, gates, §6.1 audit correctness |
| [design/29-architecture-spec-catalog.md](./design/29-architecture-spec-catalog.md) | **Architecture spec catalog**: layered specs, problem→solution, industry refs |
| [design/30-engineering-quality.md](./design/30-engineering-quality.md) | **Dev four qualities**: perf/availability/robustness/reuse |
| [design/31-test-strategy.md](../../zh/test/31-test-strategy.md) | **Test five layers**: unit/flow/integration/fault/stress |
| [design/32-operations.md](./design/32-operations.md) | **Ops specs**: install/deploy/scale/drill/observe/recover |
| [design/33-customer-usage.md](./design/33-customer-usage.md) | **Customer usage specs**: external docs and semantic promises |
| [design/34-architecture-goals.md](./design/34-architecture-goals.md) | **Architecture four goals**: HA/concurrency/strong consistency/user-transparent |
| [design/35-component-roles.md](./design/35-component-roles.md) | **Component roles and functions**: edge/in-Broker/OM Meta/OL/ops plane |
| [design/36-production-grade-bar.md](./design/36-production-grade-bar.md) | **Six-role production-grade work bar**; milestone/production HA gates |
| [design/37-design-rationale.md](./design/37-design-rationale.md) | **Mandatory rationale**: role/flow/component/feature five questions |
| [ops/README.md](./ops/README.md) | Runbook and observability entry |
| [user/README.md](./user/README.md) | Customer usage entry |
| [design/README.md](./design/README.md) | Design doc index and reading order |

### 20.3 Three questions every design block must satisfy (+ four goals)

1. **Sound**: do boundaries match compute/storage separation and index/data split?  
2. **Fault self-heal**: against [00-principles §4](./design/00-principles.md) checklist, are there L0–L2 paths?  
3. **Scalable**: against [00-principles §5](./design/00-principles.md)—how does adding nodes raise concurrency; are historical message bodies moved?  
4. **Four goals**: against [design/34](./design/34-architecture-goals.md)—does it weaken HA / concurrency / strong consistency / user-transparent? Dual-primary for transparent? Move disks for scale-out? Claim exactly-once beyond milestone?  
5. **Rationale**: against [design/37](./design/37-design-rationale.md)—do role/flow/component/feature have five-question rationale (problem, choice, rejected alternatives, cost, acceptance)?  

Before major changes or milestone exit, also run six-dimension audit per [design/28](./design/28-design-audit-requirements.md) (incl. ops and repair propagation).  

**Docs hub**: [README.md](../../zh/README.md) · [language hub](../../README.md).  
**Production-grade gates**: [design/36](./design/36-production-grade-bar.md).  
**design layered catalog**: [design/README.md](./design/README.md).  
