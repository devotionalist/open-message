# Metadata detail chapter (sharding · CAS · lease · high concurrency)

> Language: [中文](../develop/design/02-metadata.md) | **English**

Parent doc: §5, §13. Principles: [00-principles.md](./00-principles.md).  
**Scope (decided)**: this chapter covers **open-message business metadata** only. Per-ledger **LedgerMeta / Bookie registry / AutoRecovery** are self-managed by [open-ledger](../../../../open-ledger/); see [19-open-ledger-integration.md](./19-open-ledger-integration.md).

## 1. Why this is sound

- Authoritative state externalized → Broker is stateless and movable.  
- **Shard by key** → scale-out raises **cross-key concurrency**.  
- **LedgerIndex stores only the ledgerId chain** (small value); ledger details live in open-ledger, avoiding dual-write with storage Meta.  
- Lookup/cursor decoupled from message QPS → business Meta is not blown up first.  
- **Production Meta is Oxia only** (`memory` for unit tests): **OpenKV abandoned** to avoid dual Meta gRPC stacks; Oxia is the sole production backend.

## 2. Subsystems and sharding

Every record also has a common envelope field **`version` (Cas monotonic +1)**; Value in the table below is the business payload. Full types in §2.1.

| Store | Key | Value highlights | Shard |
|---|---|---|---|
| **OwnershipStore** | `own/{tenant}/{ns}/{bundleId}` | `brokerId`; `brokerAddr`; `epoch`; `leaseExpireAt`; `isolationGroup?` | hash(bundleId) |
| **LedgerIndex** | `idx/{tenant}/{ns}/{topic}` | `ledgerIds[]`; `openLedgerId?`; `openStateHint?` (non-authoritative; authoritative state in open-ledger); `truncatedBefore?`; `fullyAckedAt?`; **`version`≡chainVersion** | hash(topic) |
| **CursorStore** | `cur/{tenant}/{ns}/{topic}/{sub}` | `markDelete`: `{ledgerId, entryId}`; `individualAcks` | hash(**topic**) |
| **NodeStore** | `node/broker/{id}` | Broker: `addr`; `status`; `lastHeartbeatAt`; `isolationGroups[]`; `labels?` (**no Bookie**; Bookie registry is in open-ledger) | **single shard / fixed small set** |
| **TenantStore** | `tenant/{tenant}` | `adminRoles[]`; `allowedClusters[]`; `resourceQuotaBytes?` (design/07 M1) | hash(tenant) |
| **NamespacePolicyStore** | `ns/policy/{tenant}/{ns}` | `retentionMs`; `backlogBytes`; `persistence{E,Qw,Qa}`; `publishRate*`; `dispatchRateMsg`; `ttlMs`; `minBrokers`/`minBookies`; `isolationGroup` | hash(tenant/ns) |
| **SchemaStore** | `sch/{tenant}/{ns}/{topic}` | `versions[]`; `compatibility` | hash(topic) |
| **RoutingTable** | `meta/routing` | `epoch`; `numShards`; `shards[]` | coordinator shard / fixed config shard |
| **BookieCreateCapacity** | `meta/bookie-create` | `writableHighwater` (Create-admission high-water, [07 §4.1](./07-multitenancy.md)) | single key |

**Not in this repo**: `ledgers/{ledgerId}` LedgerMeta, bookie registry, underreplicated queue → **open-ledger Metadata**.

Routing: `shardId = hash(partitionKey) mod N` or consistent hash; nodes cache `routingEpoch`, refresh table on `ErrWrongShard`.

## 2.1 Data structures (authoritative definition)

Metadata as a whole is a **sharded KV**: each record is `(key, value, version)`, updated via `Cas(key, expectVersion, newValue)`. Below are **key / value** shapes per Store (logical model; encoding may be Protobuf/JSON, decided in implementation).

### Common envelope

```text
Record<T> {
  key:     string          // see each Store; also the partition key (or derived from it)
  value:   T
  version: uint64          // +1 on each successful Cas; mismatch → conflict
}
```

### OwnershipStore

```text
Key:   "own/{tenant}/{namespace}/{bundleId}"
       // bundleId recommended as hexRange, e.g. "00000000-7fffffff"

Value: OwnershipRecord {
  brokerId:      string     // Primary node unique ID
  brokerAddr:    string     // host:port for Lookup returns
  epoch:         uint64     // fencing token; +1 on successful Acquire/Promote
  leaseExpireAt: int64      // Metadata server time UnixMilli
  lastRenewAt:   int64?     // last successful Renew (Meta server time); for early Standby probe
  isolationGroup: string?   // optional, multi-tenant isolation
  standby: StandbyInfo? {   // M3 Warm Standby; absent = cold primary only (see 16)
    brokerId:   string
    brokerAddr: string
    syncEpoch:  uint64
    ready:      bool
    assignedAt: int64
  }
}

// Idle: key missing, or explicit
Value empty: { brokerId: "", epoch: 0, leaseExpireAt: 0 }
```

API increments (same CAS surface as [16](./16-warm-standby.md)): `AssignStandby` / `ClearStandby` / `PromoteStandby`; cold path remains `TryAcquire` (expired or Unload).

### LedgerIndex (topic → ledger chain; keep value small)

```text
Key:   "idx/{tenant}/{namespace}/{topic}"
       // partitioned topics use physical names, e.g. "my-topic-partition-3"

Value: LedgerIndexValue {
  ledgerIds:     uint64[]   // ordered; history + current
  openLedgerId:  uint64?    // currently writable; null if recovering / empty topic
  // optional summary to avoid Meta read every time:
  openStateHint: OPEN|IN_RECOVERY|CLOSED|NONE
  truncatedBefore: uint64?  // lower bound of trimmed prefix ledgerIds (optional)
  fullyAckedAt: map[ledgerId]unixMs?  // first time every durable cursor passed this CLOSED ledger (retention clock)
}
// Record.version is chainVersion
```

### LedgerMeta (not in this repo)

Per-ledger details (E/Qw/Qa, state, fragments, lastEntryId, **OffloadLocation**…) are persisted and CAS’d by **open-ledger**.  
**OffloadLocation hangs only on open-ledger LedgerMeta**; this repo’s LedgerIndex **does not store it**.  
Broker creates/closes/recovers via open-ledger Client; **forbidden** to write a second copy in open-message Metadata. See [20-broker-openledger-contract.md](./20-broker-openledger-contract.md).

### CursorStore

```text
Key:   "cur/{tenant}/{namespace}/{topic}/{subscription}"

Value: CursorValue {
  markDelete: Position      // cumulative prefix position
  individualAcks: AckSet    // M1 empty; enabled in M3
  // On disk: [{ledgerId, ranges:[[start,end], …]}, …]  // inclusive; reads also accept legacy [{ledgerId, entryId}, …]
}

Position {
  ledgerId: uint64
  entryId:  int64           // -1 as optional sentinel meaning “all before this ledger confirmed”
}
```

Shard key is **topic** (ignore subscription suffix) so multiple subscriptions on the same topic land on the same shard for trim scans.

### NodeStore (Broker only; small table, single shard)

```text
Key:   "node/broker/{brokerId}"

Value BrokerNode {
  addr: string
  status: ALIVE|DRAINING|DEAD
  lastHeartbeatAt: int64      // Meta server time
  isolationGroups: string[]
  labels: map<string,string>  // optional capacity labels
}
```

Bookie registry / disk watermark / READONLY → **open-ledger** registry (ensemble selection done by open-ledger Client).

### SchemaStore (placeholder)

```text
Key:   "sch/{tenant}/{namespace}/{topic}"

Value: SchemaValue {
  versions: []{ version: int32, type: string, schemaData: bytes, ts: int64 }
  compatibility: BACKWARD|FORWARD|FULL|NONE
}
```

### Routing table (cluster-level config, not a business hot path)

```text
Key:   "meta/routing"         // on coordinator shard or fixed config shard

Value: RoutingTable {
  epoch:     uint64
  numShards: int
  shards:    []{ shardId, peers[]addr, keyRange_or_slots }
}
```

### Logical relationships (not FKs; by convention)

```mermaid
flowchart LR
  Own[OwnershipStore] -.->|schedules| Topics
  Idx[LedgerIndex] -->|ledgerId_refs| OL[open-ledger_LedgerMeta]
  Cur[CursorStore] -->|Position.ledgerId| OL
  Own -->|brokerId| Br[NodeStore_broker]
```

**Not stored**: message payload, journal, **LedgerMeta / Bookie registry / AR queue** (open-ledger), Bookie local entries.

## 3. Single-shard concurrency model

- Each shard = independent replication group (Raft-like); **same key linearized, different keys parallel**.  
- API: `Get` / `Cas(expectVersion)` / `Delete`.
- `expectVersion == 0` means create-if-absent. The first record on an Oxia shard can have `version_id == 0`; the adapter exposes `version_id + 1` so an update of an existing record is not treated as a create.  
- `expectVersion == 0` means create-if-absent. The first record on an Oxia shard can have `version_id == 0`; the adapter exposes `version_id + 1` so an update of an existing record is not treated as a create.  
- No cross-key transactions; cross-key uses ordered steps + idempotent compensation.

### 3.1 Roll-ledger algorithm (decided: pre-create successor → attach and switch writes → drain then auto-Close old; forbid single cross-system CAS)

**Why not “one CasCloseAndAppend”**

| Option | Conclusion |
|---|---|
| Single CAS updates “close old + attach new” together | Only possible when **LedgerMeta and Index share one KV**; now split into open-ledger Meta + this repo’s Index → **cannot be atomic across systems** |
| **Pre-create → attach/switch writes → drain then Close old + compensation** | **Decided**: correctness via “Index is logical truth; unattached ledgers can be GC’d”; neither Create nor Close stalls new writes |

**Pre-create (decided)**: while the current OPEN ledger is still writable, the Owner background-`OL.Create`s the successor. The successor is **not** written to Index and does **not** accept Append. Create must not run on the write path. An idle topic whose OPEN ledger still has no entries does **not** pre-create, so each topic does not hold an unused unattached successor. The Owner publishes the current successor id at `/om/prep/{tenant}/{ns}/{topic}` so full reconcile treats it as a live reference; attach or unload deletes that key.

**Happy path (graceful roll)**

```text
Precondition: this Broker is still Owner; current openLedgerId = L_old
Pre-step (L_old still writable): L_new = OL.Create(E,Qw,Qa,…)   // OL only; Index still open=L_old

Switch (as soon as the roll condition is met; do not wait for old Close):
1. Cas LedgerIndex(topic, ver):
     ledgerIds.append(L_new)
     openLedgerId = L_new
   on success, **immediately** assign new entryIds / Append on L_new
2. L_old accepts no new writes; in-flight Appends finish
3. after L_old in-flight drains, OL.Close(L_old)   // background auto-close; authoritative in open-ledger
4. background-pre-create the next successor
```

Attach must precede a successful Receipt on L_new, otherwise consumers cannot find the new ledger via Index. Closing L_old **must not** sit in front of writes to the new ledger.

**Owner failover roll**: first `OL.Fence+Recover(L_old)` (pin tail), then Create a new ledger and Cas-attach it. An unattached pre-created ledger left in the old Owner’s memory **must not be re-attached** (see [22](./22-orphan-gc.md)); do not assume the old Writer will Close.

**Concurrency**: only Owner may roll for a topic; on Cas conflict re-read Index—if `openLedgerId` is already someone else’s new ledger, this roll ends; write on that ledger. The same Owner **must singleflight-load** a physical topic on first Produce / Subscribe: later callers wait for that one `ManagedLedger` load and must not `Fence+Recover` the current OPEN ledger in parallel. Parallel loads fence in-flight writes, roll to a successor, and Earliest consume that sees only the successor drops the prefix. After a successful attach the local ledger chain must be re-read from Index; pushing only the new id onto a cache that is missing a predecessor is not allowed.

**Failure compensation**

| Failure point | State | Self-heal |
|---|---|---|
| Pre-create fails | L_old still OPEN and writable | retry pre-create; **do not** attach or switch writes |
| Create admission refused (writable bookies below the high-water ratio floor) | a successor pre-created before the outage is still unattached | **do not** attach or switch writes; keep writing L_old while Qa holds, otherwise produce fails and the client retries. Do not place a pre-outage successor onto the remaining bookies ([07 §4.1](./07-multitenancy.md)) |
| Attach returns failure | the Cas may already have committed (timeout / lost reply) | **must re-read Index**: if `openLedgerId` is already L_new → treat as success and switch writes; if still L_old → keep writing L_old and retry Cas; if the re-read also fails → do not switch this round; the next roll attaches idempotently |
| Attach confirmed unsuccessful | L_new exists unattached; L_old still accepts new writes | **retry Cas**; permanent failure → **MarkOrphan(L_new)** + [22](./22-orphan-gc.md); keep writing L_old |
| Attach succeeds | new writes already on L_new | background-drain and Close L_old; pre-create the next ledger |
| L_old Close fails | L_old still OPEN/IN_RECOVERY; Index already open=L_new | retry Close/Recover; **do not** switch open back to L_old |
| Unload with unused pre-created ledger | that id is not on Index | **MarkOrphan** |
| Unload with a draining old ledger | old ledger may still be OPEN | drain then Close |

**Invariants**

1. At most one `LedgerIndex.openLedgerId`; null only in a brief recovery window.  
2. Every id in Index **must** eventually resolve to LedgerMeta in open-ledger; brief “OL has, Index lacks” (unattached pre-create / orphan) allowed.  
3. **Forbidden** for Index to point at an id that never successfully Create’d.  
4. Receipt’d entries depend only on the durable tail of their own ledger in open-ledger; L_old may stay OPEN until in-flight writes finish.  
5. A pre-created successor must not be written as `openLedgerId` until attach.  
6. At most one ledger accepts **new** entryIds; a draining predecessor only finishes already-assigned in-flight writes.

## 4. Ownership lease

```text
TryAcquire(bundle, brokerId, leaseTTL):
  if missing OR now>leaseExpire OR (same broker renew):
    CAS epoch' = epoch+1 (or 1), leaseExpire=now+TTL
  else deny

Renew(bundle, brokerId, epoch, leaseTTL):
  CAS only if brokerId+epoch match

Unload(bundle, brokerId, epoch):
  CAS clear if match
```

- Heartbeat renew period ≪ TTL (e.g. renew=3s, TTL=15s).  
- Detect crash: TTL expires → another Acquire (L2 self-heal).  
- Clock: compare leaseExpire using **Metadata shard server time**.

## 5. Failure and self-healing

| Failure | Detect | Isolate | Converge | Continue serving |
|---|---|---|---|---|
| Shard leader switch | client timeout | — | retry Cas/Get | automatic |
| Mid shard move | `ErrShardMoving` / `ErrWrongShard` | brief write reject | refresh routingEpoch and retry | automatic |
| Ownership dual-primary race | CAS | only one succeeds | epoch monotonic | loser stops writing |
| Broker holds expired epoch | write-time check / Meta Renew fail | local fence topic | Unload or suicide that bundle | another Acquire |
| Meta split-brain (impl must prevent) | raft election | old leader term invalid | single leader | — |
| Orphan ledger | GC | — | Delete unindexed refs that are CLOSED / timed-out unattached | background; details [22-orphan-gc.md](./22-orphan-gc.md) |

**Avalanche protection**: Client/Broker use exponential backoff + jitter against Meta; do not immediately hammer retries on `ErrShardMoving`.

## 6. Scale-out (correct way to raise concurrency)

```mermaid
sequenceDiagram
  participant Ops
  participant Coord as MetaCoordinator
  participant A as ShardA
  participant B as ShardB
  Ops->>Coord: Split(A, keyRange)
  Coord->>B: CreateShard
  Coord->>A: BeginMove(range)
  Note over A: affected keys return ErrShardMoving
  Coord->>B: BulkCopy(range)
  Coord->>Coord: Publish routingEpoch+1
  Coord->>A: Drop(range)
  Coord->>A: EndMove
```

| Scale means | Write concurrency | Read concurrency |
|---|---|---|
| **Add shards + split** | ↑ (intended means) | ↑ |
| Add followers on one shard | mostly unchanged | ↑ |
| Add idle machines without split | unchanged | unchanged |

Acceptance: Cas QPS on uniformly random keys rises roughly with shard count; P99 for unrelated keys does not worsen materially during migration.

## 7. Hot-path offload (otherwise cannot scale to high message concurrency)

### 7.0 Clarification: not every message writes Metadata

**Conclusion: no.** Produce / Consume hot paths write **LedgerStore (Bookie)**, not Metadata.

| Operation | Write Metadata per message? | Actually writes where |
|---|---|---|
| **Produce (Push/Send)** | **No** | only `Append` to current OPEN ledger’s Bookies (Qa confirm); MessageID allocated in memory |
| **Consume (push/pull read)** | **No** | from EntryCache or Bookie `Read` |
| **Ack** | **No by default (per message)** | first update Broker in-memory cursor; persist each subscription at most once per 1000ms by default |
| Lookup / connect | occasional Ownership read (cacheable) | no write, or only lease heartbeat |

**When Produce writes Metadata (far below message QPS)**:

- Roll ledger: pre-create the successor while the current ledger stays writable; on switch Cas-attach and immediately write the new ledger; auto-Close the old ledger after drain  
- Write failure fragment change: **open-ledger Client** updates its LedgerMeta (Broker does not write)  
- Idempotency on (`PERSIST_IDEM`): each producer hydrates `idem/…` once; later dedupe is memory-only; before Receipt, Cas is coalesced per producer — ban per-Send Meta get + Cas  

- Owner change / Recover: Fence-related Meta state  

**When Consume/Ack writes Metadata**:

- Cursor persist is rate-limited per subscription: each `(topic, sub)` writes CursorStore at most once per **1000ms** by default (`OM_CURSOR_FLUSH_MS`); a 50ms scan persists at most `OM_CURSOR_FLUSH_MAX` dirty subscriptions (default 1024). A broker-wide 50ms / 256-ack trigger must not CAS a large set of dirty subscriptions together.  
- One primary cursor CAS per `(topic, sub)` per persist (`cas_flush_acks` merges cumulative + individual); individual acks also split per ledger, with the same range-encoded AckSet  
- Shared flush carries the ledger chain and per-ledger `lastEntryId`: a loaded Owner uses the in-memory `ledger_ids` and must not `get_index` on every persist; CLOSED last/state come from LedgerMeta cached at Close/load. Contiguous acks merge into `markDelete`, and a fully confirmed CLOSED ledger continues onto the next chain ledger; Subscribe / trim also compact existing cursors  
- Subscription create; force flush before Unload  

If every Produce/Ack synchronously Cas Metadata, Meta bottlenecks before Bookie — **violates §7 goals and the scale-out model** — treat as a design defect.

### 7.0.1 Where “consume progress” is recorded

User-facing consume progress ≠ message body.

| What | Where | Shape |
|---|---|---|
| **Consume progress (authoritative)** | Metadata **CursorStore** | `markDelete = (ledgerId, entryId)`, one record per `(topic, subscription)` |
| **Consume progress (hot)** | Owner Broker **memory** | advance first, then coalesce flush to CursorStore |
| **Message body** | **Bookie / Ledger** | not “moved” on ack; whole ledger deleted after position passes and retention allows |

```text
CursorStore key:  cur/{tenant}/{ns}/{topic}/{subscription}
value:            { markDelete: { ledgerId, entryId }, version, ... }

Meaning: this subscription has confirmed through markDelete inclusive; next push starts at the next entry.
```

- Broker change / process restart: new owner **reads CursorStore** to restore progress (may redeliver a small unflushed ack window → at-least-once).  
- Multiple subscriptions on one topic = multiple cursors, independent.  
- M1 cumulative only; individual holes reserved in the same Cursor record (see §2.1).

### 7.1 Offload means

1. Broker **Owner cache** (TTL ≤ remaining lease).  
2. Owner **local LedgerIndex mirror** (validated by chainVersion).  
3. Cursor **coalesced flush** (forbid default per-ack sync Meta write).  
4. Goal: `Meta write QPS << message QPS` (usually orders of magnitude).

## 8. Invariants

1. Every API includes a partition key; Lookup must not scan the whole cluster.  
2. At most one valid (brokerId, epoch) per bundle.  
3. At most one openLedgerId in Index per topic.  
4. LedgerMeta and Index eventually consistent (brief orphans allowed; GC collects).  

## 9. Backend storage choice (decided)

Metadata **externally** is always sharded KV + `Cas(version)`.  
**Internally the sole production backend is Oxia (decided)**; unit tests may use in-process `memory`. **OpenKV is rejected** (avoid dual Meta gRPC stacks).

| Backend | Config | Status |
|---|---|---|
| **Apache Oxia** | `METADATA_BACKEND=oxia` | **Default / sole production backend** |
| `memory` | `METADATA_BACKEND=memory` | **Unit tests only** |
| **OpenKV** | — | **Rejected**; no longer supported |

Homegrown Pebble/Raft Meta is no longer the primary path.

### 9.1 Unified adapter layer

```text
Broker / Proxy
    │  Get / Cas(key, expectVer) / Delete
    ▼
Metadata adapter (this repo · same Store interface)
    │
    ├── oxia   → Apache Oxia client（version / compare-and-put）
    └── memory → in-process map + per-key version（unit tests only）
```

| We own | Backend owns |
|---|---|
| key encoding, Store semantics, multi-step roll compensation | sharding, durability, replica HA |
| Ownership lease (`leaseExpireAt` in value + Cas; TTL assist only) | provide Cas + Get |
| `METADATA_BACKEND=oxia\|memory`; production forbids `memory` | Watch (wire Standby if available) |

Production backend (Oxia) must pass:

| Capability | Use |
|---|---|
| Per-key versioned CAS | Ownership, roll, cursor |
| Parallel cross-key writes after shard scale-out | add nodes to raise Meta concurrency |
| Low-latency Get; read-your-writes after Cas | Lookup / Fence |
| Durable + HA | authoritative Meta |

### 9.2 Oxia (sole production)

| Item | Convention |
|---|---|
| Why sole production | designed for large-scale meta; aligned with Pulsar metadata evolution; **OpenKV abandoned** to avoid dual Meta gRPC stacks |
| Client | official / community Oxia client. On session death (`session no longer exists`) the bridge thread rebuilds the client and retries that request once |
| Extras | Watch, session/TTL (Acquire authority still Cas + epoch) |
| Data-plane HA | **3** data servers; namespace `default` uses `replicationFactor=3` and `initialShardCount=3`. Get/Cas still work after any one server is lost |
| Coordinator | Separate Deployment, **1** replica. Cluster config lives in a ConfigMap; cluster status is persisted with `--metadata=configmap` so a restart can recover. That is the official Kubernetes resource model. Data Get/Cas run on server replicas, not through the coordinator |
| Client dial | Still the headless `oxia.<ns>.svc.cluster.local:6648`. The Service selects data servers only, not the coordinator |
| Forbidden as production topology | `oxia standalone` / a single server. Standalone data dirs are incompatible with cluster `/data/db` + `/data/wal`; switching rebuilds Meta PVCs and requires Bookie / Broker to re-register |

The coordinator is not a 3-replica raft in this stage: during a coordinator restart, already assigned shards keep serving reads and writes; new shard scheduling waits until the coordinator is back. Cross-node fault domains come from production node count. Single-node Colima can only prove process-level HA; see [32](./32-operations.md) and local-k8s.

### 9.3 Local deploy

- Default profile: deploy **Oxia HA** (coordinator×1 + server×3, RF=3); `METADATA_BACKEND=oxia`.  
- Unit tests: `METADATA_BACKEND=memory` (do not deploy a Meta cluster).  
- Data disks follow Oxia servers (hostPath / PVC). Client address stays `OXIA_ADDR=oxia.open-message.svc.cluster.local:6648`. Details: [deploy/local-k8s.md](../../zh/test/deploy/local-k8s.md).

### 9.4 Not primary path / not end state

| Engine | Status |
|---|---|
| **OpenKV** | **Rejected** (avoid dual Meta gRPC stacks) |
| Homegrown Pebble + per-shard Raft Meta | **not primary path** |
| In-process map | **unit tests only** |
| ZK / single etcd holding all business meta | not end state |
| MySQL / Redis Cluster as authoritative Meta | not end state |
| open-ledger / Bookie | **message bodies**, not Meta |

**Bookie Journal ≠ Meta**: messages in open-ledger; Meta only small KV (production = Oxia; unit tests = memory).

## 10. Phases

- **M0**: Metadata API + `memory`; **Oxia adapter skeleton**.  
- **M1**: default **Oxia**; this repo Cas: **Ownership / LedgerIndex / Cursor / BrokerNode** (**no** LedgerMeta).  
- **M2+**: Oxia shard scale-out; Watch wired to Standby (see F3.7); same milestone as Warm Standby.
