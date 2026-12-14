# Metadata detail chapter (sharding · CAS · lease · high concurrency)

> Language: [中文](../../design/02-metadata.md) | **English**

Parent doc: §5, §13. Principles: [00-principles.md](./00-principles.md).  
**Scope (decided)**: this chapter covers **open-message business metadata** only. Per-ledger **LedgerMeta / Bookie registry / AutoRecovery** are self-managed by [open-ledger](../../../../open-ledger/); see [19-open-ledger-integration.md](./19-open-ledger-integration.md).

## 1. Why this is sound

- Authoritative state externalized → Broker is stateless and movable.  
- **Shard by key** → scale-out raises **cross-key concurrency**.  
- **LedgerIndex stores only the ledgerId chain** (small value); ledger details live in open-ledger, avoiding dual-write with storage Meta.  
- Lookup/cursor decoupled from message QPS → business Meta is not blown up first.

## 2. Subsystems and sharding

Every record also has a common envelope field **`version` (Cas monotonic +1)**; Value in the table below is the business payload. Full types in §2.1.

| Store | Key | Value highlights | Shard |
|---|---|---|---|
| **OwnershipStore** | `own/{tenant}/{ns}/{bundleId}` | `brokerId`; `brokerAddr`; `epoch`; `leaseExpireAt`; `isolationGroup?` | hash(bundleId) |
| **LedgerIndex** | `idx/{tenant}/{ns}/{topic}` | `ledgerIds[]`; `openLedgerId?`; `openStateHint?` (non-authoritative; authoritative state in open-ledger); `truncatedBefore?`; **`version`≡chainVersion** | hash(topic) |
| **CursorStore** | `cur/{tenant}/{ns}/{topic}/{sub}` | `markDelete`: `{ledgerId, entryId}`; `individualAcks` | hash(**topic**) |
| **NodeStore** | `node/broker/{id}` | Broker: `addr`; `status`; `lastHeartbeatAt`; `isolationGroups[]`; `labels?` (**no Bookie**; Bookie registry is in open-ledger) | **single shard / fixed small set** |
| **TenantStore** | `tenant/{tenant}` | `adminRoles[]`; `allowedClusters[]`; `resourceQuotaBytes?` (design/07 M1) | hash(tenant) |
| **NamespacePolicyStore** | `ns/policy/{tenant}/{ns}` | `retentionMs`; `backlogBytes`; `persistence{E,Qw,Qa}`; `publishRate*`; `dispatchRateMsg`; `ttlMs`; `minBrokers`/`minBookies`; `isolationGroup` | hash(tenant/ns) |
| **SchemaStore** | `sch/{tenant}/{ns}/{topic}` | `versions[]`; `compatibility` | hash(topic) |
| **RoutingTable** | `meta/routing` | `epoch`; `numShards`; `shards[]` | coordinator shard / fixed config shard |

**Not in this repo**: `led/{ledgerId}` LedgerMeta, bookie registry, underreplicated queue → **open-ledger Metadata**.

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
  individualAcks: AckSet    // M1 fixed empty structure; enabled in M3
  // AckSet logical shape (reserved):
  //   perLedger: map<ledgerId, bitmaps_or_ranges>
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
- No cross-key transactions; cross-key uses ordered steps + idempotent compensation.

### 3.1 Roll-ledger algorithm (decided: ordered three steps; forbid single cross-system CAS)

**Why not “one CasCloseAndAppend”**

| Option | Conclusion |
|---|---|
| Single CAS updates “close old + attach new” together | Only possible when **LedgerMeta and Index share one KV**; now split into open-ledger Meta + this repo’s Index → **cannot be atomic across systems** |
| **Ordered three steps + compensation** (aligned with Pulsar ManagedLedger) | **Decided**: correctness via “Index is logical truth; unattached ledgers can be GC’d” |

**Happy path (graceful roll)**

```text
Precondition: this Broker is still Owner; current openLedgerId = L_old; stop assigning new entryIds to L_old (or drain in-flight)

1. OL.Close(L_old, lastEntryId)     // or Recover→CLOSED after Fence; authoritative in open-ledger
2. L_new = OL.Create(E,Qw,Qa,…)     // new LedgerMeta only in open-ledger; returns ledgerId
3. Cas LedgerIndex(topic, ver):
     ledgerIds.append(L_new)
     openLedgerId = L_new
     // optional: update openStateHint
   on success, resume Append to L_new
```

**Owner failover roll**: first `OL.Fence+Recover(L_old)` (pin tail), then steps 2–3; do not assume the old Writer will Close.

**Concurrency**: only Owner may roll for a topic; on Cas conflict re-read Index—if `openLedgerId` is already someone else’s new ledger, this roll ends; write on that ledger.

**Failure compensation**

| Failure point | State | Self-heal |
|---|---|---|
| 1 fails | L_old still OPEN/IN_RECOVERY | retry Close/Recover; **do not** Create, **do not** change Index |
| 2 fails | L_old CLOSED, no L_new | retry Create; Index still points at L_old (read-only) until 3 succeeds—Owner should finish 2–3 quickly or return Unavailable to clients |
| 2 succeeds, 3 fails | L_new exists but not on chain | **retry Cas** (succeeds if Index already contains L_new); permanent failure → **MarkOrphan(L_new)** + [22](./22-orphan-gc.md); write path unavailable until Index has a new open |
| 3 succeeds | done | — |

**Invariants**

1. At most one `LedgerIndex.openLedgerId`; null only in a brief recovery window.  
2. Every id in Index **must** eventually resolve to LedgerMeta in open-ledger; brief “OL has, Index lacks” (orphan) allowed.  
3. **Forbidden** for Index to point at an id that never successfully Create’d.  
4. Receipt’d entries depend only on L_old’s CLOSED tail in open-ledger, independent of whether L_new is attached.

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
| **Ack** | **No by default (per message)** | first update Broker in-memory cursor; **coalesce then periodically** `CasAdvance` CursorStore |
| Lookup / connect | occasional Ownership read (cacheable) | no write, or only lease heartbeat |

**When Produce writes Metadata (far below message QPS)**:

- Roll ledger: open-ledger Close/Create + this repo’s Cas LedgerIndex  
- Write failure fragment change: **open-ledger Client** updates its LedgerMeta (Broker does not write)  

- Owner change / Recover: Fence-related Meta state  

**When Consume/Ack writes Metadata**:

- Cursor coalesced flush (by time/count, e.g. every 50ms or every N acks)  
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
**Internally two production backends are supported (decided)**, switched via one adapter interface:

| Backend | Config | Status |
|---|---|---|
| **Apache Oxia** | `METADATA_BACKEND=oxia` | **Default**; land first |
| **OpenKV** | `METADATA_BACKEND=openkv` | **First-class**; same-ecosystem option (`/Users/.../amydemo/openkv` or deploy address) |
| `memory` | `METADATA_BACKEND=memory` | **Unit tests only** |

Homegrown Pebble/Raft Meta is no longer the primary path.

### 9.1 Unified adapter layer

```text
Broker / Proxy
    │  Get / Cas(key, expectVer) / Delete
    ▼
Metadata adapter (this repo · same Store interface)
    │
    ├── oxia   → Apache Oxia client（version / compare-and-put）
    └── openkv → OpenKV Gateway gRPC（PutCAS / Get.revision / DeleteCAS）
```

| We own | Backend owns |
|---|---|
| key encoding, Store semantics, multi-step roll compensation | sharding, durability, replica HA |
| Ownership lease (`leaseExpireAt` in value + Cas; TTL assist only) | provide Cas + Get |
| `METADATA_BACKEND` switch; forbid mixing two backends on one logical cluster | Watch (wire Standby if available) |

Both backends must pass:

| Capability | Use |
|---|---|
| Per-key versioned CAS | Ownership, roll, cursor |
| Parallel cross-key writes after shard scale-out | add nodes to raise Meta concurrency |
| Low-latency Get; read-your-writes after Cas | Lookup / Fence |
| Durable + HA | authoritative Meta |

### 9.2 Oxia (default)

| Item | Convention |
|---|---|
| Why default | designed for large-scale meta; aligned with Pulsar metadata evolution |
| Client | official / community Oxia client |
| Extras | Watch, session/TTL (Acquire authority still Cas + epoch) |

### 9.3 OpenKV (first-class)

| Item | Convention |
|---|---|
| Project | [OpenKV](../../../../amydemo/openkv/) (Range Region + Multi-Raft + RocksDB; Gateway gRPC) |
| Mapping | `Cas` → `PutCAS(expected_revision)`; conflict → `cas_failed` + `current_revision`; `expected=0` = create-only |
| revision | use only **Gateway MVCC plane** (`Get.revision` / commit_ts); do not mix with plain Propose apply-index |
| Sharding | Range; Cursor co-locate Region via `cur/.../topic/` prefix; Ownership may scatter with hash prefix |
| Lease | primary path still value + Cas; `ttl_ms` optional assist for key expiry delete |
| Why support | self-controlled, integrated with local ecosystem; CAS already landed (see OpenKV `docs/flows/13-version-cas.md`) |

### 9.4 Local deploy

- Default profile: deploy **Oxia**; `METADATA_BACKEND=oxia`.  
- Optional profile: deploy **OpenKV** (Gateway + Meta + Storage); `METADATA_BACKEND=openkv` + Gateway address.  
- Data disks follow the chosen backend nodes (hostPath / PVC). Details: [deploy/local-k8s.md](../deploy/local-k8s.md).

### 9.5 Not primary path / not end state

| Engine | Status |
|---|---|
| Homegrown Pebble + per-shard Raft Meta | **not primary path** |
| In-process map | **unit tests only** |
| ZK / single etcd holding all business meta | not end state |
| MySQL / Redis Cluster as authoritative Meta | not end state |
| open-ledger / Bookie | **message bodies**, not Meta |

**Bookie Journal ≠ Meta**: messages in open-ledger; Meta only small KV (Oxia or OpenKV).

## 10. Phases

- **M0**: Metadata API + `memory`; **Oxia and OpenKV adapter skeletons**.  
- **M1**: default **Oxia**; this repo Cas: **Ownership / LedgerIndex / Cursor / BrokerNode** (**no** LedgerMeta); OpenKV switchable for same cases.  
- **M2+**: shard scale-out on both backends; Watch wired to Standby (see F3.7); same milestone as Warm Standby.
