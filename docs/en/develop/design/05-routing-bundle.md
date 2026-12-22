# Lookup and routing: Bundle / Partition detail chapter

> Language: [中文](../develop/design/05-routing-bundle.md) | **English**

Parent doc: §16. Principles: [00-principles.md](./00-principles.md).

## 1. Why this is sound

- **Bundle** as ownership unit → migration coarser than single topic; amortizes Meta and unload jitter.  
- **Partition** as parallelism unit → split horizontally when a single stream write bottlenecks, without moving ledgers.  
- Lookup only reads Ownership(bundle) → O(1) sharded point lookup, cacheable.  
- **v2 mapping** (logical-name hash + partition stride) → sibling `{name}-partition-{i}` leaves no longer collapse into one bundle because FNV-1a does not avalanche a trailing index byte; 3 partitions / 4 bundles occupy 3 distinct bundles. Rejected “switch to murmur3 / add an FNV finalizer only”: independent hashes still leave ~1/4 of 3-partition topics on one Broker. Rejected renaming physical topics: Proxy / index / cursor already bind `{logical}-partition-{i}`.

## 2. Model

```text
Tenant / Namespace
  └── Bundle = hash range [start, end)   // ownership key
        └── Topics whose bundle index is versioned (see below)
              └── Partitioned topic = { name-partition-0..N-1 }  // v2: hash(logical)+i; may span bundles
                    └── each partition: ManagedLedger + ledgers
```

- `hash`: stable 32-bit FNV-1a; algorithm or mapping upgrades must be versioned; silent change forbidden.  
- **Mapping version** (`BUNDLE_MAP_VERSION`; every Broker in the cluster must agree):  
  - **v1 (legacy)**: `bundle = range(FNV-1a(tenant/ns/{physical leaf}))`.  
  - **v2 (default)**: physical `{logical}-partition-{i}` → `idx = (range(FNV-1a(tenant/ns/{logical})) + i) mod NUM_BUNDLES`; an unsuffixed leaf uses `i=0`. `NUM_BUNDLES=1` remains the full range.  
- Switching v1→v2 remaps existing physical topics; stop writes, Unload old bundles, then Acquire under the new map. Do not mix versions in one rolling cluster.  
- **Single model**: every logical topic has ≥1 physical partition; physical names are always `{logical}-partition-{i}` (default N=1 → only `…-partition-0`). There is **no** separate “logical name = physical ML” path.  
- Partition-count change (M2+): only affects new produce routing; old partitions retained until consumed (forbidden to instantly drop partition data).

## 3. Lookup happy path

1. Client → any Broker: `Lookup(topic)`.  
2. `b = bundle(namespace, topic)` (current `BUNDLE_MAP_VERSION`).  
3. `GetOwner(b)`; if no owner and policy allows → this Broker `TryAcquire(b)` (lazy load).  
4. Return `{brokerAddr, epoch}`; Client connects to owner.  
5. Non-owner receiving Produce → `NotOwner` + optional hint.

**Cache**: Client and Broker may cache bundle→owner; invalidate via epoch/TTL.

## 4. Failure and self-healing

| Failure | Self-heal |
|---|---|
| Owner down | lease expires → another Acquire → Client NotOwner/timeout → Lookup again |
| Lookup hits Meta mid-split | ErrRetry → backoff retry |
| Cache points at old primary | old primary rejects with NotOwner → Lookup again |
| Bundle too hot on one Broker | Split bundle (metadata range change) → move some hash ranges; **do not move ledgers** |
| Lazy Acquire thundering herd | single in-flight Acquire + wait; losers GetOwner |

## 5. Scale-out

### 5.1 Add Broker

1. Register in NodeStore.  
2. LoadManager or operator picks overloaded bundle → Unload.  
3. New Broker Acquire.  
4. Old Broker drops in-memory topic runtime.  

RTO: seconds to tens of seconds (Recover chain-tail ledger + load hot topics).

### 5.2 Split Bundle

```text
[0x0000_0000, 0xFFFF_FFFF) 
  → [0, mid) on BrokerA + [mid, max) on BrokerB
```

- Only change two Ownership keys; topics naturally land on the new bundle on next Lookup.  
- Topics already loaded on the wrong Broker: Unload triggered.  

### 5.3 Add Partition

- Raises write parallelism for one logical topic; Client routes by key.  
- Orthogonal to adding Brokers: many partitions with coarse bundles still pile onto few Brokers → need enough bundles too.  
- **Metadata**: Admin `PUT/GET .../topics/{topic}/partitions`; Meta key `part/{tenant}/{ns}/{topic}` → `{ partitions: N }` (N≥1; missing meta treated as 1). Shrinking N is **forbidden** in v1. Bare `PUT .../topics/{topic}` ensures N=1.  
- **User path (only)**: Client goes **only via Proxy** and uses **logical topic only**; **partition routing and Owner fan-out live in Proxy** ([14](./14-proxy.md) §3.1). After ops increases N, Proxy hot-expands upstreams — app unaware. User SDKs **must not** dial Broker.

## 6. LoadManager (decided: M2 exit criterion)

Crash blast radius = “all bundles on that Broker”. Without scheduling, HA docs’ “limit density” cannot land.

| Item | M2 must | M3 |
|---|---|---|
| Load report | bundle count, produce/consume rate, CPU, backlog | finer metrics |
| Density cap | `max_bundles_per_broker` (configurable); over limit → **P0 alert** | — |
| Scheduling | **semi-auto**: pick heaviest bundle → Unload → another Acquire; cool-down anti-flap | auto split/merge |
| Admin | `unload` / bundle stats ([25](./25-admin-api.md)) | promote/standby etc. |
| LoadManager↔Broker | **internal RPC required** (not optional) | — |

Policy: over quota Unload heaviest; forbid back-and-forth moves without cool-down.

## 7. Invariants

1. At most one owner per bundle.  
2. Topic→bundle mapping is a pure function; does not change with owner.  
3. Migration does not change MessageID or ledger content.  

## 8. Phases

- M1: fixed N bundles; **manual** Unload; multi-bundle on one machine for development only.  
- M2: **partitioned topics + reporting + semi-auto LoadManager + density alerts** (exit gate).  
- M3: automatic split / merge bundles.

## 9. Implementation notes (Rust vs §6)

| Item | Status |
|---|---|
| Fixed N bundles | **Done**: `NUM_BUNDLES` (default 4); default **v2** `BUNDLE_MAP_VERSION=2`: FNV-1a(`tenant/ns/{logical}`) then stride by partition index; `=1` keeps legacy physical-name hash |
| Unowned placement | **Done**: least owned among Serving (tie → smallest broker id) may `try_acquire`; Lookup returns preferred advertise otherwise |
| Density alerts | **Done**: topic density + semi-auto unload alerts |
| Semi-auto Unload | **Done**: renew loop unloads one bundle when over `MAX_BUNDLES_PER_BROKER` or `local > cluster_min+1` (with cool-down) |
| LoadManager↔Broker control | **Done (Admin HTTP forward)**: `POST .../load?broker=` → NodeStore `admin_http` → peer local `/load` (`X-OM-Load-Forwarded` anti-loop); **no** dedicated gRPC |
| Topic PUT hop | Non least-loaded returns 409 `preferredBroker`; caller may hop and retry. Multi-partition ensure forwards each physical shard Admin PUT to that shard owner (`X-OM-Load-Forwarded` anti-loop) |
| Partition metadata | **Done**: Meta `part/`; `PUT/GET .../partitions`; SDK discovers N (Go/Rust) |
