# Proxy detail chapter

> Language: [中文](../develop/design/14-proxy.md) | **English**

Principles: [00-principles.md](./00-principles.md). Related: [05-routing-bundle.md](./05-routing-bundle.md), [08-client-backpressure.md](./08-client-backpressure.md), [13-flows-and-diagrams.md](./13-flows-and-diagrams.md).

## 1. Why this is sound (incl. “why needed”)

| Q | A |
|---|---|
| Problem | (1) Client cannot enumerate all Brokers; (2) partition scale-out must be **user-transparent** and **ops-friendly** — a dumb byte-forwarding Proxy cannot solve (2) |
| Choice | Proxy = **unified entry + partition routing + Owner fan-out**; no durable messages; no assign-order |
| Rejected | “stateless ⇒ no gateway”; “dumb transparent Proxy is enough”; “keep partition routing in the SDK (recreate Producer when N grows)”; Proxy assign-order / persist |
| Cost | extra hop; higher Proxy CPU/session state; stale cache corrected via NotOwner |
| Acceptance | Client needs **only Proxy URL + logical topic**; after ops increases N, **no app change / Producer recreate** on the production path |

Broker has no message-data state, but the **data plane must still hit each physical partition’s owner**.

**Decided (hard rule)**: applications / SDKs **must not** dial Broker data-plane ports; they **must** go through Proxy (or LB→Proxy). Broker `:6650` is for Proxy (and in-cluster internals) only — not user-facing.

Conclusion: **Proxy is the only user entry and must be smart**. Statelessness solves scale-out without moving data; Proxy solves address explosion **and** hiding partitions from users while keeping them visible to ops.

## 2. Responsibility boundary

```mermaid
flowchart LR
  C[Client] --> LB[LoadBalancer_optional]
  LB --> P1[Proxy]
  LB --> P2[Proxy]
  P1 -->|part_meta_N| Meta[(Metadata)]
  P1 -->|Lookup_per_partition| Meta
  P1 -->|fanout| O0[Owner_p0]
  P1 -->|fanout| O1[Owner_p1]
  O0 --> BK[(Bookies)]
  O1 --> BK
```

| Proxy **does** | Proxy **does not** |
|---|---|
| Accept Client long connections (single service URL) | Persist messages, cursor, ownership authority |
| Read `part/` for N; key/RR pick `{topic}-partition-{i}` | Become a second ordering writer (forbid local assign-order + persist) |
| Keep per-partition Owner upstreams; **fan-out** Produce/Consume/Ack | Replace Bookie |
| Sense N↑ (watch/poll Admin or Meta) and hot-expand upstreams | Require Client to recreate Producer to see new partitions (forbidden on production default path) |
| TLS terminate, optional auth pass-through / verify | Permanent local session state (process may drop; Client reconnects) |
| On Owner change, re-Lookup and switch that partition’s upstream | Cross-logical-topic business aggregation |

Proxy has **no durable message state**; scale instances behind an LB. In-session routing/upstream caches are disposable.

## 3. Data-plane sequence (via Proxy · logical topic)

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant P as Proxy
  participant Meta as Metadata
  participant O0 as Owner_p0
  participant O1 as Owner_p1

  C->>P: Connect(om://proxy:6650)
  C->>P: Producer(logical_topic)
  P->>Meta: get part/ N
  P->>Meta: Lookup logical-partition-0..N-1
  P->>O0: Producer(physical_0)
  P->>O1: Producer(physical_1)
  P-->>C: ProducerSuccess

  C->>P: Send / SendWithKey
  Note over P: route key%N or RR
  P->>O1: forward Send
  O1-->>P: SendReceipt
  P-->>C: SendReceipt

  Note over Meta: Ops PUT partitions n=N+1
  P->>Meta: refresh part/
  P->>Meta: Lookup new partition
  Note over P: open upstream; no Client recreate
```

To Client: **only Proxy + logical topic**; partitions, Owners, and failover are digested by Proxy (or retryable errors; Client retries the same Proxy).

### 3.1 Partition routing (decided)

| Item | Rule |
|---|---|
| Physical names | always `{logical}-partition-{i}` (default N=1) |
| Produce routing | key → `FNV-1a32(key)%N`; no key → RR (sticky linger window when batching). Send uses body `partitionKey`; BatchSend uses frame-level `partitionKey`, otherwise the common per-message key when every `messages[]` item shares it |
| Message header | **Copy through** `partitionKey` / `orderingKey` / `properties`; rewrite only topic / producerId / consumerId; do not unpack packed `Message` or parse business bodies |
| requireExisting | Forward Producer / Subscribe `requireExisting` unchanged; surface Broker `TopicNotFound` to the Client |
| Fan-out | **one Client session** → **N Owner upstreams** inside Proxy |
| Add partitions | ops `PUT .../partitions?n=N`; Proxy opens new upstreams; **app unaware** |
| Shrink | forbidden in v1 |
| Consume | Subscribe logical name; Proxy subscribes N ways, merges push, splits Flow, acks and nacks by source (`ledgerId` from the top-level field, `cumulative`, or `individual[]`; mixed individual batches are split by Owner) |
| Close | Client `CloseProducer` / `CloseConsumer`: Proxy forwards Close to each upstream id from the session maps, then replies Success; missing id still Success |
| User dialing Broker | **Forbidden** (data plane) |

## 4. Sole user entry

| | Rule |
|---|---|
| Client `ServiceURL` | **Proxy only** (or LB→Proxy) |
| Partitions / Owner | Inside Proxy; Client never sees Broker addresses |
| Network | Client ↔ Proxy; Proxy ↔ Broker (internal) |
| Add Broker / partitions | Client unaware |
| Admin HTTP | Broker-local ops plane (`omctl` / CI); **not** the messaging data-plane entry |
| Unit/CI | Loopback fake Brokers OK as fixtures; **not** a user-facing direct mode |

**Decided**: the “direct Broker” product dual-mode is **removed**.

## 5. Failure and self-healing

| Failure | Self-heal |
|---|---|
| Single Proxy down | LB switches to another Proxy; Client reconnects; no message loss (retry un-Receipt’d) |
| Owner down | Proxy gets error → refresh Lookup → forward to new owner (Client only retries un-Receipt’d sends) |
| Proxy cache stale owner | NotOwner → invalidate cache → re-Lookup |
| Meta jitter | Lookup backoff; established forward connections may continue until owner changes |

## 6. Scale-out

- **Add Proxy**: stateless replicas; LB adds backends.  
- **Add Broker**: Proxy Lookup naturally points to new owner; Client config unchanged; **Broker roster hot-refresh** in §6.1 (**no** Proxy rollout).  
- Proxy CPU/bandwidth is a new bottleneck plane → scale independently of Broker.

### 6.1 Broker roster hot-refresh (decided; isomorphic to Bookie pool)

**Problem**: Freezing bootstrap at process-start static `DEFAULT_BROKER` forces a Proxy restart on every Broker scale-out.

**Choice**: Same shape as [20 §3.1](./20-broker-openledger-contract.md) Bookie pool —

| Bookie pool | Proxy Broker roster |
|---|---|
| SoT: OL `/open-ledger/bookies/` | SoT: OM NodeStore `node/broker/{id}` (via any known Broker Admin `GET /admin/v1/brokers`; take `addr` with `status=Serving`) |
| Seed: `BOOKIE_ADDRS` | Seed: `DEFAULT_BROKER` (K8s may use headless `broker...svc:6650` as **seed / DNS expand only**, not authoritative full set) |
| Watch + period | **Oxia notifications watch** (prefix `{OXIA_PREFIX}node/broker/`) + periodic list fallback (`OM_BROKER_REFRESH_SECS`, default 5); same shape as Bookie |
| No discovery dial on hot path | `dial_bootstrap` / Owner dial use roster snapshot; refresh updates in background |
| Empty / failed scan keeps prior | Admin / DNS failure → keep prior roster |
| Smooth remove | Non-Serving → drop from bootstrap candidates; established Owner forwards heal via NotOwner + Lookup |

**Forbidden**: headless DNS as sole SoT (no Serving / Drain / heartbeat semantics); scale-out via Proxy env change + rollout. If `OXIA_ADDR` is unset, fall back to period-only refresh (dev/tests).

```mermaid
sequenceDiagram
  autonumber
  participant Ops
  participant Bnew as NewBroker
  participant NS as NodeStore_Oxia
  participant Watch as Proxy_oxia_watch
  participant Px as Proxy_roster
  participant C as Client

  Ops->>Bnew: scale STS
  Bnew->>NS: Register Serving
  Watch-->>Px: ping
  Px->>Bnew: GET /admin/v1/brokers
  Bnew-->>Px: addrs Serving
  Note over Px: roster publish
  Note over Px: period list is fallback
  C->>Px: Lookup topic on Bnew
  Px->>Bnew: forward
```

**Acceptance**: after `kubectl scale sts/broker`, **without** restarting Proxy, Lookup/forward to the new Owner succeeds.

## 7. Security

- Expose only Proxy externally (TLS / mTLS).  
- Broker/Bookie/Meta listen internally.  
- Auth may verify at Proxy then pass principal to Broker (M2+).

## 8. Invariants

1. Proxy must not assign order locally and treat that as success (success only when owner returns Receipt).  
2. **Each physical partition** still has a single ordering owner; Proxy only routes/fans out — it does not merge write order across partitions.  
3. Proxy crash does not lose acknowledged data; unacked work is Client-retried.  
4. Client **need not** know N, physical partition names, or Broker addresses.  
5. User data plane **must not** bypass Proxy to dial Broker.

## 9. Phases

| Phase | Delivery |
|---|---|
| M1 | Protocol semantics (historical direct debug; **no longer a product option**) |
| M2 | Proxy forward + owner cache + LB; **dumb forward can run** |
| M2.1 | **Partition meta awareness + produce fan-out routing**; Client logical Producer on one connection (**landed**) |
| M2.2 | Consume-side merged Subscribe / Flow / Ack (**landed**) |
| M3 | Auth pass-through, multi-protocol, observability; Broker data-plane NetworkPolicy hardening |

**Implementation status (vs code)**: M2 dumb forward exists; **M2.1/M2.2 landed** (fan-out + merge). **Add-partition hot-expand**: Send/Flow lazy Admin N probe (1s TTL) + **`part/` Oxia watch** invalidates cache immediately; N↑ opens new upstreams — no Producer/Consumer recreate. Client-facing Lookup returns the **Proxy**. K8s: Broker Service is headless/internal; user entry is Proxy. SDK/`ServiceURL` **points at Proxy only**. Proxy exposes Prometheus `/metrics` on `OM_METRICS_ADDR` (default `:9090`): connections, Lookup, upstream failures, roster/partition probe failures. Apps do not scrape this port. Send / BatchSend / Message headers (`partitionKey` / `orderingKey` / `properties`) are copied through; business bodies are not parsed.

## 10. Doc relationship correction

Proxy is **required: sole user entry + partition routing**. Pure transparent forward and user-direct Broker both fail the contract.  
Shared frame format with Broker: [21-wire-protocol.md](./21-wire-protocol.md); physical partition model: [05](./05-routing-bundle.md).