# Admin / control-plane API (thin chapter)

> Language: [中文](../develop/design/25-admin-api.md) | **English**

Upstream: [05-routing-bundle.md](./05-routing-bundle.md), [09-broker-lifecycle.md](./09-broker-lifecycle.md), [07-multitenancy.md](./07-multitenancy.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Ops/CI need controlled Unload and topic create; cannot SSH-edit Meta |
| Choice | Separate **HTTP Admin**; LoadManager↔Broker uses Admin HTTP forward (aligned with [05](./05-routing-bundle.md)); auth independent |
| Rejected | Admin on Client hot-path frames; only change local map pretending ownership moved; **dedicated LoadManager gRPC** |
| Cost | Extra API surface |
| Acceptance | After Unload old owner rejects writes; no token → reject |

## 1. Channels

| Channel | Use |
|---|---|
| HTTP Admin (Broker or standalone admin) | Ops, CI, console, load forward |
| Client / Bookie hot path | **Not** Admin; see [21](./21-wire-protocol.md), OL `bookie-wire` |

**Does not** use Client binary hot-path frames ([21](./21-wire-protocol.md)); Admin auth is independent (mTLS / token). Meta (Oxia) protocols are unchanged.

## 2. Resource surface (minimal set)

| API | Semantics |
|---|---|
| `PUT /admin/v1/tenants/{t}` | Create tenant |
| `DELETE /admin/v1/tenants/{t}` | Delete tenant (409 if children remain; `?force=true` cascades) |
| `PUT .../namespaces/{tenant}/{ns}` | Policy: persistence E/Qw/Qa, retention, quota, `MinBookies` (writes Meta and the local quota cache; Create reads the cache, [07 §4.1](./07-multitenancy.md)) |
| `DELETE .../namespaces/{tenant}/{ns}` | Delete ns (409 if topics/ownership remain; `?force=true` cascades) |
| `PUT .../topics/{topic}` | Create logical topic (default N=1, physical `{topic}-partition-0`) |
| `PUT .../topics/{topic}/partitions?n=N` | Persist partition metadata and ensure `{topic}-partition-{0..N-1}` (N≥1); shrink of N is refused |
| `GET .../topics/{topic}/partitions` | Read partition count `{ "partitions": N }` (missing meta → `1`) |
| `DELETE .../topics/{topic}` | Delete all physical partition indexes under the logical topic and clear `part/`; or delete `{topic}-partition-{i}` directly |
| `GET .../topics/{topic}/stats` | Throughput summary, backlog, owner, chain length (no full ledger list) |
| `GET .../topics/{topic}/internalStats` | Per-topic ordered `ledgers[]` (Pulsar stats-internal; on demand) |
| `GET .../brokers` | NodeStore list |
| `POST .../bundles/{id}/unload` | Graceful Unload |
| `POST .../bundles/{id}/load?broker=` | Directed migrate-in (optional) |
| `GET .../ledgers/orphans` | Collaborate with [22](./22-orphan-gc.md) reports |
| `POST .../ledgers/{id}/delete` | Ops force delete (dangerous; needs second confirmation) |

Lookup is **not** Admin; Client/Proxy use wire-protocol Lookup.

## 3. With Ownership

Unload/Load **must** go through Ownership CAS + epoch; Admin must not “only change local map” and claim ownership move succeeded.

## 4. Phases

| Phase | Deliverable |
|---|---|
| M1 | unload/load, topic CRUD minimal HTTP |
| M2 | stats, quota, orphan/MarkOrphan, **bundle density**, LoadManager RPC |
| M3 | offload trigger, Standby assign/promote query |

## 5. Acceptance

1. After Unload, old Owner rejects writes; Lookup points at new Owner.  
2. No token → reject Admin.  
3. Delete topic does not leave forever-OPEN Index tails.  

---

## 6. Console (Web UI + BFF)

Human topology view and click-ops entry; **does not** replace Broker Admin as the semantic authority. Implementation: `crates/om-console` + `bins/om-console` (binary `om-console`) + `web/console` ([35](./35-component-roles.md) §6).

### 6.1 Auth

| Rule | Notes |
|---|---|
| Browser → BFF | Optional `OM_CONSOLE_TOKEN`; when set, require `Authorization: Bearer …` |
| BFF → Broker Admin | **Forward** the browser Bearer as-is (aligned with Broker `AUTH_TOKEN`) |
| Forbidden | Browser talking directly to each Broker Admin (CORS / multi-origin tokens) |

### 6.2 BFF aggregation API

| API | Semantics |
|---|---|
| `GET /api/v1/topology` | Topology JSON: Meta NodeStore brokers + optional env-decorated Proxy/Bookie/Oxia |
| `GET /api/v1/capabilities` | `{ implemented, gaps }` drives the UI; never fake gap requests |
| `GET /api/v1/catalog` | Resource catalog from Meta: tenants / ns policy / bundle ownership / topic indexes (not broker-scoped) |
| `ANY /api/v1/brokers/{brokerId}/admin/{*path}` | Reverse-proxy to that Broker Admin HTTP; UI routes writes to the owner or a chosen target |

Console nav: **Ledger is not a first-class resource**; chains live under Topic Internal; the **Orphan** page is MarkOrphan list + force-delete only (reachable from a Topic chain id).

BrokerNode stores wire `addr` only, **not** Admin HTTP; v1 **requires** `OM_CONSOLE_BROKER_ADMIN=id=http://host:8080,...`.

### 6.3 Implemented vs §2 (Console capabilities)

| §2 / ops surface | Status |
|---|---|
| Unload (ns/bundle) | **Implemented** |
| Standby assign / promote | **Implemented** |
| health / stats / metrics / load alerts / drain / scale-in-check | **Implemented** |
| `GET/PUT /admin/v1/bookies/create-highwater` | **Implemented** (Create high-water; PUT must not go below live `bookieWritable`; lower after planned Bookie scale-in, [07 §4.1](./07-multitenancy.md)) |
| `PUT` / `DELETE` tenants | **Implemented** (Meta `tenant/{t}`; DELETE empty tenant; `?force=true` cascades topics/ownership/ns policy) |
| `PUT` / `DELETE` namespaces | **Implemented** (durable `ns/policy/{tenant}/{ns}`; DELETE empty ns; `?force=true` cascades topics/ownership; after `MinBookies` PUT, local Create reads the quota cache; other Brokers refill on trim, Unload not required) |
| `PUT/DELETE` topics | **Implemented** (PUT=ensure/load; DELETE closes open + deletes Index; non-empty chain requires `.../force` or prior trim) |
| Topic partitions ensure / GET meta / orphan reconcile | **Implemented** (Meta `part/`; PUT refuses shrink) |
| `GET .../topics/{topic}/stats` | **Implemented** (owner + chain length + open LAC + local load; not full throughput histograms; **no** full `ledgerIds`) |
| `GET .../topics/{topic}/internalStats` | **Implemented** (on-demand ordered `ledgers[]`; entries/size pending OL) |
| `GET /api/v1/catalog` topics | **Summary**: `ledgerCount` + `openLedgerId` (Pulsar-style list; no embedded chain) |
| `GET .../brokers` | **Implemented** (NodeStore); Console topology may still synthesize via Meta |
| `POST .../load` | **Implemented** (local Acquire); `?broker=` → **Admin HTTP forward** to peer local load (NodeStore `admin_http`; `X-OM-Load-Forwarded` anti-loop) |
| Topic PUT placement | **Implemented**: non least-loaded → **409** JSON `preferredBroker` / `preferredAddr` (Console may hop/retry) |
| `GET .../ledgers/orphans` | **Implemented** (OL MarkOrphan list) |
| `POST .../ledgers/{id}/delete` | **Implemented** (`?confirm=delete`; via OL Client Delete; no disk scan) |

`GET /api/v1/capabilities` `gaps` is empty once the §2 minimum surface lands; cross-broker Load / automatic orphan reconcile remain later milestones — **must not** pretend delivery in the UI. Automatic trim scheduling is in [41](./41-trim.md).  
