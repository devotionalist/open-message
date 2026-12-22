# Admin / control-plane API (thin chapter)

> Language: [中文](../develop/design/25-admin-api.md) | **English**

Upstream: [05-routing-bundle.md](./05-routing-bundle.md), [09-broker-lifecycle.md](./09-broker-lifecycle.md), [07-multitenancy.md](./07-multitenancy.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Ops/CI need controlled Unload and topic create; cannot SSH-edit Meta |
| Choice | **Admin HTTP service lives only on the Broker process** (`ADMIN_ADDR`); separate from Client hot-path frames; LoadManager↔Broker uses Admin HTTP forward (aligned with [05](./05-routing-bundle.md)); auth independent. `crates/om-admin` publishes the contract and client only — **not** a cluster service |
| Rejected | Admin on Client hot-path frames; only change local map pretending ownership moved; **dedicated LoadManager gRPC**; a standalone Admin service for `omctl` / Proxy (Unload/drain/local stats still have to run on Broker; extra hop with no new authority) |
| Cost | Extra API surface; ops must reach each Broker Admin |
| Acceptance | After Unload old owner rejects writes; no token → reject |

## 1. Channels

| Channel | Use |
|---|---|
| HTTP Admin (**Broker process only**) | Ops, CI, `omctl`, load forward |
| Client / Bookie hot path | **Not** Admin; see [21](./21-wire-protocol.md), OL `bookie-wire` |

**Decided**: there is no separate Admin process in the cluster. Each Broker serves local Admin HTTP on `ADMIN_ADDR`; cross-broker Load is forwarded to the peer Broker Admin. `omctl` / Proxy / CI all target Broker Admin bases.

**Does not** use Client binary hot-path frames ([21](./21-wire-protocol.md)); Admin auth is independent (mTLS / token). Meta (Oxia) protocols are unchanged.

**Published contract**: path / JSON / query / auth headers live in `crates/om-admin`. Broker implements that contract; Proxy and `omctl` **only** depend on it. They **must not** depend on `om-broker` internals. Apps / SDKs still dial Proxy only; SDK `Connect` does not take an Admin URL; Admin is not a message entry. `GET /metrics` is Prometheus text on `OM_METRICS_ADDR` (default `:9091`; no Admin Bearer; cluster scrape only); Admin does **not** serve `/metrics`. `GET /admin/v1/stats` stays JSON.

Changing a path or field name is an ops-contract break and must update `om-admin`, Broker, Proxy, `omctl`, and this chapter together.

## 2. Resource surface (minimal set)

| API | Semantics |
|---|---|
| `PUT /admin/v1/tenants/{t}` | Create tenant |
| `DELETE /admin/v1/tenants/{t}` | Delete tenant (409 if children remain; `?force=true` cascades) |
| `PUT .../namespaces/{tenant}/{ns}` | Policy: persistence E/Qw/Qa, retention, quota, `MinBookies` (writes Meta and the local quota cache; Create reads the cache, [07 §4.1](./07-multitenancy.md)) |
| `DELETE .../namespaces/{tenant}/{ns}` | Delete ns (409 if topics/ownership remain; `?force=true` cascades) |
| `PUT .../topics/{topic}` | Create logical topic (default N=1, physical `{topic}-partition-0`) |
| `PUT .../topics/{topic}/partitions?n=N` | Persist partition metadata and ensure `{topic}-partition-{0..N-1}` (N≥1); shrink of N is refused. Each physical shard may hop to its bundle owner |
| `GET .../topics/{topic}/partitions` | Read partition count `{ "partitions": N }` (missing meta → `1`) |
| `DELETE .../topics/{topic}` | Delete all physical partition indexes under the logical topic and clear `part/`, that topic's `cur/` keys, schema, and `idem/`. With `force`, `OL Delete` each remaining chain id and `MarkOrphan` on failure. Or delete `{topic}-partition-{i}` directly |
| `DELETE .../topics/{topic}/subscriptions/{sub}` | Delete a durable subscription: stop the local dispatcher and delete the main cursor plus per-ledger AckSet keys. CloseConsumer does **not** take this path |
| `GET .../topics/{topic}/stats` | Throughput summary, `backlogMessages`, owner, chain length, cursor marks and per-subscription lag (no full ledger list). A logical name sums `{topic}-partition-{i}`; a physical leaf reports that shard only |
| `GET /admin/v1/namespaces/{tenant}/{ns}/stats` | Topic list and RED rollup for the namespace, plus quota backlog; cluster-merge by default |
| `GET /admin/v1/tenants/{tenant}/stats` | Namespace rollup for the tenant; cluster-merge by default (nested `namespaces[].scope=cluster`) |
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
| M2 | stats, quota, orphan/MarkOrphan, **bundle density**, LoadManager HTTP forward |
| M3 | offload trigger, Standby assign/promote query |

## 5. Acceptance

1. After Unload, old Owner rejects writes; Lookup points at new Owner.  
2. No token → reject Admin.  
3. Delete topic does not leave forever-OPEN Index tails.  

---

## 6. Implemented vs §2

The Admin HTTP **service lives only on Broker**. On-call and scripts use `omctl` (§7); paths live in `om-admin`.

| §2 / ops surface | Status |
|---|---|
| Unload (ns/bundle) | **Implemented** |
| Standby assign / promote | **Implemented** |
| health / stats / load alerts / drain / scale-in-check | **Implemented** (`/admin/v1/stats` stays JSON) |
| `GET /metrics` | **Implemented** on Broker `OM_METRICS_ADDR` (Prometheus text; not on Admin) |
| `GET /metrics/topics` | **Implemented** on the same metrics listen; `tenant`/`namespace`/`topic` labels; includes per-topic ledger chain length / OPEN id / OPEN LAC |
| `GET/PUT /admin/v1/bookies/create-highwater` | **Implemented** (Create high-water; PUT must not go below live `bookieWritable`; lower after planned Bookie scale-in, [07 §4.1](./07-multitenancy.md)) |
| `PUT` / `DELETE` tenants | **Implemented** (Meta `tenant/{t}`; DELETE empty tenant; `?force=true` cascades topics/ownership/ns policy) |
| `PUT` / `DELETE` namespaces | **Implemented** (durable `ns/policy/{tenant}/{ns}`; DELETE empty ns; `?force=true` cascades topics/ownership; after `MinBookies` PUT, local Create reads the quota cache; other Brokers refill on trim, Unload not required) |
| `PUT/DELETE` topics | **Implemented** (PUT=ensure/load; DELETE closes open + deletes Index, cursors, schema, and idem; with `force`, OL Delete each chain ledger and MarkOrphan on failure; non-empty chain requires `.../force` or prior trim) |
| `DELETE .../subscriptions/{sub}` | **Implemented** (deletes the durable cursor; a logical name expands physical partitions) |
| Topic partitions ensure / GET meta / orphan reconcile | **Implemented** (Meta `part/`; PUT refuses shrink) |
| `GET .../topics/{topic}/stats` | **Implemented** (owner + chain length + open LAC + local load + produce/consume counters + unacked + `backlogMessages` + cursor marks and per-subscription lag; a logical name sums `{topic}-partition-{i}`; not full throughput histograms; **no** full `ledgerIds`; hops to Owner Admin when this Broker is not owner and has not loaded the topic) |
| `GET .../namespaces/{tenant}/{ns}/stats` | **Implemented** (topic list and RED; `?local=true` is this Broker only) |
| `GET .../tenants/{tenant}/stats` | **Implemented** (namespace rollup; `?local=true` is this Broker only; after cluster merge, top-level and nested namespace `scope` are both `cluster`) |
| `GET .../topics/{topic}/internalStats` | **Implemented** (on-demand ordered `ledgers[]`; logical names expand physical partitions; entries/size pending OL) |
| `GET .../brokers` | **Implemented** (NodeStore) |
| `POST .../load` | **Implemented** (local Acquire); `?broker=` → **Admin HTTP forward** to peer local load (NodeStore `admin_http`; `X-OM-Load-Forwarded` anti-loop) |
| Topic PUT placement | **Implemented**: non least-loaded → **409** JSON `preferredBroker` / `preferredAddr` (clients may hop/retry). Multi-partition create forwards each physical shard to its owner |
| `GET .../ledgers/orphans` | **Implemented** (OL MarkOrphan list) |
| `POST .../ledgers/{id}/delete` | **Implemented** (`?confirm=delete`; via OL Client Delete; no disk scan) |

Cross-broker Load remains later. After start, Broker periodically runs a full Index∪prepared reconcile and MarkOrphans aged unreferenced OL ledgers; the per-topic candidate reconcile Admin API stays. Automatic trim scheduling is in [41](./41-trim.md).

---

## 7. Ops CLI (`omctl`)

Scriptable ops client for on-call and automation. Speaks published Admin HTTP and Broker `/metrics`. In-repo tool crate `bins/omctl`, depends on `om-admin`, and targets Broker Admin bases plus the metrics listen.

| Item | Convention |
|---|---|
| Binary | `omctl` (`bins/omctl`) |
| Target | `--admin` or `OM_ADMIN_URL`, default `http://127.0.0.1:8080`; `omctl metrics` uses `--metrics` or `OM_METRICS_URL`, default `http://127.0.0.1:9091` |
| Auth | `--token` or `AUTH_TOKEN`, same Bearer as Broker; metrics scrape has no Bearer |
| Output | `--output json` (default) or `text`; non-2xx prints the body and exits non-zero |
| Scope | health/stats, brokers, drain, scale-in-check, tenants/namespaces/policies (incl. `MinBookies`), topics, subscription delete, bundles, create-highwater, orphans, debug fault; `metrics` prints Prometheus text |
| Forbidden | SSH-edit Meta; dial Broker data plane; invent unpublished Admin paths; use as an application SDK |

Examples:

```bash
omctl --admin http://127.0.0.1:8080 --token "$AUTH_TOKEN" health
omctl --metrics http://127.0.0.1:9091 metrics
omctl namespaces create public default --min-bookies 3 --persistence-e 3 --persistence-qw 3 --persistence-qa 2
omctl topics stats public/default/orders
omctl namespaces stats public default
omctl tenants stats public
omctl bookies set-create-highwater --writable-highwater 6
```  
