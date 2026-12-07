# Admin / control-plane API (thin chapter)

> Language: [中文](../../design/25-admin-api.md) | **English**

Upstream: [05-routing-bundle.md](./05-routing-bundle.md), [09-broker-lifecycle.md](./09-broker-lifecycle.md), [07-multitenancy.md](./07-multitenancy.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Ops/CI need controlled Unload and topic create; cannot SSH-edit Meta |
| Choice | Separate HTTP Admin + M2 LoadManager gRPC; auth independent |
| Rejected | Admin on Client hot-path frames; only change local map pretending ownership moved |
| Cost | Extra API surface |
| Acceptance | After Unload old owner rejects writes; no token → reject |

## 1. Channels

| Channel | Use |
|---|---|
| HTTP Admin (Broker or standalone admin) | Ops, CI, console |
| Internal gRPC (**M2 must do**) | LoadManager ↔ Broker ([05](./05-routing-bundle.md) §6) |

**Does not** use Client binary hot-path frames ([21](./21-wire-protocol.md)); Admin auth is independent (mTLS / token).

## 2. Resource surface (minimal set)

| API | Semantics |
|---|---|
| `PUT /admin/v1/tenants/{t}` | Create tenant |
| `PUT .../namespaces/{ns}` | Policy: persistence E/Qw/Qa, retention, quota |
| `PUT .../topics/{topic}` | Create logical topic / partitions |
| `DELETE .../topics/{topic}` | Close writes → wait cursors → trim → delete Index |
| `GET .../topics/{topic}/stats` | Throughput, backlog, owner |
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
