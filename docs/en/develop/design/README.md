# Design document catalog (L1–L4)

> Language: [中文](../develop/design/README.md) | **English**

**Hub**: [README.md](../../zh/README.md) (layered navigation).  
**Organization**: [language hub](../../../README.md).  
This page only indexes `docs/zh/develop/design/*`: **number ≠ reading order**; progress by layer and domain.

Reviews are based on the chapters in this catalog plus [architecture.md](../architecture.md). Chat conclusions must land in the body.

---

## Reading progression (within design)

```text
L1  00 → 34 → 37
L2  (back to architecture overview) → 35 → 13 → 29
L3  pick by domain A→F (tables below)
L4  28 → (dev 30 / test 31 / ops 32 / customer 33 / process 42) → 36
```

---

## L1 · Hard constraints and goals

| No. | Doc | Content |
|---|---|---|
| 00 | [00-principles.md](./00-principles.md) | Three hard constraints; self-heal / scale checklists; consistency tiers |
| 34 | [34-architecture-goals.md](./34-architecture-goals.md) | High availability / high concurrency / strong consistency / user-transparent |
| 37 | [37-design-rationale.md](./37-design-rationale.md) | Mandatory five-question rationale; role / flow / component / feature master tables |

---

## L2 · Map docs (within design)

| No. | Doc | Content |
|---|---|---|
| 35 | [35-component-roles.md](./35-component-roles.md) | Component role functions |
| 13 | [13-flows-and-diagrams.md](./13-flows-and-diagrams.md) | Flows and design-diagram catalog |
| 29 | [29-architecture-spec-catalog.md](./29-architecture-spec-catalog.md) | Spec catalog: problem → solution |

System narrative overview lives at `[architecture.md](../architecture.md)` (L2, outside this directory).

---

## L3 · Domain chapters (by domain)

### A · Storage and ledgers

| No. | Doc |
|---|---|
| 01 | [01-ledger.md](./01-ledger.md) |
| 03 | [03-autorecovery.md](./03-autorecovery.md) |
| 10 | [10-ledger-write-path.md](./10-ledger-write-path.md) |
| 11 | [11-ledger-recovery-deep.md](./11-ledger-recovery-deep.md) |
| 17 | [17-storage-vs-bookkeeper.md](./17-storage-vs-bookkeeper.md) |
| 19 | [19-open-ledger-integration.md](./19-open-ledger-integration.md) |
| 20 | [20-broker-openledger-contract.md](./20-broker-openledger-contract.md) |
| 24 | [24-offload.md](./24-offload.md) |
| 41 | [41-trim.md](./41-trim.md) |

### B · Metadata and ownership

| No. | Doc |
|---|---|
| 02 | [02-metadata.md](./02-metadata.md) |
| 05 | [05-routing-bundle.md](./05-routing-bundle.md) |
| 06 | [06-fencing-consistency.md](./06-fencing-consistency.md) |
| 09 | [09-broker-lifecycle.md](./09-broker-lifecycle.md) |
| 22 | [22-orphan-gc.md](./22-orphan-gc.md) |
| 27 | [27-dual-meta-ops.md](./27-dual-meta-ops.md) |

### C · Subscription and dispatch

| No. | Doc |
|---|---|
| 04 | [04-cursor-subscription.md](./04-cursor-subscription.md) |
| 07 | [07-multitenancy.md](./07-multitenancy.md) |
| 18 | [18-dispatch-modes.md](./18-dispatch-modes.md) |
| 40 | [40-nondurable-reader.md](./40-nondurable-reader.md) (**GAP**) |

### D · Client and entry

| No. | Doc |
|---|---|
| 08 | [08-client-backpressure.md](./08-client-backpressure.md) |
| 14 | [14-proxy.md](./14-proxy.md) |
| 21 | [21-wire-protocol.md](./21-wire-protocol.md) |
| 23 | [23-producer-idempotency.md](./23-producer-idempotency.md) |

### E · Availability advanced

| No. | Doc |
|---|---|
| 12 | [12-cross-failure-scenarios.md](./12-cross-failure-scenarios.md) |
| 15 | [15-availability-failover-window.md](./15-availability-failover-window.md) |
| 16 | [16-warm-standby.md](./16-warm-standby.md) |
| 26 | [26-standby-wire.md](./26-standby-wire.md) |

### F · Control plane

| No. | Doc |
|---|---|
| 25 | [25-admin-api.md](./25-admin-api.md) |

---

## L4 · Engineering gates

| No. | Doc | Role |
|---|---|---|
| 28 | [28-design-audit-requirements.md](./28-design-audit-requirements.md) | Auditor |
| 30 | [30-engineering-quality.md](./30-engineering-quality.md) | Developer |
| 31 | [31-test-strategy.md](../../zh/test/31-test-strategy.md) · [31-under-traffic-matrix.md](../../zh/test/31-under-traffic-matrix.md) | Tester / under-traffic inventory |
| 32 | [32-operations.md](./32-operations.md) | Operator |
| 33 | [33-customer-usage.md](./33-customer-usage.md) | Customer |
| 36 | [36-production-grade-bar.md](./36-production-grade-bar.md) | All-role production bar |
| 42 | [42-dev-test-release.md](./42-dev-test-release.md) | Development / test / release (OM, OL, all related libraries) |

---

## L5 pointers (bodies not under design/)

| Path | Content |
|---|---|
| [31-test-strategy.md](../../zh/test/31-test-strategy.md) | Five test layers and fault strategy |
| [31-under-traffic-matrix.md](../../zh/test/31-under-traffic-matrix.md) | Under-traffic types / cases / run status |
| [README.md](../../zh/usage/ops/README.md) | Runbooks |
| [README.md](../../zh/usage/user/README.md) | Usage guides |
| [local-k8s.md](../../zh/test/deploy/local-k8s.md) | Local K8s |

---

## Number quick lookup (flat, jump-only)

Use when searching by filename; **day-to-day, follow the layered tables above**.

| 00–09 | 10–19 | 20–29 | 30–37 |
|---|---|---|---|
| Principles · Ledger · Meta · AR · Cursor · Bundle · Fence · Tenancy · Client · Lifecycle | Write path · Recover · Combined faults · **Flow diagrams** · Proxy · Availability · Standby · vsBK · Dispatch · OL integration | Contract · Protocol · Orphan · Idempotency · Offload · Admin · Standby wire · Dual Meta · **Audit** · **Spec catalog** | Dev four qualities · Test · Ops · Customer · **Four goals** · **Component roles** · **Production bar** · **Rationale** |
