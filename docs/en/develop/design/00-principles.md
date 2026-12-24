# Design principles: sound · self-healing · scalable

> Language: [中文](../develop/design/00-principles.md) | **English**

These rules constrain every detailed chapter. Any component that violates them is a design defect.

**Delivery**: Every capability written under `docs/zh/develop/design/*` must ship; milestones may stage work, but must not cut items as “non-goals / optional.”

**Four architecture goals** (HA · high concurrency · strong consistency · user-transparent failure/ops): contracts, mechanism map, and “what we do not promise” live in **[34-architecture-goals.md](./34-architecture-goals.md)**. This document is hard constraints and checklists; 34 is goal-level acceptance. On conflict: **consistency / anti-split-brain > hiding the failover window**; **do not move historical message bodies > feeling “scale-out done”**; **honest semantics > transparency slogans**.

**Rationale mandate**: role / flow / component / feature designs must include rationale (problem, choice, alternatives rejected, cost, acceptance) — see **[37-design-rationale.md](./37-design-rationale.md)**. No freeze without rationale.

## 1. Three hard constraints

| Constraint | Meaning | Anti-pattern (forbidden) |
|---|---|---|
| **Compute/storage split** | Message bodies live only in LedgerStore; Brokers are disposable/movable | Broker-local message WAL as authority |
| **Fault self-heal** | After a single-process failure, the cluster restores service and consistency in finite automatic steps without manual data copies | Must hand-copy ledger directories after crash |
| **Online scale-out** | Add Broker / Meta shard / Bookie without outage; **moving historical message bodies is not a required path** | Scale-out forces full replica rebalance |

## 2. Self-heal layers

```text
L0 in-process     retry, timeout, backpressure, reconnect
L1 in-component   Fence/Recover, CAS conflict re-read, lease expiry reclaim
L2 in-cluster     Ownership migrate, Meta shard migrate retry, AutoRecovery repair
L3 human          Only: DC-scale disaster, metadata corruption repair tools from bugs
```

Design requirement: common failures stop at **L0–L2**; L3 must have runbooks but must not be day-to-day dependency.

## 3. Failure model (design defaults)

Assume and handle:

1. Broker crash / OOM / network partition  
2. Bookie crash, read-only disk, slow disk  
3. Metadata single-shard leader change, brief unavailability  
4. Network: loss, delay, half-open connections  
5. Clocks: drift allowed; **leases/timeouts use logical/server time**, not strong client wall-clock sync  
6. Old primary “zombie”: after heal, old owner/writer keeps sending → must be rejected by epoch/fence  

Not required yet (later chapters OK): Byzantine malice, cross-continent sync replication with strong consistency.

## 4. Self-heal checklist (every component)

1. **Detect**: who notices? timeout / heartbeat / audit?  
2. **Isolate**: how stop the old role from writing successfully?  
3. **Converge**: how get a unique authoritative state (CAS / fence / recover)?  
4. **Resume**: how does the new role restore service? RTO order of magnitude?  
5. **Data**: lose acknowledged messages? possible duplicates? (at-least-once / exactly boundaries)  
6. **Storm**: can recovery cause retry/repair avalanches? rate limit / delay?

## 5. Scale-out checklist (every component)

1. **How does parallelism rise after adding nodes?** (other keys / new ledgers / new bundles)  
2. **Move historical data?** Default: do not move message bodies.  
3. **Client behavior in the migrate window?** `ErrRetry` / redirect / block caps.  
4. **Hotspots**: single key / ledger / bundle too hot? (logical partition split, not disk move)  
5. **Metadata growth**: shard/bundle count caps and governance.

## 6. Default consistency tiers

| Object | Consistency |
|---|---|
| Acknowledged Produce | Durable on `Qa` replicas; tolerate permanent loss of `Qa-1` bookies without losing **acked** data |
| Ownership | Linearizable CAS; at most one primary |
| Ledger tail | After Recovery, global same `lastEntryId` |
| Cursor | Durable position; crash window may redeliver |
| Lookup cache | Brief staleness OK + NotOwner correction |

## 7. Doc map (layered; numbers ≠ read order)

**Hub**: [README.md](../../zh/README.md) · **Organization**: [language hub](../../../README.md) · **design index**: [README.md](./README.md).

| Layer | Highlights in this tree |
|---|---|
| **L1** | This doc · [34](./34-architecture-goals.md) · [37](./37-design-rationale.md) |
| **L2** | [architecture.md](../architecture.md) · [35](./35-component-roles.md) · [13](./13-flows-and-diagrams.md) · [29](./29-architecture-spec-catalog.md) |
| **L3-A Storage** | [01](./01-ledger.md) [03](./03-autorecovery.md) [10](./10-ledger-write-path.md) [11](./11-ledger-recovery-deep.md) [17](./17-storage-vs-bookkeeper.md) [19](./19-open-ledger-integration.md) [20](./20-broker-openledger-contract.md) [24](./24-offload.md) |
| **L3-B Metadata/ownership** | [02](./02-metadata.md) [05](./05-routing-bundle.md) [06](./06-fencing-consistency.md) [09](./09-broker-lifecycle.md) [22](./22-orphan-gc.md) [27](./27-dual-meta-ops.md) |
| **L3-C Subscription/dispatch** | [04](./04-cursor-subscription.md) [07](./07-multitenancy.md) [18](./18-dispatch-modes.md) |
| **L3-D Client/ingress** | [08](./08-client-backpressure.md) [14](./14-proxy.md) [21](./21-wire-protocol.md) [23](./23-producer-idempotency.md) |
| **L3-E Availability advanced** | [12](./12-cross-failure-scenarios.md) [15](./15-availability-failover-window.md) [16](./16-warm-standby.md) [26](./26-standby-wire.md) |
| **L3-F Control plane** | [25](./25-admin-api.md) |
| **L4 Gates** | [28](./28-design-audit-requirements.md) [30](./30-engineering-quality.md) [31](../../zh/test/31-test-strategy.md) [32](./32-operations.md) [33](./33-customer-usage.md) [36](./36-production-grade-bar.md) [42](./42-dev-test-release.md) |
| **L5 How-to** | [README.md](../../zh/usage/ops/README.md) · [README.md](../../zh/usage/user/README.md) · [local-k8s.md](../../zh/test/deploy/local-k8s.md) |
