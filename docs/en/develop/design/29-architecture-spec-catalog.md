# Architecture design specification catalog

> Language: [中文](../develop/design/29-architecture-spec-catalog.md) | **English**

This doc answers: **what specs architecture design follows, which ones exist, what problems they solve, how they solve them, and what industry references apply**.  
How audits accept these specs: [28](./28-design-audit-requirements.md).

---

## 1. Spec layering (what we follow)

Not a single RFC, but executable layered specs in this repo; upper layers constrain lower ones. On conflict, upper layers and “authority placement” chapters win.

| Layer | Doc | Governs |
|---|---|---|
| **Hard constraints** | [00-principles.md](./00-principles.md) | Compute/storage separation, fault self-healing, online scale-out without moving historical message bodies; L0–L3; fault model; default consistency tiers |
| **Architecture four goals** | [34-architecture-goals.md](./34-architecture-goals.md) | High availability / high concurrency / strong data consistency / fault·ops transparent to users; conflict priority and non-promises |
| **Component roles** | [35-component-roles.md](./35-component-roles.md) | Each component/role’s functions, do·don’t, authoritative state, collaboration and forbidden edges |
| **Goals and delivery** | [architecture.md](../architecture.md) §1 | Stateless Broker, external shardable Meta, ledger primary store, Proxy, four subscriptions, AR, two-phase availability; designed ⇒ do |
| **Consistency tiers** | 00 §6; 34 §3 | Qa durability, Ownership linearization, Recover unique tail, Cursor at-least-once, Lookup may be stale |
| **Domain chapters** | `design/01`–`27` | Ledger / Meta / Cursor / Bundle / Fence / Proxy / dispatch / OL contract / protocol / GC / idempotency / Offload / Admin… |
| **Primary-store alignment** | [17](./17-storage-vs-bookkeeper.md), [19](./19-open-ledger-integration.md), [20](./20-broker-openledger-contract.md) | Isomorphic with BK/Pulsar; OL self-manages LedgerMeta/AR; Broker only orchestrates |
| **Audit specs** | [28](./28-design-audit-requirements.md) | Six-dimension review, propagation check, result-correctness judgment, freeze gates |
| **Dev four qualities** | [30](./30-engineering-quality.md) | Perf / availability / robustness / reuse; PR checklist |
| **Test five layers** | [31](../../zh/test/31-test-strategy.md) | Unit / flow / integration / fault / stress; division with O* |
| **Ops specs** | [32](./32-operations.md); [README.md](../../zh/usage/ops/README.md) | Install / deploy / scale / drill / observe / recover; Runbooks |
| **Customer usage** | [33](./33-customer-usage.md); [README.md](../../zh/usage/user/README.md) | External docs, semantic honesty, SDK default behavior |
| **Production-grade bar** | [36](./36-production-grade-bar.md) | Six-role outputs must be production-grade; skeleton→formal rules; production HA master gate |
| **Dev / test / release** | [42](./42-dev-test-release.md) | Branches, test gates, SemVer, compatibility matrix, RC and GA for OM, OL, and related libraries |
| **Rationale** | [37](./37-design-rationale.md) | Role/flow/component/feature mandatory five questions; no rationale → no freeze |

Architects must day-to-day obey: **00 three hard constraints + architecture delivery boundary + each chapter’s invariants**; changing invariants requires audit propagation (28 §4).

---

## 2. Spec inventory: problem → solution → authoritative chapter

| Problem | How the spec decides | How it is solved | Authoritative chapters |
|---|---|---|---|
| Broker scale-out/crash requires moving message disks | Compute/storage separation | Messages only on Bookie; Broker only migrates Ownership | 00, architecture |
| Dual-primary write disorder/fork | Single writer + epoch + Fence | Lease/Promote CAS → Fence → Recover → new ledger → Ready before write | 06, 09, 11, 16 |
| Confirmed message loss | Qa durability + Journal fsync | Receipt only after Qa; AR under-replication; second loss ≥Qa is accepted risk | 00, 10, 03, 12 |
| Topic needs logical log and rollable ledgers | ManagedLedger = **id chain** | OM `LedgerIndex` only chain; per-ledger detail in OL | 01, 02, 19 |
| OM Meta and OL Meta not atomic | Forbid cross-system single CAS | **Three-step ledger roll** + MarkOrphan + GC | 02 §3.1, 22 |
| Meta becomes global bottleneck | Sharded KV + per-key CAS | Oxia/OpenKV; cross-key parallel; cursor batched flush | 02, architecture §5 |
| Clients fear Broker address storms | Proxy default entry | Lookup/forward; retries absorb ownership switches | 14, 21, 08 |
| Crashes have unavailability windows | Admit + compress; “transparent ≠ zero errors” | Drain/retry/idempotency/lease/roll → Warm Standby; honest user docs | 15, 16, 34, 33 |
| Four-goal slogans with no acceptance | 34 contracts per object | HA/concurrency/consistency/transparent each have mechanism maps and bans | 34 |
| Flows only in chat | 13 catalog registration | New flows must have catalog row + diagram; cross-doc diagrams in 13 §19 | 13 |
| Component duties as oral agreement | 35 role contracts | Do/don’t/authority/collab registered; OM↔OL forbidden edges | 35, 19 |
| Multi-consumer semantics | Four modes mandatory | Exclusive / Failover / Shared / Key_Shared | 18, 04 |
| Hot/cold data | Hot path forbids direct object-store write | CLOSED Offload; location in OL | 24, 20 |
| Duplicates after ownership switch | Staged idempotency | M2 same Owner; M3 Meta across switch; honest user-doc promises | 23, 33, user/ |
| Per-Send frame overhead; hard to match Kafka client batch | Client coalesce → **same-entry pack** | `BatchSend` → 1×Append + `batchIndex`; pipeline uses 1 slot | 21, 10, 33, user/produce |
| Traffic tags / trace ids cannot persist with the message | Message header + properties **pass through end-to-end and persist** | Send/BatchSend/Message carry partitionKey / orderingKey / properties; ledger envelopes OMH1/OMB2; legacy raw/OMB1 stay readable | 21, 14, 33, user/produce, user/consume |
| Packed consume split into N wire Messages; frame cost returns to message count | Broker delivers the packed entry **whole**; SDK **unpacks locally** | One packed `Message` (`numMessages` + `OMB1`/`OMB2`); `Receive` stays per message; Shared Acks by `batchIndex`; Acks grouped 100 ms / 1000 msgs by default | 21, 18, 08, 33, user/consume |
| Poison messages redeliver forever and stall consume | **Client-side DLQ, off by default** | Pre-create DLQ topic; when on, SDK subscribes DLQ, writes overflow, then Acks original; `requireExisting` | 18 §5.1, 21, 33, user/consume |
| Unlinked ledger leaks | Orphan safety rules | MarkOrphan; forbid sample-delete; hang-back off by default | 22 |
| Consumed CLOSED ledgers keep disk | OM owner trim schedule | All cursors past + retention; unlink Index then OL Delete | 41, 04 |
| Dual-Meta ops blind spots | Reconcile + per-face faults | Full-ref export; C13–C15; runbook | 27, 32 |
| Blast radius too large | LoadManager M2 bar | Semi-auto Unload + density caps | 05 |
| New ledgers overload survivors after multi-bookie loss | Create writable floor | writable ≥ max(E, min_bookies, high-water ratio); OPEN ledgers keep writing while Qa holds | 07, 20 |
| Ops can only hand-write curl | Admin HTTP as published contract; **service only on Broker** | `om-admin` freezes paths (contract crate, not a service); `omctl` / Proxy only consume the contract and target Broker Admin | 25, 35 |
| HA narrative only, cannot on-call | Ops specs + Runbook gates | Detect→isolate→recover; alerts must link handbooks; no handbook ⇒ no production-HA claim | 32, ops/ |
| Integration requires reading internal design | Customer usage specs + user docs | Send/receive possible from docs/user+SDK alone; forbid fake exactly-once | 33, user/ |

---

## 3. Industry references

| Reference | What we align with | Deliberate differences |
|---|---|---|
| **Apache Pulsar** | Compute/storage separation, Bundle Ownership, ManagedLedger, four subscriptions, Proxy, external Cursor | Control plane in-house; primary store not bound to official BK |
| **Apache BookKeeper** | Ledger, E/Qw/Qa, LAC, Fence/Recover, AutoRecovery, storage-side Meta | **open-ledger** (Rust); **BK protocol compatibility not required** |
| **Kafka** (contrast) | Partition single leader, durability intuition | **Not** broker-local log as authority; scale-out default does not move historical message bodies |
| **Oxia / sharded Meta** | Replace ZK single-ensemble carrying all metadata | Business Meta defaults to Oxia; can switch OpenKV |
| **Pulsar Tiered Storage** | Offload after seal | Fields and paths in OL; state machine in 24 |

**One line**: semantic specs ≈ Pulsar compute plane + BookKeeper storage plane; engineering specs = dual repos (open-message + open-ledger) + in-house wire protocol `OM`.

Terminology table: [architecture §1.3](../architecture.md).

---

## 4. How architects use this catalog

1. First fix **authority placement** (who writes which Meta)—§2 table + [19](./19-open-ledger-integration.md)  
2. Then write state machines/sequences; forbid cross-system atomic fantasies  
3. Self-check self-heal and scale-out with [00 §4/§5](./00-principles.md)  
4. On conclusion changes, do [28 §4](./28-design-audit-requirements.md) propagation check  
5. Submit to audit; dev/test/ops/customer may veto via codeable/testable/operable/integrable criteria  

Reading order (same as [README.md](../../zh/README.md)): **L1** `00`→`34`→`37` → **L2** `architecture`→`35`→`13`→`29` → **L3** by domain (see [README](./README.md)) → **L4** `28`… → **L5** plan/ops/user (see [design/README L5](./README.md)).

---

## 5. Relation to audit and roles

| Doc | Relation |
|---|---|
| [28](./28-design-audit-requirements.md) | Audit whether “these specs are written correctly and self-consistent” |
| [28 §6.1](./28-design-audit-requirements.md) | How to judge that audit conclusions themselves are correct |
| [36-production-grade-bar.md](./36-production-grade-bar.md) | Production-grade exit gates |
