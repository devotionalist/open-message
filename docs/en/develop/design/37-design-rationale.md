# Design rationale (mandatory)

> Language: [中文](../develop/design/37-design-rationale.md) | **English**

**Decided**: every **role design, flow design, component design, and feature design** must include a **rationale** in authoritative docs; without it, must not freeze and must not mark production-grade complete ([36](./36-production-grade-bar.md)).  
Chat “because…” does not count; it must land in `docs/zh/develop/design/*` / `architecture` / `docs/user` (external semantics) at the matching place.

Audit dimension: [28 §3.1](./28-design-audit-requirements.md).  
Goal alignment: [34](./34-architecture-goals.md); hard constraints: [00](./00-principles.md).

---

## 0. Scope

| Category | What counts as “one design” | Where rationale lives |
|---|---|---|
| **Responsibility boundaries** | Who does / does not in components/flows | [35](./35-component-roles.md); cross-role gates in L4 |
| **Roles (within components)** | Proxy, Owner, Standby, AR, each Store… | [35](./35-component-roles.md) each role includes “why it exists”; chapters may deepen |
| **Flows** | Every ID in [13](./13-flows-and-diagrams.md) catalog | This section or matching chapter “why sound” + diagram |
| **Components** | Broker, Meta, Bookie, SDK… | Component chapter §“Why sound”; summary may be in 35 |
| **Features** | Chapter capabilities (idempotency, Offload, four modes…) | That chapter §“Why sound”; cross-chapter features in 29 problem→solution table |

---

## 1. Minimum rationale template (must be checkable)

Each design body must be able to answer (heading may be “Why sound” or equivalent):

```text
1. Problem to solve (if not done, who hurts, what breaks)
2. Why this option (which of 00 hard constraints / 34 four goals)
3. Explicitly rejected alternatives (at least 1) and why rejected
4. Cost and accepted risks (windows, duplicates, ops burden, etc.)
5. How to accept that “soundness holds” (tests/drills/invariants; may point to scenario IDs)
```

**Fail examples**: only “refer to Pulsar” with no problem; mechanisms only, no cost; no rejected alternative.

**Pass intuition**: a reader can judge without reading implementation “why not dual-primary / why not move disks / why Proxy is mandatory.”

---

## 2. Specialized requirements by object type

### 2.1 Role design

| Role class | Must answer |
|---|---|
| Component roles | If this role did not exist, who would wrongly take the duty? What edges are forbidden? |

### 2.2 Flow design

| Must answer |
|---|
| Which invariant does this flow guard (single primary, Qa, unique tail, at-least-once…)? |
| How are half-step failures compensated (00 §4)? |
| How is user feel (transparent / retryable) explained (34 §4 / 33)? |

### 2.3 Component design

| Must answer |
|---|
| Where is authoritative state? Why not elsewhere? |
| How does parallelism rise on scale-out; are historical message bodies moved (00 §5)? |
| Does the OM/OL boundary violate [19](./19-open-ledger-integration.md)? |

### 2.4 Feature design

| Must answer |
|---|
| Milestone ownership and external promises honest (esp. idempotency)? |
| Orthogonal to existing features or overlapping? How is overlap resolved? |
| With the feature off by default, do hard constraints still hold? |

---

## 3. Relation to existing docs

| Existing habit | Status |
|---|---|
| Chapter `## 1. Why sound` (01–09 etc.) | **Keep and treat as the pass template**; new chapters must be equal or stronger |
| [29](./29-architecture-spec-catalog.md) problem→solution table | Feature/problem-level summary; **does not replace** full five questions in the chapter |
| [13](./13-flows-and-diagrams.md) | Every flow ID needs a rationale pointer (this section or chapter) |
| [35](./35-component-roles.md) | Every component role needs at least one sentence of “why it exists” |

Older chapters missing “Why sound”: list as audit Important; must not claim production-grade freeze for that chapter until filled.

---

## 4. Gates

| Gate | Condition |
|---|---|
| Design freeze | Every role/flow/component/feature in scope has rationale (this template’s five questions) |
| Audit 28 §3.1 | No rationale = finding on the rationale dimension |
| Production-grade 36 | “Complete” includes rationale; mechanism lists alone are not production-grade design |
| New PR (design) | Checklist includes “wrote why sound / listed rejected alternatives” |

---

## 5. Architect self-check

```text
[ ] New component role → 35 includes rationale
[ ] New flow → 13 registered + why this order/compensation
[ ] New component → chapter or 35 includes authority placement reason
[ ] New feature → chapter five questions + 29 table row (if new problem)
[ ] Rejected alternatives written; costs written; acceptance pointers written
```

Missing matching L4 gates → must not claim production-grade; see [36](./36-production-grade-bar.md).

---

## 6. Component-role rationale (summary; detail [35](./35-component-roles.md))

| Role | If absent | Why this function | Rejected alternative |
|---|---|---|---|
| **Proxy** | Address storms; hard to expose Owners; **add-partition must be user-transparent** | Unified entry + **partition routing fan-out**; no durable messages; no assign-order | “Stateless ⇒ no gateway”; “dumb transparent Proxy is enough”; “keep routing in SDK (recreate Producer when N grows)” |
| **Owner** | Dual-write forks | Single-writer ordering + Qa Receipt | Multi-active successful writes |
| **Standby** | Long cold-cut window | Warm-up shortens RTO; still Fence | Dual Primary |
| **ManagedLedger** | Business entangled with storage | Only orchestrates chain + assigns order; Meta in OL | Broker self-manages LedgerMeta |
| **OL Client/Bookie/AR** | No durability closed loop | Storage authority and under-replication repair | Rebuild AR inside Broker |
| **Ownership/Index/Cursor Store** | State dies with process | External, movable, shardable | Broker-local authoritative disk |
| **Dispatcher** | Four modes cannot unify | Multi-subscription semantics on one log | Separate storage per mode |
| **SDK** | Users self-write retries, error-prone | Default retry + idempotency fields | Bare protocol as default |
| **Admin/LoadManager** | Can only kill process to migrate | Controlled Unload/density; **Admin HTTP hosted only on Broker** | SSH-edit Meta; standalone Admin service that proxies back to Broker |
| **`om-admin` contract crate** | Proxy/CLI each copy paths and drift | Path/JSON/query published in one place; Broker implements, others consume; crate is not a cluster service | Clients depending on `om-broker` internals; treating the crate as a standalone Admin process |
| **`omctl`** | On-call can only hand-write curl; scripts stay unstable | Script client of published Admin; in-repo tool crate targeting Broker Admin | CLI writes Meta directly; move the Admin service off Broker |

---

## 7. Flow rationale (summary; diagrams in [13](./13-flows-and-diagrams.md))

| ID | Flow | Guards | Why this order | Rejected alternative |
|---|---|---|---|---|
| P1 | Produce | Receipt only after Qa | Lookup→Owner→Append→Qa; first load of a topic is singleflight | Succeed before Qa; parallel loads Fence each other's current OPEN ledger |
| C1 | Consume+Ack | Position external; permits backpressure | Push after Flow; Ack flushes Cursor | Push without permits |
| F1 | Cold ownership switch | At most one primary; unique tail | Lease→Acquire→Fence→Recover→Ready | Old primary keeps writing successfully |
| F2 | Drain/Unload | Planned nearly transparent | Stop writes before release | Default kill -9 |
| R1 | Fence+Recover | Globally same lastEntryId | OL algorithm authoritative | Broker guesses Bookie local tail |
| L1 | Ledger roll | Cross-system non-atomic, compensable; Create/Close do not stall new writes | Pre-create successor → hang Index and switch writes → drain-Close old | Close before switch; Create after Close; Single CAS across OM+OL |
| PX | Proxy path | User-transparent entry | Cached Lookup+forward | Apps enumerate Brokers |
| ID | Idempotency | Retries do not duplicate (staged) | seq dedup; hot-path memory window; M3 coalesced Cas per producer into Meta | Default claim exactly-once; per-Send sync get+Cas |
| WS | Promote | Shorten window, still single primary | Early detect+CAS+Fence | Wait full TTL or skip Fence |
| OR | MarkOrphan | Prevent disk leak without false delete | Explicit mark+grace | Sample Index then delete |
| OF | Offload | Hot path does not write object store | Unload after CLOSED; location in OL | Primary-write object store |
| TR | Trim | Consumed CLOSED reclaimable without dropping unacked | Owner decides → unlink Index → OL Delete | OL reads Cursor; Delete then unlink |
| DM | Dual-Meta reconcile | Gaps discoverable in non-atomic world | Full-ref diff | Pretend two Metas are atomic |
| UX | User-transparent | Apps do not manually fix cluster | SDK retry+Proxy | Require apps change Owner IP |
| S1–S3/SI | Scale in/out | Add nodes raise concurrency without moving history | Migrate ownership / new ledgers | Move historical message bodies |
| BK-pool | Bookie candidates and Create admission | Scale-out stays transparent; multi-node loss does not pack new ledgers onto survivors | Registry hot-refresh + high-water ratio floor | Create gated only on writable≥E; immediately move all cluster writes after failure |

---

## 8. Feature rationale (aligned with [29](./29-architecture-spec-catalog.md))

Feature-level “problem → why this solution” uses **29 §2** as catalog; each row’s chapter must have full five questions (or §1 template here).  
New features: add a 29 row + chapter “Why sound” first, then implement.

**Chapters already with `## 1. Why sound`** (01–09 etc.): treat as pass; audit spot-checks that five questions are complete.  
**Only “why needed / goals”** (e.g. 14, 15, 23): next edit must upgrade to five-question template, or explicitly cite the matching row in this chapter.

### 8.1 BatchSend (client coalesce → many messages, one entry)

1. **Problem**: One `Send` per frame costs header/scheduling; Kafka raises throughput with client batch; OM pipeline + journal group-commit alone still bottleneck on Bookie Append count.  
2. **Choice**: `BatchSend` → N bodies in **one** entry (`OMB1`), one Append, Receipt with `batchIndex`. Consume follows Pulsar: the Broker delivers the packed entry as one `Message`, the client unpacks, and Acks are grouped with `batchIndex`.  
3. **Rejected**: BatchSend → N×Append (message QPS barely rose); OL batch `AddEntry` RPC (still N journal applies; far less gain than in-entry pack); Broker unpack into N `Message` frames (wire cost returns to one frame per business message).  
4. **Cost / risk**: Clients must unpack and Ack by `batchIndex`; fail retries whole entry; Key_Shared hashes whole entry / first sub-message for now (no KEY_BASED split); mixed idempotency hits → `InvalidFrame`. Partial batch Acks stay in Broker memory; a crash redelivers the whole entry at-least-once. Default linger is **10 ms** (flush early at 1000 messages or 128 KiB), trading a little single-message delay for fuller BatchSend frames.  
5. **Acceptance**: `omstress` `OM_BATCH_*`; same lid/eid + `batchIndex`; `OM_CONSUME=1` count matches; see 21 / produce.

### 8.2 Message header and properties (tag pass-through)

1. **Problem**: App tags, traces, and tenant ids placed only in payload or hop-local `request_id` cannot be recovered uniformly on consume, redelivery, or DLQ; a `partitionKey` used only for this-hop Proxy routing is lost after persist.  
2. **Choice**: Business message = header (`partitionKey` / `orderingKey` / `properties`) + payload; SDK → Proxy copies → Broker persists with the ledger → `Message` delivers it. BatchSend carries a header **per message**.  
3. **Rejected**: Private payload encodings only; properties as Prometheus labels; consume-side filter-by-property in this land.  
4. **Cost**: Larger JSON headers and OMH1/OMB2 envelopes; must stay compatible with legacy raw / OMB1; properties have caps, oversize → `InvalidFrame`.  
5. **Acceptance**: [21 §4.2.1 / §10](./21-wire-protocol.md); user docs [produce](../../usage/user/produce.md) / [consume](../../usage/user/consume.md).

### 8.3 One Kubernetes namespace for an OM cluster

1. **Problem**: Bookie / Oxia in `open-ledger` and Broker / Proxy in `open-message` split OM deploy across two namespaces, DNS names, and script defaults.  
2. **Choice**: An OM cluster uses `open-message` only. OL ledger Meta still uses Oxia prefix `/open-ledger/`, isolated from `/om/` ([19](./19-open-ledger-integration.md)). Standalone open-ledger may keep its own `open-ledger` namespace.  
3. **Rejected**: Keep two namespaces; rename the Oxia prefix to match the Kubernetes namespace.  
4. **Cost**: An existing cluster must rebind PVCs into the new namespace; bookie registry addresses change from `*.open-ledger.svc` to `*.open-message.svc`.  
5. **Acceptance**: no workload-bearing `open-ledger` namespace; `OXIA_ADDR=oxia.open-message.svc.cluster.local:6648`; produce/consume smoke passes.

### 8.3.1 Ordered-mode ackTimeout rewinds to the cumulative mark

1. **Problem**: If an Exclusive / Failover consumer stays connected and never Acks, a missing Broker timeout stalls the partition; copying Shared per-entry redelivery would break partition order.  
2. **Choice**: On timeout, stop pushing and replay in log order from the in-memory cumulative mark to the same consumer or current active. Authority: [18](./18-dispatch-modes.md).  
3. **Rejected**: No timeout on ordered modes; switching Failover standby on processing timeout; treating timeout as Ack.  
4. **Cost**: Processing slower than the timeout causes redelivery (at-least-once); apps must be idempotent.  
5. **Acceptance**: Exclusive without Ack receives the same payloads in order after timeout with `redelivery>=1`; Failover redelivery stays on the original active and standby receives nothing.

### 8.3.2 Per-subscription cursor persist rate limit

1. **Problem**: If the Broker CAS-es every dirty cursor every 50ms or every 256 acks, Meta write QPS grows with active subscription count and Oxia bottlenecks before Bookie.  
2. **Choice**: Ack still updates memory only; each `(topic, sub)` persists at most once per 1000ms by default; a 50ms scan writes at most 1024 due subscriptions, default concurrency 64. First persist is hash-staggered so many subscriptions do not align on the same second. Authority: [02 §7](./02-metadata.md), [04](./04-cursor-subscription.md).  
3. **Rejected**: Keep a broker-wide 50ms / 256-ack trigger; sync Meta on every Ack; only raise the interval to 500ms while a global count still forces early flush.  
4. **Cost**: Crash before flush widens the redelivery window from ~50ms to ~1s; apps stay at-least-once and idempotent. Unload / Drain / trim force-flush.  
5. **Acceptance**: many Acks on one subscription within 1s coalesce into a bounded number of CAS; `flush_now` persists immediately; documented defaults match `OM_CURSOR_FLUSH_*`.

### 8.4 Client-side DLQ (off by default; topic pre-created)

1. **Problem**: A poison message that redelivers forever stalls ordered consume; a Broker default `{topic}-dlq` is ambiguous when the topic is missing or unsubscribed.  
2. **Choice**: DLQ off by default; when on, the client writes a pre-created DLQ topic and first subscribes so a durable cursor remains. Authority: [18 §5.1](./18-dispatch-modes.md).  
3. **Rejected**: Broker auto-writes dead letters on Nack overflow; guessing a default topic name.  
4. **Cost**: Apps create the DLQ topic, enable the SDK switch, and consume DLQ separately; unacked DLQ backlog blocks trim.  
5. **Acceptance**: DLQ off, Nack>16 still redelivers; missing topic → `TopicNotFound`; when ready, overflow appears on DLQ and original subscribe continues.

### 8.5 Broker metrics listen (same process, separate port)

1. **Problem**: Sharing Admin `:8080` for Prometheus scrape mixes Bearer ops traffic with unauthenticated scrape and couples firewalling. An OL-style sidecar would still have to read Broker in-memory counters.
2. **Choice**: Same Broker process; extra listen `OM_METRICS_ADDR` (default `:9091`). Admin keeps JSON ops. Authority: [32 §7.2.1](./32-operations.md).
3. **Rejected**: Keep `/metrics` on Admin; scrape via a sidecar or extra process (no new authority; hung worker still cannot serve fresh counters).
4. **Cost**: One more Broker port, Service port, and NetworkPolicy rule; `omctl metrics` targets `--metrics` / `OM_METRICS_URL`.
5. **Acceptance**: `/metrics` on `:9091` lists Broker series; Admin `:8080/metrics` is 404; empty `OM_METRICS_ADDR` disables the listen.

### 8.6 Split monitoring by wire `op`

1. **Problem**: Produce QPS and Lookup failures alone cannot tell whether Send, Ack, Subscribe, or Flow is shaking, and Proxy vs Broker cannot be lined up.  
2. **Choice**: Broker `om_wire_requests_total{op}` / `om_wire_latency_seconds{op}` / `om_wire_errors_total{op,code}`; Proxy matching request/latency plus `om_proxy_errors_total{op,code}`. `op` is only wire `Header.type`. Session gauges report connections / producers / consumers / unacked. Authority: [32 §7.2](./32-operations.md).  
3. **Rejected**: Default labels on `topic` / `subscription`; keep only produce totals.  
4. **Cost**: More series from ops and error codes, still low cardinality.  
5. **Acceptance**: Broker `/metrics` lists `om_wire_errors_total{op="Send"}` and `om_consume_latency_seconds`; Proxy lists `om_proxy_errors_total`; Bookie lists `openledger_bookie_disk_free_bytes`.

### 8.7 Meta client monitoring

1. **Problem**: On-call could only see Oxia server QPS; Broker Cas failures, `ErrShardMoving`, and heartbeat probe failures did not match the `om_meta_*` names in the runbook.  
2. **Choice**: Broker wraps RawStore: `om_meta_ops_total{op}` / `om_meta_latency_seconds{op}` / `om_meta_errors_total{op,code}`; NodeStore heartbeat success/fail writes `om_meta_up` and `om_meta_probe_fail_total`. Oxia `ShardMoved` maps to metadata `ShardMoving`. Authority: [32 §7.2](./32-operations.md).  
3. **Rejected**: Per typed-API counters; Meta key / topic labels; treating `NotFound` as a Meta outage.  
4. **Cost**: One histogram observe per Meta call; series grow with `op`×`code` but stay low cardinality.  
5. **Acceptance**: Broker `/metrics` lists `om_meta_ops_total{op="cas"}` and `om_meta_up`; the Oxia dashboard uses histogram p99 rather than treating histogram names as instants.

### 8.8 Tenant / namespace / topic monitoring

1. **Problem**: Process-level RED cannot show which tenant or topic is shaking; putting topic on the default `/metrics` scrape explodes cardinality.  
2. **Choice**: Default `/metrics` stays low cardinality. A separate `GET /metrics/topics` uses only `tenant` / `namespace` / `topic` labels. Admin adds `topics stats`, `namespaces stats`, and `tenants stats` (throughput counters, unacked, `backlogMessages`, cursor marks, quota backlog). Authority: [32 §7.2](./32-operations.md).  
3. **Rejected**: Topic labels on the default scrape; `ledgerId` / `subscription` as Prometheus labels; per-topic histograms.  
4. **Cost**: One more scrape path; series grow with topics seen on that Broker.  
5. **Acceptance**: `:9091/metrics` still has no `om_topic_*`; `:9091/metrics/topics` lists `om_topic_produce_ok_total{tenant,namespace,topic}`; `omctl tenants stats public` returns a namespace rollup, and after cluster merge nested `namespaces[].scope` is `cluster`.

### 8.9 Proxy forwards Nack on the consume path

1. **Problem**: Customers connect only through Proxy. If Nack lands on bootstrap without rewriting the upstream `consumerId`, the Broker finds no consumer and a Shared hole cannot be redelivered (`M-S4` fails on the Proxy path).  
2. **Choice**: Proxy routes `Nack` with the same ledger→Owner map as Ack; `ledgerId` is taken from the top-level field, `cumulative`, or `individual[]`; mixed individual batches are split by Owner. Authority: [14](./14-proxy.md).  
3. **Rejected**: Broadcast Nack to every partition (hits unrelated Owners); require clients to dial Broker.  
4. **Cost**: Proxy keeps a Message ledger→Owner map.  
5. **Acceptance**: Shared Nack via Proxy increments `om_topic_nack_total` on the physical partition, and `M-S4` passes.

### 8.10 Runtime diagnostics (limited throughput help)

1. **Problem**: The 256B throughput ceiling is Bookie journal fsync plus a single writer, not the NIC. On-call still needs to see Tokio stalls, payload copies, and concurrent/partition interleavings, without turning diagnostics into a high-cardinality default scrape.  
2. **Choice**: Default `/metrics` gains unlabeled Tokio runtime series; tokio-console and OTLP stay off by default; OM data-plane payloads use `bytes::Bytes` so Proxy passthrough clones stay cheap; loom covers mark-delete CAS and turmoil covers frame-read partitions. Authority: [32 §7](./32-operations.md) and [31](../../test/31-test-strategy.md).  
3. **Rejected**: Replacing the current TCP path with RDMA/DPDK; enabling console / OTLP by default; labeling runtime series by topic.  
4. **Cost**: Workspace `tokio_unstable`; optional console / OTLP dependencies; Bytes touches wire / Broker / Proxy.  
5. **Acceptance**: Broker `/metrics` lists `om_tokio_workers`; with `OM_TOKIO_CONSOLE` and `OTEL_EXPORTER_OTLP_ENDPOINT` unset the process only logs; `cargo test -p om-wire --test turmoil_partition` passes.

### 8.11 Three-replica Oxia Meta

1. **Problem**: `oxia standalone` is a single Meta process. Killing `oxia-0` makes Ownership / Cursor / Bookie registry unavailable, which fails 02 “durable + HA” and 32 “Meta quorum”.  
2. **Choice**: Follow the official Oxia Kubernetes model: coordinator×1 + data server×3, `replicationFactor=3`, `initialShardCount=3`. Clients still dial `oxia:6648`. Coordinator status uses a ConfigMap. Authority: [02 §9.2](./02-metadata.md).  
3. **Rejected**: Keep standalone; RF=1 with idle extra replicas; putting the coordinator on the `oxia` Service so clients hit the admin port.  
4. **Cost**: A standalone PVC cannot be upgraded in place; the switch drops existing Meta and Bookie / Broker must re-register; the coordinator stays 1 replica in this stage; single-node Colima is not cross-node HA evidence.  
5. **Acceptance**: `oxia-coordinator` and `oxia-0/1/2` Ready; `oxia admin dataserver list` shows 3 nodes; Proxy smoke still PASSes after deleting one server.

The first record on an Oxia shard can have `version_id == 0`. The adapter exposes `version_id + 1` because this repo treats `Cas(expect=0)` as create-if-absent. Otherwise an existing record cannot be updated and NodeStore heartbeats stay on `version conflict`.

### 8.12 Reload in-memory slots after shared-log compact

1. **Problem**: `shared-log` Delete rewrites remaining entries into a new log. If old files are removed first, or memory slots still name the old `(log_id, offset)`, reads of surviving ledgers return `ENOENT`, Recover fails, the ledger stays `IN_RECOVERY`, and consume comes up short. Authority: [19](./19-open-ledger-integration.md).  
2. **Choice**: Keep old logs during the compact rewrite; reload remaining ledger disk coordinates from RocksDB in the same process, then delete the old files. Add persist of disk coordinates is serialized with compact so a slot cannot store a stale `(log_id, offset)`.  
3. **Rejected**: Hit RocksDB on every read; require a Bookie restart after compact; treat `ENOENT` as an empty ledger and keep consuming.  
4. **Cost**: Delete pays one extra Rocks scan and slot replace; unlink briefly blocks new positioned reads.  
5. **Acceptance**: After Delete of one ledger in the same process, an existing entry on another ledger is immediately readable without reopen; concurrent reads still succeed during Delete compact.

### 8.13 Do not treat a lastEntryId failure as an empty ledger

1. **Problem**: Mapping an OL `lastEntryId` failure to `-1` makes Dispatcher / Shared compact / trim treat an unread `IN_RECOVERY` or unreadable ledger as a confirmed empty ledger. The cursor jumps to the successor, consume is short, or trim deletes live data. Authority: [11 §3.1](./11-ledger-recovery-deep.md), [18](./18-dispatch-modes.md), [41](./41-trim.md), [04](./04-cursor-subscription.md).  
2. **Choice**: A query error stops the tick (consume waits, trim does not delete, compact does not jump). An empty tail may be skipped only when OL Meta is CLOSED and entry 0 is confirmed absent; an entry 0 read that fails without confirming absence also stops. Shared ackTimeout keeps pending when the redelivery re-read fails.  
3. **Rejected**: Map failure to `-1` and continue; use Index `openLedgerId` in place of OL CLOSED.  
4. **Cost**: While Bookies are briefly unreadable, consume stays on that ledger until the read succeeds or Recover finishes.  
5. **Acceptance**: An `IN_RECOVERY` prefix ledger is not skipped by cursor compact; trim does not unlink when `lastEntryId` fails; M-S7 still redelivers after a failed redelivery read.

### 8.14 A failed append must not leave a permanent hole

1. **Problem**: `RemoteOl::append` allocates an entryId first, then on failure neither retries that id nor rewinds `next_entry`. During a dual-Bookie outage, consecutive failed Sends leave a permanent hole; later successful Receipts sit past the hole, contiguous LAC stops, consume stalls at the short LAC, and a fully-acked roll Closes/trims at that LAC and deletes the Receipted tail. Authority: [10](./10-ledger-write-path.md), [20](./20-broker-openledger-contract.md).  
2. **Choice**: Retry the same entryId with backoff; if it still fails and that id is still the last assigned, rewind; if the pipeline already issued a higher id, keep pending and fill the hole in the background. Close Recovers when completed sits past LAC and must not seal a short LAC.  
3. **Rejected**: Skip the id on failure; Close trusting only a stuck writer LAC.  
4. **Cost**: One Send may retry for a few seconds during the fault window; Close waits for a pipeline hole to fill.  
5. **Acceptance**: After Bookies recover, Receipts from before the fault and new Receipts after recovery are both Exclusive-consumable; trim must not delete a ledger while the cursor has not passed the real tail.

---

## 9. Related docs

| Doc | Use |
|---|---|
| [00](./00-principles.md) | Hard constraints and checklists |
| [28](./28-design-audit-requirements.md) | Rationale-dimension audit |
| [29](./29-architecture-spec-catalog.md) | Problem → solution catalog |
| [13](./13-flows-and-diagrams.md) | Flows and diagrams |
| [35](./35-component-roles.md) | Component roles |
| [34](./34-architecture-goals.md) | Goal alignment |
| [36](./36-production-grade-bar.md) | Production-grade includes design completeness |
