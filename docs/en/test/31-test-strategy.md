# Test strategy: unit · flow · integration · fault · stress

> Language: [中文](../../zh/test/31-test-strategy.md) | **English**

Fault/stress landing: `test/chaos`, `test/opsdrill`, `test/stress`; scenario requirements below and in [32](../develop/design/32-operations.md).  
Deploy face: [local-k8s.md](./deploy/local-k8s.md).  
Engineering four qualities: [30-engineering-quality.md](../develop/design/30-engineering-quality.md).

**Purpose**: Turn design invariants into fail-able assertions across five test layers; forbid “eyeball it once” as a gate.

---

## 1. Layer overview

| Layer | English | Verifies | Environment | Gate |
|---|---|---|---|---|
| **Unit** | Unit | Single package / state-machine correctness | Local; Fake Meta/OL | PR must green |
| **Flow** | Flow / Scenario | Multi-component orchestration paths (no real cluster) | In-process or light compose | PR core paths; rest Nightly |
| **Integration** | Integration | Real / near-real dependency joint tests | Local K8s (hostPath) or docker | M1+ smoke; full at milestone |
| **Fault** | Fault / Chaos | Safety+liveness after injected faults | K8s + FaultInjector | See C* matrix |
| **Stress** | Stress / Load | Throughput, latency, resources, backpressure, ceilings | Dedicated stress env | Milestone baselines; regression compare |

```text
Unit → Flow → Integration → Fault
                ↘ Stress (may be a parallel independent pipeline)
```

Lower-layer failures must not be papered over by an upper layer that “happened to be green”.

---

## 2. Unit tests

### 2.1 Scope

- `om-metadata`, `om-ol`, `om-broker`, `om-wire` codec.  
- Table-driven; cover happy path + **negative** (CAS conflict, write after Fence, ledger rollover step failure).

### 2.2 Rules

| Require | Forbid |
|---|---|
| Fake/Memory Meta, Fake OL Client | Unit tests hitting real internet / shared clusters |
| Injectable Clock, Id generators | Wall-clock sleep as sync primitive (flaky) |
| Precise asserts: version, error code, LAC, MessageID | Only assert nil error |
| race (Go) on critical packages | Ignore data races |

### 2.3 Minimum coverage themes

Cover `om-*` crates and forced themes in `crates/om-tests`. Also forced:

- Before Qa → no Receipt / no LAC advance  
- Cursor CasAdvance forbids rollback; Shared skip-hole Cas must fail (M3)  
- MarkOrphan / ledger-rollover Cas idempotent reentry  
- Trim: no subscription → keep; any lagging cursor → keep; OPEN stays off the prefix; Index before OL Delete; retention not elapsed → keep ([41](../develop/design/41-trim.md))
- Create admission: high-water=6 at 80% allows writable=5 and refuses writable=4; high-water does not auto-drop when writable shrinks ([07 §4.1](../develop/design/07-multitenancy.md))
- After an Admin namespace `MinBookies` update, the local quota cache changes and the next Create on an already-loaded topic reads that cache; Unload is not required. Unset or `≤0` does not raise the Create floor
- loom: `crates/om-loom` explores mark-delete CAS interleavings and forbids rewind. Default `cargo test` does not run that model; run `RUSTFLAGS='--cfg tokio_unstable --cfg loom' cargo test -p om-loom --test cursor`
- turmoil: `crates/om-wire/tests/turmoil_partition.rs` requires `read_frame` to fail after a simulated TCP partition drops an incomplete frame

### 2.4 Gate

```text
cargo test -p om-wire -p om-broker -p om-proxy -p om-metadata -p om-ol -p om-tests
Coverage: core crates M1 ≥70% (metadata / broker managed / ol adapter)
```

---

## 3. Flow tests

### 3.1 Definition

**Do not start full K8s**, but cross multiple internal components and run end-to-end business paths per design sequences (in-process Broker + Memory Meta + Memory/OL Fake OK).

### 3.2 Required flows (aligned with [13](../develop/design/13-flows-and-diagrams.md))

| ID | Flow | Assertion highlights |
|---|---|---|
| F-P1 | Lookup → Produce → Receipt | MessageID monotonic; Qa semantics (Fake configurable) |
| F-C1 | Subscribe → Flow → Message → AckCumulative | Cursor advances; resume after restart |
| F-U1 | Drain → Unload → other Acquire → Produce | Old node NotOwner; new node writable |
| F-R1 | Kill Writer semantics → Recover → new ledger → continue write | Acknowledged Receipts readable; unique tail |
| F-O1 | Ledger roll (pre-create successor / attach and switch writes / Close old after drain) | Index unique open; successor stays off-chain until attach; new writes do not wait for old Close |
| F-I1 | Same-Owner idempotent resend (M2) | Same seq → same MessageID |
| F-D1 | Exclusive switch / Failover (by milestone) | Single active; one cursor |

### 3.3 Gate

- PR: F-P1, F-C1, F-U1 smoke.  
- Milestone: all in-scope rows green.

---

## 4. Integration tests

### 4.1 Definition

Real (or contract-real) dependencies: **Oxia or OpenKV**, **openledgerd**, multi Broker, optional Proxy; deployed on **local K8s + om-hostpath**.

### 4.2 Scenarios

| ID | Scenario | Pass criteria |
|---|---|---|
| I1 | Dual-Broker cluster Produce/Consume | Stable E2E send/recv ≥1–5 min |
| I2 | Via Proxy | Client unaware of Broker addresses |
| I3 | Meta backend config switch (if milestone includes) | Same cases green |
| I4 | Multi-Bookie Qa≥2 write/read | After killing one replica, acknowledged still readable (ties into fault tests) |
| I5 | Admin Unload | Matches design 25/09 |

### 4.3 Rules

- Checklist and scripts repeatable; forbid “click the cluster by hand”.  
- hostPath **cannot** substitute multi-fault-domain durability proof — reports must note limits.

### 4.4 Gate

- M1: I1 smoke.  
- M2+: I1–I2; I4 linked with C6.

---

## 5. Fault tests (Fault / Chaos)

### 5.1 Definition

Inject faults under **continuous traffic**, verify safety (no loss of acknowledged, no dual-write) and liveness (service resumes after recovery).

### 5.2 Scaffolding

`TrafficGenerator` + `Verifier` + `FaultInjector` + `ScenarioRunner` (see `test/chaos`, `cmd/faultdrill`).

### 5.3 Matrix

Authoritative scenarios: this doc’s fault layer + [27](../develop/design/27-dual-meta-ops.md) dual-Meta faces; implementation lands in `test/chaos`.

| Extra asserts | Notes |
|---|---|
| Idempotency | In C*: M2 same Owner; no-duplicate across kill only at M3 |
| Orphan | Interrupt ledger rollover step 3 → MarkOrphan; chained ledger not GC’d |
| Early Promote | Lease wall clock not expired + detection holds → promote; old primary stops writes (M3) |

### 5.4 Verifier (hard rules)

1. **Safety**: all SendReceipt ⊆ readable set after fault.  
2. **Liveness**: success rate recovers to threshold within T seconds after fault ends.  
3. **Fence**: zombie primary → zero dual successful Receipt.  
4. **Accepted risk**: un-Receipted may be lost or duplicated — must not fail unless a stronger claim was made.

### 5.5 Gate

- PR: C1, C3, C5 smoke (may shorten).  
- Nightly: full matrix (including enabled C13–C15).  
- Milestone exit: corresponding ★/◆ all green or written exemption.

---

## 6. Stress / Load tests

### 6.0 Throughput baseline (fixed shape)

Use this exact shape for the throughput baseline. Do not compare against default `k8s-stress.sh` (single Send, one partition, 20k messages). BatchSend count/byte caps follow Pulsar (max 1000 messages, 128 KiB); linger matches the SDK default of **10 ms**.

| Item | Fixed value |
|---|---|
| Count | **1000000** |
| Size | **256 B** |
| Send | **BatchSend**, max **1000** messages / **128 KiB** per batch, linger **10 ms** |
| Partitions | **3** |
| Concurrency | `conc=8`, `pipeline=32` |
| Entry | **Proxy** (in-cluster `omstress`) |
| Consume | Default **produce + drain consume** (`OM_CONSUME=1`); **8** Shared consumers (`OM_CONSUME_CONCURRENCY=8`) |

Entry point: `scripts/k8s-stress-baseline.sh`.  
`scripts/k8s-stress.sh` and `k8s-client-api-gate.sh` remain the short gate stress (correctness / drain), not this throughput baseline.

### 6.1 Definition

Load the target topology to verify **performance and backpressure behavior** match [30](../develop/design/30-engineering-quality.md) / design ceilings — not “crash it and pass”.

### 6.2 Profiles

| Dimension | Suggestion |
|---|---|
| Single-partition write | Find saturation: p99 latency, Broker CPU, Bookie journal |
| Multi-partition | Verify near-linear (bounded by bundle/Broker count) |
| Slow consume | permits=0; backlog; memory no OOM (bounded) |
| Meta | As message QPS ↑, Meta Cas QPS does **not** rise linearly (batched flush) |
| Proxy | Conn count and Lookup refresh; no herd saturating Meta |
| Soak | ≥30–120 min; no monotonic FD/leak growth |

### 6.3 Pass criteria (must record baseline)

```text
Record: version, topology, Qa, message size, concurrency
Metrics: throughput, p50/p99, error rate, CPU/RSS, Meta Cas QPS, underreplicated
Regression: same topology vs baseline degradation beyond threshold (e.g. p99 +50% unexplained) → fail
```

### 6.4 Forbid

- Using stress to hide correctness (still sample Receipt ⊆ readable under load).  
- Interpreting single-partition saturation as “cluster cannot scale” (must also run multi-partition controls).  
- “Run as long as it lasts” with no resource caps and no leak asserts.

### 6.5 Gate

- M1: single-node baseline recorded (local `tmp/ops-records/` or CI artifact, not in docs).  
- M2+: multi-Broker + Proxy baseline; slow-consume backpressure case.  
- Release: compare to prior baseline.

---

## 6A. Client API under-traffic gate (mandatory)

**Decision**: Every **client-facing wire API** (`om_wire::types`: Connect / Lookup / Producer / Send / Subscribe / Flow / Message / Ack* / Nack and success/error frames; four subscription modes) must pass three **under-traffic** validations in fixed order before labeling “customer-ready”.

**Stress hard rule:** stress must complete **on the full API test surface** — connect/lookup/produce/consume/ack/four modes/Nack/backpressure must all pass in the stress stage. Produce-only or Exclusive-only does **not** count as stress Pass.

| Order | Class | What it proves | Entry |
|---|---|---|---|
| 1 | **Full API + stress** | Full client wire API correct under high concurrency; throughput/latency/error baselines; produce **and** consume | `scripts/k8s-scenario-matrix.sh` (full modes) + `scripts/k8s-stress.sh` (`OM_CONSUME=1`); both required in the stress stage |
| 2 | **Fault** | Under sustained traffic, kill Broker/Bookie → safety (Receipt ⊆ readable) + liveness | `scripts/k8s-fault-drill.sh` (`faultdrill` dual path) |
| 3 | **Ops scale** | Under traffic, Broker/Bookie scale-out; clients unaffected or recover; new capacity takes traffic | `scripts/k8s-broker-scale-lb.sh` + `scripts/k8s-bookie-scale-out.sh` |

**One-shot orchestrator**: `scripts/k8s-client-api-gate.sh` (runs the table in order; report `tmp/ops-records/client-api-gate-*.json`).

**Authoritative case inventory (four categories: API / stress / fault / ops; plain-language cases / run status):** [31-under-traffic-matrix.md](./31-under-traffic-matrix.md).  
Matrix includes P0 boundaries (AuthFailed, send-without-Producer, mode conflict, Latest/Earliest, Shared hole-skip, three Shared, same-key order, same-Owner idempotency) and deferred (needs inject / milestone) rows; `omscenario` default `OM_SCENARIO=all` covers automatable P0.  
**Docs first:** update that matrix before gate/scripts; stress must sit on the full API surface (see that doc’s API/stress sections).

### 6A.1 Why this is reasonable

1. **Problem**: Smoke/unit green alone does not prove the customer path under load, faults, or capacity change.  
2. **Order**: Load the **full** API surface first (correctness/ceiling); then fault (recovery); ops scale last (prior conclusions stay valid if scale fails).  
3. **Rejected**: Produce-only gates and stress decoupled from full API — consume frames and four modes are part of the stress stage.  
4. **Cost**: local K8s hostPath ≠ multi-failure-domain durability; reports must state the limit (§5).  
5. **Acceptance**: orchestrator verdict PASS; stress stage = full API matrix green **and** produce+consume drain green; fault window recoverable; post-scale new nodes see traffic.

### 6A.2 API → coverage map (minimum)

| Client surface | Full API + stress (same stage) | Fault | Ops scale |
|---|---|---|---|
| Connect / Lookup / Producer / Send / Receipt | omscenario + omstress | faultdrill | bookie/broker scale waves |
| Subscribe / Flow / Message / AckCumulative | omscenario + omstress `OM_CONSUME=1` | faultdrill consume | post-scale consume sample (in gate) |
| Exclusive / Failover / Shared / Key_Shared / Nack | **required** full omscenario modes (part of stress) | post-fault matrix smoke (in gate) | post-scale matrix smoke (in gate) |
| Ping/Pong | long-lived sessions (stress/fault) | same | same |

Admin HTTP is **not** the SDK customer plane; out of this gate (O* / Admin drills). This repo's `om-admin` unit tests freeze paths. `omctl` builds in this repo, depends on that contract, and targets Broker Admin bases.

---

## 7. Scenario ID naming and mapping

```text
U-*   Unit (in-package)
F-*   Flow
I-*   Integration
C-*   Fault (unified with this doc / test/chaos)
S-*   Stress
O-*   Ops drill (ops role primary sign-off; test may automate spot checks)
G-API Client API under-traffic gate (§6A; orchestrates S→C→O)
```

Each design acceptance item must map to at least one ID; **under-traffic case table:** [31-under-traffic-matrix.md](./31-under-traffic-matrix.md).

---

## 8. Handshake with roles

| Role | How tests block |
|---|---|
| Architect | Untestable / ambiguous asserts → gap ticket |
| Developer | Missing unit tests on compensation paths → feature incomplete |
| Operator | Drill ≠ kill-only → fix O* |
| Customer | Example paths enter F-*/I* |
| Auditor | Critical with no regression case → gate risk |

Production-grade test gates: [36](../develop/design/36-production-grade-bar.md).

---

## 9. Related docs

| Doc | Purpose |
|---|---|
| [12](../develop/design/12-cross-failure-scenarios.md) | Combined-failure semantics |
| [13](../develop/design/13-flows-and-diagrams.md) | Flow golden samples |
| [15](../develop/design/15-availability-failover-window.md) | Availability-window assertion bounds |
| [23](../develop/design/23-producer-idempotency.md) | Do not test the wrong idempotency stage |
| [30](../develop/design/30-engineering-quality.md) | Perf/HA implementation side |
| [32](../develop/design/32-operations.md) | Ops spec; O* vs C* split |
| [README.md](../usage/ops/README.md) | Runbook landing |
| [31-under-traffic-matrix.md](./31-under-traffic-matrix.md) | Under-traffic types / cases / run status |
| [36-production-grade-bar.md](../develop/design/36-production-grade-bar.md) | Milestone / production-grade gates |
| [42-dev-test-release.md](../develop/design/42-dev-test-release.md) | Per-repo PR / RC / GA test gates |
