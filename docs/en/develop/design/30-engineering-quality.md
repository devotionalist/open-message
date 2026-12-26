# Engineering quality: high performance · high availability · high robustness · high reuse

> Language: [中文](../develop/design/30-engineering-quality.md) | **English**

Design specs: [29-architecture-spec-catalog.md](./29-architecture-spec-catalog.md).  
This file defines: **how implementation must guarantee the four qualities**; violations are implementation defects or design gaps (never silently trade correctness for “speed”).

---

## 0. Ground rules

| Principle | Meaning |
|---|---|
| **Correctness over micro-opts** | Forbid skipping Fence / Receipt before Qa / dual-writing Meta |
| **Four qualities come from architecture; code delivers** | Perf via lock-free hot paths and sharding; availability via Ownership+retry; robustness via state machines and compensation; reuse via clear package boundaries |
| **Testable = delivered** | Paths without unit tests / fault assertions are incomplete |
| **Observable = operable** | Critical paths must have metrics and error classification |

---

## 1. High Performance

### 1.1 Goals (design ceilings already set)

- Meta write QPS ≪ message QPS (owner cache + cursor **batched flush**).  
- Single OPEN ledger: **single writer**; throughput bounded by 1 Broker core + Qw journal; horizontal scale via **partition × bundle**.  
- Append: write Qw in parallel, wait Qa; pipeline allows multiple in-flight, **LAC/Receipt released continuously**.  
- Read: EntryCache first (write-through after Append reaches Qa); forbid full Meta table scans on the hot path. Dispatcher uses bounded prefetch plus async `ReadEntries` range reads so consume does not serialize one Bookie RTT per message.

### 1.2 Implementation must

| Do | Forbid |
|---|---|
| Zero Meta Cas on hot path (Produce does not write Ownership); idempotent lookup uses the memory window; persist coalesces Cas per producer | Per-message Cas Cursor / Ownership / idempotency table |
| Cursor batched flush: per-subscription rate limit (default 1000ms) | Sync Cas on every Ack |
| Connection pools for Bookie/Meta; bounded queues for backpressure | Unlimited goroutines / unbounded channels |
| Object pools used carefully on hot path (payload buffers); measure first | Premature micro-opts, fuzzy ownership |
| Proxy Lookup **singleflight** + cache | Thundering herd on Meta at failover |
| Batch/pipeline consistent with designed LAC semantics; default batch knobs 1000 msgs / 128 KiB / linger 10 ms; dispatcher prefetch 500 / 5 MiB; consumer queue 1000; Ack group 100 ms / 1000 msgs; packed entries delivered whole | Out-of-order early Receipt |

### 1.3 Acceptance (dev self-proof)

- Benchmark: single-partition Produce latency/throughput; record cursor flush QPS vs message QPS ratio.  
- Regression: under load, Meta Cas QPS does not grow linearly with messages (batched flush works).  
- Unit: do not advance LAC before Qa; pipeline holes do not release higher seq early.

---

## 2. High Availability

### 2.1 Goals

- Graceful Unload/Drain: near-transparent to apps (with Proxy/SDK retry).  
- Crash: window observable; reject writes before Ready; acknowledged Receipts not lost (under Qa assumptions).  
- Non-Owner downtime does not affect that bundle.  
- Control plane: LoadManager density, dual-Meta reconciliation (by milestone).

### 2.2 Implementation must

| Do | Forbid |
|---|---|
| State machine: `Loading → Recovering → Ready → Unloading`; non-Ready rejects successful writes | Half-init then external Receipt |
| Renew failure / epoch mismatch → stop local writes immediately | Hard-write while wall clock not yet expired |
| Error classification: retryable vs not (align [21](./21-wire-protocol.md)) | Everything Internal |
| No new writes before Fence+Recover complete (failover); same primary on Fenced → mini ledger rollover ([03](./03-autorecovery.md)) | Ignore Fenced and blindly retry same ledger |
| Drain: refuse new conns → drain → Close/flush → Unload CAS | Rolling upgrade defaults to kill -9 |
| Metrics: `failover_duration`, `not_owner`, `lease_renew_fail` | Claim HA with no metrics |

### 2.3 Acceptance

- Unit/integration: old node NotOwner after Unload; acknowledged Receipts readable after failover.  
- Drills: against [31](../../zh/test/31-test-strategy.md) fault layer and [32](./32-operations.md) drill requirements.  
- Do not label M1 `Qa=1` as production HA.

---

## 3. High Robustness

### 3.1 Goals

- Common faults stop at L0–L2 ([00](./00-principles.md)).  
- Cross-system steps compensatable and idempotently retryable.  
- No silent loss of acknowledged data; uncertain writes retryable (idempotency per [23](./23-producer-idempotency.md) stages).

### 3.2 Implementation must

| Do | Forbid |
|---|---|
| Explicit state machines + exhaustive error branches (table-driven tests) | Deep nesting “mostly right” |
| Ledger rollover three steps each reentrant; Cas conflict re-read; MarkOrphan when permanently abandoning | Pretend cross OM/OL transaction succeeded |
| Timeouts, context cancel, bounded retry + jitter | Hot-path tight loop with no backoff |
| Clock: leases use Meta server time | Broker wall clock for lease decisions |
| Resources: connections/files/locks released via defer; panic isolated at boundaries | Hot-path panic takes down process with no recovery |
| Input validation: frame length, topic name, seq window | Trust arbitrary client lengths |

### 3.3 Acceptance

- Unit must cover: CAS conflict, Append after Fence, ledger rollover step 2/3 failure, lease expiry, dual Acquire.  
- Fault injection: Bookie timeout, Meta ErrRetry, kill Owner (by stage).  
- Static: race detector (Go), lint on critical paths.

---

## 4. High Reusability

### 4.1 Goals

- Package boundaries match design duties: swap Meta backend, OL Client, or Proxy transport without rewriting business logic.  
- No copy-paste second Recover/AR/LedgerMeta.  
- SDK and Broker share error semantics and protocol constants.

### 4.2 Implementation must

| Layer | Duty | Forbidden deps |
|---|---|---|
| `crates/om-metadata` | Store interface; Oxia (prod) / memory (tests) adapters; **no OpenKV** | Bookie, business Dispatcher |
| `crates/om-ol` | **Only** OL Client adapt + error map | Home-grown quorum/AR |
| `crates/om-broker` (managed) | ManagedLedger orchestration (rollover, Index Cas) | Directly assemble ensemble |
| `crates/om-broker` | Ownership, Lookup, Dispatcher | Persistent message WAL |
| Official SDK (Go / Rust sibling repos) | Retry, pending, permits, codec | Cluster-internal Admin keys |
| `bins/*` | Wiring and config | Business logic |

Interface-first: `LedgerStore`, `MetaStore`, `Clock` (injectable), `IdGenerator` (test dual-primary).  
Config and policy (E/Qw/Qa, flush interval) externalized; defaults safe (correctness-biased).

### 4.3 Acceptance

- In-memory Fake Meta / Fake OL Client can run Produce-Consume unit tests.  
- Switching `METADATA_BACKEND` (`oxia` / `memory`) does not change topic packages.  
- No in-repo `led/` LedgerMeta keys, no `cmd/bookie`.

---

## 5. PR / feature completion checklist (dev required)

```text
Feature ID / design chapter:
[ ] Hard bans (developer.md §4) not violated
[ ] Perf: hot path has no per-message Meta Cas; backpressure bounded
[ ] Availability: non-Ready rejects writes; errors classifiable; key metrics added
[ ] Robustness: failure compensation/retry has unit tests; no bare infinite retry
[ ] Reuse: dependency direction matches §4.2; injectable Fake tests
[ ] Idempotency/semantics promises do not exceed milestone docs
[ ] Deviations filed or design updated
```

---

## 6. With test, ops, and customer

| Role | How to block “fake four qualities” |
|---|---|
| Tester | Unasserted perf/HA claims fail; missing C* scenarios |
| Operator | HA narrative without Drain/metrics/Admin is downgraded; against [32](./32-operations.md) |
| Customer | External docs/errors not actionable → experience ticket |
| Auditor | Implementation violates design invariants → implementation violation or redesign then re-audit |

---

## 7. Related docs

| Doc | Purpose |
|---|---|
| [10](./10-ledger-write-path.md) | Write-path performance and LAC |
| [08](./08-client-backpressure.md) | Backpressure |
| [15](./15-availability-failover-window.md) | Availability |
| [00](./00-principles.md) | Self-heal layers |
| [20](./20-broker-openledger-contract.md) | Reuse boundary (OL Client) |
| [31-test-strategy.md](../../zh/test/31-test-strategy.md) | Unit and fault strategy |
| [32](./32-operations.md) | Ops spec; metrics/Drain gates |
| [42](./42-dev-test-release.md) | Development, test, and release norms |
