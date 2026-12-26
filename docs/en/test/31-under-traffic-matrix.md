# Under-traffic test checklist

> Language: [中文](../../zh/test/31-under-traffic-matrix.md) | **English**

Companion: [31-test-strategy.md](./31-test-strategy.md).

This doc answers three questions only: **what we test, what success looks like, whether it was run recently**.  
No internal script IDs. Commands are at the end under “How to run”.

---

## How to read

Four categories, fixed order:

1. **API tests** — every customer wire path behaves correctly  
2. **Stress tests** — load on top of full API coverage  
3. **Fault tests** — kill nodes under traffic; recover; successful receipts eventually consumed  
4. **Ops tests** — scale / recycle Proxy / Meta; customers still R/W  

Hard rules:

- Every case runs under **real produce/consume traffic** (unit tests do not count).  
- Stress must sit on **full API coverage** — not produce-only or one subscription mode.  
- Pass/fail evidence lives under `tmp/ops-records/` (chat does not count).

| Status | Meaning |
|---|---|
| Pass | Last target run succeeded |
| Unstable | Recent both Pass and Fail |
| Not done | Automation planned or present; not yet green / skipped |
| Not done (needs inject) | Needs a controlled fault injector; out of this pass |
| Not done (milestone) | Bound to M3+ semantics; not a current gap |
| Aux | Local tuning only; not a gate Pass |

Automation: `bins/omscenario` (`OM_SCENARIO`) + `scripts/k8s-scenario-matrix.sh` + `scripts/k8s-fault-drill.sh` + scale scripts.

---

## 1. API tests

**What:** Client connects **via Proxy** only, then Connect, Lookup, Produce, Subscribe, Flow, Message, Ack/Nack, four modes, negative boundaries, idempotency (user path must not dial Broker).

**Recent (2026-12-17):** modes 25/25, fault/ops rows, and full G-API gate **Pass** (`client-api-gate-20261217-153632.json`; Bookie scale `bookie-scale-out-20261217-154141.json`). M3 / half-write / facet inject **Pass** (`inject-verify-20261217-173057.md`: `C-M3X`/`C-Combo`/`C-Roll`/`C-Facet-OM`/`C-Facet-OL`). Brokers run with `OM_ACK_TIMEOUT_MS=3000`, `PERSIST_IDEM`; `OM_FAULT_INJECT` defaults off and is enabled temporarily by the matrix script for half-write / facet inject rows.

### 1.1 Connect and lookup

| What | Do / expect | Status |
|---|---|---|
| Connect then business frames | Auth OK → lookup → produce or consume | Pass |
| Via Proxy R/W | Client uses Proxy only; drain works | Pass |
| Lookup returns reachable owner | Connect and get success receipts | Pass |
| Re-lookup after owner death | Kill owner under traffic; recover R/W | Pass |
| Long-lived session still works | After idle/load, still send/receive | Pass |
| Bad token → AuthFailed | Wrong `authToken` → `AuthFailed` (`M-A1`) | Pass |

### 1.2 Produce

| What | Do / expect | Status |
|---|---|---|
| Register producer then send | Continuous sends; success receipts | Pass |
| Multi-producer write | ≥2 producers; consumer drains all receipts | Pass |
| Send without Producer → error | Skip Producer; Send → `SendError`, never Receipt (`M-A2`) | Pass |
| Same-Owner idempotent re-Send | Named producer + `enableIdempotency`; same `sequenceId` → same ledger/entry (`M-I1`, design 23 M2) | Pass |
| Unwritable → SendError | Below Qa / unwritable → `SendError`, no false Receipt | Not done (needs inject) |
| No-name / idempotency off = at-least-once | Without idempotency, duplicate seq may get a new MessageID (`M-I2`) | Pass |

### 1.3 Consume and ack

| What | Do / expect | Status |
|---|---|---|
| Subscribe → Flow → Message → cumulative Ack | Produce then Exclusive drain | Pass |
| Nack → redelivery | Shared Nack; redelivery count increases | Pass |
| Slow consumer: no Flow then Flow | No flood without permits; drain after Flow | Pass |
| Payload matches produce | Known payload compared on consume | Pass |
| Latest vs Earliest | Latest sees only post-subscribe; Earliest sees backlog (`M-A4`) | Pass |
| Shared individual ack; no cumulative hole-skip | After hole + cumulative, Nack still redelivers the hole (`M-S4`) | Pass |
| ackTimeout redelivery (not only Nack) | No Ack; after `OM_ACK_TIMEOUT_MS` expect redelivery (`M-S7`) | Pass |

### 1.4 Four subscription modes

| What | Do / expect | Status |
|---|---|---|
| Exclusive ordered drain | One producer + Exclusive drains all | Pass |
| Second Exclusive rejected | Same sub → ConsumerBusy; first still reads | Pass |
| Failover: only active receives | Two Failover consumers; only active gets msgs | Pass |
| Failover: standby takes over | Drop active; standby drains rest | Pass |
| Shared: two cover all | Two Shared consumers cover every message | Pass |
| Shared: survivor after peer drop | Drop one; peer continues | Pass |
| Shared: three consumers exactly-once ack | Unique MessageIDs across successful acks; kill one; still cover all (`M-S5`) | Pass |
| Shared: one slow must not stall peers | One with `permits=0`; peer still receives (`M-S6`) | Pass |
| Key_Shared sticky ranges | Two ranges; each gets its bucket | Pass |
| Key_Shared mid-add third | Add consumer mid-produce; no hang; drain | Pass |
| Key_Shared same-key ordered, not parallel | Same payload hash → one consumer, ordered entries (`M-K3`) | Pass |
| Two independent subscriptions | Exclusive + Shared each drain independently | Pass |
| Mode conflict rejected | Exclusive then Shared same sub → `IncompatibleSubscriptionMode` (`M-A3`) | Pass |

---

## 2. Stress tests

| What | Do / expect | Status |
|---|---|---|
| Full API still Pass under load | Full mode suite + higher count | Pass |
| High-concurrency write + Exclusive drain | Stress produce; Exclusive drains receipts | Pass |
| Higher concurrency Shared + Nack | Shared + Nack path (`M-ST1`) | Pass |
| Lookup storm does not melt Meta | Concurrent Lookups all succeed (`M-L1`) | Pass |
| Dynamic Shared / Key_Shared under stress | Add consumers mid-produce; unique cover (`M-ST2`) | Pass |
| Produce-only QPS knobs | Tuning only | Aux (not a stress Pass alone) |
| Throughput baseline (fixed shape) | 1e6 msgs / 256B / BatchSend max 1000 msgs and 128 KiB / 3 partitions / conc=8 / pipeline=32 / linger 10ms / 8 Shared consumers / via Proxy; `scripts/k8s-stress-baseline.sh`. Default `k8s-stress.sh` is not this baseline | Aux (throughput baseline) |

---

## 3. Fault tests

### 3.1 Continuous traffic

| What | Do / expect | Status |
|---|---|---|
| No-fault baseline | Steady produce + consume | Pass |
| Kill current Owner Broker | Write recovers; consume catches up | Pass |
| Kill one Bookie | Kill one member of the current OPEN ledger ensemble; Qa=2 still writes; receipts readable | Pass |
| Kill two Bookies | Catch up first, resume produce, then kill two members of the current ensemble; produce must degrade while those replicas are down; recover write probe; no false Receipt | Pass |
| Receipts ⊆ final consume set | Safety over the whole run | Pass |
| Client reconnect under fault | Eventually recovers; no permanent hang | Pass |
| Kill non-Owner Broker contrast | Kill non-Owner; traffic mostly unaffected (`C-BN`) | Pass |
| After owner switch: acked prefix kept | After Owner kill, acked prefix does not rewind; history readable (`C-AP`) | Pass |
| After Owner kill M2 re-Send may duplicate | Cross-owner same seq may new MessageID (`C-M2X`, design 23 M2) | Pass |
| After Owner kill M3 re-Send no duplicate | Same MessageID across Owner kill (`C-M3X`, `PERSIST_IDEM`) | Pass |
| Half-write / mid-rollover interrupt | Index CAS fail inject → MarkOrphan, no false success (`C-Combo` / `C-Roll`) | Pass |
| Broker-meta vs ledger-meta facet faults | OM/OL face down inject then recover (`C-Facet-OM` / `C-Facet-OL`) | Pass |
| Warm Standby promote under traffic | AssignStandby → Promote then smoke (`C-WS`) | Pass |
| Unload / Drain then client recovers | Admin drain then smoke Pass (`C-UL`) | Pass |

### 3.2 Short smoke after node recycle

| What | Do / expect | Status |
|---|---|---|
| Delete broker-0 then smoke | Ready then short Exclusive drain | Pass |
| Delete broker-1 then smoke | Same | Pass |
| Recycle Proxy then smoke | Proxy Ready then drain | Pass |
| Delete one Bookie then smoke | Ready then short traffic | Pass |
| Delete two Bookies then write smoke | Ready then produce smoke | Pass |
| Restart Oxia then smoke | Ready then drain | Pass |

---

## 4. Ops tests

| What | Do / expect | Status |
|---|---|---|
| Broker scale-out under write | Continuous write; post-scale multi-topic OK | Pass |
| Bookie scale-out; new ledger on new disk | New ledgers on new bookie (`k8s-bookie-scale-out` + registry heal) | Pass |
| Post-scale R/W smoke | Short produce + Exclusive drain | Pass |
| Post-scale API smoke | Exclusive / Shared / Nack at least | Pass |
| Recycle Proxy / Meta | Via fault short checks | Pass |
| Broker scale-in / Drain→Unload | Scale-in smoke Pass (`O-SI`) | Pass |
| Rolling restart all Brokers | Delete each pod; smoke between (`O-ROLL`) | Pass |
| Proxy×2 rolling restart, Broker rolling restart | Official SDK in-cluster continuous produce+consume; auto-retry during the roll; counts keep rising after | Pass |

---

## 5. Full gate (four classes once)

| What | Expect | Status |
|---|---|---|
| API → Stress → Fault → Ops in order | Hard Pass; “pass with gaps” does not count | Pass |

Evidence (2026-12-17): `tmp/ops-records/client-api-gate-20261217-153632.json`. Stabilizers: `k8s-heal-bookie-registry.sh` (recycle Ready-but-not-Writable bookies after dead Oxia sessions), longer fault catch-up, post-fault/post-scale smoke retries.

---

## Deferred (inject / milestone)

| Item | Depends on |
|---|---|
| Unwritable false-success guard (Bookie/quorum) | Bookie/quorum-level inject (distinct from Index CAS) |
| Client-side DLQ | Off by default; pre-create DLQ topic + subscribe; SDK writes overflow (design 18 §5.1) |

---

## How to run

One-shot (recommended):

```bash
OM_SKIP_BUILD=1 DRILL_DURATION=4m OM_MSG_COUNT=4000 ./scripts/k8s-client-api-gate.sh
```

Split:

```bash
OM_MATRIX_SECTION=modes ./scripts/k8s-scenario-matrix.sh
OM_STRESS_MODE=incluster OM_CONSUME=1 ./scripts/k8s-stress.sh
./scripts/k8s-stress-baseline.sh
OM_SKIP_BUILD=1 ./scripts/k8s-fault-drill.sh
OM_MATRIX_SECTION=fault ./scripts/k8s-scenario-matrix.sh
./scripts/k8s-broker-scale-lb.sh
./scripts/k8s-bookie-scale-out.sh
./scripts/k8s-roll-recover.sh
```

Reports under `tmp/ops-records/`.

---

## Maintenance

1. New capability: human-readable row first, then automation.  
2. Green run → set Pass + report date.  
3. Move Deferred rows into the four sections when automated.  
4. Keep [31-test-strategy.md](./31-test-strategy.md) §6A aligned.
