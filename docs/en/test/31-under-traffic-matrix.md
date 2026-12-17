# Under-traffic test checklist

> Language: **English** | [中文](../../zh/test/31-under-traffic-matrix.md)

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

Hard rules: under real traffic; stress requires full API coverage; evidence from `tmp/ops-records/` only.

| Status | Meaning |
|---|---|
| Pass | Last target run succeeded |
| Unstable | Recent both Pass and Fail |
| Not done | No automation, or intentionally skipped |
| Aux | Local tuning only; not a gate Pass |

---

## 1. API tests

**Recent (2026-12-17):** automated suite **Pass** (full subscription-mode set green after fixing host→third-broker port mapping).

### Connect and lookup

| What | Do / expect | Status |
|---|---|---|
| Connect then business frames | Auth OK → lookup → produce or consume | Pass |
| Via Proxy R/W | Client uses Proxy only; drain works | Pass |
| Lookup returns reachable owner | Connect and get success receipts | Pass |
| Re-lookup after owner death | Kill owner under traffic; recover R/W | Pass |
| Long-lived session still works | After idle/load, still send/receive | Pass |

### Produce

| What | Do / expect | Status |
|---|---|---|
| Register producer then send | Continuous sends; success receipts | Pass |
| Multi-producer concurrent write | ≥2 producers; consumer drains successes | Pass |

### Consume and ack

| What | Do / expect | Status |
|---|---|---|
| Subscribe → credit → message → cumulative ack | Produce then Exclusive drain | Pass |
| Nack redelivers | Shared: nack one → receive again | Pass |
| Slow consumer: credit later | No credit ⇒ limited push; then drain | Pass |
| Payload matches produce | Compare known payload | Pass |

### Four subscription modes

| What | Do / expect | Status |
|---|---|---|
| Exclusive ordered drain | One consumer gets all in order | Pass |
| Exclusive second rejected | Second Exclusive → busy; first still works | Pass |
| Failover only active receives | Two online; only active gets messages | Pass |
| Failover standby takes over | Drop active; standby finishes | Pass |
| Shared two consumers cover all | Together cover every message | Pass |
| Shared peer continues after drop | Drop one; other finishes | Pass |
| Key-shared sticky ranges | Each range gets only its bucket | Pass |
| Key-shared add consumer mid-flight | No hang; total still drains | Pass |
| Two independent subscriptions | Exclusive + Shared each drain same produce set | Pass |

---

## 2. Stress tests

| What | Do / expect | Status |
|---|---|---|
| Full API still green under higher count | Do not skip modes | Pass |
| High-concurrency produce + Exclusive drain | Drain all successful receipts | Pass |
| Produce-only QPS | Tuning only | Aux |

---

## 3. Fault tests

### Sustained traffic

| What | Do / expect | Status |
|---|---|---|
| Baseline dual-path | Sustained produce+consume | Pass |
| Kill owner broker | Write recovers; consume catches up | Pass |
| Kill one bookie | Still writable; receipts consumable | Pass |
| Kill two bookies after catch-up | Write probe after recover; no false success | Pass |
| Every success receipt eventually consumed | Receipt set ⊆ consumed set | Pass |
| Client reconnect under fault | Eventually recovers | Pass |

### Short smoke after node kill

| What | Status |
|---|---|
| Delete broker-0 / broker-1 then short drain | Pass |
| Recycle Proxy then short drain | Pass |
| Kill 1 / 2 bookies then smoke | Pass |
| Restart Oxia then short drain | Pass |
| Half-write crash / mid-roll interrupt | Not done (needs inject) |

---

## 4. Ops tests

| What | Status |
|---|---|
| Broker scale-out with background write | Pass |
| Bookie scale-out; new ledger on new disk | Unstable |
| Post-scale produce+consume check | Pass |
| Post-scale API smoke | Unstable |
| Recycle Proxy / restart Meta | Pass |

---

## 5. Full gate

| What | Status |
|---|---|
| API → stress → fault → ops in one shot | Unstable |

Blockers are mostly **timing** (smoke too soon after fault; bookie not in writable pool yet), not “API untested”.

---

## Not done yet (follow-on; do not redden sections above)

Auth failure; send without producer; send-error path; shared individual ack / forbid cumulative; latest/earliest start; stronger three-consumer shared and same-key key-shared asserts; incompatible mode; hotter shared+nack; lookup stampede; non-owner kill contrast; ownership-change cursor; dual-meta facets; rolling broker restart; dynamic add consumers under load.

---

## How to run

```bash
OM_SKIP_BUILD=1 DRILL_DURATION=4m OM_MSG_COUNT=4000 ./scripts/k8s-client-api-gate.sh
```

Or split: modes matrix / stress with consume / fault drill / fault smoke section / broker & bookie scale scripts. Reports under `tmp/ops-records/`.

---

## Maintenance

Write new cases in plain language first; move “Not done” into the four sections when automated and evidenced. Sync [31 §6A](./31-test-strategy.md) when gate rules change.
