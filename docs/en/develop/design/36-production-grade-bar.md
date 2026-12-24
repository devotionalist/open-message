# Production-grade work bar (all roles)

> Language: [中文](../develop/design/36-production-grade-bar.md) | **English**

**Decided**: Six-role (architect / auditor / developer / tester / operator / customer) work products that enter a milestone exit or a “production-ready / production HA” claim **must meet production grade**; forbid passing “draft / skeleton / later / said in chat” as done.

Four goals: [34](./34-architecture-goals.md).

---

## 0. What “production grade” means

| Dimension | Production grade means | Not production grade (must not remain at exit) |
|---|---|---|
| **Complete** | In-scope capability has a closed path (design→impl→test→ops→user) | Slogan only or half a state machine |
| **Executable** | Others can reproduce from docs: code, asserts, on-call, integrate | “See chat” / “by feel” |
| **Vetoable** | Gates and sign-off; failures can bounce | Criticals not cleared yet marked done |
| **Honest** | Promises ≤ milestone and real Qa/backup capability | Fake exactly-once, fake zero errors, fake multi-fault-domain |
| **Operable/observable** | Metrics+alerts+runbook (ops); critical paths have error classification (dev) | Alerts without runbooks on the on-call table |
| **Regressable** | Tests have scenario IDs; fixes propagate | Clicked once by hand counts |

**Phased OK**: M0/M1 may use “production grade within scope” (e.g. single Qa=1 sandbox) — but docs must **explicitly downgrade the narrative**; must not say “already production HA”.

---

## 1. Per-role production-grade bars (hard gates)

### 1.1 Architect

| Output | Production-grade requirement |
|---|---|
| Invariants / contracts | Written in `design/*`; indexed; no dangling “TBD” |
| Rationale | Roles/flows/components/features all have [37](./37-design-rationale.md) five-question writeups |
| Flows and diagrams | [13](./13-flows-and-diagrams.md) catalog registered + diagrams present or clear pointer to detail-chapter diagrams |
| Component roles | [35](./35-component-roles.md) does / does not / authority / collaboration complete |
| Four goals | Against [34](./34-architecture-goals.md); conflicts have trade-off text |
| Freeze | Critical=0; propagation table filled ([28](./28-design-audit-requirements.md)) |

**Veto**: PPT/chat-only decisions; critical paths with no diagram/state machine.

### 1.2 Auditor

| Output | Production-grade requirement |
|---|---|
| Report | Six dimensions covered (or local scope declared); each item falsifiable |
| Gate | Critical clear for PASS; Important has deferred milestone |
| Propagation | Fixed items have scanned paths; no silent resurrection |
| Independence | Not the design author self-checking ([28 §6.1](./28-design-audit-requirements.md)) |

**Veto**: Evidence-free PASS; change one place and claim whole library Fixed.

### 1.3 Developer

| Output | Production-grade requirement |
|---|---|
| Code | Against frozen design; hard-ban self-check (developer.md) |
| Four qualities | [30](./30-engineering-quality.md) §5 checklist complete |
| Test hooks | Critical paths have unit tests; error-code mapping complete |
| Observability | Critical-path metrics/log fields per [32 §7](./32-operations.md) / 30 |
| Deviations | Written down; forbid silently inventing protocol |

**Veto**: Untested main path; skip Fence/Qa; dual-write LedgerMeta.

### 1.4 Tester

| Output | Production-grade requirement |
|---|---|
| Five layers | U/F/I/C/S gates green by milestone or **with exemption ticket** ([31](../../zh/test/31-test-strategy.md)) |
| Asserts | Fail-able, repeatable; correct idempotency stage tested |
| Chaos | In-scope ★/◆ C* covered; dual-Meta related ⇒ C13–C15 |
| With ops | O* spot-checkable; kill alone does not count as Drain |

**Veto**: “Feels like it passes”; testing M2 as cross-failover exactly-once.

### 1.5 Operator

| Output | Production-grade requirement |
|---|---|
| Runbook | [ops/](../../zh/usage/ops/README.md) six-section structure followable; commands/Admin actually exist |
| Alerts | Each links a runbook; no orphan alerts on on-call table |
| Drills | In-scope drills reproducible (records local/CI OK); continuous traffic |
| Backup | Before claiming production HA, Backup/Restore drillable ([28 §7](./28-design-audit-requirements.md), [32](./32-operations.md)) |
| Guardrails | Isolation-group min, density caps; scale-in does not break floor |

**Veto**: Skeleton runbook without steps; local-k8s posing as multi-fault-domain production.

### 1.6 Customer

| Output | Production-grade requirement |
|---|---|
| User docs | [user/](../../zh/usage/user/README.md) covers this milestone; integrable from them alone |
| Semantics | Match [23](./23-producer-idempotency.md)/[33](./33-customer-usage.md); no fake exactly-once |
| Examples | Produce→Consume→Ack runnable |
| Errors | Retryable classification and failover UX explained |

**Veto**: Must read internal design to start; docs over-promise vs milestone.

---

## 2. Milestone vs “production grade” slope

| Stage | Allowed | Still must be production grade |
|---|---|---|
| **M0** | Stubs, local unit tests | Contract and ban wording; do not label stubs as production |
| **M1** | Qa=1, partial runbooks; protocol self-test on fixtures | Design+test+honest user semantics for claimed capabilities; Drain path design complete; **user entry locked to Proxy** |
| **M2** | Some Standby not yet up | Proxy, same-Owner idempotency, semi-auto LoadManager, reconciliation draft→executable; ops alert→runbook chain |
| **M3** | — | Four subscriptions, AR, Standby, Offload, cross-failover idempotency, Backup drills |
| **Claim production HA** | — | [28 §7](./28-design-audit-requirements.md) all items + six-role [36] this table signed |

```text
Production grade ≠ “there is a filename in the doc tree”
Production grade = executable + vetoable + regressable + honest promises
```

---

## 3. Skeleton → production-grade upgrade rules (ops/user especially)

Current `docs/zh/usage/ops/runbooks/*`, `docs/zh/usage/user/*` may land as **skeletons** for directory structure, but:

1. **Before the matching capability exits a milestone**, that handbook must rise to production grade (real Admin/metric names, followable steps, verification items).  
2. Handshake must check “raised to production grade” or “capability not claimed / narrative already downgraded”.  
3. Audit ops dimension: still skeleton yet claiming production HA → **Critical / Important** (relative to narrative).

---

## 4. Six roles blocking “fake production grade”

| Who blocks whom | Fake production-grade signals |
|---|---|
| Auditor → all | Evidence-free done, fake Fixed propagation |
| Developer → Architect | Unimplementable yet frozen |
| Tester → Developer | No asserts, wrong model tested |
| Operator → Dev/Test | Kill-only; no Drain/metrics |
| Customer → Architect/Dev | Docs not integrable; semantic lies |
| Architect → Developer | Implementation breaks invariants |
| All → Auditor | Unfalsifiable PASS |

---

## 5. Handshake addendum (production-grade column)

At each milestone / production-claim exit, verify:

```text
[ ] Against design/36: in-scope six-role outputs are all production grade (or explicit downgrade narrative and production HA claim forbidden)
[ ] No “skeleton/chat-only” items enter this milestone completion list
```

---

## 6. Architect / releaser final check

```text
[ ] 34 four goals not sloganized under schedule pressure
[ ] 13 / 35 registered for new capabilities
[ ] 28 gates and 36 per-role bars both satisfied
[ ] 32 / 33 external and internal promises consistent
[ ] In-scope design capabilities have test/ops/user landing points
[ ] 42 compatibility matrix, image digests, and GA checklist are complete
```

---

## 7. Related docs

| Doc | Purpose |
|---|---|
| [28](./28-design-audit-requirements.md) | Audit gates and production HA |
| [30](./30-engineering-quality.md)–[33](./33-customer-usage.md) | Per-role specs |
| [34](./34-architecture-goals.md) | Product-goal contract |
| [31-test-strategy.md](../../zh/test/31-test-strategy.md) / [32-operations.md](./32-operations.md) | Test and ops gates |
| [42-dev-test-release.md](./42-dev-test-release.md) | Development, test, and release norms |
