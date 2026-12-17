# open-message documentation hub

> Language: [中文](../README.md) | **English**

**English entry.** Organization rules: [STRUCTURE.md](./STRUCTURE.md).  
**Chinese is authoritative** for design invariants; this tree mirrors Chinese paths under `docs/en/`.  
Chat is not authoritative; conclusions belong in the matching layer body.

**Product:** ultra-large scale · high concurrency · high availability · high throughput messaging; Broker / Proxy / Bookie / Meta are all **online-scalable** (without moving historical message bodies). Repo overview: [../../README.md](../../README.md).

```text
L0 entry → L1 hard constraints/goals → L2 architecture map → L3 domain chapters → L4 engineering gates → L5 how-to
```

This tree keeps **design** and **how-to** (ops runbooks, user docs, local deploy notes).  
Process artifacts (implementation plans, role handbooks, handshake copies, raw stress/drill dumps) **must not be newly checked in**; local scripts write to `tmp/ops-records/` (gitignored). Historical leftovers may still appear with English mirrors.

---

## L0 · Entry and rules

| Doc | Purpose |
|---|---|
| **This page** | Layered navigation |
| [STRUCTURE.md](./STRUCTURE.md) | Layering, edit rules, numbering, bilingual rules |

**How to read**

| Role | Path |
|---|---|
| Newcomer / architect | L0 → L1 → L2 → L3 by domain |
| Developer | Skim L1–L2 → relevant L3 → L4·30 |
| Tester | L2 acceptance intuition → L3 scenarios → L4·31 |
| Operator | L2 HA summary → L4·32 → L5 ops |
| Customer / SDK | L4·33 → L5 user (do not start from internal L3) |
| Auditor | L1 + L4·28 + in-scope L3; cross-check L2·13/35/37 |

---

## L1 · Hard constraints and goals (before mechanisms)

| Doc | One-liner |
|---|---|
| [design/00-principles.md](./design/00-principles.md) | Compute/storage split · self-heal · online scale without moving history; heal/scale lists; consistency tiers |
| [design/34-architecture-goals.md](./design/34-architecture-goals.md) | HA · high concurrency · strong consistency · user-transparent ops |
| [design/37-design-rationale.md](./design/37-design-rationale.md) | Roles / flows / components / features **must** answer the five rationale questions |

On conflict: L1 beats every lower-layer slogan.

---

## L2 · Architecture map

| Doc | One-liner |
|---|---|
| [architecture.md](./architecture.md) | System overview, component summary, paths and acceptance; details → L3 |
| [design/35-component-roles.md](./design/35-component-roles.md) | Per component: does / does not / authority / collaboration |
| [design/13-flows-and-diagrams.md](./design/13-flows-and-diagrams.md) | Full flow and diagram catalog |
| [design/29-architecture-spec-catalog.md](./design/29-architecture-spec-catalog.md) | Spec catalog: problem → solution → authoritative chapter |

After L2 you should know: faces of the system, where authoritative data lives, and the main paths.

---

## L3 · Domain chapters (by domain; numbers ≠ read order)

Full table and in-domain order: [design/README.md](./design/README.md).

| Domain | Chapters | Covers |
|---|---|---|
| **A Storage & ledger** | 01, 03, 10, 11, 17, 19, 20, 24 | Ledger, write/recover, vs BK, OL duties/contract, offload, AR |
| **B Metadata & ownership** | 02, 05, 06, 09, 22, 27 | Meta sharding, bundle, fence, broker lifecycle, orphan, dual meta |
| **C Subscription & dispatch** | 04, 07, 18 | Cursor, multitenancy, four modes |
| **D Client & ingress** | 08, 14, 21, 23 | Backpressure, Proxy, wire protocol, producer idempotency |
| **E Availability advanced** | 12, 15, 16, 26 | Combined failures, failover window, warm standby, standby wire |
| **F Control plane** | 25 | Admin API |

Dependency hint: Produce needs A+B+D; consume adds C; HA adds E; OL integration requires 19/20.

---

## L4 · Engineering gates

| Doc | Role |
|---|---|
| [design/28-design-audit-requirements.md](./design/28-design-audit-requirements.md) | Audit: six dimensions, propagation, gates |
| [design/30-engineering-quality.md](./design/30-engineering-quality.md) | Dev: four qualities |
| [design/31-test-strategy.md](./design/31-test-strategy.md) | Test: five layers |
| [design/32-operations.md](./design/32-operations.md) | Ops: install through recovery |
| [design/33-customer-usage.md](./design/33-customer-usage.md) | Customer: external wording spec |
| [design/36-production-grade-bar.md](./design/36-production-grade-bar.md) | All roles: production-grade bar |

L4 **does not invent** L1/L2 invariants; it only defines how to accept or reject.

---

## L5 · How-to (ops / user / deploy / enterprise)

| Doc | Purpose |
|---|---|
| [ops/README.md](./ops/README.md) | Runbooks / observability |
| [user/README.md](./user/README.md) | Customer usage |
| [deploy/local-k8s.md](./deploy/local-k8s.md) | Local test topology (not production-equivalent) |
| [enterprise/README.md](./enterprise/README.md) | Enterprise collaboration docs (Jifeng Docs, etc.) |

Dependent repo: **open-ledger** (storage implementation and OL design).

---

## Quick links (by task)

| Task | Open |
|---|---|
| Understand the whole | L1 → [architecture](./architecture.md) → [13](./design/13-flows-and-diagrams.md) |
| Change an invariant | L1 → related L3 → [28 propagation](./design/28-design-audit-requirements.md) → [37](./design/37-design-rationale.md) |
| Implement a capability | Related L3 → [30](./design/30-engineering-quality.md) → [35](./design/35-component-roles.md) |
| Write tests | [31](./design/31-test-strategy.md) → `test/chaos` / `test/opsdrill` / `test/stress` |
| On-call | [32](./design/32-operations.md) → [ops](./ops/README.md) |
| Write an app | [user](./user/README.md) |
| Enterprise collaboration (Jifeng) | [enterprise/jifeng-docs](./enterprise/jifeng-docs.md) |
| Claim production-grade | [36](./design/36-production-grade-bar.md) |
