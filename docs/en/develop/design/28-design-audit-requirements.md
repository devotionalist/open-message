# Design audit requirements

> Language: [中文](../develop/design/28-design-audit-requirements.md) | **English**

Principles: [00-principles.md](./00-principles.md).  
Scope: `docs/zh/develop/architecture.md`, `docs/zh/develop/design/*`, `docs/zh/test/deploy/*`, and chapters in the sibling repo [open-ledger](../../../../open-ledger/) that relate to the Broker contract (at least `docs/design.md` §3/§6.4/§9/§10).

**Purpose**: Before implementation and milestone freeze, review designs against a shared standard for soundness and architecture / consistency / recovery / HA·concurrency / ops defects, and mandate “fix propagation” plus regression.

---

## 1. When an audit is mandatory

| Trigger | Requirement |
|---|---|
| Major duty change (OM/OL Meta, ledger rollover, Ownership, Recover) | Full six-dimension audit |
| After closing a batch of Critical design defects | **Re-audit** (at least the regression table + propagation check) |
| M1 / M2 / M3 exit review | Gates in §7; open Criticals block “design freeze” |
| New detail chapter or invariant change | Local audit of that chapter + cross-referenced chapters |

Deliverable: audit findings (Markdown / Canvas OK) with severity, evidence paths, failure scenarios, and fixes; **must not** be impression scores only.

---

## 2. Severity

| Level | Definition | Gate |
|---|---|---|
| **Critical** | Implementing as written would lose acknowledged data, fork dual-writes, delete a live ledger by mistake, or directly contradict an authoritative chapter and get copy-pasted | **Must fix text** before design freeze / corresponding milestone exit |
| **Important** | Implementation path not nailed, contract gap, ops not executable; not immediate data loss but will burn production | Must fix text before coding that path |
| **Polish** | Wording, cross-refs, stale index, non-normative leftovers | Clear on next doc cleanup |

**Accepted risks** must be a separate table (e.g. crash window, M2 not cross-failover exact-once, Qa secondary failure) and must not be mixed with defects.

---

## 3. Six-dimension checklist

Each dimension must answer the questions below; any “no” becomes a finding (or an explicit accepted risk pointing at a chapter).

### 3.1 Soundness

Authoritative template and master tables: [37-design-rationale.md](./37-design-rationale.md).

1. Do all in-scope **roles / flows / components / features** have rationale (37’s five questions: problem, choice, alternatives rejected, cost, acceptance)? Missing → finding on this dimension.  
2. Do they meet [00](./00-principles.md)’s three hard constraints (compute/storage split, self-heal, online scale without moving historical message bodies)?  
3. Are they checked against [34](./34-architecture-goals.md)’s four goals (HA/concurrency/strong consistency/user-transparent) without trading dual-primary for transparency, disk moves for scale-out, or claiming exactly-once beyond the milestone?  
4. Are key paths registered in the [13](./13-flows-and-diagrams.md) catalog with design/sequence diagrams (or a clear pointer to a detail-chapter diagram)?  
5. Are component boundaries consistent with the Pulsar/BK isomorphic narrative (Broker soft state; OL owns LedgerMeta/AR; OM owns Ownership/Index/Cursor)?  
6. Is there any fantasy of “single atomic CAS across OM Meta + OL Meta”? Does ledger rollover pre-create the successor, attach Index and switch writes immediately, then Close the old ledger after drain, with compensation?  
7. Are milestone promises honest (e.g. M2 idempotency ≠ cross-crash exact-once)?

### 3.2 Architecture

1. Is each authoritative data location unique? (LedgerMeta / OffloadLocation / ledgerId issuance / Bookie registry → OL; Index chain / Ownership / Cursor → OM)  
2. Are Client API / Admin / wire protocol / Standby streams cleanly faceted without overlapping duties?  
3. Is the control plane too thin (LoadManager, reconciliation, failure detection) so the HA narrative cannot land?  
4. Conflicts with open-ledger docs (Recover, AR OPEN fence, orphan fields)?

### 3.3 Data consistency

1. At most one primary per bundle; Fence/Recover/chain attach complete before Produce Ready?  
2. Acknowledged Receipt ⊆ reached Qa; is LAC released continuously?  
3. Cursor: is authority only in CursorStore? Is Standby forbidden from `max(local, Meta)`?  
4. Shared: does `CasAdvance` forbid skipping `individualAcks` holes? Does Unload flush the full CursorValue?  
5. Orphan: sampling deletes forbidden, re-attach forbidden by default, primary path MarkOrphan?  
6. Idempotency: do same-Owner / cross-failover promises match [23](./23-producer-idempotency.md) with no retreat wording elsewhere?

### 3.4 Failure recovery

1. Against [00 §4](./00-principles.md): detection / isolation / convergence / resume service / data semantics / storm control all present?  
2. Old primary zombie: do epoch + Fence guarantee it cannot reach Qa?  
3. Owner still holds a valid epoch and hits `ErrFenced` (AR) → same-primary ledger rollover specified ([03](./03-autorecovery.md))?  
4. Is Recover algorithm authority a single pointer to OL §6.4? Does OM still retain “fence only last fragment / fill Qw”?  
5. Stuck `IN_RECOVERY` forbidden from fake CLOSED?  
6. Combined failures covered: [12](./12-cross-failure-scenarios.md) + OM-only / OL-only / dual Meta?

### 3.5 High availability / high concurrency

1. Is the crash window acknowledged with stage-one mitigations (Drain, Proxy/SDK retry, detection, ledger rollover)?  
2. Can Promote happen before full TTL, and share the same Ownership CAS as TryAcquire? Are related chapters (06/09/15) synced?  
3. Is semi-automatic LoadManager + `max_bundles_per_broker` an M2 exit condition?  
4. Are concurrency ceilings clear: single OPEN ledger / single Dispatcher / hot keys do not scale linearly with added Brokers?  
5. Proxy Lookup thundering herd, NodeStore/RoutingTable hotspots — mitigations?  
6. Isolation groups have min capacity so shrink cannot leave a single point?

### 3.6 Operations

1. Executable **Runbooks** (detect→isolate→recover→verify): OM Meta down, OL Meta down, dual down, Drain/Unload, Promote, Orphan GC, Trim, Offload?  
2. Does Admin API cover day-2 (1:1 with runbooks)? Dangerous ops require second confirmation?  
3. Metrics / alerts / SLOs catalogued and linked to runbooks?  
4. Backup/Restore: dual Meta + Bookie/cold-tier objects; joint restore order; forbid treating one face as full DR?  
5. Rolling upgrade component order and version skew / rollback conditions?  
6. Chaos: C13/C14/C15 (and key paths) in the matrix and Nightly, not only as feature IDs?  
7. Local/test topology clearly distinguished from production ops?

---

## 4. Fix-propagation check (mandatory)

After changing a “primary chapter”, scan the satellite chapters below; forbidding one-place-only edits:

| Primary conclusion | Must sync |
|---|---|
| Promote may precede TTL | `16` → `06`, `09`, `15`, `26` |
| Recover = OL §6.4 | `11` → `01`, `13`; delete conflicting pseudocode |
| Cursor = CursorStore | `16` → `26`, acceptance items |
| M2/M3 idempotency boundary | `23` → `08`, `12`, `15`, `architecture`, `13`, `10` |
| MarkOrphan / no re-attach | `22` → `02`, `12`, `20`, architecture Client API, OL schema |
| Ownership includes standby/lastRenewAt | `16` → **`02` authoritative schema** |
| LoadManager M2 | `05` → `09`, `25` |
| Dual-Meta reconciliation | `27` → chaos table, runbook, metrics |

Audit reports must include a **“Propagation check”** subsection: paths scanned and remaining drift.

---

## 5. Alignment with open-ledger

| Topic | OM side | OL side must agree |
|---|---|---|
| Recover | Call Client only; no forked algorithm | `design.md` §6.4 |
| AR vs OPEN fence | Broker same-primary ledger rollover | §9; interaction with HOT_DELETED/offload |
| Orphan | MarkOrphan + full reconciliation | §10; `createdAtMs` / `orphanMarked` |
| OffloadLocation | Not stored in Index | LedgerMeta field |
| ledgerId | Broker does not issue | Client issues |

On conflict: **algorithms/storage Meta follow OL**; business orchestration follows OM; OM detail chapters become pointers and must not copy drift-prone step pseudocode.

---

## 6. Report format (minimum fields)

```text
Title / audit time / scope
Overall judgment (≤5 sentences)
Prior Critical regression table: Fixed | Partial | Open
This round’s findings:
  id | severity | dimension | title | evidence(path + quote gist) | failure scenario | suggested fix
Accepted-risk table
Doc contradiction table (chapter A vs B)
Ops maturity scorecard (designed / thin / missing)
Propagation check (paths scanned + remaining drift)
Suggested fix order
```

On re-audit, re-run §4 propagation; do not assume “primary chapter fixed = whole cluster consistent”.

---

## 6.1 How to judge “audit results are correct” (decided)

Correctness of audit conclusions does **not** rest on auditor confidence; it rests on reviewable evidence + adversarial validation + regression.

### Each finding must be falsifiable

Every Critical/Important must have all of: evidence (path+quote or clear absence), failure scenario, suggested fix. Missing any → the item is invalid and cannot gate.

### Severity calibration

Strictly per §2: accepted risks (crash window, M2 not cross-failover exact-once, Qa secondary failure, etc.) must not be labeled Critical. Mis-/under-reports are challenged with §2 definitions.

### Adversarial validation (other roles check the audit)

| Role | How to prove the audit right/wrong |
|---|---|
| Architect | Evidence cherry-picked? Exemption too wide? |
| Developer | Fix still not implementable? |
| Tester | Required scenarios map to cases/Chaos IDs? |
| Operator | Ops-dimension conclusions land as runbook/Admin? |
| Customer | Internal details mislabeled as external promise defects? |

Audit `PASS` but rejected by Dev/Test/Ops as unimplemented/untestable/unoperable → this round alone cannot exit production-grade.

### Propagation and re-audit

- “Primary chapter fixed” must pass §4; satellite chapters with reverse wording → regression table **Partial**, not Fixed.  
- Every re-audit must run §8; still present = miss or fake fix.  
- OM vs OL conflict: algorithms follow OL; OM orchestration pointer counts as aligned.

### Operational definition (all required for this round to be reliable)

1. Report fields complete (§6); every Critical/Important judgment reproducible.  
2. §8 high-sensitivity items all Fixed/Open/Partial, none “unscanned”.  
3. §4 propagation lists paths scanned.  
4. Architect has written accept/reject for false positives.  
5. Dev confirms fix “implementable”; Test/Ops confirm related dimensions “testable/operable” (handshake OK).  
6. Next re-audit: no silently resurrected Critical.

Details in this doc; production bar in [36](./36-production-grade-bar.md).

---

## 7. Gates

| Gate | Condition |
|---|---|
| **Design freeze (before coding main paths)** | No open Critical; Important has explicit deferred milestone |
| **M2 design exit** | C6 LoadManager, C5 reconciliation task, Orphan primary path, same-Owner idempotency promise, propagation check pass; ops: at least draft runbooks for Drain/Unload/orphan |
| **M3 design exit** | Standby Promote early-detection wording consistent end-to-end, cross-failover idempotency, Offload state machine, C13–C15 in drill table; ops: thin backup/restore chapter + dual-Meta runbook + metrics catalog |
| **Claim “production HA”** | Qa≥2 + AR SLO; isolation-group min capacity; Backup/Restore drillable; not only M1 Qa=1 sandbox; **six-role outputs meet [36](./36-production-grade-bar.md) production grade** |
| **Milestone exit** | Handshake includes 36 production-grade column; no “skeleton/chat-only” items on the completion list |

---

## 8. Known high-sensitivity contradictions (must scan)

Recurring drift points from past audits; **every re-audit must grep / re-read**:

1. `06` “no new primary before lease expiry” vs `16` early Promote  
2. `01`/`13` Recover wording vs OL §6.4  
3. `02` OwnershipRecord fields vs `16` standby/lastRenewAt  
4. architecture `CasAdvance` vs `04`/`18` Shared hole safety  
5. Client API list includes `MarkOrphan`?  
6. “M2 idempotency” written as a cross-failover guarantee?  
7. Chaos matrix includes C13–C15?  
8. Orphan “sampling” / “re-attach” bans written back in?

---

## 9. Related docs

| Doc | Purpose |
|---|---|
| [00-principles.md](./00-principles.md) | Self-heal / scale checklists |
| [27-dual-meta-ops.md](./27-dual-meta-ops.md) | Dual-Meta reconciliation and faceted failure |
| [22-orphan-gc.md](./22-orphan-gc.md) | Orphan safety rules |
| [23-producer-idempotency.md](./23-producer-idempotency.md) | Idempotency stage promises |
| Audit artifact examples (historical) | In-session Canvas `design-audit-v2` / `v3` (non-normative body) |
| Production-grade bar | [36-production-grade-bar.md](./36-production-grade-bar.md) |
| Architecture spec catalog | [29-architecture-spec-catalog.md](./29-architecture-spec-catalog.md) |
| Production-grade all-role bar | [36-production-grade-bar.md](./36-production-grade-bar.md) |
| Design rationale | [37-design-rationale.md](./37-design-rationale.md) |
| Design index | [README.md](./README.md) |
