# Documentation organization (layered)

> Language: [中文](../STRUCTURE.md) | **English**

**Canonical entry (Chinese):** [../README.md](../README.md).  
**English entry:** [README.md](./README.md).  
This page defines **where docs live, how to read them, and how to change them**. Content lives in each layer’s body.

---

## 0. Bilingual docs

| Rule | Detail |
|---|---|
| Authority | **Chinese** `docs/**` is the sole authority for design invariants and customer promises |
| English mirror | `docs/en/**` uses the **same relative paths** as Chinese (e.g. `docs/design/01-ledger.md` ↔ `docs/en/design/01-ledger.md`) |
| No dual authority | English must not invent semantics; on conflict, Chinese wins and English is fixed |
| Same-PR sync | When editing Chinese prose, update the English twin in the same change (or a short follow-up; no long drift) |
| Language switcher | Top of each Chinese page: `Language: **中文** \| [English](./en/…)`; English pages link back to Chinese |
| In-tree links | Links inside English pages point at `docs/en/…`; only the language switcher points at Chinese |
| Process artifacts | Still **do not add** process artifacts per §1.6; historical leftovers already in-tree may have English mirrors |

---

## 1. Layer model (mandatory)

```text
L0  Entry & rules     Where you are, read order, edit rules
L1  Hard constraints  Non-negotiable contracts (before mechanisms)
L2  Architecture map  Shape of the system, roles / flows / spec catalog
L3  Domain chapters   Implementable design by domain
L4  Engineering gates Audit / dev / test / ops / customer / production bar
L5  How-to            Ops runbooks, user docs, deploy notes
```

**Progression rules:**

1. A lower layer must not contradict an upper layer (L3 must not violate L1).  
2. Default read order **L0→L1→L2→L3 as needed→L4→L5**; never reverse-engineer architecture invariants from an L5 runbook.  
3. New docs must declare their layer and appear in the matching table on [README.md](./README.md) (and the Chinese [../README.md](../README.md)).  
4. Do **not** renumber/move files unless you update all in-repo links; prefer organizing navigation within the layer.  
5. Chat conclusions must land in the matching layer body; chat is not authoritative.  
6. **Do not check in process artifacts**: implementation plans, role handbooks, handshake copies, raw stress/drill dumps. Keep those in issues or local `tmp/ops-records/` (gitignored).

---

## 2. Directory placement

| Path | Layer | Contents |
|---|---|---|
| `docs/README.md` | L0 | **Chinese** hub and layered nav |
| `docs/en/README.md` | L0 | **English** hub (same structure) |
| `docs/STRUCTURE.md` | L0 | Organization rules (incl. bilingual) |
| `docs/en/STRUCTURE.md` | L0 | This English mirror |
| `docs/design/00`, `34`, `37` | L1 | Hard constraints, four goals, rationale mandate |
| `docs/architecture.md` | L2 | Overview (summary; details → L3) |
| `docs/design/13`, `29`, `35` | L2 | Flows catalog, spec catalog, component roles |
| `docs/design/01`–`27` | L3 | Domain chapters (see design/README) |
| `docs/design/28`–`33`, `36` | L4 | Audit and engineering specs |
| `docs/ops/`, `docs/user/`, `docs/deploy/`, `docs/enterprise/` | L5 | Ops, user, local deploy topology, enterprise collaboration docs |

`docs/design/README.md` / `docs/en/design/README.md` = layered index for L1–L4 inside `design/` (not a second hub; the hub remains `docs/README.md` / `docs/en/README.md`).

---

## 3. Edit checklist

```text
[ ] Which layer? Is it listed on the README for that layer?
[ ] Conflict with an upper layer? Fix the upper layer first or state priority
[ ] New L3 capability: registered in 13 flows? 35 roles? 37 rationale? 29 catalog row?
[ ] L4/L5 inventing L1/L2 invariants? → forbidden; open a design gap
[ ] Process artifact (plan / one-off record)? → keep out of docs; fold into design or local tmp
[ ] Production bar / handshake need updates (36)?
[ ] English twin under docs/en/ updated? Language switcher links correct?
```

---

## 4. Numbering

Digits in `design/NN-*.md` are **historical IDs**, **not** read order.  
Read order follows the layered tables in [README.md](./README.md); in-domain order follows [design/README.md](./design/README.md).
