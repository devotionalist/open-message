# Produce idempotency (decided; promises by milestone)

> Language: [中文](../develop/design/23-producer-idempotency.md) | **English**

Upstream: [08-client-backpressure.md](./08-client-backpressure.md), [15-availability-failover-window.md](./15-availability-failover-window.md), [21-wire-protocol.md](./21-wire-protocol.md).  
**Customer-readable summary** (must not exceed this chapter’s promises): [delivery-semantics.md](../../zh/usage/user/delivery-semantics.md); spec gate: [33-customer-usage.md](./33-customer-usage.md).  
Rationale template: [37](./37-design-rationale.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Timeout/rebind resend causes duplicate Append; worse after ownership change |
| Choice | `(producer_name, sequence_id)` staged: M2 same-Owner memory; M3 Meta across failover |
| Rejected | Default exactly-once; dedupe across rolls via entryId |
| Cost | M2 may still duplicate on crash; M3 Meta write amplification |
| Acceptance | 23 §6; tests must not treat M2 as precise-once across Owner kill |

## 1. Goals (by phase; ban mixing claims)

| Phase | Promises | Does not promise |
|---|---|---|
| **M1** | at-least-once; no server-side dedupe | No duplicates on failover/timeout resend |
| **M2** | **Within same Owner connection lifecycle**: same `(producer_name, sequence_id)` resend → original MessageID, no further Append | Precise-once **across Owner crash failover** |
| **M3** | Idempotency table in OM Metadata (sharded by topic) → still returns original MessageID **across failover** | — |

M2 value: Proxy/SDK timeout retry and connection flicker rebind to the **same still-alive Owner** are safe.  
Business dedupe across ownership change: M2 relies on graceful Unload shrinking the window + application layer; **precise-once across crash is an M3 acceptance item**, and must not be written into M2 exit criteria.

## 2. Key and window

```text
IdemKey = (topic, producer_name)
sequence_id: uint64   // Client monotonic
```

| Item | Convention |
|---|---|
| Dedupe grain | On Owner: `lastSequenceId` + ring buffer `seq → MessageID` |
| Window | Last **1024** receipts per `(topic, producer)`; overflow drops the oldest seq (no whole-map clear) |
| M2 persistence | **Owner memory only** (Unload may best-effort flush snapshot to successor; crash loses it) |
| M3 persistence | OM Meta `idem/{topic}/{producer_name}`: `lastSeq` + window. The Owner **hydrates once** on the first idempotent Send; later hot-path lookups are memory-only. Before Receipt, persist **coalesces Cas per producer** (BatchSend / concurrent Sends share one write). Drain / Unload force-flush dirty receipts. After failover the new Owner hydrates again. |

## 3. Protocol fields

See [21](./21-wire-protocol.md):

- `Producer`: `producer_name` (required for idempotency), `initial_sequence_id?`  
- `Send` / `SendReceipt`: carry `sequence_id`; duplicate already-acked seq → same Receipt, no Append  

## 4. Broker state machine (M2 memory)

```text
on Send(seq):
  if seq in map:           → return cached MessageID
  if seq < base:           → ErrOutOfOrder / ignore (configurable)
  if seq > last+W:         → reject or backpressure (pipeline cap W)
  // Allow concurrent last+1 … last+W; align with LAC contiguous release: Receipt releases in order
  Append via OL Client
  on Qa: map[seq]=MessageID; advance last in order; SendReceipt
```

**Decided pipeline**: do not release higher-seq success to Client while holes are incomplete (align write-path LAC).

## 5. With ownership change

| Event | M2 | M3 |
|---|---|---|
| Duplicate Send on same connection | Dedupe | Dedupe |
| Owner alive, rebind connection | Dedupe if window still present | Same + Meta |
| Owner crash | Window lost → **business duplicates allowed** | Meta hit → no duplicate |
| Graceful Unload | Best-effort hand window to new owner (best-effort, not hard guarantee) | Meta already durable → hard guarantee |

**Must not** use entryId dedupe in place of producer idempotency (entryId restarts after roll).

## 6. Acceptance

1. M2: same Owner duplicate seq → single entry, dual Receipt same MessageID.  
2. M2: after Kill Owner, resend unacked seq → duplicates **allowed** (test asserts “may duplicate,” not “must not duplicate”).  
3. M3: after Kill Owner, resend → no duplicate.  
4. Idempotency off (unnamed producer) = M1 semantics.  
