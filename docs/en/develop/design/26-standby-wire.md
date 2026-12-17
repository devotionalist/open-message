# Warm Standby sync protocol (thin chapter; M3)

> Language: [中文](../develop/design/26-standby-wire.md) | **English**

Upstream: [16-warm-standby.md](./16-warm-standby.md), [21-wire-protocol.md](./21-wire-protocol.md).  
**Capability is mandatory**; scheduled after Phase 1 (graceful ownership change, retry, idempotency, lease, roll) meets the bar.

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Standby pre-warm needs Primary→Standby soft-state channel |
| Choice | Broker↔Broker dedicated stream (not Client hot path); see 16 |
| Rejected | Standby writes authoritative message disk; cover cursor with max(local, Meta) |
| Cost | Extra bandwidth and protocol surface |
| Acceptance | Consistent with 16 Promote invariants |

## 1. Channel choice (decided lean)

| Option | Conclusion |
|---|---|
| Reuse Client `OM` frame | **No**; Standby is not a tenant Client |
| **Broker↔Broker internal stream** | **Decided**: separate gRPC / internal frame (may share Admin port, different path) |
| Full soft state via Metadata | **Ban** on hot path; Meta only stores Promote-related pointers |

## 2. Message types (conceptual)

```text
StandbyHello { bundle, primaryEpoch, standbyId }
StandbyOffer { accepted, epoch }
TailHint { openLedgerId, lac, cursorSnapshots[] }     // low-freq or on-change push
CursorDelta { topic, sub, markDelete, ver }
Invalidate { reason }                                  // primary lost / Unload
PromoteIntent { expectEpoch }                          // Standby→Meta only, not this stream
```

Primary **pushes** soft state; Standby **does not** write OL LedgerMeta, **does not** Append.

## 3. With Promote / Fence

- Promote predicates and detection: [16](./16-warm-standby.md) §3 / §3.1 (**may precede full TTL**; needs Renew lag / Unload / lease fallback).  
- After promote succeeds **must** still run `OL.Fence+Recover`; wire protocol speed cannot skip it.  
- Cursor calibration: **only trust CursorStore**, not mirror max.  

## 4. Phases

| Phase | Deliverable |
|---|---|
| M1–M2 | No Standby stream; docs and interfaces reserved |
| M3 | Hello/TailHint/CursorDelta; drill short-path Recover |

## 5. Acceptance

1. Capture shows no Client magic `OM` mixed into Standby stream (or clearly separate ports).  
2. Primary process kill → Standby Promote + Fence; no dual-write.  
3. When soft state lags, degrades to cold Recover and remains correct.  
