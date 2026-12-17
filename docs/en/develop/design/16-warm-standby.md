# Warm Standby (hot standby Broker) detail

> Language: [中文](../develop/design/16-warm-standby.md) | **English**

Upstream problem: [15-availability-failover-window.md](./15-availability-failover-window.md).  
Related: [06-fencing-consistency.md](./06-fencing-consistency.md), [09-broker-lifecycle.md](./09-broker-lifecycle.md), [02-metadata.md](./02-metadata.md), [01-ledger.md](./01-ledger.md).

## 0. Priority (decided)

**This chapter’s capability is mandatory**, scheduled in Phase 2 / M3: first make **graceful Unload, Proxy/SDK retry, produce idempotency, lease/detection, periodic roll** (Phase 1) solid and meeting the bar, then land warm standby.

Warm Standby is **not** a ready-made Pulsar capability; it is an advanced delivery item of this architecture. Without it the system must still be fully usable (cold failover), but the **delivery checklist includes warm standby; do not cut it**.

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Cold failover Acquire + long Recover window is too large |
| Choice | Single Standby pre-warms soft state; early-detect Promote (≠ wait full TTL) + still Fence |
| Rejected | Dual-active successful writes; skip Fence; wait full TTL before promote |
| Cost | Extra node memory/stream; detection false-positive risk (constrained by Renew lag) |
| Acceptance | Chapter 16 invariants; Promote mutually exclusive with TryAcquire |

## 1. Goals

Without **changing the single-writer / ledger fencing model**, compress the unavailability window after Owner crash from:

```text
Acquire + cold load + long Recover + establish connections
```

down to:

```text
Fast detection + Fence (required) + short-path align + promote Ready
```

**Banned (architectural constraints, not feature cuts)**: dual-active successful Produce; omitting Fence; Standby locally persisting authoritative message disks.

## 2. Roles

| Role | Duties |
|---|---|
| **Owner (Primary)** | Sole sequencing and Append; returns Receipt to Client/Proxy; renews ownership lease |
| **Standby (Hot)** | Does not successfully write externally; pre-warms soft state; may read-prefetch; ready to promote anytime |
| **Metadata** | Records `primary` + `standby`; CAS promote; lease still based on primary |

Same bundle: **at most 1 Primary + 1 Standby** (multi-Standby chains are a separate evolution if needed; default one standby).

```mermaid
flowchart TB
  subgraph bundle [Bundle_X]
    P[Primary_Broker]
    S[Standby_Broker]
  end
  Meta[(OwnershipStore)]
  BK[(Bookies)]
  Proxy[Proxy_or_Client]

  Proxy -->|Produce_Consume| P
  P -->|Append_Qa| BK
  P -->|soft_state_stream| S
  S -.->|optional_tail_read| BK
  Meta -->|primary+standby+epoch| P
  Meta -->|standby_assignment| S
```

## 3. Metadata structure extensions

Extend OwnershipRecord (compatible: no standby field = cold failover):

```text
OwnershipRecord {
  brokerId, brokerAddr, epoch, leaseExpireAt, version   // existing = Primary
  standby: StandbyInfo? {
    brokerId:   string
    brokerAddr: string
    syncEpoch:  uint64    // soft-state generation Standby has applied; may align with epoch
    ready:      bool      // whether pre-warm reached promote threshold
    assignedAt: int64
  }
}
```

API deltas (**Ownership single CAS face**; mutually exclusive with cold-path `TryAcquire`, same key):

```text
AssignStandby(bundle, standbyBrokerId) -> CAS
ClearStandby(bundle, expectVersion)

// Decided: Promote itself is fencing; need not wait full lease TTL
PromoteStandby(bundle, standbyBrokerId, expectPrimaryEpoch) -> newEpoch
  Predicates (all must hold):
    1. record.standby.brokerId == standbyBrokerId
    2. record.epoch == expectPrimaryEpoch
    3. Failure detection holds (see §3.1) — **not** “must now > leaseExpireAt”
  Success: epoch' = epoch+1; primary = former standby; clear standby; lease handed to new primary
  Failure: another already Promote / TryAcquire / Primary still healthy renewing → this Standby backs off or cold Acquire
```

### 3.1 Failure detection (decided: may precede full TTL)

Detection goal: compress T0→T3 in [15](./15-availability-failover-window.md) so warm standby “fast detection” holds.

| Signal | Use |
|---|---|
| SoftStateStream consecutive missed Heartbeat ≥ N (e.g. 3) and past `syncStaleThreshold` | Standby-side primary suspicion |
| Primary Renew lag to Meta (Meta-visible `lastRenewAt`, or remaining lease ≪ TTL/2 with no renew) | Cluster-side confirmation |
| Optional: φ accrual / peer Broker probes | Suppress single-channel false positives |

**Promote allowed when (decided)**: `(stream_stale ∧ renew_lag)` **or** Primary already `Unload` **or** `now > leaseExpireAt` (cold fallback).  
**Banned**: Promote after a single packet loss; Promote succeeding while lease is still actively Renewing.

After Promote succeeds, old Primary’s next Renew/write → CAS fail / epoch mismatch → **stop writing immediately** (independent of full TTL).  
Cold path without Standby may still `TryAcquire` (after lease expire or Unload); **ban** parallel dual success with a legitimate Promote (same Ownership CAS).

## 4. Which soft state to sync (whitelist)

Standby **only replicates discardable, rebuildable in-memory state**; authority remains Meta/Bookie.

| Category | Sync content | Method | Use on promote |
|---|---|---|---|
| **Ownership view** | bundle epoch, topic list | Meta subscription + Primary push | Immediately know which topics are owned |
| **Ledger view** | LedgerIndex mirror, openLedgerId, LAC hint | Primary push checkpoint | Fewer Meta reads |
| **Cursor hot positions** | Each sub’s markDelete (memory) | Periodic push / change stream | Less wait on CursorStore; still calibrate against Meta authority |
| **EntryCache tail** | Recent N MB OPEN ledger entries | Push or Standby self Read tail | Instant consume resume |
| **Connection pool** | Connections to relevant Bookies | Standby self-builds | Avoid cold connect |
| **Not synced** | Client connections, in-flight Send not yet Qa, local sequencer “unacked holes” | — | Un-Receipted still retried by Client |

### 4.1 Soft-state channel

```text
Primary → Standby: SoftStateStream (same-intranet binary)
  messages:
    Snapshot { bundleEpoch, topics[], ledgerIndex, cursors[], lac, cacheWatermark }
    Delta   { type: CURSOR|LAC|CACHE_ENTRY|TOPIC_LOAD|TOPIC_UNLOAD, ... }
    Heartbeat { primaryEpoch, ts }
```

- At least one Delta/Heartbeat every `syncInterval` (e.g. 100ms–1s).  
- Standby `ready=true` when: a full Snapshot was received, `now - lastSync < syncStaleThreshold`, and `syncEpoch == primary.epoch`.  
- Channel down → `ready=false`; degrades to cold Standby (may still take ownership, but window grows).

## 5. What Standby **must not** do

1. Return a **successful SendReceipt** to Client (may reject or 307 to Primary).  
2. Ordinary Append to OPEN ledger (unless already promoted and Fence completed).  
3. Treat soft state as authority overwriting CursorStore / LedgerIndex (after promote must **calibrate against OM Meta**; LedgerMeta remains only in open-ledger).  
   Sync wire protocol: [26-standby-wire.md](./26-standby-wire.md).
4. Succeed at `Promote` while Primary is **still healthy Renewing** (anti dual-primary). Before full TTL, if detection holds and Renew has stopped, Promote is **allowed** (§3.1).

## 6. Happy path

### 6.1 Assign Standby

```mermaid
sequenceDiagram
  autonumber
  participant LM as LoadManager
  participant Meta as OwnershipStore
  participant P as Primary
  participant S as Standby

  LM->>Meta: AssignStandby(bundle, S)
  Meta-->>P: watch notify
  Meta-->>S: watch notify
  S->>P: Connect SoftStateStream
  P-->>S: Snapshot
  S->>Meta: optional report ready=true via CAS standby.ready
```

Selection policy: different machine/rack; same isolation group; avoid same failure domain as Primary.

### 6.2 Steady state

- Primary: serve Client + push soft state.  
- Standby: update mirror; optionally `Read` chase LAC to fill cache; **does not accept writes**.  
- Proxy: Lookup still points at Primary; may cache Standby address only for failover optimization (optional).

## 7. Promote path (crash failover)

### 7.1 Sequence

```mermaid
sequenceDiagram
  autonumber
  participant P as Primary
  participant S as Standby
  participant Meta as OM_Metadata
  participant OL as open_ledger_Client
  participant Proxy as Proxy

  Note over P: crash
  S->>S: heartbeat missing / lease path
  S->>Meta: PromoteStandby(expectEpoch)
  alt CAS_OK
    Meta-->>S: new epoch=e2, now primary
    S->>OL: Fence(openLedger)
    Note over S,OL: must not omit
    S->>OL: ShortRecover using local lac/cache hints
    S->>Meta: calibrate CursorStore / LedgerIndex if needed
    S->>OL: Create new ledger if old closed
    S->>S: Ready as Primary
    Proxy->>S: retry Produce after NotOwner/timeout
  else CAS_fail
    Note over S: another broker won; become idle or new standby
  end
```

### 7.2 Short-path Recover vs cold Recover

| | Cold failover | Warm promote |
|---|---|---|
| Meta GetChain | Needed | Often already mirrored; version check enough |
| Bookie connect | Cold | Pool already there |
| EntryCache | Empty | Often has tail |
| Cursor | Full pull from CursorStore | Memory position + **one Get calibrate** |
| Fence | Required | **Required** |
| Read-repair tail | May be long | Starts from local LAC hint; usually shorter |

**Calibration rules (decided, mandatory)**:

```text
Before Ready: for each (topic, sub) execute Get(CursorStore)
position := CursorStore.markDelete (and individualAcks whole value)
Banned: max(local mirror, Meta)
Banned: use soft-state mirror directly for external dispatch
```

Reason: local mirror may be ahead of unflushed Meta; taking max makes consumers resume after a “fake ack” → **silent message loss**, breaking at-least-once.  
Local mirror is **only** for warming EntryCache / connections; authoritative position **only trusts CursorStore**. Result: may **redeliver** over the in-memory-acked but unflushed range (acceptable).

Same for short-path Recover LAC hint: hint only shrinks scan start; **Fence coverage + QuorumRead/repair + CAS CLOSED** must not be omitted (algorithm authority: [open-ledger design §6.4](../../../open-ledger/docs/design.md)).

### 7.3 Graceful ownership change (still preferred)

Planned: Primary Drain → may let Standby promote first (Unload+Promote) then kill old process → cleaner than crash; can skip long Recover (normal Close).

## 8. Failures and self-heal

| Failure | Handling |
|---|---|
| Primary down, Standby ready | Fast Promote + Fence + short Recover |
| Primary down, Standby not ready / no Standby | Fall back to cold failover (any Broker Acquire) |
| Standby down | ClearStandby; LoadManager picks another; Primary keeps serving |
| Soft-state stream interrupted | ready=false; Primary may rate-limit or stop push |
| Old Primary zombies | Fence + epoch; Append/renew fails |
| Dual Standby race | Promote CAS succeeds for only one |
| Standby and Primary same-host failure | Anti-affinity at schedule time; cold failover still possible |

## 9. Scale-out relationship

- Add Broker: extra nodes can serve as Standby pools for bundles.  
- Standby **does not change** “scale without moving ledgers”; only extra compute memory.  
- Scale-in: remove Standby first, then Unload Primary.

Resource ledger (design constraint):

```text
Extra memory ≈ sum(EntryCache tail + handles + cursor mirrors) per standby bundle
Network ≈ SoftStateStream bandwidth (usually << message throughput)
```

Policy available: **enable Standby only for hot bundles**; cold bundles use cold failover to control cost.

## 10. Proxy / Client cooperation

| Component | Behavior |
|---|---|
| Proxy | On failure, retry Lookup; optionally prefer former Standby (if already Promote) |
| SDK | Retryable errors + idempotency; do not treat window as fatal |
| Lookup | After Promote succeeds, GetOwner is the new Primary |

Client need not know the Standby concept.

## 11. Invariants

1. At any time at most one Primary can successfully Append/Receipt.  
2. Standby must not successfully write externally before promote completes Fence.  
3. After promote, cursor/ledger authority is the Metadata/Bookie calibration result.  
4. Without Standby the system is fully functional (degrades to today’s cold failover).  

## 12. Phases

| Phase | Deliverable |
|---|---|
| M1–M2 | Phase-1 availability capabilities; Ownership reserves `standby` field |
| M3 | SoftStateStream + Assign/Promote + ready + anti-affinity (**must do**) |
| M3+ | Auto-assign Standby for hot bundles; compare cold/hot `failover_duration` |

## 13. Acceptance

1. Primary kill -9: with ready Standby, `failover_duration` significantly below cold-failover baseline.  
2. During promote, old Primary zombie cannot Receipt.  
3. Standby death does not affect Primary correctness.  
4. With Standby feature off, behavior matches no-warm-standby architecture.  
5. Consume does not lose confirmed prefix (CursorStore calibration); at-least-once duplicates allowed.  

## 14. Conclusion

Warm Standby is the **correct path to compress crash windows under single-writer constraints**: trade memory pre-warm for RTO, **without changing the data-plane model**.  
Together with Proxy retry, graceful release, and produce idempotency it forms a complete availability plan; warm standby alone without retry/graceful release yields limited benefit.
