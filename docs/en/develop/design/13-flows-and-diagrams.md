# End-to-end flows: design diagrams and sequence diagrams (catalog)

> Language: [中文](../develop/design/13-flows-and-diagrams.md) | **English**

**Status**: architecture-side **authoritative catalog of flows and design diagrams**. Chapters may have local diagrams; on conflict with this catalog, this catalog + that chapter’s textual invariants win, and a propagation fix must be opened.  
Four goals: [34](./34-architecture-goals.md).  
**Duties**: [19](./19-open-ledger-integration.md), [20](./20-broker-openledger-contract.md).

Coverage: Client/Proxy produce/consume → Lookup/backpressure/idempotency → Owner lifecycle → Fence/Recover/ledger roll → four subscription dispatch → Warm Standby Promote → three-face scale → Orphan/Offload/dual Meta → user-transparent path.

---

## Catalog (flow inventory)

| ID | Flow | This section | Related chapters |
|---|---|---|---|
| G0 | Cluster overview architecture | §0 | architecture |
| P1 | Produce (Lookup→Receipt) | §1 | 08, 10, 21 |
| P2 | Produce backpressure / NotOwner / fragment change | §1.3–1.5 | 08, 10 |
| C1 | Consume + Ack (Exclusive) | §2 | 04, 08 |
| C2 | Consume after Failover | §2.4 | 04, 15 |
| F1 | Owner crash cold cut | §3.1–3.2 | 06, 09, 15 |
| F2 | Graceful Unload / Drain | §3.3 | 09, 15, 32 |
| R1 | Fence + Recover | §4 | 11, 20 |
| L1 | Normal ledger roll (pre-create successor → attach/switch writes → drain-Close old) | §5 | 02 §3.1 |
| S1–S3 | Scale-out Broker / Bookie / Meta | §6–§8 | 05, 02, architecture §6 |
| BK-pool | **Hot bookie candidate pool** (seed + registry SoT) | §7 + [20 §3.1](./20-broker-openledger-contract.md) | 20, 01 |
| AR | AutoRecovery under-replication | §9 | 03 |
| PX | **Produce/consume via Proxy** | §10 | 14 |
| ID | **Produce idempotency M2/M3** | §11 | 23 |
| DS | **Shared / Key_Shared dispatch** | §12 | 18 |
| WS | **Warm Standby Promote** | §13 | 16, 26 |
| OR | **Ledger-roll failure → MarkOrphan** | §14 | 02, 22 |
| OF | **Offload cold tier** | §15 | 24 |
| TR | **Owner trim** | §15.1 | 41, 04 |
| DM | **Dual-Meta reconcile** | §16 | 27 |
| SI | **Scale-in Broker** | §17 | 05, 32 |
| UX | **User-transparent path (Client view)** | §18 | 15, 33, 34 |
| IX | **Whole-repo design-diagram index** | §19 | — |
| CR | **Component role functions** (not sequence; role contracts) | [35](./35-component-roles.md) | architecture §7 |

**Rules**: new major flows must register in this table + have a diagram in this section or a chapter; chat-only description does not count as design complete. New component roles must first be written into [35](./35-component-roles.md).  
**Rationale**: every ID must have rationale (guards which invariant / why this order / rejected alternatives)—authoritative summary in [37 §8](./37-design-rationale.md); chapters may deepen. No rationale → must not freeze that flow.

---

## 0. Overview architecture diagram

```mermaid
flowchart TB
  subgraph clientLayer [Client_or_Proxy]
    Prod[Producer]
    Cons[Consumer]
  end

  subgraph computeLayer [Broker]
    Lk[LookupService]
    Own[OwnershipService]
    TM[TopicManager]
    ML[ManagedLedger]
    Disp[Dispatcher]
    OLc[open_ledger_Client]
  end

  subgraph omMeta [OM_Metadata]
    OS[OwnershipStore]
    LI[LedgerIndex]
    CS[CursorStore]
    NS[BrokerNodeStore]
  end

  subgraph ol [open_ledger]
    OLm[OL_LedgerMeta_AR]
    B0[Bookie0]
    B1[Bookie1]
    B2[Bookie2]
  end

  Prod --> Lk
  Cons --> Lk
  Prod --> TM
  Cons --> Disp
  Lk --> OS
  Own --> OS
  TM --> Own
  TM --> ML
  ML --> LI
  ML --> OLc
  OLc --> OLm
  OLc --> B0
  OLc --> B1
  OLc --> B2
  Disp --> ML
  Disp --> CS
  Own --> NS
```

---

## 1. Client: send messages (Produce)

### 1.1 Component collaboration (design diagram)

```mermaid
flowchart LR
  C[Client] -->|Lookup| Any[AnyBroker]
  Any -->|GetOwner| Meta[(OwnershipStore)]
  C -->|Send| Owner[OwnerBroker]
  Owner -->|Append Qa| BK[(Bookies)]
  Owner -->|Receipt| C
```

### 1.2 Sequence: first produce (with Lookup)

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant Any as AnyBroker
  participant Meta as Metadata
  participant Own as OwnerBroker
  participant OL as open_ledger_Client
  participant BK as BookieQuorum

  C->>Any: Lookup(topic)
  Any->>Meta: GetOwner(bundle(topic))
  alt no_owner
    Any->>Meta: TryAcquire(bundle, self)
    Meta-->>Any: epoch=e
    Note over Any: Any becomes Owner
    Any-->>C: LookupResponse(addr=Any, epoch=e)
  else has_owner
    Meta-->>Any: broker=Own, epoch=e
    Any-->>C: LookupResponse(addr=Own, epoch=e)
  end

  C->>Own: Connect + Producer(topic)
  Own->>Own: assert local epoch & Ready
  Own-->>C: ProducerSuccess

  C->>Own: Send(payload)  inflight < maxPending
  Own->>Own: entryId = next++
  Own->>OL: Append(ledgerId, entryId, lac, payload)
  OL->>BK: parallel AddEntry
  BK-->>OL: journal_ack x Qa
  OL-->>Own: OK
  Own->>Own: advance LAC continuously; release Receipt
  Own-->>C: SendReceipt(MessageID=ledgerId:entryId)
```

### 1.3 Sequence: backpressure full window

```mermaid
sequenceDiagram
  participant C as Client
  participant Own as OwnerBroker

  loop until window full
    C->>Own: Send
    Own-->>C: SendReceipt
  end
  Note over C: inflight == maxPending
  C->>C: block or ErrBackpressure
  Own-->>C: SendReceipt (oldest)
  Note over C: inflight--; may Send again
```

### 1.4 Sequence: NotOwner / resend after ownership switch

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant Old as OldOwner
  participant Meta as Metadata
  participant New as NewOwner

  C->>Old: Send
  Old-->>C: SendError(NotOwner) or timeout
  C->>Meta: Lookup via AnyBroker
  Meta-->>C: NewOwner addr, epoch=e2
  C->>New: Connect + Producer
  C->>New: Send(same payload)  Note: M1 at-least-once; M2 idempotent seq
  New-->>C: SendReceipt(MessageID)
```

### 1.5 Sequence: write path Bookie not reaching Qa → change fragment

```mermaid
sequenceDiagram
  autonumber
  participant W as OwnerWriter
  participant OL as open_ledger_Client
  participant BK as Bookies

  W->>OL: Append
  OL->>BK: AddEntry to Qw
  BK-->>OL: only Qa-1 acks / timeout
  OL-->>W: not yet durable
  W->>W: do NOT Receipt
  Note over OL: CAS OL LedgerMeta new fragment
  OL->>BK: rewrite unacked to new quorum
  BK-->>OL: Qa acks
  OL-->>W: Append OK lac
  W->>W: advance LAC; Client Receipt
```

---

## 2. Client: consume messages (Consume + Ack)

### 2.1 Component collaboration

```mermaid
flowchart LR
  C[Consumer] -->|Subscribe Flow| Own[OwnerBroker]
  Own -->|Read cache_or_BK| ML[ManagedLedger]
  Own -->|push Message| C
  C -->|AckCumulative| Own
  Own -->|CasAdvance| CS[(CursorStore)]
```

More dispatch modes (Shared / Key_Shared / Failover): [18-dispatch-modes.md](./18-dispatch-modes.md).

### 2.2 Sequence: subscribe, push, cumulative ack

```mermaid
sequenceDiagram
  autonumber
  participant C as Consumer
  participant Own as OwnerBroker
  participant CS as CursorStore
  participant ML as ManagedLedger
  participant OL as open_ledger_Client

  C->>Own: Lookup then Subscribe(topic, sub, Exclusive)
  Own->>CS: Get(topic, sub)
  alt no_cursor
    Own->>CS: Create markDelete=latest_LAC
  end
  Own-->>C: SubscribeSuccess
  C->>Own: Flow(permits=N)

  loop while permits > 0
    Own->>ML: ReadNext after markDelete
    alt cache_hit
      ML-->>Own: entries
    else
      ML->>OL: Read(ledgerId, entryId)
      OL-->>ML: entries
      ML-->>Own: entries
    end
    Own-->>C: Message(MessageID, payload)
    Note over Own: permits -= unpacked count
  end

  C->>Own: AckCumulative(MessageID)
  Own->>Own: merge buffer markDelete
  Own->>CS: CasAdvance(position)  Note: batched flush OK
  CS-->>Own: OK
  C->>Own: Flow(more permits)
```

### 2.3 Sequence: no-permits backpressure

```mermaid
sequenceDiagram
  participant C as Consumer
  participant Own as OwnerBroker
  participant Disp as Dispatcher

  Note over C,Disp: permits == 0
  Disp->>Disp: stop dispatch
  C->>C: process queue
  C->>Own: Flow(permits=k)
  Own->>Disp: grant k
  Disp-->>C: Message...
```

### 2.4 Sequence: consume continues after Failover

```mermaid
sequenceDiagram
  autonumber
  participant C as Consumer
  participant New as NewOwner
  participant CS as CursorStore
  participant OL as open_ledger_Client

  Note over C: old connection dead
  C->>New: Lookup + Subscribe(same sub)
  New->>CS: Get cursor markDelete
  New->>OL: Fence+Recover open ledger if needed
  New-->>C: SubscribeSuccess
  C->>New: Flow(N)
  New-->>C: Message from markDelete+1  Note: at-least-once possible
```

---

## 3. Server: Owner crash recovery (Failover)

### 3.1 State machine (design diagram)

```mermaid
stateDiagram-v2
  [*] --> Owned_e1
  Owned_e1 --> LeaseExpired: renew_stopped
  LeaseExpired --> Acquiring: NewBroker_TryAcquire
  Acquiring --> Owned_e2: CAS_OK
  Owned_e2 --> RecoveringLedger: Fence_Recover
  RecoveringLedger --> Serving: new_ledger_ready
```

### 3.2 Sequence: full failover

```mermaid
sequenceDiagram
  autonumber
  participant Old as OldOwner
  participant Meta as OM_Metadata
  participant New as NewOwner
  participant OL as open_ledger_Client
  participant C as Client

  Note over Old: crash; lease renew stops
  New->>Meta: TryAcquire(bundle)
  Meta-->>New: epoch=e2
  New->>Meta: GetChain LedgerIndex
  New->>OL: Fence then Recover(L)
  Note over OL: OL LedgerMeta CLOSED
  Note over Old,OL: zombie Append -> ErrFenced
  New->>OL: Create(L2)
  New->>Meta: Cas LedgerIndex append L2
  New->>Meta: Get cursors
  Note over New: Ready

  C->>Old: Send / timeout
  C->>New: Lookup + Send/Subscribe
  New-->>C: Receipt / Messages
```

### 3.3 Sequence: graceful Unload (scale-out migrate ownership)

```mermaid
sequenceDiagram
  autonumber
  participant Old as OldOwner
  participant Meta as OM_Metadata
  participant New as NewOwner
  participant OL as open_ledger_Client

  Note over Old: Drain
  Old->>Old: reject new Producer; wait inflight
  Old->>OL: Close(L, lac)
  Note over OL: OL LedgerMeta CLOSED
  Old->>Meta: flush cursors
  Old->>Meta: Unload(bundle, epoch=e1)
  New->>Meta: TryAcquire epoch=e2
  New->>Meta: GetChain
  New->>OL: Create(L_new)
  New->>Meta: CasIndex set open
  Note over New: Serving
```

---

## 4. Server: ledger Fence + Recover (detail)

**Executor: open-ledger Client** (OL Meta + Bookie); Broker only orchestrates then Cas Index.

### 4.1 Design diagram

```mermaid
flowchart TD
  A[Acquire OK] --> B[OL_Client Recover path]
  B --> C[Fence bookies]
  C --> D[Read repair]
  D --> E[OL Meta CLOSED]
  E --> F[OL Create new ledger]
  F --> G[Cas OM LedgerIndex]
  G --> H[Accept traffic]
```

### 4.2 Sequence

```mermaid
sequenceDiagram
  autonumber
  participant N as NewOwner
  participant OL as open_ledger_Client
  participant Ens as EnsembleBookies

  N->>OL: Recover(ledgerId)
  Note over OL: CAS OL Meta IN_RECOVERY
  OL->>Ens: Fence(ledgerId)
  Ens-->>OL: fence coverage
  OL->>Ens: ReadLastAddConfirmed
  Ens-->>OL: hints
  loop entryId = start ..
    OL->>Ens: QuorumRead(entryId)
    alt found
      OL->>Ens: WriteRepair to full Qw
    else not_found
      OL->>OL: break
    end
  end
  Note over OL: CAS OL Meta CLOSED lastEntryId
  OL-->>N: lastEntryId
```

---

## 5. Server: ledger roll (normal full / timer)

**Decided**: pre-create the successor; when the roll condition is met, Cas-attach and switch new writes immediately; the old ledger only finishes in-flight writes, then auto-Closes. LedgerMeta only in open-ledger. See [02 §3.1](./02-metadata.md).

```mermaid
sequenceDiagram
  autonumber
  participant ML as ManagedLedger
  participant Meta as OM_LedgerIndex
  participant OL as open_ledger_Client

  Note over ML,OL: L still writable
  ML->>OL: Create(L2)
  Note over OL: L2 OPEN; Index still open=L
  ML->>Meta: Cas LedgerIndex append L2 open=L2
  Note over ML: immediately Append on L2; L accepts no new writes
  Note over ML,OL: L in-flight writes finish
  ML->>OL: Close(L, lac)
  Note over OL: OL LedgerMeta CLOSED
  Note over ML: background Create(L3)
```

Failure compensation: [02-metadata.md](./02-metadata.md) / [12-cross-failure-scenarios.md](./12-cross-failure-scenarios.md).

---

## 6. Scale-out: add Broker

### 6.1 Design diagram

```mermaid
flowchart LR
  Bnew[NewBroker] -->|Register| NS[(NodeStore)]
  LM[LoadManager_or_Ops] -->|Unload bundle| Bold[OldBroker]
  Bold -->|release| Meta[(Ownership)]
  Bnew -->|TryAcquire| Meta
  Bnew -->|Recover_or_Create via OL Client| OL[(open_ledger)]
  C[Client] -->|NotOwner then Lookup| Bnew
```

### 6.2 Sequence

```mermaid
sequenceDiagram
  autonumber
  participant Ops as Ops_or_LoadManager
  participant Bold as OldBroker
  participant Bnew as NewBroker
  participant Meta as Metadata
  participant C as Client

  Bnew->>Meta: Register NodeStore
  Ops->>Bold: Unload(bundleX)
  Bold->>Bold: Drain close ledger flush cursor
  Bold->>Meta: Unload CAS
  Bnew->>Meta: TryAcquire(bundleX)
  Meta-->>Bnew: epoch
  Bnew->>Bnew: Load topics lazy on demand

  C->>Bold: Send
  Bold-->>C: NotOwner
  C->>Bnew: Lookup + Send
  Bnew-->>C: Receipt
```

**Not moved**: historical ledger bytes on Bookies—zero copy.

---

## 7. Scale-out: add Bookie (primary store)

Authoritative hot-refresh algorithm and smoothness: [20 §3.1](./20-broker-openledger-contract.md) (**BK-pool**). `BOOKIE_ADDRS` is seed only; runtime SoT = OL Bookie Registry; **no** Broker rollout. Create admission (writable ≥ E / min_bookies / high-water ratio) is [07 §4.1](./07-multitenancy.md): after multi-node loss, do not place new ledgers on the survivors.

### 7.1 Design diagram

```mermaid
flowchart TD
  Add[Add Bookie Bn] --> Reg[OL_BookieRegistry]
  Reg --> Pool[BookiePool_reconcile]
  Pool --> NewL[New ledger Create uses Bn]
  Pool --> Frag[New fragment may use Bn]
  Pool --> AR[AutoRecovery target optional]
  Old[Old CLOSED ledgers] --> Stay[Stay on old bookies]
```

### 7.2 Sequence: new writes land on new Bookie

```mermaid
sequenceDiagram
  autonumber
  participant Ops
  participant OLReg as OL_BookieRegistry
  participant Pool as BookiePool
  participant ML as ManagedLedger
  participant OL as open_ledger_Client
  participant Bn as NewBookie_openledgerd

  Ops->>Bn: start
  Bn->>OLReg: ephemeral register
  Pool->>OLReg: watch_or_list reconcile
  Pool->>Bn: dial background
  Note over Pool: writable includes Bn
  Note over ML: later roll
  ML->>OL: Create(E,Qw,Qa)
  Note over OL: Client picks ensemble including Bn; writes OL LedgerMeta
  OL->>Bn: createLedger / addEntry...
  ML->>ML: Cas OM LedgerIndex
```

---

## 8. Scale-out: Metadata add shard (raise cross-key concurrency)

### 8.1 Design diagram

```mermaid
flowchart LR
  A[ShardA] -->|split key range| B[ShardB]
  RT[RoutingTable epoch++] --> Brokers
  Brokers -->|hash key| A
  Brokers -->|hash key| B
```

### 8.2 Sequence

```mermaid
sequenceDiagram
  autonumber
  participant Coord as MetaCoordinator
  participant A as ShardA
  participant B as ShardB
  participant Br as Broker

  Coord->>B: CreateEmptyShard
  Coord->>A: BeginMove(range)
  Br->>A: Cas(key in range)
  A-->>Br: ErrShardMoving
  Br->>Br: backoff retry
  Coord->>B: Copy keys
  Coord->>Coord: routingEpoch++
  Coord->>A: Drop range / EndMove
  Br->>B: Cas(key) success
```

---

## 9. AutoRecovery under-replication (**open-ledger**; not Broker)

```mermaid
sequenceDiagram
  autonumber
  participant Aud as OL_Auditor
  participant Q as OL_RecoveryQueue
  participant W as OL_ReplWorker
  participant Src as SourceBookie
  participant Dst as NewBookie
  participant Meta as OL_LedgerMeta

  Aud->>Aud: detect underreplicated after delay
  Aud->>Q: enqueue task
  W->>Q: claim task
  W->>Src: Read entries
  Src-->>W: data
  W->>Dst: recoveryAdd
  W->>Meta: CAS update fragment ensemble
```

---

## 10. Produce / consume via Proxy (PX)

Production default entry. Detail: [14](./14-proxy.md).

### 10.1 Design diagram

```mermaid
flowchart LR
  C[Client] --> LB[LB_optional]
  LB --> Px[Proxy]
  Px -->|Lookup_cache| Meta[(OM_Ownership)]
  Px -->|forward_OM_frames| Own[OwnerBroker]
  Own --> OL[open_ledger]
  Own --> BK[(Bookies)]
```

### 10.2 Sequence: Proxy forwards Produce

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant Px as Proxy
  participant Meta as OM_Metadata
  participant Own as OwnerBroker
  participant OL as open_ledger

  C->>Px: Connect + Producer(topic) + Send
  Px->>Meta: Lookup owner (or cache hit)
  Meta-->>Px: Own addr, epoch
  Px->>Own: forward frames (same requestId/sequence_id)
  Own->>OL: Append → Qa
  Own-->>Px: SendReceipt
  Px-->>C: SendReceipt
  Note over Px: NotOwner → invalidate cache → re-Lookup → limited retry or return to Client
```

### 10.3 Invariants

- Proxy **does not** persist messages, assign order, or alter `sequence_id` / `request_id`.  
- Client only needs the Proxy URL; Owner changes appear to users as brief retries (§18).

---

## 11. Produce idempotency (ID)

Authoritative semantics: [23](./23-producer-idempotency.md); customer summary: [delivery-semantics.md](../../zh/usage/user/delivery-semantics.md).

### 11.1 Design diagram (M2 memory / M3 Meta)

```mermaid
flowchart TD
  Send[Send_seq] --> Hit{seq_in_window?}
  Hit -->|yes| Rec[Return_cached_MessageID]
  Hit -->|no| App[Append_via_OL]
  App --> Qa[Qa_OK]
  Qa --> Map[map_seq_to_MessageID]
  Map --> Rec2[SendReceipt]
  Map -.->|M3 async Cas| Idem[(OM_idem_table)]
```

### 11.2 Sequence: same-Owner timeout resend (M2)

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant Own as OwnerBroker

  C->>Own: Send(seq=7)
  Note over C,Own: timeout / no Receipt
  C->>Own: Send(seq=7) again
  Own->>Own: hit idempotency map
  Own-->>C: SendReceipt(same MessageID)
  Note over Own: no second Append
```

### 11.3 Sequence: across crash ownership switch (M2 may duplicate / M3 dedup)

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant Old as OldOwner
  participant New as NewOwner
  participant Idem as OM_IdemMeta

  Note over Old: crash; M2 window lost
  C->>New: Send(seq=7) after Lookup
  alt M2
    New->>New: Append again
    New-->>C: possibly new MessageID
  else M3
    New->>Idem: lookup seq=7
    Idem-->>New: hit MessageID
    New-->>C: same MessageID no Append
  end
```

---

## 12. Shared / Key_Shared dispatch (DS)

Authority: [18](./18-dispatch-modes.md). End-to-end review diagrams here.

### 12.1 Shared sequence

```mermaid
sequenceDiagram
  autonumber
  participant D as Dispatcher_Shared
  participant C1 as Consumer1
  participant C2 as Consumer2
  participant CS as CursorStore

  C1->>D: Flow(n)
  C2->>D: Flow(m)
  D-->>C1: Message(10)
  D-->>C2: Message(11)
  C1->>D: AckIndividual(10)
  D->>CS: CasAdvance merge individualAcks
  C2->>D: Nack(11)
  D-->>C1: Redeliver(11)
```

### 12.2 Key_Shared design diagram

```mermaid
flowchart LR
  E[Entry_plus_key] --> H[hash]
  H --> T[key_range_table]
  T --> C1[Consumer1]
  T --> C2[Consumer2]
  T -->|rebalance_block| Hold[Pause_key_until_inflight_clear]
```

---

## 13. Warm Standby Promote (WS)

Authority: [16](./16-warm-standby.md), [26](./26-standby-wire.md). **Promote ≠ wait full TTL**.

### 13.1 Role diagram

```mermaid
flowchart TB
  subgraph bundle [Bundle]
    P[Primary]
    S[Standby]
  end
  Meta[(OwnershipStore)]
  BK[(Bookies)]
  Px[Proxy_or_Client]
  Px -->|Produce| P
  P -->|Append| BK
  P -->|soft_state_stream| S
  Meta --- P
  Meta --- S
```

### 13.2 Sequence: early-detect Promote

```mermaid
sequenceDiagram
  autonumber
  participant P as Primary
  participant S as Standby
  participant Meta as OwnershipStore
  participant OL as open_ledger
  participant C as Client

  Note over P: crash or probe_failed
  S->>S: early_failure_predicate true
  S->>Meta: PromoteStandby CAS (new epoch)
  Meta-->>S: OK epoch=e2
  S->>OL: Fence + short align / Recover if needed
  Note over S: Ready; old epoch writes fail
  C->>P: timeout / NotOwner
  C->>S: Lookup + Send
  S-->>C: Receipt
```

### 13.3 Forbidden

- Dual Primary successful external writes at once.  
- Skip Fence and issue external Receipt.  
- Standby overwrites CursorStore with `max(local cursor, Meta)`.

---

## 14. Ledger-roll failure → MarkOrphan (OR)

Authority: [02 §3.1](./02-metadata.md), [22](./22-orphan-gc.md).

```mermaid
sequenceDiagram
  autonumber
  participant ML as ManagedLedger
  participant OL as open_ledger
  participant Idx as OM_LedgerIndex
  participant GC as OrphanGC

  Note over ML,OL: L2 already Create'd while L writable
  ML->>Idx: Cas append L2
  Note over ML: switch writes to L2; Close L after drain
  Idx-->>ML: FAIL / lost
  Note over ML: retry Cas
  alt Cas eventually OK
    ML->>ML: write on L2
  else permanent fail
    ML->>OL: MarkOrphan(L2)
    GC->>OL: after grace delete orphan
  end
```

**Forbidden**: use sampled Index export as delete basis; GC deleting a live ledger in the hang-back race window.

---

## 15. Offload cold tier (OF)

Authority: [24](./24-offload.md). location **only** in OL LedgerMeta.

```mermaid
sequenceDiagram
  autonumber
  participant Adm as Admin_or_Policy
  participant Br as Broker
  participant OL as open_ledger
  participant Obj as ObjectStore
  participant BK as Bookies

  Adm->>Br: offload ledger L (CLOSED)
  Br->>OL: Offload(L)
  OL->>Obj: put segments
  OL->>OL: CAS LedgerMeta OffloadLocation
  Note over OL: verify readable from Obj
  OL->>BK: delete hot copies per policy
  Br-->>Adm: Done
```

---

## 15.1 Owner trim (TR)

Authority: [41](./41-trim.md). Schedule on the OM owner; OL only executes Delete.

```mermaid
sequenceDiagram
  autonumber
  participant Own as OwnerBroker
  participant Idx as LedgerIndex
  participant Cur as CursorStore
  participant OL as open_ledger

  Own->>Cur: flush + list durable cursors
  Own->>Own: roll OPEN if size/time/fully-acked
  Own->>OL: LedgerMeta CLOSED? lastEntryId
  Note over Own: no subscription / any cursor behind / OPEN → stop
  Own->>Idx: CAS unlink CLOSED prefix
  Own->>OL: Client.Delete(L)
  alt Delete fails
    Own->>OL: MarkOrphan(L)
  end
```

---

## 16. Dual-Meta reconcile (DM)

Authority: [27](./27-dual-meta-ops.md).

```mermaid
flowchart LR
  Exp[Export_OM_LedgerIndex_refs] --> Diff[Diff]
  OL[Export_OL_LedgerMeta_ids] --> Diff
  Diff -->|in_OM_missing_OL| Alert1[Critical_gap]
  Diff -->|in_OL_not_in_OM| Cand[Orphan_candidate]
  Cand --> Grace[MarkOrphan_after_grace]
```

```mermaid
sequenceDiagram
  autonumber
  participant Job as ReconcileJob
  participant OM as OM_Meta
  participant OL as OL_Meta
  participant Alert as Alerting

  Job->>OM: full ledgerId refs
  Job->>OL: ledgerId set + orphan flags
  Job->>Job: diff
  alt missing_OL
    Job->>Alert: index_ledger_missing_ol
  else orphan_candidate
    Job->>OL: MarkOrphan if policy allows
  end
```

---

## 17. Scale-in Broker (SI)

Scale-out in §6; scale-in must migrate away first. Authority: [32 §5](./32-operations.md).

```mermaid
sequenceDiagram
  autonumber
  participant Ops
  participant Bold as VictimBroker
  participant Bkeep as RemainingBroker
  participant Meta as Ownership
  participant C as Client

  Ops->>Bold: Drain
  Ops->>Bold: Unload all bundles
  Bold->>Meta: Unload CAS each
  Bkeep->>Meta: TryAcquire
  Note over Bkeep: Recover/Create as needed; Ready
  Ops->>Bold: offline process
  C->>Bold: fail / NotOwner
  C->>Bkeep: Lookup + continue
```

Guardrails: isolation-group `min_*`; must not scale into single-point over-density.

---

## 18. User-transparent path (UX) — Client view

Maps to four-goal “fault/ops transparent to users”: [34 §4](./34-architecture-goals.md), [33](./33-customer-usage.md).

```mermaid
sequenceDiagram
  autonumber
  participant App as Application
  participant SDK as Client_SDK
  participant Px as Proxy
  participant Own as Owner

  App->>SDK: Send / Receive
  Note over Own: Drain or crash window
  SDK->>Px: Send
  Px-->>SDK: NotOwner / Timeout
  SDK->>SDK: backoff + jitter + Lookup
  SDK->>Px: retry same seq if idempotent
  Px->>Own: forward to new Owner
  Own-->>SDK: Receipt / Message
  SDK-->>App: success callback
  Note over App: no manual cluster repair
```

**Transparent** = application needs no human intervention; brief SDK-layer errors and retries are allowed.

---

## 19. Whole-repo design-diagram index (cross-doc)

Diagrams not redrawn here but required for review:

| Theme | Doc location |
|---|---|
| Cluster/component overview (main doc) | [architecture.md](../architecture.md) §2 |
| Meta shards and Cas | [02](./02-metadata.md), architecture §5 |
| Fencing / Ownership state | [06](./06-fencing-consistency.md), architecture §17 |
| Write-path LAC | [10](./10-ledger-write-path.md) |
| Proxy boundary | [14](./14-proxy.md) |
| Availability window / Drain | [15](./15-availability-failover-window.md) |
| Warm Standby full diagrams | [16](./16-warm-standby.md) |
| vs BookKeeper | [17](./17-storage-vs-bookkeeper.md) |
| Four-mode Dispatcher | [18](./18-dispatch-modes.md) |
| Local K8s topology | [local-k8s.md](../../zh/test/deploy/local-k8s.md) |

---

## 20. Quick lookup by role intent

| Role intent | Diagrams |
|---|---|
| Send messages | §1, §10, §11 |
| Receive / four modes | §2, §12 |
| Primary down / warm standby | §3, §4, §13 |
| Add/shrink Broker, Bookie, Meta | §6–§8, §17 |
| Under-replication / Offload / Orphan / Trim | §9, §14, §15, §15.1 |
| Dual Meta | §16 |
| Why users feel transparent | §18 |
| Other whole-repo diagrams | §19 |

---

## 21. Legend conventions

- **Solid arrows**: sync RPC / commands  
- **Dashed**: optional / async / non-authoritative paths  
- **Note**: key invariants or stage conclusions  
- **autonumber**: for review callouts by step  
- After NotOwner/timeout, Client **must Lookup**; must not blind-retry successful-write paths on the old connection  
- New flows: register in this section’s catalog table first, then add diagrams; **chat is not authoritative**  
