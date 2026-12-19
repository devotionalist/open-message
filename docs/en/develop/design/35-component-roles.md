# Component roles and functions (architecture authority)

> Language: [中文](../develop/design/35-component-roles.md) | **English**

Overview diagram: [architecture.md](../architecture.md) §7; flow catalog: [13](./13-flows-and-diagrams.md); OM↔OL duties: [19](./19-open-ledger-integration.md).

**Purpose**: write every cluster **role**’s functions as an acceptably precise contract—what it does, what it does not, where authoritative state lives, whom it collaborates with. New components must register here first.  
**Rationale**: “why it exists / rejected alternatives” summary in [37 §7](./37-design-rationale.md); tables here are function contracts; new roles must also update 37.

---

## 0. Layer overview

```mermaid
flowchart TB
  subgraph app [Application]
    App[BusinessApp]
  end
  subgraph edge [Edge]
    SDK[Client_SDK]
    Px[Proxy]
  end
  subgraph compute [Compute_OM]
    Br[Broker]
  end
  subgraph ommeta [OM_Metadata]
    Ox[(Oxia_OM_prefix)]
  end
  subgraph storage [Storage_OL]
    OLc[open_ledger_Client]
    OLd[openledgerd_Bookie]
    AR[AR_Auditor_Worker]
    OLm[(OL_Metadata_prefix)]
  end
  subgraph cold [Cold]
    Obj[(ObjectStore)]
  end
  App --> SDK
  SDK --> Px
  Px --> Br
  Br --> Ox
  Br --> OLc
  OLc --> OLd
  OLc --> OLm
  AR --> OLd
  AR --> OLm
  OLc -.-> Obj
```

| Layer | Roles (summary) |
|---|---|
| Application | Business process: depends only on SDK/user docs |
| Edge | Client SDK, Proxy |
| Compute | Broker and its internal services (Owner / ML / Dispatcher…) |
| OM Meta | Ownership / LedgerIndex / Cursor / Node / Schema… |
| Storage | open-ledger Client, Bookie, AR, OL Meta |
| Cold | Object store (CLOSED offload only) |
| Control/ops plane | Admin, LoadManager, reconcile jobs, ops tools |

---

## 1. Edge and client

### 1.1 Client SDK

| | |
|---|---|
| **Function** | Connect/Lookup; Produce/Consume/Ack; default retryable; optional idempotency; Flow backpressure |
| **Does** | Holds Proxy URL + **logical topic**; treat no Receipt as uncertain; bounded retries on retryable errors (does not self-manage partitions) |
| **Does not** | Parse Bundle epoch / Bookie lists / Orphan; act as cluster ops plane; **dial Broker data plane** |
| **Authoritative state** | None (local pending/permits disposable) |
| **Collaborates** | → **Proxy only**; error semantics in [21](./21-wire-protocol.md), [33](./33-customer-usage.md) |

### 1.2 Proxy

| | |
|---|---|
| **Function** | **Sole user entry**; **logical topic → partition routing**; Lookup; fan-out to each physical partition Owner |
| **Does** | Read `part/` for N; key/RR pick partition; per-partition Owner upstream; sense N↑ and hot-expand; TLS/auth; NotOwner → invalidate + re-Lookup |
| **Does not** | Persist messages/cursor; assign order; alter `sequence_id`/`request_id`; replace Bookie; require users to know partitions |
| **Authoritative state** | None (routing/upstream caches disposable; Client reconnects) |
| **Collaborates** | Client (logical) ↔ many Owners; reads Ownership + `part/` ([14](./14-proxy.md)) |
| **Why it exists** | Dumb forward cannot make “add partitions” user-transparent; address explosion + hiding partitions must live at the entry layer |

### 1.3 Business application (Customer)

| | |
|---|---|
| **Function** | Business send/receive; integrate per user docs |
| **Does not** | Depend on internal Admin/Meta keys as business logic |
| **Docs** | [README.md](../../zh/usage/user/README.md) |

---

## 2. Broker (compute plane) — process level

| | |
|---|---|
| **Function** | Service node with no message-authority disk: holds bundle ownership, ordered writes, dispatch reads |
| **Does** | Register NodeStore; Acquire/Unload; serve Produce/Consume; call OL Client; flush Cursor/Index |
| **Does not** | Local message WAL; write OL LedgerMeta; implement AR; single CAS across OM+OL |
| **Lifecycle** | Starting → Registered → Serving → Draining → Stopped ([09](./09-broker-lifecycle.md)) |
| **Role variants** | **Owner (Primary)** / **Standby (Hot)** / idle unowned node |

### 2.1 Owner (Primary)

| | |
|---|---|
| **Function** | The bundle’s **sole** successful writer and dispatch authority runtime |
| **Does** | Append→Receipt after Qa; Dispatcher push; renew lease; pre-create successor and roll; flush cursor |
| **Does not** | Successful external writes before Ready; coexist with another Primary writing successfully |
| **Authority** | Runtime soft state; durability via OM Meta + OL |

### 2.2 Standby (Warm)

| | |
|---|---|
| **Function** | Warm soft state to shorten crash windows; **does not** write successfully externally |
| **Does** | Receive Primary soft-state stream; optional read-only prefetch; Promote after probe (≠ wait full TTL) |
| **Does not** | Skip Fence; `max(local, Meta)` overwrite CursorStore |
| **Chapter** | [16](./16-warm-standby.md), [26](./26-standby-wire.md) |

---

## 3. Broker internal roles (logical components)

All below live **inside the Broker process**; authoritative durability remains external.

| Role | Function | Does | Does not | Authority/state |
|---|---|---|---|---|
| **LookupService** | Answer topic/bundle → owner | Read OwnershipStore; may trigger idle Acquire (policy) | Alone “assign” bypassing CAS | Read OM |
| **BrokerAPI / protocol layer** | Decode frames, auth, check epoch | Reject non-Owner writes; map error codes | Store messages | None |
| **OwnershipService** | Bundle lease and epoch | TryAcquire / Renew / Unload / Promote CAS | Move ledger bytes, change cursor | OwnershipStore |
| **TopicManager** | Topic runtime assembly | Lazy Load ML+Dispatcher+Cursor; tear down on Unload | Storage replication | Memory |
| **ManagedLedger** | Logical-log orchestration | Assign entryId; pre-create successor; roll and attach; call OL Client; Cas LedgerIndex; owner trim unlink | Write LedgerMeta; run AR; scan Bookie disk; treat unattached successor as open | Chain in LedgerIndex; bytes in OL |
| **open-ledger Client (in-process lib)** | Storage RPC facade | Create (writable-floor admission) / Append / Fence / Recover / Close / Read / Offload / MarkOrphan | Business Ownership/Cursor; spreading new ensembles across survivors after multi-bookie loss | Writes OL Meta via it |
| **CursorService** | Subscription positions | Create/Get; Ack merge; CasAdvance; forced flush on Unload | Message bodies; Standby overwrite authority | CursorStore |
| **Dispatcher** | Pick Consumer by mode | Exclusive/Failover/Shared/Key_Shared; permits; redelivery queues | Persist positions (CursorService) | Memory |
| **EntryCache** | Hot-read acceleration | Tailing hits | Act as durable authority | Disposable |
| **IdempotencyTracker** | Produce dedup | M2 memory window; M3 flush OM idem table | Dedup via entryId across rolls | M2 memory; M3 OM |
| **LoadManager** | Load-balance advice / semi-auto migrate | Density alerts; suggest Unload; M2 semi-auto | Move historical ledgers | Read Node/Ownership |
| **ReconcileWorker** (may be standalone) | Dual-Meta reconcile | Export Index↔OL; alert; trigger MarkOrphan | Sample-delete | Read-only + restricted write |

---

## 4. open-message Metadata roles

Backend: Oxia (sole production; memory for tests); **prefix** `/om/` (isolated from OL LedgerMeta `/open-ledger/`). API: sharded KV + Cas. **OpenKV rejected**.

| Store / role | Function | Who writes | Does not |
|---|---|---|---|
| **OwnershipStore** | Who is Primary/Standby, epoch, lease | OwnershipService | Store messages |
| **LedgerIndex** | topic→ledger **id chain**, openLedgerId | ManagedLedger | Store ensemble/OffloadLocation/payload |
| **CursorStore** | Subscription markDelete + individualAcks | CursorService | Message bodies |
| **BrokerNodeStore** | Broker registration, heartbeat, labels, isolation groups | Broker | Bookie registration |
| **SchemaStore** | Schema versions and compatibility policy | Admin/Broker | Message bytes |
| **RoutingTable** | Meta shard routing generation | Meta coordinator/ops | Business data |
| **IdempotencyStore** (M3) | Producer dedup-window summary | IdempotencyTracker | M1/M2 substitute |

**Metadata service process itself**: provides Cas/Get/Watch; **does not** interpret business semantics.

---

## 5. open-ledger roles (storage plane)

Prefix `/open-ledger/...` (same cluster, different prefix OK). Duty master table: [19](./19-open-ledger-integration.md).

| Role | Function | Does | Does not |
|---|---|---|---|
| **openledgerd (Bookie)** | Store entry bytes and Journal | AddEntry/Read; register heartbeat; fence response | Interpret topic/subscription; write OM Meta |
| **OL Metadata** | LedgerMeta, registry, AR queue | Cas’d by Client/AR/Bookie | Directly written by Broker for business keys |
| **OL Client** | See §3; algorithm authority for Fence/Recover | Issue ledgerId; pick ensemble | Business Cursor |
| **Auditor** | Detect underreplicated | Enqueue delayed tasks | Re-implement inside Broker |
| **Replicator Worker** | Repair replicas | recoveryAdd; update fragment ensemble | Change OM LedgerIndex |
| **Offload Worker** (may share Client path) | CLOSED → object store | Write OffloadLocation; delete hot after verify | Hot-path primary write to object store |

---

## 6. Control / ops plane roles

| Role | Function | Does | Does not |
|---|---|---|---|
| **Admin API** | Human/CI change entry; **hosted only on the Broker process** | Unload, create/delete topic, policies, dangerous deletes (double confirm); local `ADMIN_ADDR` | Bypass Ownership CAS “only change local map” and claim migrate success; deploy a standalone Admin service ([25](./25-admin-api.md)) |
| **Ops CLI (`omctl`)** | Scriptable ops entry | In-repo tool crate; call published Admin HTTP and Broker `GET /metrics`; target Broker Admin and metrics bases; `--output json` | Dial Broker data plane; SSH-edit Meta; invent unpublished paths; act as an application SDK |
| **Ops / Runbook executor** | Install deploy scale drill recover | Per [32](./32-operations.md) / [README.md](../../zh/usage/ops/README.md) | Skip Fence; sample-delete orphan |
| **Reconcile job** | See ReconcileWorker | C13–C15 / metrics | Single-face recovery as full DR |
| **Object store** | Cold replicas | Store offload objects | Hot Produce primary path |

---

## 7. Collaboration matrix (who calls whom)

| From → To | Typical calls |
|---|---|
| SDK → Proxy | Connect / Send / Subscribe / Ack |
| Proxy → OwnershipStore | Lookup |
| Proxy → Owner Broker | Forward frames |
| Owner → OL Client | Append / Recover / Create / Read |
| OL Client → Bookie | AddEntry / Fence / Read |
| OL Client → OL Meta | LedgerMeta CAS |
| ManagedLedger → LedgerIndex | Hang-chain Cas |
| CursorService → CursorStore | CasAdvance |
| Standby → Primary | Soft-state stream ([26](./26-standby-wire.md)) |
| AR → Bookie / OL Meta | Under-replication repair |
| Admin → OwnershipService | Unload etc. |
| `omctl` → Broker Admin | Published Admin HTTP |
| Proxy → Broker Admin | `GET /brokers`, `GET .../partitions` (contract tokens from `om-admin`) |

Forbidden edges:

```text
Broker --write--> OL LedgerMeta keys (must go through OL Client)
Broker --implement--> AutoRecovery
Proxy  --assign order / persist--> messages
Client --depend on--> Bookie address lists (production)
```

---

## 8. Role contributions by four goals

| Goal | Key roles |
|---|---|
| High availability | Ownership, Fence/Recover, Standby, AR, Proxy, SDK retry |
| High concurrency | Multi-Broker Owners, Meta shards, multi-Bookie, Dispatcher Shared, LoadManager |
| Strong consistency | Ownership linearization, ManagedLedger single writer, OL Recover, Qa Receipt |
| User-transparent | Proxy, SDK, Drain/Unload, idempotency, user docs |

Detail: [34](./34-architecture-goals.md).

---

## 9. Registration rules

```text
[ ] New component/role written into this doc’s tables (do/don’t/authority/collab)
[ ] architecture §7 summary synced or points here
[ ] New end-to-end path → register in 13 catalog
[ ] OM vs OL boundary change → update 19 and audit propagation
```

---

## 10. Related docs

| Doc | Use |
|---|---|
| [architecture.md](../architecture.md) §7 | Main-doc summary table |
| [19](./19-open-ledger-integration.md) | OM/OL duties |
| [09](./09-broker-lifecycle.md) | Broker/Bundle lifecycle |
| [14](./14-proxy.md) / [16](./16-warm-standby.md) | Proxy / Standby |
| [02](./02-metadata.md) | OM Store shape |
| [13](./13-flows-and-diagrams.md) | How roles chain into flows |
| [25](./25-admin-api.md) | Admin |
| [32](./32-operations.md) / [33](./33-customer-usage.md) | Ops role vs customer role |
