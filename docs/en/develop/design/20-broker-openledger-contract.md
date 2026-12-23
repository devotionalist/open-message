# Broker ↔ open-ledger integration contract (decided)

> Language: [中文](../develop/design/20-broker-openledger-contract.md) | **English**

Upstream duties: [19-open-ledger-integration.md](./19-open-ledger-integration.md).  
open-ledger API: that repo’s `docs/design.md` (Bookie API + Client quorum).  
Rationale template: [37](./37-design-rationale.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | If two-repo boundary is only verbal → ledgerId/ensemble/errors/Orphan will drift |
| Choice | Written contract: id allocation/ensemble/Offload/MarkOrphan/error mapping all locked |
| Rejected | Broker local id allocation; Broker maintains bookie list into Meta |
| Cost | Client adapter layer must expose full API |
| Acceptance | 20 §7 |

## 1. Call relationship

```text
ManagedLedger (open-message)
    │  open-ledger Client（Go adapter or official client）
    ├── Create / Close / Fence / Recover / AddEntry / Read / Delete
    ├── MarkOrphan(ledgerId)   // roll/attach permanently failed; see 22; writes OL Meta orphan mark
    │       → write/read **open-ledger Metadata**（LedgerMeta）+ Bookie gRPC
    └── then Cas this-repo LedgerIndex（id chain only）
```

**Decided**: Client API **must** expose `MarkOrphan`; Broker **banned** from self-scanning Bookie dirs to delete.

Broker **does not** assemble quorum directly; always via Client. Bookie process is **openledgerd** (not this repo’s `cmd/bookie`).

## 2. Who allocates ledgerId (decided)

| Role | Duty |
|---|---|
| **open-ledger Client** | Allocates cluster-unique `ledgerId` (impl: Client calls OL Meta allocator / snowflake / sequence key; details in open-ledger) |
| **Broker** | **Does not** locally generate authoritative id; after Create succeeds, takes `ledgerId` then writes LedgerIndex |

Ban Broker and OL each allocating their own ids causing conflicts.

## 3. Who chooses ensemble (decided)

| Role | Duty |
|---|---|
| **open-ledger Client** | Chooses ensemble from E/Qw/Qa, bookie registry, affinity/isolation tags (if any); writes into **OL LedgerMeta.fragments** |
| **Broker** | Only passes policy intent (e.g. namespace persistency E/Qw/Qa, isolation preference); **does not** maintain bookie lists into Meta itself |

On write failure fragment change: Client changes ensemble and CAS **OL LedgerMeta**; Broker sees no detail, only AddEntry error/retry result.

### 3.1 Hot bookie candidate pool (decided)

**Problem**: Freezing Create candidates at process-start `BOOKIE_ADDRS` forces a Broker rollout on every bookie scale-out and diverges from “Client selects from registry”.

**Choice**: Runtime SoT = **OL Bookie Registry** (Oxia ephemeral `/open-ledger/bookies/{id}`). `BOOKIE_ADDRS` (+ optional `BOOKIE_IDS`) is **bootstrap seed only**.

**Registry payload (decided)**:

| Field | Meaning |
|---|---|
| `bookie_id` / `address` | Identity and gRPC address |
| `state` | `Writable` (new ensembles) / `Readonly` (read/repair only) |
| `disk_free_bytes` / `disk_total_bytes` | Watermark; AR may auto-Readonly via `--disk-full-pct` |
| `isolation_groups[]` | Empty = all groups; else match; Broker filters with `OL_ISOLATION_GROUP` |

Client: `open_ledger_client::BookieRegistry::list_alive` / `list_writable` (OM Oxia adapter implements).

**Smoothness (user-transparent)**:

| Rule | Meaning |
|---|---|
| No dial on hot path | dial only on startup / reconcile; produce/consume never block |
| Atomic snapshot | Full `conns` + `writable_ids` |
| Add-only after dial OK | Dial OK and Writable (+ isolation) before Create eligibility |
| Remove from writable, keep conns | Lost/Readonly → drop writable only; keep conns for OPEN ledgers. Lost includes a failed TCP probe: an Oxia ephemeral key can linger until session timeout after the process dies, so a still-listed registry row must not keep that node in the Create writable set |
| Empty / failed scan | Do not clear pool; warn + keep prior |
| Address change | Swap `Arc` only after new dial OK |
| Existing ensembles | Do not rewrite OPEN; do not move CLOSED |

Reconcile: **Oxia notifications watch** on `/open-ledger/bookies/` + periodic list fallback (`OL_BOOKIE_RECONCILE_SECS`, default 5). Create admission is [07 §4.1](./07-multitenancy.md): writable count must be ≥ `max(E, Qa, min_bookies, ceil(highwater×ratio))`, else `Unavailable`.

**Ops**: scale bookie → registry visible → no Broker env/roll; disk full or `--readonly` → leave Create pool automatically.

#### Sequence: bookie scale-out (user-transparent)

```mermaid
sequenceDiagram
  autonumber
  participant Ops
  participant Bn as NewBookie
  participant Reg as OL_BookieRegistry
  participant Watch as Oxia_watch
  participant Pool as BookiePool_on_Broker
  participant ML as ManagedLedger

  Ops->>Bn: start openledgerd
  Bn->>Reg: ephemeral put /bookies/Bn
  Watch-->>Pool: ping
  Pool->>Reg: list_alive
  Pool->>Bn: dial_bookie (background)
  Note over Pool: writable += Bn
  ML->>Pool: Create picks ensemble incl Bn
```

#### Sequence: Readonly / disk full

```mermaid
sequenceDiagram
  autonumber
  participant Bn as Bookie
  participant Reg as OL_BookieRegistry
  participant Pool as BookiePool

  Bn->>Reg: state=Readonly (disk watermark)
  Pool->>Reg: list_alive / watch ping
  Note over Pool: writable -= Bn; conns keep for OPEN
  Note over Pool: new Create skips Bn
```

#### Sequence: registry empty/fail blip

```mermaid
sequenceDiagram
  autonumber
  participant Pool as BookiePool
  participant Reg as OL_BookieRegistry

  Pool->>Reg: list_alive
  Reg-->>Pool: empty or error
  Note over Pool: warn; keep prior writable+conns
  Pool->>Reg: retry (watch or period)
  Reg-->>Pool: rows
  Pool->>Pool: reconcile_registry
```

#### Cold start and failure surface

| Case | Behavior |
|---|---|
| Seed dial OK, registry still empty | Serve with seed as writable; grow pool when registry appears |
| Seed &lt; E, registry lagging | Create → `Unavailable` (backoff); recovers after reconcile |
| Writable below the Create floor (E / min_bookies / high-water ratio; isolation too tight / mostly Readonly / multi-node loss) | Create → `Unavailable`; do not clear existing conns; OPEN ledgers that still meet Qa keep writing |
| Registry list fail / empty scan | **Do not** clear pool; warn + prior snapshot |
| Existing OPEN / CLOSED ledgers | **Do not** rewrite fragments; history stays |

**Forbidden**: treat `BOOKIE_ADDRS` as the full set; scale-out via Broker env change + rollout. Flow index: [13](./13-flows-and-diagrams.md) **BK-pool**.

## 4. Where OffloadLocation hangs (decided)

| Field | Location |
|---|---|
| **OffloadLocation** | **open-ledger LedgerMeta** (CLOSED only) |
| LedgerIndex | **Does not store** OffloadLocation |

Read path: Broker via Client Read; if offloaded, **open-ledger read path** fetches cold (or Client returns need-cold-read); Broker does not parse object URIs.  
Upload job: M3 in open-ledger or side worker writes OL LedgerMeta; see [24-offload.md](./24-offload.md).  
Orphan: Create not attached to chain → [22-orphan-gc.md](./22-orphan-gc.md).

## 5. Error mapping (visible to Broker)

| open-ledger / Client | Broker → Client (wire) | Meaning |
|---|---|---|
| Fenced | `Fenced` / retryable class | **Same Owner**: mini-roll per [03](./03-autorecovery.md); **non-Owner**: Lookup |
| Sealed / closed | Trigger roll | Should change ledger |
| Not enough Qa / timeout | `Timeout` / `Unavailable` | Uncertain; idempotency see [23](./23-producer-idempotency.md) |
| Conflict entry | `Internal` / must not silently succeed | Same id different payload |
| Meta Cas conflict | Retry inside Client; if surfaced → `Unavailable` | |
| Insufficient Bookies / stuck IN_RECOVERY | `Unavailable` | Back off Recover; see [11](./11-ledger-recovery-deep.md) §3.1 |
| Cannot choose ensemble | `Unavailable` | |

Receipt **only** after Client confirms Qa durable; Broker must not Receipt early.
**Readability**: a Qa Receipt does not require this end to have waited for contiguous LAC; the Writer still advances contiguous LAC, and consumers become readable once LAC catches up (holes fill → visible; aligns with pipeline).
**A failed append must not skip the id**: an entry that did not reach Qa must be retried with the **same entryId** ([10](./10-ledger-write-path.md)). Do not keep that id consumed and assign a higher id to a later Send: LAC then stops in front of the hole, later Receipted entries stay invisible to consume, and Close/trim can drop the tail at the short LAC. If the pipeline already assigned a higher id, the hole stays pending and is filled in the background; Close must not seal a short LAC while pending is non-empty or completed sits past LAC.
**Unknown LAC is not an empty ledger**: writer/meta `last_entry_id=-1` only means the tail is unconfirmed. Close must Fence+Recover and scan bookie tails when LAC is still `-1`, and must not seal durable entries as CLOSED `-1`. The read path likewise recovers the tail from contiguous bookie entries while the hint is `-1`, so a returned Receipt cannot be skipped by the dispatcher. A writer-slot `-1` must not hide a Meta `last_entry_id>=0`. A cached empty-tail probe (`-1`) must not be returned for the TTL window; bookies must be scanned again.
**Qa early return**: `append_entry_async` (and sync `append_entry`) may return once Qa journal acks arrive — it need not join remaining slow write-set replicas. Outstanding Qw RPCs continue in the background; `OPENLEDGER_QW_TAIL` (default `max(128, 4×CPU)`, **semaphore permits**, not OS threads) caps in-flight fanouts so early return cannot flood bookies. Recover / fence paths still join all workers.

**Produce concurrency (open-ledger-client)**: Broker hot path `RemoteOl::append` → `append_entry_async`, **await**ing Bookie gRPC on the **caller Tokio runtime** (no `Handle::block_on`, no mega OS pipe/rpc pools). Concurrency is carried by existing `OM_SEND_PIPELINE` × connections + Produce `AsyncPool`. `OPENLEDGER_PIPE_WORKERS` / `OPENLEDGER_RPC_WORKERS` only back the sync bridge (`PipelineWriter` / tests); **default and hard cap are `2×CPU`** (dedicated OS pools must not exceed twice host parallelism); local K8s **no longer** sets them. Broker/proxy Tokio: `worker_threads=1×CPU`, `max_blocking_threads=2×CPU` (caps `spawn_blocking` growth). `OPENLEDGER_QW_TAIL` is semaphore permits (may be stress-sized, e.g. `512`), not OS threads.

## 6. Processes and ports (deploy)

| Process | Repo | Notes |
|---|---|---|
| `openledgerd` | open-ledger | Bookie gRPC (default e.g. `:3181`) |
| `openledger-autorecovery` | open-ledger | AR sidecar |
| `broker` | open-message | Only Client connects to addresses above |
| Oxia (or other) | May share cluster | **Key-prefix isolation** OM vs OL |

## 7. Acceptance

1. This repo has no `led/` LedgerMeta key; no `cmd/bookie`.  
2. ledgerId returned by Create is consistent before/after writing Index.  
3. Kill Bookie: Broker only sees Client errors; AR is not inside Broker.  
4. After Index Cas permanently abandons attach, must call `MarkOrphan`; OL Meta shows orphan mark; no Broker local replica-delete bypass.  
5. Bookie scale-out: once visible in registry, **without** rolling Brokers, new Create ensembles may include the new node; reconcile must not interrupt produce (§3.1).  

