# Primary storage: open-message ↔ open-ledger vs Pulsar/BookKeeper

> Language: [中文](../develop/design/17-storage-vs-bookkeeper.md) | **English**

One-liner: **Semantics align with BookKeeper; implementation is the independent repo open-ledger. Ledger metadata is self-managed by open-ledger; Broker does not participate.**

**Implementation repo**: [open-ledger](../../../open-ledger/) (Rust).  
**Duties locked**: [19-open-ledger-integration.md](./19-open-ledger-integration.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Need BK semantics with independent implementation and clear duties |
| Choice | Semantic isomorphism with Pulsar/BK; engineering dual-repo; OL self-manages Meta/AR |
| Rejected | Bind to official BK protocol; Broker dual-writes LedgerMeta |
| Cost | Two-repo version compatibility matrix |
| Acceptance | Comparison table lets readers tell same vs different |

## 1. Same points (deliberate alignment)

| Concept | Both have |
|---|---|
| Durability unit | Append-only **Ledger** |
| Replication params | E / Qw / Qa |
| Write model | Single Writer; parallel Qw, wait Qa; LAC |
| Close semantics | Close/Seal; on failure **Fence + Recover** |
| Compute does not hold message disk | Data on Bookie |
| Topic log | ManagedLedger = ledger **id chain** |
| Ledger metadata | **Storage side self-manages** (BK Meta / open-ledger Meta) |
| Replica repair | **Storage-side AutoRecovery** |

## 2. Metadata split (decided · align Pulsar)

| Layer | Pulsar | This project |
|---|---|---|
| Per-ledger LedgerMeta, bookie registry, AR | **BookKeeper Metadata** | **open-ledger Metadata** (Broker **does not write**) |
| Ownership, ML chain, Cursor, policy | **Pulsar Metadata** | **open-message Metadata** (Oxia/OpenKV) |
| Write entry | BK Client inside Broker | **open-ledger Client** inside Broker |

```mermaid
flowchart LR
  subgraph pulsar [Pulsar]
    PB[Broker] -->|BK_Client| Bookies[Bookies]
    PB --> PMeta[Pulsar_Meta_ML_Cursor_Own]
    Bookies --> BKmeta[BK_LedgerMeta_AR]
  end

  subgraph om [open-message_plus_open-ledger]
    OB[Broker] -->|OL_Client| LS[open-ledger_Bookie]
    OB --> OM[OM_Meta_Index_Cursor_Own]
    LS --> OLmeta[OL_LedgerMeta_AR]
  end
```

## 3. Differences (product)

| Dimension | Pulsar + BookKeeper | This project |
|---|---|---|
| Product shape | BK as independent project | **open-ledger** independent repo |
| Protocol | Standard BK | **Does not** require BK protocol compatibility; custom gRPC/API |
| Language | Mostly Java | Primary store **Rust**; control plane open-message |
| Goal | General distributed WAL | Messaging primary store + compute/storage split; not a full BK redistribution |

## 4. WAL

| Location | Message WAL |
|---|---|
| open-ledger Bookie Journal | **Yes** (fsync before Receipt) |
| Broker | **No** |

## 5. Layering

```text
Pulsar:     ManagedLedger  ──BK Client──▶  BookKeeper（Bookie + BK Meta + AR）
This project: ManagedLedger  ──OL Client──▶  open-ledger（Bookie + OL Meta + AR）
```

ManagedLedger **only** maintains open-message’s `LedgerIndex` (ledgerId list); Create/Append/Fence/Recover/Close/Read are all delegated to the open-ledger Client.
