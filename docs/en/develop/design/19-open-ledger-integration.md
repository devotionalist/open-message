# open-message ↔ open-ledger integration and duties (decided)

> Language: [中文](../develop/design/19-open-ledger-integration.md) | **English**

Principles: [00-principles.md](./00-principles.md). Vs Pulsar/BK: [17-storage-vs-bookkeeper.md](./17-storage-vs-bookkeeper.md).  
open-ledger design: `docs/design.md` / `docs/zh/develop/architecture.md` in that repo.

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | If Broker also manages a LedgerMeta copy → dual-write and AR/Recover forks |
| Choice | OL self-manages ledger Meta/AR; OM only business Meta; Broker orchestrates via Client |
| Rejected | Implement Bookie/AR in this repo; single CAS across OM+OL |
| Cost | Three-step roll is non-atomic; needs MarkOrphan/reconciliation |
| Acceptance | Chapter 19 bans; no `led/` in this repo, no `cmd/bookie` |

## 1. Decided principles

**open-ledger manages its own metadata; Broker does not participate.**  
**Broker only manages open-message’s own metadata** (Ownership / logical log chain / Cursor / policy, etc.).

Isomorphic with Pulsar:

| Pulsar | This project |
|---|---|
| BookKeeper Metadata + AutoRecovery | **open-ledger** (storage metadata on Oxia etc. + AR) |
| Pulsar Metadata + ManagedLedger | **open-message** Metadata + Broker ManagedLedger |
| BK Client inside Broker | **open-ledger client** inside Broker |

```text
open-message Broker
  ├── open-message Metadata（Oxia / OpenKV）
  │     Ownership / LedgerIndex(chain) / Cursor / Broker Node / policy / Schema…
  └── open-ledger Client
        ├── gRPC → Bookie（entry bytes）
        └── read/write open-ledger self-managed Metadata（LedgerMeta / registry / AR queue）
              ▲
              │ Broker does not write these keys directly
```

Full component role catalog (all roles inside/outside Broker): [35-component-roles.md](./35-component-roles.md).

## 2. Duty table

| Data / capability | Authority location | Who writes | What Broker does |
|---|---|---|---|
| Entry bytes, Journal | open-ledger Bookie | Bookie | Add/Read via Client |
| Per-ledger **LedgerMeta** (E/Qw/Qa, state, fragments, lastEntryId, masterKey, **OffloadLocation?**) | **open-ledger Metadata** | **open-ledger Client** (Create/Close/Recover) | **Does not** write LedgerMeta into open-message Meta |
| Bookie registry / heartbeat / underreplicated / AR election | **open-ledger Metadata** | Bookie / AR | Does not write; **read-only** registry to hot-refresh Create candidates ([20 §3.1](./20-broker-openledger-contract.md)) |
| **AutoRecovery** | open-ledger (Auditor + Worker) | AR sidecar | Does not implement or schedule |
| Topic→ledger **chain** (`ledgerIds[]`, `openLedgerId`) | **open-message Metadata · LedgerIndex** | **ManagedLedger** | Cas maintains chain |
| Ownership / Cursor / subscription / NS policy | open-message Metadata | Broker | Own job |
| Broker node registry | open-message Metadata · NodeStore | Broker | Own job |
| Fence + Recover algorithm | open-ledger Client + its Metadata | Client executes | On Owner switch **calls** Client Recover/Close/Create, then updates LedgerIndex |
| **MarkOrphan** | open-ledger LedgerMeta | **OL Client** | Call when attach-to-chain permanently fails; see [20](./20-broker-openledger-contract.md), [22](./22-orphan-gc.md); ban Broker self-scanning disks to delete |
| **Trim schedule** | OM Index / Cursor / NS retention | **Owner Broker** | Decide eligibility and unlink Index first; OL only `Delete`; see [41](./41-trim.md) |
| OffloadLocation | open-ledger LedgerMeta | OL / offload worker | Broker does not write; read via Client |
| ledgerId allocation / ensemble | open-ledger Client | Client | Only passes E/Qw/Qa etc. policy; see [20](./20-broker-openledger-contract.md) |

## 3. Broker bans

1. Persist ensemble / Qw/Qa / fragment / CLOSED.lastEntryId in open-message Metadata (that is open-ledger LedgerMeta).  
2. Implement or deploy a second AutoRecovery parallel to open-ledger.  
3. Use local disk as message WAL or authoritative ledger state.  
4. Bypass Client and guess “local max entryId on some Bookie = ledger tail.”

## 4. ManagedLedger interaction (conceptual)

```text
Produce:
  Client.AddEntry(openLedgerId, …)     // open-ledger: write Bookie + touch its Meta when needed
  success → Receipt; failure retry / roll by error

Roll / ownership change:  see design/02 §3.1
  0. Graceful roll: Client.Create(successor) while the current ledger stays writable  // not on Index; no writes to successor
  1. Cas LedgerIndex attach new id, immediately write the new ledger  // only this step writes open-message Meta
  2. Old ledger accepts no new writes; Close after in-flight (failover: Fence+Recover)
  Ban fantasizing “single atomic CasCloseAndAppend across OL Meta + OM Index”
  Ban Create on the write path; ban Close blocking writes to the new ledger

Consume:
  Locate (ledgerId, entryId) from the Owner memory chain → EntryCache or Client.Read
  LedgerMeta is warmed on load and refreshed after Close/Recover; the hot path must not Oxia-get per consume
```

`LedgerIndex.openStateHint` is a cache hint only; **authoritative OPEN/CLOSED is open-ledger LedgerMeta**.

Broker Oxia reads of LedgerMeta accept the older JSON shape: nested `quorum:{e,qw,qa}`, `state` as `Open`/`Closed`/`InRecovery`, and a byte-array `master_key`. New writes still use flat `e/qw/qa`, `OPEN`/`CLOSED`/`IN_RECOVERY`, and `master_key_b64`. A decode failure makes trim skip that ledger, so disk is not reclaimed.

## 5. Metadata backends may separate

| Use | Suggestion |
|---|---|
| open-message business Meta | `METADATA_BACKEND=oxia\|openkv` (this repo config) |
| open-ledger ledger Meta | open-ledger’s own Oxia config (may share cluster with **different namespace/prefix** to avoid key clash) |

Same Oxia cluster allowed; key-prefix isolation **required** (e.g. `/om/` vs `/open-ledger/`).

Bookie-local ledger layout is owned by open-ledger: `openledgerd --ledger-storage` defaults to `shared-log` (shared EntryLog + RocksDB index). `files` remains available. When the flag is omitted, an existing cookie is kept; cookie-less directories that already have ledgers stay `files`. The `{data_dir}/storage_mode` cookie must match later opens; a `files` disk cannot be converted to `shared-log` in place. Broker / Client still address `ledgerId + entryId` only.

Under `shared-log`, deleting any ledger runs compact: live RocksDB rows are rewritten into a new EntryLog. Old log files stay in place during that rewrite so concurrent reads can still seek. After the rewrite, the **same process** must reload remaining ledger slots from the new RocksDB coordinates, and only then remove the old files. Deleting first, or skipping the reload, makes later reads `ENOENT` while LAC / lastEntryId stay visible; Recover `scan_tail` treats that error as a missing Bookie and the ledger stays `IN_RECOVERY`.

## 6. Related chapters

- Business Meta: [02](./02-metadata.md); AR and same-owner roll: [03](./03-autorecovery.md)  
- Contract: [20](./20-broker-openledger-contract.md); Orphan: [22](./22-orphan-gc.md)  
- Dual Meta reconciliation / face-split faults: [27](./27-dual-meta-ops.md)  

## 7. Acceptance

1. Kill Broker: open-ledger LedgerMeta / entries not lost; new Owner only calls Client Recover + reads this-repo Cursor/Index.  
2. Kill Bookie: open-ledger AR repairs replicas; Broker has no AR code path.  
3. After successful roll: open-message Index and open-ledger LedgerMeta ledgerId sets consistent (Index ⊆ created ledgers); no this-repo `led/` keys.  
4. `shared-log`: after Delete of one ledger in the same process, remaining ledgers’ existing entries are readable without a Bookie restart.  
