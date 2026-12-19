# Ledger detail chapter

> Language: [中文](../develop/design/01-ledger.md) | **English**

Parent doc: §4. Principles: [00-principles.md](./00-principles.md).  
**Implementation repo**: [open-ledger](../../../../open-ledger/) (Rust Bookie / Journal / Client).  
**Decided**: LedgerMeta and AutoRecovery are **self-managed** by open-ledger; Broker only maintains the `LedgerIndex` chain. See [19-open-ledger-integration.md](./19-open-ledger-integration.md).

**Deep dives**:

- Write path / LAC / ensemble change → [10-ledger-write-path.md](./10-ledger-write-path.md)  
- Fence / Recover / scenario walkthrough → [11-ledger-recovery-deep.md](./11-ledger-recovery-deep.md)  
- Cross-component combined failures → [12-cross-failure-scenarios.md](./12-cross-failure-scenarios.md)  
- End-to-end sequence diagram catalog → [13-flows-and-diagrams.md](./13-flows-and-diagrams.md)  

## 1. Why this is sound

- Message durability unit decoupled from Broker → compute layer is stateless; storage scales independently.  
- Append-only + closed immutable → recovery is simple and offloadable.  
- E/Qw/Qa → explicit durability vs latency trade-off; avoids vague “replica count”.  
- ManagedLedger = ledger chain → after failure, no need to revive the old writer; open a new ledger.

## 2. Data model

### 2.1 LedgerMeta (authoritative, in **open-ledger** Metadata)

Shape and CAS are defined by open-ledger (E/Qw/Qa, state, fragments, lastEntryId, metaVersion…).  
**open-message Metadata does not store this record**; Broker uses open-ledger Client Create/Close/Recover.

### 2.2 Entry (authoritative bytes on Bookie)

```text
Entry { ledgerId, entryId, lac, payload }
```

Bookie also has locally: **Journal = WAL**, long-term ledger storage; hard semantic constraints:

- **Before returning SendReceipt to the Client / counting toward LAC, that entry must already be durable (on disk) in the Journal of at least Qa Bookies**.  
- Otherwise a Bookie process crash can lose already-“successful” messages — **that is why a WAL is required**.  
- **Broker does not keep a message WAL** (that would reintroduce local message state and force disk moves on scale-out); durability is recognized only via Bookie Journal.

### 2.3 ManagedLedger / LedgerIndex (key=`topic`)

```text
LedgerIndex {
  ledgerIds[]          // ordered
  openLedgerId?
  chainVersion
}
```

## 3. Happy path

### 3.1 Create + Append

1. open-ledger Client.Create(E,Qw,Qa,hints): **Client allocates id + selects ensemble**, writes OL LedgerMeta + Bookie local structures.  
2. Cas **this repo’s** LedgerIndex to append on the chain.  
3. Client.Append: write Qw in parallel, wait for Qa; advance in-memory LAC; SendReceipt.

### 3.2 Normal Close + roll ledger

**Decided**: pre-create the successor while the current ledger stays writable; when the roll condition is met, Cas-attach and immediately write the new ledger; the old ledger accepts no new writes and auto-Closes after in-flight completes (not a single cross-system CAS). Create must not run on the write path; Close must not block writes to the new ledger. See [02-metadata.md §3.1](./02-metadata.md).

### 3.3 Read

`entryId ≤ LAC`; locate ledger → pick sticky bookie (if E=Qw) or any replica that holds it → Read.

## 4. Failure and self-healing

| Failure | Detect | Isolate | Converge | Continue serving | Data consequence |
|---|---|---|---|---|---|
| Writer(Broker) crash | lease timeout / active Unload | Fence ledger | Recover → CLOSED; open new ledger | new owner serves | unacked may be lost or need Client retry; acked (reached Qa) retained |
| Single bookie write failure | Append timeout/error | that quorum attempt fails | new fragment with new ensemble; retry unacked entries | same writer continues | no loss of already-acked |
| Single bookie permanent loss | registry gone / Auditor | — | AutoRecovery fills replicas ([03](./03-autorecovery.md)) | read other replicas | if ≥Qa lost at once before repair, theoretical data loss |
| Old writer zombie | Fence / epoch | Append → ErrFenced | ignore | new writer already serving | no successful dual-write |
| LAC not synced to some nodes | Recover read-repair | IN_RECOVERY | read-repair to Qw then CLOSED | — | tail converges uniquely |

### 4.1 Recover (must be idempotent; **sole algorithm authority: open-ledger design §6.4**)

Broker **only** calls `Client.Recover(ledgerId)` (then Create + Cas LedgerIndex); **forbidden** to restate/trim fence coverage in this repo or publish step tables that conflict with OL (e.g. “fence only the last fragment”).  
Conceptual result: OPEN/IN_RECOVERY → CLOSED + unique `lastEntryId`; concurrent Recover resolved by OL Meta CAS. Details and acceptance: [11](./11-ledger-recovery-deep.md), [20](./20-broker-openledger-contract.md).

**LedgerFenced / timeout**: Client must treat as uncertain → dedupe or Lookup then dedupe by MessageID/business key (dedupe is M2).

## 5. Scale-out

| Action | Behavior |
|---|---|
| Add bookie | after OL registry registration, Broker **hot-refreshes** the candidate pool ([20 §3.1](./20-broker-openledger-contract.md)); **new ledger / new fragment** can use it; historical CLOSED unchanged; **no** Broker rollout |
| Single ledger disk full | Close + new ledger picks new bookies |
| Raise durability | namespace raises Qa/Qw (affects **new** ledgers; old ledgers unchanged) |

Hot spot: single-topic single-writer ceiling ≈ quorum disk capacity of one OPEN ledger → use **partitioned topics** to split the logical stream horizontally ([05](./05-routing-bundle.md)).

## 6. Invariants

1. An OPEN ledger has at most one writer.  
2. CLOSED ledger content is identical for all readers.  
3. Entries confirmed to the Client are durable on at least Qa bookies.  
4. MessageID `(ledgerId,entryId)` is unique and never reused for the cluster lifetime.  
5. CLOSED prefix deletion is owner trim ([41](./41-trim.md)): every durable cursor past and retention elapsed; unlink Index then `Client.Delete`. OPEN is never deleted.

## 7. Phases

- M1: E=Qw=Qa=1; Fence/Recover simplified but APIs complete.  
- M2: true quorum + fragment replace.  
- M3: integrate with AutoRecovery and offload.
