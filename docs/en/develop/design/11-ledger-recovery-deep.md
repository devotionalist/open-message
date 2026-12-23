# Deep dive: Fence, Recover, tail convergence

> Language: [中文](../develop/design/11-ledger-recovery-deep.md) | **English**

Upstream: [01-ledger.md](./01-ledger.md), [06-fencing-consistency.md](./06-fencing-consistency.md), [10-ledger-write-path.md](./10-ledger-write-path.md).  
**Algorithm authority**: [open-ledger `docs/design.md` §6.4 Recover](../../../../open-ledger/docs/design.md) (full-fragment fence, forward scan from `maxLac+1`, fence-on-read / BK #2614).  
**Executor**: Fence / Recover / CAS LedgerMeta **all in open-ledger Client**; Broker only orchestrates `Client.Recover` then Cas this repo’s LedgerIndex.

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | After Writer disappears replicas disagree → dual-primary / tail fork |
| Choice | Fence then Recover; sole algorithm in OL §6.4; OM only attaches chain |
| Rejected | Broker guesses Bookie local max; this repo restates a trimmed Recover |
| Cost | failover window includes Recover latency |
| Acceptance | globally same lastEntryId; IN_RECOVERY forbids fake CLOSED |

## 1. Problem to solve

When Writer disappears, the cluster may have:

- some bookies have entry K, some do not;  
- Client may or may not have received Receipt for K;  
- old Writer may later “zombie” and keep writing.

Must achieve all of:

1. **Old Writer can never reach Qa again** (Fence).  
2. **New readers/new Writer see the same final tail** (Recover → CLOSED).  
3. **Further writes must open a new ledger** (do not revive CLOSED).

## 2. Fence quorum

For Write Quorum of size Qw, at least `F = (Qw - Qa) + 1` members fenced ⇒ old Writer gets at most `Qa - 1` valid acks.  
**Coverage**: OL requires fencing **every bookie that appeared in any fragment**, and each write-set window must meet coverage — **do not** treat fencing “only the last fragment” as done (that oversimplified approximation is abolished as authority).

## 3. Broker orchestration (not an algorithm copy)

```text
// Broker / ManagedLedger — failover or same-Owner hits Fenced (see 03)
last = OL.Client.Recover(ledgerId)   // internal impl per OL §6.4
L_new = the pre-created successor; Create again on failover or if pre-create is missing
Cas LedgerIndex: append L_new, open=L_new
// only then Ready / continue Produce externally; background-pre-create the next ledger
```

This chapter **no longer** maintains step-by-step pseudocode that may drift from OL. Implementation and unit tests follow open-ledger Client / §6.4.

### 3.1 Stuck `IN_RECOVERY` (decided policy)

If `Recover` fails with NotEnoughBookies / Meta stuck at `IN_RECOVERY`:

| Allowed | Forbidden |
|---|---|
| Exponential backoff retry Recover | Create new ledger without pinning tail and treat as continuous log |
| Optional: read-only serve through **last known durable LAC hint** (do not advance new Receipt) | Pretend CLOSED to Client for open-ledger tail |
| Alert `ledger_in_recovery_age` | Silently drop IN_RECOVERY ledgers |
| Consume waits for Recover / retries the read | Treat a `lastEntryId` query error or empty tail as a CLOSED empty ledger and skip to the successor |

## 4. End-to-end scenario walkthrough

Setup: `E=3, Qw=3, Qa=2`, ensemble `[B0,B1,B2]`.

### Scenario A: confirmed entries not lost

1. entries 0,1 already Receipt’d (each ≥2 replicas).  
2. Writer crashes.  
3. Recover (OL §6.4) → CLOSED `last=1`.  
4. New ledger renumbers from entry 0 (new ledgerId).  

**Client**: MessageIDs already held need not resend; without Receipt, resend from next business message.

### Scenario B: unconfirmed entry “may exist”

1. entry 2 only on 1 replica, no Receipt.  
2. Writer crashes.  
3. Recover may yield `last=1` (truncate) or `last=2` (read-repair into tail).  
4. Client resend → possible business duplicate (M2 same-Owner dedupe does not help; **M3** Meta idempotency).

### Scenario C: zombie

After Fence coverage is met, old Writer cannot reach Qa; new primary writes only on the new ledger.

### Scenario D: dual Recover

Two Brokers Recover concurrently: OL Meta CAS one wins one loses; loser sees CLOSED and aligns `lastEntryId`.

## 5. Short-path hint (Warm Standby)

Local LAC / TailHint **only** shrinks scan start; still require full Fence coverage + forward fenced read + CAS CLOSED. See [16](./16-warm-standby.md).

## 6. Invariants

1. Must not CAS CLOSED before Fence coverage is met.  
2. CLOSED.lastEntryId set once (same value idempotent).  
3. Receipt’d ⊆ reached Qa ⊆ Recover CLOSED tail (under Qa durability assumptions).  
4. Broker does not implement a second Recover algorithm.  
5. Graceful Close must Recover-scan when local LAC is still `-1`; it must not seal durable bookie entries as an empty CLOSED ledger.  
6. Consume and Shared compact must not treat an `IN_RECOVERY` ledger as a CLOSED empty ledger and skip it.  

## 7. Acceptance

1. Kill Writer: after new primary Recover, tail unique; zombie Append fails.  
2. Implementation code path calls OL Client; no forked copy of §6.4 logic in this repo.  
3. When bookies insufficient, stay IN_RECOVERY with visible metrics; no fake CLOSED.  
