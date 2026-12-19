# Runbook: Bookie down

> Language: [中文](../../../ops/runbooks/bookie-down.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §8.2. Design: [03](../../../zh/develop/design/03-autorecovery.md), [11](../../../zh/develop/design/11-ledger-recovery-deep.md), [20 §3.1](../../../zh/develop/design/20-broker-openledger-contract.md) (hot candidate pool).

## 1. Symptoms

Bookie down / bad disk; `ol_underreplicated_ledgers` > 0; write timeouts.

## 2. Blast radius

Writes that cannot meet Qa fail; already-written data needs AR.

## 3. Immediate isolation

- **Create candidates converge automatically**: process death → registry ephemeral gone; disk full / `--readonly` → `Readonly`. Broker reconcile drops it from `writable` (conns may remain for OPEN ledgers). **Do not** hand-edit `BOOKIE_ADDRS` or roll Brokers.  
- **When Qa is unmet, forbid hard-continuing writes** (let clients retry / roll ledger).  
- **Create admission**: when writable count is below `max(E, min_bookies, ceil(highwater×ratio))` (default ratio 80%), do not create new ledgers. OPEN ledgers that still meet Qa keep writing. Check Broker `stats` fields `bookieWritable` / `bookieWritableHighwater` / `bookieCreateFloor`.

## 4. Steps

1. Confirm node and disk; confirm registry / Broker `bookieWritable` no longer lists the failed node.  
2. Trigger / wait for AutoRecovery.  
3. Watch underreplicated → 0.  
4. If permanently offline, follow Bookie scale-in steps (guardrails); after shrink, `PUT /admin/v1/bookies/create-highwater` to lower `writableHighwater` to the live writable count. Humans handle AR / scale-in only — not Broker seed env.

## 5. Verification

- underreplicated=0; Produce P99 recovers; no loss of already-acked.

## 6. Aftermath

- Disk/machine replacement; capacity and isolation-group retrospective.
