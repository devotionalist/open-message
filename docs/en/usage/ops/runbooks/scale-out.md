# Runbook: scale-out

> Language: [中文](../../../ops/runbooks/scale-out.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §4. Drills: O2/O4/O5/O6.

## 1. Symptoms

High CPU/latency, dense bundles, Bookie disk full, Meta hot spots.

## 2. Blast radius

Change window may see NotOwner / brief Unavailable (business can tolerate if retries exist).

## 3. Isolation

- Scale only one plane at a time (decide Broker / Bookie / Meta / Proxy first).  
- Do not move historical ledgers for scale-out.

## 4. Steps (pick by plane)

**Broker**: add node → register → Unload heaviest bundle → verify traffic.  
**Bookie**: register → confirm new Creates can land on the new node.  
**Meta**: split per backend; watch ErrRetry.  
**Proxy**: add replicas → LB.  
**Partition/Bundle**: add partitions or split via Admin/design.

## 5. Verification

- Target load drops or parallelism rises; no loss of already-acked; P99 acceptable.

## 6. Aftermath

- Update capacity baseline; if over-density alert remains uncleared, keep migrating.
