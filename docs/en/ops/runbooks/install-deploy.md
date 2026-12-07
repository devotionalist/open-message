# Runbook: install and first deploy

> Language: [中文](../../../ops/runbooks/install-deploy.md) | **English**

Spec: [../../design/32-operations.md](../../design/32-operations.md) §2–§3.

## 1. Symptoms and signals

New environment; or major-version reinstall.

## 2. Blast radius

Site-wide unavailable until smoke passes.

## 3. Immediate isolation

- Do not cut production traffic before smoke succeeds.  
- Do not skip Meta/Bookie Ready.

## 4. Steps

1. Complete the install checklist in 32 §2: images, disks, prefixes, secrets.  
2. Bring up in 32 §3.1 order: Meta → openledgerd → Broker → Proxy.  
3. Confirm each component is Ready.  
4. Smoke: Lookup → Produce → Consume → Ack.  
5. Confirm baseline metrics are visible (see [../observability.md](../observability.md)).

## 5. Verification

- End-to-end produce/consume succeeds; `index_ledger_missing_ol` (if present) is 0.

## 6. Aftermath

- Record version and topology in the local ops ledger or `tmp/ops-records/` (not into docs).
