# Runbook: OM Meta outage

> Language: [中文](../../../ops/runbooks/om-meta-outage.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §8.2; dual Meta: [27](../../../zh/develop/design/27-dual-meta-ops.md).

## 1. Symptoms

Lookup/lease/cursor CAS failures; `om_meta_*` probe failed; mass Unavailable.

## 2. Blast radius

New dispatch / failover / cursor ack may stall; hot paths that already hold ownership may briefly survive (implementation-dependent).

## 3. Immediate isolation

- Stop ops that amplify Meta writes (large Unload, scale changes).  
- Do not touch OL Meta at the same time.

## 4. Steps

1. Confirm client timeout vs true Meta down (probes/logs).  
2. Recover per Meta product runbook (Oxia/OpenKV).  
3. On Brokers, watch lease recovery and ErrRetry fade.  
4. If needed, trigger controlled Unload to clear half-open state (only after Meta is stable).

## 5. Verification

- Lookup/Produce recover; lease renew succeeds; no rogue owners.

## 6. Aftermath

- Root cause; whether backup/restore thresholds were hit.
