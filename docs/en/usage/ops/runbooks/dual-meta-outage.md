# Runbook: dual Meta simultaneous outage

> Language: [中文](../../../ops/runbooks/dual-meta-outage.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §8.2; [27](../../../zh/develop/design/27-dual-meta-ops.md). Drills: O1 / O13.

## 1. Symptoms

OM+OL Meta both unavailable or split-brain.

## 2. Blast radius

Control plane and write path widely unavailable; **worst case**.

## 3. Immediate isolation

- **Read-only maintenance mode** (if available): stop Produce / scale / GC.  
- Do not manually edit one Meta side in a way that worsens reconcile.  
- Explicit recovery order: **stabilize Meta itself first, then open traffic**.

## 4. Steps

1. Decide which side recovers first (or parallelize with team split).  
2. Restore Meta service availability.  
3. Run dual-Meta reconcile (design 13/22): missing LedgerMeta, rogue Index, Orphan.  
4. Per reconcile result: patch Meta / MarkOrphan / human review.  
5. Gradually reopen Lookup → Produce → Consume.

## 5. Verification

- Reconcile alerts clear; E2E smoke; no rogue owners.

## 6. Aftermath

- Mandatory: backup strategy retrospective; record drill O1.
