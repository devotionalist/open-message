# Runbook：Orphan GC（可照做）

> Language: **中文** | [English](../../../en/usage/ops/runbooks/orphan-gc.md)

## 原则

- **禁止**抽样 Index 导出后直接删盘。  
- 主路径：`MarkOrphan` → 全量 Index∪prep 对账 → OL GC（grace 默认 1h，leader 每 60s）。
- 已挂链本与 `/om/prep/` 中的后继不得删。

## 自动路径

1. 确认 AutoRecovery leader：`openledger_ar_auditor_leader == 1`。
2. 看 leader 日志 `orphan GC tick`（`listed` / `reaped` / `skipped`）。
3. Broker 日志 `orphan reconcile marked unreferenced ledgers`；首次成功后 `/metrics` 出现 `om_orphan_pending` 与 `om_index_ledger_missing_ol`。
4. OPEN 且缺 `created_at_ms` 的 LedgerMeta 由对账先补时间戳，满 grace 后再 MarkOrphan。
5. `oxia client list` 用无上界终点 `-e ''`，再按前缀过滤。浅终点如 `prefix~` 在 slash-aware 顺序下会得到空列表。

## 手工按 topic 标记（仍可用）

```bash
TOKEN=dev-token
kubectl -n open-message exec broker-0 -- wget -qO- \
  --header="Authorization: Bearer $TOKEN" \
  --header="Content-Type: application/json" \
  --post-data='{"candidates":[999001,999002]}' \
  http://127.0.0.1:8080/admin/v1/topics/public/default/demo/orphans/reconcile
```

验证：响应 `marked`；挂链 ledger 不会出现在 orphans；grace 过后 `orphan/` 计数下降。
