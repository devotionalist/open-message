# Runbook：Trim / Offload

> Language: **中文** | [English](../../../en/usage/ops/runbooks/trim-offload.md)

规格：[32-operations.md](../../../develop/design/32-operations.md) §8.2。设计：[41](../../../develop/design/41-trim.md) Owner trim、[24](../../../develop/design/24-offload.md)。

## 1. 症状

盘满、保留策略到期、冷数据待卸。

## 2. 影响面

Trim 过猛导致读不到历史；Offload 失败占盘。

## 3. 立即隔离

- 盘紧急时：**先扩盘/加 Bookie**，再 Trim。  
- Offload 目标不可用则暂停任务。

## 4. 步骤

1. 确认每 topic **全部** durable cursor 已越过 CLOSED 前缀，且 namespace retention 已到期。无订阅时 Owner **不会**自动删。  
2. Owner 自动 Trim：先 Cas 摘 `LedgerIndex`，再 `Client.Delete`；Delete 失败走 MarkOrphan。看 `/admin/v1/stats` 的 `trimDeleted` / `ledgerRolls`。  
3. 需要立刻腾盘时：确认资格后等下一轮 `OM_TRIM_EVERY_MS`（默认 10s）；OPEN 上已消费数据要先滚本（条数默认 100000，或全 ack 滚本）。  
4. Offload：写 OffloadLocation → 校验可读 → 再删热副本（按设计顺序）。未校验不得删热。  
5. 观察盘与读延迟。

## 5. 验证

- 订阅可读性；Offload 对象存在且 Meta 一致。

## 6. 事后

- 策略是否过激；容量规划。
