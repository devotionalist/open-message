# 跨 Topic 事务（设计缺口 · 未冻结）

> Language: **中文** | Status: **GAP** — 禁止在未冻结前实现生产路径。

## 1. 为何合理（五问草稿）

| 问 | 答 |
|---|---|
| 问题 | 业务要「多 topic 原子生产/消费」 |
| 选型（候选） | 协调器 + 准备/提交日志；或单 partition 内局部事务 |
| 与硬约束冲突 | [00](./00-principles.md) / [02](./02-metadata.md)：**禁止跨 key Meta 事务**；OM↔OL 非原子 |
| 放弃 | 假装跨系统 CAS；默认 exactly-once 营销 |
| 验收 | 未定 — 须先修订 00/02 或收窄到「单 topic 单 key」 |

## 2. 现状

- [architecture.md](../architecture.md)：跨 topic 分布式事务 **首期不做**。  
- 生产幂等见 [23](./23-producer-idempotency.md)（单 producer seq，非跨 topic）。

## 3. 冻结前禁止

- Broker/SDK 暴露事务 API。  
- 在 Cursor/Ownership/Index 上引入跨 key 2PC。

## 4. 下一步

1. 产品是否真需要跨 topic 原子；若否，关闭本缺口为「不做」。  
2. 若需要：改 00/02 一致性档 + 本文件升 L3 正式章 + 审计 [28](./28-design-audit-requirements.md)。
