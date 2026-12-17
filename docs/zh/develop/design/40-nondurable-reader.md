# NonDurable 订阅 / Reader（设计缺口 · 未冻结）

> Language: **中文** | Status: **GAP** — 无 CursorStore 权威位点的只读/临时订阅。

## 1. 为何合理（五问草稿）

| 问 | 答 |
|---|---|
| 问题 | 运维/调试要「从某处读、不占 backlog / 不持久 cursor」 |
| 选型（候选） | NonDurable subscription：位点仅内存；Reader：无 subscription 名的只读连接 |
| 与 Durable 关系 | 不得参与 trim 闸门；断连即丢进度 |
| 放弃 | 用 Durable sub + 手动删 cursor 冒充 |
| 验收 | 未定 |

## 2. 现状

- 仅 Durable 路径：`ensure_cursor` + CursorFlusher。  
- 用户文档尚未承诺 NonDurable/Reader。

## 3. 冻结前禁止

- Wire 增加 NonDurable 却写 CursorStore。  
- Trim 逻辑把 NonDurable 当 backlog 持有者。

## 4. 下一步

1. 与 [04](./04-cursor-subscription.md) / [18](./18-dispatch-modes.md) 对齐 API。  
2. 明确 initialPosition、与分区、与权限。  
3. 冻结后实现独立 Dispatcher 生命周期（随连接销毁）。
