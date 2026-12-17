# Geo 复制（设计缺口 · 未冻结）

> Language: **中文** | Status: **GAP** — 异步跨 DC 复制另章；禁止聊天拍板后直接写 Broker。

## 1. 为何合理（五问草稿）

| 问 | 答 |
|---|---|
| 问题 | 多地域容灾 / 就近读 |
| 选型（候选） | 异步 replicator：源 Owner → 远端 topic；冲突以源 epoch 为准 |
| 放弃 | 强一致跨 DC 同步写（延迟与脑裂不可接受） |
| 代价 | 复制滞后；切主与 backlog；双写冲突策略 |
| 验收 | 未定 |

## 2. 现状

- [12](./12-gc-trim-offload.md) / architecture：Geo **另章**。  
- 无 replicator 进程、无集群联邦 Meta。

## 3. 冻结前禁止

- 在 Produce 路径同步双写远端。  
- 宣称「多活同写强一致」。

## 4. 下一步

1. 定拓扑：主动-被动 vs 主动-主动。  
2. 定冲突与 cursor/trim 跨集群语义。  
3. 升正式 L3 后再实现。
