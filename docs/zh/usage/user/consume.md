# 消费消息

> Language: **中文** | [English](../../../en/usage/user/consume.md)

## 1. 基本模型

| 概念 | 含义 |
|---|---|
| Topic | 一份逻辑日志（可多分片/分区） |
| Subscription | 一组消费进度；**多个 subscription 各自收全量**（发布订阅） |
| Consumer | 挂在某个 subscription 上的连接 |
| Cursor | 该 subscription 的位点（集群侧）；你通过 Ack 推进 |

```text
Subscribe(topic, subscription, mode, initialPosition)
→ Flow(permits)          # 告诉 Broker 能推多少
← Message …
→ Ack / 再 Flow
```

无 `Flow`（permits=0）时 Broker **不会**推消息。SDK 每消费者接收队列默认 **1000**（对齐 Pulsar `receiverQueueSize`）；处理完后按队列水位再补 Flow。

投递的业务 `Message` 带回该条的 **消息头**（`partitionKey` / `orderingKey` / `properties`）与 payload。旧消息若发送时没有消息头，这些字段为空。重投与 DLQ 保留原消息头。按 property 过滤 **不是**本阶段能力。

生产 BatchSend 写入的 packed entry，Broker **整批**推给 SDK（一条线上 `Message`）。SDK 本地拆包后，你的 `Receive` 仍是一条一条。Ack 默认合并：最多等 **100ms** 或攒满 **1000** 条再发给 Broker（对齐 Pulsar）。Shared / Key_Shared 对 packed 消息按 `batchIndex` 确认。

## 2. 四种模式怎么选

| 模式 | 消费者数 | 顺序 | Ack | 典型场景 |
|---|---|---|---|---|
| **Exclusive** | 仅 1 | 分区内全局有序 | 累计（cumulative） | 单活流水线 |
| **Failover** | 多；仅 active 收 | 同 Exclusive | 累计 | 有序 + 消费端主备 |
| **Shared** | 多；竞争消费 | **无**全局顺序 | **必须**逐条（individual） | 任务队列、扩消费能力 |
| **Key_Shared** | 多；按 key 粘连 | **同 key 有序** | individual（实现约定） | 按用户/订单并行且保序 |

选型误区：

- 要「多实例抢活且全局有序」→ Failover，不是 Shared。  
- 要用 Shared 却发 cumulative Ack → 错误；会丢或卡位点。  
- 多 subscription ≠ Shared；那是多组各收全量。

## 3. 起始位置

| initialPosition | 行为 |
|---|---|
| Latest | 从订阅创建后的新消息开始（常见） |
| Earliest | 从当前保留的最早消息开始 |

具体是否可对已存在 subscription 改起始位，以 SDK/发行说明为准。

## 4. Ack 与重投

| 行为 | 说明 |
|---|---|
| Ack | 确认处理完成；位点可前移 / 记入 individual 集合 |
| 未 Ack 断连 | 消息可对其他消费者重投（Shared）或对同一 cursor 重投（Exclusive/Failover） |
| Nack | Broker 入重投队列并增加 `redelivery`；**默认一直重投** |
| ackTimeout | 超过 Broker `OM_ACK_TIMEOUT_MS` 仍未 Ack：Shared / Key_Shared 单条重投；Exclusive / Failover 从累计位点按序重投给同一消费者或当前 active。超时不是确认成功 |

## 4.1 死信队列（DLQ）

DLQ **默认关闭**。开启后，SDK 在同一条消息的 `redelivery` **大于** `maxRedeliverCount`（缺省 16）时，把原消息头和 payload 写入你事先建好的 DLQ topic，然后 Ack 原订阅，原消费继续往下走。

使用前提：

1. 运维 **先创建** DLQ topic（例如 `omctl topics create tenant/ns/topic-dlq`；应用不能靠 DLQ 自动建 topic）。  
2. Subscribe 时显式开启 DLQ，并配置 `dlqTopic` 与 `dlqSubscription`。  
3. SDK 会先 Subscribe 该 DLQ topic + subscription（落下 cursor），再订原 topic。  
4. 业务另起 Consumer，用同一个 `dlqSubscription` 消费 DLQ 并 Ack。

未处理的 DLQ 消息留在 DLQ 订阅积压上，对应数据在 Ack 前不会被 trim。未开启 DLQ 时，Nack 超过 16 次仍会重投。

**Ack 持久化**：Broker 先在内存确认，再按订阅合并刷 CursorStore（默认约 1s）。进程在刷盘前崩溃时，已内存 Ack 的区间可能重投 → **至少一次**。Unload/Drain 会强制刷盘。

**at-least-once**：业务处理须可承受重复，或依赖生产幂等 + 业务去重键。

**多 subscription**：同一 topic 上各组 **各收全量、独立 cursor**；Exclusive busy 只约束同一 subscription。

消费者断开 **不会**删除 durable cursor。废弃订阅由运维 `omctl topics delete-subscription {topic} {sub}` 删除，否则该 cursor 会继续挡住 ledger trim。

Namespace `ttlMs` 到期且消息带 `publishTimeMs` 时，Broker 可以跳过投递并推进该订阅确认。没有时间戳的旧消息不到期。

## 5. Failover 注意

- 仅 active 收消息；standby 连着但不收。  
- active 断开后自动切到下一优先消费者；可能短暂空窗。  
- 未 Ack 消息会重投给新 active。

## 6. Key_Shared 注意

- 同一 key 粘到同一消费者（策略：sticky / auto_split，以 SDK 为准）。  
- 消费者增减可能触发 key 范围重平衡；重平衡窗口内可能短暂重复或延迟。  
- 粘性键优先 `orderingKey`，其次 `partitionKey`；两者皆空则按 payload 哈希（兼容旧消息）。

## 7. 分区 Topic（SDK）

应用**必须**经 Proxy：`Subscribe` 逻辑名即可；多分区订阅读、Flow 拆分、Ack 回流由 Proxy 处理（[14](../../develop/design/14-proxy.md)）。各分区独立 cursor；Exclusive 表示**每分区**仅一活跃消费者。跨分区无全局顺序。

## 8. 同一 Client 上多个 Consumer

一条 Client 会话可以多次 `Subscribe`（不同 topic 或不同 subscription）。每次订阅拿到独立的 `consumerId`；SDK 按 `Message.consumerId` 把推送交给对应 Consumer。每个 Producer 仍只绑定一个逻辑 topic。

用完后调用 `Consumer.Close`：SDK 发 `CloseConsumer`，Exclusive 订阅即可被同一或另一 Client 再订。只关 Client TCP 也会释放该连接上的消费者。

断连后 SDK 重连原 Proxy，用原 `consumerId` 重新 Subscribe，并重发此前累计的 Flow。

## 9. 下一步

错误与切主 → [errors-and-retries.md](./errors-and-retries.md)  
重复/丢失边界 → [delivery-semantics.md](./delivery-semantics.md)
