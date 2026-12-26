# 生产消息

> Language: **中文** | [English](../../../en/usage/user/produce.md)

## 1. 成功的定义

| 结果 | 含义 | 你该怎么做 |
|---|---|---|
| **SendReceipt** | 消息已达集群耐久门槛（Qa） | 可向下游认为「已提交」 |
| 超时 / 可重试错误 / 断连 | **不确定**是否已写入 | 按 [delivery-semantics](./delivery-semantics.md) 重发或开幂等 |
| 不可重试错误 | 配置/权限/话题问题等 | 修配置；不要盲重试 |

**切记**：没有 Receipt ≠ 失败落盘；也 ≠ 成功。按「不确定」处理。

## 2. MessageID

Receipt 携带 `MessageID = (ledgerId, entryId[, batchIndex])`。  
业务日志建议记下 MessageID 与你的业务单号，便于对账。

## 2.1 消息头与 properties

每条业务消息 = **消息头 + payload**。帧上的 request 序号只匹配这一跳，不会跟着消息走。

| 字段 | 用途 |
|---|---|
| `partitionKey` | 分区路由；会随消息保存，消费时原样返回 |
| `orderingKey` | Key_Shared 粘性键；不填则回退 `partitionKey` |
| `properties` | `map<string,string>` 打标 / 追踪透传 |

上限：最多 64 个 key；key ≤256 字节；value ≤1KiB；合计 ≤8KiB。超限发送失败（`InvalidFrame`）。  
幂等重发同一 `sequence_id` 时，保留**第一次写入**的消息头。  
SDK：`Send` / `SendWithKey` 之外应提供带消息头的发送；攒批时 **每条**消息可有自己的头。

## 3. 背压（pending）

SDK 维护 in-flight 窗口（`maxPending`）：

- 窗口满：阻塞 `Send` 或返回背压错误（可配）。  
- Receipt 归来后窗口释放。  
- Broker/存储变慢 → Receipt 变慢 → 自然限速。

配额耗尽（`QuotaExceeded`）：退避后重试或降速；见 [errors-and-retries](./errors-and-retries.md)。

## 3.1 客户端攒批（BatchSend）

SDK **默认**将多条消息合成一条 **BatchSend** 帧发出；Broker 把 N 条打进 **同一个** ledger entry（一次 Append）。显式 `DisableBatching` / `disable_batching` 可关闭攒批。

| 项 | 约定 |
|---|---|
| Wire | `BatchSend` / `BatchSendReceipt` / `BatchSendError`（见设计 21） |
| MessageID | `(ledgerId, entryId, batchIndex)` |
| 背压 | 一批占 **1** 个 pending / pipeline 槽 |
| SDK 默认 | **默认开启** BatchSend（linger **10ms**、最多 **1000** 条、最多 **128 KiB**）；`DisableBatching` / `disable_batching` 强制单条 `Send` |
| 失败 | 整批失败整批重试（无部分耐久前缀） |

压测：`OM_BATCH_LINGER_MS` / `OM_BATCH_MAX_MESSAGES` / `OM_BATCH_MAX_BYTES`（`omstress`）。

## 4. 幂等生产（推荐生产环境开启）

```text
enable_idempotency = true
producer_name      = 稳定唯一名（如实例 ID，进程内稳定）
sequence_id        = 从 0 或续传点起单调递增（每条 Send 一个）
```

| 阶段 | 开启后承诺 |
|---|---|
| M2 | **同一 Owner 仍存活**时，超时重发同 seq → 同一 MessageID，不重复 Append |
| M3 | **跨 Owner 切主**后，对已确认 seq 仍可去重 |

未开启幂等 = 至少一次语义；重发可能重复。  
**不要**把「开了幂等」写成默认 exactly-once（见 [delivery-semantics](./delivery-semantics.md)）。

## 5. 分区与有序

- 单分区内：同一 Producer 的发送顺序在成功路径上保持。  
- 多分区：按路由键/分区策略并行；**跨分区不保证全局顺序**。  
- 需要按业务 key 有序并行：消费侧用 Key_Shared（[consume](./consume.md)）。

### 5.1 分区 Topic（SDK）

每个逻辑 topic **至少 1 个物理分区**（默认 `…-partition-0`）。扩容由运维 `PUT .../topics/{logical}/partitions?n=N`（只增不减）。

应用**必须**连 Proxy、只认**逻辑名**；`CreateProducer` / `Send` / `SendWithKey` 即可。分区路由与加分区后的扇出由 Proxy 处理——**不必重建 Producer**。**禁止**把 `ServiceURL` 指到 Broker。

## 6. 与 Proxy / 切主

Owner 变更时可能收到 `NotOwner` / 超时。应用仍只连 Proxy；SDK 重连原 Proxy URL，恢复该 Client 上仍存活的 Producer，再重试 Send。  
用完后调用 `Producer.Close` 发 `CloseProducer`。  
计划内运维 Drain 时窗口很短；崩溃切主时请依赖重试，不要人工「重启业务当修复」。
