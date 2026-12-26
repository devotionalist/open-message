# 客户端 / Proxy 二进制协议（已定骨架）

> Language: **中文** | [English](../../../en/develop/design/21-wire-protocol.md)

细章配合：[08-client-backpressure.md](./08-client-backpressure.md)、[14-proxy.md](./14-proxy.md)。  
目标：解锁 M2 真实 SDK + Proxy；语义与 architecture §19 一致。

## 0. 为何合理

| 问 | 答 |
|---|---|
| 问题 | 无稳定帧格式则 SDK/Proxy 无法并行；错误不可重试分类 |
| 选型 | 自研 `OM` 帧 + 多路 requestId；错误码表可重试分类 |
| 放弃 | 直接复用 Pulsar 二进制（绑定生态）；Admin 走热路径帧 |
| 代价 | 自研协议成本；M2 起骨架需填编码细节 |
| 验收 | 21 §10；抓包 magic OM |

## 1. 传输

| 项 | 约定 |
|---|---|
| 承载 | TCP；生产可 TLS（Proxy 终结或透传） |
| 字节序 | 网络字节序（big-endian）多数字段；Protobuf 体除外 |
| 多路复用 | **单连接多 requestId**；响应带同一 requestId。推送 `Message` 带 `consumerId`，Client 按 id 交给对应 Consumer |
| 心跳 | `Ping` / `Pong`（空闲超时可配，默认 30s） |

Proxy 与 Broker 使用 **同一帧格式**；Proxy 转发时保留 requestId，可改写 Broker 地址类字段。

## 2. 帧布局

```text
+--------+--------+-----------+------------+----------------+
| magic  | ver    | total_len | header_len | header | payload |
| 2B     | 1B     | 4B        | 2B         | 变长   | 变长     |
+--------+--------+-----------+------------+----------------+

magic     = 0x4F4D  ('O''M')
ver       = 1
total_len = 从 header 起至帧尾的字节数（不含 magic/ver/total_len 自身 7 字节）
header    = Protobuf `CommandHeader`（见下）
payload   = 可选；Send/Message 为**业务消息体**（原始字节）。消息头在 JSON body，不塞进 payload
```

```text
CommandHeader {
  type:        enum      // Connect, Send, ...
  request_id:  uint64    // 0 表示无关联（如心跳）
  correlation: uint64    // 可选，Client 侧追踪
  broker_err:  ErrorCode // 响应时
}
```

`type` 决定后续是否还有 **command body Protobuf**（紧接 header，长度含在 header 或用 oneof 嵌在 Header 扩展）。  
实现约定：**Header Protobuf 自描述**；`header_len` 覆盖整个 command 元数据；`payload` 仅消息体。

## 3. 命令与方向

| type | 方向 | body 要点 | payload |
|---|---|---|---|
| Connect / Connected | C↔B | protocol_version, client_version, auth_token? | — |
| Ping / Pong | 双向 | — | — |
| Lookup / LookupResponse | C↔B | topic → broker_url, error | — |
| Producer / ProducerSuccess | C↔B | topic, producer_name, epoch?, enable_idempotency?；可选 `requireExisting` | — |
| Send / SendReceipt / SendError | C↔B | producer_id, sequence_id；可选消息头 `partitionKey` / `orderingKey` / `properties`；Receipt: ledger_id, entry_id, sequence_id | 消息体 |
| BatchSend / BatchSendReceipt / BatchSendError | C↔B | producer_id；`messages[]` 每条自带消息头 + `payloadLen`；`results[]` | N 段消息体按序拼接 |
| Subscribe / SubscribeSuccess | C↔B | topic, sub, mode(Exclusive\|Failover\|Shared\|Key_Shared), earliest/latest；可选 `requireExisting` | — |
| Flow | C→B | consumer_id, permits | — |
| Message | B→C | consumer_id, ledger_id, entry_id, redelivery；packed 时带 `numMessages` 与可选 `ackSet`；单条回传消息头 | 单条：业务体；packed：ledger `OMB1`/`OMB2` 原文 |
| Ack / AckResponse | C↔B | cumulative 或 individual 位点 | — |
| Nack | C→B | consumerId + ledgerId/entryId + optional redelivery | 入重投队列；Broker **不**写 DLQ |
| CloseProducer / CloseConsumer | C→B | producerId / consumerId | 回 CloseProducerSuccess / CloseConsumerSuccess；缺 id 仍成功（幂等） |
| GetLastMessageId | C↔B | topic / producer 范围 | — |

Admin / Standby **不**走本帧：见 [25](./25-admin-api.md)、[26](./26-standby-wire.md)。

## 4. 命令体要点（加深）

### 4.1 Connect

```text
Connect {
  protocol_version: uint32
  client_version:   string
  auth_token?:      bytes
  proxy_to_broker?: string   // Proxy 透传时可选
}
Connected {
  protocol_version: uint32
  max_message_size: uint32
  server_version:   string
}
```

### 4.2 Producer / Send（幂等字段）

```text
Producer {
  topic, producer_name
  producer_id:     uint64      // **Client 生成，连接内唯一**（对齐 Pulsar）；`0` 时 Broker 代分配；同连接重复 → ProducerBusy；Success 回显
  enable_idempotency: bool     // true 则要求 producer_name 非空
  initial_sequence_id?: uint64
  require_existing?: bool      // true：topic 不存在 → TopicNotFound，禁止自动建 topic
}
Send {
  producer_id, sequence_id
  partitionKey?: string
  orderingKey?: string
  properties?: map<string,string>
  num_messages?: uint32        // entry 内多消息打包（M3，与 BatchSend 不同）
}
SendReceipt {
  producer_id, sequence_id
  ledger_id, entry_id
}

// Client 攒批发送：一条帧 N 条业务消息 → 打进同一 ledger entry。
BatchSend {
  producer_id
  partitionKey?: string        // 可选；整批同 key 时 Proxy 可用来路由
  messages: [ {
    sequence_id, payload_len
    partitionKey?, orderingKey?, properties?
  } ]   // N≥1；帧 payload = 各消息体按序拼接
}
// header_len 为 u16。messages[] 含 properties 后 JSON 可能超 65535：
// 此时 header body 只留 producer_id + messagesInPayload=true，
// payload = meta_len(u32 BE) | messages[] JSON | 各消息体拼接。
// Broker / SDK 两种形态都要能解析。Proxy 改写 producerId，并可读取 messages[] 的 partitionKey 做路由，**不**解析业务消息体。
BatchSendReceipt {
  producer_id
  results: [ { sequence_id, ledger_id, entry_id, batch_index } ]  // 同 lid/eid + batchIndex 0..N-1
}
// header_len 为 u16（≤65535）。N 较大（如 1000）时 results[] 整段放进 header 会超限：
// 此时 header body 只留 producer_id，results JSON 数组改走该帧 payload。
// Client：header.body.results 存在则用 header；否则把 payload 当 results 数组解析。
BatchSendError {
  producer_id, sequence_id, code, message
  results: [ ... ]                             // 失败时通常为空（整 entry 未提交）
}
```

**BatchSend 语义**：Broker 将 N 条编码为 **一个** ledger payload（见下「Ledger 内 payload」），**一次** Append；占用 **1** 个 pipeline permit；失败整 entry 重试（无耐久前缀）。`results[]` 共享同一 `(ledgerId, entryId)`，带 `batchIndex` `0..N-1`。幂等：任一条命中则要求本批全部命中且同一 `(ledger, entry)`，否则 `InvalidFrame`；**首次写入的消息头**随该 MessageID 保留，重发不覆盖。

**消费（对齐 Pulsar）**：Broker 对 packed entry **整批**投递一条 `Message`：payload 为 ledger 内 `OMB1`/`OMB2` 原文，body 带 `numMessages`；重投可带 `ackSet`（已确认的 `batchIndex` 列表），客户端跳过这些下标。SDK 在本地拆包，业务仍按条 `Receive`。单条 entry（raw / `OMH1`）仍投递一条拆好的 `Message`（消息头在 body）。Flow permits 按 **拆开后的条数** 扣减。Shared / Key_Shared 对 packed 消息按 `batchIndex` individual Ack；同一 entry 全部下标确认后才推进 cursor。SDK 默认把 Ack **合并** 100ms 或最多 1000 条再发（对齐 Pulsar `acknowledgmentGroupTime` / `maxAcknowledgmentGroupSize`）。Proxy 改写 consumerId、透传 packed payload；不拆包、不解析业务消息体。与 `Send.num_messages`（单 Send 帧内打包）正交。

**为何 results 可改走 payload**：问题是 `header_len` 只有 u16，N=1000 的完整 `results[]`（每条含 lid/eid/batchIndex）会超过 65535，Broker 写不出回执，生产侧一直等。选型是保留小批次 header 形态，仅超限时把同一 JSON 数组放到 payload。放弃把 `header_len` 改成 u32（破现有帧布局）以及砍掉每条 lid/eid（改已定 schema）。代价是 Client 必须兼容两种回执位置。验收：N=32 仍走 header；N=1000 回执可编码且压测能收到 BatchSendReceipt。

**已放弃**：BatchSend → N×Append（实测消息 QPS 几乎不涨；见 37）。

**Ledger 内 payload 格式**：

| 形态 | 何时写入 | 布局 |
|---|---|---|
| 原始字节 | 单消息且消息头为空 | 仅业务 payload（兼容旧 Client / 旧 entry） |
| `OMB1` | N≥2 且**每条**消息头皆空 | `magic=OMB1` \| `num` \| 重复 `len\|bytes`（兼容旧 packed） |
| `OMH1` | 单消息且消息头非空 | `magic=OMH1` \| `header_len(u32)` \| header JSON \| `payload_len(u32)` \| payload |
| `OMB2` | N≥2 且任一条消息头非空 | `magic=OMB2` \| `num` \| 重复 `header_len\|header JSON\|payload_len\|payload` |

header JSON 含 `partitionKey` / `orderingKey` / `properties` / `publishTimeMs`（缺省省略）。Broker 在 Produce 时盖上 `publishTimeMs`，因此新写入通常走 `OMH1`/`OMB2`。消费须识别四种形态；无法识别 magic 则当原始字节。重投与 DLQ **保留**原消息头与 payload。

### 4.2.1 消息头与 properties（已定）

业务消息 = **消息头 + payload**。帧上的 `request_id` 只关联本跳 RPC，**不是**消息头。

| 字段 | 约定 |
|---|---|
| `partitionKey` | 可选；Proxy 分区路由键；随消息持久化并在 `Message` 投递 |
| `orderingKey` | 可选；Key_Shared 粘性键；缺省时回退 `partitionKey`，再回退 payload 哈希 |
| `properties` | 可选 `map<string,string>`；应用打标 / 追踪透传 |
| `publishTimeMs` | Broker 在 Produce 盖上的 Unix 毫秒；TTL 用。客户端传入会被覆盖。无此字段的旧 entry 不到期 |
| 上限 | ≤64 个 key；key ≤256 字节；value ≤1024 字节；全部 key+value UTF-8 合计 ≤8192 字节；路由键 ≤1024 字节 |
| 平台前缀 | 键名可用 `om.`（如 `om.traceparent`）；本阶段不保留其它命名空间 |
| 非法 / 超限 | `InvalidFrame` |
| 指标 | Prometheus **不得**把 property 值做成 label；日志可记 key 名，**禁止**记 payload |
| 消费过滤 | 本阶段只做持久化与全链路透传；按 property 过滤不在本交付 |

**路径**：SDK 写入 → Proxy 只改写 topic / producerId / consumerId，**复制**消息头 → Broker 随 ledger entry 存储 → `Message` 投递同一消息头。

**为何合理**

1. **问题**：流量打标、追踪、租户标识若塞进 payload，消费端与 DLQ 必须约定私有编码；`partitionKey` 若只用于当次路由，重投后丢失。  
2. **选型**：消息头与 payload 分离，全链路透传并落盘。  
3. **放弃**：把标识只放帧 `request_id`（跳变、不落盘）；只在 payload 内自描述（Broker/Proxy/DLQ 无法统一投递）。  
4. **代价**：header JSON 与 ledger 信封增大；须兼容无头旧 entry。  
5. **验收**：Send 带 properties → 消费 `Message` 带回；BatchSend 每条独立头；Proxy 转发后 Broker 仍收到 properties；DLQ / 重投不丢头。

重复 `sequence_id` 行为见 [23-producer-idempotency.md](./23-producer-idempotency.md)。

### 4.3 Subscribe / Flow / Ack

```text
Subscribe {
  topic, subscription
  mode: Exclusive | Failover | Shared | Key_Shared
  initial_position: Earliest | Latest
  consumer_id              // **Client 生成，连接内唯一**（对齐 Pulsar）；`0` 时 Broker 代分配；同连接重复 → ConsumerBusy
  consumer_name?
  key_shared_policy?: { sticky | auto_split, hash_ranges? }
  require_existing?: bool      // true：topic 不存在 → TopicNotFound，禁止自动建 topic
}
Flow { consumer_id, permits }          // 增量许可；见 08
Ack {
  consumer_id
  cumulative?: Position
  individual?: Position[]              // M3 Shared；packed 须带 batchIndex 或 ackSet
}
Position { ledger_id, entry_id, batch_index?, ackSet?: uint32[] }
Nack { consumer_id, ledger_id, entry_id, batch_index?, redelivery? }
```

`requireExisting` 缺省 `false`：普通生产/订阅仍可在首次访问时建 topic。客户端开启 DLQ 时必须带 `true`，以免 DLQ 路径自动建 topic。Broker **不**在 Nack 超限时写 DLQ；`Message.redelivery` 为权威计数。

分发语义权威在 [18-dispatch-modes.md](./18-dispatch-modes.md)。

## 5. 错误码（ErrorCode）

| 码 | 可重试 | 说明 |
|---|---|---|
| OK | — | |
| NotOwner | 是 | 先 Lookup |
| Fenced | 是 | 同 NotOwner 处理写 |
| Timeout / Unavailable | 是 | 退避；Send 不确定 → 依赖幂等 |
| QuotaExceeded | 视策略 | 常退避 |
| AuthFailed | 否 | |
| TopicNotFound | 否 | `requireExisting=true` 时 topic 尚未创建 |
| InvalidFrame / UnsupportedVersion | 否 | 升级或断开 |
| ProducerBusy / ConsumerBusy | Exclusive 订阅冲突：**可重试**（等旧连接释放后 sticky reconnect）；同连接重复 id：换 id | Dispatcher 按连接内 Consumer 对象区分，**不**要求 consumerId 集群唯一 |
| ProducerFenced | 否/重连 | 同名幂等 Producer 被顶替（若启用） |
| ChecksumError | 否 | payload 校验失败 |

## 6. 版本协商

1. Client `Connect.protocol_version` = 所支持最大版本。  
2. Server `Connected.protocol_version` = min(client, server)。  
3. 若 Client 最小需求 > Server → 断开并报 UnsupportedVersion。  
4. 帧 `ver` 与 Connect 协商版本一致；未知 type → UnsupportedVersion。

## 7. 大小与限制

| 项 | 默认（可配） |
|---|---|
| 单帧 `total_len` 上限 | 与 `max_message_size` + header 一致（如 5MiB） |
| `header_len` | `u16`，JSON header ≤65535 字节；超限的 BatchSendReceipt `results[]` 改走 payload；超限的 BatchSend `messages[]` 同样改走 payload（`messagesInPayload`） |
| 消息头 properties | ≤64 key；key≤256B；value≤1KiB；合计≤8KiB；超限 `InvalidFrame` |
| 单连接最大 pending Send | 与 Client pending 队列对齐 |
| 空闲超时 | 30s 无 Ping/业务 → 断开 |

超限：`InvalidFrame` 或断开，防爆。

## 8. Proxy 行为

- 入站帧校验 magic/ver/长度上限（防爆）。  
- Lookup 可由 Proxy 代劳或透传；缓存 owner，见 [14](./14-proxy.md)。  
- 转发 Send/Message **不解析业务 payload**（除限流统计可选）。  
- 透传消息头（`partitionKey` / `orderingKey` / `properties`）；只改写 topic / `producerId` / `consumerId`。BatchSend 可读取 `messages[]`（含溢出到 payload 的 descriptors）取路由键。  
- 上游 `NotOwner` → Proxy 可清缓存并重 Lookup 再试（次数有限），或把错误回 Client。  
- **不**改写 `sequence_id` / `request_id`。

## 9. 阶段

| 阶段 | 交付 |
|---|---|
| M1 | 进程内 API 等价语义；可不落帧 |
| M2 | 本帧格式 + 单语言 SDK + Proxy 转发 + 幂等字段 |
| M3 | 压缩、entry 内 batch、chunk、鉴权扩展；Key_Shared 策略体 |
| M2+ | **BatchSend**（多消息一 entry 客户端攒批）已定 wire；SDK 默认 linger **10ms**、最多 **1000** 条、最多 **128 KiB** |

## 10. 验收

1. 抓包可见 magic `OM`、requestId 匹配。  
2. 旧 Client 连新 Server：协商失败则干净断开。  
3. Proxy 杀连接后 Client 重连 Lookup 可恢复。  
4. 同 sequence_id 重发（幂等开）→ 相同 MessageID Receipt。  
5. Send / BatchSend 消息头与 properties 经 Proxy 落盘后，消费拆包后的业务消息原样带回；旧无头 entry 投递空头。packed BatchSend 在线上是一条 `Message`（`numMessages` + `OMB1`/`OMB2`），SDK 拆成 N 条。  
