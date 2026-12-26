# Go SDK（客户面）

> Language: **中文** | [English](../../../en/usage/user/sdk-go.md)

规格：[33-customer-usage.md](../../develop/design/33-customer-usage.md)。  
官方库：[open-message-client-go](https://github.com/devotionalist/open-message-client-go)（另有 [Rust](https://github.com/devotionalist/open-message-client-rust)）。  
示例：`examples/produce-consume`。

## 安装

```bash
go get github.com/devotionalist/open-message-client-go@latest
```

本地开发可（`replace` 右侧用本机**绝对路径**）：

```text
replace github.com/devotionalist/open-message-client-go => /absolute/path/to/open-message-client-go
```

## 连接

```go
import om "github.com/devotionalist/open-message-client-go"

c, err := om.Connect(ctx, om.Config{
  ServiceURL: "om://proxy.example:6650", // 必须是 Proxy；禁止直连 Broker 数据面
  AuthToken:  os.Getenv("OM_AUTH_TOKEN"),
  MaxPending: 1000,
  MaxRetries: 8,
  RetryTimeout: 45 * time.Second, // 可重试错误的重试窗口，覆盖滚动重启
})
```

`ServiceURL` **必须**填 **Proxy** 绝对地址 `om://host:port`（亦接受裸 `host:port`；SDK 拨号剥掉 scheme 后 TCP）。**禁止**写 Broker 数据面地址。应用 **不**配置 Admin URL；建 topic / 改分区走运维 `omctl`。

## 生产

```go
p, err := c.CreateProducer(ctx, "tenant/ns/topic", "my-producer", true) // 末参=幂等
ledgerID, entryID, err := p.Send(ctx, []byte("payload"))
// 仅收到 Receipt（无 error）才算成功；失败见 errors-and-retries
_, err = p.SendWithHeader(ctx, om.MessageHeader{
  PartitionKey: "order-1",
  Properties:   map[string]string{"tenant": "acme"},
}, []byte("payload"))
```

同 Owner 存活期内，开启幂等后相同 `sequence_id` 不会重复落盘（M2）。**不要**宣称崩溃切主后仍精确一次（见 [delivery-semantics](./delivery-semantics.md)）。

## 消费

```go
co, err := c.Subscribe(ctx, "tenant/ns/topic", "sub", "Exclusive")
_ = co.Flow(ctx, 10)
msg, err := co.Receive(ctx)
_ = msg.Header.Properties["tenant"] // 与发送时相同的消息头
_ = co.AckCumulative(ctx, msg)
_ = co.Close()
_ = p.Close()
```

BatchSend 写入的 packed entry 由 SDK 本地拆包，`Receive` 仍返回一条业务消息。Ack 默认合并 100ms 或 1000 条。详见 [consume.md](./consume.md)。

DLQ **默认关闭**。须先由运维创建 DLQ topic，再：

```go
co, err := c.SubscribeWithDeadLetter(ctx, "tenant/ns/topic", "sub", "Exclusive", &om.DeadLetterPolicy{
  Topic:        "tenant/ns/topic-dlq", // 必须已存在
  Subscription: "dlq-sub",
  MaxRedeliverCount: 16, // 0 表示缺省 16；redelivery > 该值才进 DLQ
})
```

开启后 SDK 会先订阅 DLQ topic + subscription，再订原 topic。`Receive` 遇到超限消息会写入 DLQ 并 Ack 原消息，不会把该条交给业务。业务需另开 Consumer 消费 `dlq-sub`。

同一 `Client` 可以多次 `CreateProducer` / `Subscribe`。每个 Consumer 只收到自己 `consumerId` 的 Message。

`Producer.Close` / `Consumer.Close` 会发 `CloseProducer` / `CloseConsumer`，并释放 Exclusive 占用；Client 连接仍留给其他 Producer / Consumer。

TCP 断开或 `NotOwner` 时，SDK 重连到原来的 Proxy URL，用原来的 id 恢复该 Client 上仍存活的 Producer / Consumer，并重发已累计的 Flow permits。

## 官方客户端

| 语言 | 仓库 | 示例 |
|---|---|---|
| Go | [open-message-client-go](https://github.com/devotionalist/open-message-client-go) | `examples/produce-consume` |
| Rust | [open-message-client-rust](https://github.com/devotionalist/open-message-client-rust) | `examples/produce_consume` |

Go / Rust 一键验收（应走 Proxy；主机侧脚本若临时 port-forward，仍须把 `ServiceURL` 指到 Proxy，不得写成产品直连 Broker）：

```bash
./scripts/sdk-accept-all.sh
```

## 本地 K8s 验收

```bash
./scripts/k8s-up.sh
./scripts/k8s-customer-accept.sh   # 集群内 Go 镜像 → Proxy
./scripts/sdk-accept-all.sh        # 主机侧 Go/Rust SDK → Proxy（或经 Proxy 可达入口）
```

期望输出含 `customer-acceptance: PASS` / `sdk-accept-all: PASS`。
