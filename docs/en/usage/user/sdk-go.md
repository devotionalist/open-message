# Go SDK (customer face)

> Language: [中文](../../../zh/usage/user/sdk-go.md) | **English**

Spec: [33-customer-usage.md](../../zh/develop/design/33-customer-usage.md).  
Official library: [open-message-client-go](https://github.com/devotionalist/open-message-client-go) (also [Rust](https://github.com/devotionalist/open-message-client-rust)).  
Example: `examples/produce-consume`.

## Install

```bash
go get github.com/devotionalist/open-message-client-go@latest
```

For local development you may (`replace` right-hand side = **absolute** filesystem path):

```text
replace github.com/devotionalist/open-message-client-go => /absolute/path/to/open-message-client-go
```

## Connect

```go
import om "github.com/devotionalist/open-message-client-go"

c, err := om.Connect(ctx, om.Config{
  ServiceURL: "om://proxy.example:6650", // must be Proxy; never dial Broker data plane
  AuthToken:  os.Getenv("OM_AUTH_TOKEN"),
  MaxPending: 1000,
  MaxRetries: 8,
  RetryTimeout: 45 * time.Second, // retry window for retryable errors, covering rolling restarts
})
```

`ServiceURL` **must** be the **Proxy** absolute address `om://host:port` (bare `host:port` also accepted; the SDK dials TCP after stripping any scheme). **Do not** point it at Broker data-plane ports. Apps do **not** set an Admin URL; topic create / partition changes go through ops `omctl`.

## Produce

```go
p, err := c.CreateProducer(ctx, "tenant/ns/topic", "my-producer", true) // last arg = idempotency
ledgerID, entryID, err := p.Send(ctx, []byte("payload"))
// Only a Receipt (no error) counts as success; failures → errors-and-retries
_, err = p.SendWithHeader(ctx, om.MessageHeader{
  PartitionKey: "order-1",
  Properties:   map[string]string{"tenant": "acme"},
}, []byte("payload"))
```

While the same Owner is alive, with idempotency on, the same `sequence_id` does not double-append (M2). **Do not** claim exact-once after crash failover (see [delivery-semantics](./delivery-semantics.md)).

## Consume

```go
co, err := c.Subscribe(ctx, "tenant/ns/topic", "sub", "Exclusive")
_ = co.Flow(ctx, 10)
msg, err := co.Receive(ctx)
_ = msg.Header.Properties["tenant"] // same header the producer wrote
_ = co.AckCumulative(ctx, msg)
_ = co.Close()
_ = p.Close()
```

A packed entry written by BatchSend is unpacked locally by the SDK; `Receive` still returns one business message. Acks are grouped by default for 100 ms or 1000 messages. See [consume.md](./consume.md).

DLQ is **off by default**. Ops must create the DLQ topic first, then:

```go
co, err := c.SubscribeWithDeadLetter(ctx, "tenant/ns/topic", "sub", "Exclusive", &om.DeadLetterPolicy{
  Topic:        "tenant/ns/topic-dlq", // must already exist
  Subscription: "dlq-sub",
  MaxRedeliverCount: 16, // 0 means default 16; DLQ when redelivery > this
})
```

When enabled, the SDK Subscribes the DLQ topic + subscription first, then the original topic. `Receive` writes overflow to DLQ and Acks the original instead of delivering it to the app. Consume `dlq-sub` with a separate Consumer.

The same `Client` may call `CreateProducer` / `Subscribe` more than once. Each Consumer receives only Messages for its own `consumerId`.

`Producer.Close` / `Consumer.Close` send `CloseProducer` / `CloseConsumer` and release an Exclusive attach. The Client connection stays open for other producers and consumers.

On TCP drop or `NotOwner`, the SDK reconnects to the original Proxy URL, restores still-live producers and consumers with their original ids, and re-issues accumulated Flow permits.

## Official clients

| Language | Repository | Example |
|---|---|---|
| Go | [open-message-client-go](https://github.com/devotionalist/open-message-client-go) | `examples/produce-consume` |
| Rust | [open-message-client-rust](https://github.com/devotionalist/open-message-client-rust) | `examples/produce_consume` |

Go / Rust one-shot acceptance (must use Proxy; if a host script temporarily port-forwards, `ServiceURL` still targets Proxy — never document user-direct Broker):

```bash
./scripts/sdk-accept-all.sh
```

## Local K8s acceptance

```bash
./scripts/k8s-up.sh
./scripts/k8s-customer-accept.sh   # in-cluster Go image → Proxy
./scripts/sdk-accept-all.sh        # host-side Go/Rust SDKs → Proxy (reachable entry)
```

Expected output includes `customer-acceptance: PASS` / `sdk-accept-all: PASS`.
