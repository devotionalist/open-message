# open-message usage guide

> Language: [中文](../../../zh/usage/user/README.md) | **English**

Category: **Usage**. Hub: [README.md](../../zh/README.md).  
Audience: **application developers / SDK integrators**. Align external wording with [customer usage spec](../../zh/develop/design/33-customer-usage.md); production claims: [production-grade bar](../../zh/develop/design/36-production-grade-bar.md).  
**Do not** start integration from internal design deep-dives.

**Not here**: cluster install, scale, on-call recovery → see [ops hub](../ops/README.md).

## Reading order

| Order | Doc | Content |
|---|---|---|
| 1 | [getting-started.md](./getting-started.md) | Connect, auth, send one receive one |
| 1b | [sdk-go.md](./sdk-go.md) | Official Go / Rust SDKs with local K8s acceptance |
| 2 | [produce.md](./produce.md) | Produce, Receipt, backpressure, idempotency switch |
| 3 | [consume.md](./consume.md) | Four-mode selection, Flow, Ack |
| 4 | [errors-and-retries.md](./errors-and-retries.md) | Error classification and failover behavior |
| 5 | [delivery-semantics.md](./delivery-semantics.md) | At-least-once / idempotency stages (honest promises) |

## Bottom lines you need

1. **Production default: connect to Proxy** (one URL); do not hardcode each Broker.  
2. **Only a SendReceipt counts as a successful send**; no Receipt = uncertain.  
3. **Brief failures during failover are normal**; retry + Lookup — do not treat the cluster as permanently broken. “User-transparent ops” means **you do not manually change the app to fix the cluster**, not that logs are forever zero-error (see [architecture goals](../../zh/develop/design/34-architecture-goals.md)).  
4. **Do not assume default exactly-once**; see [delivery semantics](./delivery-semantics.md).

## Milestones and doc coverage

Follow release notes; stage bounds in [customer usage spec](../../zh/develop/design/33-customer-usage.md) and [producer idempotency](../../zh/develop/design/23-producer-idempotency.md).
