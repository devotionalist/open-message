# open-message usage guide

> Language: [中文](../../user/README.md) | **English**

**Layer: L5 (customer landing).** Hub: [../README.md](../README.md).  
Audience: **application developers / SDK integrators**. Spec gate (L4): [../design/33-customer-usage.md](../design/33-customer-usage.md).  
Production grade: before external capability exit, these docs must meet integrable standard ([../design/36-production-grade-bar.md](../design/36-production-grade-bar.md) §1.6).  
**Do not** start integration from L3 internal design chapters.

**Not here**: cluster install, scale, on-call recovery → see [../ops/README.md](../ops/README.md).

## Reading order

| Order | Doc | Content |
|---|---|---|
| 1 | [getting-started.md](./getting-started.md) | Connect, auth, send one receive one |
| 1b | [sdk-go.md](./sdk-go.md) | Go SDK (and Java/Rust/TS sibling libs) with local K8s acceptance |
| 2 | [produce.md](./produce.md) | Produce, Receipt, backpressure, idempotency switch |
| 3 | [consume.md](./consume.md) | Four-mode selection, Flow, Ack |
| 4 | [errors-and-retries.md](./errors-and-retries.md) | Error classification and failover behavior |
| 5 | [delivery-semantics.md](./delivery-semantics.md) | At-least-once / idempotency stages (honest promises) |

## Bottom lines you need

1. **Production default: connect to Proxy** (one URL); do not hardcode each Broker.  
2. **Only a SendReceipt counts as a successful send**; no Receipt = uncertain.  
3. **Brief failures during failover are normal**; retry + Lookup — do not treat the cluster as permanently broken. Architecturally “ops/faults user-transparent” = **you do not manually change the app to fix the cluster**, not that process logs are forever zero-error (see [34 §4](../design/34-architecture-goals.md)).  
4. **Do not assume default exactly-once**; see [delivery-semantics](./delivery-semantics.md).

## Milestones and doc coverage

Follow release notes; design-side stage bounds in [33 §3](../design/33-customer-usage.md) / [23](../design/23-producer-idempotency.md).
