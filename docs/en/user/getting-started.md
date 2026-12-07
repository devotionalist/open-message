# Getting started

> Language: [中文](../../user/getting-started.md) | **English**

Spec: [../design/33-customer-usage.md](../design/33-customer-usage.md).

## 1. What you need

| Item | Notes |
|---|---|
| Service entry | **Proxy** address (recommended), e.g. `proxy.example:6650` (Go SDK `ServiceURL`; docs also use `om://` as the semantic entry) |
| Auth | Ops-issued token (Connect / `OM_AUTH_TOKEN`), or mTLS if the cluster enables it |
| Topic | `tenant/namespace/topic` (e.g. `public/default/demo`) |
| SDK | Go: [sdk-go.md](./sdk-go.md); example `examples/produce-consume` |

Local playground topology (dev/test, not production): [../deploy/local-k8s.md](../deploy/local-k8s.md).

## 2. Connect

```text
1. Set serviceUrl = Proxy (do not enumerate every Broker)
2. Connect (protocol version negotiated by the SDK)
3. Optional: auth_token / enable TLS
```

Direct Broker is only for flat-intranet debugging; **public / K8s / multi-fault-domain production defaults to Proxy**.

## 3. Minimal produce/consume

```text
# Produce
Producer(topic) → Send(payload) → wait for SendReceipt(messageId)
# No Receipt: do not treat as success

# Consume
Subscribe(topic, subscription, mode) → Flow(permits)
← Message → handle business → Ack(position)
# After permits are exhausted, Flow again or pushes stop
```

Runnable Go example: [sdk-go.md](./sdk-go.md). Local K8s: `./scripts/k8s-customer-accept.sh`.

End-to-end acceptance: lookup (SDK/Proxy) → Produce → Consume → Ack.

## 4. Auth (concepts)

| Mode | Client side |
|---|---|
| Token | Pass on Connect / SDK config; failure → `AuthFailed` (do not hammer retries to “refresh” a bad token) |
| mTLS | Configure client certs; handshake failure means Connect cannot succeed |

Field names follow the SDK docs.

## 5. Next

- Produce details and idempotency → [produce.md](./produce.md)  
- Pick a subscription mode → [consume.md](./consume.md)  
- How to retry failures → [errors-and-retries.md](./errors-and-retries.md)  
- Loss / duplication → [delivery-semantics.md](./delivery-semantics.md)
