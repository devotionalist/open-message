# Proxy detail chapter

> Language: [中文](../develop/design/14-proxy.md) | **English**

Principles: [00-principles.md](./00-principles.md). Related: [05-routing-bundle.md](./05-routing-bundle.md), [08-client-backpressure.md](./08-client-backpressure.md), [13-flows-and-diagrams.md](./13-flows-and-diagrams.md).

## 1. Why this is sound (incl. “why needed”)

| Q | A |
|---|---|
| Problem | Data plane must hit Owner, but Client cannot enumerate all Brokers (cloud/K8s/public net) |
| Choice | Proxy as unified entry + Lookup cache + frame forward; no durable messages |
| Rejected | “stateless ⇒ no gateway needed”; Proxy assigns order / persists |
| Cost | extra hop latency; stale cache corrected via NotOwner |
| Acceptance | chapter 14 acceptance; Client configured with only Proxy URL can produce/consume |

Broker has no message-data state, but the **data plane must still hit the topic/bundle owner**. Therefore:

| Mode | Client behavior | Fit |
|---|---|---|
| **Direct Broker** | Lookup then connect owner; can reach all Broker addresses | development, flat internal network |
| **Via Proxy** | connect only Proxy (or LB→Proxy); Proxy finds owner and forwards | **cloud / K8s / security isolation / public net** — **production default needs this** |

Conclusion: **architecturally Proxy is a first-class entry component**; not “stateless Broker means no gateway”. Statelessness solves scale-out without moving data; it does not solve “clients cannot dial every Broker” or “connection address explosion”.

## 2. Responsibility boundary

```mermaid
flowchart LR
  C[Client] --> LB[LoadBalancer_optional]
  LB --> P1[Proxy]
  LB --> P2[Proxy]
  P1 -->|Lookup_Ownership| Meta[(Metadata)]
  P1 -->|forward_binary| Own[OwnerBroker]
  Own --> BK[(Bookies)]
```

| Proxy **does** | Proxy **does not** |
|---|---|
| Accept Client long connections (single service URL) | Persist messages, cursor, ownership authority |
| Read Metadata for Lookup / cache owner | Become a second ordering writer (forbid local assign-order + persist) |
| **Forward** Produce/Consume/Ack to current owner | Replace Bookie |
| TLS terminate, optional auth pass-through / verify | Cross-bundle business aggregation (not first phase) |
| On Owner change, re-resolve and switch backend connection | Permanent local session state (process may drop; Client reconnects) |

Proxy is also **without durable message state**; scale by adding instances behind an LB.

## 3. Data-plane sequence (via Proxy)

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant P as Proxy
  participant Meta as Metadata
  participant Own as OwnerBroker
  participant BK as Bookies

  C->>P: Connect(om://proxy:6650)

  C->>P: Producer(topic) / Send
  P->>Meta: GetOwner(bundle)  Note: cached
  P->>Own: forward Send
  Own->>BK: Append Qa
  Own-->>P: SendReceipt
  P-->>C: SendReceipt

  Note over Own: failover to Own2
  C->>P: Send
  P->>Own: forward
  Own-->>P: NotOwner_or_fail
  P->>Meta: Lookup refresh
  P->>Own2: forward Send
  Own2-->>P: Receipt
  P-->>C: Receipt
```

To Client: **always only sees Proxy address**; failover digested by Proxy (or returns retryable error; Client retries same Proxy).

## 4. Dual mode with “direct”

| | Direct | Proxy |
|---|---|---|
| Client config | seed Broker list + follow redirect | single (or LB) URL |
| Network | Client ↔ all Brokers | Client ↔ Proxy; Proxy ↔ Broker (internal) |
| Extra hop | none | yes (latency/throughput cost) |
| Add Broker | Client must resolve new node addresses | Client unaware; Proxy pulls NodeStore/Lookup |

**Decided**: product form defaults to Proxy access; integration tests may direct-connect for faster debugging.

## 5. Failure and self-healing

| Failure | Self-heal |
|---|---|
| Single Proxy down | LB switches to another Proxy; Client reconnects; no message loss (retry un-Receipt’d) |
| Owner down | Proxy gets error → refresh Lookup → forward to new owner (same semantics as direct) |
| Proxy cache stale owner | NotOwner → invalidate cache → re-Lookup |
| Meta jitter | Lookup backoff; established forward connections may continue until owner changes |

## 6. Scale-out

- **Add Proxy**: stateless replicas; LB adds backends.  
- **Add Broker**: Proxy Lookup naturally points to new owner; Client config unchanged.  
- Proxy CPU/bandwidth is a new bottleneck plane → scale independently of Broker.

## 7. Security

- Expose only Proxy externally (TLS / mTLS).  
- Broker/Bookie/Meta listen internally.  
- Auth may verify at Proxy then pass principal to Broker (M2+).

## 8. Invariants

1. Proxy must not locally assign message order and treat as success (success only when owner returns Receipt).  
2. Same Client logical stream still lands on a single owner for ordering (Proxy forward does not change single-writer).  
3. Proxy crash does not lose confirmed data; unconfirmed retried by Client.

## 9. Phases

| Phase | Deliverable |
|---|---|
| M1 | Direct verifies protocol semantics; Proxy **design reserved** |
| M2 | Proxy forward + owner cache + LB deploy docs |
| M3 | Auth pass-through, multi-protocol, observability |

## 10. Doc relationship correction

Proxy is **required**. M1 may debug via direct Broker; **M2 lands Proxy process**. Production default entry follows this chapter; do not remove from delivery scope.  
Shares frame format with Broker: [21-wire-protocol.md](./21-wire-protocol.md).
