# open-message

[![ci](https://github.com/devotionalist/open-message/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/devotionalist/open-message/actions/workflows/ci.yml?query=branch%3Amaster)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](./LICENSE)

> Language: [中文](./README-zh.md) | **English**

A compute/storage-separated messaging system (Rust · Apache-2.0). Compute has two tiers: Proxy for entry and routing, Broker for topic ownership and produce/consume dispatch. Message bodies live on [open-ledger](https://github.com/devotionalist/open-ledger); business metadata lives on Oxia.

Applications connect only to **Proxy**. Delivery is **at-least-once** by default.

---

## Architecture

```text
App / SDK  →  Proxy pool (many instances serve together)  →  Broker  →  Oxia (Ownership / Index / Cursor)
                                                         ↘  open-ledger Bookie (Journal + Ledger)
```

| Layer | Role |
|---|---|
| Proxy | Apps configure one service address; many Proxy instances serve at once; logical-topic routing; no message state |
| Broker | Topic owner; produce/consume dispatch; does not persist message bodies |
| Oxia `/om/` | Leases, ledger chain, consume cursors, policies |
| Bookie | Replicated append-only ledgers; LedgerMeta and replica repair owned by OL |
| SDK | Go / Rust; Lookup, retry, Ack |

Proxy and Broker are stateless: scale-out and failover move ownership only, without moving historical message bodies.

---

## Features

- **Produce / consume**: a send succeeds only after SendReceipt; consume uses Ack / Nack / Flow backpressure
- **Subscriptions**: Exclusive · Failover · Shared · Key_Shared; independent cursors per subscription
- **Partitions and routing**: a logical topic maps to physical partitions; key hash or round-robin. Operators can add partitions online; applications still use the logical topic name
- **Multi-tenancy**: tenant / namespace; quotas and retention
- **Delivery**: at-least-once; duplicates are allowed in the crash window. Idempotency is milestone-based; exactly-once is not the default claim
- **Auth**: token

Official clients: [Go](https://github.com/devotionalist/open-message-client-go) · [Rust](https://github.com/devotionalist/open-message-client-rust)

User docs: [docs/en/usage/user/](./docs/en/usage/user/)

---

## Operations

- **Install**: one-shot Hub images (Oxia HA + Bookie + Broker + Proxy)
- **Online scale-out**: Proxy, Broker, Bookie, and Oxia can all add nodes, and a topic can add partitions online, without stopping service or moving historical message bodies. Brokers take traffic via Unload; Bookies serve new ledgers after registration; Oxia adds shards; many Proxy instances serve together while apps keep that one address; Proxy fans out to new partitions automatically. Partition count only increases. SDK retries cover the change window
- **Failure recovery**: a single Proxy crash is absorbed by remaining replicas, SDK reconnect, and the instance restart; after a Broker Owner crash the lease expires and another Broker takes the bundle: it blocks the old owner from writing, recovers the ledger tail, then serves again; a single Bookie loss keeps writing while Qa still holds, and AutoRecovery rebuilds replicas. Brief retries are expected in the window
- **Planned changes**: rolling restarts and Drain are absorbed by SDK retries; applications do not change code
- **Observability**: Prometheus `/metrics`, Grafana dashboards, `omctl` stats
- **Entry**: Admin / `omctl` are for operators; applications still dial Proxy only

Runbooks: [install](./docs/en/usage/ops/runbooks/install-deploy.md) · [scale out](./docs/en/usage/ops/runbooks/scale-out.md) · [scale in](./docs/en/usage/ops/runbooks/scale-in.md) · [observability](./docs/en/usage/ops/observability.md) · [ops hub](./docs/en/usage/ops/)

---

## Quick start

Prerequisites: a Kubernetes cluster (`kubectl` can reach it) and `local-path` or a default StorageClass. Local Colima k3s is enough.

```bash
./scripts/k8s-install.sh
```

The script brings up Oxia HA, Bookie, Broker, and Proxy from Hub images, then runs a produce/consume check through Proxy. `ServiceURL` must be the Proxy, for example `om://proxy.example:6650`.

```bash
kubectl -n open-message port-forward svc/proxy 6650:6650
# SDK ServiceURL = om://127.0.0.1:6650
```

Full steps: [install runbook](./docs/en/usage/ops/runbooks/install-deploy.md).

---

## Documentation

| | |
|---|---|
| Usage | [User](./docs/en/usage/user/) · [Ops](./docs/en/usage/ops/) |
| Architecture | [Overview](./docs/en/develop/architecture.md) · [Goals](./docs/en/develop/design/34-architecture-goals.md) |
| All docs | [English](./docs/en/README.md) · [中文](./docs/zh/README.md) |

## Enterprises using open-message

| Enterprise | Notes |
|---|---|
| [Jifeng Docs](./docs/en/usage/enterprise/jifeng-docs.md) | Demo account and offline downloads |

## License

Apache License 2.0 — [LICENSE](./LICENSE)
