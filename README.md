# open-message

[![ci](https://github.com/devotionalist/open-message/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/devotionalist/open-message/actions/workflows/ci.yml?query=branch%3Amaster)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](./LICENSE)

> Language: [中文](./README-zh.md) | **English**

A compute/storage-separated messaging system built for **very large scale, high concurrency, high availability, and high throughput** (Rust · Apache-2.0).

Please 🌟 star the project if you like it.

## Problems It Solves

| Pain | Approach |
|---|---|
| **Traffic doubles, but scaling means moving TBs of history** — messages tied to local disks; rebalance saturates I/O and needs off-peak windows | Message bodies in open-ledger; Brokers hold ownership only. New nodes take new writes immediately; **history stays put** |
| **Node dies at 2 a.m.; on-call must fix by hand** — HA means copy data, edit config, restart | Common Broker / Bookie / Meta faults self-heal: lease expires → take over → Fence → Recover; humans only for DC-scale disasters |
| **Scale / rolling upgrade forces apps to change endpoints** — every ops change becomes cross-team coordination | Apps use one Proxy (`om://host:port`); Drain / Unload are transparent; SDK re-Lookups and retries on `NotOwner` / timeout |
| **Send looked successful, but the message is gone** — ack from memory or a single replica | Receipt only after ≥Qa Bookie **Journal** persistence (K8s default Qa=2); AutoRecovery rebuilds after disk loss |
| **Failover leaves two divergent log versions** — zombie primary keeps writing beside the new one | Lease + epoch + Fence: **at most one Owner**; isolate old primary, Recover one tail, open a new ledger (seconds-long window, no split-brain) |
| **Metadata becomes the cluster ceiling** — one coordinator chokes as partitions grow | Business Meta on shardable Oxia; different keys write in parallel; add shards under pressure |
| **Consumers cannot keep up; adding more does not help** — one subscription, one consumer | Exclusive / Failover / Shared / Key_Shared: Shared or more partitions for throughput; Exclusive / Failover for order |
| **Integration requires reading the full architecture first** — internal concepts block the first produce | App path: [docs/user](./docs/en/usage/user/README.md) + official SDKs; default **at-least-once**, no exactly-once claims |

**Capability claims (see [34](./docs/en/develop/design/34-architecture-goals.md) for the contract)**

| | |
|---|---|
| **Unbounded horizontal scaling** | Add Brokers / Bookies / Meta shards / partitions → more parallelism; **no moving of historical message bodies** |
| **Transparent scale-out/in** | Drain / Unload / rolling: no application code changes; the SDK absorbs `NotOwner` / timeouts |
| **Data consistency** | Receipted writes are durable at Qa; Ownership is linearizable; a single log tail after failover, split-brain forbidden |
| **Data storage** | Message bodies in open-ledger; business Meta in Oxia; LedgerMeta/AR managed by OL itself |
| **Self-recovery from failure** | Single-node failures self-heal at L0–L2; day-to-day operation does not depend on manually moving data |

| Layer | Authoritative location |
|---|---|
| Message bodies | [open-ledger](https://github.com/devotionalist/open-ledger) Bookies (Journal + ledger) |
| Business metadata | Oxia `/om/` (Ownership · LedgerIndex · Cursor · policies) |
| LedgerMeta / AR | open-ledger Metadata `/open-ledger/` (isolated from the OM prefix) |
| Produce entry point | Proxy (`om://host:port`); Brokers are transparent to applications |

**At-least-once** by default; exactly-once across failover is covered in [23](./docs/en/develop/design/23-producer-idempotency.md). **No unbenchmarked QPS claims.**

---

## Core Capabilities

### 1. Unbounded horizontal scaling

Concurrency scales approximately linearly with resources: adding nodes raises parallelism. **Moving historical message bodies is forbidden as a required step of scaling.**

- **Broker**: multiple bundles / multiple Owners; Unload moves traffic to new nodes
- **Bookie**: registration immediately serves **new** ledgers / fragments; CLOSED history is left untouched by default
- **Meta**: add shards to raise parallelism for CAS on different keys
- **Consumption**: Shared / Key_Shared / more partitions raise consume parallelism
- **Hotspots**: split partitions · split bundles · spread keys — **not** moving data
- **Semi-automatic load balancing**: least-loaded ownership selection + density alerts / semi-automatic Unload (LoadManager)
- **Limits (honest)**: write concurrency per bundle has an upper bound; writes to a single Meta key do not scale with machine count; global ordering across partitions ≠ unbounded parallelism

### 2. Transparent scale-out/in

"Transparent" means the default application path needs **no manual intervention and no code changes**; it does not mean zero error frames. Planned changes are absorbed by the Proxy and the SDK.

| Layer | Scale out | Scale in |
|---|---|---|
| **Broker** | Register → Unload migrates bundles → new Owner takes traffic | Drain → Unload clears owned bundles → `scale-in-check` → take down |
| **Bookie** | Register; new ledgers/fragments land on the new node | Remove from candidates + AutoRecovery; does not rely on moving CLOSED data |
| **Meta (Oxia)** | Add shards / replicas | ErrRetry allowed within the window; pretending failover completed is forbidden |
| **Proxy** | Add replicas + entry LB; **same service URL** | Remove replicas; unacknowledged Sends recover via retry |
| **Console** | Add replicas | Update `OM_CONSOLE_BROKER_ADMIN`, then roll |

- Clients handle `NotOwner` / `Timeout` / disconnects with **Lookup → switch backend → bounded backoff retry** (Go / Rust SDK)
- A single entry point via the Proxy; Broker addresses are transparent to applications
- Runbooks: [Scale out](./docs/en/usage/ops/runbooks/scale-out.md) · [Scale in](./docs/en/usage/ops/runbooks/scale-in.md) · [Drain/Unload](./docs/en/usage/ops/runbooks/broker-drain-unload.md)

### 3. Data consistency

"Strong" is defined per object; slogan-style global linearizability is forbidden.

| Object | Contract |
|---|---|
| **Receipted Produce** | Durable at Qa; tolerates losing Qa−1 disks without losing acknowledged writes |
| **Ownership** | Lease + Meta CAS + epoch; **at most one primary** |
| **Ledger tail** | Fence → Recover → a single global `lastEntryId`; split-brain logs forbidden |
| **Message order under one Owner** | Total order from a single writer |
| **Cursor** | Persistent position; duplicate delivery allowed within the crash window |
| **Lookup cache** | Brief staleness allowed, corrected by NotOwner |

Hard prohibitions: reporting a successful write before Recover completes; two Owners appending simultaneously; claiming exactly-once beyond the delivered milestone.

### 4. Data storage

Semantics align with BookKeeper; the implementation lives in [open-ledger](https://github.com/devotionalist/open-ledger). Details: [01](./docs/en/develop/design/01-ledger.md) · [17](./docs/en/develop/design/17-storage-vs-bookkeeper.md) · [19](./docs/en/develop/design/19-open-ledger-integration.md).

- **Append-only Ledger**: CLOSED is immutable; `MessageID=(ledgerId,entryId)` is unique for its lifetime
- **ManagedLedger**: the Broker only maintains the topic → ledger id chain; per-ledger Meta / ensemble / fragment are managed by OL
- **E / Qw / Qa**: write to Qw in parallel, wait for Qa; a Receipt requires ≥Qa Bookies with **Journal fsync** (the Broker has **no** message WAL)
- **LAC**: only `entryId ≤ LAC` is readable
- **Ensemble change**: a single disk failure on the write path can switch to a new fragment; writes already confirmed at Qa are not lost
- **Policies**: `persistence{E,Qw,Qa}`, retention / backlog; durability changes affect only **new** ledgers
- **Offload (M3)**: only CLOSED ledgers are offloaded to object storage; direct writes from the hot path are forbidden; location lives only in OL ([24](./docs/en/develop/design/24-offload.md))

### 5. Self-recovery from node failures

Common failures stop at **L0–L2 self-healing** ([00 §2](./docs/en/develop/design/00-principles.md)); depending on manual data moves for day-to-day operation is a design failure.

| Failure | Self-healing path | What users see |
|---|---|---|
| **Broker Owner crash** | Lease expires → another node Acquires → Fence → Recover → new ledger | The bundle is briefly unwritable, then service resumes automatically |
| **Planned shutdown** | Drain → Unload CAS → another node Acquires | Near-transparent SDK retries |
| **Single Bookie down (Qa still met)** | Writes continue; AutoRecovery rebuilds replicas; new writes can use new disks | Receipted writes are not lost |
| **Single bookie failure on the write path** | Switch ensemble / fragment and retry unconfirmed entries | Unconfirmed writes can be retried |
| **Meta shard failover** | ErrRetry / quorum recovery; pretending failover completed is forbidden | Continues once Lookup / lease recovers |
| **Zombie old primary** | epoch / Fence rejects stale writes | Prevents split-brain divergence |

Drills: `faultdrill`, local K8s fault drill ([32](./docs/en/develop/design/32-operations.md)).

### Messaging and subscriptions

- Topic / queue semantics; subscriptions: **Exclusive · Failover · Shared · Key_Shared** (by milestone)
- Official SDKs: **Go** / **Rust** (Produce · Consume · Ack; the default retryable error set is aligned)
- Multi-tenancy and quotas: tenant / namespace; Admin HTTP + Console; stats / metrics

---

## Components

| Binary | Role |
|---|---|
| `broker` | Oxia Meta + OM protocol + Admin + open-ledger Client |
| `proxy` | Produce entry point; multi-Broker bootstrap |
| `om-console` | Operations console (topology + Admin BFF; [25 §6](./docs/en/develop/design/25-admin-api.md)) |
| `faultdrill` | Admin Drain drill |
| `omexample` / `omstress` | Acceptance example / stress test |

---

## Quick Start

```bash
./scripts/local-example.sh   # memory Meta: Broker + Proxy + Produce→Consume→Ack
```

The expected output contains `customer-acceptance: PASS`.

Manual three-terminal setup (Broker `:6651`, Proxy `:6650`):

```bash
METADATA_BACKEND=memory LISTEN_ADDR=127.0.0.1:6651 ADVERTISE_ADDR=127.0.0.1:6651 \
  RUST_LOG=info cargo run -p broker
LISTEN_ADDR=0.0.0.0:6650 DEFAULT_BROKER=127.0.0.1:6651 cargo run -p proxy
OM_SERVICE_URL=127.0.0.1:6650 cargo run -p omexample
```

---

## Build and Run

Requires a sibling checkout of [open-ledger-client-rust](https://github.com/devotionalist/open-ledger-client-rust).

```bash
cargo build --release
cargo test
```

| Variable | Default / description |
|---|---|
| `METADATA_BACKEND` | `oxia` (`memory` for local examples) |
| `OXIA_ADDR` / `OXIA_PREFIX` | Oxia; prefix defaults to `/om/` |
| `BOOKIE_ADDRS` / `OL_OXIA_PREFIX` | Remote OL (required; there is no in-memory backend) |
| `OM_CURSOR_FLUSH_MS` / `OM_CURSOR_FLUSH_MAX` / `OM_CURSOR_FLUSH_CONCURRENCY` | Cursor Meta coalescing: interval ms (50) / backlog threshold (256) / concurrent CAS across subscriptions (16) |
| `OM_SEND_PIPELINE` / `OM_PRODUCE_WORKERS` / `OM_PRODUCE_QUEUE` / `OM_PRODUCE_CONN_BUDGET` | Produce path: per-conn in-flight (64) / Tokio produce pool (default `pipeline×conn_budget`) / queue (`workers×2`) / sizing budget (16) |
| `OM_BATCH_LINGER_MS` / `OM_BATCH_MAX_MESSAGES` / `OM_BATCH_MAX_BYTES` | Client `BatchSend` coalesce (omstress): linger / max msgs / max bytes; Broker packs N msgs into one ledger entry |
| `OPENLEDGER_QW_TAIL` | Async Qw-tail semaphore permits after Qa return (K8s: `512`; default `max(128,4×CPU)`). `OPENLEDGER_PIPE_WORKERS` / `OPENLEDGER_RPC_WORKERS` sync-bridge OS pools default/cap **`2×CPU`**; produce uses Tokio `append_entry_async`. Broker/proxy Tokio: workers=`1×CPU`, `max_blocking_threads`=`2×CPU` |
| `OL_E` / `OL_QW` / `OL_QA` | ManagedLedger quorum (K8s default 3/2/2) |
| `LISTEN_ADDR` / `ADMIN_ADDR` / `AUTH_TOKEN` | Broker listen addresses and Admin |

Local K8s:

```bash
./scripts/k8s-up.sh
./scripts/k8s-customer-accept.sh
./scripts/k8s-stress.sh
./scripts/k8s-fault-drill.sh
```

---

## Official Clients

| Language | Repository |
|---|---|
| Go | [open-message-client-go](https://github.com/devotionalist/open-message-client-go) |
| Rust | [open-message-client-rust](https://github.com/devotionalist/open-message-client-rust) |

`ServiceURL`: in production use the absolute Proxy address, e.g. `om://proxy.example:6650` (the scheme is stripped on dial → TCP `proxy.example:6650`).  
One-shot acceptance: `./scripts/sdk-accept-all.sh` ([docs/en/usage/user/sdk-go.md](./docs/en/usage/user/sdk-go.md)).

---

## Documentation

| | |
|---|---|
| Docs hub (English default) | [docs/en/README.md](./docs/en/README.md) · [language picker](./docs/README.md) |
| Chinese | [docs/zh/README.md](./docs/zh/README.md) |
| Architecture goals / hard constraints | [34](./docs/en/develop/design/34-architecture-goals.md) · [00](./docs/en/develop/design/00-principles.md) |
| Runnable examples | [examples/README.md](./examples/README.md) |

---

## Enterprises using open-message

| Enterprise | Notes |
|---|---|
| [Jifeng Docs](./docs/en/usage/enterprise/jifeng-docs.md) | Demo account and offline downloads |

---

## License

Apache License 2.0 — see [LICENSE](./LICENSE).
