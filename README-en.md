# open-message

[![ci](https://github.com/devotionalist/open-message/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/devotionalist/open-message/actions/workflows/ci.yml?query=branch%3Amaster)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](./LICENSE)

> Language: **[中文](./README.md)** | English

A compute/storage-separated messaging system built for **very large scale, high concurrency, high availability, and high throughput** (Rust · Apache-2.0).

## Problems It Solves

### 1. Traffic doubles, but adding machines means moving terabytes of history first

When messages and compute are tied to the same machine's local disk, scaling out means rebalancing old partitions onto new nodes: the more data you have, the longer the move takes, I/O is saturated, and you can only do it during off-peak hours.

open-message keeps message bodies in a separate storage layer (open-ledger Bookies). Brokers do not store messages; they only hold topic ownership. When you scale out, a new node registers and starts taking new writes right away, while historical messages stay exactly where they are.

### 2. A node dies at 2 a.m. and the on-call engineer has to fix it by hand

When "high availability" means someone has to log in after the primary dies to copy data, edit configs, and restart, every incident becomes a manual intervention.

In open-message, common failures (Broker crash, a single Bookie disk failure, Meta shard failover) converge automatically: lease expires → a new node takes over → Fence → Recover → service resumes. Human intervention is needed only for data-center-level disasters or metadata corruption.

### 3. Scaling or rolling upgrades force every application team to change their config

When you announce "we are taking 3 Brokers down tonight, please update your connection addresses," every operational change turns into a cross-team coordination effort.

Applications connect to open-message through a single Proxy address (`om://host:port`). Broker scaling, Drain, and Unload are transparent to applications; the SDK automatically re-Lookups and retries on `NotOwner` or timeout, so operational changes require no application code changes.

### 4. The send was reported as successful, but the message is gone

When the writer returns success from memory, or acks after only a single replica hits disk, data vanishes the moment a machine dies.

open-message returns a Receipt only after at least Qa Bookies have persisted to Journal (K8s default Qa=2, so losing 1 Bookie does not lose acknowledged messages); after a disk fails, AutoRecovery rebuilds the replica automatically.

### 5. After a failover, the log has two divergent versions

When the old primary comes back as a zombie after a network partition and keeps accepting writes while the new primary is also writing, the two logs diverge after recovery and the ordering no longer lines up.

open-message uses lease + epoch + Fence to guarantee that at most one Owner can write at any moment: on failover it first isolates the old primary, Recovers a single authoritative log tail, then opens a new ledger to continue writing. A failover window does exist (seconds to tens of seconds), but split-brain divergence cannot happen.

### 6. The metadata layer becomes the ceiling of the entire cluster

When metadata for every topic is pinned to a single coordination service, things stall once the partition count grows, and adding more compute nodes does not help.

open-message keeps business metadata in a shardable KV store (Oxia), where writes to different keys proceed in parallel; when Meta is under pressure, add shards.

### 7. Consumption cannot keep up with production, and adding consumers does not help

When a subscription can only be consumed by a single consumer, all you can do is watch the backlog grow.

open-message provides four subscription modes: Exclusive / Failover / Shared / Key_Shared. Use Shared (parallel multi-consumer) or add partitions for throughput; use Exclusive / Failover for ordering; Key_Shared gives both per-key ordering and parallelism.

### 8. Integrating with a messaging system requires reading its architecture docs first

When the getting-started guide is full of internal concepts, application teams have to understand coordination, elections, and replication before they can send their first message.

With open-message, application developers only need [docs/user](./docs/en/user/README.md) and the official SDK to produce and consume. The delivery semantics are stated honestly: at-least-once by default, no exactly-once claims.

**Capability claims (see [34](./docs/en/design/34-architecture-goals.md) for the contract)**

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

**At-least-once** by default; exactly-once across failover is covered in [23](./docs/en/design/23-producer-idempotency.md). **No unbenchmarked QPS claims.**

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
- Runbooks: [Scale out](./docs/en/ops/runbooks/scale-out.md) · [Scale in](./docs/en/ops/runbooks/scale-in.md) · [Drain/Unload](./docs/en/ops/runbooks/broker-drain-unload.md)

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

Semantics align with BookKeeper; the implementation lives in [open-ledger](https://github.com/devotionalist/open-ledger). Details: [01](./docs/en/design/01-ledger.md) · [17](./docs/en/design/17-storage-vs-bookkeeper.md) · [19](./docs/en/design/19-open-ledger-integration.md).

- **Append-only Ledger**: CLOSED is immutable; `MessageID=(ledgerId,entryId)` is unique for its lifetime
- **ManagedLedger**: the Broker only maintains the topic → ledger id chain; per-ledger Meta / ensemble / fragment are managed by OL
- **E / Qw / Qa**: write to Qw in parallel, wait for Qa; a Receipt requires ≥Qa Bookies with **Journal fsync** (the Broker has **no** message WAL)
- **LAC**: only `entryId ≤ LAC` is readable
- **Ensemble change**: a single disk failure on the write path can switch to a new fragment; writes already confirmed at Qa are not lost
- **Policies**: `persistence{E,Qw,Qa}`, retention / backlog; durability changes affect only **new** ledgers
- **Offload (M3)**: only CLOSED ledgers are offloaded to object storage; direct writes from the hot path are forbidden; location lives only in OL ([24](./docs/en/design/24-offload.md))

### 5. Self-recovery from node failures

Common failures stop at **L0–L2 self-healing** ([00 §2](./docs/en/design/00-principles.md)); depending on manual data moves for day-to-day operation is a design failure.

| Failure | Self-healing path | What users see |
|---|---|---|
| **Broker Owner crash** | Lease expires → another node Acquires → Fence → Recover → new ledger | The bundle is briefly unwritable, then service resumes automatically |
| **Planned shutdown** | Drain → Unload CAS → another node Acquires | Near-transparent SDK retries |
| **Single Bookie down (Qa still met)** | Writes continue; AutoRecovery rebuilds replicas; new writes can use new disks | Receipted writes are not lost |
| **Single bookie failure on the write path** | Switch ensemble / fragment and retry unconfirmed entries | Unconfirmed writes can be retried |
| **Meta shard failover** | ErrRetry / quorum recovery; pretending failover completed is forbidden | Continues once Lookup / lease recovers |
| **Zombie old primary** | epoch / Fence rejects stale writes | Prevents split-brain divergence |

Drills: `faultdrill`, local K8s fault drill ([32](./docs/en/design/32-operations.md)).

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
| `om-console` | Operations console (topology + Admin BFF; [25 §6](./docs/en/design/25-admin-api.md)) |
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
One-shot acceptance: `./scripts/sdk-accept-all.sh` ([docs/user/sdk-go.md](./docs/en/user/sdk-go.md)).

---

## Documentation

| | |
|---|---|
| Authoritative (Chinese) | [docs/README.md](./docs/README.md) |
| English mirror | [docs/en/README.md](./docs/en/README.md) (the Chinese docs are authoritative for design invariants) |
| Architecture goals / hard constraints | [34](./docs/en/design/34-architecture-goals.md) · [00](./docs/en/design/00-principles.md) |
| Runnable examples | [examples/README.md](./examples/README.md) (Chinese) |

---

## License

Apache License 2.0 — see [LICENSE](./LICENSE).
