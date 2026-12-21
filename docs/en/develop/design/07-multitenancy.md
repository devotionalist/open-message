# Multitenancy / quota / isolation detail chapter

> Language: [中文](../develop/design/07-multitenancy.md) | **English**

Parent doc: §18. Principles: [00-principles.md](./00-principles.md).

## 1. Why this is sound

- Policies at Namespace → avoid config explosion per topic.  
- Quotas enforced at Broker → noisy neighbors cannot kill shared Meta/Bookie.  
- Isolation groups → strong tenants can monopolize compute/storage pools while still enjoying ledger-model scale-out benefits.

## 2. Model

```text
Tenant
  policies: adminRoles, allowedClusters, resourceQuota?
  Namespace
    policies: retention, backlogQuota, persistence(E,Qw,Qa),
              publishRate, dispatchRate, ttl,
              auth(produce/consume roles),
              brokerIsolationGroup?, bookieAffinityGroup?
    Bundle* → Topics / Partitions
```

Policy resolution: topic-unset fields → inherit Namespace → cluster default.

## 3. Quotas and behavior

| Policy | Metric | Over quota |
|---|---|---|
| backlog quota (size/time) | subscription backlog (produce adds bytes; the first Ack of that physical entry subtracts them; later Acks do not double-subtract). Broker memory keeps a namespace byte counter plus a per-`(topic, ledger)` entry-size vector so the first Ack can subtract once; a cumulative Ack releases by ledger and does not keep a global per-message HashMap | hold / exception / drop oldest backlog (careful) |
| publish rate | msg/s, byte/s | reject Send or delay |
| dispatch rate | dispatch rate | slow Dispatcher |
| retention | retain after confirm | trim ledger when due |
| ttl | lifetime of unconfirmed messages (`ttlMs`) | expired messages may be force-confirmed (Dispatcher skips delivery and Acks; trim scan advances the durable mark) |
| persistence | E/Qw/Qa for new ledgers | takes effect at create |

**Self-heal**: over-quota must not stall Meta; rejection happens on Broker data plane, with metrics.

## 4. Isolation

| Type | Mechanism | Failure domain |
|---|---|---|
| Broker group | Acquire only allows brokers in group | compute neighbor interference |
| Bookie affinity | new ensemble selected only within group | storage neighbor interference |

Scale-out: add broker/bookie inside the group; **do not move historical ledgers across groups** (group scale-out also uses new ledgers).

### 4.1 Scale-in / capacity guardrails (decided)

Config keys (Namespace or cluster default; implementation names may vary, **semantics required**):

| Key | Meaning | Default (design) |
|---|---|---|
| `min_brokers_in_isolation_group` | minimum Brokers allowed to serve in group | `2` (single-group demo may set `1`, **must not** label production HA) |
| `min_bookies_in_isolation_group` | minimum Bookies selectable for ensemble in group | `max(Qa, 2)` |
| `writableHighwater` | largest writable Bookie count seen for this cluster (Meta `meta/bookie-create`) | rises with the Create pool; planned scale-in lowers it via Admin |
| `MIN_BOOKIE_CREATE_RATIO_PCT` | percent of high-water required as writable count before Create | `80` (`0` disables the ratio; E/Qa/min_bookies still apply) |

**Enforcement**:

1. Before Admin/LoadManager **scale-in** or node removal: if surviving &lt; min after op → **reject** and alert.  
2. Acquire: when group lacks enough Ready Brokers, must not place owner outside group (unless explicit `failover-to-default`, default off).  
3. New ledger: writable candidates must be ≥ `max(E, Qa, min_bookies, namespace minBookies, ceil(writableHighwater × ratio))`, else `Unavailable`. Do not silently use out-of-group disks (default).  
4. When Create is refused: **do not** place new ensembles on the survivors. The current OPEN ledger keeps writing while Qa still holds; size/time roll is skipped. Fenced / load that must Create fails and clients retry.  
5. High-water only rises automatically, so a Broker restart after failure does not treat the remaining writable count as the full cluster. After planned Bookie scale-in, `PUT /admin/v1/bookies/create-highwater`.  
6. Namespace `MinBookies` is written by Admin `PUT .../namespaces/{tenant}/{ns}` (or `/policies`) into Meta and into the quota policy cache of the Broker that handled the request. Create / pre-create / roll read that local cache; Unload is not required. Other Brokers refill the cache from Meta at start and on each trim scan (default trim period about 10s). Unset or `MinBookies≤0` (including a cache miss) does not raise the floor; Create still uses E / cluster `MIN_BOOKIES` / ratio. Cluster `MIN_BOOKIES` remains process-start config.

**Why sound**: Create gated only on `writable ≥ E` still spreads new ledgers onto 4 survivors after 2 of 6 bookies die, stacking writes and AR copies until the cluster collapses. The ratio floor stops new ledgers when too many bookies are gone and leaves capacity for OPEN ledgers that still meet Qa plus repair. Rejected alternative: immediately move all cluster writes onto remaining nodes. Cost: during a multi-bookie outage, new topic load / roll after AR fence may be temporarily unwritable. Acceptance: high-water 6 at 80% still Creates with 5 writable and returns `Unavailable` with 4; produce continues on the old ledger while Qa holds.

Aligned with [32](./32-operations.md) scale-in guardrails and ops `scale-in` runbook.

## 5. Failure and self-healing

| Failure | Self-heal |
|---|---|
| Tenant fills backlog | reject write / drive down per policy; alert; do not crush other tenants (needs isolation or rate limit) |
| All brokers in isolation group down | if failover-to-default allowed, degrade (**default no**, avoid puncture); else that NS read-only/unavailable until group recovers |
| Policy Meta unreadable | Broker uses last cached policy + conservative default rate limit; forbid “unlimited pass-through” |

## 6. Scale-out

- More tenants: Namespace/Bundle metadata via Meta shards.  
- Single-tenant traffic up: add partitions + bundles + nodes in group.  
- ResourceGroup (optional, M3): aggregate quota ledger across namespaces.

## 7. Invariants

1. Auth failure must not Produce/Consume.  
2. Nodes outside isolation group must not become that NS bundle owner (Acquire check).  
3. Quota rejection must not break durability of already-confirmed messages.  

## 8. Phases

- M1: tenant/ns strings + default persistence/retention structures.  
- M2: backlog + rate + basic auth.  
- M3: isolation groups + resource group.
