# open-message docs

> Language: [中文](../zh/README.md) | **English**

Language picker: [../README.md](../README.md). Repo overview: [../../../README.md](../../../README.md).  
English is the default entry. Chinese peer: [`../zh/`](../zh/README.md).

Docs are split **by directory**:

| Directory | Audience | Contents |
|---|---|---|
| [develop/](./develop/) | Implementers / architects | Architecture and design |
| [test/](./test/) | Testers / gate owners | Test strategy, under-traffic checklist, local topology |
| [usage/](./usage/) | App developers / on-call | User guides, ops runbooks, enterprise notes |

Organization rules: [language hub](../README.md).

---

## develop/ · Development

| Doc | About |
|---|---|
| [Architecture](./develop/architecture.md) | System shape and main paths |
| [Principles](./develop/design/00-principles.md) | Hard constraints |
| [Architecture goals](./develop/design/34-architecture-goals.md) | HA, concurrency, consistency, transparent ops |
| [Component roles](./develop/design/35-component-roles.md) | What each component does |
| [Flows and diagrams](./develop/design/13-flows-and-diagrams.md) | End-to-end flows |
| [Engineering quality](./develop/design/30-engineering-quality.md) | Implementation bar |
| [Dev / test / release norms](./develop/design/42-dev-test-release.md) | How OM, OL, and related libraries change, test, and ship |
| [Production-grade bar](./develop/design/36-production-grade-bar.md) | When “production-ready” is allowed |
| [Design chapter index](./develop/design/README.md) | All design chapters |

Ops **design** (not runbooks): [operations spec](./develop/design/32-operations.md).

---

## test/ · Testing

| Doc | About |
|---|---|
| [Test strategy](./test/31-test-strategy.md) | How layers of testing work |
| [Under-traffic checklist](./test/31-under-traffic-matrix.md) | API / stress / fault / ops cases |
| [Local K8s topology](./test/deploy/local-k8s.md) | Local test cluster (not production-equivalent) |

```bash
OM_SKIP_BUILD=1 DRILL_DURATION=4m OM_MSG_COUNT=4000 ./scripts/k8s-client-api-gate.sh
```

Reports under `tmp/ops-records/`.

---

## usage/ · Usage

### Applications

| Doc | About |
|---|---|
| [User hub](./usage/user/README.md) | Navigation |
| [Getting started](./usage/user/getting-started.md) | Connect, send, receive |
| [Produce](./usage/user/produce.md) / [Consume](./usage/user/consume.md) | Details |
| [Errors and retries](./usage/user/errors-and-retries.md) | Retry / failover |
| [Delivery semantics](./usage/user/delivery-semantics.md) | Honest promises |
| [SDK](./usage/user/sdk-go.md) | Go / Rust |
| [Customer wording spec](./develop/design/33-customer-usage.md) | External doc requirements |

### Operations

| Doc | About |
|---|---|
| [Ops hub](./usage/ops/README.md) | Runbook list |
| [Observability](./usage/ops/observability.md) | Metrics and logs |
| [Install](./usage/ops/runbooks/install-deploy.md) · [Scale out](./usage/ops/runbooks/scale-out.md) | Common ops |

### Enterprise

| Doc | About |
|---|---|
| [Enterprise](./usage/enterprise/README.md) | Collaboration materials |
| [Jifeng docs](./usage/enterprise/jifeng-docs.md) | Jifeng adoption notes |

---

## When editing

1. Put new pages under `develop/` / `test/` / `usage/` and list them here.  
2. Prefer title links over number codes.  
3. Sync the matching path under `docs/zh/`.  
4. Keep process artifacts out of `docs/`.
