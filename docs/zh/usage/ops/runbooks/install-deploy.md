# Runbook：安装与首次部署

> Language: **中文** | [English](../../../en/usage/ops/runbooks/install-deploy.md)

规格：[32-operations.md](../../../develop/design/32-operations.md) §2–§3。

## 1. 症状与指标

新环境；或大版本重装。
## 2. 影响面

全站不可用直至冒烟通过。

## 3. 立即隔离

- 未完成冒烟前勿切生产流量。  
- 禁止跳过 Meta/Bookie Ready。

## 4. 步骤

前置：已有 Kubernetes（本机 Colima k3s 即可），`kubectl` 能连上集群；Oxia / Bookie 需要 `local-path` 或默认 StorageClass。应用只拨 Proxy，不得直连 Broker。

### 4.1 从 Docker Hub 一键安装

镜像（linux/amd64，**cargo `--release`**，不是 `target/debug` 测试构建）：

| 组件 | 镜像 |
|---|---|
| Broker / Proxy / omctl / 验收工具 | `jinopen/open-message:latest`（兼 `:<git-sha>`） |
| Bookie | `jinopen/openledgerd:latest` |
| AutoRecovery | `jinopen/openledger-autorecovery:latest` |
| Meta | `oxia/oxia:latest` |

```bash
./scripts/k8s-install.sh
```

脚本会：

1. `kubectl apply -k` Hub overlay（`deploy/hub`）  
2. 按 32 §3.1 等待 Oxia coordinator 与 3 个 data server → Bookie → Broker → Proxy Ready  
3. 用 Hub 镜像跑 `omexample`，经 Proxy 做 Produce → Consume → Ack  

可覆盖：

| 变量 | 默认 |
|---|---|
| `OM_HUB_USER` | `jinopen` |
| `OM_IMAGE_TAG` / `OL_IMAGE_TAG` | `latest` |
| `OM_SKIP_SMOKE=1` | 跳过冒烟 |

发布本机镜像到 Hub：

```bash
./scripts/k8s-publish-images.sh
```

本机改代码后的开发回路仍用 `./scripts/k8s-up.sh`（本地 tag `*:local`，`imagePullPolicy: Never`）。

### 4.2 手工顺序（对照）

1. 按 32 §2 安装检查单备齐镜像、盘、前缀、密钥。  
2. 按 32 §3.1 顺序拉起 Meta → openledgerd → Broker → Proxy。  
3. 确认各组件 Ready。  
4. 冒烟：Lookup → Produce → Consume → Ack。  
5. 确认基础指标可见（见 [observability.md](../observability.md)）。

集群入口：

```bash
kubectl -n open-message port-forward svc/proxy 6650:6650
# SDK ServiceURL = om://127.0.0.1:6650
```

## 5. 验证

- 端到端收发成功；脚本输出含 `customer-acceptance: PASS`。  
- `kubectl -n open-message get pods`：`oxia-coordinator`、`oxia-0/1/2`、bookie / broker / proxy 均为 Ready。  
- `index_ledger_missing_ol`（若有）为 0。

## 6. 事后

- 记录版本与拓扑到本地运维台账或 `tmp/ops-records/`（不进 docs）。
