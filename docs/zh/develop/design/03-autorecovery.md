# Bookie 复制与 AutoRecovery

> Language: **中文** | [English](../../../en/develop/design/03-autorecovery.md)

主文档：architecture §14。通则：[00-principles.md](./00-principles.md)。  
**已定**：AutoRecovery **由 open-ledger 实现与运维**，open-message Broker **不实现 Auditor/Worker**。详见 [19-open-ledger-integration.md](./19-open-ledger-integration.md) 与 open-ledger `docs/design.md` §9。

## 1. 为何合理

写入路径的 Qw/Qa 只保证「写入当时」的副本数。Bookie 随后宕机会使实际副本 &lt; Qw。没有补副本，二次故障可能丢已确认数据。故 AR 是耐久闭环。

与扩容区别：扩容默认不搬历史；AR 按需复制缺失 entry。

## 2. 权责（对齐 Pulsar/BK）

| 角色 | 归属 |
|---|---|
| Auditor / RecoveryQueue / ReplicationWorker | **open-ledger**（sidecar 或等价进程） |
| LedgerMeta / bookie registry / underreplicated | **open-ledger Metadata** |
| Broker / open-message Metadata | **不**实现 AR，不写上述 key |

## 3. Broker 对 AR 副作用的契约（已定）

OL 可对 **OPEN** 尾段在 grace 后 **fence** 再补副本（见 OL design §9）。Broker 仍是 Owner 时可能突然收到 `ErrFenced` / 见 `IN_RECOVERY`。

**ManagedLedger 规范（同 Owner，不换 Ownership）**：

```text
on Append/Close → ErrFenced 或 Meta.state ∈ {IN_RECOVERY, CLOSED}:
  1. 停止向该 openLedgerId 赋新 entryId
  2. Client.Recover(openLedgerId)     // 或已 CLOSED 则取 lastEntryId
  3. L_new = 已预先 Create 的后继；若无则此刻 Create（仍须在挂链前完成）
  4. Cas LedgerIndex 挂 L_new，立即在新本 Produce  // 失败 → MarkOrphan
  5. 旧本排空后 Close/Recover；后台预创建再下一本
```

禁止：忽略 Fenced 继续盲重试同一 OPEN 本；禁止未 Recover 钉尾就开写新本。  
Client 侧：对进行中的 Send 返回可重试错误；依赖 [23](./23-producer-idempotency.md) 阶段承诺。

## 4. Broker 侧其它只需知道

1. Produce/Recover 走 open-ledger Client；under-replicated 由存储侧修。  
2. 演练 O9 验证的是 **open-ledger AR**。Worker 按本机已有 entry 续传；`E=1` 仅当回归 bookie 本机已有数据时由 inplace 收尾。Oxia session 死亡后重建客户端；空 registry 不当成「全部 bookie 宕」；失败任务指数退避。细节见 open-ledger `docs/design.md` §9–10。  
3. 实现计划 F3.1 = **集成验证**，本仓不重写 Auditor。

## 5. 扩容边界

加 Bookie → open-ledger 注册；新 ledger/fragment 可用新节点。历史 CLOSED 默认不搬。

## 6. 验收（集成）

1. 掉 1 个 Bookie（Qw≥2）：已确认可读；AR → underreplicated=0。  
2. AR fence OPEN 本时：Owner **自动同主滚本**，topic 恢复可写；无双写。  
3. Broker 进程内无 AR 调度线程；OM Meta 无 `led/` / underreplicated 键。

## 7. E=1 丢失策略（默认开启）

`OM_E1_LOSS_POLICY` 默认开启：唯一副本不可用时仍可在其它 bookie 上继续服务。`E > 1` 不变。open-ledger `--e1-skip-underreplicated` 同样默认开启。设 `OM_E1_LOSS_POLICY=false` 可恢复原来的 load/reset 路径。

`E=1` 时：

1. Produce 在仍可写的 bookie 上滚新 ledger。旧本 Recover 推迟，不重置整条链。
2. 落在故障 bookie 上的预创建后继会 MarkOrphan 并重建。
3. 副本不在时 Consume 等待。原 bookie 带着盘回来后 Recover/Close，旧数据仍可读。
4. `OM_E1_LOST_AFTER_SECS`（默认 `0` = 永不）超时后将该 ledger 标为丢失，Consume 跳过。

`OM_E1_LOSS_POLICY=false` 时，仍走原来的 load/reset 与 recover-before-close。  
