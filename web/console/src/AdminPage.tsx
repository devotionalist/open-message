import { useCallback, useEffect, useState, type ReactNode } from "react";
import {
  alert as alertKeys,
  brokerNode,
  capability,
  HEALTH_OK,
  paths,
  stats as statsKeys,
} from "./adminKeys";
import {
  adminFetch,
  adminJson,
  adminText,
  fetchCapabilities,
  fetchTopology,
  type Capabilities,
} from "./api";

type DangerConfirm = {
  title: string;
  detail: string;
};

type RunOpts = {
  label: string;
  path: string;
  init?: RequestInit;
  /** When set, show a confirm dialog before calling Admin. */
  danger?: DangerConfirm;
};

type Tone = "safe" | "write" | "danger";

type NavId =
  | "observe"
  | "tenant"
  | "namespace"
  | "bundle"
  | "topic"
  | "ledger"
  | "node";

const NAV: {
  id: NavId;
  label: string;
  hint: string;
  tone: Tone;
}[] = [
  { id: "observe", label: "观测", hint: "本机健康 / 计数 / 告警", tone: "safe" },
  { id: "tenant", label: "租户", hint: "TenantStore", tone: "write" },
  { id: "namespace", label: "Namespace", hint: "策略 / 配额", tone: "write" },
  { id: "bundle", label: "Bundle", hint: "Load / Unload", tone: "danger" },
  { id: "topic", label: "Topic", hint: "CRUD / Stats", tone: "write" },
  { id: "ledger", label: "Ledger", hint: "Orphan / Delete", tone: "danger" },
  { id: "node", label: "节点", hint: "Drain / Scale-in", tone: "danger" },
];

function toneBadge(tone: Tone): ReactNode {
  switch (tone) {
    case "safe":
      return <span className="badge ok">只读</span>;
    case "danger":
      return <span className="badge bad">危险</span>;
    case "write":
      return <span className="badge warn">变更</span>;
  }
}

function OpsSection({
  title,
  blurb,
  tone,
  children,
}: {
  title: string;
  blurb: string;
  tone: Tone;
  children: ReactNode;
}) {
  return (
    <section className={`ops-section tone-${tone}`}>
      <header className="ops-section-head">
        <div>
          <h2>
            {title} {toneBadge(tone)}
          </h2>
          <p className="muted ops-blurb">{blurb}</p>
        </div>
      </header>
      <div className="ops-section-body">{children}</div>
    </section>
  );
}

function FieldRow({ children }: { children: ReactNode }) {
  return <div className="ops-fields">{children}</div>;
}

function jsonPut(body: string): RequestInit {
  return {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body,
  };
}

function bundleActionPath(ns: string, bundle: string, action: string, query = ""): string {
  return `/admin/v1/namespaces/${encodeURIComponent(ns)}/bundles/${encodeURIComponent(bundle)}/${action}${query}`;
}

type ObserveSnap = {
  healthOk: boolean;
  healthBody: string;
  stats: Record<string, unknown> | null;
  brokers: Record<string, unknown>[];
  alerts: Record<string, unknown>[];
  atMs: number;
};

function numField(obj: Record<string, unknown> | null, key: string): string {
  if (!obj) return "—";
  const v = obj[key];
  if (typeof v === "number") return String(v);
  if (typeof v === "string") return v;
  return v == null ? "—" : String(v);
}

function asRecords(v: unknown): Record<string, unknown>[] {
  return Array.isArray(v) ? v.filter((x): x is Record<string, unknown> => Boolean(x) && typeof x === "object") : [];
}

const DEFAULT_NS_POLICY = `{
  "PublishRateMsg": 0,
  "PublishRateByte": 0,
  "BacklogBytes": 0,
  "MinBrokers": 1,
  "MinBookies": 1,
  "IsolationGroup": "",
  "RetentionMs": 0,
  "TtlMs": 0,
  "DispatchRateMsg": 0,
  "PersistenceE": 0,
  "PersistenceQw": 0,
  "PersistenceQa": 0
}`;

export function AdminPage() {
  const [nav, setNav] = useState<NavId>("observe");
  const [caps, setCaps] = useState<Capabilities | null>(null);
  const [brokers, setBrokers] = useState<string[]>([]);
  const [brokerId, setBrokerId] = useState("");
  const [ns, setNs] = useState("default");
  const [bundle, setBundle] = useState("00000000-ffffffff");
  const [topic, setTopic] = useState("public/default/demo");
  const [tenant, setTenant] = useState("public");
  const [partitions, setPartitions] = useState("2");
  const [ledgerId, setLedgerId] = useState("");
  const [loadTarget, setLoadTarget] = useState("");
  const [policyJson, setPolicyJson] = useState(DEFAULT_NS_POLICY);
  const [tenantJson, setTenantJson] = useState(
    '{"adminRoles":[],"allowedClusters":[],"resourceQuotaBytes":null}',
  );
  const [pending, setPending] = useState<RunOpts | null>(null);
  const [busy, setBusy] = useState(false);
  const [lastLabel, setLastLabel] = useState("");
  const [out, setOut] = useState("");
  const [err, setErr] = useState("");
  const [observe, setObserve] = useState<ObserveSnap | null>(null);
  const [observeErr, setObserveErr] = useState("");
  const [observeBusy, setObserveBusy] = useState(false);

  const refresh = useCallback(async () => {
    setErr("");
    try {
      const [c, t] = await Promise.all([fetchCapabilities(), fetchTopology()]);
      setCaps(c);
      const ids = t.nodes.filter((n) => n.kind === "broker").map((n) => n.id);
      const mapped = c.brokerAdminMapped ?? [];
      const union = Array.from(new Set([...ids, ...mapped])).sort();
      setBrokers(union);
      setBrokerId((prev) => prev || union[0] || mapped[0] || "");
    } catch (e) {
      setErr(String(e));
    }
  }, []);

  useEffect(() => {
    void refresh();
  }, [refresh]);

  const has = (id: string) => caps?.implemented.includes(id) ?? false;
  const mappedOk = Boolean(brokerId) && (caps?.brokerAdminMapped ?? []).includes(brokerId);
  const active = NAV.find((n) => n.id === nav) ?? NAV[0];

  const loadObserve = useCallback(async () => {
    if (!brokerId || !(caps?.brokerAdminMapped ?? []).includes(brokerId)) {
      setObserve(null);
      return;
    }
    setObserveBusy(true);
    setObserveErr("");
    try {
      const impl = caps?.implemented ?? [];
      const want = (id: string) => impl.includes(id);
      const [healthBody, stats, brokersJson, alertsJson] = await Promise.all([
        want(capability.HEALTH) ? adminText(brokerId, paths.HEALTH) : Promise.resolve(""),
        want(capability.STATS)
          ? adminJson<Record<string, unknown>>(brokerId, paths.STATS)
          : Promise.resolve(null),
        want(capability.GET_BROKERS)
          ? adminJson<unknown>(brokerId, paths.BROKERS)
          : Promise.resolve([]),
        want(capability.LOAD_ALERTS)
          ? adminJson<unknown>(brokerId, paths.LOAD_ALERTS)
          : Promise.resolve([]),
      ]);
      setObserve({
        healthOk: healthBody.trim() === HEALTH_OK,
        healthBody: healthBody.trim(),
        stats,
        brokers: asRecords(brokersJson),
        alerts: asRecords(alertsJson),
        atMs: Date.now(),
      });
    } catch (e) {
      setObserveErr(String(e));
    } finally {
      setObserveBusy(false);
    }
  }, [brokerId, caps]);

  useEffect(() => {
    if (nav !== "observe") return;
    void loadObserve();
    const t = setInterval(() => void loadObserve(), 5000);
    return () => clearInterval(t);
  }, [nav, loadObserve]);

  async function execute(opts: RunOpts) {
    setErr("");
    setOut("");
    setLastLabel(opts.label);
    if (!brokerId) {
      setErr("请先选择目标 Broker（并配置 OM_CONSOLE_BROKER_ADMIN）");
      return;
    }
    setBusy(true);
    setPending(null);
    try {
      const r = await adminFetch(brokerId, opts.path, opts.init);
      const text = await r.text();
      setOut(`HTTP ${r.status}\n${text || "(empty body)"}`);
    } catch (e) {
      setErr(String(e));
    } finally {
      setBusy(false);
    }
  }

  function run(opts: RunOpts) {
    if (opts.danger) {
      if (!brokerId) {
        setErr("请先选择目标 Broker（并配置 OM_CONSOLE_BROKER_ADMIN）");
        return;
      }
      setErr("");
      setPending(opts);
      return;
    }
    void execute(opts);
  }

  let panel: ReactNode = null;
  switch (nav) {
    case "observe":
      panel = (
        <OpsSection
          title="观测"
          blurb="进入本页即拉取目标 Broker 的 health / stats / 成员 / 密度告警，每 5s 刷新。拓扑页看连线，这里看计数。"
          tone="safe"
        >
          <div className="actions">
            <button
              type="button"
              className="secondary"
              disabled={observeBusy || !mappedOk}
              onClick={() => void loadObserve()}
            >
              {observeBusy ? "刷新中…" : "立即刷新"}
            </button>
            <button
              type="button"
              className="secondary"
              disabled={busy || !has(capability.METRICS)}
              onClick={() => void run({ label: "metrics", path: paths.METRICS })}
            >
              原始 metrics
            </button>
          </div>
          {observeErr && <p className="error">{observeErr}</p>}
          {!mappedOk && <p className="muted ops-hint">选中已映射的 Broker 后才会拉观测。</p>}
          {observe && (
            <>
              <div className="obs-kpis">
                <div className="obs-kpi">
                  <span className="muted">Health</span>
                  <strong>
                    {observe.healthOk ? (
                      <span className="badge ok">{HEALTH_OK}</span>
                    ) : (
                      <span className="badge bad">{observe.healthBody || "fail"}</span>
                    )}
                  </strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">Status</span>
                  <strong>{numField(observe.stats, statsKeys.STATUS)}</strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">Owned bundles</span>
                  <strong>{numField(observe.stats, statsKeys.OWNED)}</strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">Loaded topics</span>
                  <strong>{numField(observe.stats, statsKeys.TOPICS)}</strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">Produce ok / err</span>
                  <strong>
                    {numField(observe.stats, statsKeys.PRODUCE_OK)}
                    {" / "}
                    {numField(observe.stats, statsKeys.PRODUCE_ERR)}
                  </strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">NotOwner</span>
                  <strong>{numField(observe.stats, statsKeys.NOT_OWNER)}</strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">Idempotent hit</span>
                  <strong>{numField(observe.stats, statsKeys.IDEMPOTENT_HIT)}</strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">Orphan marked</span>
                  <strong>{numField(observe.stats, statsKeys.ORPHAN_MARKED)}</strong>
                </div>
              </div>
              <p className="muted ops-hint">
                {brokerId} · 更新于 {new Date(observe.atMs).toLocaleTimeString()}
              </p>
              <h3 className="obs-sub">集群成员（Meta NodeStore）</h3>
              {observe.brokers.length === 0 ? (
                <p className="muted">暂无成员记录</p>
              ) : (
                <table className="obs-table">
                  <thead>
                    <tr>
                      <th>broker</th>
                      <th>addr</th>
                      <th>status</th>
                      <th>heartbeat</th>
                    </tr>
                  </thead>
                  <tbody>
                    {observe.brokers.map((row, i) => (
                      <tr key={String(row[brokerNode.BROKER_ID] ?? i)}>
                        <td>{String(row[brokerNode.BROKER_ID] ?? "")}</td>
                        <td>{String(row[brokerNode.ADDR] ?? "")}</td>
                        <td>{String(row[brokerNode.STATUS] ?? "")}</td>
                        <td>{String(row[brokerNode.LAST_HEARTBEAT] ?? "")}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
              <h3 className="obs-sub">密度告警</h3>
              {observe.alerts.length === 0 ? (
                <p className="muted">当前无告警（topic 密度未超阈值）</p>
              ) : (
                <ul className="obs-alerts">
                  {observe.alerts.map((a, i) => (
                    <li key={`${a[alertKeys.AT]}-${i}`}>
                      <span className="badge warn">alert</span>{" "}
                      {String(a[alertKeys.BROKER] ?? "")} · topics={String(a[alertKeys.TOPICS] ?? "")}{" "}
                      · {String(a[alertKeys.MESSAGE] ?? "")}
                    </li>
                  ))}
                </ul>
              )}
            </>
          )}
        </OpsSection>
      );
      break;
    case "tenant":
      panel = (
        <OpsSection
          title="租户"
          blurb="写入 Meta TenantStore（tenant/{name}）：adminRoles / allowedClusters / resourceQuota。"
          tone="write"
        >
          <FieldRow>
            <div className="field">
              <label>tenant</label>
              <input value={tenant} onChange={(e) => setTenant(e.target.value)} />
            </div>
          </FieldRow>
          <div className="field">
            <label>tenant JSON</label>
            <textarea
              rows={4}
              value={tenantJson}
              onChange={(e) => setTenantJson(e.target.value)}
              spellCheck={false}
            />
          </div>
          <div className="actions">
            <button
              type="button"
              disabled={busy || !has("broker.put_tenants")}
              onClick={() =>
                void run({
                  label: "put tenant",
                  path: `/admin/v1/tenants/${encodeURIComponent(tenant)}`,
                  init: jsonPut(tenantJson),
                })
              }
            >
              PUT tenant
            </button>
          </div>
        </OpsSection>
      );
      break;
    case "namespace":
      panel = (
        <OpsSection
          title="Namespace 策略"
          blurb="Durable ns/policy/{ns}（persistence / retention / 配额），并镜像到内存限流。"
          tone="write"
        >
          <FieldRow>
            <div className="field">
              <label>namespace</label>
              <input value={ns} onChange={(e) => setNs(e.target.value)} />
            </div>
          </FieldRow>
          <div className="field">
            <label>policy JSON</label>
            <textarea
              rows={10}
              value={policyJson}
              onChange={(e) => setPolicyJson(e.target.value)}
              spellCheck={false}
            />
          </div>
          <div className="actions">
            <button
              type="button"
              disabled={busy || !has("broker.namespaces_full")}
              onClick={() =>
                void run({
                  label: "put namespace",
                  path: `/admin/v1/namespaces/${encodeURIComponent(ns)}`,
                  init: jsonPut(policyJson),
                })
              }
            >
              PUT namespace
            </button>
            <button
              type="button"
              className="secondary"
              disabled={busy || !has("broker.policies")}
              onClick={() =>
                void run({
                  label: "put policies",
                  path: `/admin/v1/namespaces/${encodeURIComponent(ns)}/policies`,
                  init: jsonPut(policyJson),
                })
              }
            >
              PUT …/policies（兼容）
            </button>
          </div>
        </OpsSection>
      );
      break;
    case "bundle":
      panel = (
        <OpsSection
          title="Bundle 归属"
          blurb="Load 仅本机 Acquire；跨机 ?broker= → 409。Unload / Promote 会弹出确认。"
          tone="danger"
        >
          <FieldRow>
            <div className="field">
              <label>namespace</label>
              <input value={ns} onChange={(e) => setNs(e.target.value)} />
            </div>
            <div className="field">
              <label>bundle id</label>
              <input value={bundle} onChange={(e) => setBundle(e.target.value)} />
            </div>
            <div className="field">
              <label>load ?broker=（空=本机）</label>
              <input
                value={loadTarget}
                onChange={(e) => setLoadTarget(e.target.value)}
                placeholder={brokerId || "broker-0"}
              />
            </div>
          </FieldRow>
          <div className="actions">
            <button
              type="button"
              disabled={busy || !has("broker.bundle_load")}
              onClick={() => {
                const q = loadTarget.trim()
                  ? `?broker=${encodeURIComponent(loadTarget.trim())}`
                  : "";
                void run({
                  label: "load",
                  path: bundleActionPath(ns, bundle, "load", q),
                  init: { method: "POST" },
                });
              }}
            >
              Load
            </button>
            <button
              type="button"
              disabled={busy || !has("broker.assign_standby")}
              onClick={() =>
                void run({
                  label: "assign-standby",
                  path: bundleActionPath(ns, bundle, "assign-standby"),
                  init: { method: "POST" },
                })
              }
            >
              Assign standby
            </button>
            <button
              type="button"
              className="danger"
              disabled={busy || !has("broker.unload")}
              onClick={() =>
                void run({
                  label: "unload",
                  path: bundleActionPath(ns, bundle, "unload"),
                  init: { method: "POST" },
                  danger: {
                    title: "Unload bundle",
                    detail: `从 ${brokerId} 卸载 ${ns}/${bundle}。旧 Owner 将拒写，Client 需 Lookup 到新主。`,
                  },
                })
              }
            >
              Unload
            </button>
            <button
              type="button"
              className="danger"
              disabled={busy || !has("broker.promote")}
              onClick={() =>
                void run({
                  label: "promote",
                  path: bundleActionPath(ns, bundle, "promote"),
                  init: { method: "POST" },
                  danger: {
                    title: "Promote standby",
                    detail: `将 ${brokerId} 上 ${ns}/${bundle} 的 Standby 提升为 Owner（Ownership CAS）。`,
                  },
                })
              }
            >
              Promote
            </button>
          </div>
        </OpsSection>
      );
      break;
    case "topic":
      panel = (
        <OpsSection
          title="Topic"
          blurb="PUT 确保加载；GET stats；DELETE / orphan 会弹出确认（有链须 Force）。"
          tone="write"
        >
          <FieldRow>
            <div className="field grow">
              <label>topic（tenant/ns/name）</label>
              <input value={topic} onChange={(e) => setTopic(e.target.value)} />
            </div>
            <div className="field narrow">
              <label>partitions n</label>
              <input value={partitions} onChange={(e) => setPartitions(e.target.value)} />
            </div>
          </FieldRow>
          <div className="actions">
            <button
              type="button"
              disabled={busy || !has("broker.topic_crud")}
              onClick={() =>
                void run({
                  label: "put topic",
                  path: `/admin/v1/topics/${topic}`,
                  init: { method: "PUT" },
                })
              }
            >
              PUT topic
            </button>
            <button
              type="button"
              disabled={busy || !has("broker.topic_stats")}
              onClick={() =>
                void run({
                  label: "topic stats",
                  path: `/admin/v1/topics/${topic}/stats`,
                })
              }
            >
              Topic stats
            </button>
            <button
              type="button"
              disabled={busy || !has("broker.topic_partitions")}
              onClick={() =>
                void run({
                  label: "ensure partitions",
                  path: `/admin/v1/topics/${topic}/partitions?n=${encodeURIComponent(partitions)}`,
                  init: { method: "PUT" },
                })
              }
            >
              Ensure partitions
            </button>
            <button
              type="button"
              className="danger"
              disabled={busy || !has("broker.topic_crud")}
              onClick={() =>
                void run({
                  label: "delete topic",
                  path: `/admin/v1/topics/${topic}`,
                  init: { method: "DELETE" },
                  danger: {
                    title: "Delete topic",
                    detail: `关闭开本并删除 Index：${topic}。若仍有 ledger 链会返回冲突，需改用 Force。`,
                  },
                })
              }
            >
              DELETE topic
            </button>
            <button
              type="button"
              className="danger"
              disabled={busy || !has("broker.topic_crud")}
              onClick={() =>
                void run({
                  label: "delete topic force",
                  path: `/admin/v1/topics/${topic}/force`,
                  init: { method: "DELETE" },
                  danger: {
                    title: "Force delete topic",
                    detail: `强制删除 ${topic}：剩余 ledger 将 MarkOrphan，再删 Index。不可恢复。`,
                  },
                })
              }
            >
              DELETE force
            </button>
            <button
              type="button"
              className="danger"
              disabled={busy || !has("broker.topic_orphan_reconcile")}
              onClick={() =>
                void run({
                  label: "orphan reconcile",
                  path: `/admin/v1/topics/${topic}/orphans/reconcile`,
                  init: {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify({ candidates: [] }),
                  },
                  danger: {
                    title: "Orphan reconcile",
                    detail: `对 ${topic} 执行 orphan reconcile（当前 candidates 为空列表）。`,
                  },
                })
              }
            >
              Orphan reconcile
            </button>
          </div>
        </OpsSection>
      );
      break;
    case "ledger":
      panel = (
        <OpsSection
          title="Ledger / Orphan"
          blurb="全局 MarkOrphan 列表；强制删除会弹出确认（API 仍带 confirm=delete）。"
          tone="danger"
        >
          <FieldRow>
            <div className="field">
              <label>ledger id</label>
              <input
                value={ledgerId}
                onChange={(e) => setLedgerId(e.target.value)}
                placeholder="123"
              />
            </div>
          </FieldRow>
          <div className="actions">
            <button
              type="button"
              disabled={busy || !has("broker.ledger_orphans_global")}
              onClick={() =>
                void run({ label: "list orphans", path: "/admin/v1/ledgers/orphans" })
              }
            >
              List orphans
            </button>
            <button
              type="button"
              className="danger"
              disabled={busy || !has("broker.ledger_force_delete") || !ledgerId.trim()}
              onClick={() =>
                void run({
                  label: "delete ledger",
                  path: `/admin/v1/ledgers/${encodeURIComponent(ledgerId.trim())}/delete?confirm=delete`,
                  init: { method: "POST" },
                  danger: {
                    title: "Force delete ledger",
                    detail: `经 OL Client 删除 ledger ${ledgerId.trim()}（不扫盘）。误删不可恢复。`,
                  },
                })
              }
            >
              Force delete ledger
            </button>
          </div>
        </OpsSection>
      );
      break;
    case "node":
      panel = (
        <OpsSection
          title="节点生命周期"
          blurb="缩容前检查；Drain 会弹出确认并拒绝新流量、卸载本机 bundle。"
          tone="danger"
        >
          <FieldRow>
            <div className="field">
              <label>scale-in namespace</label>
              <input value={ns} onChange={(e) => setNs(e.target.value)} />
            </div>
          </FieldRow>
          <div className="actions">
            <button
              type="button"
              disabled={busy || !has("broker.scale_in_check")}
              onClick={() =>
                void run({
                  label: "scale-in-check",
                  path: `/admin/v1/brokers/scale-in-check?ns=${encodeURIComponent(ns)}&after=1`,
                })
              }
            >
              Scale-in check
            </button>
            <button
              type="button"
              className="danger"
              disabled={busy || !has("broker.drain")}
              onClick={() =>
                void run({
                  label: "drain",
                  path: "/admin/v1/brokers/drain",
                  init: { method: "POST" },
                  danger: {
                    title: "Drain broker",
                    detail: `对 ${brokerId} 执行 Drain：停止接新连接，刷 cursor，卸载全部 owned bundle。`,
                  },
                })
              }
            >
              Drain
            </button>
          </div>
        </OpsSection>
      );
      break;
  }

  return (
    <div className="admin-layout">
      <nav className="admin-nav panel" aria-label="运维分区">
        <div className="admin-nav-title">资源 / 操作</div>
        <ul className="admin-nav-list">
          {NAV.map((item) => (
            <li key={item.id}>
              <button
                type="button"
                className={`admin-nav-item tone-${item.tone}${nav === item.id ? " active" : ""}`}
                onClick={() => setNav(item.id)}
              >
                <span className="admin-nav-label">{item.label}</span>
                <span className="muted admin-nav-hint">{item.hint}</span>
              </button>
            </li>
          ))}
        </ul>
        {(caps?.gaps?.length ?? 0) > 0 && (
          <div className="admin-nav-gaps">
            <div className="muted">缺口 {caps!.gaps.length}</div>
          </div>
        )}
      </nav>

      <div className="admin-main">
        <div className="panel admin-target">
          <div className="admin-target-row">
            <div>
              <h2 style={{ margin: 0 }}>
                {active.label} {toneBadge(active.tone)}
              </h2>
              <p className="muted" style={{ margin: "0.25rem 0 0" }}>
                选择目标 Broker；危险操作会弹出确认对话框（取消 / 确认执行）。
              </p>
            </div>
            <button className="secondary" type="button" onClick={() => void refresh()}>
              刷新能力
            </button>
          </div>
          <FieldRow>
            <div className="field">
              <label>目标 Broker</label>
              <select value={brokerId} onChange={(e) => setBrokerId(e.target.value)}>
                {brokers.length === 0 && <option value="">（无映射）</option>}
                {brokers.map((b) => (
                  <option key={b} value={b}>
                    {b}
                    {(caps?.brokerAdminMapped ?? []).includes(b) ? "" : " · 无 Admin 映射"}
                  </option>
                ))}
              </select>
            </div>
          </FieldRow>
          {!mappedOk && brokerId && (
            <p className="error" style={{ marginBottom: 0 }}>
              当前 broker 未出现在 OM_CONSOLE_BROKER_ADMIN；Admin 反代会失败。
            </p>
          )}
        </div>

        {panel}

        {(caps?.gaps?.length ?? 0) > 0 && nav === "observe" && (
          <div className="panel">
            <h2>
              未交付能力 <span className="badge gap">缺口</span>
            </h2>
            <ul className="gap-grid">
              {(caps?.gaps ?? []).map((g) => (
                <li key={g} className="gap-card">
                  <strong>{g}</strong>
                </li>
              ))}
            </ul>
          </div>
        )}
      </div>

      <aside className="admin-aside">
        <div className="panel admin-out sticky">
          <h2>
            调用结果
            {lastLabel ? <span className="badge gap">{lastLabel}</span> : null}
            {busy ? <span className="badge warn">执行中</span> : null}
          </h2>
          {err && <p className="error">{err}</p>}
          <pre className="pre admin-pre">{out || "在左侧选分区，执行操作后响应显示在这里。"}</pre>
        </div>
      </aside>

      {pending?.danger && (
        <div
          className="confirm-backdrop"
          role="presentation"
          onClick={() => !busy && setPending(null)}
        >
          <div
            className="confirm-dialog panel"
            role="dialog"
            aria-modal="true"
            aria-labelledby="confirm-title"
            onClick={(e) => e.stopPropagation()}
          >
            <h2 id="confirm-title">
              确认危险操作 <span className="badge bad">危险</span>
            </h2>
            <p className="confirm-title-line">{pending.danger.title}</p>
            <p className="muted">{pending.danger.detail}</p>
            <dl className="confirm-meta">
              <div>
                <dt>Broker</dt>
                <dd>{brokerId || "—"}</dd>
              </div>
              <div>
                <dt>操作</dt>
                <dd>{pending.label}</dd>
              </div>
              <div>
                <dt>路径</dt>
                <dd className="confirm-path">{pending.path}</dd>
              </div>
            </dl>
            <div className="confirm-actions">
              <button
                type="button"
                className="secondary"
                disabled={busy}
                onClick={() => setPending(null)}
              >
                取消
              </button>
              <button
                type="button"
                className="danger"
                disabled={busy}
                onClick={() => void execute(pending)}
              >
                {busy ? "执行中…" : "确认执行"}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
