import { useCallback, useEffect, useState, type ReactNode } from "react";
import {
  alert as alertKeys,
  capability,
  DEFAULT_NS,
  DEFAULT_TENANT,
  FULL_RANGE_BUNDLE,
  HEALTH_OK,
  jsonFields,
  nsPolicyAdmin,
  nsPolicyMeta,
  paths,
  stats as statsKeys,
  tenantFields,
  topicStats,
} from "./adminKeys";
import {
  adminFetch,
  adminJson,
  adminText,
  fetchCapabilities,
  fetchCatalog,
  fetchTopology,
  type Capabilities,
  type Catalog,
  type CatalogBundle,
  type CatalogNs,
  type CatalogTenant,
  type CatalogTopic,
  type TopoNode,
} from "./api";

type DangerConfirm = {
  title: string;
  detail: string;
};

type RunOpts = {
  label: string;
  path: string;
  init?: RequestInit;
  danger?: DangerConfirm;
  /** Broker Admin hop; omit to use the observe/node picker. */
  broker?: string;
};

type Tone = "safe" | "write" | "danger";

type NavId =
  | "observe"
  | "tenant"
  | "namespace"
  | "bundle"
  | "topic"
  | "orphan"
  | "node";

const NAV: {
  id: NavId;
  label: string;
  hint: string;
  tone: Tone;
}[] = [
  { id: "observe", label: "观测", hint: "Broker 计数", tone: "safe" },
  { id: "tenant", label: "租户", hint: "资源列表", tone: "write" },
  { id: "namespace", label: "Namespace", hint: "资源列表", tone: "write" },
  { id: "bundle", label: "Bundle", hint: "资源列表", tone: "danger" },
  { id: "topic", label: "Topic", hint: "资源列表", tone: "write" },
  { id: "orphan", label: "Orphan", hint: "危险运维", tone: "danger" },
  { id: "node", label: "节点", hint: "Broker 列表", tone: "danger" },
];

function ResourceList({
  title,
  count,
  empty,
  children,
  actions,
}: {
  title: string;
  count: number;
  empty: string;
  children: ReactNode;
  actions?: ReactNode;
}) {
  return (
    <div className="resource-list">
      <div className="resource-list-head">
        <h3 className="obs-sub" style={{ margin: 0 }}>
          {title}
        </h3>
        <span className="badge gap">{count}</span>
        {actions ? <div className="resource-list-actions">{actions}</div> : null}
      </div>
      {count === 0 ? <p className="muted ops-hint">{empty}</p> : children}
    </div>
  );
}

/** Read-only detail card for the selected list row, plus operation entry points. */
function DetailPane({
  title,
  empty,
  fields,
  actions,
}: {
  title: string;
  empty?: boolean;
  fields?: { label: string; value: ReactNode }[];
  actions?: ReactNode;
}) {
  if (empty) {
    return (
      <div className="detail-pane empty">
        <p className="muted ops-hint">点选列表行查看详情与操作。</p>
      </div>
    );
  }
  return (
    <div className="detail-pane">
      <div className="detail-pane-head">
        <h3 className="obs-sub" style={{ margin: 0 }}>
          {title}
        </h3>
      </div>
      {fields && fields.length > 0 && (
        <dl className="detail-fields">
          {fields.map((f) => (
            <div key={f.label} className="detail-field">
              <dt>{f.label}</dt>
              <dd>{f.value}</dd>
            </div>
          ))}
        </dl>
      )}
      {actions ? <div className="detail-actions actions">{actions}</div> : null}
    </div>
  );
}

function Modal({
  title,
  tone = "write",
  onClose,
  children,
  footer,
  busy,
}: {
  title: string;
  tone?: Tone;
  onClose: () => void;
  children: ReactNode;
  footer: ReactNode;
  busy?: boolean;
}) {
  return (
    <div
      className="confirm-backdrop"
      role="presentation"
      onClick={() => !busy && onClose()}
    >
      <div
        className={`confirm-dialog panel modal-dialog tone-${tone}`}
        role="dialog"
        aria-modal="true"
        onClick={(e) => e.stopPropagation()}
      >
        <h2>
          {title} {toneBadge(tone)}
        </h2>
        <div className="modal-body">{children}</div>
        <div className="confirm-actions">{footer}</div>
      </div>
    </div>
  );
}

/** Cancel + primary action shared by every op modal footer. */
function ModalActions({
  busy,
  onClose,
  confirmLabel,
  busyLabel = "执行中…",
  disabled,
  onConfirm,
  danger,
}: {
  busy: boolean;
  onClose: () => void;
  confirmLabel: string;
  busyLabel?: string;
  disabled?: boolean;
  onConfirm: () => void;
  danger?: boolean;
}) {
  return (
    <>
      <button type="button" className="secondary" disabled={busy} onClick={onClose}>
        取消
      </button>
      <button
        type="button"
        className={danger ? "danger" : undefined}
        disabled={busy || Boolean(disabled)}
        onClick={onConfirm}
      >
        {busy ? busyLabel : confirmLabel}
      </button>
    </>
  );
}

function clickableRowClass(selected: boolean): string {
  return selected ? "clickable selected" : "clickable";
}

function parseOrphanIds(body: Record<string, unknown>): number[] {
  const list = body[jsonFields.ORPHANS];
  return Array.isArray(list) ? list.filter((x): x is number => typeof x === "number") : [];
}

type OpKind =
  | "tenant-create"
  | "tenant-edit"
  | "tenant-delete"
  | "tenant-delete-force"
  | "ns-delete"
  | "ns-delete-force"
  | "ns-create"
  | "ns-edit"
  | "bundle-load"
  | "bundle-standby"
  | "bundle-unload"
  | "bundle-promote"
  | "topic-create"
  | "topic-stats"
  | "topic-internal"
  | "topic-partitions"
  | "topic-delete"
  | "topic-delete-force"
  | "ledger-delete"
  | "ledger-refresh"
  | "node-drain"
  | "node-scale-in";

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

/** Scrollable topic ledger chain; click an id to jump to Orphan force-delete. */
function LedgerChainList({
  ids,
  openId,
  onSelect,
  emptyHint,
}: {
  ids: number[];
  openId: number | null;
  onSelect: (id: number) => void;
  emptyHint?: string;
}) {
  if (ids.length === 0) {
    return <span className="muted">{emptyHint || "—"}</span>;
  }
  return (
    <ul className="ledger-chain-list">
      {ids.map((id) => (
        <li key={id}>
          <button type="button" className="linkish" onClick={() => onSelect(id)}>
            {id}
          </button>
          {openId === id ? <span className="badge ok">open</span> : null}
        </li>
      ))}
    </ul>
  );
}

function jsonPutObj(body: Record<string, unknown>): RequestInit {
  return {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  };
}

function bundleActionPath(
  tenant: string,
  ns: string,
  bundle: string,
  action: string,
  query = "",
): string {
  return `/admin/v1/namespaces/${encodeURIComponent(tenant)}/${encodeURIComponent(ns)}/bundles/${encodeURIComponent(bundle)}/${action}${query}`;
}

type TenantForm = {
  adminRoles: string;
  allowedClusters: string;
  resourceQuotaBytes: string;
};

type PolicyForm = {
  publishRateMsg: string;
  publishRateByte: string;
  backlogBytes: string;
  minBrokers: string;
  minBookies: string;
  isolationGroup: string;
  retentionMs: string;
  ttlMs: string;
  dispatchRateMsg: string;
  persistenceE: string;
  persistenceQw: string;
  persistenceQa: string;
};

const EMPTY_TENANT: TenantForm = {
  adminRoles: "",
  allowedClusters: "",
  resourceQuotaBytes: "",
};

/** Default new-ns persistence matches local K8s broker `OL_E/QW/QA` (E>=Qw>=Qa). */
const EMPTY_POLICY: PolicyForm = {
  publishRateMsg: "0",
  publishRateByte: "0",
  backlogBytes: "0",
  minBrokers: "1",
  minBookies: "3",
  isolationGroup: "",
  retentionMs: "0",
  ttlMs: "0",
  dispatchRateMsg: "0",
  persistenceE: "3",
  persistenceQw: "3",
  persistenceQa: "2",
};

function csvList(s: string): string[] {
  return s
    .split(/[,，\s]+/)
    .map((x) => x.trim())
    .filter(Boolean);
}

function listToCsv(v: unknown): string {
  return Array.isArray(v) ? v.map(String).join(", ") : "";
}

function numOr(s: string, fallback: number): number {
  const n = Number(s);
  return Number.isFinite(n) ? n : fallback;
}

function tenantFromMeta(v: Record<string, unknown> | null | undefined): TenantForm {
  return {
    adminRoles: listToCsv(v?.[tenantFields.ADMIN_ROLES]),
    allowedClusters: listToCsv(v?.[tenantFields.ALLOWED_CLUSTERS]),
    resourceQuotaBytes:
      v?.[tenantFields.RESOURCE_QUOTA_BYTES] == null
        ? ""
        : String(v[tenantFields.RESOURCE_QUOTA_BYTES]),
  };
}

function tenantToBody(f: TenantForm): Record<string, unknown> {
  const body: Record<string, unknown> = {
    [tenantFields.ADMIN_ROLES]: csvList(f.adminRoles),
    [tenantFields.ALLOWED_CLUSTERS]: csvList(f.allowedClusters),
  };
  const q = f.resourceQuotaBytes.trim();
  if (q !== "") body[tenantFields.RESOURCE_QUOTA_BYTES] = numOr(q, 0);
  return body;
}

function policyFromMeta(p: Record<string, unknown> | null | undefined): PolicyForm {
  const n = (key: string, d: string) => (p?.[key] == null ? d : String(p[key]));
  return {
    publishRateMsg: n(nsPolicyMeta.PUBLISH_RATE_MSG, "0"),
    publishRateByte: n(nsPolicyMeta.PUBLISH_RATE_BYTE, "0"),
    backlogBytes: n(nsPolicyMeta.BACKLOG_BYTES, "0"),
    minBrokers: n(nsPolicyMeta.MIN_BROKERS, "1"),
    minBookies: n(nsPolicyMeta.MIN_BOOKIES, "1"),
    isolationGroup: n(nsPolicyMeta.ISOLATION_GROUP, ""),
    retentionMs: n(nsPolicyMeta.RETENTION_MS, "0"),
    ttlMs: n(nsPolicyMeta.TTL_MS, "0"),
    dispatchRateMsg: n(nsPolicyMeta.DISPATCH_RATE_MSG, "0"),
    persistenceE: n(nsPolicyMeta.PERSISTENCE_E, "0"),
    persistenceQw: n(nsPolicyMeta.PERSISTENCE_QW, "0"),
    persistenceQa: n(nsPolicyMeta.PERSISTENCE_QA, "0"),
  };
}

function policyToAdminBody(f: PolicyForm): Record<string, unknown> {
  return {
    [nsPolicyAdmin.PUBLISH_RATE_MSG]: numOr(f.publishRateMsg, 0),
    [nsPolicyAdmin.PUBLISH_RATE_BYTE]: numOr(f.publishRateByte, 0),
    [nsPolicyAdmin.BACKLOG_BYTES]: numOr(f.backlogBytes, 0),
    [nsPolicyAdmin.MIN_BROKERS]: numOr(f.minBrokers, 1),
    [nsPolicyAdmin.MIN_BOOKIES]: numOr(f.minBookies, 1),
    [nsPolicyAdmin.ISOLATION_GROUP]: f.isolationGroup.trim(),
    [nsPolicyAdmin.RETENTION_MS]: numOr(f.retentionMs, 0),
    [nsPolicyAdmin.TTL_MS]: numOr(f.ttlMs, 0),
    [nsPolicyAdmin.DISPATCH_RATE_MSG]: numOr(f.dispatchRateMsg, 0),
    [nsPolicyAdmin.PERSISTENCE_E]: numOr(f.persistenceE, 0),
    [nsPolicyAdmin.PERSISTENCE_QW]: numOr(f.persistenceQw, 0),
    [nsPolicyAdmin.PERSISTENCE_QA]: numOr(f.persistenceQa, 0),
  };
}

/**
 * Persistence E/Qw/Qa: all 0 = broker default; otherwise require E>=Qw>=Qa>=1.
 * Rejects partial zeros (e.g. Qw=0 with E>0).
 */
function persistenceError(f: PolicyForm): string | null {
  const e = numOr(f.persistenceE, NaN);
  const qw = numOr(f.persistenceQw, NaN);
  const qa = numOr(f.persistenceQa, NaN);
  if (![e, qw, qa].every((n) => Number.isFinite(n) && n >= 0 && Number.isInteger(n))) {
    return "E/Qw/Qa 须为非负整数";
  }
  if (e === 0 && qw === 0 && qa === 0) {
    return null;
  }
  if (e === 0 || qw === 0 || qa === 0) {
    return "E/Qw/Qa 须全为 0（用集群默认）或全部 ≥ 1；不能单独写 0";
  }
  if (!(e >= qw && qw >= qa)) {
    return `须满足 E ≥ Qw ≥ Qa（当前 E=${e} Qw=${qw} Qa=${qa}）`;
  }
  return null;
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
  return Array.isArray(v)
    ? v.filter((x): x is Record<string, unknown> => Boolean(x) && typeof x === "object")
    : [];
}

function brokerScoped(nav: NavId): boolean {
  return nav === "observe" || nav === "node";
}

export function AdminPage() {
  const [nav, setNav] = useState<NavId>("observe");
  const [caps, setCaps] = useState<Capabilities | null>(null);
  const [brokers, setBrokers] = useState<string[]>([]);
  const [topoBrokers, setTopoBrokers] = useState<TopoNode[]>([]);
  const [brokerId, setBrokerId] = useState("");
  const [ns, setNs] = useState(DEFAULT_NS);
  const [bundle, setBundle] = useState(FULL_RANGE_BUNDLE);
  const [topic, setTopic] = useState(`${DEFAULT_TENANT}/${DEFAULT_NS}/demo`);
  const [tenant, setTenant] = useState(DEFAULT_TENANT);
  const [partitions, setPartitions] = useState("2");
  const [ledgerId, setLedgerId] = useState("");
  const [loadTarget, setLoadTarget] = useState("");
  const [tenantForm, setTenantForm] = useState<TenantForm>(EMPTY_TENANT);
  const [policyForm, setPolicyForm] = useState<PolicyForm>(EMPTY_POLICY);
  const [catalog, setCatalog] = useState<Catalog | null>(null);
  const [selTenant, setSelTenant] = useState<string | null>(null);
  const [selNs, setSelNs] = useState<string | null>(null);
  const [selBundle, setSelBundle] = useState<string | null>(null);
  const [selTopic, setSelTopic] = useState<string | null>(null);
  /** On-demand chain from `GET .../internalStats` (Pulsar-style; not catalog). */
  const [topicChain, setTopicChain] = useState<{ topic: string; ids: number[] } | null>(
    null,
  );
  const [orphans, setOrphans] = useState<number[]>([]);
  const [pending, setPending] = useState<RunOpts | null>(null);
  const [opSheet, setOpSheet] = useState<OpKind | null>(null);
  const [busy, setBusy] = useState(false);
  const [lastLabel, setLastLabel] = useState("");
  const [out, setOut] = useState("");
  const [err, setErr] = useState("");
  const [observe, setObserve] = useState<ObserveSnap | null>(null);
  const [observeErr, setObserveErr] = useState("");
  const [observeBusy, setObserveBusy] = useState(false);

  const mapped = caps?.brokerAdminMapped ?? [];
  const anyMapped = mapped[0] || "";
  const has = (id: string) => caps?.implemented.includes(id) ?? false;
  const mappedOk = Boolean(brokerId) && mapped.includes(brokerId);
  const active = NAV.find((n) => n.id === nav) ?? NAV[0];

  const refreshCaps = useCallback(async () => {
    setErr("");
    try {
      const [c, t] = await Promise.all([fetchCapabilities(), fetchTopology()]);
      setCaps(c);
      const brokerNodes = t.nodes.filter((n) => n.kind === "broker");
      setTopoBrokers(brokerNodes);
      const ids = brokerNodes.map((n) => n.id);
      const mappedIds = c.brokerAdminMapped ?? [];
      const union = Array.from(new Set([...ids, ...mappedIds])).sort();
      setBrokers(union);
      setBrokerId((prev) => prev || union[0] || mappedIds[0] || "");
    } catch (e) {
      setErr(String(e));
    }
  }, []);

  const loadCatalog = useCallback(async () => {
    try {
      setCatalog(await fetchCatalog());
    } catch (e) {
      setErr(String(e));
    }
  }, []);

  useEffect(() => {
    void refreshCaps();
    void loadCatalog();
  }, [refreshCaps, loadCatalog]);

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

  /** Prefer explicit owner; else least-loaded mapped broker by `stats.owned` (load balance). */
  const hop = (preferred?: string | null) => {
    if (preferred && mapped.includes(preferred)) return preferred;
    const candidates = topoBrokers.filter((n) => mapped.includes(n.id));
    if (candidates.length === 0) return anyMapped;
    const scored = candidates.map((n) => {
      const owned = Number(n.stats?.owned ?? n.stats?.topics ?? 0);
      return { id: n.id, owned: Number.isFinite(owned) ? owned : 0 };
    });
    scored.sort((a, b) => a.owned - b.owned || a.id.localeCompare(b.id));
    return scored[0]?.id || anyMapped;
  };

  async function execute(opts: RunOpts) {
    setErr("");
    setOut("");
    setLastLabel(opts.label);
    let target = opts.broker || brokerId;
    if (!target) {
      setErr("没有可调用的 Broker Admin 映射（OM_CONSOLE_BROKER_ADMIN）");
      return;
    }
    if (!mapped.includes(target)) {
      setErr(`Broker ${target} 未配置 Admin 映射，无法调用`);
      return;
    }
    setBusy(true);
    setPending(null);
    setOpSheet(null);
    try {
      let r = await adminFetch(target, opts.path, opts.init);
      let text = await r.text();
      // Placement redirect: retry once on preferredBroker (design/05 least-loaded acquire).
      if (r.status === 409) {
        try {
          const body = JSON.parse(text) as { preferredBroker?: string; error?: string };
          const pref = body.preferredBroker;
          if (
            pref &&
            pref !== target &&
            mapped.includes(pref) &&
            typeof body.error === "string" &&
            body.error.includes("placement")
          ) {
            target = pref;
            r = await adminFetch(target, opts.path, opts.init);
            text = await r.text();
          }
        } catch {
          /* keep original body */
        }
      }
      setOut(`via ${target}\nHTTP ${r.status}\n${text || "(empty body)"}`);
      void loadCatalog();
      void refreshCaps();
    } catch (e) {
      setErr(String(e));
    } finally {
      setBusy(false);
    }
  }

  function run(opts: RunOpts) {
    const target = opts.broker || brokerId;
    if (opts.danger) {
      if (!target) {
        setErr("没有可调用的 Broker Admin 映射（OM_CONSOLE_BROKER_ADMIN）");
        return;
      }
      setErr("");
      setPending({ ...opts, broker: target });
      return;
    }
    setOpSheet(null);
    void execute({ ...opts, broker: target });
  }

  function openOp(kind: OpKind) {
    setErr("");
    setOpSheet(kind);
  }

  function closeOp() {
    if (!busy) setOpSheet(null);
  }

  function pickTenant(row: CatalogTenant) {
    setSelTenant(row.name);
    setTenant(row.name);
    setTenantForm(tenantFromMeta(row.value ?? null));
  }

  function pickNs(row: CatalogNs) {
    setSelNs(`${row.tenant}/${row.ns}`);
    setTenant(row.tenant);
    setNs(row.ns);
    setPolicyForm(policyFromMeta(row.policy ?? null));
  }

  function setTenantField<K extends keyof TenantForm>(key: K, value: TenantForm[K]) {
    setTenantForm((prev) => ({ ...prev, [key]: value }));
  }

  function setPolicyField<K extends keyof PolicyForm>(key: K, value: PolicyForm[K]) {
    setPolicyForm((prev) => ({ ...prev, [key]: value }));
  }

  function pickBundle(row: CatalogBundle) {
    setSelBundle(`${row.tenant}/${row.ns}/${row.bundle}`);
    setTenant(row.tenant);
    setNs(row.ns);
    setBundle(row.bundle);
  }

  function pickTopic(row: CatalogTopic) {
    setSelTopic(row.topic);
    setTopic(row.topic);
    setNs(row.ns);
    setTenant(row.tenant);
    setTopicChain(null);
  }

  useEffect(() => {
    if (nav !== "orphan" || !anyMapped || !has(capability.LEDGER_ORPHANS)) return;
    void (async () => {
      try {
        const body = await adminJson<Record<string, unknown>>(anyMapped, paths.LEDGER_ORPHANS);
        setOrphans(parseOrphanIds(body));
      } catch (e) {
        setErr(String(e));
      }
    })();
  }, [nav, anyMapped, caps]);

  const selectedBundle: CatalogBundle | undefined = catalog?.bundles.find(
    (b) => `${b.tenant}/${b.ns}/${b.bundle}` === selBundle,
  );
  const allNamespaces = catalog?.namespaces ?? [];
  const allBundles = catalog?.bundles ?? [];
  const allTopics = catalog?.topics ?? [];
  const allTenants = catalog?.tenants ?? [];
  const selectedTopic: CatalogTopic | undefined = allTopics.find((t) => t.topic === selTopic);
  const topicOwner = selectedTopic?.owner || hop(null);

  /**
   * Orphan ops list (not a ledger resource catalog).
   * Rows = MarkOrphan ids; a Topic-chain jump injects the selected id for force-delete.
   */
  const orphanRows: { id: number; source: "orphan" | "selected"; topicHint: string }[] =
    (() => {
      const map = new Map<number, { source: "orphan" | "selected"; topicHint: string }>();
      for (const id of orphans) {
        map.set(id, { source: "orphan", topicHint: "—" });
      }
      const selected = Number(ledgerId.trim());
      if (Number.isFinite(selected) && selected > 0 && !map.has(selected)) {
        const hint =
          topicChain?.ids.includes(selected) && topicChain.topic
            ? topicChain.topic
            : selTopic || "—";
        map.set(selected, { source: "selected", topicHint: hint });
      }
      return Array.from(map.entries())
        .map(([id, v]) => ({ id, ...v }))
        .sort((a, b) => a.id - b.id);
    })();

  function openOrphanOps(id: number) {
    setLedgerId(String(id));
    setNav("orphan");
  }

  /** Load Pulsar-style internalStats for the selected topic (full ledger chain). */
  async function loadTopicInternal(topicName: string) {
    const target = hop(selectedTopic?.owner);
    if (!target) {
      setErr("没有可调用的 Broker Admin 映射（OM_CONSOLE_BROKER_ADMIN）");
      return;
    }
    setBusy(true);
    setErr("");
    setLastLabel("topic internalStats");
    setOpSheet(null);
    try {
      const r = await adminFetch(target, `/admin/v1/topics/${topicName}/internalStats`);
      const text = await r.text();
      setOut(`via ${target}\nHTTP ${r.status}\n${text || "(empty body)"}`);
      if (!r.ok) {
        setErr(`internalStats ${r.status}`);
        return;
      }
      const data = JSON.parse(text) as Record<string, unknown>;
      const raw = data[topicStats.LEDGERS];
      const ids: number[] = Array.isArray(raw)
        ? raw
            .map((x) => {
              if (x && typeof x === "object" && topicStats.LEDGER_ID in x) {
                return Number((x as Record<string, unknown>)[topicStats.LEDGER_ID]);
              }
              return Number(x);
            })
            .filter((n) => Number.isFinite(n))
        : [];
      setTopicChain({ topic: topicName, ids });
    } catch (e) {
      setErr(String(e));
    } finally {
      setBusy(false);
    }
  }

  const navCount = (id: NavId): number | null => {
    switch (id) {
      case "tenant":
        return allTenants.length;
      case "namespace":
        return allNamespaces.length;
      case "bundle":
        return allBundles.length;
      case "topic":
        return allTopics.length;
      case "orphan":
        return orphanRows.length;
      case "node":
      case "observe":
        return brokers.length;
      default:
        return null;
    }
  };

  let panel: ReactNode = null;
  switch (nav) {
    case "observe":
      panel = (
        <OpsSection
          title="观测"
          blurb="先从 Broker 列表点选节点，再看 health / 计数 / 告警。"
          tone="safe"
        >
          <ResourceList
            title="Broker 列表"
            count={brokers.length}
            empty="尚无 Broker（检查 Meta NodeStore / OM_CONSOLE_BROKER_ADMIN）。"
          >
            <table className="obs-table">
              <thead>
                <tr>
                  <th>broker</th>
                  <th>addr</th>
                  <th>status</th>
                  <th>health</th>
                  <th>Admin</th>
                </tr>
              </thead>
              <tbody>
                {brokers.map((id) => {
                  const node = topoBrokers.find((n) => n.id === id);
                  return (
                    <tr
                      key={id}
                      className={clickableRowClass(brokerId === id)}
                      onClick={() => setBrokerId(id)}
                    >
                      <td>{id}</td>
                      <td>{node?.addr || "—"}</td>
                      <td>{node?.status || "—"}</td>
                      <td>
                        {node?.healthOk === true ? (
                          <span className="badge ok">ok</span>
                        ) : node?.healthOk === false ? (
                          <span className="badge bad">fail</span>
                        ) : (
                          "—"
                        )}
                      </td>
                      <td>{mapped.includes(id) ? "已映射" : "无映射"}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </ResourceList>
          <div className="actions">
            <button
              type="button"
              className="secondary"
              disabled={observeBusy || !mappedOk}
              onClick={() => void loadObserve()}
            >
              {observeBusy ? "刷新中…" : "刷新选中节点"}
            </button>
          </div>
          {observeErr && <p className="error">{observeErr}</p>}
          {!mappedOk && brokerId && (
            <p className="muted ops-hint">当前节点无 Admin 映射，无法拉计数。</p>
          )}
          {observe && mappedOk && (
            <>
              <h3 className="obs-sub">
                {brokerId} · {new Date(observe.atMs).toLocaleTimeString()}
              </h3>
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
                  <span className="muted">Owned</span>
                  <strong>{numField(observe.stats, statsKeys.OWNED)}</strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">Topics</span>
                  <strong>{numField(observe.stats, statsKeys.TOPICS)}</strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">Produce ok/err</span>
                  <strong>
                    {numField(observe.stats, statsKeys.PRODUCE_OK)}/
                    {numField(observe.stats, statsKeys.PRODUCE_ERR)}
                  </strong>
                </div>
                <div className="obs-kpi">
                  <span className="muted">NotOwner</span>
                  <strong>{numField(observe.stats, statsKeys.NOT_OWNER)}</strong>
                </div>
              </div>
              <h3 className="obs-sub">密度告警</h3>
              {observe.alerts.length === 0 ? (
                <p className="muted">当前无告警</p>
              ) : (
                <ul className="obs-alerts">
                  {observe.alerts.map((a, i) => (
                    <li key={`${a[alertKeys.AT]}-${i}`}>
                      <span className="badge warn">alert</span>{" "}
                      {String(a[alertKeys.BROKER] ?? "")} · topics=
                      {String(a[alertKeys.TOPICS] ?? "")} · {String(a[alertKeys.MESSAGE] ?? "")}
                    </li>
                  ))}
                </ul>
              )}
            </>
          )}
        </OpsSection>
      );
      break;
    case "tenant": {
      const selectedTenant = allTenants.find((t) => t.name === selTenant);
      panel = (
        <OpsSection
          title="租户"
          blurb="点选查看详情；新建 / 编辑在弹出层完成。Namespace 挂在租户下。"
          tone="write"
        >
          <ResourceList
            title="租户列表"
            count={allTenants.length}
            empty="尚无租户。点「新建」创建。"
            actions={
              <button
                type="button"
                disabled={busy || !has(capability.TENANTS) || !anyMapped}
                onClick={() => {
                  setSelTenant(null);
                  setTenant("");
                  setTenantForm(EMPTY_TENANT);
                  openOp("tenant-create");
                }}
              >
                新建
              </button>
            }
          >
            <table className="obs-table">
              <thead>
                <tr>
                  <th>名称</th>
                  <th>管理员角色</th>
                  <th>允许集群</th>
                  <th>配额(字节)</th>
                </tr>
              </thead>
              <tbody>
                {allTenants.map((row) => (
                  <tr
                    key={row.name}
                    className={clickableRowClass(selTenant === row.name)}
                    onClick={() => pickTenant(row)}
                  >
                    <td>{row.name}</td>
                    <td>{listToCsv(row.value?.[tenantFields.ADMIN_ROLES]) || "—"}</td>
                    <td>{listToCsv(row.value?.[tenantFields.ALLOWED_CLUSTERS]) || "—"}</td>
                    <td>
                      {row.value?.[tenantFields.RESOURCE_QUOTA_BYTES] == null
                        ? "—"
                        : String(row.value[tenantFields.RESOURCE_QUOTA_BYTES])}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </ResourceList>
          <DetailPane
            empty={!selectedTenant}
            title={`详情：${selectedTenant?.name ?? ""}`}
            fields={
              selectedTenant
                ? [
                    { label: "名称", value: selectedTenant.name },
                    {
                      label: "管理员角色",
                      value: listToCsv(selectedTenant.value?.[tenantFields.ADMIN_ROLES]) || "—",
                    },
                    {
                      label: "允许集群",
                      value:
                        listToCsv(selectedTenant.value?.[tenantFields.ALLOWED_CLUSTERS]) || "—",
                    },
                    {
                      label: "配额(字节)",
                      value:
                        selectedTenant.value?.[tenantFields.RESOURCE_QUOTA_BYTES] == null
                          ? "不限"
                          : String(selectedTenant.value[tenantFields.RESOURCE_QUOTA_BYTES]),
                    },
                    {
                      label: "下属 Namespace",
                      value: String(
                        allNamespaces.filter((n) => n.tenant === selectedTenant.name).length,
                      ),
                    },
                  ]
                : undefined
            }
            actions={
              selectedTenant ? (
                <>
                  <button
                    type="button"
                    disabled={busy || !has(capability.TENANTS) || !anyMapped}
                    onClick={() => {
                      pickTenant(selectedTenant);
                      openOp("tenant-edit");
                    }}
                  >
                    编辑
                  </button>
                  <button
                    type="button"
                    className="danger"
                    disabled={busy || !has(capability.TENANTS) || !anyMapped}
                    onClick={() => {
                      pickTenant(selectedTenant);
                      openOp("tenant-delete");
                    }}
                  >
                    删除
                  </button>
                  <button
                    type="button"
                    className="danger"
                    disabled={busy || !has(capability.TENANTS) || !anyMapped}
                    onClick={() => {
                      pickTenant(selectedTenant);
                      openOp("tenant-delete-force");
                    }}
                  >
                    强制删除
                  </button>
                </>
              ) : null
            }
          />
          {selectedTenant && (
            <ResourceList
              title={`${selectedTenant.name} 下的 Namespace`}
              count={allNamespaces.filter((n) => n.tenant === selectedTenant.name).length}
              empty="该租户还没有 Namespace，到 Namespace 页创建。"
            >
              <table className="obs-table">
                <thead>
                  <tr>
                    <th>ns</th>
                    <th>保留(ms)</th>
                    <th>积压上限</th>
                  </tr>
                </thead>
                <tbody>
                  {allNamespaces
                    .filter((n) => n.tenant === selectedTenant.name)
                    .map((row) => (
                      <tr key={`${row.tenant}/${row.ns}`}>
                        <td>
                          {row.tenant}/{row.ns}
                        </td>
                        <td>{String(row.policy?.[nsPolicyMeta.RETENTION_MS] ?? 0)}</td>
                        <td>{String(row.policy?.[nsPolicyMeta.BACKLOG_BYTES] ?? 0)}</td>
                      </tr>
                    ))}
                </tbody>
              </table>
            </ResourceList>
          )}
        </OpsSection>
      );
      break;
    }
    case "namespace": {
      const selectedNs = allNamespaces.find((n) => `${n.tenant}/${n.ns}` === selNs);
      panel = (
        <OpsSection
          title="Namespace 策略"
          blurb="点选查看详情；新建 / 编辑策略在弹出层。0 = 不限 / 集群默认。"
          tone="write"
        >
          <ResourceList
            title="Namespace 列表"
            count={allNamespaces.length}
            empty="尚无 Namespace。点「新建」创建（须先有租户）。"
            actions={
              <button
                type="button"
                disabled={busy || !has(capability.NAMESPACES_FULL) || !anyMapped}
                onClick={() => {
                  setSelNs(null);
                  setNs(DEFAULT_NS);
                  setPolicyForm(EMPTY_POLICY);
                  openOp("ns-create");
                }}
              >
                新建
              </button>
            }
          >
            <table className="obs-table">
              <thead>
                <tr>
                  <th>tenant/ns</th>
                  <th>保留(ms)</th>
                  <th>积压上限</th>
                  <th>E/Qw/Qa</th>
                </tr>
              </thead>
              <tbody>
                {allNamespaces.map((row) => (
                  <tr
                    key={`${row.tenant}/${row.ns}`}
                    className={clickableRowClass(selNs === `${row.tenant}/${row.ns}`)}
                    onClick={() => pickNs(row)}
                  >
                    <td>
                      {row.tenant}/{row.ns}
                    </td>
                    <td>{String(row.policy?.[nsPolicyMeta.RETENTION_MS] ?? 0)}</td>
                    <td>{String(row.policy?.[nsPolicyMeta.BACKLOG_BYTES] ?? 0)}</td>
                    <td>
                      {String(row.policy?.[nsPolicyMeta.PERSISTENCE_E] ?? 0)}/
                      {String(row.policy?.[nsPolicyMeta.PERSISTENCE_QW] ?? 0)}/
                      {String(row.policy?.[nsPolicyMeta.PERSISTENCE_QA] ?? 0)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </ResourceList>
          <DetailPane
            empty={!selectedNs}
            title={`详情：${selectedNs ? `${selectedNs.tenant}/${selectedNs.ns}` : ""}`}
            fields={
              selectedNs
                ? [
                    { label: "tenant/ns", value: `${selectedNs.tenant}/${selectedNs.ns}` },
                    {
                      label: "保留(ms)",
                      value: String(selectedNs.policy?.[nsPolicyMeta.RETENTION_MS] ?? 0),
                    },
                    {
                      label: "TTL(ms)",
                      value: String(selectedNs.policy?.[nsPolicyMeta.TTL_MS] ?? 0),
                    },
                    {
                      label: "积压上限",
                      value: String(selectedNs.policy?.[nsPolicyMeta.BACKLOG_BYTES] ?? 0),
                    },
                    {
                      label: "发布速率",
                      value: `${selectedNs.policy?.[nsPolicyMeta.PUBLISH_RATE_MSG] ?? 0} msg/s · ${selectedNs.policy?.[nsPolicyMeta.PUBLISH_RATE_BYTE] ?? 0} B`,
                    },
                    {
                      label: "分发速率",
                      value: `${selectedNs.policy?.[nsPolicyMeta.DISPATCH_RATE_MSG] ?? 0} msg/s`,
                    },
                    {
                      label: "Persistence",
                      value: `E=${selectedNs.policy?.[nsPolicyMeta.PERSISTENCE_E] ?? 0} Qw=${selectedNs.policy?.[nsPolicyMeta.PERSISTENCE_QW] ?? 0} Qa=${selectedNs.policy?.[nsPolicyMeta.PERSISTENCE_QA] ?? 0}`,
                    },
                    {
                      label: "最少节点",
                      value: `broker ${selectedNs.policy?.[nsPolicyMeta.MIN_BROKERS] ?? 1} · bookie ${selectedNs.policy?.[nsPolicyMeta.MIN_BOOKIES] ?? 1}`,
                    },
                    {
                      label: "隔离组",
                      value: String(selectedNs.policy?.[nsPolicyMeta.ISOLATION_GROUP] || "—"),
                    },
                  ]
                : undefined
            }
            actions={
              selectedNs ? (
                <>
                  <button
                    type="button"
                    disabled={busy || !has(capability.NAMESPACES_FULL) || !anyMapped}
                    onClick={() => {
                      pickNs(selectedNs);
                      openOp("ns-edit");
                    }}
                  >
                    编辑策略
                  </button>
                  <button
                    type="button"
                    className="danger"
                    disabled={busy || !has(capability.NAMESPACES_FULL) || !anyMapped}
                    onClick={() => {
                      pickNs(selectedNs);
                      openOp("ns-delete");
                    }}
                  >
                    删除
                  </button>
                  <button
                    type="button"
                    className="danger"
                    disabled={busy || !has(capability.NAMESPACES_FULL) || !anyMapped}
                    onClick={() => {
                      pickNs(selectedNs);
                      openOp("ns-delete-force");
                    }}
                  >
                    强制删除
                  </button>
                </>
              ) : null
            }
          />
        </OpsSection>
      );
      break;
    }
    case "bundle":
      panel = (
        <OpsSection
          title="Bundle 归属"
          blurb="点选查看详情；Load / Unload / standby / promote 均在弹出层确认。"
          tone="danger"
        >
          <ResourceList
            title="Bundle 列表"
            count={allBundles.length}
            empty="尚无 ownership 记录（未 Acquire 的 bundle 不会出现）。"
          >
            <table className="obs-table">
              <thead>
                <tr>
                  <th>tenant/ns</th>
                  <th>bundle</th>
                  <th>owner</th>
                  <th>lease</th>
                  <th>standby</th>
                </tr>
              </thead>
              <tbody>
                {allBundles.map((row) => (
                  <tr
                    key={`${row.tenant}/${row.ns}/${row.bundle}`}
                    className={clickableRowClass(
                      selBundle === `${row.tenant}/${row.ns}/${row.bundle}`,
                    )}
                    onClick={() => pickBundle(row)}
                  >
                    <td>
                      {row.tenant}/{row.ns}
                    </td>
                    <td>{row.bundle}</td>
                    <td>{row.owner || "—"}</td>
                    <td>
                      {row.leaseAlive ? (
                        <span className="badge ok">alive</span>
                      ) : (
                        <span className="badge gap">expired</span>
                      )}
                    </td>
                    <td>{row.standby?.brokerId || "—"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </ResourceList>
          <DetailPane
            empty={!selectedBundle}
            title={`详情：${selBundle ?? ""}`}
            fields={
              selectedBundle
                ? [
                    {
                      label: "tenant/ns",
                      value: `${selectedBundle.tenant}/${selectedBundle.ns}`,
                    },
                    { label: "bundle", value: selectedBundle.bundle },
                    { label: "owner", value: selectedBundle.owner || "—" },
                    {
                      label: "lease",
                      value: selectedBundle.leaseAlive ? (
                        <span className="badge ok">alive</span>
                      ) : (
                        <span className="badge gap">expired</span>
                      ),
                    },
                    {
                      label: "standby",
                      value: selectedBundle.standby?.brokerId || "—",
                    },
                  ]
                : undefined
            }
            actions={
              selectedBundle ? (
                <>
                  <button
                    type="button"
                    disabled={busy || !has(capability.LOAD)}
                    onClick={() => openOp("bundle-load")}
                  >
                    Load
                  </button>
                  <button
                    type="button"
                    disabled={busy || !has(capability.ASSIGN_STANDBY)}
                    onClick={() => openOp("bundle-standby")}
                  >
                    Assign standby
                  </button>
                  <button
                    type="button"
                    className="danger"
                    disabled={busy || !has(capability.UNLOAD) || !selectedBundle.owner}
                    onClick={() => openOp("bundle-unload")}
                  >
                    Unload
                  </button>
                  <button
                    type="button"
                    className="danger"
                    disabled={
                      busy || !has(capability.PROMOTE) || !selectedBundle.standby?.brokerId
                    }
                    onClick={() => openOp("bundle-promote")}
                  >
                    Promote
                  </button>
                </>
              ) : null
            }
          />
        </OpsSection>
      );
      break;
    case "topic":
      panel = (
        <OpsSection
          title="Topic"
          blurb="列表仅摘要（链长 + open）；Stats=运维汇总，Internal=按需拉全链（对齐 Pulsar）。"
          tone="write"
        >
          <ResourceList
            title="Topic 列表"
            count={allTopics.length}
            empty="尚无 topic Index。点「新建」创建，或 produce 后出现。"
            actions={
              <button
                type="button"
                disabled={busy || !has(capability.TOPIC_CRUD) || !anyMapped}
                onClick={() => {
                  setSelTopic(null);
                  setTopic(`${DEFAULT_TENANT}/${DEFAULT_NS}/demo`);
                  openOp("topic-create");
                }}
              >
                新建
              </button>
            }
          >
            <table className="obs-table">
              <thead>
                <tr>
                  <th>topic</th>
                  <th>bundle</th>
                  <th>owner</th>
                  <th>链长</th>
                  <th>open</th>
                </tr>
              </thead>
              <tbody>
                {allTopics.map((row) => (
                  <tr
                    key={row.topic}
                    className={clickableRowClass(selTopic === row.topic)}
                    onClick={() => pickTopic(row)}
                  >
                    <td>{row.topic}</td>
                    <td className="mono">{row.bundle || "—"}</td>
                    <td>{row.owner || "—"}</td>
                    <td>{row.ledgerCount ?? 0}</td>
                    <td>{row.openLedgerId ?? "—"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </ResourceList>
          <DetailPane
            empty={!selectedTopic}
            title={`详情：${selectedTopic?.topic ?? ""}`}
            fields={
              selectedTopic
                ? [
                    { label: "topic", value: selectedTopic.topic },
                    { label: "tenant", value: selectedTopic.tenant || "—" },
                    { label: "namespace", value: selectedTopic.ns || "—" },
                    { label: "bundle", value: selectedTopic.bundle || "—" },
                    { label: "owner", value: selectedTopic.owner || topicOwner || "—" },
                    {
                      label: "链长",
                      value: String(selectedTopic.ledgerCount ?? 0),
                    },
                    {
                      label: "open ledger",
                      value: selectedTopic.openLedgerId ?? "—",
                    },
                    {
                      label: "ledger 链",
                      value: (
                        <LedgerChainList
                          ids={
                            topicChain?.topic === selectedTopic.topic
                              ? topicChain.ids
                              : []
                          }
                          openId={selectedTopic.openLedgerId ?? null}
                          onSelect={openOrphanOps}
                          emptyHint="未加载 · 点 Internal 按需拉取"
                        />
                      ),
                    },
                  ]
                : undefined
            }
            actions={
              selectedTopic ? (
                <>
                  <button
                    type="button"
                    disabled={busy || !has(capability.TOPIC_STATS) || !anyMapped}
                    onClick={() => openOp("topic-stats")}
                  >
                    Stats
                  </button>
                  <button
                    type="button"
                    disabled={busy || !has(capability.TOPIC_STATS) || !anyMapped}
                    onClick={() => openOp("topic-internal")}
                  >
                    Internal
                  </button>
                  <button
                    type="button"
                    disabled={busy || !has(capability.TOPIC_PARTITIONS) || !anyMapped}
                    onClick={() => openOp("topic-partitions")}
                  >
                    分区
                  </button>
                  <button
                    type="button"
                    className="danger"
                    disabled={busy || !has(capability.TOPIC_CRUD) || !anyMapped}
                    onClick={() => openOp("topic-delete")}
                  >
                    删除
                  </button>
                  <button
                    type="button"
                    className="danger"
                    disabled={busy || !has(capability.TOPIC_CRUD) || !anyMapped}
                    onClick={() => openOp("topic-delete-force")}
                  >
                    强制删除
                  </button>
                </>
              ) : null
            }
          />
        </OpsSection>
      );
      break;
    case "orphan": {
      const selectedOrphan = orphanRows.find((r) => String(r.id) === ledgerId);
      panel = (
        <OpsSection
          title="Orphan"
          blurb="MarkOrphan 运维面（非资源目录）。Topic 链见 Internal；点 id 可跳到此页强制删除。"
          tone="danger"
        >
          <ResourceList
            title="Orphan 列表"
            count={orphanRows.length}
            empty="当前无 MarkOrphan（也无从 Topic 链点入的 id）。"
            actions={
              <button
                type="button"
                className="secondary"
                disabled={busy || !has(capability.LEDGER_ORPHANS) || !anyMapped}
                onClick={() => openOp("ledger-refresh")}
              >
                刷新
              </button>
            }
          >
            <table className="obs-table">
              <thead>
                <tr>
                  <th>ledger id</th>
                  <th>来源</th>
                  <th>topic 提示</th>
                </tr>
              </thead>
              <tbody>
                {orphanRows.map((row) => (
                  <tr
                    key={row.id}
                    className={clickableRowClass(ledgerId === String(row.id))}
                    onClick={() => setLedgerId(String(row.id))}
                  >
                    <td>{row.id}</td>
                    <td>
                      {row.source === "orphan" ? (
                        <span className="badge bad">orphan</span>
                      ) : (
                        <span className="badge warn">selected</span>
                      )}
                    </td>
                    <td>{row.topicHint}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </ResourceList>
          <DetailPane
            empty={!selectedOrphan}
            title={`详情：ledger ${selectedOrphan?.id ?? ""}`}
            fields={
              selectedOrphan
                ? [
                    { label: "ledger id", value: String(selectedOrphan.id) },
                    {
                      label: "来源",
                      value:
                        selectedOrphan.source === "orphan" ? (
                          <span className="badge bad">orphan</span>
                        ) : (
                          <span className="badge warn">Topic 链点入</span>
                        ),
                    },
                    { label: "topic 提示", value: selectedOrphan.topicHint },
                  ]
                : undefined
            }
            actions={
              selectedOrphan ? (
                <button
                  type="button"
                  className="danger"
                  disabled={busy || !has(capability.LEDGER_DELETE) || !anyMapped}
                  onClick={() => openOp("ledger-delete")}
                >
                  强制删除
                </button>
              ) : null
            }
          />
        </OpsSection>
      );
      break;
    }
    case "node": {
      const selectedNode = brokerId
        ? topoBrokers.find((n) => n.id === brokerId)
        : undefined;
      panel = (
        <OpsSection
          title="节点生命周期"
          blurb="点选 Broker 查看详情；Drain / scale-in-check 在弹出层确认。"
          tone="danger"
        >
          <ResourceList
            title="Broker 列表"
            count={brokers.length}
            empty="尚无 Broker 映射。"
          >
            <table className="obs-table">
              <thead>
                <tr>
                  <th>brokerId</th>
                  <th>addr</th>
                  <th>status</th>
                  <th>Admin</th>
                </tr>
              </thead>
              <tbody>
                {brokers.map((id) => {
                  const node = topoBrokers.find((n) => n.id === id);
                  return (
                    <tr
                      key={id}
                      className={clickableRowClass(brokerId === id)}
                      onClick={() => setBrokerId(id)}
                    >
                      <td>{id}</td>
                      <td>{node?.addr || "—"}</td>
                      <td>{node?.status || "—"}</td>
                      <td>{mapped.includes(id) ? "已映射" : "无映射"}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </ResourceList>
          <DetailPane
            empty={!brokerId}
            title={`详情：${brokerId || ""}`}
            fields={
              brokerId
                ? [
                    { label: "brokerId", value: brokerId },
                    { label: "addr", value: selectedNode?.addr || "—" },
                    { label: "status", value: selectedNode?.status || "—" },
                    {
                      label: "Admin",
                      value: mapped.includes(brokerId) ? "已映射" : "无映射",
                    },
                  ]
                : undefined
            }
            actions={
              brokerId ? (
                <>
                  <button
                    type="button"
                    disabled={busy || !has(capability.SCALE_IN_CHECK)}
                    onClick={() => openOp("node-scale-in")}
                  >
                    Scale-in check
                  </button>
                  <button
                    type="button"
                    className="danger"
                    disabled={busy || !has(capability.DRAIN) || !mappedOk}
                    onClick={() => openOp("node-drain")}
                  >
                    Drain
                  </button>
                </>
              ) : null
            }
          />
        </OpsSection>
      );
      break;
    }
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
                <span className="admin-nav-label">
                  {item.label}
                  {navCount(item.id) != null && (
                    <span className="admin-nav-count">{navCount(item.id)}</span>
                  )}
                </span>
                <span className="muted admin-nav-hint">{item.hint}</span>
              </button>
            </li>
          ))}
        </ul>
      </nav>

      <div className="admin-main">
        <div className="panel admin-target">
          <div className="admin-target-row">
            <div>
              <h2 style={{ margin: 0 }}>
                {active.label} {toneBadge(active.tone)}
              </h2>
              <p className="muted" style={{ margin: "0.25rem 0 0" }}>
                列表点选看详情；所有写操作与危险操作在弹出层完成。
              </p>
            </div>
            <button
              className="secondary"
              type="button"
              onClick={() => {
                void refreshCaps();
                void loadCatalog();
              }}
            >
              刷新目录
            </button>
          </div>
          {brokerScoped(nav) && (
            <FieldRow>
              <div className="field">
                <label>目标 Broker</label>
                <select value={brokerId} onChange={(e) => setBrokerId(e.target.value)}>
                  {brokers.length === 0 && <option value="">（无映射）</option>}
                  {brokers.map((b) => (
                    <option key={b} value={b}>
                      {b}
                      {mapped.includes(b) ? "" : " · 无 Admin 映射"}
                    </option>
                  ))}
                </select>
              </div>
            </FieldRow>
          )}
          {brokerScoped(nav) && !mappedOk && brokerId && (
            <p className="error" style={{ marginBottom: 0 }}>
              当前 broker 未出现在 OM_CONSOLE_BROKER_ADMIN；Admin 反代会失败。
            </p>
          )}
        </div>

        {panel}
      </div>

      <aside className="admin-aside">
        <div className="panel admin-out sticky">
          <h2>
            调用结果
            {lastLabel ? <span className="badge gap">{lastLabel}</span> : null}
            {busy ? <span className="badge warn">执行中</span> : null}
          </h2>
          {err && <p className="error">{err}</p>}
          <pre className="pre admin-pre">{out || "点选资源并执行后，响应显示在这里。"}</pre>
        </div>
      </aside>

      {opSheet === "tenant-create" || opSheet === "tenant-edit" ? (
        <Modal
          title={opSheet === "tenant-create" ? "新建租户" : `编辑租户：${tenant}`}
          tone="write"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="保存"
              busyLabel="保存中…"
              disabled={!has(capability.TENANTS) || !anyMapped || !tenant.trim()}
              onConfirm={() =>
                void run({
                  label: "保存租户",
                  path: `/admin/v1/tenants/${encodeURIComponent(tenant.trim())}`,
                  init: jsonPutObj(tenantToBody(tenantForm)),
                  broker: hop(null),
                })
              }
            />
          }
        >
          <FieldRow>
            <div className="field">
              <label>租户名</label>
              <input
                value={tenant}
                onChange={(e) => setTenant(e.target.value)}
                placeholder={DEFAULT_TENANT}
                disabled={opSheet === "tenant-edit"}
              />
            </div>
            <div className="field grow">
              <label>管理员角色（逗号分隔）</label>
              <input
                value={tenantForm.adminRoles}
                onChange={(e) => setTenantField("adminRoles", e.target.value)}
                placeholder="admin, ops"
              />
            </div>
          </FieldRow>
          <FieldRow>
            <div className="field grow">
              <label>允许集群（逗号分隔）</label>
              <input
                value={tenantForm.allowedClusters}
                onChange={(e) => setTenantField("allowedClusters", e.target.value)}
                placeholder="cluster-a"
              />
            </div>
            <div className="field">
              <label>资源配额（字节，空=不限）</label>
              <input
                type="number"
                value={tenantForm.resourceQuotaBytes}
                onChange={(e) => setTenantField("resourceQuotaBytes", e.target.value)}
                placeholder="留空表示不设"
              />
            </div>
          </FieldRow>
        </Modal>
      ) : null}

      {opSheet === "tenant-delete" || opSheet === "tenant-delete-force" ? (
        <Modal
          title={opSheet === "tenant-delete" ? "删除租户" : "强制删除租户"}
          tone="danger"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="确认删除"
              danger
              disabled={!has(capability.TENANTS) || !anyMapped || !tenant.trim()}
              onConfirm={() =>
                void run({
                  label:
                    opSheet === "tenant-delete" ? "delete tenant" : "delete tenant force",
                  path:
                    opSheet === "tenant-delete"
                      ? `/admin/v1/tenants/${encodeURIComponent(tenant.trim())}`
                      : `/admin/v1/tenants/${encodeURIComponent(tenant.trim())}?force=true`,
                  init: { method: "DELETE" },
                  broker: hop(null),
                })
              }
            />
          }
        >
          <p>
            {opSheet === "tenant-delete"
              ? `删除空租户 ${tenant}。若仍有 Namespace / Topic / Ownership，Broker 返回 409。`
              : `强制删除 ${tenant}：级联删 Topic（force）、Ownership、Namespace 策略后再删租户。不可恢复。`}
          </p>
        </Modal>
      ) : null}

      {opSheet === "ns-create" || opSheet === "ns-edit" ? (
        <Modal
          title={
            opSheet === "ns-create"
              ? "新建 Namespace 策略"
              : `编辑策略：${tenant}/${ns}`
          }
          tone="write"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="保存策略"
              busyLabel="保存中…"
              disabled={
                !has(capability.NAMESPACES_FULL) ||
                !anyMapped ||
                !tenant.trim() ||
                !ns.trim() ||
                persistenceError(policyForm) != null
              }
              onConfirm={() => {
                const pe = persistenceError(policyForm);
                if (pe) {
                  setErr(pe);
                  return;
                }
                void run({
                  label: "保存 namespace",
                  path: `/admin/v1/namespaces/${encodeURIComponent(tenant.trim())}/${encodeURIComponent(ns.trim())}`,
                  init: jsonPutObj(policyToAdminBody(policyForm)),
                  broker: hop(null),
                });
              }}
            />
          }
        >
          <FieldRow>
            <div className="field">
              <label>所属租户</label>
              <select
                value={tenant}
                onChange={(e) => setTenant(e.target.value)}
                disabled={opSheet === "ns-edit"}
              >
                {allTenants.length === 0 && <option value={tenant}>{tenant}</option>}
                {allTenants.map((t) => (
                  <option key={t.name} value={t.name}>
                    {t.name}
                  </option>
                ))}
              </select>
            </div>
            <div className="field">
              <label>namespace 短名</label>
              <input
                value={ns}
                onChange={(e) => setNs(e.target.value)}
                placeholder={DEFAULT_NS}
                disabled={opSheet === "ns-edit"}
              />
            </div>
          </FieldRow>
          <FieldRow>
            <div className="field">
              <label>保留时间 retentionMs</label>
              <input
                type="number"
                value={policyForm.retentionMs}
                onChange={(e) => setPolicyField("retentionMs", e.target.value)}
              />
            </div>
            <div className="field">
              <label>消息 TTL ttlMs</label>
              <input
                type="number"
                value={policyForm.ttlMs}
                onChange={(e) => setPolicyField("ttlMs", e.target.value)}
              />
            </div>
            <div className="field">
              <label>积压上限 backlogBytes</label>
              <input
                type="number"
                value={policyForm.backlogBytes}
                onChange={(e) => setPolicyField("backlogBytes", e.target.value)}
              />
            </div>
          </FieldRow>
          <FieldRow>
            <div className="field">
              <label>发布速率 msg/s</label>
              <input
                type="number"
                value={policyForm.publishRateMsg}
                onChange={(e) => setPolicyField("publishRateMsg", e.target.value)}
              />
            </div>
            <div className="field">
              <label>单条上限 bytes</label>
              <input
                type="number"
                value={policyForm.publishRateByte}
                onChange={(e) => setPolicyField("publishRateByte", e.target.value)}
              />
            </div>
            <div className="field">
              <label>分发速率 msg/s</label>
              <input
                type="number"
                value={policyForm.dispatchRateMsg}
                onChange={(e) => setPolicyField("dispatchRateMsg", e.target.value)}
              />
            </div>
          </FieldRow>
          <FieldRow>
            <div className="field narrow">
              <label>Persistence E</label>
              <input
                type="number"
                min={0}
                value={policyForm.persistenceE}
                onChange={(e) => setPolicyField("persistenceE", e.target.value)}
              />
            </div>
            <div className="field narrow">
              <label>Qw</label>
              <input
                type="number"
                min={0}
                value={policyForm.persistenceQw}
                onChange={(e) => setPolicyField("persistenceQw", e.target.value)}
              />
            </div>
            <div className="field narrow">
              <label>Qa</label>
              <input
                type="number"
                min={0}
                value={policyForm.persistenceQa}
                onChange={(e) => setPolicyField("persistenceQa", e.target.value)}
              />
            </div>
            <div className="field narrow">
              <label>最少 Broker</label>
              <input
                type="number"
                value={policyForm.minBrokers}
                onChange={(e) => setPolicyField("minBrokers", e.target.value)}
              />
            </div>
            <div className="field narrow">
              <label>最少 Bookie</label>
              <input
                type="number"
                value={policyForm.minBookies}
                onChange={(e) => setPolicyField("minBookies", e.target.value)}
              />
            </div>
            <div className="field">
              <label>隔离组</label>
              <input
                value={policyForm.isolationGroup}
                onChange={(e) => setPolicyField("isolationGroup", e.target.value)}
                placeholder="可选"
              />
            </div>
          </FieldRow>
          <p className={persistenceError(policyForm) ? "error ops-hint" : "muted ops-hint"}>
            {persistenceError(policyForm) ??
              "Persistence：须 E ≥ Qw ≥ Qa ≥ 1；或三项全 0 表示用 Broker 进程默认（本环境 3/3/2）。"}
          </p>
        </Modal>
      ) : null}

      {opSheet === "ns-delete" || opSheet === "ns-delete-force" ? (
        <Modal
          title={opSheet === "ns-delete" ? "删除 Namespace" : "强制删除 Namespace"}
          tone="danger"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="确认删除"
              danger
              disabled={
                !has(capability.NAMESPACES_FULL) ||
                !anyMapped ||
                !tenant.trim() ||
                !ns.trim()
              }
              onConfirm={() =>
                void run({
                  label:
                    opSheet === "ns-delete" ? "delete namespace" : "delete namespace force",
                  path:
                    opSheet === "ns-delete"
                      ? `/admin/v1/namespaces/${encodeURIComponent(tenant.trim())}/${encodeURIComponent(ns.trim())}`
                      : `/admin/v1/namespaces/${encodeURIComponent(tenant.trim())}/${encodeURIComponent(ns.trim())}?force=true`,
                  init: { method: "DELETE" },
                  broker: hop(null),
                })
              }
            />
          }
        >
          <p>
            {opSheet === "ns-delete"
              ? `删除空 Namespace ${tenant}/${ns}。若仍有 Topic / Ownership，Broker 返回 409。`
              : `强制删除 ${tenant}/${ns}：级联删 Topic（force）、Ownership 后再删策略。不可恢复。`}
          </p>
        </Modal>
      ) : null}

      {opSheet === "bundle-load" || opSheet === "bundle-standby" ? (
        <Modal
          title={opSheet === "bundle-load" ? "Load Bundle" : "Assign standby"}
          tone="write"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="确认"
              disabled={
                !loadTarget ||
                (opSheet === "bundle-load"
                  ? !has(capability.LOAD)
                  : !has(capability.ASSIGN_STANDBY))
              }
              onConfirm={() => {
                if (opSheet === "bundle-load") {
                  // Any mapped hop + ?broker= → peer Admin HTTP forward (design/05).
                  const base = bundleActionPath(tenant, ns, bundle, "load");
                  void run({
                    label: "load",
                    path: `${base}?broker=${encodeURIComponent(loadTarget)}`,
                    init: { method: "POST" },
                    broker: hop(null),
                  });
                } else {
                  void run({
                    label: "assign-standby",
                    path: bundleActionPath(tenant, ns, bundle, "assign-standby"),
                    init: { method: "POST" },
                    broker: loadTarget,
                  });
                }
              }}
            />
          }
        >
          <p className="muted">
            Bundle：{tenant}/{ns}/{bundle}
          </p>
          <FieldRow>
            <div className="field grow">
              <label>目标 Broker</label>
              <select value={loadTarget} onChange={(e) => setLoadTarget(e.target.value)}>
                <option value="">（选 Broker）</option>
                {mapped.map((b) => (
                  <option key={b} value={b}>
                    {b}
                  </option>
                ))}
              </select>
            </div>
          </FieldRow>
        </Modal>
      ) : null}

      {opSheet === "bundle-unload" ? (
        <Modal
          title="Unload Bundle"
          tone="danger"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="确认 Unload"
              danger
              disabled={!has(capability.UNLOAD) || !selectedBundle?.owner}
              onConfirm={() =>
                void execute({
                  label: "unload",
                  path: bundleActionPath(tenant, ns, bundle, "unload"),
                  init: { method: "POST" },
                  broker: hop(selectedBundle?.owner),
                })
              }
            />
          }
        >
          <p>
            从 Owner <strong>{selectedBundle?.owner}</strong> 卸载{" "}
            <strong>
              {tenant}/{ns}/{bundle}
            </strong>
            。旧 Owner 将拒写。
          </p>
        </Modal>
      ) : null}

      {opSheet === "bundle-promote" ? (
        <Modal
          title="Promote standby"
          tone="danger"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="确认 Promote"
              danger
              disabled={!has(capability.PROMOTE) || !selectedBundle?.standby?.brokerId}
              onConfirm={() =>
                void execute({
                  label: "promote",
                  path: bundleActionPath(tenant, ns, bundle, "promote"),
                  init: { method: "POST" },
                  broker: hop(selectedBundle?.standby?.brokerId),
                })
              }
            />
          }
        >
          <p>
            将 <strong>{selectedBundle?.standby?.brokerId}</strong> 提升为{" "}
            <strong>
              {tenant}/{ns}/{bundle}
            </strong>{" "}
            Owner。
          </p>
        </Modal>
      ) : null}

      {opSheet === "topic-create" ? (
        <Modal
          title="新建 Topic"
          tone="write"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="PUT topic"
              busyLabel="创建中…"
              disabled={!has(capability.TOPIC_CRUD) || !anyMapped || !topic.trim()}
              onConfirm={() =>
                void run({
                  label: "put topic",
                  path: `/admin/v1/topics/${topic.trim()}`,
                  init: { method: "PUT" },
                  broker: hop(null),
                })
              }
            />
          }
        >
          <FieldRow>
            <div className="field grow">
              <label>topic（tenant/ns/name）</label>
              <input value={topic} onChange={(e) => setTopic(e.target.value)} />
            </div>
          </FieldRow>
        </Modal>
      ) : null}

      {opSheet === "topic-stats" ? (
        <Modal
          title="Topic stats"
          tone="safe"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="查询"
              busyLabel="查询中…"
              disabled={!has(capability.TOPIC_STATS) || !anyMapped}
              onConfirm={() =>
                void run({
                  label: "topic stats",
                  path: `/admin/v1/topics/${topic}/stats`,
                  broker: hop(selectedTopic?.owner),
                })
              }
            />
          }
        >
          <p className="muted">
            运维摘要（owner / 链长 / open LAC / load）— 不含全量 ledger 列表。Topic：
            <strong>{topic}</strong>
          </p>
        </Modal>
      ) : null}

      {opSheet === "topic-internal" ? (
        <Modal
          title="Topic internalStats"
          tone="safe"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="拉取链"
              busyLabel="拉取中…"
              disabled={!has(capability.TOPIC_STATS) || !anyMapped}
              onConfirm={() => void loadTopicInternal(topic)}
            />
          }
        >
          <p className="muted">
            按需拉取有序 ledger 链（对齐 Pulsar{" "}
            <code>topics stats-internal</code>）。Topic：<strong>{topic}</strong>
          </p>
        </Modal>
      ) : null}

      {opSheet === "topic-partitions" ? (
        <Modal
          title="Ensure partitions"
          tone="write"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="确认"
              disabled={!has(capability.TOPIC_PARTITIONS) || !anyMapped}
              onConfirm={() =>
                void run({
                  label: "ensure partitions",
                  path: `/admin/v1/topics/${topic}/partitions?n=${encodeURIComponent(partitions)}`,
                  init: { method: "PUT" },
                  broker: hop(selectedTopic?.owner),
                })
              }
            />
          }
        >
          <p className="muted">Topic：{topic}</p>
          <FieldRow>
            <div className="field">
              <label>partitions n</label>
              <input value={partitions} onChange={(e) => setPartitions(e.target.value)} />
            </div>
          </FieldRow>
        </Modal>
      ) : null}

      {opSheet === "topic-delete" || opSheet === "topic-delete-force" ? (
        <Modal
          title={opSheet === "topic-delete" ? "删除 Topic" : "强制删除 Topic"}
          tone="danger"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="确认删除"
              danger
              disabled={!has(capability.TOPIC_CRUD) || !anyMapped}
              onConfirm={() =>
                void execute({
                  label: opSheet === "topic-delete" ? "delete topic" : "delete topic force",
                  path:
                    opSheet === "topic-delete"
                      ? `/admin/v1/topics/${topic}`
                      : `/admin/v1/topics/${topic}/force`,
                  init: { method: "DELETE" },
                  broker: hop(selectedTopic?.owner),
                })
              }
            />
          }
        >
          <p>
            {opSheet === "topic-delete"
              ? `关闭开本并删除 Index：${topic}。有链冲突时用强制删除。`
              : `强制删除 ${topic}：剩余 ledger MarkOrphan。不可恢复。`}
          </p>
          <p className="muted">Owner：{selectedTopic?.owner || topicOwner || "—"}</p>
        </Modal>
      ) : null}

      {opSheet === "ledger-refresh" ? (
        <Modal
          title="刷新 Orphan 列表"
          tone="safe"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="刷新"
              busyLabel="刷新中…"
              disabled={!has(capability.LEDGER_ORPHANS) || !anyMapped}
              onConfirm={() => {
                void (async () => {
                  setBusy(true);
                  setErr("");
                  try {
                    const target = hop(null);
                    const body = await adminJson<Record<string, unknown>>(
                      target,
                      paths.LEDGER_ORPHANS,
                    );
                    setOrphans(parseOrphanIds(body));
                    setLastLabel("list orphans");
                    setOut(`via ${target}\n${JSON.stringify(body, null, 2)}`);
                    setOpSheet(null);
                  } catch (e) {
                    setErr(String(e));
                  } finally {
                    setBusy(false);
                  }
                })();
              }}
            />
          }
        >
          <p className="muted">经任一 Broker 的 OL Client 拉取 MarkOrphan 列表。</p>
        </Modal>
      ) : null}

      {opSheet === "ledger-delete" ? (
        <Modal
          title="强制删除 orphan ledger"
          tone="danger"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="确认删除"
              danger
              disabled={!has(capability.LEDGER_DELETE) || !ledgerId.trim() || !anyMapped}
              onConfirm={() =>
                void execute({
                  label: "delete ledger",
                  path: `/admin/v1/ledgers/${encodeURIComponent(ledgerId.trim())}/delete?confirm=delete`,
                  init: { method: "POST" },
                  broker: hop(null),
                })
              }
            />
          }
        >
          <p>
            经 OL Client 删除 ledger <strong>{ledgerId.trim()}</strong>。误删不可恢复。
          </p>
        </Modal>
      ) : null}

      {opSheet === "node-scale-in" ? (
        <Modal
          title="Scale-in check"
          tone="write"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="检查"
              busyLabel="检查中…"
              disabled={!has(capability.SCALE_IN_CHECK)}
              onConfirm={() =>
                void run({
                  label: "scale-in-check",
                  path: `/admin/v1/brokers/scale-in-check?tenant=${encodeURIComponent(tenant)}&ns=${encodeURIComponent(ns)}&after=1`,
                })
              }
            />
          }
        >
          <p className="muted">目标 Broker：{brokerId || "—"}</p>
          <FieldRow>
            <div className="field">
              <label>tenant</label>
              <input value={tenant} onChange={(e) => setTenant(e.target.value)} />
            </div>
            <div className="field">
              <label>namespace</label>
              <input value={ns} onChange={(e) => setNs(e.target.value)} />
            </div>
          </FieldRow>
        </Modal>
      ) : null}

      {opSheet === "node-drain" ? (
        <Modal
          title="Drain Broker"
          tone="danger"
          busy={busy}
          onClose={closeOp}
          footer={
            <ModalActions
              busy={busy}
              onClose={closeOp}
              confirmLabel="确认 Drain"
              danger
              disabled={!has(capability.DRAIN) || !brokerId}
              onConfirm={() =>
                void execute({
                  label: "drain",
                  path: paths.DRAIN,
                  init: { method: "POST" },
                  broker: brokerId,
                })
              }
            />
          }
        >
          <p>
            对 <strong>{brokerId}</strong> 执行 Drain：停止接新连接，卸载 owned bundle。
          </p>
        </Modal>
      ) : null}

      {pending?.danger ? (
        <Modal
          title="确认危险操作"
          tone="danger"
          busy={busy}
          onClose={() => setPending(null)}
          footer={
            <ModalActions
              busy={busy}
              onClose={() => setPending(null)}
              confirmLabel="确认执行"
              danger
              onConfirm={() => void execute(pending)}
            />
          }
        >
          <p className="confirm-title-line">{pending.danger.title}</p>
          <p className="muted">{pending.danger.detail}</p>
          <dl className="confirm-meta">
            <div>
              <dt>Broker</dt>
              <dd>{pending.broker || brokerId || "—"}</dd>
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
        </Modal>
      ) : null}
    </div>
  );
}
