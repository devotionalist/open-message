import { bff } from "./adminKeys";

/** Browser → BFF helpers (Bearer from localStorage). */

const TOKEN_KEY = "om_console_token";
/** Matches local K8s Broker `AUTH_TOKEN` / Console upstream default. */
export const DEFAULT_DEV_TOKEN = "dev-token";

export function getToken(): string {
  return localStorage.getItem(TOKEN_KEY) ?? "";
}

export function setToken(token: string): void {
  if (token) localStorage.setItem(TOKEN_KEY, token);
  else localStorage.removeItem(TOKEN_KEY);
}

/** Ensure a Bearer is stored for local/dev so first paint does not 401 Admin calls. */
export function ensureDevToken(): string {
  const existing = getToken();
  if (existing) return existing;
  setToken(DEFAULT_DEV_TOKEN);
  return DEFAULT_DEV_TOKEN;
}

function authHeaders(): HeadersInit {
  const t = getToken();
  return t ? { Authorization: `Bearer ${t}` } : {};
}

export type TopoNode = {
  id: string;
  kind: string;
  label: string;
  status?: string | null;
  addr?: string | null;
  adminBase?: string | null;
  stats?: Record<string, unknown> | null;
  healthOk?: boolean | null;
  source: string;
};

export type TopoEdge = {
  from: string;
  to: string;
  relation: string;
};

export type Topology = {
  nodes: TopoNode[];
  edges: TopoEdge[];
  generatedAtUnixMs: number;
};

export type Capabilities = {
  implemented: string[];
  gaps: string[];
  brokerAdminMapped: string[];
};

export async function fetchTopology(): Promise<Topology> {
  const r = await fetch("/api/v1/topology", { headers: authHeaders() });
  if (!r.ok) throw new Error(`topology ${r.status}: ${await r.text()}`);
  return r.json();
}

export async function fetchCapabilities(): Promise<Capabilities> {
  const r = await fetch("/api/v1/capabilities", { headers: authHeaders() });
  if (!r.ok) throw new Error(`capabilities ${r.status}: ${await r.text()}`);
  return r.json();
}

export type CatalogTenant = {
  name: string;
  value?: Record<string, unknown> | null;
};

export type CatalogNs = {
  tenant: string;
  ns: string;
  policy?: Record<string, unknown> | null;
};

export type CatalogBundle = {
  tenant: string;
  ns: string;
  bundle: string;
  owner?: string | null;
  ownerAddr?: string | null;
  epoch?: number;
  leaseExpireAt?: number;
  leaseAlive?: boolean;
  standby?: { brokerId?: string; brokerAddr?: string; ready?: boolean } | null;
};

export type CatalogTopic = {
  topic: string;
  tenant: string;
  ns: string;
  name: string;
  /** Hash-range ownership key (design/05). */
  bundle?: string;
  owner?: string | null;
  /** Catalog summary only; full chain via Broker internalStats. */
  ledgerCount?: number;
  openLedgerId?: number | null;
  openStateHint?: string | null;
};

export type Catalog = {
  tenants: CatalogTenant[];
  namespaces: CatalogNs[];
  bundles: CatalogBundle[];
  topics: CatalogTopic[];
  generatedAtUnixMs: number;
  numBundles?: number;
};

export async function fetchCatalog(): Promise<Catalog> {
  const r = await fetch(bff.CATALOG, { headers: authHeaders() });
  if (!r.ok) throw new Error(`catalog ${r.status}: ${await r.text()}`);
  return r.json();
}

export async function adminFetch(
  brokerId: string,
  adminPath: string,
  init?: RequestInit,
): Promise<Response> {
  const path = adminPath.replace(/^\//, "");
  return fetch(`/api/v1/brokers/${encodeURIComponent(brokerId)}/admin/${path}`, {
    ...init,
    headers: {
      ...authHeaders(),
      ...(init?.headers ?? {}),
    },
  });
}

/** GET Admin path and parse JSON; throws on non-2xx. */
export async function adminJson<T>(brokerId: string, adminPath: string): Promise<T> {
  const r = await adminFetch(brokerId, adminPath);
  const text = await r.text();
  if (!r.ok) throw new Error(`${adminPath} ${r.status}: ${text}`);
  return JSON.parse(text) as T;
}

/** GET Admin path as text; throws on non-2xx. */
export async function adminText(brokerId: string, adminPath: string): Promise<string> {
  const r = await adminFetch(brokerId, adminPath);
  const text = await r.text();
  if (!r.ok) throw new Error(`${adminPath} ${r.status}: ${text}`);
  return text;
}
