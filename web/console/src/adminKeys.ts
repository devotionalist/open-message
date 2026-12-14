/** Admin JSON / path / capability tokens (mirrors om-broker keys + om-console capability). */

export const paths = {
  HEALTH: "/admin/v1/health",
  STATS: "/admin/v1/stats",
  METRICS: "/metrics",
  LOAD_ALERTS: "/admin/v1/load/alerts",
  BROKERS: "/admin/v1/brokers",
  LEDGER_ORPHANS: "/admin/v1/ledgers/orphans",
  DRAIN: "/admin/v1/brokers/drain",
} as const;

export const jsonFields = {
  ORPHANS: "orphans",
} as const;

/** Topic `/stats` + `/internalStats` JSON fields (mirrors om-broker topic_stats). */
export const topicStats = {
  TOPIC: "topic",
  OWNER: "owner",
  LEDGER_COUNT: "ledgerCount",
  OPEN_LEDGER_ID: "openLedgerId",
  OPEN_LAC: "openLac",
  LOADED_LOCALLY: "loadedLocally",
  READY: "ready",
  STATE: "state",
  LAST_CONFIRMED_ENTRY: "lastConfirmedEntry",
  LEDGERS: "ledgers",
  LEDGER_ID: "ledgerId",
  CURSORS: "cursors",
} as const;

export const capability = {
  HEALTH: "broker.health",
  STATS: "broker.stats",
  METRICS: "broker.metrics",
  LOAD_ALERTS: "broker.load_alerts",
  GET_BROKERS: "broker.get_brokers",
  DRAIN: "broker.drain",
  SCALE_IN_CHECK: "broker.scale_in_check",
  UNLOAD: "broker.unload",
  LOAD: "broker.bundle_load",
  ASSIGN_STANDBY: "broker.assign_standby",
  PROMOTE: "broker.promote",
  POLICIES: "broker.policies",
  NAMESPACES_FULL: "broker.namespaces_full",
  TENANTS: "broker.put_tenants",
  TOPIC_PARTITIONS: "broker.topic_partitions",
  TOPIC_CRUD: "broker.topic_crud",
  TOPIC_STATS: "broker.topic_stats",
  TOPIC_ORPHAN_RECONCILE: "broker.topic_orphan_reconcile",
  LEDGER_ORPHANS: "broker.ledger_orphans_global",
  LEDGER_DELETE: "broker.ledger_force_delete",
} as const;

export const stats = {
  BROKER_ID: "brokerId",
  STATUS: "status",
  OWNED: "owned",
  PRODUCE_OK: "produceOk",
  PRODUCE_ERR: "produceErr",
  NOT_OWNER: "notOwner",
  TOPICS: "topics",
  IDEMPOTENT_HIT: "idempotentHit",
  ORPHAN_MARKED: "orphanMarked",
} as const;

export const brokerNode = {
  BROKER_ID: "brokerId",
  ADDR: "addr",
  STATUS: "status",
  LAST_HEARTBEAT: "lastHeartbeatAt",
} as const;

/** LoadManager Alert serde field names (snake_case). */
export const alert = {
  AT: "at_unix_ms",
  BROKER: "broker",
  TOPICS: "topics",
  MESSAGE: "message",
} as const;

export const HEALTH_OK = "ok";

export const bff = {
  CATALOG: "/api/v1/catalog",
} as const;

export const FULL_RANGE_BUNDLE = "00000000-ffffffff";
export const DEFAULT_TENANT = "public";
export const DEFAULT_NS = "default";

/** Broker Admin namespace PUT body (PascalCase). */
export const nsPolicyAdmin = {
  PUBLISH_RATE_MSG: "PublishRateMsg",
  PUBLISH_RATE_BYTE: "PublishRateByte",
  BACKLOG_BYTES: "BacklogBytes",
  MIN_BROKERS: "MinBrokers",
  MIN_BOOKIES: "MinBookies",
  ISOLATION_GROUP: "IsolationGroup",
  RETENTION_MS: "RetentionMs",
  TTL_MS: "TtlMs",
  DISPATCH_RATE_MSG: "DispatchRateMsg",
  PERSISTENCE_E: "PersistenceE",
  PERSISTENCE_QW: "PersistenceQw",
  PERSISTENCE_QA: "PersistenceQa",
} as const;

/** Meta catalog camelCase policy fields. */
export const nsPolicyMeta = {
  PUBLISH_RATE_MSG: "publishRateMsg",
  PUBLISH_RATE_BYTE: "publishRateByte",
  BACKLOG_BYTES: "backlogBytes",
  MIN_BROKERS: "minBrokers",
  MIN_BOOKIES: "minBookies",
  ISOLATION_GROUP: "isolationGroup",
  RETENTION_MS: "retentionMs",
  TTL_MS: "ttlMs",
  DISPATCH_RATE_MSG: "dispatchRateMsg",
  PERSISTENCE_E: "persistenceE",
  PERSISTENCE_QW: "persistenceQw",
  PERSISTENCE_QA: "persistenceQa",
} as const;

/** TenantValue camelCase fields (Broker Admin PUT). */
export const tenantFields = {
  ADMIN_ROLES: "adminRoles",
  ALLOWED_CLUSTERS: "allowedClusters",
  RESOURCE_QUOTA_BYTES: "resourceQuotaBytes",
} as const;
