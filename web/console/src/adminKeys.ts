/** Admin JSON / path / capability tokens (mirrors om-broker keys + om-console capability). */

export const paths = {
  HEALTH: "/admin/v1/health",
  STATS: "/admin/v1/stats",
  METRICS: "/metrics",
  LOAD_ALERTS: "/admin/v1/load/alerts",
  BROKERS: "/admin/v1/brokers",
} as const;

export const capability = {
  HEALTH: "broker.health",
  STATS: "broker.stats",
  METRICS: "broker.metrics",
  LOAD_ALERTS: "broker.load_alerts",
  GET_BROKERS: "broker.get_brokers",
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
