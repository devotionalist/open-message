//! Published Broker Admin HTTP contract (design/25).
//!
//! The Admin HTTP **service** lives only on the Broker process (`ADMIN_ADDR`).
//! This crate is the contract and client library, not a cluster service.
//! CLI, Proxy, and Broker share these path / JSON / query tokens.
//! Callers must not invent unpublished Admin routes.
//! `/metrics` is the published Prometheus path on each process metrics listen.

mod client;
mod contract;
mod metrics;
mod url;

pub use client::{AdminClient, AdminResponse, Error};
pub use contract::{admin, env, paths, policy, stats, topic_stats};
pub use metrics::{
    broker as prom_broker, ns as prom_ns, proxy as prom_proxy, tenant as prom_tenant,
    topic as prom_topic,
};
pub use metrics::{labels, meta_code, meta_op, reason, rss_bytes, TEXT_CONTENT_TYPE};
pub use metrics::{
    DEFAULT_BROKER_METRICS_ADDR, DEFAULT_BROKER_METRICS_URL, DEFAULT_PROXY_METRICS_ADDR,
};
pub use url::{
    bookie_create, broker_admin, bundle_assign_standby, bundle_load, bundle_promote, bundle_unload,
    join, ledger_delete, namespace, namespace_policies, namespace_stats, tenant, tenant_stats,
    topic, topic_force, topic_internal_stats, topic_orphans_reconcile, topic_partitions,
    topic_schema, topic_stats as topic_stats_path, topic_subscription,
};
