//! Published Broker Admin HTTP contract (design/25).
//!
//! The Admin HTTP **service** lives only on the Broker process (`ADMIN_ADDR`).
//! This crate is the contract and client library, not a cluster service.
//! CLI, Proxy, and Broker share these path / JSON / query tokens.
//! Callers must not invent unpublished Admin routes.

mod client;
mod contract;
mod url;

pub use client::{AdminClient, AdminResponse, Error};
pub use contract::{admin, env, paths, policy, stats, topic_stats};
pub use url::{
    bookie_create, broker_admin, bundle_assign_standby, bundle_load, bundle_promote, bundle_unload,
    join, ledger_delete, namespace, namespace_policies, tenant, topic, topic_force,
    topic_internal_stats, topic_orphans_reconcile, topic_partitions, topic_schema,
    topic_stats as topic_stats_path,
};
