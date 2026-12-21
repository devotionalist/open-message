//! Shared metadata value types (Ownership, ledger index, cursor, idempotency).

use serde::{Deserialize, Serialize};

/// Message / cursor position within a topic's ledger chain.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub struct Position {
    pub ledger_id: u64,
    /// `-1` means "before the first entry" of `ledger_id`.
    pub entry_id: i64,
}

/// Warm-standby assignment on an ownership record (promote path).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct StandbyInfo {
    pub broker_id: String,
    pub broker_addr: String,
    #[serde(default)]
    pub sync_epoch: u64,
    #[serde(default)]
    pub ready: bool,
    #[serde(default)]
    pub assigned_at: i64,
}

/// Bundle ownership lease: who may write, until when, optional standby.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct OwnershipRecord {
    pub broker_id: String,
    pub broker_addr: String,
    pub epoch: u64,
    pub lease_expire_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_renew_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolation_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby: Option<StandbyInfo>,
}

/// E=1 ledger whose unique replica was unreachable when the owner rolled away.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct E1WaitRecord {
    /// Unix-ms when the replica was first observed down.
    pub since_ms: i64,
    /// Last known LAC when writes moved on (`-1` if unknown).
    pub lac: i64,
    /// After the configured timeout, consume skips this ledger.
    #[serde(default)]
    pub lost: bool,
}

/// Per-topic ledger chain + which ledger is currently open for append.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct LedgerIndexValue {
    pub ledger_ids: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_ledger_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_state_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated_before: Option<u64>,
    /// Unix-ms when every durable cursor first passed this CLOSED ledger (retention clock).
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub fully_acked_at: std::collections::BTreeMap<u64, i64>,
    /// E=1 ledgers waiting for the original bookie, or marked lost after timeout.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub e1_wait: std::collections::BTreeMap<u64, E1WaitRecord>,
}

/// One ledger on a topic chain, with last confirmed entry and whether compact may leave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerSpan {
    pub ledger_id: u64,
    /// Last contiguous durable entry (`-1` = empty).
    pub last_entry_id: i64,
    /// True when no further entries will be appended (CLOSED / non-open). Compact may
    /// then jump to the next chain ledger after `mark` reaches `last_entry_id`.
    pub closed: bool,
}

/// Subscription cursor: cumulative mark-delete plus optional individual acks.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CursorValue {
    pub mark_delete: Position,
    #[serde(default, skip_serializing_if = "crate::AckSet::is_empty")]
    pub individual_acks: crate::AckSet,
}

/// Broker node registration for membership / isolation groups.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct BrokerNode {
    pub addr: String,
    pub status: String,
    pub last_heartbeat_at: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub isolation_groups: Vec<String>,
    /// Peer Admin HTTP base (`http://host:8080`) for cross-broker load forward.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_http: Option<String>,
}

/// Value plus optimistic-concurrency version from the underlying KV.
#[derive(Debug, Clone)]
pub struct Record<T> {
    pub value: T,
    pub version: u64,
}

/// Durable message id used in idempotent producer receipts.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MsgId {
    pub ledger_id: u64,
    pub entry_id: u64,
}

/// Producer idempotency window: last sequence and seq→MsgId receipts.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct IdemValue {
    pub last_seq: u64,
    #[serde(default)]
    pub receipts: std::collections::HashMap<String, MsgId>,
}

/// Topic partition metadata for a logical base topic (design/05; Admin PUT/GET partitions).
///
/// Every logical topic has `partitions >= 1`. Physical ML names are always
/// `{logical}-partition-{0..n-1}` (there is no separate "non-partitioned" physical name).
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PartitionMetaValue {
    /// Number of physical partitions (`{topic}-partition-{0..n-1}`); minimum 1.
    pub partitions: i32,
}

/// Topic schema registry value (design/02 SchemaStore; Admin register/get).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SchemaValue {
    /// Schema type label (e.g. `Bytes`, `Json`, `Avro`); opaque to Broker unless enforce enabled.
    #[serde(default)]
    pub type_name: String,
    /// Schema definition / payload (UTF-8 or base64 text as provided by Admin).
    #[serde(default)]
    pub data: String,
    /// Monotonic schema version for the topic.
    #[serde(default)]
    pub version: u64,
}

/// Tenant registry entry (design/07 M1: roles + allowed clusters + optional quota hint).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct TenantValue {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub admin_roles: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_clusters: Vec<String>,
    /// Soft cluster quota hint (bytes); `0` / absent means unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_quota_bytes: Option<i64>,
}

/// Durable namespace policy (design/07); Broker also mirrors rate/backlog into memory limiter.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct NamespacePolicyValue {
    /// Retention after mark-delete before trim is allowed (ms); `0` = unset / cluster default.
    #[serde(default)]
    pub retention_ms: i64,
    /// Soft backlog ceiling in bytes; `0` = unlimited.
    #[serde(default)]
    pub backlog_bytes: i64,
    /// Persistence quorum for new ledgers (`0` = use broker process default).
    #[serde(default)]
    pub persistence_e: u32,
    #[serde(default)]
    pub persistence_qw: u32,
    #[serde(default)]
    pub persistence_qa: u32,
    /// Publish rate msg/s; `<=0` unlimited.
    #[serde(default)]
    pub publish_rate_msg: i64,
    /// Max single publish size when `>0`.
    #[serde(default)]
    pub publish_rate_byte: i64,
    /// Dispatch rate msg/s hint; `<=0` unlimited (M2 enforcement).
    #[serde(default)]
    pub dispatch_rate_msg: i64,
    /// Message TTL ms; `0` = unset.
    #[serde(default)]
    pub ttl_ms: i64,
    #[serde(default)]
    pub min_brokers: i32,
    /// Namespace Create floor; `0` = unset (do not raise above E / cluster MIN_BOOKIES / ratio).
    #[serde(default)]
    pub min_bookies: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub isolation_group: String,
}

/// Cluster-wide writable bookie high-water used to admit new ledger Create.
///
/// Brokers raise this when the Create pool grows. Planned bookie scale-in lowers
/// it through Admin after the smaller set is live. Restart must not treat the
/// post-failure writable count as the full cluster size.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BookieCreateCapacity {
    /// Largest writable bookie count observed for this cluster (or set by Admin).
    pub writable_highwater: u32,
}

/// Returns true if `a` is strictly after `b` in ledger/entry order.
///
/// Steps:
/// 1. If ledger ids differ, compare ledger_id only.
/// 2. Else compare entry_id (allows negative "before first" marks).
pub fn position_after(a: &Position, b: &Position) -> bool {
    if a.ledger_id != b.ledger_id {
        return a.ledger_id > b.ledger_id;
    }
    a.entry_id > b.entry_id
}
