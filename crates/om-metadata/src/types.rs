//! Shared metadata value types (Ownership, ledger index, cursor, idempotency).

use serde::{Deserialize, Serialize};

/// Message / cursor position within a topic's ledger chain.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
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
}

/// Subscription cursor: cumulative mark-delete plus optional individual acks.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct CursorValue {
    pub mark_delete: Position,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub individual_acks: Vec<Position>,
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
