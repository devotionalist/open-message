//! Cluster resource catalog from Meta (not Broker-scoped).

use crate::keys::json as j;
use om_metadata::{bundle_id_for_topic, Store, DEFAULT_NUM_BUNDLES};
use serde_json::{json, Value};

/// Purpose: Snapshot tenants, namespace policies, bundle ownership, and topic indexes.
///
/// Steps:
/// 1. List tenant names and load each [`om_metadata::TenantValue`].
/// 2. List namespace policies.
/// 3. List ownership records; stamp `leaseAlive` from Meta clock; index by `(ns, bundle)`.
/// 4. List ledger indexes; attach owner from the topic's hash→bundle ownership
///    (not a single full-range key — design/05 multi-bundle).
///    Topic rows expose `ledgerCount` + `openLedgerId` only (not full `ledgerIds[]`);
///    full chains are loaded via Broker `GET .../topics/{t}/internalStats`.
/// 5. Stamp `generatedAtUnixMs` and `numBundles` (catalog routing constant).
pub async fn build_catalog(meta: &Store) -> anyhow::Result<Value> {
    let now = meta.clock.now_unix_milli();
    let num_bundles = num_bundles_from_env();

    let mut tenants = Vec::new();
    for name in meta.list_tenants().await.unwrap_or_default() {
        let rec = meta.get_tenant(&name).await.ok();
        tenants.push(json!({
            (j::NAME): name,
            (j::VALUE): rec.map(|r| r.value),
        }));
    }

    let mut namespaces = Vec::new();
    for (tenant, ns, policy) in meta.list_ns_policies().await.unwrap_or_default() {
        namespaces.push(json!({
            (j::TENANT): tenant,
            (j::NS): ns,
            (j::POLICY): policy,
        }));
    }

    let owns = meta.list_ownerships().await.unwrap_or_default();
    let mut owner_by_bundle: std::collections::HashMap<(String, String), String> =
        std::collections::HashMap::new();
    let mut bundles = Vec::new();
    for (tenant, ns, bundle, rec) in &owns {
        let alive = !rec.broker_id.is_empty() && now <= rec.lease_expire_at;
        if alive {
            owner_by_bundle.insert(
                (om_metadata::ns_id(tenant, ns), bundle.clone()),
                rec.broker_id.clone(),
            );
        }
        bundles.push(json!({
            (j::TENANT): tenant,
            (j::NS): ns,
            (j::BUNDLE): bundle,
            (j::OWNER): rec.broker_id,
            (j::OWNER_ADDR): rec.broker_addr,
            (j::EPOCH): rec.epoch,
            (j::LEASE_EXPIRE_AT): rec.lease_expire_at,
            (j::LEASE_ALIVE): alive,
            (j::STANDBY): rec.standby,
        }));
    }

    let mut topics = Vec::new();
    for (tenant, ns, name, idx) in meta.list_indexes().await.unwrap_or_default() {
        let topic = format!("{tenant}/{ns}/{name}");
        let bid = bundle_id_for_topic(&tenant, &ns, &name, num_bundles);
        let owner = owner_by_bundle.get(&(om_metadata::ns_id(&tenant, &ns), bid.clone()));
        topics.push(json!({
            (j::TOPIC): topic,
            (j::TENANT): tenant,
            (j::NS): ns,
            (j::NAME): name,
            (j::BUNDLE): bid,
            (j::OWNER): owner,
            (j::LEDGER_COUNT): idx.ledger_ids.len(),
            (j::OPEN_LEDGER_ID): idx.open_ledger_id,
            (j::OPEN_STATE_HINT): idx.open_state_hint,
        }));
    }

    Ok(json!({
        (j::TENANTS): tenants,
        (j::NAMESPACES): namespaces,
        (j::BUNDLES): bundles,
        (j::TOPICS): topics,
        (j::GENERATED_AT): now,
        (j::NUM_BUNDLES): num_bundles,
    }))
}

/// Purpose: Align catalog topic→bundle routing with brokers (`NUM_BUNDLES` env).
///
/// Steps: parse `NUM_BUNDLES` when set and ≥ 1; otherwise [`DEFAULT_NUM_BUNDLES`].
fn num_bundles_from_env() -> u32 {
    std::env::var(om_broker::keys::env::NUM_BUNDLES)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n: &u32| *n >= 1)
        .unwrap_or(DEFAULT_NUM_BUNDLES)
}
