//! Concrete Admin URLs for CLI / Proxy (Axum templates live in [`crate::paths`]).

use crate::paths;

/// Join an Admin base URL with a path that starts with `/`.
///
/// Steps: trim a trailing `/` on `base`, then append `path`.
pub fn join(base: &str, path: &str) -> String {
    format!("{}{path}", base.trim_end_matches('/'))
}

/// Fill Axum `{tenant}` / `{ns}` / `{bundle}` placeholders in a contract template.
///
/// Steps: substitute each placeholder; unused placeholders stay unchanged.
fn fill_ns(tmpl: &str, tenant: &str, ns: &str, bundle: &str) -> String {
    tmpl.replace("{tenant}", tenant)
        .replace("{ns}", ns)
        .replace("{bundle}", bundle)
}

/// `/admin/v1/tenants/{tenant}`.
pub fn tenant(tenant: &str) -> String {
    paths::TENANT.replace("{tenant}", tenant)
}

/// `/admin/v1/namespaces/{tenant}/{ns}`.
pub fn namespace(tenant: &str, ns: &str) -> String {
    fill_ns(paths::NAMESPACE, tenant, ns, "")
}

/// `/admin/v1/tenants/{tenant}/stats`.
pub fn tenant_stats(tenant: &str) -> String {
    paths::TENANT_STATS.replace("{tenant}", tenant)
}

/// `/admin/v1/namespaces/{tenant}/{ns}/stats`.
pub fn namespace_stats(tenant: &str, ns: &str) -> String {
    fill_ns(paths::NAMESPACE_STATS, tenant, ns, "")
}

/// `/admin/v1/namespaces/{tenant}/{ns}/policies`.
pub fn namespace_policies(tenant: &str, ns: &str) -> String {
    fill_ns(paths::POLICIES, tenant, ns, "")
}

/// Bundle unload path.
pub fn bundle_unload(tenant: &str, ns: &str, bundle: &str) -> String {
    fill_ns(paths::UNLOAD, tenant, ns, bundle)
}

/// Bundle load path.
pub fn bundle_load(tenant: &str, ns: &str, bundle: &str) -> String {
    fill_ns(paths::LOAD, tenant, ns, bundle)
}

/// Bundle assign-standby path.
pub fn bundle_assign_standby(tenant: &str, ns: &str, bundle: &str) -> String {
    fill_ns(paths::ASSIGN_STANDBY, tenant, ns, bundle)
}

/// Bundle promote path.
pub fn bundle_promote(tenant: &str, ns: &str, bundle: &str) -> String {
    fill_ns(paths::PROMOTE, tenant, ns, bundle)
}

/// `/admin/v1/topics/{topic}` where `topic` is `tenant/ns/name`.
pub fn topic(topic: &str) -> String {
    format!("{}{topic}", paths::TOPIC_PREFIX)
}

fn topic_with_suffix(topic: &str, suffix: &str) -> String {
    format!("{}{topic}{suffix}", paths::TOPIC_PREFIX)
}

/// Topic partitions path.
pub fn topic_partitions(topic: &str) -> String {
    topic_with_suffix(topic, paths::TOPIC_PARTITIONS_SUFFIX)
}

/// Topic stats path.
pub fn topic_stats(topic: &str) -> String {
    topic_with_suffix(topic, paths::TOPIC_STATS_SUFFIX)
}

/// Topic internalStats path.
pub fn topic_internal_stats(topic: &str) -> String {
    topic_with_suffix(topic, paths::TOPIC_INTERNAL_STATS_SUFFIX)
}

/// Topic schema path.
pub fn topic_schema(topic: &str) -> String {
    topic_with_suffix(topic, paths::TOPIC_SCHEMA_SUFFIX)
}

/// Topic orphan reconcile path.
pub fn topic_orphans_reconcile(topic: &str) -> String {
    topic_with_suffix(topic, paths::TOPIC_ORPHANS_RECONCILE_SUFFIX)
}

/// Topic force-delete path.
pub fn topic_force(topic: &str) -> String {
    topic_with_suffix(topic, paths::TOPIC_FORCE_SUFFIX)
}

/// `DELETE .../topics/{topic}/subscriptions/{sub}`.
pub fn topic_subscription(topic: &str, sub: &str) -> String {
    format!(
        "{}{topic}{}{sub}",
        paths::TOPIC_PREFIX,
        paths::TOPIC_SUBSCRIPTIONS_INFIX
    )
}

/// Force-delete ledger path.
pub fn ledger_delete(id: u64) -> String {
    paths::LEDGER_DELETE.replace("{id}", &id.to_string())
}

/// Create high-water path.
pub fn bookie_create() -> String {
    paths::BOOKIE_CREATE.to_string()
}

/// Prefix a Broker Admin base with a contract path.
pub fn broker_admin(base: &str, path: &str) -> String {
    join(base, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_paths_keep_fqn_slashes() {
        assert_eq!(
            topic("public/default/orders"),
            "/admin/v1/topics/public/default/orders"
        );
        assert_eq!(
            topic_partitions("public/default/orders"),
            "/admin/v1/topics/public/default/orders/partitions"
        );
        assert_eq!(
            topic_subscription("public/default/orders", "s1"),
            "/admin/v1/topics/public/default/orders/subscriptions/s1"
        );
        assert_eq!(tenant_stats("public"), "/admin/v1/tenants/public/stats");
        assert_eq!(
            namespace_stats("public", "default"),
            "/admin/v1/namespaces/public/default/stats"
        );
        assert_eq!(
            bundle_unload("public", "default", "00000000-ffffffff"),
            "/admin/v1/namespaces/public/default/bundles/00000000-ffffffff/unload"
        );
        assert_eq!(
            join("http://127.0.0.1:8080/", paths::HEALTH),
            "http://127.0.0.1:8080/admin/v1/health"
        );
    }
}
