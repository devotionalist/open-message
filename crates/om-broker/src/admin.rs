//! HTTP admin API: health, stats, drain, unload/load, standby, policies, topics, orphans.
//!
//! Prometheus `/metrics` is served on [`crate::Config::metrics_addr`], not this Admin listener.
//!
//! Bearer auth is enforced when [`crate::Config::auth_token`] is non-empty.

use crate::inject::kind as inject_kind;
use crate::keys::{admin, fail, paths, policy, topic, topic_stats};

/// Keep in sync with `PolicyBody` / `BookieCreateBody` `#[serde(rename = ...)]` literals.
const _POLICY_JSON_KEYS: &[&str] = &[
    policy::PUBLISH_RATE_MSG,
    policy::PUBLISH_RATE_BYTE,
    policy::BACKLOG_BYTES,
    policy::MIN_BROKERS,
    policy::MIN_BOOKIES,
    policy::ISOLATION_GROUP,
    policy::RETENTION_MS,
    policy::TTL_MS,
    policy::DISPATCH_RATE_MSG,
    policy::PERSISTENCE_E,
    policy::PERSISTENCE_QW,
    policy::PERSISTENCE_QA,
    admin::WRITABLE_HIGHWATER,
];
use crate::quota::Policy;
use crate::server::Broker;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

/// Purpose: Bind and serve the admin router on `addr` until the process exits.
///
/// Steps:
/// 1. Register design/25 resource-surface routes (tenants, ns, brokers, load, ledgers, topics).
/// 2. Bind a TCP listener on `addr`.
/// 3. Hand the router to `axum::serve` (blocks for the lifetime of the admin task).
pub async fn serve_admin(broker: Arc<Broker>, addr: &str) -> anyhow::Result<()> {
    let app = Router::new()
        .route(paths::HEALTH, get(|| async { admin::HEALTH_OK }))
        .route(paths::STATS, get(stats))
        .route(paths::DRAIN, post(drain))
        .route(paths::SCALE_IN_CHECK, get(scale_in))
        .route(
            paths::BOOKIE_CREATE,
            get(get_bookie_create).put(put_bookie_create),
        )
        .route(paths::BROKERS, get(list_brokers))
        .route(paths::TENANT, put(put_tenant).delete(delete_tenant))
        .route(paths::TENANT_STATS, get(tenant_stats))
        .route(
            paths::NAMESPACE,
            put(put_namespace).delete(delete_namespace),
        )
        .route(paths::NAMESPACE_STATS, get(namespace_stats))
        .route(paths::UNLOAD, post(unload))
        .route(paths::LOAD, post(load_bundle))
        .route(paths::ASSIGN_STANDBY, post(assign_standby))
        .route(paths::PROMOTE, post(promote))
        .route(paths::POLICIES, put(put_policy))
        .route(
            paths::TOPICS,
            put(topic_put).post(topic_post).get(topic_get),
        )
        .route(paths::TOPICS, delete(admin_delete_topic))
        .route(paths::LEDGER_ORPHANS, get(ledger_orphans))
        .route(paths::LEDGER_DELETE, post(ledger_delete))
        .route(paths::LOAD_ALERTS, get(alerts))
        .route(
            paths::DEBUG_FAULT,
            get(debug_fault_status).post(debug_fault),
        )
        .with_state(broker);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "admin listening");
    axum::serve(listener, app).await?;
    Ok(())
}

/// Purpose: Accept when auth is disabled or `Authorization: Bearer <token>` matches config.
///
/// Steps:
/// 1. If `auth_token` is empty, allow unconditionally.
/// 2. Otherwise require an Authorization header equal to `Bearer {token}`.
fn auth_ok(broker: &Broker, headers: &HeaderMap) -> bool {
    let token = broker.cfg().auth_token.clone();
    if token.is_empty() {
        return true;
    }
    headers
        .get(admin::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(|v| v == format!("{}{token}", admin::BEARER_PREFIX))
        .unwrap_or(false)
}

/// 401 body shared by every auth-gated admin handler.
fn unauthorized() -> (StatusCode, String) {
    (StatusCode::UNAUTHORIZED, admin::UNAUTHORIZED.to_string())
}

/// Map `Ok(body)` → 200, `Err` → 500 with error text.
fn ok_or_500(r: anyhow::Result<String>) -> (StatusCode, String) {
    match r {
        Ok(s) => (StatusCode::OK, s),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

/// Map `Ok(())` → 200 + JSON body, `Err` → 500 with error text.
fn ok_json_or_500(r: anyhow::Result<()>, body: serde_json::Value) -> (StatusCode, String) {
    match r {
        Ok(()) => (StatusCode::OK, body.to_string()),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

/// Map `Ok(())` → 200 + JSON body, `Err` → `conflict` status with error text.
fn ok_json_or(
    r: anyhow::Result<()>,
    body: serde_json::Value,
    conflict: StatusCode,
) -> (StatusCode, String) {
    match r {
        Ok(()) => (StatusCode::OK, body.to_string()),
        Err(e) => (conflict, e.to_string()),
    }
}

/// Map topic create/load errors: placement redirect → 409 JSON; else 500 / conflict text.
fn topic_write_result(r: anyhow::Result<()>, ok_body: serde_json::Value) -> (StatusCode, String) {
    match r {
        Ok(()) => (StatusCode::OK, ok_body.to_string()),
        Err(e) => {
            let msg = e.to_string();
            if let Some(rest) = msg.strip_prefix(&format!("{}:", fail::NOT_PREFERRED)) {
                let mut parts = rest.splitn(2, ':');
                let id = parts.next().unwrap_or("");
                let addr = parts.next().unwrap_or("");
                return (
                    StatusCode::CONFLICT,
                    json!({
                        (admin::ERROR): admin::NOT_PREFERRED_MSG,
                        (admin::PREFERRED_BROKER): id,
                        (admin::PREFERRED_ADDR): addr,
                    })
                    .to_string(),
                );
            }
            if msg.contains(fail::PARTITION_SHRINK) {
                return (
                    StatusCode::CONFLICT,
                    json!({
                        (admin::ERROR): admin::PARTITION_SHRINK_MSG,
                    })
                    .to_string(),
                );
            }
            if msg.contains(fail::NOT_OWNER) || msg.contains(fail::DRAINING) {
                return (StatusCode::CONFLICT, msg);
            }
            (StatusCode::INTERNAL_SERVER_ERROR, msg)
        }
    }
}

/// Purpose: Return broker JSON counters for operators.
async fn stats(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    (StatusCode::OK, b.stats_json())
}

/// Purpose: Enter drain—stop accepting, flush cursors, unload all owned bundles.
async fn drain(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    let _ = b.drain().await;
    (
        StatusCode::OK,
        json!({ (admin::STATUS): admin::STATUS_DRAINING }).to_string(),
    )
}

#[derive(Deserialize)]
struct ScaleQ {
    tenant: Option<String>,
    ns: Option<String>,
    after: Option<i32>,
}

/// Purpose: Check whether scaling in to `after` brokers still meets namespace min-broker policy.
async fn scale_in(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Query(q): Query<ScaleQ>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    let tenant = q.tenant.unwrap_or_else(|| topic::DEFAULT_TENANT.into());
    let ns = q.ns.unwrap_or_else(|| topic::DEFAULT_NS.into());
    let after = q.after.unwrap_or(0);
    let ok = b.can_scale_in(&tenant, &ns, after);
    let body = json!({
        (admin::ALLOWED): ok,
        (admin::MIN_BROKERS): b.policy(&tenant, &ns).min_brokers,
    })
    .to_string();
    let code = if ok {
        StatusCode::OK
    } else {
        StatusCode::CONFLICT
    };
    (code, body)
}

#[derive(Deserialize)]
struct BookieCreateBody {
    #[serde(rename = "writableHighwater")]
    writable_highwater: u32,
}

/// Purpose: Return live writable count and the Create high-water (design/07).
///
/// Steps:
/// 1. Reject unauthorized callers.
/// 2. Snapshot OL pool stats and durable Meta high-water when present.
/// 3. Return JSON `{ writableHighwater, bookieWritable }`.
async fn get_bookie_create(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    let pool = b.ol.bookie_pool_stats();
    let stored = b
        .meta
        .get_bookie_create_capacity()
        .await
        .ok()
        .map(|r| r.value.writable_highwater)
        .unwrap_or(pool.writable_highwater as u32);
    (
        StatusCode::OK,
        json!({
            (admin::WRITABLE_HIGHWATER): stored.max(pool.writable_highwater as u32),
            (admin::BOOKIE_WRITABLE): pool.writable,
        })
        .to_string(),
    )
}

/// Purpose: Set Create high-water after planned bookie scale-in (design/07 §4.1).
///
/// Steps:
/// 1. Reject unauthorized callers.
/// 2. Parse `{ writableHighwater }`.
/// 3. [`Broker::set_bookie_create_highwater`]; refuse values below live writable.
async fn put_bookie_create(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Json(body): Json<BookieCreateBody>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    match b.set_bookie_create_highwater(body.writable_highwater).await {
        Ok(()) => (
            StatusCode::OK,
            json!({ (admin::WRITABLE_HIGHWATER): body.writable_highwater }).to_string(),
        ),
        Err(e) => (StatusCode::CONFLICT, e.to_string()),
    }
}

/// Purpose: List brokers from Meta NodeStore (design/25 GET /brokers).
async fn list_brokers(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    ok_or_500(b.list_brokers_json().await)
}

/// Purpose: Create or replace a tenant registry entry.
async fn put_tenant(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path(tenant): Path<String>,
    Json(value): Json<om_metadata::TenantValue>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    ok_json_or_500(
        b.put_tenant(&tenant, value).await,
        json!({ (admin::CREATED): true, "tenant": tenant }),
    )
}

#[derive(Deserialize, Default)]
struct ForceQ {
    #[serde(default)]
    force: bool,
}

/// Purpose: Delete a tenant (`?force=true` cascades ns/topics like Pulsar).
async fn delete_tenant(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path(tenant): Path<String>,
    Query(q): Query<ForceQ>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    match b.delete_tenant(&tenant, q.force).await {
        Ok(()) => (
            StatusCode::OK,
            json!({ (admin::DELETED): true, "tenant": tenant, "force": q.force }).to_string(),
        ),
        Err(e) => {
            let msg = e.to_string();
            let code = if msg.contains(admin::TENANT_HAS_NAMESPACES) {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            (code, msg)
        }
    }
}

/// Admin PUT body for namespace policy (PascalCase wire names; design/25).
#[derive(Deserialize, Default)]
struct PolicyBody {
    #[serde(default, rename = "PublishRateMsg")]
    publish_rate_msg: i64,
    #[serde(default, rename = "PublishRateByte")]
    publish_rate_byte: i64,
    #[serde(default, rename = "BacklogBytes")]
    backlog_bytes: i64,
    #[serde(default, rename = "MinBrokers")]
    min_brokers: i32,
    #[serde(default, rename = "MinBookies")]
    min_bookies: i32,
    #[serde(default, rename = "IsolationGroup")]
    isolation_group: String,
    #[serde(default, rename = "RetentionMs")]
    retention_ms: i64,
    #[serde(default, rename = "TtlMs")]
    ttl_ms: i64,
    #[serde(default, rename = "DispatchRateMsg")]
    dispatch_rate_msg: i64,
    #[serde(default, rename = "PersistenceE")]
    persistence_e: u32,
    #[serde(default, rename = "PersistenceQw")]
    persistence_qw: u32,
    #[serde(default, rename = "PersistenceQa")]
    persistence_qa: u32,
}

impl From<PolicyBody> for Policy {
    fn from(b: PolicyBody) -> Self {
        Self {
            publish_rate_msg: b.publish_rate_msg,
            publish_rate_byte: b.publish_rate_byte,
            backlog_bytes: b.backlog_bytes,
            min_brokers: b.min_brokers,
            min_bookies: b.min_bookies,
            isolation_group: b.isolation_group,
            retention_ms: b.retention_ms,
            ttl_ms: b.ttl_ms,
            dispatch_rate_msg: b.dispatch_rate_msg,
            persistence_e: b.persistence_e,
            persistence_qw: b.persistence_qw,
            persistence_qa: b.persistence_qa,
        }
    }
}

/// Persist namespace policy (shared by `/namespaces/{tenant}/{ns}` and `/policies`).
async fn write_ns_policy(
    b: &Broker,
    headers: &HeaderMap,
    tenant: &str,
    ns: &str,
    body: PolicyBody,
) -> (StatusCode, String) {
    if !auth_ok(b, headers) {
        return unauthorized();
    }
    let policy: Policy = body.into();
    if let Err(msg) = policy.validate_persistence() {
        return (StatusCode::BAD_REQUEST, msg);
    }
    ok_json_or_500(
        b.put_ns_policy_durable(tenant, ns, policy).await,
        json!({ (admin::OK): true }),
    )
}

/// Purpose: Durable namespace policy PUT (design/25 `PUT .../namespaces/{tenant}/{ns}`).
async fn put_namespace(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path((tenant, ns)): Path<(String, String)>,
    Json(body): Json<PolicyBody>,
) -> impl IntoResponse {
    write_ns_policy(&b, &headers, &tenant, &ns, body).await
}

/// Purpose: Delete a namespace (`?force=true` cascades topics like Pulsar).
async fn delete_namespace(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path((tenant, ns)): Path<(String, String)>,
    Query(q): Query<ForceQ>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    match b.delete_namespace(&tenant, &ns, q.force).await {
        Ok(()) => (
            StatusCode::OK,
            json!({
                (admin::DELETED): true,
                "tenant": tenant,
                "ns": ns,
                "force": q.force
            })
            .to_string(),
        ),
        Err(e) => {
            let msg = e.to_string();
            let code = if msg.contains(admin::NS_NOT_EMPTY) {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            (code, msg)
        }
    }
}

/// Purpose: Unload one namespace bundle from this broker.
async fn unload(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path((tenant, ns, bundle)): Path<(String, String, String)>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    ok_json_or_500(
        b.unload_bundle(&tenant, &ns, &bundle).await,
        json!({ (admin::UNLOADED): true }),
    )
}

#[derive(Deserialize, Default)]
struct LoadQ {
    broker: Option<String>,
}

/// Purpose: Bundle load / acquire; `?broker=` forwards Admin HTTP to the target (design/05).
///
/// Steps:
/// 1. Auth gate.
/// 2. Detect `X-OM-Load-Forwarded` so a nested `?broker=` is refused (loop guard).
/// 3. [`Broker::load_bundle_inner`] — local acquire or peer POST `/load` without query.
async fn load_bundle(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path((tenant, ns, bundle)): Path<(String, String, String)>,
    Query(q): Query<LoadQ>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    let already_forwarded = headers
        .get(admin::FORWARD_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(|v| v == admin::FORWARD_VALUE)
        .unwrap_or(false);
    match b
        .load_bundle_inner(
            &tenant,
            &ns,
            &bundle,
            q.broker.as_deref(),
            already_forwarded,
        )
        .await
    {
        Ok(()) => (
            StatusCode::OK,
            json!({
                (admin::LOADED): true,
                (admin::BROKER): q.broker.as_deref().unwrap_or(b.cfg().broker_id.as_str()),
            })
            .to_string(),
        ),
        Err(e) => {
            let msg = e.to_string();
            let conflict = msg.contains(admin::REMOTE_FORWARD_LOOP)
                || msg.contains(admin::REMOTE_UNAVAILABLE)
                || msg.contains(crate::keys::fail::NOT_OWNER)
                || msg.contains(crate::keys::fail::DRAINING);
            let code = if conflict {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            (code, msg)
        }
    }
}

/// Purpose: Register this broker as standby for a bundle.
async fn assign_standby(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path((tenant, ns, bundle)): Path<(String, String, String)>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    ok_json_or(
        b.assign_standby(&tenant, &ns, &bundle).await,
        json!({ (admin::STANDBY): true }),
        StatusCode::CONFLICT,
    )
}

/// Purpose: Promote this standby to owner for a bundle.
async fn promote(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path((tenant, ns, bundle)): Path<(String, String, String)>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    ok_json_or(
        b.promote_standby(&tenant, &ns, &bundle).await,
        json!({ (admin::PROMOTED): true }),
        StatusCode::CONFLICT,
    )
}

/// Purpose: Durable+memory namespace policy (compat path `/policies`).
async fn put_policy(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path((tenant, ns)): Path<(String, String)>,
    Json(body): Json<PolicyBody>,
) -> impl IntoResponse {
    write_ns_policy(&b, &headers, &tenant, &ns, body).await
}

/// Purpose: Topic admin PUT — bare create (default N=1) or ensure/increase partitions.
async fn topic_put(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path(path): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    let already_forwarded = headers
        .get(admin::FORWARD_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(|v| v == admin::FORWARD_VALUE)
        .unwrap_or(false);
    if let Some(base) = path.strip_suffix(paths::TOPIC_PARTITIONS_SUFFIX) {
        let n = q
            .get(admin::QUERY_N)
            .and_then(|s| s.parse().ok())
            .unwrap_or(1);
        let n = if n <= 0 { 1 } else { n };
        return topic_write_result(
            b.ensure_partitioned_topic_inner(base, n, already_forwarded)
                .await,
            json!({ (admin::PARTITIONS): n }),
        );
    }
    if let Some(topic) = path.strip_suffix(paths::TOPIC_SCHEMA_SUFFIX) {
        let type_name = q
            .get(admin::TYPE)
            .map(|s| s.as_str())
            .unwrap_or(admin::SCHEMA_TYPE_BYTES);
        let data = q.get(admin::DATA).map(|s| s.as_str()).unwrap_or("");
        return match b.put_topic_schema(topic, type_name, data).await {
            Ok(version) => (
                StatusCode::OK,
                json!({
                    (admin::OK): true,
                    (admin::VERSION): version,
                    "topic": topic,
                })
                .to_string(),
            ),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };
    }
    topic_write_result(
        b.ensure_topic_inner(&path, already_forwarded).await,
        json!({ (admin::CREATED): true, "topic": path }),
    )
}

#[derive(Deserialize, Default)]
struct OrphanBody {
    #[serde(default)]
    candidates: Vec<u64>,
}

/// Purpose: Topic admin POST — orphan reconcile.
async fn topic_post(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path(path): Path<String>,
    body: String,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    let Some(topic) = path.strip_suffix(paths::TOPIC_ORPHANS_RECONCILE_SUFFIX) else {
        return (StatusCode::NOT_FOUND, admin::NOT_FOUND.into());
    };
    let parsed: OrphanBody = serde_json::from_str(&body).unwrap_or_default();
    match b.reconcile_orphans(topic, &parsed.candidates).await {
        Ok((marked, orphans)) => (
            StatusCode::OK,
            json!({
                (admin::MARKED): marked,
                (admin::ORPHANS): orphans
            })
            .to_string(),
        ),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

/// Purpose: Topic admin GET — `/partitions`, `/stats`, `/internalStats`, or `/schema`.
async fn topic_get(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path(path): Path<String>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    if let Some(topic) = path.strip_suffix(paths::TOPIC_PARTITIONS_SUFFIX) {
        return match b.get_partition_meta_json(topic).await {
            Ok(v) => (StatusCode::OK, v.to_string()),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };
    }
    if let Some(topic) = path.strip_suffix(paths::TOPIC_INTERNAL_STATS_SUFFIX) {
        return ok_or_500(b.topic_internal_stats_json(topic).await);
    }
    if let Some(topic) = path.strip_suffix(paths::TOPIC_SCHEMA_SUFFIX) {
        return ok_or_500(b.get_topic_schema_json(topic).await);
    }
    let Some(topic) = path.strip_suffix(paths::TOPIC_STATS_SUFFIX) else {
        return (StatusCode::NOT_FOUND, admin::NOT_FOUND.into());
    };
    ok_or_500(b.topic_stats_json(topic).await)
}

/// Purpose: Topic admin DELETE — close open + delete index.
///
/// Path ending with `/force` marks remaining ledgers orphan then deletes the index
/// (design/25 close→trim→delete; force skips trim wait).
async fn admin_delete_topic(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path(path): Path<String>,
) -> Result<(StatusCode, String), (StatusCode, String)> {
    if !auth_ok(&b, &headers) {
        return Err(unauthorized());
    }
    if let Some((topic, sub)) = split_topic_subscription(&path) {
        return match b.delete_subscription(&topic, &sub).await {
            Ok(()) => Ok((
                StatusCode::OK,
                json!({
                    (admin::DELETED): true,
                    (topic_stats::TOPIC): topic,
                    (topic_stats::SUBSCRIPTION): sub,
                })
                .to_string(),
            )),
            Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
        };
    }
    let (topic, force) = match path.strip_suffix(paths::TOPIC_FORCE_SUFFIX) {
        Some(base) => (base.to_string(), true),
        None => (path, false),
    };
    match b.delete_topic(&topic, force).await {
        Ok(()) => Ok((
            StatusCode::OK,
            json!({ (admin::DELETED): true, "topic": topic, "force": force }).to_string(),
        )),
        Err(e) => {
            let msg = e.to_string();
            let code = if msg.contains("still has") {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            Err((code, msg))
        }
    }
}

/// Purpose: List MarkOrphan ledger ids.
async fn ledger_orphans(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    ok_or_500(b.list_orphans_json().await)
}

#[derive(Deserialize, Default)]
struct ConfirmQ {
    confirm: Option<String>,
}

/// Purpose: Force-delete a ledger (`?confirm=delete` required; design/22).
async fn ledger_delete(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
    Query(q): Query<ConfirmQ>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    if q.confirm.as_deref() != Some(admin::CONFIRM_DELETE) {
        return (StatusCode::BAD_REQUEST, admin::CONFIRM_REQUIRED.to_string());
    }
    ok_json_or_500(
        b.force_delete_ledger(id).await,
        json!({ (admin::DELETED): true, "ledgerId": id }),
    )
}

/// Purpose: Return load-manager density alerts as JSON.
async fn alerts(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    (
        StatusCode::OK,
        serde_json::to_string(&b.load_alerts()).unwrap_or_else(|_| admin::EMPTY_JSON_ARRAY.into()),
    )
}

/// Purpose: Bind-already-done Prometheus listener serves `/metrics` and `/metrics/topics`.
///
/// Steps:
/// 1. Register [`paths::METRICS`] (process series) and [`paths::METRICS_TOPICS`]
///    (tenant / namespace / topic labels) with no Bearer (cluster scrape).
/// 2. Hand the router to `axum::serve` on `listener` for the process lifetime.
pub async fn serve_metrics(
    broker: Arc<Broker>,
    listener: tokio::net::TcpListener,
) -> anyhow::Result<()> {
    let app = Router::new()
        .route(paths::METRICS, get(metrics))
        .route(paths::METRICS_TOPICS, get(metrics_topics))
        .with_state(broker);
    axum::serve(listener, app).await?;
    Ok(())
}

/// Purpose: Expose Broker Prometheus text for cluster scrape (no Admin Bearer).
///
/// Steps:
/// 1. Encode live gauges + counters via [`Broker::metrics_text`].
/// 2. Return `text/plain; version=0.0.4`. Encode errors map to 500.
async fn metrics(State(b): State<Arc<Broker>>) -> impl IntoResponse {
    match b.metrics_text() {
        Ok(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, om_admin::TEXT_CONTENT_TYPE)],
            body,
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// Purpose: Expose tenant / namespace / topic Prometheus text (no Admin Bearer).
///
/// Steps:
/// 1. Encode [`Broker::metrics_topics_text`].
/// 2. Return `text/plain; version=0.0.4`.
async fn metrics_topics(State(b): State<Arc<Broker>>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, om_admin::TEXT_CONTENT_TYPE)],
        b.metrics_topics_text().await,
    )
        .into_response()
}

#[derive(Deserialize, Default)]
struct LocalQ {
    #[serde(default)]
    local: bool,
}

/// Purpose: Tenant stats GET (`?local=true` skips peer fan-out).
async fn tenant_stats(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path(tenant): Path<String>,
    Query(q): Query<LocalQ>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    ok_or_500(b.tenant_stats_json(&tenant, q.local).await)
}

/// Purpose: Namespace stats GET (`?local=true` skips peer fan-out).
async fn namespace_stats(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Path((tenant, ns)): Path<(String, String)>,
    Query(q): Query<LocalQ>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    ok_or_500(b.namespace_stats_json(&tenant, &ns, q.local).await)
}

#[derive(Deserialize, Default)]
struct FaultBody {
    #[serde(default)]
    action: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    times: u64,
}

/// Purpose: GET remaining fault-inject arms (design 12 / 27 chaos).
async fn debug_fault_status(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    let (enabled, index_cas, om_meta, ol) = b.fault_inject().snapshot();
    (
        StatusCode::OK,
        json!({
            (admin::ENABLED): enabled,
            (admin::INDEX_CAS_FAIL): index_cas,
            (admin::OM_META_DOWN): om_meta,
            (admin::OL_DOWN): ol,
        })
        .to_string(),
    )
}

/// Purpose: Arm/clear under-traffic fault inject (requires `OM_FAULT_INJECT=1`).
///
/// Steps:
/// 1. Auth check.
/// 2. `action=clear` → zero all counters.
/// 3. `action=arm` → set `kind` counter to `times` (default 1).
/// 4. Unknown action/kind or inject disabled → 400/403.
async fn debug_fault(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Json(body): Json<FaultBody>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    let inj = b.fault_inject();
    let action = if body.action.is_empty() {
        admin::ACTION_STATUS
    } else {
        body.action.as_str()
    };
    match action {
        a if a == admin::ACTION_CLEAR => {
            inj.clear();
            (
                StatusCode::OK,
                json!({ (admin::OK): true, (admin::ACTION): admin::ACTION_CLEAR }).to_string(),
            )
        }
        a if a == admin::ACTION_ARM => {
            let times = if body.times == 0 { 1 } else { body.times };
            let kind = if body.kind.is_empty() {
                inject_kind::INDEX_CAS_FAIL
            } else {
                body.kind.as_str()
            };
            match inj.arm(kind, times) {
                Ok(()) => (
                    StatusCode::OK,
                    json!({
                        (admin::OK): true,
                        (admin::ACTION): admin::ACTION_ARM,
                        (admin::KIND): kind,
                        (admin::TIMES): times,
                    })
                    .to_string(),
                ),
                Err(e) if e == fail::INJECT_DISABLED => (StatusCode::FORBIDDEN, e),
                Err(e) => (StatusCode::BAD_REQUEST, e),
            }
        }
        a if a == admin::ACTION_STATUS => {
            let (enabled, index_cas, om_meta, ol) = inj.snapshot();
            (
                StatusCode::OK,
                json!({
                    (admin::ENABLED): enabled,
                    (admin::INDEX_CAS_FAIL): index_cas,
                    (admin::OM_META_DOWN): om_meta,
                    (admin::OL_DOWN): ol,
                })
                .to_string(),
            )
        }
        other => (StatusCode::BAD_REQUEST, format!("unknown action {other}")),
    }
}

/// Split `topic/subscriptions/{sub}` from a catch-all topic Admin path.
///
/// Steps: `rsplit_once` on [`paths::TOPIC_SUBSCRIPTIONS_INFIX`]; reject empty
/// topic/sub or a sub that still contains `/`.
fn split_topic_subscription(path: &str) -> Option<(String, String)> {
    let (topic, sub) = path.rsplit_once(paths::TOPIC_SUBSCRIPTIONS_INFIX)?;
    if topic.is_empty() || sub.is_empty() || sub.contains('/') {
        return None;
    }
    Some((topic.to_string(), sub.to_string()))
}
