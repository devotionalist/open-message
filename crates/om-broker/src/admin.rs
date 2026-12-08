//! HTTP admin API: health, stats, drain, unload, standby, policies, orphans, metrics.
//!
//! Bearer auth is enforced when [`crate::Config::auth_token`] is non-empty.

use crate::keys::{admin, paths, policy, topic};

/// Keep in sync with `PolicyBody` `#[serde(rename = ...)]` literals.
const _POLICY_JSON_KEYS: &[&str] = &[
    policy::PUBLISH_RATE_MSG,
    policy::PUBLISH_RATE_BYTE,
    policy::BACKLOG_BYTES,
    policy::MIN_BROKERS,
    policy::MIN_BOOKIES,
    policy::ISOLATION_GROUP,
];
use crate::quota::Policy;
use crate::server::Broker;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

/// Purpose: Bind and serve the admin router on `addr` until the process exits.
///
/// Steps:
/// 1. Register health/stats/drain/scale-in/unload/standby/promote/policy/topic/alerts/metrics routes.
/// 2. Bind a TCP listener on `addr`.
/// 3. Hand the router to `axum::serve` (blocks for the lifetime of the admin task).
pub async fn serve_admin(broker: Arc<Broker>, addr: &str) -> anyhow::Result<()> {
    let app = Router::new()
        .route(paths::HEALTH, get(|| async { admin::HEALTH_OK }))
        .route(paths::STATS, get(stats))
        .route(paths::DRAIN, post(drain))
        .route(paths::SCALE_IN_CHECK, get(scale_in))
        .route(paths::UNLOAD, post(unload))
        .route(paths::ASSIGN_STANDBY, post(assign_standby))
        .route(paths::PROMOTE, post(promote))
        .route(paths::POLICIES, put(put_policy))
        .route(paths::TOPICS, put(topic_put).post(topic_post))
        .route(paths::LOAD_ALERTS, get(alerts))
        .route(paths::METRICS, get(metrics))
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

/// Purpose: Return broker JSON counters for operators.
///
/// Steps:
/// 1. Reject unauthorized requests with 401.
/// 2. Return [`Broker::stats_json`] as the response body.
async fn stats(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    (StatusCode::OK, b.stats_json())
}

/// Purpose: Enter drain—stop accepting, flush cursors, unload all owned bundles.
///
/// Steps:
/// 1. Auth check.
/// 2. Call [`Broker::drain`] (errors ignored at HTTP layer; status still reported as draining).
/// 3. Return `{"status":"draining"}`.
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
    ns: Option<String>,
    after: Option<i32>,
}

/// Purpose: Check whether scaling in to `after` brokers still meets namespace min-broker policy.
///
/// Steps:
/// 1. Auth check.
/// 2. Default `ns` to `"default"` and `after` to 0 when query params are absent.
/// 3. Call [`Broker::can_scale_in`]; return 200 with `allowed=true` or 409 with `allowed=false`.
async fn scale_in(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Query(q): Query<ScaleQ>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    let ns = q.ns.unwrap_or_else(|| topic::DEFAULT_NS.into());
    let after = q.after.unwrap_or(0);
    let ok = b.can_scale_in(&ns, after);
    let body = json!({
        (admin::ALLOWED): ok,
        (admin::MIN_BROKERS): b.policy(&ns).min_brokers,
    })
    .to_string();
    let code = if ok {
        StatusCode::OK
    } else {
        StatusCode::CONFLICT
    };
    (code, body)
}

/// Purpose: Unload one namespace bundle from this broker.
///
/// Steps:
/// 1. Auth check.
/// 2. [`Broker::unload_bundle`]; map Ok → 200, Err → 500 with error text.
async fn unload(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path((ns, bundle)): axum::extract::Path<(String, String)>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    match b.unload_bundle(&ns, &bundle).await {
        Ok(()) => (
            StatusCode::OK,
            json!({ (admin::UNLOADED): true }).to_string(),
        ),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

/// Purpose: Register this broker as standby for a bundle.
///
/// Steps:
/// 1. Auth check.
/// 2. [`Broker::assign_standby`]; conflicts return 409.
async fn assign_standby(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path((ns, bundle)): axum::extract::Path<(String, String)>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    match b.assign_standby(&ns, &bundle).await {
        Ok(()) => (
            StatusCode::OK,
            json!({ (admin::STANDBY): true }).to_string(),
        ),
        Err(e) => (StatusCode::CONFLICT, e.to_string()),
    }
}

/// Purpose: Promote this standby to owner for a bundle.
///
/// Steps:
/// 1. Auth check.
/// 2. [`Broker::promote_standby`]; conflicts (not standby / CAS fail) return 409.
async fn promote(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path((ns, bundle)): axum::extract::Path<(String, String)>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    match b.promote_standby(&ns, &bundle).await {
        Ok(()) => (
            StatusCode::OK,
            json!({ (admin::PROMOTED): true }).to_string(),
        ),
        Err(e) => (StatusCode::CONFLICT, e.to_string()),
    }
}

#[derive(Deserialize, Default)]
struct PolicyBody {
    // rename literals must match `crate::keys::policy::*` (serde needs literals).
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
}

/// Purpose: Replace the in-memory namespace quota/backlog/min-broker policy.
///
/// Steps:
/// 1. Auth check.
/// 2. Map JSON body fields into [`Policy`] and call [`Broker::set_policy`].
/// 3. Return `{"ok":true}`.
async fn put_policy(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path(ns): axum::extract::Path<String>,
    Json(body): Json<PolicyBody>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    b.set_policy(
        &ns,
        Policy {
            publish_rate_msg: body.publish_rate_msg,
            publish_rate_byte: body.publish_rate_byte,
            backlog_bytes: body.backlog_bytes,
            min_brokers: body.min_brokers,
            min_bookies: body.min_bookies,
            isolation_group: body.isolation_group,
        },
    );
    (StatusCode::OK, json!({ (admin::OK): true }).to_string())
}

/// Purpose: Topic admin PUT—ensure partitioned topics exist/load on this broker.
///
/// Steps:
/// 1. Auth check.
/// 2. If path ends with `/partitions`, parse `n` (default 2, minimum 2 when `n<=0`).
/// 3. [`Broker::ensure_partitioned_topic`] for the base path; return partition count or 500.
/// 4. Otherwise 404.
async fn topic_put(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path(path): axum::extract::Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    if let Some(base) = path.strip_suffix(paths::TOPIC_PARTITIONS_SUFFIX) {
        let n = q
            .get(admin::QUERY_N)
            .and_then(|s| s.parse().ok())
            .unwrap_or(2);
        let n = if n <= 0 { 2 } else { n };
        return match b.ensure_partitioned_topic(base, n).await {
            Ok(()) => (
                StatusCode::OK,
                json!({ (admin::PARTITIONS): n }).to_string(),
            ),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };
    }
    (StatusCode::NOT_FOUND, admin::NOT_FOUND.into())
}

#[derive(Deserialize, Default)]
struct OrphanBody {
    #[serde(default)]
    candidates: Vec<u64>,
}

/// Purpose: Topic admin POST—reconcile OL orphan ledger candidates for a topic.
///
/// Steps:
/// 1. Auth check.
/// 2. If path ends with `/orphans/reconcile`, parse candidate ledger ids from JSON.
/// 3. [`Broker::reconcile_orphans`]; return Marked/Orphans or 500.
/// 4. Otherwise 404.
async fn topic_post(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path(path): axum::extract::Path<String>,
    body: String,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    if let Some(topic) = path.strip_suffix(paths::TOPIC_ORPHANS_RECONCILE_SUFFIX) {
        let parsed: OrphanBody = serde_json::from_str(&body).unwrap_or_default();
        return match b.reconcile_orphans(topic, &parsed.candidates).await {
            Ok((marked, orphans)) => (
                StatusCode::OK,
                json!({
                    (admin::MARKED): marked,
                    (admin::ORPHANS): orphans
                })
                .to_string(),
            ),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };
    }
    (StatusCode::NOT_FOUND, admin::NOT_FOUND.into())
}

/// Purpose: Return load-manager density alerts as JSON.
///
/// Steps:
/// 1. Auth check.
/// 2. Serialize [`Broker::load_alerts`] (fallback `[]` on serialize failure).
async fn alerts(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return unauthorized();
    }
    (
        StatusCode::OK,
        serde_json::to_string(&b.load_alerts())
            .unwrap_or_else(|_| admin::EMPTY_JSON_ARRAY.into()),
    )
}

/// Purpose: Expose broker stats under a Prometheus-friendly JSON envelope (no auth).
///
/// Steps:
/// 1. Read [`Broker::stats_json`].
/// 2. Wrap as `{"broker": <parsed-or-empty>}` and return 200.
async fn metrics(State(b): State<Arc<Broker>>) -> impl IntoResponse {
    let s = b.stats_json();
    (
        StatusCode::OK,
        Json(json!({
            (admin::BROKER): serde_json::from_str::<serde_json::Value>(&s).unwrap_or(json!({})),
        })),
    )
}
