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

pub async fn serve_admin(broker: Arc<Broker>, addr: &str) -> anyhow::Result<()> {
    let app = Router::new()
        .route("/admin/v1/health", get(|| async { "ok" }))
        .route("/admin/v1/stats", get(stats))
        .route("/admin/v1/brokers/drain", post(drain))
        .route("/admin/v1/brokers/scale-in-check", get(scale_in))
        .route(
            "/admin/v1/namespaces/{ns}/bundles/{bundle}/unload",
            post(unload),
        )
        .route(
            "/admin/v1/namespaces/{ns}/bundles/{bundle}/assign-standby",
            post(assign_standby),
        )
        .route(
            "/admin/v1/namespaces/{ns}/bundles/{bundle}/promote",
            post(promote),
        )
        .route("/admin/v1/namespaces/{ns}/policies", put(put_policy))
        .route("/admin/v1/topics/{*path}", put(topic_put).post(topic_post))
        .route("/admin/v1/load/alerts", get(alerts))
        .route("/metrics", get(metrics))
        .with_state(broker);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "admin listening");
    axum::serve(listener, app).await?;
    Ok(())
}

fn auth_ok(broker: &Broker, headers: &HeaderMap) -> bool {
    let token = broker.cfg().auth_token.clone();
    if token.is_empty() {
        return true;
    }
    headers
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .map(|v| v == format!("Bearer {token}"))
        .unwrap_or(false)
}

async fn stats(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    }
    (StatusCode::OK, b.stats_json())
}

async fn drain(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    }
    let _ = b.drain().await;
    (StatusCode::OK, r#"{"status":"draining"}"#.to_string())
}

#[derive(Deserialize)]
struct ScaleQ {
    ns: Option<String>,
    after: Option<i32>,
}

async fn scale_in(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    Query(q): Query<ScaleQ>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    }
    let ns = q.ns.unwrap_or_else(|| "default".into());
    let after = q.after.unwrap_or(0);
    let ok = b.can_scale_in(&ns, after);
    let body = json!({
        "allowed": ok,
        "minBrokers": b.policy(&ns).min_brokers,
    })
    .to_string();
    let code = if ok {
        StatusCode::OK
    } else {
        StatusCode::CONFLICT
    };
    (code, body)
}

async fn unload(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path((ns, bundle)): axum::extract::Path<(String, String)>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    }
    match b.unload_bundle(&ns, &bundle).await {
        Ok(()) => (StatusCode::OK, r#"{"unloaded":true}"#.into()),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn assign_standby(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path((ns, bundle)): axum::extract::Path<(String, String)>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    }
    match b.assign_standby(&ns, &bundle).await {
        Ok(()) => (StatusCode::OK, r#"{"standby":true}"#.into()),
        Err(e) => (StatusCode::CONFLICT, e.to_string()),
    }
}

async fn promote(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path((ns, bundle)): axum::extract::Path<(String, String)>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    }
    match b.promote_standby(&ns, &bundle).await {
        Ok(()) => (StatusCode::OK, r#"{"promoted":true}"#.into()),
        Err(e) => (StatusCode::CONFLICT, e.to_string()),
    }
}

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
}

async fn put_policy(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path(ns): axum::extract::Path<String>,
    Json(body): Json<PolicyBody>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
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
    (StatusCode::OK, r#"{"ok":true}"#.to_string())
}

async fn topic_put(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path(path): axum::extract::Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    }
    if let Some(base) = path.strip_suffix("/partitions") {
        let n = q.get("n").and_then(|s| s.parse().ok()).unwrap_or(2);
        let n = if n <= 0 { 2 } else { n };
        return match b.ensure_partitioned_topic(base, n).await {
            Ok(()) => (
                StatusCode::OK,
                json!({"partitions": n}).to_string(),
            ),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };
    }
    (StatusCode::NOT_FOUND, "not found".into())
}

#[derive(Deserialize, Default)]
struct OrphanBody {
    #[serde(default)]
    candidates: Vec<u64>,
}

async fn topic_post(
    State(b): State<Arc<Broker>>,
    headers: HeaderMap,
    axum::extract::Path(path): axum::extract::Path<String>,
    body: String,
) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    }
    if let Some(topic) = path.strip_suffix("/orphans/reconcile") {
        let parsed: OrphanBody = serde_json::from_str(&body).unwrap_or_default();
        return match b.reconcile_orphans(topic, &parsed.candidates).await {
            Ok((marked, orphans)) => (
                StatusCode::OK,
                json!({"Marked": marked, "Orphans": orphans}).to_string(),
            ),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };
    }
    (StatusCode::NOT_FOUND, "not found".into())
}

async fn alerts(State(b): State<Arc<Broker>>, headers: HeaderMap) -> impl IntoResponse {
    if !auth_ok(&b, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
    }
    (StatusCode::OK, serde_json::to_string(&b.load_alerts()).unwrap_or_else(|_| "[]".into()))
}

async fn metrics(State(b): State<Arc<Broker>>) -> impl IntoResponse {
    let s = b.stats_json();
    (
        StatusCode::OK,
        Json(json!({
            "broker": serde_json::from_str::<serde_json::Value>(&s).unwrap_or(json!({})),
        })),
    )
}
