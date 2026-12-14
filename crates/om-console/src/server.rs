//! Axum router: topology, capabilities, admin reverse-proxy, SPA static files.

use crate::catalog::build_catalog;
use crate::config::Config;
use crate::keys::{http as http_keys, paths, GAPS, IMPLEMENTED};
use crate::topology::{build_topology, Topology};
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::{Json, Router};
use om_metadata::Store;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};

/// Shared BFF application state.
#[derive(Clone)]
pub struct AppState {
    pub meta: Arc<Store>,
    pub cfg: Config,
    pub http: reqwest::Client,
}

/// Purpose: Build the Console BFF router (API + SPA fallback).
///
/// Steps:
/// 1. Register topology / capabilities / admin proxy routes with auth gate.
/// 2. Layer permissive CORS for local SPA/dev.
/// 3. Nest static SPA under `/` with `index.html` fallback when `static_dir` exists.
pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route(paths::TOPOLOGY, get(topology))
        .route(paths::CAPABILITIES, get(capabilities))
        .route(paths::CATALOG, get(catalog))
        .route(paths::ADMIN_PROXY, any(admin_proxy))
        .with_state(state.clone());

    let static_dir = state.cfg.static_dir.clone();
    let mut app = Router::new().merge(api).layer(CorsLayer::permissive());
    if static_dir.is_dir() {
        let index = static_dir.join("index.html");
        let serve = ServeDir::new(&static_dir)
            .not_found_service(ServeFile::new(index));
        app = app.fallback_service(serve);
    } else {
        tracing::warn!(
            path = %static_dir.display(),
            "SPA static dir missing; API-only mode"
        );
    }
    app
}

/// Purpose: Reject when `OM_CONSOLE_TOKEN` is set and Authorization mismatches.
fn console_auth_ok(cfg: &Config, headers: &HeaderMap) -> bool {
    if cfg.console_token.is_empty() {
        return true;
    }
    headers
        .get(http_keys::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(|v| v == format!("{}{}", http_keys::BEARER_PREFIX, cfg.console_token))
        .unwrap_or(false)
}

fn unauthorized() -> Response {
    (StatusCode::UNAUTHORIZED, "unauthorized").into_response()
}

/// Purpose: Return aggregated topology for the SPA diagram.
///
/// Steps: auth → [`build_topology`] using Meta + admin probes with request Bearer.
async fn topology(
    State(st): State<AppState>,
    headers: HeaderMap,
) -> Response {
    if !console_auth_ok(&st.cfg, &headers) {
        return unauthorized();
    }
    let bearer = headers
        .get(http_keys::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    match build_topology_with_auth(&st, &bearer).await {
        Ok(t) => Json(t).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn build_topology_with_auth(
    st: &AppState,
    authorization: &str,
) -> anyhow::Result<Topology> {
    // Probe helpers read `console_token` as the Broker Admin Bearer.
    let mut cfg = st.cfg.clone();
    cfg.console_token = bearer_for_upstream(&st.cfg, authorization);
    build_topology(&st.meta, &cfg, &st.http).await
}

/// Prefer request Bearer; else configured upstream token (local K8s default).
fn bearer_for_upstream(cfg: &Config, authorization: &str) -> String {
    if authorization.starts_with(http_keys::BEARER_PREFIX) {
        return authorization[http_keys::BEARER_PREFIX.len()..].to_string();
    }
    cfg.upstream_token.clone()
}

/// Purpose: Return Meta-backed resource catalog (tenants / ns / bundles / topics).
async fn catalog(State(st): State<AppState>, headers: HeaderMap) -> Response {
    if !console_auth_ok(&st.cfg, &headers) {
        return unauthorized();
    }
    match build_catalog(&st.meta).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// Purpose: List implemented Admin capabilities vs design/25 gaps.
async fn capabilities(State(st): State<AppState>, headers: HeaderMap) -> Response {
    if !console_auth_ok(&st.cfg, &headers) {
        return unauthorized();
    }
    Json(json!({
        "implemented": IMPLEMENTED,
        "gaps": GAPS,
        "brokerAdminMapped": st.cfg.broker_admin.keys().collect::<Vec<_>>(),
    }))
    .into_response()
}

/// Purpose: Reverse-proxy one Broker Admin HTTP path.
///
/// Steps:
/// 1. Auth gate for console token.
/// 2. Resolve admin base from `OM_CONSOLE_BROKER_ADMIN`.
/// 3. Forward method/headers/body **and query string** to `{base}/{path}?…`
///    (required for ops like ledger delete `?confirm=delete`).
/// 4. Return upstream status + body.
async fn admin_proxy(
    State(st): State<AppState>,
    Path((broker_id, path)): Path<(String, String)>,
    headers: HeaderMap,
    req: Request,
) -> Response {
    if !console_auth_ok(&st.cfg, &headers) {
        return unauthorized();
    }
    let Some(base) = st.cfg.broker_admin.get(&broker_id) else {
        return (
            StatusCode::NOT_FOUND,
            format!("no OM_CONSOLE_BROKER_ADMIN entry for {broker_id}"),
        )
            .into_response();
    };
    let path = path.trim_start_matches('/');
    let mut url = format!("{}/{path}", base.trim_end_matches('/'));
    if let Some(q) = req.uri().query() {
        url.push('?');
        url.push_str(q);
    }
    let method = req.method().clone();
    let body = axum::body::to_bytes(req.into_body(), 16 * 1024 * 1024)
        .await
        .unwrap_or_default();

    let mut rb = st.http.request(method, &url).body(body.to_vec());
    if let Some(auth) = headers.get(http_keys::AUTHORIZATION) {
        rb = rb.header(http_keys::AUTHORIZATION, auth.clone());
    } else if !st.cfg.upstream_token.is_empty() {
        rb = rb.header(
            http_keys::AUTHORIZATION,
            format!("{}{}", http_keys::BEARER_PREFIX, st.cfg.upstream_token),
        );
    }
    if let Some(ct) = headers.get(axum::http::header::CONTENT_TYPE) {
        rb = rb.header(axum::http::header::CONTENT_TYPE, ct.clone());
    }

    match rb.send().await {
        Ok(upstream) => {
            let status =
                StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut builder = Response::builder().status(status);
            if let Some(ct) = upstream.headers().get(reqwest::header::CONTENT_TYPE) {
                if let Ok(v) = ct.to_str() {
                    builder = builder.header(axum::http::header::CONTENT_TYPE, v);
                }
            }
            let bytes = upstream.bytes().await.unwrap_or_default();
            builder
                .body(Body::from(bytes))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(e) => (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    }
}

/// Purpose: Open Meta + bind Console BFF until process exit.
///
/// Steps:
/// 1. [`om_metadata::open_from_env`].
/// 2. Build [`AppState`] and [`router`].
/// 3. `axum::serve` on `cfg.listen_addr`.
pub async fn serve(cfg: Config) -> anyhow::Result<()> {
    let meta = Arc::new(om_metadata::open_from_env().await?);
    let http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()?;
    let listen = cfg.listen_addr.clone();
    let static_hint = cfg.static_dir.clone();
    let state = AppState { meta, cfg, http };
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    tracing::info!(%listen, static_dir=%static_hint.display(), "console BFF listening");
    axum::serve(listener, app).await?;
    Ok(())
}

/// Resolve SPA dist relative to CWD or crate-relative fallbacks.
pub fn resolve_static_dir(preferred: PathBuf) -> PathBuf {
    if preferred.is_dir() {
        return preferred;
    }
    for cand in ["web/console/dist", "../web/console/dist", "../../web/console/dist"] {
        let p = PathBuf::from(cand);
        if p.is_dir() {
            return p;
        }
    }
    preferred
}
