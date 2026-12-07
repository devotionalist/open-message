//! HTTP CAS KV (metakv) for local/shared metadata.

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Clone)]
struct Entry {
    value: Vec<u8>,
    version: u64,
}

#[derive(Clone, Default)]
pub struct Server {
    data: Arc<Mutex<HashMap<String, Entry>>>,
}

#[derive(Serialize)]
struct KvResp {
    value: String,
    version: u64,
}

#[derive(Deserialize)]
struct KvPut {
    value: String,
}

impl Server {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/health", get(|| async { "ok" }))
            .route("/kv/{*key}", get(get_kv).put(put_kv).delete(del_kv))
            .route("/kv", get(list_kv))
            .with_state(self.clone())
    }

    pub async fn serve(self, addr: &str) -> anyhow::Result<()> {
        let app = self.router();
        let listener = tokio::net::TcpListener::bind(addr).await?;
        tracing::info!(%addr, "metakv listening");
        axum::serve(listener, app).await?;
        Ok(())
    }
}

async fn get_kv(State(s): State<Server>, Path(key): Path<String>) -> impl IntoResponse {
    let g = s.data.lock();
    match g.get(&key) {
        Some(e) => (
            StatusCode::OK,
            Json(KvResp {
                value: B64.encode(&e.value),
                version: e.version,
            }),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn put_kv(
    State(s): State<Server>,
    Path(key): Path<String>,
    headers: HeaderMap,
    Json(body): Json<KvPut>,
) -> impl IntoResponse {
    let expect: u64 = headers
        .get("X-Expect-Version")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let raw = match B64.decode(&body.value) {
        Ok(v) => v,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let mut g = s.data.lock();
    match g.get(&key) {
        None => {
            if expect != 0 {
                return StatusCode::CONFLICT.into_response();
            }
            g.insert(
                key,
                Entry {
                    value: raw,
                    version: 1,
                },
            );
            Json(KvResp {
                value: String::new(),
                version: 1,
            })
            .into_response()
        }
        Some(e) if e.version != expect => StatusCode::CONFLICT.into_response(),
        Some(e) => {
            let nv = e.version + 1;
            g.insert(
                key,
                Entry {
                    value: raw,
                    version: nv,
                },
            );
            Json(KvResp {
                value: String::new(),
                version: nv,
            })
            .into_response()
        }
    }
}

async fn del_kv(
    State(s): State<Server>,
    Path(key): Path<String>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let expect: u64 = headers
        .get("X-Expect-Version")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut g = s.data.lock();
    match g.get(&key) {
        None => StatusCode::NOT_FOUND.into_response(),
        Some(e) if e.version != expect => StatusCode::CONFLICT.into_response(),
        Some(_) => {
            g.remove(&key);
            StatusCode::OK.into_response()
        }
    }
}

async fn list_kv(State(s): State<Server>, headers: HeaderMap) -> impl IntoResponse {
    let prefix = headers
        .get("X-Prefix")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let g = s.data.lock();
    let keys: Vec<String> = g
        .keys()
        .filter(|k| k.starts_with(prefix))
        .cloned()
        .collect();
    Json(keys).into_response()
}

// silence unused import
#[allow(unused_imports)]
use axum::routing::delete as _;