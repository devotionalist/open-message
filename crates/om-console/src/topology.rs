//! Aggregate cluster topology from Meta NodeStore + optional env decoration.

use crate::config::Config;
use crate::keys::kind;
use om_metadata::Store;
use serde::Serialize;
use serde_json::{json, Value};

/// One node in the topology graph.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TopoNode {
    pub id: String,
    pub kind: String,
    pub label: String,
    pub status: Option<String>,
    pub addr: Option<String>,
    pub admin_base: Option<String>,
    pub stats: Option<Value>,
    pub health_ok: Option<bool>,
    pub source: String,
}

/// Directed edge between topology nodes.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TopoEdge {
    pub from: String,
    pub to: String,
    pub relation: String,
}

/// Full topology payload for `GET /api/v1/topology`.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Topology {
    pub nodes: Vec<TopoNode>,
    pub edges: Vec<TopoEdge>,
    pub generated_at_unix_ms: i64,
}

/// Build topology from Meta brokers, optional admin probes, and env decoration.
///
/// Steps:
/// 1. List broker ids from Meta; load each [`om_metadata::BrokerNode`].
/// 2. Attach admin base from config map; optionally GET health/stats when base present.
/// 3. Add configured proxy / bookie / oxia nodes and edges (source=`config`).
/// 4. Stamp `generated_at_unix_ms`.
pub async fn build_topology(
    meta: &Store,
    cfg: &Config,
    http: &reqwest::Client,
) -> anyhow::Result<Topology> {
    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    let broker_ids = meta.list_brokers().await.unwrap_or_default();
    for id in &broker_ids {
        let (status, addr) = match meta.get_node(id).await {
            Ok(rec) => (Some(rec.value.status), Some(rec.value.addr)),
            Err(_) => (None, None),
        };
        let admin_base = cfg.broker_admin.get(id).cloned();
        let mut health_ok = None;
        let mut stats = None;
        if let Some(base) = admin_base.as_ref() {
            let auth = cfg.console_token.clone();
            health_ok = Some(probe_health(http, base, &auth).await);
            stats = probe_stats(http, base, &auth).await;
        }
        nodes.push(TopoNode {
            id: id.clone(),
            kind: kind::BROKER.into(),
            label: id.clone(),
            status,
            addr,
            admin_base,
            stats,
            health_ok,
            source: "meta".into(),
        });
    }

    for (i, url) in cfg.proxy_urls.iter().enumerate() {
        let id = format!("proxy-{i}");
        nodes.push(TopoNode {
            id: id.clone(),
            kind: kind::PROXY.into(),
            label: url.clone(),
            status: None,
            addr: Some(url.clone()),
            admin_base: None,
            stats: None,
            health_ok: None,
            source: "config".into(),
        });
        for b in &broker_ids {
            edges.push(TopoEdge {
                from: id.clone(),
                to: b.clone(),
                relation: "forwards".into(),
            });
        }
    }

    for (i, addr) in cfg.bookie_addrs.iter().enumerate() {
        let id = format!("bookie-{i}");
        nodes.push(TopoNode {
            id: id.clone(),
            kind: kind::BOOKIE.into(),
            label: addr.clone(),
            status: None,
            addr: Some(addr.clone()),
            admin_base: None,
            stats: None,
            health_ok: None,
            source: "config".into(),
        });
        for b in &broker_ids {
            edges.push(TopoEdge {
                from: b.clone(),
                to: id.clone(),
                relation: "stores".into(),
            });
        }
    }

    if let Some(oxia) = &cfg.oxia_addr {
        let id = "oxia-meta".to_string();
        nodes.push(TopoNode {
            id: id.clone(),
            kind: kind::META.into(),
            label: oxia.clone(),
            status: None,
            addr: Some(oxia.clone()),
            admin_base: None,
            stats: None,
            health_ok: None,
            source: "config".into(),
        });
        for b in &broker_ids {
            edges.push(TopoEdge {
                from: b.clone(),
                to: id.clone(),
                relation: "meta".into(),
            });
        }
    }

    Ok(Topology {
        nodes,
        edges,
        generated_at_unix_ms: now,
    })
}

async fn probe_health(http: &reqwest::Client, base: &str, token: &str) -> bool {
    let url = format!(
        "{}{}",
        trim_slash(base),
        om_broker::keys::paths::HEALTH
    );
    let mut req = http.get(&url);
    if !token.is_empty() {
        req = req.header(
            crate::keys::http::AUTHORIZATION,
            format!("{}{token}", crate::keys::http::BEARER_PREFIX),
        );
    }
    match req.send().await {
        Ok(r) => r.status().is_success(),
        Err(_) => false,
    }
}

async fn probe_stats(
    http: &reqwest::Client,
    base: &str,
    token: &str,
) -> Option<Value> {
    let url = format!("{}{}", trim_slash(base), om_broker::keys::paths::STATS);
    let mut req = http.get(&url);
    if !token.is_empty() {
        req = req.header(
            crate::keys::http::AUTHORIZATION,
            format!("{}{token}", crate::keys::http::BEARER_PREFIX),
        );
    }
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let text = resp.text().await.ok()?;
    serde_json::from_str(&text).ok().or_else(|| Some(json!({ "raw": text })))
}

fn trim_slash(s: &str) -> &str {
    s.trim_end_matches('/')
}
