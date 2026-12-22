//! Broker `/metrics` serves Prometheus text on `metrics_addr`, not Admin.
//!
//! Requires remote OL. Skips when `RemoteOl::from_env` fails.
//! Admin `GET /metrics` must 404 after port isolation (design 32 §7.2.1).

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::Store;
use om_ol::RemoteOl;
use std::sync::Arc;
use std::time::Duration;

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip broker metrics: remote OL unavailable ({e})");
            None
        }
    }
}

fn free_listen() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

/// Purpose: Start one Broker with Admin and metrics on distinct ephemeral ports.
///
/// Steps:
/// 1. Skip when remote OL is unavailable.
/// 2. Bind wire/admin/metrics to `127.0.0.1:0`-chosen addresses.
/// 3. Construct and [`Broker::start`]; return the Broker plus both HTTP bases.
async fn start_broker() -> Option<(Arc<Broker>, String, String)> {
    let ol = require_ol()?;
    let meta = Arc::new(Store::with_memory());
    let listen = free_listen();
    let admin = free_listen();
    let metrics = free_listen();
    let b = Broker::new(
        Config {
            broker_id: "metrics".into(),
            advertise: listen.clone(),
            listen_addr: listen,
            admin_addr: admin.clone(),
            metrics_addr: metrics.clone(),
            renew_every: Duration::from_secs(3600),
            num_bundles: 1,
            ..Default::default()
        },
        BrokerDeps { meta, ol },
    );
    b.start().await.unwrap();
    Some((b, admin, metrics))
}

#[tokio::test]
async fn metrics_http_lists_broker_series_and_admin_hides_metrics() {
    let Some((b, admin, metrics_cfg)) = start_broker().await else {
        return;
    };
    let metrics_addr = b.metrics_listen_addr().expect("metrics bound");
    assert!(
        metrics_addr.ends_with(metrics_cfg.rsplit(':').next().unwrap()),
        "bound {metrics_addr} vs cfg {metrics_cfg}"
    );

    let metrics_url = format!("http://{metrics_addr}{}", om_admin::paths::METRICS);
    let body = reqwest::get(&metrics_url).await.unwrap();
    assert_eq!(body.status(), reqwest::StatusCode::OK);
    let text = body.text().await.unwrap();
    assert!(text.contains(om_admin::prom_broker::UP), "{text}");
    assert!(
        text.contains(om_admin::prom_broker::PRODUCE_REQUESTS),
        "{text}"
    );
    assert!(
        text.contains(om_admin::prom_broker::TOKIO_WORKERS),
        "{text}"
    );
    assert!(
        !text.contains(om_admin::prom_topic::PRODUCE_OK),
        "default /metrics must not list topic series: {text}"
    );
    assert!(
        !text.contains(om_admin::prom_broker::ORPHAN_PENDING),
        "reconcile gauges must stay unpublished before the first successful pass: {text}"
    );
    assert!(
        !text.contains(om_admin::prom_broker::INDEX_LEDGER_MISSING_OL),
        "reconcile gauges must stay unpublished before the first successful pass: {text}"
    );

    let topics_url = format!("http://{metrics_addr}{}", om_admin::paths::METRICS_TOPICS);
    let topics_body = reqwest::get(&topics_url).await.unwrap();
    assert_eq!(topics_body.status(), reqwest::StatusCode::OK);
    let topics_text = topics_body.text().await.unwrap();
    assert!(
        topics_text.contains(om_admin::prom_topic::PRODUCE_OK),
        "{topics_text}"
    );
    assert!(
        topics_text.contains(om_admin::prom_topic::BACKLOG_MESSAGES),
        "{topics_text}"
    );
    assert!(
        topics_text.contains(om_admin::prom_topic::LEDGERS),
        "{topics_text}"
    );
    assert!(
        topics_text.contains(om_admin::prom_topic::OPEN_ENTRIES),
        "{topics_text}"
    );
    assert!(
        !text.contains(om_admin::prom_topic::LEDGERS),
        "default /metrics must not list topic ledger series: {text}"
    );
    assert!(
        topics_text.contains(om_admin::prom_ns::CONSUME_BYTES),
        "{topics_text}"
    );

    let health = format!("http://{admin}{}", om_admin::paths::HEALTH);
    let mut admin_ready = false;
    for _ in 0..40 {
        if reqwest::get(&health)
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            admin_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(admin_ready, "admin did not listen on {admin}");

    let admin_metrics = format!("http://{admin}{}", om_admin::paths::METRICS);
    let admin_resp = reqwest::get(&admin_metrics).await.unwrap();
    assert_eq!(admin_resp.status(), reqwest::StatusCode::NOT_FOUND);
    let _ = b.stop().await;
}
