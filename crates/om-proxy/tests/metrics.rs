//! Proxy `/metrics` serves Prometheus text when `metrics_addr` is set.

use om_proxy::{Config, Proxy};
use std::time::Duration;

#[tokio::test]
async fn metrics_http_lists_proxy_series() {
    let p = Proxy::new(Config {
        listen_addr: "127.0.0.1:0".into(),
        brokers: vec!["127.0.0.1:1".into()],
        shutdown_grace: Duration::from_millis(200),
        broker_refresh: Duration::ZERO,
        metrics_addr: "127.0.0.1:0".into(),
        ..Config::default()
    });
    p.clone().start().await.unwrap();
    let addr = p.metrics_listen_addr().expect("metrics bound");
    let url = format!("http://{addr}{}", om_admin::paths::METRICS);
    let body = reqwest::get(&url).await.unwrap().text().await.unwrap();
    assert!(body.contains(om_admin::prom_proxy::UP), "{body}");
    assert!(body.contains(om_admin::prom_proxy::CONNECTIONS), "{body}");
    assert!(body.contains(om_admin::prom_proxy::TOKIO_WORKERS), "{body}");
    p.stop().await;
}
