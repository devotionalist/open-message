//! Broker roster prefers NodeStore Admin Serving addrs over seed (design/14 §6.1).

use om_proxy::{Config, Proxy};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Minimal HTTP/1.1 JSON responder for `GET /admin/v1/brokers`.
async fn serve_brokers_json(listener: TcpListener, body: &'static str) {
    loop {
        let Ok((mut s, _)) = listener.accept().await else {
            break;
        };
        let mut buf = [0u8; 1024];
        let _ = s.read(&mut buf).await;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = s.write_all(resp.as_bytes()).await;
    }
}

#[tokio::test]
async fn roster_publishes_serving_from_admin() {
    let admin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_addr = admin.local_addr().unwrap();
    let admin_port = admin_addr.port();
    // Seed host matches Admin; OM port unused for HTTP (Admin derived as host:admin_port).
    let seed = format!("127.0.0.1:{admin_port}");
    let body = r#"[{"brokerId":"b0","addr":"10.0.0.7:6650","status":"Serving"},{"brokerId":"b1","addr":"10.0.0.8:6650","status":"Draining"}]"#;
    tokio::spawn(serve_brokers_json(admin, body));

    let proxy = Proxy::new(Config {
        listen_addr: "127.0.0.1:0".into(),
        brokers: vec![seed.clone()],
        shutdown_grace: Duration::from_millis(200),
        broker_refresh: Duration::from_millis(100),
        auth_token: String::new(),
        admin_port,
        ..Config::default()
    });
    proxy.clone().start().await.unwrap();

    let mut got = Vec::new();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        got = proxy.broker_roster();
        if got == vec!["10.0.0.7:6650".to_string()] {
            break;
        }
    }
    assert_eq!(
        got,
        vec!["10.0.0.7:6650".to_string()],
        "roster should publish Serving-only NodeStore addrs; seed was {seed}"
    );
    proxy.stop().await;
}
