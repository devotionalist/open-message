//! Integration: graceful [`Proxy::stop`] closes the listen socket.

use om_proxy::{Config, Proxy};
use std::time::Duration;

/// After `stop`, new TCP connects to the former listen address must fail.
#[tokio::test]
async fn stop_closes_listener() {
    let p = Proxy::new(Config {
        listen_addr: "127.0.0.1:0".into(),
        brokers: vec!["127.0.0.1:1".into()],
        shutdown_grace: Duration::from_millis(200),
        broker_refresh: Duration::ZERO,
        ..Config::default()
    });
    p.clone().start().await.unwrap();
    let addr = p.listen_addr().expect("bound");
    p.stop().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        tokio::net::TcpStream::connect(&addr).await.is_err(),
        "listener should be closed after stop"
    );
}
