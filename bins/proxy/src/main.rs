use om_proxy::{Config, Proxy};
use std::time::Duration;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .json()
        .init();

    let listen = std::env::var("LISTEN_ADDR").unwrap_or_else(|_| ":6650".into());
    let listen = if listen.starts_with(':') {
        format!("0.0.0.0{listen}")
    } else {
        listen
    };
    let brokers = std::env::var("DEFAULT_BROKER")
        .unwrap_or_else(|_| "127.0.0.1:6651".into())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let p = Proxy::new(Config {
        listen_addr: listen,
        brokers,
        shutdown_grace: Duration::from_secs(15),
        ..Config::default()
    });
    p.clone().start().await?;
    tokio::signal::ctrl_c().await.ok();
    p.stop().await;
    Ok(())
}