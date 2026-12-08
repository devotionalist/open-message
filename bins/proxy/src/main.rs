//! Proxy binary: client ingress that Lookups and forwards to topic Owners.
//!
//! Env:
//!   LISTEN_ADDR       client listen address (default `:6650` → `0.0.0.0:6650`)
//!   DEFAULT_BROKER    comma-separated bootstrap brokers (default `127.0.0.1:6651`)
//!   RUST_LOG          tracing filter

use om_proxy::{Config, Proxy};
use om_wire::env;
use std::time::Duration;

/// Purpose: Run the OM proxy process until SIGINT/SIGTERM-style ctrl-c.
///
/// Steps:
/// 1. Init JSON tracing from `RUST_LOG`.
/// 2. Normalize `LISTEN_ADDR` (`:port` → `0.0.0.0:port`).
/// 3. Parse comma-separated `DEFAULT_BROKER` bootstrap list.
/// 4. Construct [`Proxy`] with 15s shutdown grace and start accept loop.
/// 5. Await ctrl-c, then [`Proxy::stop`].
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .json()
        .init();

    let listen = std::env::var(env::LISTEN_ADDR).unwrap_or_else(|_| ":6650".into());
    let listen = if listen.starts_with(':') {
        format!("0.0.0.0{listen}")
    } else {
        listen
    };
    let brokers = std::env::var(env::DEFAULT_BROKER)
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
