//! Proxy binary: client ingress that Lookups and forwards to topic Owners.
//!
//! Env:
//!   LISTEN_ADDR              client listen address (default `:6650` → `0.0.0.0:6650`)
//!   ADVERTISE_ADDR           Lookup `brokerUrl` returned to clients (K8s: Proxy Service DNS)
//!   DEFAULT_BROKER           comma-separated bootstrap **seed** brokers (design/14 §6.1)
//!   OM_BROKER_REFRESH_SECS   roster period fallback (default 5; `0` disables refresh)
//!   OXIA_ADDR / OXIA_PREFIX  OM Meta Oxia for NodeStore + `part/` **watch** (optional; period/lazy Admin if unset)
//!   OM_ADMIN_PORT            Broker Admin port derived from OM advertise (default 8080)
//!   AUTH_TOKEN / OM_AUTH_TOKEN  Bearer for Admin NodeStore list
//!   OM_METRICS_ADDR          Prometheus listen (default `:9090`; empty disables)
//!   RUST_LOG                 tracing filter
//!   OM_TOKIO_CONSOLE         `1` serves tokio-console (default off)
//!   OM_TOKIO_CONSOLE_ADDR    tokio-console listen (default `127.0.0.1:6669`)
//!   OTEL_EXPORTER_OTLP_ENDPOINT  optional OTLP span export

use om_proxy::{Config, Proxy};
use om_wire::env;
use om_wire::runtime;
use std::time::Duration;

/// Purpose: Run the OM proxy process until SIGINT or SIGTERM.
///
/// Steps:
/// 1. Build a Tokio runtime with OS threads capped (`workers=1×CPU`, blocking=`2×CPU`).
/// 2. Init JSON tracing from `RUST_LOG`.
/// 3. Normalize `LISTEN_ADDR` (`:port` → `0.0.0.0:port`); read optional `ADVERTISE_ADDR`.
/// 4. Parse seed `DEFAULT_BROKER`, refresh period, Oxia watch, admin port, auth token.
/// 5. Construct [`Proxy`] with 15s shutdown grace and start accept + roster watch/refresh.
/// 6. Await SIGINT/SIGTERM, then [`Proxy::stop`].
fn main() -> anyhow::Result<()> {
    let rt = runtime::build_capped();
    rt.block_on(async_main())
}

async fn async_main() -> anyhow::Result<()> {
    om_telemetry::init("om-proxy").map_err(|e| anyhow::anyhow!(e))?;

    let listen = std::env::var(env::LISTEN_ADDR).unwrap_or_else(|_| ":6650".into());
    let listen = if listen.starts_with(':') {
        format!("0.0.0.0{listen}")
    } else {
        listen
    };
    let advertise_addr = std::env::var(env::ADVERTISE_ADDR).unwrap_or_default();
    let brokers = std::env::var(env::DEFAULT_BROKER)
        .unwrap_or_else(|_| "127.0.0.1:6651".into())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let refresh_secs = std::env::var(env::BROKER_REFRESH_SECS)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(5);
    let admin_port = std::env::var(env::ADMIN_PORT)
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(8080);
    let auth_token = std::env::var(env::AUTH_TOKEN_LEGACY)
        .or_else(|_| std::env::var(env::AUTH_TOKEN))
        .unwrap_or_default();
    let oxia_addr = std::env::var(env::OXIA_ADDR).unwrap_or_default();
    let oxia_prefix = std::env::var(env::OXIA_PREFIX).unwrap_or_else(|_| "/om/".into());
    let metrics_addr = match std::env::var(env::METRICS_ADDR) {
        Ok(v) => v,
        Err(_) => om_proxy::DEFAULT_PROXY_METRICS_ADDR.to_string(),
    };
    let p = Proxy::new(Config {
        listen_addr: listen,
        advertise_addr,
        brokers,
        shutdown_grace: Duration::from_secs(15),
        broker_refresh: Duration::from_secs(refresh_secs),
        auth_token,
        admin_port,
        oxia_addr,
        oxia_prefix,
        metrics_addr,
        ..Config::default()
    });
    p.clone().start().await?;
    shutdown_signal().await;
    p.stop().await;
    Ok(())
}

/// Block until Ctrl-C (or SIGTERM on Unix).
///
/// Steps:
/// 1. Arm async waiters for Ctrl-C and (on Unix) SIGTERM.
/// 2. `select!` until either signal fires.
/// 3. Return so the caller can stop the proxy.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c().await.ok();
    };
    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sig = signal(SignalKind::terminate()).ok();
        if let Some(s) = sig.as_mut() {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
