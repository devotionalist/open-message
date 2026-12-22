//! Broker binary: wire server + admin, configured from the environment.
//!
//! Env (via `om_broker::env_config` and metadata/OL open helpers):
//!   BROKER_ID / HOSTNAME     broker identity (default `broker-0`)
//!   ADVERTISE_ADDR           advertised client address
//!   ADVERTISE_SUFFIX         suffix when deriving advertise from id (default `:6650`)
//!   LISTEN_ADDR              wire listen (`:6650` → `0.0.0.0:6650`); **data plane is Proxy-only** —
//!                            in production bind an internal interface / ClusterIP, do not expose to apps
//!   ADMIN_ADDR               admin HTTP listen (ops plane; not the user message path)
//!   OM_METRICS_ADDR          Prometheus listen (default `:9091`; empty disables)
//!   AUTH_TOKEN               optional shared auth token
//!   OL_E / OL_QW / OL_QA     open-ledger quorum
//!   OM_E1_LOSS_POLICY        E=1 continue-service / lost policy (default on; `0`/`false` disables)
//!   OM_E1_LOST_AFTER_SECS    seconds before an unreachable E=1 ledger is marked lost (`0` = never)
//!   MIN_BOOKIES / MIN_BROKERS / MIN_BOOKIE_CREATE_RATIO_PCT  Create admission floors
//!   PERSIST_IDEM             persist idempotency keys (`1`/`true`)
//!   OM_ROLL_MAX_ENTRIES      size roll (default 100000; `0` disables)
//!   ROLL_EVERY               time roll seconds (`0` / unset disables)
//!   OM_ACK_TIMEOUT_MS        unacked redelivery timeout (default 30000; `0` disables)
//!   OM_CURSOR_FLUSH_MS       per-sub cursor persist interval (default 1000)
//!   OM_CURSOR_FLUSH_MAX      max subscriptions persisted per scan (default 1024)
//!   OM_CURSOR_FLUSH_CONCURRENCY  concurrent cursor CAS (default 64)
//!   RUST_LOG                 tracing filter
//!   OM_TOKIO_CONSOLE         `1` serves tokio-console (default off)
//!   OM_TOKIO_CONSOLE_ADDR    tokio-console listen (default `127.0.0.1:6669`)
//!   OTEL_EXPORTER_OTLP_ENDPOINT  optional OTLP span export
//!
//! Also: metadata and open-ledger backends are opened from their own env
//! (`om_metadata::open_from_env`, `om_ol::open_from_env`).

use om_broker::{env_config, Broker, BrokerDeps};
use om_metadata::open_from_env;
use om_ol::open_from_env as open_ol_from_env;
use om_wire::runtime;
use std::sync::Arc;

/// Purpose: Run one broker process until SIGINT/SIGTERM.
///
/// Steps:
/// 1. Build a Tokio runtime with OS threads capped (`workers=1×CPU`, blocking=`2×CPU`).
/// 2. Init JSON tracing from `RUST_LOG`.
/// 3. Build [`Config`] via [`env_config`]; open metadata + OL from env.
/// 4. Construct [`Broker`], [`Broker::start`] (wire + renew + admin + metrics).
/// 5. Await shutdown signal, then [`Broker::stop`].
fn main() -> anyhow::Result<()> {
    let rt = runtime::build_capped();
    rt.block_on(async_main())
}

async fn async_main() -> anyhow::Result<()> {
    om_telemetry::init("om-broker").map_err(|e| anyhow::anyhow!(e))?;

    let cfg = env_config();
    let meta = Arc::new(open_from_env().await?);
    let ol = open_ol_from_env().map_err(|e| anyhow::anyhow!("open-ledger: {e}"))?;
    let broker = Broker::new(cfg, BrokerDeps { meta, ol });
    broker.start().await?;

    shutdown_signal().await;
    let _ = broker.stop().await;
    Ok(())
}

/// Block until Ctrl-C (or SIGTERM on Unix).
///
/// Steps:
/// 1. Arm async waiters for Ctrl-C and (on Unix) SIGTERM.
/// 2. `select!` until either signal fires.
/// 3. Return so the caller can stop the broker.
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
