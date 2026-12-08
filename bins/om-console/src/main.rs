//! Console process: serve SPA + BFF APIs for topology and Admin proxy.
//!
//! Env:
//!   LISTEN_ADDR              default `:8090` → `0.0.0.0:8090`
//!   OM_CONSOLE_TOKEN         optional Bearer for Browser→BFF
//!   OM_CONSOLE_BROKER_ADMIN  `brokerId=http://host:8080,...`
//!   OM_CONSOLE_STATIC        SPA dist directory (default `web/console/dist`)
//!   METADATA_* / OXIA_*      Meta backend (via om_metadata::open_from_env)
//!   PROXY_URLS / BOOKIE_ADDRS / OXIA_ADDR  optional topology decoration

use om_console::{from_env, resolve_static_dir, serve};

/// Purpose: Run the Console BFF until the process is killed.
///
/// Steps:
/// 1. Init JSON tracing from `RUST_LOG`.
/// 2. Load [`from_env`] and resolve SPA static directory.
/// 3. [`serve`] until axum exits.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .json()
        .init();

    let mut cfg = from_env();
    cfg.static_dir = resolve_static_dir(cfg.static_dir);
    serve(cfg).await
}
