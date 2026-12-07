use om_broker::{env_config, Broker, BrokerDeps};
use om_metadata::open_from_env;
use om_ol::open_from_env as open_ol_from_env;
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .json()
        .init();

    let cfg = env_config();
    let meta = Arc::new(open_from_env().await?);
    let ol = open_ol_from_env().map_err(|e| anyhow::anyhow!("open-ledger: {e}"))?;
    let broker = Broker::new(
        cfg,
        BrokerDeps {
            meta,
            ol,
        },
    );
    broker.start().await?;

    shutdown_signal().await;
    let _ = broker.stop().await;
    Ok(())
}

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
