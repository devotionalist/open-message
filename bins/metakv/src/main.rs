use om_metakv::Server;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let addr = std::env::var("LISTEN_ADDR")
        .or_else(|_| std::env::var("METAKV_ADDR"))
        .unwrap_or_else(|_| "0.0.0.0:6700".into());
    let addr = if addr.starts_with(':') {
        format!("0.0.0.0{addr}")
    } else {
        addr
    };
    Server::new().serve(&addr).await
}