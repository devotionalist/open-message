//! Lightweight fault drill: POST drain against broker admin while optional load runs.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().init();
    let admin = std::env::var("ADMIN_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".into());
    let token = std::env::var("AUTH_TOKEN").unwrap_or_default();
    let client = reqwest::Client::new();
    let mut req = client.post(format!("{admin}/admin/v1/brokers/drain"));
    if !token.is_empty() {
        req = req.header("Authorization", format!("Bearer {token}"));
    }
    let resp = req.send().await?;
    tracing::info!(status=%resp.status(), "drain");
    Ok(())
}