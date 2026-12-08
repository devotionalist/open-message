//! Console BFF runtime configuration from the process environment.

use crate::keys::env;
use std::collections::HashMap;
use std::path::PathBuf;

/// Runtime configuration for the Console BFF.
#[derive(Clone, Debug)]
pub struct Config {
    pub listen_addr: String,
    /// When non-empty, Browser→BFF requires matching Bearer token.
    pub console_token: String,
    /// Forwarded to Broker Admin when the request has no Authorization.
    pub upstream_token: String,
    /// `brokerId` → Admin HTTP base (`http://host:8080`).
    pub broker_admin: HashMap<String, String>,
    pub proxy_urls: Vec<String>,
    pub bookie_addrs: Vec<String>,
    pub oxia_addr: Option<String>,
    pub static_dir: PathBuf,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: env::DEFAULT_LISTEN.into(),
            console_token: String::new(),
            upstream_token: String::new(),
            broker_admin: HashMap::new(),
            proxy_urls: Vec::new(),
            bookie_addrs: Vec::new(),
            oxia_addr: None,
            static_dir: PathBuf::from("web/console/dist"),
        }
    }
}

/// Build [`Config`] from environment.
///
/// Steps:
/// 1. Read listen / token / static dir with defaults.
/// 2. Parse `OM_CONSOLE_BROKER_ADMIN` as `id=url,id2=url2`.
/// 3. Split optional `PROXY_URLS` / `BOOKIE_ADDRS`; optional `OXIA_ADDR`.
pub fn from_env() -> Config {
    let mut c = Config::default();
    if let Ok(v) = std::env::var(env::LISTEN_ADDR) {
        c.listen_addr = normalize_listen(&v);
    } else {
        c.listen_addr = normalize_listen(env::DEFAULT_LISTEN);
    }
    if let Ok(v) = std::env::var(env::CONSOLE_TOKEN) {
        c.console_token = v;
    }
    if let Ok(v) = std::env::var(env::UPSTREAM_TOKEN) {
        c.upstream_token = v;
    }
    if let Ok(v) = std::env::var(env::STATIC_DIR) {
        c.static_dir = PathBuf::from(v);
    }
    if let Ok(v) = std::env::var(env::BROKER_ADMIN) {
        c.broker_admin = parse_kv_map(&v);
    }
    if let Ok(v) = std::env::var(env::PROXY_URLS) {
        c.proxy_urls = split_csv(&v);
    }
    if let Ok(v) = std::env::var(env::OXIA_ADDR) {
        c.oxia_addr = Some(v);
    }
    if let Ok(v) = std::env::var(env::BOOKIE_ADDRS) {
        c.bookie_addrs = split_csv(&v);
    }
    c
}

fn normalize_listen(addr: &str) -> String {
    if addr.starts_with(':') {
        format!("0.0.0.0{addr}")
    } else {
        addr.to_string()
    }
}

fn split_csv(s: &str) -> Vec<String> {
    s.split(',')
        .map(|x| x.trim().to_string())
        .filter(|x| !x.is_empty())
        .collect()
}

/// Parse `k=v,k2=v2` into a map (values may contain `=` after the first).
fn parse_kv_map(s: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for part in s.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((k, v)) = part.split_once('=') {
            out.insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_broker_admin_map() {
        let m = parse_kv_map("a=http://127.0.0.1:8080,b=http://127.0.0.1:8081");
        assert_eq!(m.get("a").map(String::as_str), Some("http://127.0.0.1:8080"));
        assert_eq!(m.get("b").map(String::as_str), Some("http://127.0.0.1:8081"));
    }
}
