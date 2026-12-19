//! HTTP client for the published Broker Admin contract.

use crate::admin;
use crate::url::join;
use std::time::Duration;

/// One Admin HTTP response: status plus raw body text.
#[derive(Debug, Clone)]
pub struct AdminResponse {
    pub status: u16,
    pub body: String,
}

impl AdminResponse {
    /// True when status is 2xx.
    pub fn ok(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Ops client that speaks only published Admin HTTP.
pub struct AdminClient {
    base: String,
    token: String,
    http: reqwest::Client,
}

/// Admin client construction / transport errors.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("admin url required")]
    MissingUrl,
    #[error("admin http: {0}")]
    Http(#[from] reqwest::Error),
}

impl AdminClient {
    /// Purpose: Build a client for one Broker Admin base URL.
    ///
    /// Steps:
    /// 1. Reject an empty base.
    /// 2. Build a rustls `reqwest` client with a 30s timeout.
    pub fn new(base: impl Into<String>, token: impl Into<String>) -> Result<Self, Error> {
        let base = base.into();
        if base.trim().is_empty() {
            return Err(Error::MissingUrl);
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            base,
            token: token.into(),
            http,
        })
    }

    /// Purpose: Issue one Admin HTTP call.
    ///
    /// Steps:
    /// 1. Join base + path and append query pairs.
    /// 2. Attach Bearer when `token` is non-empty.
    /// 3. Send optional JSON body; return status and body text (including non-2xx).
    pub async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&str>,
    ) -> Result<AdminResponse, Error> {
        let mut url = join(&self.base, path);
        if !query.is_empty() {
            let q = query
                .iter()
                .map(|(k, v)| format!("{k}={}", urlencoding_lite(v)))
                .collect::<Vec<_>>()
                .join("&");
            url.push('?');
            url.push_str(&q);
        }
        let mut req = self.http.request(method, url);
        if !self.token.is_empty() {
            req = req.header(
                admin::AUTHORIZATION,
                format!("{}{}", admin::BEARER_PREFIX, self.token),
            );
        }
        if let Some(b) = body {
            req = req
                .header(admin::CONTENT_TYPE, admin::APPLICATION_JSON)
                .body(b.to_string());
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        let body = resp.text().await?;
        Ok(AdminResponse { status, body })
    }

    /// GET `path`.
    pub async fn get(&self, path: &str, query: &[(&str, String)]) -> Result<AdminResponse, Error> {
        self.call(reqwest::Method::GET, path, query, None).await
    }

    /// PUT `path` with optional JSON body.
    pub async fn put(
        &self,
        path: &str,
        query: &[(&str, String)],
        body: Option<&str>,
    ) -> Result<AdminResponse, Error> {
        self.call(reqwest::Method::PUT, path, query, body).await
    }

    /// POST `path` with optional JSON body.
    pub async fn post(
        &self,
        path: &str,
        query: &[(&str, String)],
        body: Option<&str>,
    ) -> Result<AdminResponse, Error> {
        self.call(reqwest::Method::POST, path, query, body).await
    }

    /// DELETE `path`.
    pub async fn delete(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<AdminResponse, Error> {
        self.call(reqwest::Method::DELETE, path, query, None).await
    }
}

/// Percent-encode a query value without adding a new crate.
///
/// Steps: keep unreserved bytes; encode the rest as `%HH`.
fn urlencoding_lite(s: &str) -> String {
    let mut out = String::new();
    for b in s.as_bytes() {
        match *b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}
