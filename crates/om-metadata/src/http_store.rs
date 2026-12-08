//! OpenKV (or compatible) HTTP CAS backend for [`RawStore`].

use crate::{meta_http, Error, RawStore, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use serde::{Deserialize, Serialize};

/// HTTP client talking to `{base}/kv/{key}` with `X-Expect-Version` CAS headers.
pub struct HttpStore {
    base: String,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct KvResp {
    value: String,
    version: u64,
}

#[derive(Serialize)]
struct KvPut {
    value: String,
}

impl HttpStore {
    /// `base` is the gateway root, e.g. `http://gateway:19000`.
    ///
    /// Steps: trim trailing `/` → build reqwest client.
    pub fn new(base: impl Into<String>) -> Self {
        let base = base.into().trim_end_matches('/').to_string();
        Self {
            base,
            client: reqwest::Client::new(),
        }
    }

    /// Build `{base}/kv/{key}`.
    ///
    /// Steps: concatenate base path and key into the HTTP KV URL.
    fn key_url(&self, key: &str) -> String {
        format!("{}/kv/{}", self.base, key)
    }
}

#[async_trait]
impl RawStore for HttpStore {
    /// Steps: GET key URL → map 404 → decode base64 value + version.
    async fn get(&self, key: &str) -> Result<(Vec<u8>, u64)> {
        let resp = self
            .client
            .get(self.key_url(key))
            .send()
            .await
            .map_err(|e| Error::Other(e.into()))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Err(Error::NotFound);
        }
        if !resp.status().is_success() {
            return Err(Error::Other(anyhow::anyhow!("http get {}", resp.status())));
        }
        let body: KvResp = resp.json().await.map_err(|e| Error::Other(e.into()))?;
        let raw = B64
            .decode(body.value)
            .map_err(|e| Error::Other(e.into()))?;
        Ok((raw, body.version))
    }

    /// Steps: PUT with `X-Expect-Version` + base64 body → map 409 conflict → return version.
    async fn cas(&self, key: &str, expect_version: u64, value: Vec<u8>) -> Result<u64> {
        let resp = self
            .client
            .put(self.key_url(key))
            .header(meta_http::EXPECT_VERSION, expect_version.to_string())
            .json(&KvPut {
                value: B64.encode(value),
            })
            .send()
            .await
            .map_err(|e| Error::Other(e.into()))?;
        if resp.status() == reqwest::StatusCode::CONFLICT {
            return Err(Error::VersionConflict);
        }
        if !resp.status().is_success() {
            return Err(Error::Other(anyhow::anyhow!("http cas {}", resp.status())));
        }
        let body: KvResp = resp.json().await.map_err(|e| Error::Other(e.into()))?;
        Ok(body.version)
    }

    /// Steps: DELETE with expect version → map 404/409 → Ok on success.
    async fn delete(&self, key: &str, expect_version: u64) -> Result<()> {
        let resp = self
            .client
            .delete(self.key_url(key))
            .header(meta_http::EXPECT_VERSION, expect_version.to_string())
            .send()
            .await
            .map_err(|e| Error::Other(e.into()))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Err(Error::NotFound);
        }
        if resp.status() == reqwest::StatusCode::CONFLICT {
            return Err(Error::VersionConflict);
        }
        if !resp.status().is_success() {
            return Err(Error::Other(anyhow::anyhow!(
                "http delete {}",
                resp.status()
            )));
        }
        Ok(())
    }

    /// Steps: GET `/kv?prefix=` → empty on missing/unsupported list → else JSON keys.
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let url = format!("{}/kv?prefix={}", self.base, prefix);
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| Error::Other(e.into()))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(vec![]);
        }
        if !resp.status().is_success() {
            // Some gateways omit list; treat as empty rather than hard-fail.
            return Ok(vec![]);
        }
        let keys: Vec<String> = resp.json().await.unwrap_or_default();
        Ok(keys)
    }
}