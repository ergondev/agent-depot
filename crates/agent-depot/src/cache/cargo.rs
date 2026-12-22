use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, ETAG, IF_NONE_MATCH};
use tracing::warn;

use crate::cache::disk::DiskCacheStore;
use crate::cache::{CacheFetchResponse, CacheOutcome, CacheStats, EvictionReport};
use crate::domain::CacheEntry;
use crate::error::{DepotError, Result};
use crate::traits::CacheBackend;

/// Canonical backend name for the Cargo sparse registry cache.
pub const CACHE_BACKEND_CARGO: &str = "cargo";

/// Default upstream Cargo sparse index URL.
pub const DEFAULT_CARGO_INDEX_URL: &str = "https://index.crates.io";

/// Default upstream Cargo crate tarball download base URL.
pub const DEFAULT_CARGO_DOWNLOAD_URL: &str = "https://static.crates.io/crates";

const INDEX_NAMESPACE: &str = "cargo-index";
const CRATES_NAMESPACE: &str = "cargo-crates";

#[derive(Debug, Default)]
struct CacheCounters {
    hits: AtomicU64,
    misses: AtomicU64,
    revalidated: AtomicU64,
    stale: AtomicU64,
    errors: AtomicU64,
}

/// Pull-through cache backend for the Cargo sparse registry protocol.
///
/// Serves sparse index metadata with conditional `If-None-Match` ETag revalidation
/// and stale-on-error fallback, rewrites `config.json` `dl` URLs to point back at
/// this depot, and caches `.crate` tarballs immutably on disk.
#[derive(Debug, Clone)]
pub struct CargoSparseCache {
    store: DiskCacheStore,
    http: reqwest::Client,
    upstream_index_url: String,
    upstream_download_url: String,
    max_bytes: Option<u64>,
    counters: Arc<CacheCounters>,
}

impl CargoSparseCache {
    /// Construct a new [`CargoSparseCache`] backed by `cache_dir`.
    pub fn new(
        cache_dir: impl Into<PathBuf>,
        upstream_index_url: impl Into<String>,
        upstream_download_url: impl Into<String>,
        max_bytes: Option<u64>,
    ) -> Self {
        let http = reqwest::Client::builder()
            .user_agent(format!("agent-depot/{}", crate::VERSION))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());

        Self {
            store: DiskCacheStore::new(cache_dir),
            http,
            upstream_index_url: upstream_index_url.into(),
            upstream_download_url: upstream_download_url.into(),
            max_bytes,
            counters: Arc::new(CacheCounters::default()),
        }
    }

    /// Borrow the underlying [`DiskCacheStore`].
    pub fn store(&self) -> &DiskCacheStore {
        &self.store
    }

    /// Return the configured upstream sparse index URL.
    pub fn upstream_index_url(&self) -> &str {
        &self.upstream_index_url
    }

    /// Return the configured upstream `.crate` download base URL.
    pub fn upstream_download_url(&self) -> &str {
        &self.upstream_download_url
    }

    /// Return the optional maximum cache size in bytes (`None` means unlimited).
    pub fn max_bytes(&self) -> Option<u64> {
        self.max_bytes
    }

    /// Fetch a Cargo sparse index path (such as `config.json` or `se/rd/serde`).
    ///
    /// When `path` is `config.json`, the JSON `dl` field is rewritten to point at
    /// `{depot_base_url}/cache/cargo/crates/{crate}/{version}/download`.
    pub async fn fetch_index(
        &self,
        path: &str,
        depot_base_url: &str,
    ) -> Result<CacheFetchResponse> {
        let clean_path = path.trim_start_matches('/');
        // Reject raw traversal or empty/leading-slash patterns before normalizing.
        if path.starts_with('/') || path.contains("..") || path.contains('\\') {
            return Err(DepotError::Cache(format!(
                "invalid cargo index path '{path}'"
            )));
        }
        DiskCacheStore::validate_key(clean_path)?;

        let cached = self.store.get(INDEX_NAMESPACE, clean_path).await?;
        let upstream_url = format!(
            "{}/{clean_path}",
            self.upstream_index_url.trim_end_matches('/')
        );

        let mut req = self.http.get(&upstream_url);
        if let Some((ref entry, _)) = cached
            && let Some(ref etag) = entry.etag
        {
            req = req.header(IF_NONE_MATCH, etag);
        }

        let started = Instant::now();
        let response_result = req.send().await;
        let elapsed = started.elapsed().as_secs_f64();

        match response_result {
            Ok(resp) => {
                let status = resp.status();
                if status == StatusCode::NOT_MODIFIED {
                    if let Some((entry, data)) = cached {
                        let new_etag = header_str(resp.headers(), ETAG);
                        let _ = self
                            .store
                            .touch(INDEX_NAMESPACE, clean_path, new_etag.as_deref())
                            .await?;
                        self.counters.revalidated.fetch_add(1, Ordering::Relaxed);

                        let payload = maybe_rewrite_config_json(clean_path, &data, depot_base_url)?;
                        return Ok(CacheFetchResponse {
                            outcome: CacheOutcome::Revalidated,
                            data: payload,
                            content_type: entry.content_type,
                            etag: new_etag.or(entry.etag),
                            upstream_duration_seconds: Some(elapsed),
                        });
                    }
                    self.counters.errors.fetch_add(1, Ordering::Relaxed);
                    return Err(DepotError::Cache(format!(
                        "upstream returned 304 Not Modified for uncached path '{clean_path}'"
                    )));
                }

                if status == StatusCode::OK {
                    let content_type = header_str(resp.headers(), CONTENT_TYPE);
                    let etag = header_str(resp.headers(), ETAG);
                    let body = resp.bytes().await?.to_vec();

                    self.store
                        .put_with_etag(
                            INDEX_NAMESPACE,
                            clean_path,
                            content_type.as_deref(),
                            etag.as_deref(),
                            &body,
                        )
                        .await?;
                    if self.max_bytes.is_some() {
                        let _ = self.store.evict_lru(self.max_bytes).await?;
                    }
                    self.counters.misses.fetch_add(1, Ordering::Relaxed);

                    let payload = maybe_rewrite_config_json(clean_path, &body, depot_base_url)?;
                    return Ok(CacheFetchResponse {
                        outcome: CacheOutcome::Miss,
                        data: payload,
                        content_type,
                        etag,
                        upstream_duration_seconds: Some(elapsed),
                    });
                }

                if status == StatusCode::NOT_FOUND {
                    return Err(DepotError::NotFound(format!(
                        "cargo index path '{clean_path}' not found upstream"
                    )));
                }

                // Server error (5xx) or unexpected status: fall back to stale cache if available.
                if let Some((entry, data)) = cached {
                    warn!(
                        path = clean_path,
                        status = status.as_u16(),
                        "upstream cargo index returned error; serving stale cached copy"
                    );
                    self.counters.stale.fetch_add(1, Ordering::Relaxed);
                    let payload = maybe_rewrite_config_json(clean_path, &data, depot_base_url)?;
                    return Ok(CacheFetchResponse {
                        outcome: CacheOutcome::Stale,
                        data: payload,
                        content_type: entry.content_type,
                        etag: entry.etag,
                        upstream_duration_seconds: Some(elapsed),
                    });
                }

                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                let body = resp.text().await.unwrap_or_default();
                Err(DepotError::HttpStatus {
                    status: status.as_u16(),
                    body,
                })
            }
            Err(err) => {
                if let Some((entry, data)) = cached {
                    warn!(
                        path = clean_path,
                        error = %err,
                        "upstream cargo index unreachable; serving stale cached copy"
                    );
                    self.counters.stale.fetch_add(1, Ordering::Relaxed);
                    let payload = maybe_rewrite_config_json(clean_path, &data, depot_base_url)?;
                    return Ok(CacheFetchResponse {
                        outcome: CacheOutcome::Stale,
                        data: payload,
                        content_type: entry.content_type,
                        etag: entry.etag,
                        upstream_duration_seconds: Some(elapsed),
                    });
                }

                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                Err(DepotError::Http(err))
            }
        }
    }

    /// Fetch an immutable `.crate` tarball for `(crate_name, version)`.
    ///
    /// Once cached on disk, subsequent requests are served directly from disk
    /// without contacting upstream.
    pub async fn fetch_crate(&self, crate_name: &str, version: &str) -> Result<CacheFetchResponse> {
        validate_single_segment("crate name", crate_name)?;
        validate_single_segment("crate version", version)?;

        let key = format!("{crate_name}/{version}/{crate_name}-{version}.crate");

        if let Some((entry, data)) = self.store.get(CRATES_NAMESPACE, &key).await? {
            self.counters.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(CacheFetchResponse {
                outcome: CacheOutcome::Hit,
                data,
                content_type: entry
                    .content_type
                    .or_else(|| Some("application/gzip".to_string())),
                etag: entry.etag,
                upstream_duration_seconds: None,
            });
        }

        let upstream_url =
            build_crate_download_url(&self.upstream_download_url, crate_name, version);
        let started = Instant::now();
        let response_result = self.http.get(&upstream_url).send().await;
        let elapsed = started.elapsed().as_secs_f64();

        let resp = match response_result {
            Ok(resp) => resp,
            Err(err) => {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                return Err(DepotError::Http(err));
            }
        };

        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Err(DepotError::NotFound(format!(
                "crate '{crate_name}' version '{version}' not found upstream"
            )));
        }

        if status != StatusCode::OK {
            self.counters.errors.fetch_add(1, Ordering::Relaxed);
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }

        let content_type = header_str(resp.headers(), CONTENT_TYPE)
            .or_else(|| Some("application/gzip".to_string()));
        let etag = header_str(resp.headers(), ETAG);
        let body = resp.bytes().await?.to_vec();

        self.store
            .put_with_etag(
                CRATES_NAMESPACE,
                &key,
                content_type.as_deref(),
                etag.as_deref(),
                &body,
            )
            .await?;
        if self.max_bytes.is_some() {
            let _ = self.store.evict_lru(self.max_bytes).await?;
        }
        self.counters.misses.fetch_add(1, Ordering::Relaxed);

        Ok(CacheFetchResponse {
            outcome: CacheOutcome::Miss,
            data: body,
            content_type,
            etag,
            upstream_duration_seconds: Some(elapsed),
        })
    }

    /// Record an external error against the stats counters.
    pub fn record_error(&self) {
        self.counters.errors.fetch_add(1, Ordering::Relaxed);
    }
}

#[async_trait]
impl CacheBackend for CargoSparseCache {
    fn name(&self) -> &str {
        CACHE_BACKEND_CARGO
    }

    async fn get(&self, namespace: &str, key: &str) -> Result<Option<(CacheEntry, Vec<u8>)>> {
        self.store.get(namespace, key).await
    }

    async fn put(
        &self,
        namespace: &str,
        key: &str,
        content_type: Option<&str>,
        data: &[u8],
    ) -> Result<CacheEntry> {
        self.store.put(namespace, key, content_type, data).await
    }

    async fn put_with_etag(
        &self,
        namespace: &str,
        key: &str,
        content_type: Option<&str>,
        etag: Option<&str>,
        data: &[u8],
    ) -> Result<CacheEntry> {
        self.store
            .put_with_etag(namespace, key, content_type, etag, data)
            .await
    }

    async fn head(&self, namespace: &str, key: &str) -> Result<Option<CacheEntry>> {
        self.store.head(namespace, key).await
    }

    async fn delete(&self, namespace: &str, key: &str) -> Result<bool> {
        self.store.delete(namespace, key).await
    }

    async fn list(&self, namespace: Option<&str>) -> Result<Vec<CacheEntry>> {
        self.store.list(namespace).await
    }

    async fn evict_lru(&self, max_bytes: Option<u64>) -> Result<EvictionReport> {
        self.store.evict_lru(max_bytes).await
    }

    async fn stats(&self) -> Result<CacheStats> {
        let (entries, stored_bytes) = self.store.storage_usage().await?;
        Ok(CacheStats {
            entries,
            stored_bytes,
            hits: self.counters.hits.load(Ordering::Relaxed),
            misses: self.counters.misses.load(Ordering::Relaxed),
            revalidated: self.counters.revalidated.load(Ordering::Relaxed),
            stale: self.counters.stale.load(Ordering::Relaxed),
            errors: self.counters.errors.load(Ordering::Relaxed),
        })
    }
}

fn header_str(
    headers: &reqwest::header::HeaderMap,
    name: reqwest::header::HeaderName,
) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned)
}

fn validate_single_segment(label: &str, value: &str) -> Result<()> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.contains('/')
        || value.contains('\\')
        || value.contains('\0')
    {
        return Err(DepotError::Cache(format!("invalid {label} '{value}'")));
    }
    Ok(())
}

fn build_crate_download_url(base_url: &str, crate_name: &str, version: &str) -> String {
    if base_url.contains("{crate}") || base_url.contains("{version}") {
        base_url
            .replace("{crate}", crate_name)
            .replace("{version}", version)
    } else {
        format!(
            "{}/{crate_name}/{crate_name}-{version}.crate",
            base_url.trim_end_matches('/')
        )
    }
}

fn maybe_rewrite_config_json(path: &str, raw: &[u8], depot_base_url: &str) -> Result<Vec<u8>> {
    if path != "config.json" {
        return Ok(raw.to_vec());
    }

    let mut value: serde_json::Value = serde_json::from_slice(raw)?;
    let obj = value.as_object_mut().ok_or_else(|| {
        DepotError::Cache("upstream cargo config.json is not a JSON object".to_string())
    })?;
    let dl = format!(
        "{}/cache/cargo/crates/{{crate}}/{{version}}/download",
        depot_base_url.trim_end_matches('/')
    );
    obj.insert("dl".to_string(), serde_json::Value::String(dl));
    Ok(serde_json::to_vec(&value)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_config_json_dl_url() {
        let input = br#"{"dl":"https://static.crates.io/crates","api":"https://crates.io"}"#;
        let rewritten =
            maybe_rewrite_config_json("config.json", input, "http://127.0.0.1:8080/").unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(
            parsed["dl"],
            "http://127.0.0.1:8080/cache/cargo/crates/{crate}/{version}/download"
        );
        assert_eq!(parsed["api"], "https://crates.io");
    }

    #[test]
    fn builds_crate_download_url_for_base_and_template() {
        assert_eq!(
            build_crate_download_url("https://static.crates.io/crates", "serde", "1.0.215"),
            "https://static.crates.io/crates/serde/serde-1.0.215.crate"
        );
        assert_eq!(
            build_crate_download_url(
                "http://127.0.0.1:9999/crates/{crate}/{version}/download",
                "serde",
                "1.0.215"
            ),
            "http://127.0.0.1:9999/crates/serde/1.0.215/download"
        );
    }
}
