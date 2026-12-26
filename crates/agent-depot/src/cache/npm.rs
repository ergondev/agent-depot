use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, ETAG, IF_NONE_MATCH};
use tracing::warn;

use crate::cache::disk::{DiskCacheStore, compute_sha256_hex};
use crate::cache::{CacheFetchResponse, CacheOutcome, CacheStats, EvictionReport};
use crate::domain::CacheEntry;
use crate::error::{DepotError, Result};
use crate::traits::CacheBackend;

/// Canonical backend name for the npm pull-through registry cache.
pub const CACHE_BACKEND_NPM: &str = "npm";

/// Default upstream npm registry URL.
pub const DEFAULT_NPM_REGISTRY_URL: &str = "https://registry.npmjs.org";

const PACKUMENTS_NAMESPACE: &str = "npm-packuments";
const TARBALLS_NAMESPACE: &str = "npm-tarballs";

#[derive(Debug, Default)]
struct CacheCounters {
    hits: AtomicU64,
    misses: AtomicU64,
    revalidated: AtomicU64,
    stale: AtomicU64,
    errors: AtomicU64,
}

/// Pull-through cache backend for the npm registry protocol.
///
/// Serves packument metadata with conditional `If-None-Match` ETag revalidation
/// and stale-on-error fallback, rewrites `versions.<ver>.dist.tarball` URLs to
/// point back at this depot's `/cache/npm/tarballs/...` endpoint, and caches
/// immutable `.tgz` tarballs on disk with SHA-256 verification.
#[derive(Debug, Clone)]
pub struct NpmCache {
    store: DiskCacheStore,
    http: reqwest::Client,
    upstream_registry_url: String,
    max_bytes: Option<u64>,
    counters: Arc<CacheCounters>,
}

impl NpmCache {
    /// Construct a new [`NpmCache`] backed by `cache_dir`.
    pub fn new(
        cache_dir: impl Into<PathBuf>,
        upstream_registry_url: impl Into<String>,
        max_bytes: Option<u64>,
    ) -> Self {
        let http = reqwest::Client::builder()
            .user_agent(format!("agent-depot/{}", crate::VERSION))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());

        Self {
            store: DiskCacheStore::new(cache_dir),
            http,
            upstream_registry_url: upstream_registry_url.into(),
            max_bytes,
            counters: Arc::new(CacheCounters::default()),
        }
    }

    /// Borrow the underlying [`DiskCacheStore`].
    pub fn store(&self) -> &DiskCacheStore {
        &self.store
    }

    /// Return the configured upstream npm registry URL.
    pub fn upstream_registry_url(&self) -> &str {
        &self.upstream_registry_url
    }

    /// Return the optional maximum cache size in bytes (`None` means unlimited).
    pub fn max_bytes(&self) -> Option<u64> {
        self.max_bytes
    }

    /// Fetch an npm packument for an unscoped (`lodash`) or scoped (`@scope/pkg` or `@scope%2fpkg`) package.
    ///
    /// Rewrites `versions.<ver>.dist.tarball` URLs in the returned JSON payload to point back
    /// at `{depot_base_url}/cache/npm/tarballs/...`.
    pub async fn fetch_packument(
        &self,
        raw_package: &str,
        depot_base_url: &str,
    ) -> Result<CacheFetchResponse> {
        let (cache_key, upstream_path) = normalize_package_name(raw_package)?;
        DiskCacheStore::validate_key(&cache_key)?;

        let cached = self.store.get(PACKUMENTS_NAMESPACE, &cache_key).await?;
        let upstream_url = format!(
            "{}/{upstream_path}",
            self.upstream_registry_url.trim_end_matches('/')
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
                            .touch(PACKUMENTS_NAMESPACE, &cache_key, new_etag.as_deref())
                            .await?;
                        self.counters.revalidated.fetch_add(1, Ordering::Relaxed);

                        let payload = rewrite_packument_tarballs(&data, depot_base_url)?;
                        return Ok(CacheFetchResponse {
                            outcome: CacheOutcome::Revalidated,
                            data: payload,
                            content_type: entry
                                .content_type
                                .or_else(|| Some("application/json".to_string())),
                            etag: new_etag.or(entry.etag),
                            upstream_duration_seconds: Some(elapsed),
                        });
                    }
                    self.counters.errors.fetch_add(1, Ordering::Relaxed);
                    return Err(DepotError::Cache(format!(
                        "upstream returned 304 Not Modified for uncached package '{cache_key}'"
                    )));
                }

                if status == StatusCode::OK {
                    let content_type = header_str(resp.headers(), CONTENT_TYPE)
                        .or_else(|| Some("application/json".to_string()));
                    let etag = header_str(resp.headers(), ETAG);
                    let body = resp.bytes().await?.to_vec();

                    self.store
                        .put_with_etag(
                            PACKUMENTS_NAMESPACE,
                            &cache_key,
                            content_type.as_deref(),
                            etag.as_deref(),
                            &body,
                        )
                        .await?;
                    if self.max_bytes.is_some() {
                        let _ = self.store.evict_lru(self.max_bytes).await?;
                    }
                    self.counters.misses.fetch_add(1, Ordering::Relaxed);

                    let payload = rewrite_packument_tarballs(&body, depot_base_url)?;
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
                        "npm package '{cache_key}' not found upstream"
                    )));
                }

                if let Some((entry, data)) = cached {
                    warn!(
                        package = cache_key,
                        status = status.as_u16(),
                        "upstream npm registry returned error; serving stale cached copy"
                    );
                    self.counters.stale.fetch_add(1, Ordering::Relaxed);
                    let payload = rewrite_packument_tarballs(&data, depot_base_url)?;
                    return Ok(CacheFetchResponse {
                        outcome: CacheOutcome::Stale,
                        data: payload,
                        content_type: entry
                            .content_type
                            .or_else(|| Some("application/json".to_string())),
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
                        package = cache_key,
                        error = %err,
                        "upstream npm registry unreachable; serving stale cached copy"
                    );
                    self.counters.stale.fetch_add(1, Ordering::Relaxed);
                    let payload = rewrite_packument_tarballs(&data, depot_base_url)?;
                    return Ok(CacheFetchResponse {
                        outcome: CacheOutcome::Stale,
                        data: payload,
                        content_type: entry
                            .content_type
                            .or_else(|| Some("application/json".to_string())),
                        etag: entry.etag,
                        upstream_duration_seconds: Some(elapsed),
                    });
                }

                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                Err(DepotError::Http(err))
            }
        }
    }

    /// Fetch an immutable `.tgz` tarball via `/cache/npm/tarballs/{path}`.
    ///
    /// `tarball_path` is a relative path such as `lodash/-/lodash-4.17.21.tgz` or
    /// `@scope/pkg/-/pkg-1.0.0.tgz`. If `expected_sha256` is provided, the fetched
    /// bytes are verified against that lowercase hex SHA-256 digest before caching.
    pub async fn fetch_tarball(
        &self,
        tarball_path: &str,
        expected_sha256: Option<&str>,
    ) -> Result<CacheFetchResponse> {
        let clean = validate_tarball_path(tarball_path)?;
        DiskCacheStore::validate_key(&clean)?;

        if let Some(expected) = expected_sha256 {
            validate_sha256_hex(expected)?;
        }

        if let Some((entry, data)) = self.store.get(TARBALLS_NAMESPACE, &clean).await? {
            if let Some(expected) = expected_sha256 {
                let actual = compute_sha256_hex(&data);
                if actual != expected {
                    self.counters.errors.fetch_add(1, Ordering::Relaxed);
                    return Err(DepotError::Cache(format!(
                        "sha256 digest verification failed for npm tarball '{clean}': expected {expected}, got {actual}"
                    )));
                }
            }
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

        let upstream_url = format!(
            "{}/{clean}",
            self.upstream_registry_url.trim_end_matches('/')
        );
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
                "npm tarball '{clean}' not found upstream"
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

        if let Some(expected) = expected_sha256 {
            let actual = compute_sha256_hex(&body);
            if actual != expected {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                return Err(DepotError::Cache(format!(
                    "sha256 digest verification failed for npm tarball '{clean}': expected {expected}, got {actual}"
                )));
            }
        }

        self.store
            .put_with_etag(
                TARBALLS_NAMESPACE,
                &clean,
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
impl CacheBackend for NpmCache {
    fn name(&self) -> &str {
        CACHE_BACKEND_NPM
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

/// Normalize an npm package identifier (handling URL-encoded `%2f` / `%2F` for scoped packages).
///
/// Returns `(cache_key, upstream_path)`.
pub fn normalize_package_name(raw: &str) -> Result<(String, String)> {
    let decoded = decode_percent_slashes(raw);
    if decoded.is_empty()
        || decoded.starts_with('/')
        || decoded.ends_with('/')
        || decoded.contains('\\')
        || decoded.contains('\0')
        || decoded.contains("..")
    {
        return Err(DepotError::Cache(format!("invalid npm package '{raw}'")));
    }

    if let Some(rest) = decoded.strip_prefix('@') {
        let mut parts = rest.split('/');
        let (Some(scope), Some(name), None) = (parts.next(), parts.next(), parts.next()) else {
            return Err(DepotError::Cache(format!(
                "invalid scoped npm package '{raw}'"
            )));
        };
        if scope.is_empty() || name.is_empty() || scope == "." || name == "." {
            return Err(DepotError::Cache(format!(
                "invalid scoped npm package '{raw}'"
            )));
        }
        let key = format!("@{scope}/{name}");
        Ok((key.clone(), key))
    } else {
        if decoded.contains('/') || decoded == "." {
            return Err(DepotError::Cache(format!("invalid npm package '{raw}'")));
        }
        Ok((decoded.clone(), decoded))
    }
}

fn validate_tarball_path(raw: &str) -> Result<String> {
    let decoded = decode_percent_slashes(raw);
    if decoded.is_empty()
        || decoded.starts_with('/')
        || decoded.ends_with('/')
        || decoded.contains('\\')
        || decoded.contains('\0')
        || decoded.contains("..")
    {
        return Err(DepotError::Cache(format!(
            "invalid npm tarball path '{raw}'"
        )));
    }
    Ok(decoded)
}

fn validate_sha256_hex(expected: &str) -> Result<()> {
    if expected.len() != 64 || !expected.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(DepotError::Cache(format!(
            "invalid sha256 digest '{expected}': expected 64 hex characters"
        )));
    }
    Ok(())
}

fn decode_percent_slashes(input: &str) -> String {
    input.replace("%2f", "/").replace("%2F", "/")
}

/// Rewrite every `versions.<ver>.dist.tarball` URL in a packument JSON payload
/// to point back at `{depot_base_url}/cache/npm/tarballs/<path>`.
pub fn rewrite_packument_tarballs(raw: &[u8], depot_base_url: &str) -> Result<Vec<u8>> {
    let mut value: serde_json::Value = serde_json::from_slice(raw)?;
    let base = depot_base_url.trim_end_matches('/');

    if let Some(versions) = value.get_mut("versions").and_then(|v| v.as_object_mut()) {
        for version_obj in versions.values_mut() {
            if let Some(dist) = version_obj.get_mut("dist").and_then(|v| v.as_object_mut())
                && let Some(tarball_val) = dist.get_mut("tarball")
                && let Some(tarball_url) = tarball_val.as_str()
                && let Some(path) = extract_url_path(tarball_url)
            {
                *tarball_val =
                    serde_json::Value::String(format!("{base}/cache/npm/tarballs{path}"));
            }
        }
    }

    Ok(serde_json::to_vec(&value)?)
}

fn extract_url_path(url: &str) -> Option<String> {
    let parsed = reqwest::Url::parse(url).ok()?;
    let path = parsed.path();
    if path.is_empty() || path == "/" {
        return None;
    }
    Some(path.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_unscoped_and_scoped_package_names() {
        assert_eq!(
            normalize_package_name("lodash").unwrap(),
            ("lodash".to_string(), "lodash".to_string())
        );
        assert_eq!(
            normalize_package_name("@scope/pkg").unwrap(),
            ("@scope/pkg".to_string(), "@scope/pkg".to_string())
        );
        assert_eq!(
            normalize_package_name("@scope%2fpkg").unwrap(),
            ("@scope/pkg".to_string(), "@scope/pkg".to_string())
        );
        assert_eq!(
            normalize_package_name("@scope%2Fpkg").unwrap(),
            ("@scope/pkg".to_string(), "@scope/pkg".to_string())
        );
        assert!(normalize_package_name("../secret").is_err());
        assert!(normalize_package_name("@scope/pkg/extra").is_err());
        assert!(normalize_package_name("@scope").is_err());
    }

    #[test]
    fn rewrites_packument_tarball_urls() {
        let input = serde_json::json!({
            "name": "@scope/demo",
            "versions": {
                "1.0.0": {
                    "name": "@scope/demo",
                    "version": "1.0.0",
                    "dist": {
                        "tarball": "https://registry.npmjs.org/@scope/demo/-/demo-1.0.0.tgz"
                    }
                },
                "2.0.0": {
                    "name": "@scope/demo",
                    "version": "2.0.0",
                    "dist": {
                        "tarball": "https://registry.npmjs.org/@scope/demo/-/demo-2.0.0.tgz"
                    }
                }
            }
        });
        let raw = serde_json::to_vec(&input).unwrap();
        let rewritten = rewrite_packument_tarballs(&raw, "http://127.0.0.1:8080/").unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(
            parsed["versions"]["1.0.0"]["dist"]["tarball"],
            "http://127.0.0.1:8080/cache/npm/tarballs/@scope/demo/-/demo-1.0.0.tgz"
        );
        assert_eq!(
            parsed["versions"]["2.0.0"]["dist"]["tarball"],
            "http://127.0.0.1:8080/cache/npm/tarballs/@scope/demo/-/demo-2.0.0.tgz"
        );
    }
}
