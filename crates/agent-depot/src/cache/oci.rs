use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use reqwest::StatusCode;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, ETAG, IF_NONE_MATCH, WWW_AUTHENTICATE};
use serde::Deserialize;
use tokio::sync::RwLock;
use tracing::warn;

use crate::cache::disk::{DiskCacheStore, compute_sha256_hex};
use crate::cache::{CacheFetchResponse, CacheOutcome, CacheStats, EvictionReport};
use crate::domain::CacheEntry;
use crate::error::{DepotError, Result};
use crate::traits::CacheBackend;

/// Canonical backend name for the OCI Distribution Spec v2 pull-through cache.
pub const CACHE_BACKEND_OCI: &str = "oci";

/// Default upstream OCI registry base URL.
pub const DEFAULT_OCI_REGISTRY_URL: &str = "https://registry-1.docker.io";

const MANIFESTS_NAMESPACE: &str = "oci-manifests";
const BLOBS_NAMESPACE: &str = "oci-blobs";

/// HTTP header carrying the canonical content digest in OCI Distribution v2 responses.
pub const DOCKER_CONTENT_DIGEST_HEADER: &str = "docker-content-digest";

/// HTTP header identifying OCI Distribution v2 API support.
pub const DOCKER_DISTRIBUTION_API_VERSION_HEADER: &str = "docker-distribution-api-version";

/// Standard manifest `Accept` header covering OCI and Docker v2 schema 2 media types.
const DEFAULT_MANIFEST_ACCEPT: &str = "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json, */*";

#[derive(Debug, Default)]
struct CacheCounters {
    hits: AtomicU64,
    misses: AtomicU64,
    revalidated: AtomicU64,
    stale: AtomicU64,
    errors: AtomicU64,
}

/// Parsed `WWW-Authenticate: Bearer realm="...",service="...",scope="..."` challenge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BearerChallenge {
    pub realm: String,
    pub service: Option<String>,
    pub scope: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BearerTokenResponse {
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    access_token: Option<String>,
}

/// Response returned by an OCI manifest or blob lookup.
#[derive(Debug, Clone)]
pub struct OciFetchResponse {
    pub fetch: CacheFetchResponse,
    pub docker_content_digest: String,
    pub content_length: u64,
}

/// Pull-through cache backend for the OCI Distribution Spec v2 protocol.
///
/// Supports:
/// - Multi-segment repository names (e.g. `library/alpine`, `org/app`, or `ghcr.io/org/app`
///   via configured registry mappings).
/// - Manifest `GET`/`HEAD` with ETag/digest revalidation, offline stale fallback,
///   and preserved `Content-Type` and `Docker-Content-Digest`.
/// - Immutable content-addressed blob `GET`/`HEAD` with strict `sha256:<hex>` verification.
/// - Automatic upstream bearer token challenge exchange (`WWW-Authenticate: Bearer ...`).
#[derive(Debug, Clone)]
pub struct OciCache {
    store: DiskCacheStore,
    http: reqwest::Client,
    upstream_registry_url: String,
    registry_mappings: HashMap<String, String>,
    max_bytes: Option<u64>,
    counters: Arc<CacheCounters>,
    token_cache: Arc<RwLock<HashMap<String, String>>>,
}

impl OciCache {
    /// Construct a new [`OciCache`] backed by `cache_dir`.
    pub fn new(
        cache_dir: impl Into<PathBuf>,
        upstream_registry_url: impl Into<String>,
        registry_mappings: HashMap<String, String>,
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
            registry_mappings,
            max_bytes,
            counters: Arc::new(CacheCounters::default()),
            token_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Borrow the underlying [`DiskCacheStore`].
    pub fn store(&self) -> &DiskCacheStore {
        &self.store
    }

    /// Return the configured default upstream OCI registry URL.
    pub fn upstream_registry_url(&self) -> &str {
        &self.upstream_registry_url
    }

    /// Return the configured per-registry upstream mappings.
    pub fn registry_mappings(&self) -> &HashMap<String, String> {
        &self.registry_mappings
    }

    /// Return the optional maximum cache size in bytes (`None` means unlimited).
    pub fn max_bytes(&self) -> Option<u64> {
        self.max_bytes
    }

    /// Resolve a repository name to `(upstream_base_url, upstream_repo_name, cache_repo_key)`.
    ///
    /// If the first path segment matches a configured registry mapping (e.g. `ghcr.io`),
    /// that registry's base URL is used and the prefix is stripped for the upstream request.
    fn resolve_repository(&self, name: &str) -> Result<(String, String, String)> {
        let clean = name.trim_matches('/');
        DiskCacheStore::validate_key(clean)?;

        if let Some((first, rest)) = clean.split_once('/')
            && let Some(mapped_base) = self.registry_mappings.get(first)
        {
            return Ok((
                mapped_base.trim_end_matches('/').to_string(),
                rest.to_string(),
                clean.to_string(),
            ));
        }

        Ok((
            self.upstream_registry_url.trim_end_matches('/').to_string(),
            clean.to_string(),
            clean.to_string(),
        ))
    }

    /// Fetch an OCI manifest by repository name and reference (tag or `sha256:<hex>` digest).
    pub async fn fetch_manifest(
        &self,
        name: &str,
        reference: &str,
        accept: Option<&str>,
    ) -> Result<OciFetchResponse> {
        validate_reference(reference)?;
        let (base_url, upstream_repo, cache_repo) = self.resolve_repository(name)?;
        let key = format!("{cache_repo}/{reference}");
        DiskCacheStore::validate_key(&key)?;

        let cached = self.store.get(MANIFESTS_NAMESPACE, &key).await?;
        let upstream_url = format!("{base_url}/v2/{upstream_repo}/manifests/{reference}");
        let accept_header = accept.unwrap_or(DEFAULT_MANIFEST_ACCEPT);

        let if_none_match = cached.as_ref().and_then(|(entry, _)| entry.etag.clone());
        let started = Instant::now();
        let response_result = self
            .send_with_bearer_retry(
                &upstream_url,
                &cache_repo,
                if_none_match.as_deref(),
                Some(accept_header),
            )
            .await;
        let elapsed = started.elapsed().as_secs_f64();

        match response_result {
            Ok(resp) => {
                let status = resp.status();
                if status == StatusCode::NOT_MODIFIED {
                    if let Some((entry, data)) = cached {
                        let new_etag = header_str(resp.headers(), ETAG);
                        let _ = self
                            .store
                            .touch(MANIFESTS_NAMESPACE, &key, new_etag.as_deref())
                            .await?;
                        self.counters.revalidated.fetch_add(1, Ordering::Relaxed);

                        let digest = format!("sha256:{}", entry.digest);
                        let content_length = data.len() as u64;
                        return Ok(OciFetchResponse {
                            fetch: CacheFetchResponse {
                                outcome: CacheOutcome::Revalidated,
                                data,
                                content_type: entry.content_type.or_else(|| {
                                    Some("application/vnd.oci.image.manifest.v1+json".to_string())
                                }),
                                etag: new_etag.or(entry.etag),
                                upstream_duration_seconds: Some(elapsed),
                            },
                            docker_content_digest: digest,
                            content_length,
                        });
                    }
                    self.counters.errors.fetch_add(1, Ordering::Relaxed);
                    return Err(DepotError::Cache(format!(
                        "upstream returned 304 Not Modified for uncached manifest '{key}'"
                    )));
                }

                if status == StatusCode::OK {
                    let content_type = header_str(resp.headers(), CONTENT_TYPE)
                        .or_else(|| Some("application/vnd.oci.image.manifest.v1+json".to_string()));
                    let etag = header_str(resp.headers(), ETAG);
                    let upstream_digest = resp
                        .headers()
                        .get(DOCKER_CONTENT_DIGEST_HEADER)
                        .and_then(|v| v.to_str().ok())
                        .map(ToOwned::to_owned);
                    let body = resp.bytes().await?.to_vec();

                    let actual_hex = compute_sha256_hex(&body);
                    let computed_digest = format!("sha256:{actual_hex}");

                    if let Some(expected_digest) = upstream_digest.as_deref()
                        && expected_digest != computed_digest
                    {
                        self.counters.errors.fetch_add(1, Ordering::Relaxed);
                        return Err(DepotError::Cache(format!(
                            "sha256 digest verification failed for oci manifest '{key}': expected {expected_digest}, got {computed_digest}"
                        )));
                    }

                    if reference.starts_with("sha256:") && reference != computed_digest {
                        self.counters.errors.fetch_add(1, Ordering::Relaxed);
                        return Err(DepotError::Cache(format!(
                            "sha256 digest verification failed for oci manifest '{key}': expected {reference}, got {computed_digest}"
                        )));
                    }

                    let store_etag = etag.or_else(|| Some(computed_digest.clone()));
                    self.store
                        .put_with_etag(
                            MANIFESTS_NAMESPACE,
                            &key,
                            content_type.as_deref(),
                            store_etag.as_deref(),
                            &body,
                        )
                        .await?;
                    if self.max_bytes.is_some() {
                        let _ = self.store.evict_lru(self.max_bytes).await?;
                    }
                    self.counters.misses.fetch_add(1, Ordering::Relaxed);

                    let content_length = body.len() as u64;
                    return Ok(OciFetchResponse {
                        fetch: CacheFetchResponse {
                            outcome: CacheOutcome::Miss,
                            data: body,
                            content_type,
                            etag: store_etag,
                            upstream_duration_seconds: Some(elapsed),
                        },
                        docker_content_digest: computed_digest,
                        content_length,
                    });
                }

                if status == StatusCode::NOT_FOUND {
                    return Err(DepotError::NotFound(format!(
                        "oci manifest '{key}' not found upstream"
                    )));
                }

                if let Some((entry, data)) = cached {
                    warn!(
                        manifest = key,
                        status = status.as_u16(),
                        "upstream oci registry returned error; serving stale cached manifest"
                    );
                    self.counters.stale.fetch_add(1, Ordering::Relaxed);
                    let digest = format!("sha256:{}", entry.digest);
                    let content_length = data.len() as u64;
                    return Ok(OciFetchResponse {
                        fetch: CacheFetchResponse {
                            outcome: CacheOutcome::Stale,
                            data,
                            content_type: entry.content_type.or_else(|| {
                                Some("application/vnd.oci.image.manifest.v1+json".to_string())
                            }),
                            etag: entry.etag,
                            upstream_duration_seconds: Some(elapsed),
                        },
                        docker_content_digest: digest,
                        content_length,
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
                        manifest = key,
                        error = %err,
                        "upstream oci registry unreachable; serving stale cached manifest"
                    );
                    self.counters.stale.fetch_add(1, Ordering::Relaxed);
                    let digest = format!("sha256:{}", entry.digest);
                    let content_length = data.len() as u64;
                    return Ok(OciFetchResponse {
                        fetch: CacheFetchResponse {
                            outcome: CacheOutcome::Stale,
                            data,
                            content_type: entry.content_type.or_else(|| {
                                Some("application/vnd.oci.image.manifest.v1+json".to_string())
                            }),
                            etag: entry.etag,
                            upstream_duration_seconds: Some(elapsed),
                        },
                        docker_content_digest: digest,
                        content_length,
                    });
                }

                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }

    /// Fetch an immutable content-addressed OCI blob by repository name and `sha256:<hex>` digest.
    ///
    /// Strictly verifies that the blob bytes match the requested SHA-256 digest before
    /// storing or returning them.
    pub async fn fetch_blob(&self, name: &str, digest: &str) -> Result<OciFetchResponse> {
        let expected_hex = parse_sha256_digest(digest)?;
        let (base_url, upstream_repo, cache_repo) = self.resolve_repository(name)?;
        let key = format!("sha256/{expected_hex}");

        if let Some((entry, data)) = self.store.get(BLOBS_NAMESPACE, &key).await? {
            let actual_hex = compute_sha256_hex(&data);
            if actual_hex != expected_hex {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                return Err(DepotError::Cache(format!(
                    "sha256 digest verification failed for cached oci blob '{digest}': got sha256:{actual_hex}"
                )));
            }
            self.counters.hits.fetch_add(1, Ordering::Relaxed);
            let content_length = data.len() as u64;
            return Ok(OciFetchResponse {
                fetch: CacheFetchResponse {
                    outcome: CacheOutcome::Hit,
                    data,
                    content_type: entry
                        .content_type
                        .or_else(|| Some("application/octet-stream".to_string())),
                    etag: entry.etag.or_else(|| Some(digest.to_string())),
                    upstream_duration_seconds: None,
                },
                docker_content_digest: digest.to_string(),
                content_length,
            });
        }

        let upstream_url = format!("{base_url}/v2/{upstream_repo}/blobs/{digest}");
        let started = Instant::now();
        let response_result = self
            .send_with_bearer_retry(&upstream_url, &cache_repo, None, None)
            .await;
        let elapsed = started.elapsed().as_secs_f64();

        let resp = match response_result {
            Ok(resp) => resp,
            Err(err) => {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                return Err(err);
            }
        };

        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Err(DepotError::NotFound(format!(
                "oci blob '{digest}' in '{cache_repo}' not found upstream"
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
            .or_else(|| Some("application/octet-stream".to_string()));
        let body = resp.bytes().await?.to_vec();

        let actual_hex = compute_sha256_hex(&body);
        if actual_hex != expected_hex {
            self.counters.errors.fetch_add(1, Ordering::Relaxed);
            return Err(DepotError::Cache(format!(
                "sha256 digest verification failed for oci blob '{digest}': got sha256:{actual_hex}"
            )));
        }

        self.store
            .put_with_etag(
                BLOBS_NAMESPACE,
                &key,
                content_type.as_deref(),
                Some(digest),
                &body,
            )
            .await?;
        if self.max_bytes.is_some() {
            let _ = self.store.evict_lru(self.max_bytes).await?;
        }
        self.counters.misses.fetch_add(1, Ordering::Relaxed);

        let content_length = body.len() as u64;
        Ok(OciFetchResponse {
            fetch: CacheFetchResponse {
                outcome: CacheOutcome::Miss,
                data: body,
                content_type,
                etag: Some(digest.to_string()),
                upstream_duration_seconds: Some(elapsed),
            },
            docker_content_digest: digest.to_string(),
            content_length,
        })
    }

    async fn send_with_bearer_retry(
        &self,
        url: &str,
        cache_repo: &str,
        if_none_match: Option<&str>,
        accept: Option<&str>,
    ) -> Result<reqwest::Response> {
        let cached_token = {
            let guard = self.token_cache.read().await;
            guard.get(cache_repo).cloned()
        };

        let mut req = self.http.get(url);
        if let Some(inm) = if_none_match {
            req = req.header(IF_NONE_MATCH, inm);
        }
        if let Some(acc) = accept {
            req = req.header(reqwest::header::ACCEPT, acc);
        }
        if let Some(ref token) = cached_token {
            req = req.header(AUTHORIZATION, format!("Bearer {token}"));
        }

        let resp = req.send().await?;
        if resp.status() != StatusCode::UNAUTHORIZED {
            return Ok(resp);
        }

        let Some(auth_header) = header_str(resp.headers(), WWW_AUTHENTICATE) else {
            return Ok(resp);
        };
        let Some(challenge) = parse_bearer_challenge(&auth_header) else {
            return Ok(resp);
        };

        let token = self.exchange_bearer_token(&challenge).await?;
        {
            let mut guard = self.token_cache.write().await;
            guard.insert(cache_repo.to_string(), token.clone());
        }

        let mut retry = self.http.get(url);
        if let Some(inm) = if_none_match {
            retry = retry.header(IF_NONE_MATCH, inm);
        }
        if let Some(acc) = accept {
            retry = retry.header(reqwest::header::ACCEPT, acc);
        }
        retry = retry.header(AUTHORIZATION, format!("Bearer {token}"));
        Ok(retry.send().await?)
    }

    async fn exchange_bearer_token(&self, challenge: &BearerChallenge) -> Result<String> {
        let mut req = self.http.get(&challenge.realm);
        let mut params: Vec<(&str, &str)> = Vec::new();
        if let Some(ref service) = challenge.service {
            params.push(("service", service.as_str()));
        }
        if let Some(ref scope) = challenge.scope {
            params.push(("scope", scope.as_str()));
        }
        if !params.is_empty() {
            req = req.query(&params);
        }

        let resp = req.send().await?;
        let status = resp.status();
        if status != StatusCode::OK {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }

        let parsed: BearerTokenResponse = resp.json().await?;
        parsed
            .token
            .or(parsed.access_token)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                DepotError::Cache("oci bearer token response missing token field".to_string())
            })
    }

    /// Record an external error against the stats counters.
    pub fn record_error(&self) {
        self.counters.errors.fetch_add(1, Ordering::Relaxed);
    }
}

#[async_trait]
impl CacheBackend for OciCache {
    fn name(&self) -> &str {
        CACHE_BACKEND_OCI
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

fn validate_reference(reference: &str) -> Result<()> {
    if reference.is_empty()
        || reference == "."
        || reference == ".."
        || reference.contains('/')
        || reference.contains('\\')
        || reference.contains('\0')
    {
        return Err(DepotError::Cache(format!(
            "invalid oci reference '{reference}'"
        )));
    }
    Ok(())
}

/// Validate a `sha256:<64-hex>` digest and return the lowercase hex portion.
pub fn parse_sha256_digest(digest: &str) -> Result<String> {
    let Some(hex_part) = digest.strip_prefix("sha256:") else {
        return Err(DepotError::Cache(format!(
            "invalid oci digest '{digest}': expected sha256:<64-hex>"
        )));
    };
    if hex_part.len() != 64 || !hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(DepotError::Cache(format!(
            "invalid oci digest '{digest}': expected 64 hex characters after sha256:"
        )));
    }
    Ok(hex_part.to_ascii_lowercase())
}

/// Parse an OCI `WWW-Authenticate: Bearer realm="...",service="...",scope="..."` header.
pub fn parse_bearer_challenge(header: &str) -> Option<BearerChallenge> {
    let trimmed = header.trim();
    let rest = trimmed
        .strip_prefix("Bearer ")
        .or_else(|| trimmed.strip_prefix("bearer "))?;

    let mut realm = None;
    let mut service = None;
    let mut scope = None;

    for part in split_challenge_params(rest) {
        let (key, raw_val) = part.split_once('=')?;
        let key = key.trim().to_ascii_lowercase();
        let val = raw_val.trim().trim_matches('"').to_string();
        match key.as_str() {
            "realm" => realm = Some(val),
            "service" => service = Some(val),
            "scope" => scope = Some(val),
            _ => {}
        }
    }

    let realm = realm?;
    if realm.is_empty() {
        return None;
    }

    Some(BearerChallenge {
        realm,
        service,
        scope,
    })
}

fn split_challenge_params(input: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut in_quotes = false;
    let mut start = 0;

    for (idx, ch) in input.char_indices() {
        match ch {
            '"' => in_quotes = !in_quotes,
            ',' if !in_quotes => {
                let piece = input[start..idx].trim();
                if !piece.is_empty() {
                    parts.push(piece);
                }
                start = idx + 1;
            }
            _ => {}
        }
    }

    let tail = input[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bearer_challenge_header() {
        let hdr = r#"Bearer realm="https://auth.docker.io/token",service="registry.docker.io",scope="repository:library/alpine:pull""#;
        let challenge = parse_bearer_challenge(hdr).unwrap();
        assert_eq!(challenge.realm, "https://auth.docker.io/token");
        assert_eq!(challenge.service.as_deref(), Some("registry.docker.io"));
        assert_eq!(
            challenge.scope.as_deref(),
            Some("repository:library/alpine:pull")
        );
    }

    #[test]
    fn parses_and_validates_sha256_digest() {
        let valid = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        assert_eq!(
            parse_sha256_digest(valid).unwrap(),
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        );
        assert!(parse_sha256_digest("sha512:abc").is_err());
        assert!(parse_sha256_digest("sha256:not-hex").is_err());
    }
}
