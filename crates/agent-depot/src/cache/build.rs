//! Two-tier cross-node shared build cache backed by local `DiskCacheStore` (L1),
//! optional HTTP peer pull-through, and optional `ObjectStore` (L2).

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::cache::CacheStats;
use crate::cache::disk::{DiskCacheStore, compute_sha256_hex};
use crate::cache::sharing::{
    CacheFetchResult, CacheTier, extract_bearer_token, is_sha256_hex, matches_write_token,
    validate_build_digest, validate_build_tool, validate_trust_domain,
};
use crate::config::{CacheSharingConfig, CacheSharingMode};
use crate::error::{DepotError, Result};
use crate::s3::ObjectStore;
use crate::traits::CacheBackend;

const BUILD_CACHE_NAMESPACE_PREFIX: &str = "build";

/// Counters tracked in memory for the shared build cache.
#[derive(Debug, Default)]
struct BuildCacheCounters {
    hits_l1: AtomicU64,
    hits_l2_peer: AtomicU64,
    hits_l2_object_store: AtomicU64,
    misses: AtomicU64,
    errors: AtomicU64,
    rx_bytes: AtomicU64,
    tx_bytes: AtomicU64,
}

/// Snapshot of shared build cache statistics for `/v1/cache/stats`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedBuildCacheStats {
    pub stats: CacheStats,
    pub sharing_mode: CacheSharingMode,
    pub trust_domain: String,
    pub hits_l1_local: u64,
    pub hits_l2_peer: u64,
    pub hits_l2_object_store: u64,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
}

/// Two-tier cross-node shared build cache.
///
/// Entries are isolated by `trust_domain` in both the L1 disk store
/// (namespace `build.<trust_domain>`, key `<tool>/<digest>`) and the L2 object store
/// (`<prefix>/<trust_domain>/<tool>/<digest>`).
#[derive(Clone)]
pub struct SharedBuildCache {
    store: DiskCacheStore,
    object_store: Option<Arc<dyn ObjectStore>>,
    config: CacheSharingConfig,
    http: reqwest::Client,
    counters: Arc<BuildCacheCounters>,
    max_bytes: Option<u64>,
}

impl SharedBuildCache {
    /// Construct a new [`SharedBuildCache`] rooted at `cache_dir`.
    pub fn new(
        cache_dir: impl AsRef<Path>,
        config: CacheSharingConfig,
        object_store: Option<Arc<dyn ObjectStore>>,
        max_bytes: Option<u64>,
    ) -> Self {
        let timeout = Duration::from_millis(config.peer_timeout_ms.max(100));
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .unwrap_or_default();

        Self {
            store: DiskCacheStore::new(cache_dir.as_ref()),
            object_store,
            config,
            http,
            counters: Arc::new(BuildCacheCounters::default()),
            max_bytes,
        }
    }

    /// Borrow the underlying L1 [`DiskCacheStore`].
    pub fn store(&self) -> &DiskCacheStore {
        &self.store
    }

    /// Borrow the active [`CacheSharingConfig`].
    pub fn config(&self) -> &CacheSharingConfig {
        &self.config
    }

    /// Check whether a write request is authorized under the current write policy.
    ///
    /// Allowed when `build_cache_allow_writes == true`, or when `Authorization: Bearer <token>`
    /// matches one of `build_cache_write_tokens` using constant-time comparison.
    pub fn is_write_authorized(&self, authorization_header: Option<&str>) -> bool {
        if self.config.build_cache_allow_writes {
            return true;
        }
        if self.config.build_cache_write_tokens.is_empty() {
            return false;
        }
        let Some(token) = extract_bearer_token(authorization_header) else {
            return false;
        };
        matches_write_token(&self.config.build_cache_write_tokens, token)
    }

    fn l1_namespace(trust_domain: &str) -> String {
        format!("{BUILD_CACHE_NAMESPACE_PREFIX}.{trust_domain}")
    }

    fn l1_key(tool: &str, digest: &str) -> String {
        format!("{tool}/{digest}")
    }

    fn l2_key(&self, trust_domain: &str, tool: &str, digest: &str) -> String {
        let prefix = self.config.object_store_prefix.trim().trim_matches('/');
        if prefix.is_empty() {
            format!("{trust_domain}/{tool}/{digest}")
        } else {
            format!("{prefix}/{trust_domain}/{tool}/{digest}")
        }
    }

    fn validate_coords<'a>(
        &self,
        trust_domain: &'a str,
        tool: &'a str,
        digest: &'a str,
    ) -> Result<(&'a str, &'a str, &'a str)> {
        let domain = validate_trust_domain(trust_domain)?;
        let tool = validate_build_tool(tool)?;
        let digest = validate_build_digest(digest)?;
        Ok((domain, tool, digest))
    }

    fn verify_digest_if_sha256(digest: &str, bytes: &[u8]) -> Result<String> {
        let actual = compute_sha256_hex(bytes);
        if is_sha256_hex(digest) && actual != digest {
            return Err(DepotError::Cache(format!(
                "digest verification failed: expected {digest}, got {actual}"
            )));
        }
        Ok(actual)
    }

    /// Fetch a cached build object from L1, falling back to L2 peers and/or L2 object store
    /// according to the configured [`CacheSharingMode`].
    ///
    /// When `allow_peer_pull` is `false` (e.g. `?no_peer_forward=1`), peers are skipped to
    /// prevent forwarding loops.
    pub async fn get(
        &self,
        trust_domain: &str,
        tool: &str,
        digest: &str,
        allow_peer_pull: bool,
    ) -> Result<Option<CacheFetchResult>> {
        let (domain, tool, digest) = self.validate_coords(trust_domain, tool, digest)?;
        let ns = Self::l1_namespace(domain);
        let key = Self::l1_key(tool, digest);

        // Tier 1: Local NVMe disk cache.
        match self.store.get(&ns, &key).await {
            Ok(Some((entry, bytes))) => {
                let sha256 = Self::verify_digest_if_sha256(digest, &bytes)?;
                self.counters.hits_l1.fetch_add(1, Ordering::Relaxed);
                self.counters
                    .tx_bytes
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                return Ok(Some(CacheFetchResult {
                    bytes,
                    tier: CacheTier::L1Local,
                    sha256,
                    content_type: entry.content_type,
                }));
            }
            Ok(None) => {}
            Err(err) => {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                warn!(
                    trust_domain = domain,
                    tool,
                    digest,
                    error = %err,
                    "L1 build cache read error; continuing to L2 fallback"
                );
            }
        }

        // Tier 2a: Peer pull-through (when enabled and not suppressed for loop prevention).
        if allow_peer_pull && self.config.mode.uses_peers() {
            if let Some(fetched) = self.fetch_from_peers(domain, tool, digest).await {
                if self.config.read_through {
                    let _ = self
                        .store
                        .put(&ns, &key, fetched.content_type.as_deref(), &fetched.bytes)
                        .await;
                    let _ = self.store.evict_lru(self.max_bytes).await;
                }
                self.counters.hits_l2_peer.fetch_add(1, Ordering::Relaxed);
                self.counters
                    .rx_bytes
                    .fetch_add(fetched.bytes.len() as u64, Ordering::Relaxed);
                return Ok(Some(fetched));
            }
        }

        // Tier 2b: Shared L2 ObjectStore.
        if self.config.mode.uses_object_store()
            && let Some(object_store) = &self.object_store
        {
            let l2_key = self.l2_key(domain, tool, digest);
            match object_store.get_object(&l2_key).await {
                Ok(Some(obj)) => {
                    let sha256 = Self::verify_digest_if_sha256(digest, &obj.body)?;
                    let content_type = obj.metadata.content_type;
                    if self.config.read_through {
                        let _ = self
                            .store
                            .put(&ns, &key, content_type.as_deref(), &obj.body)
                            .await;
                        let _ = self.store.evict_lru(self.max_bytes).await;
                    }
                    self.counters
                        .hits_l2_object_store
                        .fetch_add(1, Ordering::Relaxed);
                    self.counters
                        .rx_bytes
                        .fetch_add(obj.body.len() as u64, Ordering::Relaxed);
                    return Ok(Some(CacheFetchResult {
                        bytes: obj.body,
                        tier: CacheTier::L2ObjectStore,
                        sha256,
                        content_type,
                    }));
                }
                Ok(None) => {}
                Err(err) => {
                    self.counters.errors.fetch_add(1, Ordering::Relaxed);
                    warn!(
                        trust_domain = domain,
                        tool,
                        digest,
                        key = %l2_key,
                        error = %err,
                        "L2 object store read failed; falling back to cache miss"
                    );
                }
            }
        }

        self.counters.misses.fetch_add(1, Ordering::Relaxed);
        Ok(None)
    }

    async fn fetch_from_peers(
        &self,
        trust_domain: &str,
        tool: &str,
        digest: &str,
    ) -> Option<CacheFetchResult> {
        let mut endpoints: Vec<&str> = self
            .config
            .peer_endpoints
            .iter()
            .map(String::as_str)
            .collect();
        if let Some(hub) = self.config.hub_endpoint.as_deref() {
            endpoints.push(hub);
        }

        for endpoint in endpoints {
            let base = endpoint.trim().trim_end_matches('/');
            if base.is_empty() {
                continue;
            }
            let url =
                format!("{base}/cache/build/{trust_domain}/{tool}/{digest}?no_peer_forward=1");
            match self.http.get(&url).send().await {
                Ok(resp) if resp.status() == StatusCode::OK => {
                    let content_type = resp
                        .headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .map(ToOwned::to_owned);
                    let bytes = match resp.bytes().await {
                        Ok(b) => b.to_vec(),
                        Err(err) => {
                            warn!(peer = %base, error = %err, "failed to read peer cache response body");
                            continue;
                        }
                    };
                    match Self::verify_digest_if_sha256(digest, &bytes) {
                        Ok(sha256) => {
                            return Some(CacheFetchResult {
                                bytes,
                                tier: CacheTier::L2Peer,
                                sha256,
                                content_type,
                            });
                        }
                        Err(err) => {
                            warn!(peer = %base, error = %err, "peer returned invalid digest payload");
                            continue;
                        }
                    }
                }
                Ok(resp) if resp.status() == StatusCode::NOT_FOUND => continue,
                Ok(resp) => {
                    warn!(peer = %base, status = %resp.status(), "peer cache pull returned unexpected status");
                }
                Err(err) => {
                    warn!(peer = %base, error = %err, "peer cache pull unreachable; continuing fallback");
                }
            }
        }
        None
    }

    /// Store a build cache object in L1 and, when `write_through` and L2 object store mode are
    /// enabled, write it through to the L2 object store.
    ///
    /// Returns the computed SHA-256 hex digest of `bytes`.
    pub async fn put(
        &self,
        trust_domain: &str,
        tool: &str,
        digest: &str,
        content_type: Option<&str>,
        bytes: &[u8],
    ) -> Result<String> {
        let (domain, tool, digest) = self.validate_coords(trust_domain, tool, digest)?;
        let sha256 = Self::verify_digest_if_sha256(digest, bytes)?;
        let ns = Self::l1_namespace(domain);
        let key = Self::l1_key(tool, digest);

        self.store.put(&ns, &key, content_type, bytes).await?;
        let _ = self.store.evict_lru(self.max_bytes).await;

        if self.config.write_through
            && self.config.mode.uses_object_store()
            && let Some(object_store) = &self.object_store
        {
            let l2_key = self.l2_key(domain, tool, digest);
            let ct = content_type.unwrap_or("application/octet-stream");
            if let Err(err) = object_store.put_object(&l2_key, bytes.to_vec(), ct).await {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                warn!(
                    trust_domain = domain,
                    tool,
                    digest,
                    key = %l2_key,
                    error = %err,
                    "L2 object store write-through failed; L1 entry preserved"
                );
            }
        }

        self.counters
            .rx_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(sha256)
    }

    /// Check whether a build cache object exists in L1 or (when enabled) L2 object store.
    pub async fn head(
        &self,
        trust_domain: &str,
        tool: &str,
        digest: &str,
    ) -> Result<Option<(CacheTier, u64)>> {
        let (domain, tool, digest) = self.validate_coords(trust_domain, tool, digest)?;
        let ns = Self::l1_namespace(domain);
        let key = Self::l1_key(tool, digest);

        if let Some(entry) = self.store.head(&ns, &key).await? {
            return Ok(Some((CacheTier::L1Local, entry.size_bytes)));
        }

        if self.config.mode.uses_object_store()
            && let Some(object_store) = &self.object_store
        {
            let l2_key = self.l2_key(domain, tool, digest);
            match object_store.head_object(&l2_key).await {
                Ok(Some(meta)) => {
                    return Ok(Some((CacheTier::L2ObjectStore, meta.size_bytes)));
                }
                Ok(None) => {}
                Err(err) => {
                    self.counters.errors.fetch_add(1, Ordering::Relaxed);
                    warn!(
                        trust_domain = domain,
                        tool,
                        digest,
                        key = %l2_key,
                        error = %err,
                        "L2 object store head failed; falling back to L1 result"
                    );
                }
            }
        }

        Ok(None)
    }

    /// Return a point-in-time snapshot of shared build cache statistics.
    pub async fn stats(&self) -> Result<SharedBuildCacheStats> {
        let (entries, stored_bytes) = self.store.storage_usage().await?;
        let hits_l1_local = self.counters.hits_l1.load(Ordering::Relaxed);
        let hits_l2_peer = self.counters.hits_l2_peer.load(Ordering::Relaxed);
        let hits_l2_object_store = self.counters.hits_l2_object_store.load(Ordering::Relaxed);
        let misses = self.counters.misses.load(Ordering::Relaxed);
        let errors = self.counters.errors.load(Ordering::Relaxed);
        let rx_bytes = self.counters.rx_bytes.load(Ordering::Relaxed);
        let tx_bytes = self.counters.tx_bytes.load(Ordering::Relaxed);

        Ok(SharedBuildCacheStats {
            stats: CacheStats {
                entries,
                stored_bytes,
                hits: hits_l1_local + hits_l2_peer + hits_l2_object_store,
                misses,
                revalidated: 0,
                stale: 0,
                errors,
            },
            sharing_mode: self.config.mode,
            trust_domain: self.config.trust_domain.clone(),
            hits_l1_local,
            hits_l2_peer,
            hits_l2_object_store,
            rx_bytes,
            tx_bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::LocalFsObjectStore;

    fn temp_dir(label: &str) -> std::path::PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "agent-depot-build-cache-{label}-{}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn trust_domain_isolation_prevents_cross_domain_reads() {
        let dir = temp_dir("isolation");
        let l2_dir = temp_dir("isolation-l2");
        let l2: Arc<dyn ObjectStore> = Arc::new(LocalFsObjectStore::new(&l2_dir, ""));
        let cfg = CacheSharingConfig {
            mode: CacheSharingMode::ObjectStoreL2,
            build_cache_allow_writes: true,
            ..CacheSharingConfig::default()
        };
        let cache = SharedBuildCache::new(&dir, cfg, Some(l2), None);

        let payload = b"compiled-object-bytes";
        let digest = compute_sha256_hex(payload);

        cache
            .put("domain-a", "sccache", &digest, None, payload)
            .await
            .unwrap();

        let hit_a = cache
            .get("domain-a", "sccache", &digest, false)
            .await
            .unwrap();
        assert!(hit_a.is_some());
        assert_eq!(hit_a.unwrap().bytes, payload);

        let miss_b = cache
            .get("domain-b", "sccache", &digest, false)
            .await
            .unwrap();
        assert!(miss_b.is_none());

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&l2_dir);
    }

    #[tokio::test]
    async fn validates_trust_domain_tool_and_digest() {
        let dir = temp_dir("validation");
        let cfg = CacheSharingConfig {
            build_cache_allow_writes: true,
            ..CacheSharingConfig::default()
        };
        let cache = SharedBuildCache::new(&dir, cfg, None, None);

        assert!(validate_trust_domain("../escape").is_err());
        assert!(validate_trust_domain("UpperCase").is_err());
        assert!(validate_trust_domain("a..b").is_err());
        assert!(validate_trust_domain("team-alpha_1.prod").is_ok());

        assert!(validate_build_tool("cargo").is_ok());
        assert!(validate_build_tool("sccache").is_ok());
        assert!(validate_build_tool("bad/tool").is_err());
        assert!(validate_build_tool("BAD").is_err());

        assert!(validate_build_digest("short").is_err());
        assert!(validate_build_digest("abc..defghij").is_err());
        assert!(validate_build_digest("valid_key-1234.obj").is_ok());

        assert!(
            cache
                .put("domain-a", "cargo", "bad..digest", None, b"x")
                .await
                .is_err()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rejects_sha256_mismatch_on_put() {
        let dir = temp_dir("sha-check");
        let cfg = CacheSharingConfig {
            build_cache_allow_writes: true,
            ..CacheSharingConfig::default()
        };
        let cache = SharedBuildCache::new(&dir, cfg, None, None);

        let wrong_digest = "0".repeat(64);
        let err = cache
            .put("default", "sccache", &wrong_digest, None, b"actual-bytes")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("digest verification failed"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn enforces_read_only_default_and_bearer_write_token() {
        let dir = temp_dir("auth");
        let cfg = CacheSharingConfig {
            build_cache_allow_writes: false,
            build_cache_write_tokens: vec!["warmer-secret-token".to_string()],
            ..CacheSharingConfig::default()
        };
        let cache = SharedBuildCache::new(&dir, cfg, None, None);

        assert!(!cache.is_write_authorized(None));
        assert!(!cache.is_write_authorized(Some("Bearer wrong-token")));
        assert!(!cache.is_write_authorized(Some("Basic warmer-secret-token")));
        assert!(cache.is_write_authorized(Some("Bearer warmer-secret-token")));
        assert!(cache.is_write_authorized(Some("bearer warmer-secret-token")));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
