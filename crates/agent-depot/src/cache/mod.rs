//! Pluggable pull-through cache storage and protocol backends.

pub mod build;
pub mod cargo;
pub mod disk;
pub mod npm;
pub mod oci;
pub mod sharing;

use serde::{Deserialize, Serialize};

pub use build::{SharedBuildCache, SharedBuildCacheStats};
pub use cargo::{
    CACHE_BACKEND_CARGO, CargoSparseCache, DEFAULT_CARGO_DOWNLOAD_URL, DEFAULT_CARGO_INDEX_URL,
};
pub use disk::DiskCacheStore;
pub use npm::{
    CACHE_BACKEND_NPM, DEFAULT_NPM_REGISTRY_URL, NpmCache, normalize_package_name,
    rewrite_packument_tarballs,
};
pub use oci::{
    BearerChallenge, CACHE_BACKEND_OCI, DEFAULT_OCI_REGISTRY_URL, DOCKER_CONTENT_DIGEST_HEADER,
    DOCKER_DISTRIBUTION_API_VERSION_HEADER, OciCache, OciFetchResponse, parse_bearer_challenge,
    parse_sha256_digest,
};
pub use sharing::{
    CACHE_BACKEND_BUILD, CacheFetchResult, CacheTier, extract_bearer_token, is_sha256_hex,
    matches_write_token, validate_build_digest, validate_build_tool, validate_trust_domain,
};

/// Result classification for a pull-through cache lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheOutcome {
    /// Served directly from local cache without contacting upstream.
    Hit,
    /// Fetched fresh from upstream and stored in local cache.
    Miss,
    /// Upstream confirmed `304 Not Modified`; served from local cache.
    Revalidated,
    /// Upstream was unreachable or errored; served stale cached entry.
    Stale,
}

impl CacheOutcome {
    /// Canonical Prometheus metric label for this outcome.
    pub fn as_metric_label(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Revalidated => "revalidated",
            Self::Stale => "stale",
        }
    }
}

/// Payload and metadata returned by a pull-through cache fetch.
#[derive(Debug, Clone)]
pub struct CacheFetchResponse {
    pub outcome: CacheOutcome,
    pub data: Vec<u8>,
    pub content_type: Option<String>,
    pub etag: Option<String>,
    pub upstream_duration_seconds: Option<f64>,
}

/// Point-in-time summary of cached storage and request counters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheStats {
    pub entries: u64,
    pub stored_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub revalidated: u64,
    pub stale: u64,
    pub errors: u64,
}

/// Summary returned by an LRU eviction pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvictionReport {
    pub evicted_entries: u64,
    pub freed_bytes: u64,
    pub remaining_entries: u64,
    pub remaining_bytes: u64,
}
