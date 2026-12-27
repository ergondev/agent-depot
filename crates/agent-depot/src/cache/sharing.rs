//! Shared cache tiering primitives, validation helpers, and peer pull-through support.

use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::error::{DepotError, Result};

/// Canonical ecosystem label for shared build cache metrics.
pub const CACHE_BACKEND_BUILD: &str = "build";

/// Cache tier from which a shared build cache object was served.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheTier {
    /// Served from the local node NVMe disk cache (Tier 1).
    L1Local,
    /// Fetched from another `agent-depot` peer or hub over HTTP.
    L2Peer,
    /// Fetched from the shared L2 object store (S3 / local filesystem fallback).
    L2ObjectStore,
}

impl CacheTier {
    /// Value emitted in the `X-Cache-Tier` HTTP response header.
    pub fn as_header_value(self) -> &'static str {
        match self {
            Self::L1Local => "l1",
            Self::L2Peer => "l2-peer",
            Self::L2ObjectStore => "l2-object-store",
        }
    }

    /// Canonical Prometheus metric label for this tier.
    pub fn as_metric_label(self) -> &'static str {
        match self {
            Self::L1Local => "l1_local",
            Self::L2Peer => "l2_peer",
            Self::L2ObjectStore => "l2_object_store",
        }
    }
}

/// Result of a tiered shared build cache fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheFetchResult {
    pub bytes: Vec<u8>,
    pub tier: CacheTier,
    pub sha256: String,
    pub content_type: Option<String>,
}

/// Validate a trust domain identifier against `[a-z0-9][a-z0-9._-]{0,63}`.
pub fn validate_trust_domain(domain: &str) -> Result<&str> {
    let bytes = domain.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return Err(DepotError::Cache(format!(
            "invalid trust_domain '{domain}': must be 1..=64 characters matching [a-z0-9][a-z0-9._-]*"
        )));
    }
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return Err(DepotError::Cache(format!(
            "invalid trust_domain '{domain}': must start with [a-z0-9]"
        )));
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(DepotError::Cache(format!(
            "invalid trust_domain '{domain}': contains disallowed characters"
        )));
    }
    if domain.contains("..") {
        return Err(DepotError::Cache(format!(
            "invalid trust_domain '{domain}': must not contain '..'"
        )));
    }
    Ok(domain)
}

/// Validate a build cache tool name against `[a-z0-9_-]{1,32}`.
pub fn validate_build_tool(tool: &str) -> Result<&str> {
    let bytes = tool.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return Err(DepotError::Cache(format!(
            "invalid tool '{tool}': must be 1..=32 characters matching [a-z0-9_-]"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
    {
        return Err(DepotError::Cache(format!(
            "invalid tool '{tool}': contains disallowed characters"
        )));
    }
    Ok(tool)
}

/// Validate a build cache digest (64 lowercase hex SHA-256 or `[a-zA-Z0-9._-]{8,128}`).
pub fn validate_build_digest(digest: &str) -> Result<&str> {
    let bytes = digest.as_bytes();
    if bytes.len() < 8 || bytes.len() > 128 {
        return Err(DepotError::Cache(format!(
            "invalid digest '{digest}': must be 8..=128 characters"
        )));
    }
    if digest.contains("..") {
        return Err(DepotError::Cache(format!(
            "invalid digest '{digest}': must not contain '..'"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(DepotError::Cache(format!(
            "invalid digest '{digest}': contains disallowed characters"
        )));
    }
    Ok(digest)
}

/// Return `true` when `digest` is a 64-character lowercase hex SHA-256 string.
pub fn is_sha256_hex(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Constant-time check whether `candidate` matches any configured bearer token.
pub fn matches_write_token(configured_tokens: &[String], candidate: &str) -> bool {
    let candidate_bytes = candidate.as_bytes();
    let mut matched = 0u8;
    for token in configured_tokens {
        let token_bytes = token.as_bytes();
        if token_bytes.len() == candidate_bytes.len() {
            matched |= token_bytes.ct_eq(candidate_bytes).unwrap_u8();
        }
    }
    matched == 1
}

/// Extract a bearer token from an HTTP `Authorization` header value.
pub fn extract_bearer_token(header_value: Option<&str>) -> Option<&str> {
    let value = header_value?.trim();
    let (scheme, token) = value.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") {
        let trimmed = token.trim();
        if !trimmed.is_empty() {
            return Some(trimmed);
        }
    }
    None
}
