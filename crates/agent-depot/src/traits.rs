use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::domain::{CacheEntry, MirrorStatus, RepoId};
use crate::error::Result;

/// Kind of normalized webhook event emitted by a [`Forge`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForgeEventKind {
    Push { ref_name: String, after_sha: String },
    RepositoryUpdated,
    RepositoryDeleted,
    Ping,
    Other(String),
}

/// Normalized webhook event parsed by a [`Forge`] implementation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeEvent {
    pub delivery_id: Option<String>,
    pub repo: Option<RepoId>,
    pub kind: ForgeEventKind,
}

/// Upstream repository metadata retrieved from a [`Forge`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeRepoMetadata {
    pub repo: RepoId,
    pub clone_url: String,
    pub default_branch: String,
    pub archived: bool,
    pub private: bool,
}

/// Contract for Git forge integrations (webhook verification, parsing, and sync hooks).
#[async_trait]
pub trait Forge: Send + Sync {
    /// Logical name of this forge instance.
    fn name(&self) -> &str;

    /// Verify the cryptographic signature of an incoming webhook payload.
    fn verify_webhook(
        &self,
        headers: &BTreeMap<String, String>,
        body: &[u8],
        secret: &str,
    ) -> Result<()>;

    /// Parse a verified webhook payload into a normalized [`ForgeEvent`].
    fn parse_webhook(&self, headers: &BTreeMap<String, String>, body: &[u8]) -> Result<ForgeEvent>;

    /// Fetch upstream repository metadata used to configure or refresh mirrors.
    async fn fetch_repo_metadata(&self, repo: &RepoId) -> Result<ForgeRepoMetadata>;

    /// Hook invoked after a mirror sync completes (succeeded or failed).
    async fn on_mirror_synced(&self, _status: &MirrorStatus) -> Result<()> {
        Ok(())
    }
}

/// Contract for pull-through cache storage backends (packages, OCI blobs, artifacts).
#[async_trait]
pub trait CacheBackend: Send + Sync {
    /// Name of this cache backend implementation.
    fn name(&self) -> &str;

    /// Fetch a cached object and its metadata if present.
    async fn get(&self, namespace: &str, key: &str) -> Result<Option<(CacheEntry, Vec<u8>)>>;

    /// Store an object in the cache and return its resulting metadata.
    async fn put(
        &self,
        namespace: &str,
        key: &str,
        content_type: Option<&str>,
        data: &[u8],
    ) -> Result<CacheEntry>;

    /// Fetch metadata for a cached object without reading its payload.
    async fn head(&self, namespace: &str, key: &str) -> Result<Option<CacheEntry>>;

    /// Delete a cached entry, returning `true` if an entry was removed.
    async fn delete(&self, namespace: &str, key: &str) -> Result<bool>;

    /// List cached entries, optionally filtered to a single namespace.
    async fn list(&self, namespace: Option<&str>) -> Result<Vec<CacheEntry>>;
}
