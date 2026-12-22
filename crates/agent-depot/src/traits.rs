use async_trait::async_trait;

use crate::domain::CacheEntry;
use crate::error::Result;
pub use crate::forge::{Forge, ForgeEvent, ForgeEventKind, ForgeRepoMetadata};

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
