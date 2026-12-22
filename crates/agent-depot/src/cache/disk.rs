use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::RwLock;

use crate::cache::{CacheStats, EvictionReport};
use crate::domain::CacheEntry;
use crate::error::{DepotError, Result};
use crate::traits::CacheBackend;

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Sidecar metadata persisted alongside each content-addressed blob.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SidecarMetadata {
    namespace: String,
    key: String,
    sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content_type: Option<String>,
    size_bytes: u64,
    created_at: DateTime<Utc>,
    last_accessed: DateTime<Utc>,
}

impl From<SidecarMetadata> for CacheEntry {
    fn from(meta: SidecarMetadata) -> Self {
        Self {
            namespace: meta.namespace,
            key: meta.key,
            digest: meta.sha256,
            content_type: meta.content_type,
            etag: meta.etag,
            size_bytes: meta.size_bytes,
            created_at: meta.created_at,
            last_accessed_at: meta.last_accessed,
        }
    }
}

/// Content-addressed on-disk cache store with atomic writes, SHA-256 verification,
/// sidecar metadata, path-traversal protection, and configurable LRU eviction.
#[derive(Debug, Clone)]
pub struct DiskCacheStore {
    root: PathBuf,
    lock: Arc<RwLock<()>>,
}

impl DiskCacheStore {
    /// Create a new [`DiskCacheStore`] rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            lock: Arc::new(RwLock::new(())),
        }
    }

    /// Return the root directory for this cache store.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Validate a cache namespace (single safe path segment).
    pub fn validate_namespace(namespace: &str) -> Result<&str> {
        if namespace.is_empty()
            || namespace == "."
            || namespace == ".."
            || namespace.contains('/')
            || namespace.contains('\\')
            || namespace.contains('\0')
            || !namespace
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(DepotError::Cache(format!(
                "invalid cache namespace '{namespace}'"
            )));
        }
        Ok(namespace)
    }

    /// Validate and split a cache key into safe relative path segments.
    ///
    /// Rejects empty keys, leading/trailing slashes, backslashes, NUL bytes,
    /// and any `.` or `..` traversal components.
    pub fn validate_key(key: &str) -> Result<Vec<&str>> {
        if key.is_empty()
            || key.starts_with('/')
            || key.ends_with('/')
            || key.contains('\\')
            || key.contains('\0')
        {
            return Err(DepotError::Cache(format!("invalid cache key '{key}'")));
        }

        let mut segments = Vec::new();
        for segment in key.split('/') {
            if segment.is_empty() || segment == "." || segment == ".." {
                return Err(DepotError::Cache(format!("invalid cache key '{key}'")));
            }
            segments.push(segment);
        }

        if segments.is_empty() {
            return Err(DepotError::Cache(format!("invalid cache key '{key}'")));
        }

        Ok(segments)
    }

    fn blobs_dir(&self) -> PathBuf {
        self.root.join("blobs")
    }

    fn meta_dir(&self) -> PathBuf {
        self.root.join("meta")
    }

    fn tmp_dir(&self) -> PathBuf {
        self.root.join(".tmp")
    }

    fn blob_path(&self, sha256: &str) -> PathBuf {
        let prefix = sha256.get(..2).unwrap_or("00");
        self.blobs_dir().join(prefix).join(sha256)
    }

    fn meta_path(&self, namespace: &str, key: &str) -> Result<PathBuf> {
        let ns = Self::validate_namespace(namespace)?;
        let segments = Self::validate_key(key)?;
        let mut path = self.meta_dir().join(ns);
        let (last, parents) = segments
            .split_last()
            .ok_or_else(|| DepotError::Cache(format!("invalid cache key '{key}'")))?;
        for segment in parents {
            path.push(segment);
        }
        path.push(format!("{last}.meta.json"));
        Ok(path)
    }

    /// Write `bytes` atomically to `dest` via a temp file in `<root>/.tmp` and rename.
    async fn atomic_write(&self, dest: &Path, bytes: &[u8]) -> Result<()> {
        let tmp_dir = self.tmp_dir();
        fs::create_dir_all(&tmp_dir).await?;
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).await?;
        }

        let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = tmp_dir.join(format!("write-{}-{seq}.tmp", std::process::id()));

        let write_result = async {
            let mut file = fs::File::create(&tmp_path).await?;
            file.write_all(bytes).await?;
            file.sync_data().await?;
            Ok::<(), std::io::Error>(())
        }
        .await;

        if let Err(err) = write_result {
            let _ = fs::remove_file(&tmp_path).await;
            return Err(DepotError::Io(err));
        }

        if let Err(err) = fs::rename(&tmp_path, dest).await {
            let _ = fs::remove_file(&tmp_path).await;
            return Err(DepotError::Io(err));
        }

        Ok(())
    }

    async fn read_sidecar(&self, path: &Path) -> Result<Option<SidecarMetadata>> {
        match fs::read(path).await {
            Ok(raw) => {
                let meta: SidecarMetadata = serde_json::from_slice(&raw)?;
                Ok(Some(meta))
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(DepotError::Io(err)),
        }
    }

    fn collect_sidecars_sync(dir: &Path, out: &mut Vec<(PathBuf, SidecarMetadata)>) -> Result<()> {
        if !dir.exists() {
            return Ok(());
        }
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                Self::collect_sidecars_sync(&path, out)?;
            } else if file_type.is_file()
                && path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".meta.json"))
            {
                let raw = std::fs::read(&path)?;
                let meta: SidecarMetadata = serde_json::from_slice(&raw)?;
                out.push((path, meta));
            }
        }
        Ok(())
    }

    async fn collect_sidecars(
        &self,
        namespace: Option<&str>,
    ) -> Result<Vec<(PathBuf, SidecarMetadata)>> {
        let base = match namespace {
            Some(ns) => self.meta_dir().join(Self::validate_namespace(ns)?),
            None => self.meta_dir(),
        };
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            Self::collect_sidecars_sync(&base, &mut out)?;
            Ok::<_, DepotError>(out)
        })
        .await
        .map_err(|e| DepotError::Internal(format!("cache scan task failed: {e}")))?
    }

    async fn remove_blob_if_unreferenced(&self, sha256: &str) -> Result<()> {
        let all = self.collect_sidecars(None).await?;
        let still_referenced = all.iter().any(|(_, m)| m.sha256 == sha256);
        if !still_referenced {
            let blob = self.blob_path(sha256);
            match fs::remove_file(&blob).await {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(DepotError::Io(err)),
            }
        }
        Ok(())
    }

    /// Store an object with optional content type and ETag, verifying SHA-256 on write.
    pub async fn put_with_etag(
        &self,
        namespace: &str,
        key: &str,
        content_type: Option<&str>,
        etag: Option<&str>,
        data: &[u8],
    ) -> Result<CacheEntry> {
        let meta_path = self.meta_path(namespace, key)?;
        let sha256 = compute_sha256_hex(data);
        let blob_path = self.blob_path(&sha256);

        let _guard = self.lock.write().await;

        let previous_sha = self
            .read_sidecar(&meta_path)
            .await?
            .map(|existing| existing.sha256);

        // Write content-addressed blob atomically and verify written digest.
        self.atomic_write(&blob_path, data).await?;
        let written = fs::read(&blob_path).await?;
        let written_sha = compute_sha256_hex(&written);
        if written_sha != sha256 {
            let _ = fs::remove_file(&blob_path).await;
            return Err(DepotError::Cache(format!(
                "write integrity check failed for {namespace}/{key}: expected {sha256}, got {written_sha}"
            )));
        }

        let now = Utc::now();
        let meta = SidecarMetadata {
            namespace: namespace.to_string(),
            key: key.to_string(),
            sha256: sha256.clone(),
            etag: etag.map(ToOwned::to_owned),
            content_type: content_type.map(ToOwned::to_owned),
            size_bytes: data.len() as u64,
            created_at: now,
            last_accessed: now,
        };
        let meta_bytes = serde_json::to_vec_pretty(&meta)?;
        self.atomic_write(&meta_path, &meta_bytes).await?;

        if let Some(old_sha) = previous_sha
            && old_sha != sha256
        {
            self.remove_blob_if_unreferenced(&old_sha).await?;
        }

        Ok(meta.into())
    }

    /// Update `last_accessed` (and optionally refresh `etag`) for an existing entry.
    pub async fn touch(
        &self,
        namespace: &str,
        key: &str,
        new_etag: Option<&str>,
    ) -> Result<Option<CacheEntry>> {
        let meta_path = self.meta_path(namespace, key)?;
        let _guard = self.lock.write().await;
        let Some(mut meta) = self.read_sidecar(&meta_path).await? else {
            return Ok(None);
        };
        meta.last_accessed = Utc::now();
        if let Some(etag) = new_etag {
            meta.etag = Some(etag.to_string());
        }
        let meta_bytes = serde_json::to_vec_pretty(&meta)?;
        self.atomic_write(&meta_path, &meta_bytes).await?;
        Ok(Some(meta.into()))
    }

    /// Evict least-recently-accessed entries until total stored bytes is `<= max_bytes`.
    ///
    /// When `max_bytes` is `None`, eviction is a no-op (unlimited capacity).
    pub async fn evict_lru(&self, max_bytes: Option<u64>) -> Result<EvictionReport> {
        let _guard = self.lock.write().await;
        let mut sidecars = self.collect_sidecars(None).await?;

        let mut total_bytes = unique_stored_bytes(&sidecars);
        let Some(limit) = max_bytes else {
            return Ok(EvictionReport {
                evicted_entries: 0,
                freed_bytes: 0,
                remaining_entries: sidecars.len() as u64,
                remaining_bytes: total_bytes,
            });
        };

        if total_bytes <= limit {
            return Ok(EvictionReport {
                evicted_entries: 0,
                freed_bytes: 0,
                remaining_entries: sidecars.len() as u64,
                remaining_bytes: total_bytes,
            });
        }

        // Oldest last_accessed first; tie-break deterministically by namespace/key.
        sidecars.sort_by(|a, b| {
            a.1.last_accessed
                .cmp(&b.1.last_accessed)
                .then_with(|| a.1.namespace.cmp(&b.1.namespace))
                .then_with(|| a.1.key.cmp(&b.1.key))
        });

        let mut evicted_entries = 0u64;
        let mut freed_bytes = 0u64;

        let mut idx = 0;
        while total_bytes > limit && idx < sidecars.len() {
            let (meta_path, meta) = &sidecars[idx];
            match fs::remove_file(meta_path).await {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(DepotError::Io(err)),
            }
            evicted_entries += 1;

            let sha = &meta.sha256;
            let still_referenced = sidecars[idx + 1..].iter().any(|(_, m)| &m.sha256 == sha);
            if !still_referenced {
                let blob = self.blob_path(sha);
                match fs::remove_file(&blob).await {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(DepotError::Io(err)),
                }
                freed_bytes = freed_bytes.saturating_add(meta.size_bytes);
                total_bytes = total_bytes.saturating_sub(meta.size_bytes);
            }
            idx += 1;
        }

        Ok(EvictionReport {
            evicted_entries,
            freed_bytes,
            remaining_entries: (sidecars.len().saturating_sub(idx)) as u64,
            remaining_bytes: total_bytes,
        })
    }

    /// Return entry count and unique stored bytes currently on disk.
    pub async fn storage_usage(&self) -> Result<(u64, u64)> {
        let _guard = self.lock.read().await;
        let sidecars = self.collect_sidecars(None).await?;
        let entries = sidecars.len() as u64;
        let bytes = unique_stored_bytes(&sidecars);
        Ok((entries, bytes))
    }
}

#[async_trait]
impl CacheBackend for DiskCacheStore {
    fn name(&self) -> &str {
        "disk"
    }

    async fn get(&self, namespace: &str, key: &str) -> Result<Option<(CacheEntry, Vec<u8>)>> {
        let meta_path = self.meta_path(namespace, key)?;
        let _guard = self.lock.write().await;

        let Some(mut meta) = self.read_sidecar(&meta_path).await? else {
            return Ok(None);
        };

        let blob_path = self.blob_path(&meta.sha256);
        let data = match fs::read(&blob_path).await {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(DepotError::Cache(format!(
                    "missing blob {} for cached entry {namespace}/{key}",
                    meta.sha256
                )));
            }
            Err(err) => return Err(DepotError::Io(err)),
        };

        let actual_sha = compute_sha256_hex(&data);
        if actual_sha != meta.sha256 {
            return Err(DepotError::Cache(format!(
                "integrity check failed for {namespace}/{key}: expected {}, got {actual_sha}",
                meta.sha256
            )));
        }

        meta.last_accessed = Utc::now();
        let meta_bytes = serde_json::to_vec_pretty(&meta)?;
        self.atomic_write(&meta_path, &meta_bytes).await?;

        Ok(Some((meta.into(), data)))
    }

    async fn put(
        &self,
        namespace: &str,
        key: &str,
        content_type: Option<&str>,
        data: &[u8],
    ) -> Result<CacheEntry> {
        self.put_with_etag(namespace, key, content_type, None, data)
            .await
    }

    async fn put_with_etag(
        &self,
        namespace: &str,
        key: &str,
        content_type: Option<&str>,
        etag: Option<&str>,
        data: &[u8],
    ) -> Result<CacheEntry> {
        DiskCacheStore::put_with_etag(self, namespace, key, content_type, etag, data).await
    }

    async fn head(&self, namespace: &str, key: &str) -> Result<Option<CacheEntry>> {
        let meta_path = self.meta_path(namespace, key)?;
        let _guard = self.lock.read().await;
        Ok(self.read_sidecar(&meta_path).await?.map(Into::into))
    }

    async fn delete(&self, namespace: &str, key: &str) -> Result<bool> {
        let meta_path = self.meta_path(namespace, key)?;
        let _guard = self.lock.write().await;

        let Some(meta) = self.read_sidecar(&meta_path).await? else {
            return Ok(false);
        };

        match fs::remove_file(&meta_path).await {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(DepotError::Io(err)),
        }

        self.remove_blob_if_unreferenced(&meta.sha256).await?;
        Ok(true)
    }

    async fn list(&self, namespace: Option<&str>) -> Result<Vec<CacheEntry>> {
        let _guard = self.lock.read().await;
        let sidecars = self.collect_sidecars(namespace).await?;
        let mut entries: Vec<CacheEntry> = sidecars.into_iter().map(|(_, m)| m.into()).collect();
        entries.sort_by(|a, b| {
            a.namespace
                .cmp(&b.namespace)
                .then_with(|| a.key.cmp(&b.key))
        });
        Ok(entries)
    }

    async fn evict_lru(&self, max_bytes: Option<u64>) -> Result<EvictionReport> {
        DiskCacheStore::evict_lru(self, max_bytes).await
    }

    async fn stats(&self) -> Result<CacheStats> {
        let (entries, stored_bytes) = self.storage_usage().await?;
        Ok(CacheStats {
            entries,
            stored_bytes,
            ..CacheStats::default()
        })
    }
}

fn unique_stored_bytes(sidecars: &[(PathBuf, SidecarMetadata)]) -> u64 {
    let mut seen = HashSet::new();
    let mut total = 0u64;
    for (_, meta) in sidecars {
        if seen.insert(meta.sha256.as_str()) {
            total = total.saturating_add(meta.size_bytes);
        }
    }
    total
}

/// Compute lowercase hexadecimal SHA-256 digest of `data`.
pub fn compute_sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_cache_dir(label: &str) -> PathBuf {
        let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "agent-depot-disk-cache-{label}-{}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn put_get_head_delete_and_integrity_check() {
        let dir = temp_cache_dir("roundtrip");
        let store = DiskCacheStore::new(&dir);

        let entry = store
            .put_with_etag(
                "cargo-index",
                "se/rd/serde",
                Some("text/plain"),
                Some("\"etag-1\""),
                b"{\"name\":\"serde\"}\n",
            )
            .await
            .unwrap();
        assert_eq!(entry.etag.as_deref(), Some("\"etag-1\""));
        assert_eq!(entry.size_bytes, 17);

        let head = store.head("cargo-index", "se/rd/serde").await.unwrap();
        assert!(head.is_some());

        let (got_entry, got_data) = store
            .get("cargo-index", "se/rd/serde")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got_data, b"{\"name\":\"serde\"}\n");
        assert_eq!(got_entry.digest, entry.digest);

        // Tamper with blob to verify SHA-256 integrity check rejects corruption on read.
        let blob_path = store.blob_path(&entry.digest);
        std::fs::write(&blob_path, b"corrupted").unwrap();
        let err = store.get("cargo-index", "se/rd/serde").await.unwrap_err();
        assert!(err.to_string().contains("integrity check failed"));

        assert!(store.delete("cargo-index", "se/rd/serde").await.unwrap());
        assert!(
            store
                .head("cargo-index", "se/rd/serde")
                .await
                .unwrap()
                .is_none()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rejects_path_traversal_keys() {
        let dir = temp_cache_dir("traversal");
        let store = DiskCacheStore::new(&dir);

        for bad_key in ["../secret", "a/../../etc/passwd", "/abs/path", "a\\b", ""] {
            assert!(store.get("cargo-index", bad_key).await.is_err());
            assert!(store.put("cargo-index", bad_key, None, b"x").await.is_err());
        }
        assert!(store.get("../ns", "ok").await.is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn evict_lru_respects_none_and_evicts_oldest() {
        let dir = temp_cache_dir("evict");
        let store = DiskCacheStore::new(&dir);

        store.put("ns", "a", None, &[1u8; 100]).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        store.put("ns", "b", None, &[2u8; 100]).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        store.put("ns", "c", None, &[3u8; 100]).await.unwrap();

        // Touch `a` so `b` becomes the least recently accessed.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        store.get("ns", "a").await.unwrap().unwrap();

        // Unlimited (`None`) evicts nothing.
        let noop = store.evict_lru(None).await.unwrap();
        assert_eq!(noop.evicted_entries, 0);
        assert_eq!(noop.remaining_entries, 3);

        // Limit to 200 bytes -> evicts `b`.
        let report = store.evict_lru(Some(200)).await.unwrap();
        assert_eq!(report.evicted_entries, 1);
        assert_eq!(report.freed_bytes, 100);
        assert_eq!(report.remaining_entries, 2);
        assert!(store.head("ns", "b").await.unwrap().is_none());
        assert!(store.head("ns", "a").await.unwrap().is_some());
        assert!(store.head("ns", "c").await.unwrap().is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
