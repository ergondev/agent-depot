//! Bucket-backed stateful artefacts, content-addressed snapshot/restore migration,
//! and mounted parent access planning built on top of [`ObjectStore`].

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::ArtefactConfig;
use crate::domain::ArtefactHydrationMode;
use crate::error::{DepotError, Result};
use crate::s3::ObjectStore;

/// Schema version string for [`ArtefactSnapshotManifest`].
pub const ARTEFACT_SNAPSHOT_SCHEMA_VERSION: &str = "agent-depot.artefact-snapshot.v1";

static TMP_WRITE_COUNTER: AtomicU64 = AtomicU64::new(0);
static SNAPSHOT_ID_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Metadata describing a namespaced artefact object stored in the bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtefactObjectMeta {
    pub namespace: String,
    pub key: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub content_type: String,
    pub updated_at: DateTime<Utc>,
}

/// Request parameters for creating a content-addressed directory snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateSnapshotRequest {
    pub namespace: String,
    pub source_dir: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_bundle_uri: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

/// Single regular file entry recorded inside an [`ArtefactSnapshotManifest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotEntry {
    pub path: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub mode: u32,
}

/// Content-addressed manifest for a directory snapshot stored in the bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtefactSnapshotManifest {
    pub schema_version: String,
    pub snapshot_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<String>,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<String>,
    pub created_at: DateTime<Utc>,
    pub total_files: u64,
    pub total_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_bundle_uri: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub entries: Vec<SnapshotEntry>,
}

/// Summary returned after restoring a snapshot into a target directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreSnapshotReport {
    pub snapshot_id: String,
    pub namespace: String,
    pub target_dir: PathBuf,
    pub files_restored: u64,
    pub bytes_restored: u64,
}

/// Request parameters for resolving a mounted parent artefact access plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveArtefactMountRequest {
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_root: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<String>,
    #[serde(default)]
    pub read_only: bool,
}

/// Resolved mount plan describing how a runtime should access a stateful artefact namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtefactMountPlan {
    pub namespace: String,
    pub mount_path: PathBuf,
    pub read_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<String>,
    pub bucket_prefix: String,
    pub env: BTreeMap<String, String>,
    pub hydration_mode: ArtefactHydrationMode,
}

/// Manager providing namespaced bucket-backed artefacts, deduplicated snapshots,
/// verified restores, and mounted parent access planning.
#[derive(Clone)]
pub struct ArtefactManager {
    store: Arc<dyn ObjectStore>,
    config: ArtefactConfig,
}

impl ArtefactManager {
    /// Construct a new [`ArtefactManager`] backed by `store`.
    pub fn new(store: Arc<dyn ObjectStore>, config: ArtefactConfig) -> Self {
        Self { store, config }
    }

    /// Borrow the underlying [`ArtefactConfig`].
    pub fn config(&self) -> &ArtefactConfig {
        &self.config
    }

    fn prefix(&self) -> &str {
        self.config.prefix.trim().trim_matches('/')
    }

    fn join_prefix(&self, relative: &str) -> String {
        let p = self.prefix();
        if p.is_empty() {
            relative.to_string()
        } else {
            format!("{p}/{relative}")
        }
    }

    fn object_data_key(&self, namespace: &str, key: &str) -> String {
        self.join_prefix(&format!("objects/{namespace}/{key}"))
    }

    fn object_meta_key(&self, namespace: &str, key: &str) -> String {
        self.join_prefix(&format!("meta/{namespace}/{key}.json"))
    }

    fn object_meta_prefix(&self, namespace: &str, prefix_filter: Option<&str>) -> String {
        match prefix_filter.map(str::trim).filter(|s| !s.is_empty()) {
            Some(filter) => self.join_prefix(&format!("meta/{namespace}/{filter}")),
            None => self.join_prefix(&format!("meta/{namespace}/")),
        }
    }

    fn blob_key(&self, sha256: &str) -> String {
        self.join_prefix(&format!("blobs/sha256/{sha256}"))
    }

    fn snapshot_key(&self, namespace: &str, snapshot_id: &str) -> String {
        self.join_prefix(&format!("snapshots/{namespace}/{snapshot_id}.json"))
    }

    fn snapshot_prefix(&self, namespace: &str) -> String {
        self.join_prefix(&format!("snapshots/{namespace}/"))
    }

    /// Upload a namespaced artefact object and its sidecar metadata JSON.
    pub async fn put_object(
        &self,
        namespace: &str,
        key: &str,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> Result<ArtefactObjectMeta> {
        let ns = validate_namespace(namespace)?;
        let clean_key = validate_relative_path(key, "object key")?;
        let size_bytes = bytes.len() as u64;
        if size_bytes > self.config.max_object_bytes {
            return Err(DepotError::Artefact(format!(
                "object '{ns}/{clean_key}' size {size_bytes} exceeds max_object_bytes {}",
                self.config.max_object_bytes
            )));
        }

        let sha256 = sha256_hex(&bytes);
        let ct = if content_type.trim().is_empty() {
            "application/octet-stream".to_string()
        } else {
            content_type.trim().to_string()
        };

        let meta = ArtefactObjectMeta {
            namespace: ns.clone(),
            key: clean_key.clone(),
            sha256,
            size_bytes,
            content_type: ct.clone(),
            updated_at: Utc::now(),
        };

        let data_key = self.object_data_key(&ns, &clean_key);
        self.store.put_object(&data_key, bytes, &ct).await?;

        let meta_key = self.object_meta_key(&ns, &clean_key);
        let meta_bytes = serde_json::to_vec(&meta)?;
        self.store
            .put_object(&meta_key, meta_bytes, "application/json")
            .await?;

        Ok(meta)
    }

    /// Download a namespaced artefact object and verify its SHA-256 against sidecar metadata.
    pub async fn get_object(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<(Vec<u8>, ArtefactObjectMeta)> {
        let ns = validate_namespace(namespace)?;
        let clean_key = validate_relative_path(key, "object key")?;
        let meta = self.head_object(&ns, &clean_key).await?;

        let data_key = self.object_data_key(&ns, &clean_key);
        let obj = self
            .store
            .get_object(&data_key)
            .await?
            .ok_or_else(|| DepotError::NotFound(format!("artefact '{ns}/{clean_key}'")))?;

        let actual_sha256 = sha256_hex(&obj.body);
        if actual_sha256 != meta.sha256 {
            return Err(DepotError::Artefact(format!(
                "SHA-256 mismatch for artefact '{ns}/{clean_key}': expected {}, got {actual_sha256}",
                meta.sha256
            )));
        }

        Ok((obj.body, meta))
    }

    /// Fetch sidecar metadata for a namespaced artefact object without downloading its body.
    pub async fn head_object(&self, namespace: &str, key: &str) -> Result<ArtefactObjectMeta> {
        let ns = validate_namespace(namespace)?;
        let clean_key = validate_relative_path(key, "object key")?;
        let meta_key = self.object_meta_key(&ns, &clean_key);
        let meta_obj = self
            .store
            .get_object(&meta_key)
            .await?
            .ok_or_else(|| DepotError::NotFound(format!("artefact '{ns}/{clean_key}'")))?;
        let meta: ArtefactObjectMeta = serde_json::from_slice(&meta_obj.body)?;
        Ok(meta)
    }

    /// Delete a namespaced artefact object and its sidecar metadata JSON.
    pub async fn delete_object(&self, namespace: &str, key: &str) -> Result<()> {
        let ns = validate_namespace(namespace)?;
        let clean_key = validate_relative_path(key, "object key")?;
        let data_key = self.object_data_key(&ns, &clean_key);
        let meta_key = self.object_meta_key(&ns, &clean_key);
        self.store.delete_object(&data_key).await?;
        self.store.delete_object(&meta_key).await?;
        Ok(())
    }

    /// List artefact objects in `namespace`, optionally filtered by a key prefix.
    pub async fn list_objects(
        &self,
        namespace: &str,
        prefix_filter: Option<&str>,
    ) -> Result<Vec<ArtefactObjectMeta>> {
        let ns = validate_namespace(namespace)?;
        let clean_filter = match prefix_filter.map(str::trim).filter(|s| !s.is_empty()) {
            Some(f) => Some(validate_relative_path(f, "prefix filter")?),
            None => None,
        };
        let list_prefix = self.object_meta_prefix(&ns, clean_filter.as_deref());
        let summaries = self.store.list_objects(&list_prefix).await?;

        let mut items = Vec::new();
        for summary in summaries {
            if !summary.key.ends_with(".json") {
                continue;
            }
            if let Some(obj) = self.store.get_object(&summary.key).await? {
                let meta: ArtefactObjectMeta = serde_json::from_slice(&obj.body)?;
                items.push(meta);
            }
        }
        items.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(items)
    }

    /// Walk `source_dir`, upload content-addressed blobs (deduplicating identical hashes),
    /// and store an [`ArtefactSnapshotManifest`] in the bucket.
    pub async fn create_snapshot(
        &self,
        req: CreateSnapshotRequest,
    ) -> Result<ArtefactSnapshotManifest> {
        let ns = validate_namespace(&req.namespace)?;
        let snapshot_id = match req.snapshot_id.as_deref() {
            Some(raw) if !raw.trim().is_empty() => validate_segment(raw, "snapshot_id")?,
            _ => generate_snapshot_id(),
        };
        if let Some(ref parent) = req.parent_snapshot_id {
            validate_segment(parent, "parent_snapshot_id")?;
        }

        let source_root = std::fs::canonicalize(&req.source_dir).map_err(|e| {
            DepotError::Artefact(format!(
                "failed to resolve source_dir '{}': {e}",
                req.source_dir.display()
            ))
        })?;
        if !source_root.is_dir() {
            return Err(DepotError::Artefact(format!(
                "source_dir '{}' is not a directory",
                source_root.display()
            )));
        }

        let mut discovered = Vec::new();
        walk_dir_safe(&source_root, &source_root, &mut discovered)?;
        discovered.sort_by(|a, b| a.0.cmp(&b.0));

        let mut entries = Vec::with_capacity(discovered.len());
        let mut total_bytes = 0u64;

        for (rel_path, full_path, mode) in discovered {
            let bytes = std::fs::read(&full_path)?;
            let size_bytes = bytes.len() as u64;
            if size_bytes > self.config.max_object_bytes {
                return Err(DepotError::Artefact(format!(
                    "snapshot file '{rel_path}' size {size_bytes} exceeds max_object_bytes {}",
                    self.config.max_object_bytes
                )));
            }
            let sha256 = sha256_hex(&bytes);
            let blob_key = self.blob_key(&sha256);

            // Deduplicate: skip upload if the content-addressed blob is already stored.
            if self.store.head_object(&blob_key).await?.is_none() {
                self.store
                    .put_object(&blob_key, bytes, "application/octet-stream")
                    .await?;
            }

            total_bytes = total_bytes.saturating_add(size_bytes);
            entries.push(SnapshotEntry {
                path: rel_path,
                sha256,
                size_bytes,
                mode,
            });
        }

        let manifest = ArtefactSnapshotManifest {
            schema_version: ARTEFACT_SNAPSHOT_SCHEMA_VERSION.to_string(),
            snapshot_id: snapshot_id.clone(),
            parent_snapshot_id: req.parent_snapshot_id,
            namespace: ns.clone(),
            volume: req.volume,
            created_at: Utc::now(),
            total_files: entries.len() as u64,
            total_bytes,
            git_repo: req.git_repo,
            git_ref: req.git_ref,
            git_bundle_uri: req.git_bundle_uri,
            labels: req.labels,
            entries,
        };

        let manifest_key = self.snapshot_key(&ns, &snapshot_id);
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        self.store
            .put_object(&manifest_key, manifest_bytes, "application/json")
            .await?;

        Ok(manifest)
    }

    /// Retrieve a snapshot manifest by `namespace` and `snapshot_id`.
    pub async fn get_snapshot(
        &self,
        namespace: &str,
        snapshot_id: &str,
    ) -> Result<ArtefactSnapshotManifest> {
        let ns = validate_namespace(namespace)?;
        let sid = validate_segment(snapshot_id, "snapshot_id")?;
        let manifest_key = self.snapshot_key(&ns, &sid);
        let obj = self
            .store
            .get_object(&manifest_key)
            .await?
            .ok_or_else(|| DepotError::NotFound(format!("snapshot '{ns}/{sid}'")))?;
        let manifest: ArtefactSnapshotManifest = serde_json::from_slice(&obj.body)?;
        Ok(manifest)
    }

    /// List all snapshot manifests stored under `namespace`.
    pub async fn list_snapshots(&self, namespace: &str) -> Result<Vec<ArtefactSnapshotManifest>> {
        let ns = validate_namespace(namespace)?;
        let prefix = self.snapshot_prefix(&ns);
        let summaries = self.store.list_objects(&prefix).await?;

        let mut manifests = Vec::new();
        for summary in summaries {
            if !summary.key.ends_with(".json") {
                continue;
            }
            if let Some(obj) = self.store.get_object(&summary.key).await? {
                let manifest: ArtefactSnapshotManifest = serde_json::from_slice(&obj.body)?;
                manifests.push(manifest);
            }
        }
        manifests.sort_by_key(|a| std::cmp::Reverse(a.created_at));
        Ok(manifests)
    }

    /// Restore a snapshot manifest into `target_dir`, verifying every blob's SHA-256
    /// and writing files atomically.
    pub async fn restore_snapshot(
        &self,
        namespace: &str,
        snapshot_id: &str,
        target_dir: &Path,
    ) -> Result<RestoreSnapshotReport> {
        let manifest = self.get_snapshot(namespace, snapshot_id).await?;
        std::fs::create_dir_all(target_dir)?;
        let canonical_target = std::fs::canonicalize(target_dir)?;

        let mut files_restored = 0u64;
        let mut bytes_restored = 0u64;

        for entry in &manifest.entries {
            let clean_rel = validate_relative_path(&entry.path, "snapshot entry path")?;
            let dest = safe_join(&canonical_target, &clean_rel)?;
            let blob_key = self.blob_key(&entry.sha256);

            let blob = self.store.get_object(&blob_key).await?.ok_or_else(|| {
                DepotError::NotFound(format!(
                    "blob '{}' referenced by snapshot '{}/{}' entry '{clean_rel}'",
                    entry.sha256, manifest.namespace, manifest.snapshot_id
                ))
            })?;

            let actual_sha256 = sha256_hex(&blob.body);
            if actual_sha256 != entry.sha256 {
                return Err(DepotError::Artefact(format!(
                    "SHA-256 mismatch restoring '{clean_rel}': expected {}, got {actual_sha256}",
                    entry.sha256
                )));
            }

            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent)?;
            }
            write_file_atomic(&dest, &blob.body, entry.mode)?;

            files_restored += 1;
            bytes_restored = bytes_restored.saturating_add(blob.body.len() as u64);
        }

        Ok(RestoreSnapshotReport {
            snapshot_id: manifest.snapshot_id,
            namespace: manifest.namespace,
            target_dir: target_dir.to_path_buf(),
            files_restored,
            bytes_restored,
        })
    }

    /// Resolve a mounted parent access plan for `req`.
    pub fn resolve_mount(&self, req: ResolveArtefactMountRequest) -> Result<ArtefactMountPlan> {
        let ns = validate_namespace(&req.namespace)?;
        if let Some(ref sid) = req.snapshot_id {
            validate_segment(sid, "snapshot_id")?;
        }

        let mount_root = req
            .mount_root
            .unwrap_or_else(|| self.config.default_mount_root.clone());
        let mount_path = mount_root.join(&ns);
        let bucket_prefix = self.join_prefix(&format!("objects/{ns}"));
        let hydration_mode = if req.snapshot_id.is_some() {
            ArtefactHydrationMode::SnapshotRestore
        } else {
            ArtefactHydrationMode::MountedParent
        };

        let mut env = BTreeMap::new();
        env.insert(
            "AGENT_DEPOT_ARTEFACTS_DIR".to_string(),
            mount_path.display().to_string(),
        );
        env.insert("AGENT_DEPOT_ARTEFACTS_NAMESPACE".to_string(), ns.clone());
        env.insert(
            "AGENT_DEPOT_ARTEFACTS_MOUNT_PATH".to_string(),
            mount_path.display().to_string(),
        );

        Ok(ArtefactMountPlan {
            namespace: ns,
            mount_path,
            read_only: req.read_only,
            snapshot_id: req.snapshot_id,
            bucket_prefix,
            env,
            hydration_mode,
        })
    }
}

/// Validate an artefact namespace (`[a-zA-Z0-9._/-]`, no `..`, no leading/trailing `/`).
pub fn validate_namespace(raw: &str) -> Result<String> {
    validate_relative_path(raw, "namespace")
}

/// Validate a single safe path segment (`[a-zA-Z0-9._-]`, no `/`, not `.` or `..`).
pub fn validate_segment(raw: &str, label: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        return Err(DepotError::Artefact(format!(
            "invalid {label} '{raw}': must not be empty, '.', or '..'"
        )));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(DepotError::Artefact(format!(
            "invalid {label} '{raw}': contains disallowed characters"
        )));
    }
    Ok(trimmed.to_string())
}

/// Validate a relative slash-separated path (`[a-zA-Z0-9._/-]`, no leading/trailing `/`, no `..`).
pub fn validate_relative_path(raw: &str, label: &str) -> Result<String> {
    if raw.is_empty() || raw.starts_with('/') || raw.ends_with('/') {
        return Err(DepotError::Artefact(format!(
            "invalid {label} '{raw}': must not be empty or start/end with '/'"
        )));
    }
    if !raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-'))
    {
        return Err(DepotError::Artefact(format!(
            "invalid {label} '{raw}': contains disallowed characters"
        )));
    }
    for segment in raw.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(DepotError::Artefact(format!(
                "invalid {label} '{raw}': path traversal or empty segment is not allowed"
            )));
        }
    }
    Ok(raw.to_string())
}

fn safe_join(root: &Path, rel: &str) -> Result<PathBuf> {
    let mut path = root.to_path_buf();
    for component in Path::new(rel).components() {
        match component {
            Component::Normal(part) => path.push(part),
            _ => {
                return Err(DepotError::Artefact(format!(
                    "unsafe path component in '{rel}'"
                )));
            }
        }
    }
    Ok(path)
}

fn walk_dir_safe(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf, u32)>) -> Result<()> {
    let entries = std::fs::read_dir(dir)?;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        let file_type = std::fs::symlink_metadata(&path)?.file_type();

        if file_type.is_symlink() {
            let resolved = std::fs::canonicalize(&path).map_err(|e| {
                DepotError::Artefact(format!(
                    "failed to resolve symlink '{}': {e}",
                    path.display()
                ))
            })?;
            if !resolved.starts_with(root) {
                return Err(DepotError::Artefact(format!(
                    "symlink '{}' escapes snapshot root '{}'",
                    path.display(),
                    root.display()
                )));
            }
            let target_meta = std::fs::metadata(&resolved)?;
            if target_meta.is_file() {
                let rel = relative_posix_path(root, &path)?;
                let mode = file_mode(&target_meta);
                out.push((rel, resolved, mode));
            } else if target_meta.is_dir() {
                walk_dir_safe(root, &resolved, out)?;
            }
        } else if file_type.is_dir() {
            walk_dir_safe(root, &path, out)?;
        } else if file_type.is_file() {
            let meta = std::fs::metadata(&path)?;
            let rel = relative_posix_path(root, &path)?;
            let mode = file_mode(&meta);
            out.push((rel, path, mode));
        }
    }
    Ok(())
}

fn relative_posix_path(root: &Path, path: &Path) -> Result<String> {
    let rel = path.strip_prefix(root).map_err(|_| {
        DepotError::Artefact(format!(
            "path '{}' is outside snapshot root '{}'",
            path.display(),
            root.display()
        ))
    })?;
    let mut parts = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(s) => {
                let part = s.to_str().ok_or_else(|| {
                    DepotError::Artefact(format!("non-UTF-8 path '{}'", rel.display()))
                })?;
                parts.push(part);
            }
            _ => {
                return Err(DepotError::Artefact(format!(
                    "unexpected path component in '{}'",
                    rel.display()
                )));
            }
        }
    }
    let joined = parts.join("/");
    validate_relative_path(&joined, "snapshot entry path")
}

#[cfg(unix)]
fn file_mode(meta: &std::fs::Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o777
}

#[cfg(not(unix))]
fn file_mode(_meta: &std::fs::Metadata) -> u32 {
    0o644
}

fn write_file_atomic(dest: &Path, contents: &[u8], mode: u32) -> Result<()> {
    let parent = dest
        .parent()
        .ok_or_else(|| DepotError::Artefact("destination path has no parent".to_string()))?;
    let seq = TMP_WRITE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".agent-depot-tmp-{}-{seq}", std::process::id());
    let tmp_path = parent.join(tmp_name);

    std::fs::write(&tmp_path, contents)?;
    #[cfg(unix)]
    if mode & 0o111 != 0 {
        use std::os::unix::fs::PermissionsExt;
        let perms = std::fs::Permissions::from_mode(mode & 0o777);
        std::fs::set_permissions(&tmp_path, perms)?;
    }
    #[cfg(not(unix))]
    let _ = mode;

    std::fs::rename(&tmp_path, dest)?;
    Ok(())
}

fn generate_snapshot_id() -> String {
    let ts = Utc::now().format("%Y%m%dT%H%M%SZ");
    let seq = SNAPSHOT_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("snap-{ts}-{seq}")
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::LocalFsObjectStore;

    fn temp_dir(label: &str) -> PathBuf {
        let seq = TMP_WRITE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "agent-depot-artefacts-test-{label}-{}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn make_manager(root: &Path) -> ArtefactManager {
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFsObjectStore::new(root.join("store"), ""));
        ArtefactManager::new(store, ArtefactConfig::default())
    }

    #[test]
    fn validates_namespaces_and_paths() {
        assert!(validate_namespace("team/project-a").is_ok());
        assert!(validate_namespace("ns_1.2").is_ok());
        assert!(validate_namespace("").is_err());
        assert!(validate_namespace("/leading").is_err());
        assert!(validate_namespace("trailing/").is_err());
        assert!(validate_namespace("a/../b").is_err());
        assert!(validate_namespace("a/./b").is_err());
        assert!(validate_namespace("a//b").is_err());
        assert!(validate_namespace("bad space").is_err());
        assert!(validate_namespace("bad\\slash").is_err());
    }

    #[tokio::test]
    async fn put_get_head_list_delete_and_sha256_verification() {
        let root = temp_dir("crud");
        let mgr = make_manager(&root);

        let meta = mgr
            .put_object(
                "org/app",
                "reports/summary.txt",
                b"hello artefacts".to_vec(),
                "text/plain",
            )
            .await
            .unwrap();
        assert_eq!(meta.namespace, "org/app");
        assert_eq!(meta.key, "reports/summary.txt");
        assert_eq!(meta.size_bytes, 15);
        assert_eq!(meta.sha256, sha256_hex(b"hello artefacts"));

        let head = mgr
            .head_object("org/app", "reports/summary.txt")
            .await
            .unwrap();
        assert_eq!(head.sha256, meta.sha256);

        let (bytes, fetched_meta) = mgr
            .get_object("org/app", "reports/summary.txt")
            .await
            .unwrap();
        assert_eq!(bytes, b"hello artefacts");
        assert_eq!(fetched_meta.sha256, meta.sha256);

        let list = mgr.list_objects("org/app", Some("reports")).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].key, "reports/summary.txt");

        // Tamper with stored object body and verify integrity check fails.
        let tampered_path = root.join("store/artefacts/objects/org/app/reports/summary.txt");
        std::fs::write(&tampered_path, b"corrupted bytes").unwrap();
        let err = mgr
            .get_object("org/app", "reports/summary.txt")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("SHA-256 mismatch"));

        mgr.delete_object("org/app", "reports/summary.txt")
            .await
            .unwrap();
        assert!(
            mgr.head_object("org/app", "reports/summary.txt")
                .await
                .is_err()
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn snapshot_deduplicates_blobs_and_restores_with_exec_bit() {
        let root = temp_dir("snapshot");
        let source = root.join("source");
        let target = root.join("target");
        std::fs::create_dir_all(source.join("bin")).unwrap();

        std::fs::write(source.join("a.txt"), b"duplicate payload").unwrap();
        std::fs::write(source.join("b.txt"), b"duplicate payload").unwrap();
        let script_path = source.join("bin/run.sh");
        std::fs::write(&script_path, b"#!/bin/sh\necho ok\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let mgr = make_manager(&root);
        let manifest = mgr
            .create_snapshot(CreateSnapshotRequest {
                namespace: "org/app".to_string(),
                source_dir: source.clone(),
                snapshot_id: Some("snap-v1".to_string()),
                parent_snapshot_id: None,
                volume: Some("vol-1".to_string()),
                git_repo: Some("https://github.com/example/app".to_string()),
                git_ref: Some("main".to_string()),
                git_bundle_uri: None,
                labels: BTreeMap::from([("env".to_string(), "test".to_string())]),
            })
            .await
            .unwrap();

        assert_eq!(manifest.schema_version, ARTEFACT_SNAPSHOT_SCHEMA_VERSION);
        assert_eq!(manifest.total_files, 3);
        assert_eq!(manifest.entries[0].sha256, manifest.entries[1].sha256);

        let blobs_dir = root.join("store/artefacts/blobs/sha256");
        let blob_count = std::fs::read_dir(&blobs_dir).unwrap().count();
        assert_eq!(blob_count, 2, "identical file contents must deduplicate");

        let listed = mgr.list_snapshots("org/app").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].snapshot_id, "snap-v1");

        let report = mgr
            .restore_snapshot("org/app", "snap-v1", &target)
            .await
            .unwrap();
        assert_eq!(report.files_restored, 3);
        assert_eq!(
            std::fs::read(target.join("a.txt")).unwrap(),
            b"duplicate payload"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(target.join("bin/run.sh"))
                .unwrap()
                .permissions()
                .mode();
            assert_ne!(mode & 0o111, 0, "executable bit must be restored");
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn snapshot_rejects_symlink_escaping_root() {
        let root = temp_dir("symlink");
        let source = root.join("source");
        let outside = root.join("outside.txt");
        std::fs::create_dir_all(&source).unwrap();
        std::fs::write(&outside, b"secret").unwrap();
        std::os::unix::fs::symlink(&outside, source.join("escape.txt")).unwrap();

        let mgr = make_manager(&root);
        let err = mgr
            .create_snapshot(CreateSnapshotRequest {
                namespace: "org/app".to_string(),
                source_dir: source,
                snapshot_id: Some("snap-bad".to_string()),
                parent_snapshot_id: None,
                volume: None,
                git_repo: None,
                git_ref: None,
                git_bundle_uri: None,
                labels: BTreeMap::new(),
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("escapes snapshot root"));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn resolves_mounted_parent_and_snapshot_restore_plans() {
        let root = temp_dir("mount");
        let mgr = make_manager(&root);

        let parent_plan = mgr
            .resolve_mount(ResolveArtefactMountRequest {
                namespace: "org/app".to_string(),
                mount_root: None,
                snapshot_id: None,
                read_only: true,
            })
            .unwrap();
        assert_eq!(parent_plan.mount_path, PathBuf::from("/artefacts/org/app"));
        assert!(parent_plan.read_only);
        assert_eq!(
            parent_plan.hydration_mode,
            ArtefactHydrationMode::MountedParent
        );
        assert_eq!(
            parent_plan.env.get("AGENT_DEPOT_ARTEFACTS_DIR"),
            Some(&"/artefacts/org/app".to_string())
        );
        assert_eq!(
            parent_plan.env.get("AGENT_DEPOT_ARTEFACTS_NAMESPACE"),
            Some(&"org/app".to_string())
        );
        assert_eq!(
            parent_plan.env.get("AGENT_DEPOT_ARTEFACTS_MOUNT_PATH"),
            Some(&"/artefacts/org/app".to_string())
        );

        let snap_plan = mgr
            .resolve_mount(ResolveArtefactMountRequest {
                namespace: "org/app".to_string(),
                mount_root: Some(PathBuf::from("/mnt/shared")),
                snapshot_id: Some("snap-v1".to_string()),
                read_only: false,
            })
            .unwrap();
        assert_eq!(snap_plan.mount_path, PathBuf::from("/mnt/shared/org/app"));
        assert_eq!(
            snap_plan.hydration_mode,
            ArtefactHydrationMode::SnapshotRestore
        );

        let _ = std::fs::remove_dir_all(&root);
    }
}
