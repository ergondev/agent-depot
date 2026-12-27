//! External partitions and drives + embedded FileDeck integration (`external-mounts-v1`).
//!
//! Provides a validated registry of external mount specifications (host bind mounts,
//! embedded FileDeck hubs/agents, SSHFS/SFTP, and network sources), strict path
//! confinement helpers, `project-access-v1` read/write plan gating, a `FileDeckClient`
//! matching FileDeck's REST API, and local `HostBind` directory listing/stat helpers.

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::{DepotError, Result};
use crate::project_access::{
    ProjectAccessCaller, ProjectAccessDecision, ProjectAccessKind, ProjectAccessOperation,
    ProjectResourceMeta, ProjectResourceScope, ProjectResourceSensitivity, evaluate_project_access,
};
use crate::scratch::{normalize_mount_path, paths_overlap};

/// Canonical schema version for the `external-mounts-v1` contract.
pub const EXTERNAL_MOUNTS_SCHEMA_VERSION: &str = "agent-depot.external-mounts.v1";

/// Maximum allowed length for an external `mount_id`.
pub const MAX_MOUNT_ID_LEN: usize = 64;

/// Canonical container mount root prefix for all external partitions and drives.
pub const EXTERNAL_MOUNT_ROOT: &str = "/external";

/// Protected container mount roots that external mounts must never overlap.
pub const EXTERNAL_PROTECTED_MOUNTS: &[&str] = &[
    "/workspace",
    "/scratch",
    "/cache",
    "/artefacts",
    "/opt",
    "/proc",
    "/sys",
    "/dev",
    "/etc",
    "/run",
];

/// Backing driver for an external partition or drive mount.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalMountDriver {
    /// Accessed via an embedded FileDeck hub or `filedeckd` agent REST API.
    FiledeckEmbedded,
    /// Host directory or partition bind-mounted directly into the container.
    HostBind,
    /// Remote filesystem mounted over SSHFS / SFTP.
    SshfsSftp,
    /// Other network-backed mount (SMB, NFS, WebDAV, etc.).
    NetworkSource,
}

/// Access mode for an external mount.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalMountAccessMode {
    /// Mount exposed read-only.
    ReadOnly,
    /// Mount exposed read-write (requires `Edit` grant under `project-access-v1`).
    ReadWrite,
}

fn default_scope() -> ProjectResourceScope {
    ProjectResourceScope::SharedOrg
}

/// Declarative specification for an external partition or drive mount (`external-mounts-v1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalMountSpec {
    /// Unique identifier (`1..=64` ASCII chars matching `[a-z0-9][a-z0-9._-]*`).
    pub mount_id: String,
    /// Human-readable display name.
    pub display_name: String,
    /// Backing driver used to access this mount.
    pub driver: ExternalMountDriver,
    /// Node/host identifier in FileDeck or local cluster.
    pub node: String,
    /// Absolute path on the external drive or partition.
    pub source_path: String,
    /// Target path inside agent containers (must be `/external/{mount_id}` or beneath it).
    pub container_mount_path: String,
    /// Read-only or read-write access mode.
    pub access_mode: ExternalMountAccessMode,
    /// Optional per-mount FileDeck hub or agent URL override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filedeck_url: Option<String>,
    /// Optional owning project identifier for `project-access-v1` evaluation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_project_id: Option<String>,
    /// Ownership scope evaluated by `project-access-v1`.
    #[serde(default = "default_scope")]
    pub scope: ProjectResourceScope,
    /// Explicitly require approval even for matching project owners.
    #[serde(default)]
    pub require_approval: bool,
    /// Descriptive tags (e.g. `["media", "plex", "downloads"]`).
    #[serde(default)]
    pub tags: Vec<String>,
}

/// Resolved container mount plan produced by [`ExternalMountRegistry::plan_for_caller`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalMountPlan {
    /// Schema version (`agent-depot.external-mounts.v1`).
    pub schema_version: String,
    /// Registered mount identifier.
    pub mount_id: String,
    /// Container mount path (`/external/{mount_id}...`).
    pub container_mount_path: String,
    /// Absolute host/external source path.
    pub source_path: String,
    /// Backing driver.
    pub driver: ExternalMountDriver,
    /// Hosting node identifier.
    pub node: String,
    /// Whether the container mount should be attached read-only.
    pub read_only: bool,
    /// Environment variables to inject into the container.
    pub env: BTreeMap<String, String>,
    /// Deterministic `project-access-v1` access decision for the caller.
    pub access_decision: ProjectAccessDecision,
}

/// Validate a `mount_id`: 1..=64 ASCII chars matching `[a-z0-9][a-z0-9._-]*`.
pub fn validate_mount_id(mount_id: &str) -> Result<()> {
    if mount_id.is_empty() || mount_id.len() > MAX_MOUNT_ID_LEN {
        return Err(DepotError::Config(format!(
            "invalid mount_id '{mount_id}': length must be between 1 and {MAX_MOUNT_ID_LEN}"
        )));
    }
    let bytes = mount_id.as_bytes();
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        return Err(DepotError::Config(format!(
            "invalid mount_id '{mount_id}': must start with [a-z0-9]"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(DepotError::Config(format!(
            "invalid mount_id '{mount_id}': only [a-z0-9._-] are allowed"
        )));
    }
    Ok(())
}

/// Validate an absolute path containing no NUL bytes and no `..` traversal segments.
pub fn validate_absolute_no_traversal(path: &str, label: &str) -> Result<String> {
    if path.is_empty() {
        return Err(DepotError::Config(format!("{label} must not be empty")));
    }
    if path.contains('\0') {
        return Err(DepotError::Config(format!(
            "invalid {label}: must not contain NUL bytes"
        )));
    }
    if !path.starts_with('/') {
        return Err(DepotError::Config(format!(
            "invalid {label} '{path}': must be an absolute path starting with '/'"
        )));
    }
    for segment in path.split('/') {
        if segment == ".." {
            return Err(DepotError::Config(format!(
                "invalid {label} '{path}': must not contain '..' traversal segments"
            )));
        }
    }
    normalize_mount_path(path)
}

/// Validate an [`ExternalMountSpec`] against naming, path confinement, and overlap rules.
pub fn validate_external_mount_spec(spec: &ExternalMountSpec) -> Result<()> {
    validate_mount_id(&spec.mount_id)?;

    if spec.display_name.trim().is_empty() {
        return Err(DepotError::Config(format!(
            "external mount '{}' display_name must not be empty",
            spec.mount_id
        )));
    }
    if spec.node.trim().is_empty() {
        return Err(DepotError::Config(format!(
            "external mount '{}' node must not be empty",
            spec.mount_id
        )));
    }

    let _source = validate_absolute_no_traversal(&spec.source_path, "source_path")?;
    let container =
        validate_absolute_no_traversal(&spec.container_mount_path, "container_mount_path")?;

    let expected_root = format!("{EXTERNAL_MOUNT_ROOT}/{}", spec.mount_id);
    let expected_prefix = format!("{expected_root}/");
    if container != expected_root && !container.starts_with(&expected_prefix) {
        return Err(DepotError::Config(format!(
            "invalid container_mount_path '{}' for mount '{}': must equal '{expected_root}' or start with '{expected_prefix}'",
            spec.container_mount_path, spec.mount_id
        )));
    }

    for protected in EXTERNAL_PROTECTED_MOUNTS {
        if paths_overlap(&container, protected) {
            return Err(DepotError::Config(format!(
                "container_mount_path '{}' for mount '{}' overlaps protected mount '{protected}'",
                spec.container_mount_path, spec.mount_id
            )));
        }
    }

    if let Some(ref url) = spec.filedeck_url {
        let trimmed = url.trim();
        if !trimmed.is_empty()
            && !trimmed.starts_with("http://")
            && !trimmed.starts_with("https://")
        {
            return Err(DepotError::Config(format!(
                "invalid filedeck_url '{url}' for mount '{}': must use http:// or https:// scheme",
                spec.mount_id
            )));
        }
    }

    Ok(())
}

/// Strictly confine a requested subpath under an absolute `root` path.
///
/// Rejects NUL bytes, `..` traversal segments, and any path escaping `root`.
/// Accepts empty string or `"."` (returns normalized `root`), relative paths
/// (joined onto `root`), or absolute paths that lie within `root`.
pub fn resolve_confined_subpath(root: &str, subpath: &str) -> Result<String> {
    let norm_root = validate_absolute_no_traversal(root, "root")?;

    if subpath.contains('\0') {
        return Err(DepotError::Config(
            "subpath must not contain NUL bytes".to_string(),
        ));
    }

    let trimmed = subpath.trim();
    if trimmed.is_empty() || trimmed == "." {
        return Ok(norm_root);
    }

    let candidate_raw = if trimmed.starts_with('/') {
        trimmed.to_string()
    } else if norm_root == "/" {
        format!("/{trimmed}")
    } else {
        format!("{norm_root}/{trimmed}")
    };

    // Reject explicit `..` segments before normalization.
    for segment in candidate_raw.split('/') {
        if segment == ".." {
            return Err(DepotError::Config(format!(
                "path traversal rejected: subpath '{subpath}' contains '..'"
            )));
        }
    }

    let mut clean_parts: Vec<&str> = Vec::new();
    for component in Path::new(&candidate_raw).components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(part) => {
                let s = part
                    .to_str()
                    .ok_or_else(|| DepotError::Config("non-UTF-8 path segment".to_string()))?;
                clean_parts.push(s);
            }
            Component::ParentDir | Component::Prefix(_) => {
                return Err(DepotError::Config(format!(
                    "path traversal rejected: subpath '{subpath}' escapes root '{norm_root}'"
                )));
            }
        }
    }

    let resolved = if clean_parts.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", clean_parts.join("/"))
    };

    if norm_root == "/" {
        return Ok(resolved);
    }
    if resolved == norm_root
        || resolved
            .strip_prefix(&norm_root)
            .is_some_and(|rest| rest.starts_with('/'))
    {
        Ok(resolved)
    } else {
        Err(DepotError::Config(format!(
            "path traversal rejected: resolved path '{resolved}' escapes root '{norm_root}'"
        )))
    }
}

/// Thread-safe registry of external mount specifications with optional JSON persistence.
#[derive(Clone, Default)]
pub struct ExternalMountRegistry {
    inner: Arc<RwLock<BTreeMap<String, ExternalMountSpec>>>,
    persistence_path: Option<PathBuf>,
}

impl ExternalMountRegistry {
    /// Create a new empty in-memory registry.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(BTreeMap::new())),
            persistence_path: None,
        }
    }

    /// Create a registry backed by a JSON file at `path`.
    ///
    /// If the file exists, existing mount specs are loaded and validated.
    pub fn with_persistence(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let mut map = BTreeMap::new();
        if path.exists() {
            let raw = std::fs::read_to_string(&path)?;
            if !raw.trim().is_empty() {
                let specs: Vec<ExternalMountSpec> = serde_json::from_str(&raw).map_err(|err| {
                    DepotError::Config(format!(
                        "failed to parse external mounts registry '{}': {err}",
                        path.display()
                    ))
                })?;
                for spec in specs {
                    validate_external_mount_spec(&spec)?;
                    map.insert(spec.mount_id.clone(), spec);
                }
            }
        }
        Ok(Self {
            inner: Arc::new(RwLock::new(map)),
            persistence_path: Some(path),
        })
    }

    /// Validate and register (or replace) an [`ExternalMountSpec`].
    pub fn register(&self, mut spec: ExternalMountSpec) -> Result<ExternalMountSpec> {
        spec.source_path = validate_absolute_no_traversal(&spec.source_path, "source_path")?;
        spec.container_mount_path =
            validate_absolute_no_traversal(&spec.container_mount_path, "container_mount_path")?;
        validate_external_mount_spec(&spec)?;

        let snapshot = {
            let mut guard = self
                .inner
                .write()
                .map_err(|_| DepotError::Internal("external mount registry poisoned".into()))?;
            guard.insert(spec.mount_id.clone(), spec.clone());
            guard.values().cloned().collect::<Vec<_>>()
        };

        self.persist(&snapshot)?;
        Ok(spec)
    }

    /// Remove an external mount specification by `mount_id`.
    pub fn unregister(&self, mount_id: &str) -> Result<ExternalMountSpec> {
        let (removed, snapshot) = {
            let mut guard = self
                .inner
                .write()
                .map_err(|_| DepotError::Internal("external mount registry poisoned".into()))?;
            let removed = guard.remove(mount_id).ok_or_else(|| {
                DepotError::NotFound(format!("external mount '{mount_id}' not found"))
            })?;
            (removed, guard.values().cloned().collect::<Vec<_>>())
        };

        self.persist(&snapshot)?;
        Ok(removed)
    }

    /// Look up an external mount specification by `mount_id`.
    pub fn get(&self, mount_id: &str) -> Option<ExternalMountSpec> {
        self.inner.read().ok()?.get(mount_id).cloned()
    }

    /// List all registered external mount specifications sorted by `mount_id`.
    pub fn list(&self) -> Vec<ExternalMountSpec> {
        self.inner
            .read()
            .map(|guard| guard.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Build a container [`ExternalMountPlan`] for `mount_id` and evaluate `project-access-v1`.
    ///
    /// When `requested_operation` is `None`, read-only mounts request
    /// [`ProjectAccessOperation::Read`] and read-write mounts request
    /// [`ProjectAccessOperation::Edit`].
    pub fn plan_for_caller(
        &self,
        mount_id: &str,
        caller: &ProjectAccessCaller,
        requested_operation: Option<ProjectAccessOperation>,
    ) -> Result<ExternalMountPlan> {
        let spec = self.get(mount_id).ok_or_else(|| {
            DepotError::NotFound(format!("external mount '{mount_id}' not found"))
        })?;

        let operation = requested_operation.unwrap_or(match spec.access_mode {
            ExternalMountAccessMode::ReadOnly => ProjectAccessOperation::Read,
            ExternalMountAccessMode::ReadWrite => ProjectAccessOperation::Edit,
        });

        let resource = ProjectResourceMeta {
            kind: ProjectAccessKind::Bucket,
            namespace: format!("external/{}", spec.mount_id),
            owner_project_id: spec.owner_project_id.clone(),
            scope: spec.scope,
            sensitivity: ProjectResourceSensitivity::Standard,
            require_approval: spec.require_approval,
            labels: {
                let mut labels = BTreeMap::new();
                labels.insert("mount_id".to_string(), spec.mount_id.clone());
                labels.insert("node".to_string(), spec.node.clone());
                labels.insert("source_path".to_string(), spec.source_path.clone());
                labels
            },
        };

        let access_decision = evaluate_project_access(caller, &resource, operation);
        let read_only = spec.access_mode == ExternalMountAccessMode::ReadOnly;

        let mut env = BTreeMap::new();
        let mounts_summary = serde_json::to_string(&vec![json!({
            "mount_id": spec.mount_id,
            "container_mount_path": spec.container_mount_path,
            "source_path": spec.source_path,
            "driver": spec.driver,
            "node": spec.node,
            "read_only": read_only,
        })])
        .unwrap_or_else(|_| "[]".to_string());
        env.insert("AGENT_DEPOT_EXTERNAL_MOUNTS".to_string(), mounts_summary);

        if let Some(ref url) = spec.filedeck_url
            && !url.trim().is_empty()
        {
            env.insert("FILEDECK_URL".to_string(), url.trim().to_string());
        }

        Ok(ExternalMountPlan {
            schema_version: EXTERNAL_MOUNTS_SCHEMA_VERSION.to_string(),
            mount_id: spec.mount_id,
            container_mount_path: spec.container_mount_path,
            source_path: spec.source_path,
            driver: spec.driver,
            node: spec.node,
            read_only,
            env,
            access_decision,
        })
    }

    fn persist(&self, snapshot: &[ExternalMountSpec]) -> Result<()> {
        let Some(ref path) = self.persistence_path else {
            return Ok(());
        };
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let encoded = serde_json::to_vec_pretty(snapshot)?;
        let tmp_path = path.with_extension("json.tmp");
        std::fs::write(&tmp_path, encoded)?;
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    }
}

/// REST client for an embedded FileDeck hub or `filedeckd` agent.
#[derive(Debug, Clone)]
pub struct FileDeckClient {
    base_url: String,
    bearer_token: Option<String>,
    http: reqwest::Client,
}

impl FileDeckClient {
    /// Create a new [`FileDeckClient`] pointing at `base_url` with an optional bearer token.
    pub fn new(base_url: impl Into<String>, bearer_token: Option<String>) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        let bearer_token = bearer_token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
        Self {
            base_url,
            bearer_token,
            http: reqwest::Client::new(),
        }
    }

    /// Construct a [`FileDeckClient`] from standard environment variables if configured.
    ///
    /// Reads `AGENT_DEPOT_FILEDECK_URL` or `FILEDECK_URL`, and optionally
    /// `FILEDECK_TOKEN` or `FILEDECK_TOKEN_FILE`.
    pub fn from_env() -> Option<Self> {
        let url = std::env::var("AGENT_DEPOT_FILEDECK_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                std::env::var("FILEDECK_URL")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })?;

        let token = std::env::var("FILEDECK_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                std::env::var("FILEDECK_TOKEN_FILE")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .and_then(|p| std::fs::read_to_string(p).ok())
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            });

        Some(Self::new(url, token))
    }

    /// Return the normalized base URL of this client.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn node_prefix(&self, node: &str) -> String {
        let trimmed = node.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("local") {
            self.base_url.clone()
        } else {
            format!("{}/api/nodes/{trimmed}", self.base_url)
        }
    }

    async fn get_json(&self, url: String, query: Option<&[(&str, &str)]>) -> Result<Value> {
        let mut req = self.http.get(&url);
        if let Some(params) = query {
            req = req.query(params);
        }
        if let Some(ref token) = self.bearer_token {
            req = req.bearer_auth(token);
        }
        let resp = req
            .send()
            .await
            .map_err(|err| DepotError::Internal(format!("filedeck request failed: {err}")))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::Internal(format!(
                "filedeck returned HTTP {status} for {url}: {body}"
            )));
        }
        resp.json::<Value>().await.map_err(|err| {
            DepotError::Internal(format!("failed to decode filedeck JSON response: {err}"))
        })
    }

    /// List mounts reported by a FileDeck hub or node (`GET /api/mounts` or `/api/nodes/{node}/api/mounts`).
    pub async fn list_mounts(&self, node: &str) -> Result<Value> {
        let url = format!("{}/api/mounts", self.node_prefix(node));
        self.get_json(url, None).await
    }

    /// List directory entries on a FileDeck node (`GET /api/list?path=...` or `/api/nodes/{node}/api/list?path=...`).
    pub async fn list_dir(&self, node: &str, path: &str) -> Result<Value> {
        let url = format!("{}/api/list", self.node_prefix(node));
        self.get_json(url, Some(&[("path", path)])).await
    }

    /// Fetch metadata for a path on a FileDeck node (`GET /api/stat?path=...` or `/api/nodes/{node}/api/stat?path=...`).
    pub async fn stat_path(&self, node: &str, path: &str) -> Result<Value> {
        let url = format!("{}/api/stat", self.node_prefix(node));
        self.get_json(url, Some(&[("path", path)])).await
    }
}

/// Resolve and canonically confine `subpath` inside an existing local `HostBind` `source_path`.
async fn canonical_host_bind_path(source_path: &str, subpath: &str) -> Result<PathBuf> {
    let confined = resolve_confined_subpath(source_path, subpath)?;
    let canon_root = tokio::fs::canonicalize(source_path).await.map_err(|err| {
        DepotError::NotFound(format!(
            "host_bind source_path '{source_path}' is unavailable: {err}"
        ))
    })?;
    let canon_target = tokio::fs::canonicalize(&confined)
        .await
        .map_err(|err| DepotError::NotFound(format!("path '{confined}' is unavailable: {err}")))?;
    if !canon_target.starts_with(&canon_root) {
        return Err(DepotError::Config(format!(
            "path traversal rejected: canonical path '{}' escapes source_path '{}'",
            canon_target.display(),
            canon_root.display()
        )));
    }
    Ok(canon_target)
}

/// List a local `HostBind` directory with canonical confinement under `source_path`.
pub async fn host_bind_list_dir(source_path: &str, subpath: &str) -> Result<Value> {
    let target = canonical_host_bind_path(source_path, subpath).await?;
    let mut read_dir = tokio::fs::read_dir(&target).await?;
    let mut entries = Vec::new();
    while let Some(entry) = read_dir.next_entry().await? {
        let meta = entry.metadata().await?;
        let name = entry.file_name().to_string_lossy().to_string();
        entries.push(json!({
            "name": name,
            "is_dir": meta.is_dir(),
            "is_file": meta.is_file(),
            "is_symlink": meta.file_type().is_symlink(),
            "size": meta.len(),
        }));
    }
    entries.sort_by(|a, b| {
        a["name"]
            .as_str()
            .unwrap_or("")
            .cmp(b["name"].as_str().unwrap_or(""))
    });
    Ok(json!({
        "path": target.to_string_lossy(),
        "entries": entries,
    }))
}

/// Stat a local `HostBind` path with canonical confinement under `source_path`.
pub async fn host_bind_stat_path(source_path: &str, subpath: &str) -> Result<Value> {
    let target = canonical_host_bind_path(source_path, subpath).await?;
    let meta = tokio::fs::metadata(&target).await?;
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "/".to_string());
    Ok(json!({
        "path": target.to_string_lossy(),
        "name": name,
        "is_dir": meta.is_dir(),
        "is_file": meta.is_file(),
        "size": meta.len(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "agent-depot-ext-mounts-{label}-{}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn sample_spec(mount_id: &str, access_mode: ExternalMountAccessMode) -> ExternalMountSpec {
        ExternalMountSpec {
            mount_id: mount_id.to_string(),
            display_name: format!("Mount {mount_id}"),
            driver: ExternalMountDriver::FiledeckEmbedded,
            node: "node-a".to_string(),
            source_path: "/mnt/media/plex".to_string(),
            container_mount_path: format!("/external/{mount_id}"),
            access_mode,
            filedeck_url: Some("http://127.0.0.1:9000".to_string()),
            owner_project_id: Some("alpha".to_string()),
            scope: ProjectResourceScope::ProjectOwned,
            require_approval: false,
            tags: vec!["media".to_string(), "plex".to_string()],
        }
    }

    #[test]
    fn mount_id_and_spec_validation_enforces_rules() {
        let valid = sample_spec("media-plex_1.0", ExternalMountAccessMode::ReadOnly);
        assert!(validate_external_mount_spec(&valid).is_ok());

        let mut nested = valid.clone();
        nested.container_mount_path = "/external/media-plex_1.0/movies".to_string();
        assert!(validate_external_mount_spec(&nested).is_ok());

        // Bad mount_id
        for bad_id in ["", "Upper", "-dash", "a/b", "a b"] {
            let mut s = valid.clone();
            s.mount_id = bad_id.to_string();
            s.container_mount_path = format!("/external/{bad_id}");
            assert!(
                validate_external_mount_spec(&s).is_err(),
                "expected error for mount_id '{bad_id}'"
            );
        }

        // Wrong container mount root or protected overlap
        for bad_path in [
            "/workspace/ext",
            "/scratch/ext",
            "/cache/ext",
            "/artefacts/ext",
            "/opt/ext",
            "/etc/ext",
            "/external/other-id",
            "/external/media-plex_1.0/../other",
        ] {
            let mut s = valid.clone();
            s.container_mount_path = bad_path.to_string();
            assert!(
                validate_external_mount_spec(&s).is_err(),
                "expected error for container_mount_path '{bad_path}'"
            );
        }

        // Relative or traversing source_path
        let mut rel = valid.clone();
        rel.source_path = "mnt/media".to_string();
        assert!(validate_external_mount_spec(&rel).is_err());

        let mut trav = valid.clone();
        trav.source_path = "/mnt/media/../secret".to_string();
        assert!(validate_external_mount_spec(&trav).is_err());
    }

    #[test]
    fn resolve_confined_subpath_blocks_traversal_and_escape() {
        assert_eq!(
            resolve_confined_subpath("/mnt/media", "").unwrap(),
            "/mnt/media"
        );
        assert_eq!(
            resolve_confined_subpath("/mnt/media", ".").unwrap(),
            "/mnt/media"
        );
        assert_eq!(
            resolve_confined_subpath("/mnt/media", "movies/2026").unwrap(),
            "/mnt/media/movies/2026"
        );
        assert_eq!(
            resolve_confined_subpath("/mnt/media", "/mnt/media/shows").unwrap(),
            "/mnt/media/shows"
        );

        assert!(resolve_confined_subpath("/mnt/media", "../etc/passwd").is_err());
        assert!(resolve_confined_subpath("/mnt/media", "movies/../../etc").is_err());
        assert!(resolve_confined_subpath("/mnt/media", "/mnt/media-other/secret").is_err());
        assert!(resolve_confined_subpath("/mnt/media", "/etc/passwd").is_err());
        assert!(resolve_confined_subpath("/mnt/media", "foo\0bar").is_err());
    }

    #[test]
    fn registry_persists_and_evaluates_project_access_plans() {
        let dir = temp_dir("registry");
        let persist_path = dir.join("mounts.json");
        let reg = ExternalMountRegistry::with_persistence(&persist_path).unwrap();

        let ro_spec = sample_spec("media-ro", ExternalMountAccessMode::ReadOnly);
        let rw_spec = sample_spec("media-rw", ExternalMountAccessMode::ReadWrite);
        reg.register(ro_spec).unwrap();
        reg.register(rw_spec).unwrap();
        assert_eq!(reg.list().len(), 2);

        // Reload from disk.
        let reloaded = ExternalMountRegistry::with_persistence(&persist_path).unwrap();
        assert_eq!(reloaded.list().len(), 2);

        let owner = ProjectAccessCaller {
            principal_id: "agent-alpha".to_string(),
            project_id: Some("alpha".to_string()),
            verified: true,
        };
        let other = ProjectAccessCaller {
            principal_id: "agent-beta".to_string(),
            project_id: Some("beta".to_string()),
            verified: true,
        };
        let unverified = ProjectAccessCaller {
            principal_id: "anon".to_string(),
            project_id: Some("alpha".to_string()),
            verified: false,
        };

        let ro_plan = reloaded.plan_for_caller("media-ro", &owner, None).unwrap();
        assert_eq!(ro_plan.schema_version, EXTERNAL_MOUNTS_SCHEMA_VERSION);
        assert!(ro_plan.read_only);
        assert!(ro_plan.access_decision.is_auto_granted());
        assert!(ro_plan.env.contains_key("AGENT_DEPOT_EXTERNAL_MOUNTS"));
        assert_eq!(
            ro_plan.env.get("FILEDECK_URL").map(String::as_str),
            Some("http://127.0.0.1:9000")
        );

        let rw_plan = reloaded.plan_for_caller("media-rw", &owner, None).unwrap();
        assert!(!rw_plan.read_only);
        assert!(rw_plan.access_decision.is_auto_granted());

        let cross = reloaded.plan_for_caller("media-rw", &other, None).unwrap();
        assert!(cross.access_decision.requires_approval());

        let denied = reloaded
            .plan_for_caller("media-ro", &unverified, None)
            .unwrap();
        assert!(denied.access_decision.is_denied());

        // Unregister removes and persists.
        reloaded.unregister("media-ro").unwrap();
        assert_eq!(reloaded.list().len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn host_bind_list_and_stat_work_with_confinement() {
        let dir = temp_dir("hostbind");
        std::fs::write(dir.join("hello.txt"), b"hello world").unwrap();
        std::fs::create_dir_all(dir.join("sub")).unwrap();

        let root_str = dir.to_string_lossy().to_string();
        let listed = host_bind_list_dir(&root_str, "").await.unwrap();
        let entries = listed["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["name"], "hello.txt");
        assert_eq!(entries[1]["name"], "sub");

        let stat = host_bind_stat_path(&root_str, "hello.txt").await.unwrap();
        assert_eq!(stat["name"], "hello.txt");
        assert_eq!(stat["size"], 11);
        assert_eq!(stat["is_file"], true);

        // Traversal is rejected.
        assert!(host_bind_list_dir(&root_str, "../").await.is_err());
        assert!(
            host_bind_stat_path(&root_str, "../../etc/passwd")
                .await
                .is_err()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn filedeck_client_hits_expected_endpoints() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for _ in 0..4 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let body = if first_line.starts_with("GET /api/mounts ") {
                    r#"[{"path":"/mnt/local","label":"local"}]"#
                } else if first_line.starts_with("GET /api/nodes/node-a/api/mounts ") {
                    r#"[{"path":"/mnt/media","label":"media"}]"#
                } else if first_line.starts_with("GET /api/nodes/node-a/api/list?") {
                    r#"{"entries":[{"name":"movie.mkv","is_dir":false}]}"#
                } else if first_line.starts_with("GET /api/nodes/node-a/api/stat?") {
                    r#"{"name":"movie.mkv","size":4096,"is_dir":false}"#
                } else {
                    r#"{"error":"unexpected"}"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let client = FileDeckClient::new(format!("http://{addr}"), Some("tok-123".to_string()));
        let local_mounts = client.list_mounts("local").await.unwrap();
        assert_eq!(local_mounts[0]["label"], "local");

        let node_mounts = client.list_mounts("node-a").await.unwrap();
        assert_eq!(node_mounts[0]["label"], "media");

        let listed = client.list_dir("node-a", "/mnt/media").await.unwrap();
        assert_eq!(listed["entries"][0]["name"], "movie.mkv");

        let statted = client
            .stat_path("node-a", "/mnt/media/movie.mkv")
            .await
            .unwrap();
        assert_eq!(statted["size"], 4096);

        server.await.unwrap();
    }
}
