//! Content-addressed canonical icon storage, manifest diffing, and local projection sync.

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::domain::IconAsset;
use crate::error::{DepotError, Result};

/// Canonical favicon resolution order when ingesting from a local repository directory.
pub const CANONICAL_FAVICON_FILENAMES: &[&str] = &["favicon.svg", "favicon.png", "favicon.ico"];

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Supported icon MIME types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IconMediaType {
    Svg,
    Png,
    Ico,
}

impl IconMediaType {
    /// Canonical HTTP `Content-Type` header value.
    pub const fn content_type(self) -> &'static str {
        match self {
            Self::Svg => "image/svg+xml",
            Self::Png => "image/png",
            Self::Ico => "image/x-icon",
        }
    }

    /// Canonical lowercase file extension without leading dot.
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Svg => "svg",
            Self::Png => "png",
            Self::Ico => "ico",
        }
    }

    /// All supported media types.
    pub const ALL: [Self; 3] = [Self::Svg, Self::Png, Self::Ico];

    /// Parse a `Content-Type` header value (ignoring optional parameters like `; charset=utf-8`).
    pub fn from_content_type(raw: &str) -> Result<Self> {
        let essence = raw
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        match essence.as_str() {
            "image/svg+xml" => Ok(Self::Svg),
            "image/png" => Ok(Self::Png),
            "image/x-icon" | "image/vnd.microsoft.icon" => Ok(Self::Ico),
            other => Err(DepotError::Icon(format!(
                "unsupported icon content type '{other}'; expected image/svg+xml, image/png, or image/x-icon"
            ))),
        }
    }

    /// Infer media type from a file extension or path.
    pub fn from_path(path: &Path) -> Option<Self> {
        let ext = path.extension()?.to_str()?.to_ascii_lowercase();
        match ext.as_str() {
            "svg" => Some(Self::Svg),
            "png" => Some(Self::Png),
            "ico" => Some(Self::Ico),
            _ => None,
        }
    }

    /// Sniff icon media type from raw bytes.
    pub fn sniff_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
            return Some(Self::Png);
        }
        if bytes.len() >= 4 && bytes[0..4] == [0x00, 0x00, 0x01, 0x00] {
            return Some(Self::Ico);
        }
        if let Ok(text) = std::str::from_utf8(bytes) {
            let trimmed = text.trim_start_matches('\u{feff}').trim_start();
            let lower = trimmed.to_ascii_lowercase();
            if lower.starts_with("<svg") || (lower.starts_with("<?xml") && lower.contains("<svg")) {
                return Some(Self::Svg);
            }
        }
        None
    }

    /// Resolve media type from an optional `Content-Type` header, optional path/URL, or raw bytes.
    pub fn resolve(
        content_type: Option<&str>,
        path_hint: Option<&Path>,
        bytes: &[u8],
    ) -> Result<Self> {
        if let Some(ct) = content_type {
            let trimmed = ct.trim();
            if !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("application/octet-stream") {
                return Self::from_content_type(trimmed);
            }
        }
        if let Some(path) = path_hint
            && let Some(mt) = Self::from_path(path)
        {
            return Ok(mt);
        }
        Self::sniff_bytes(bytes).ok_or_else(|| {
            DepotError::Icon(
                "unable to determine icon media type; expected image/svg+xml, image/png, or image/x-icon"
                    .to_string(),
            )
        })
    }
}

/// Validated canonical icon key: either an organisation avatar (`<org>`) or a repository
/// favicon (`<org>/<repo>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum IconKey {
    /// Organisation avatar (`<org>`).
    Org { org: String },
    /// Repository favicon (`<org>/<repo>`).
    Repo { org: String, repo: String },
}

impl IconKey {
    /// Construct and validate an organisation avatar key.
    pub fn org(org: impl Into<String>) -> Result<Self> {
        let org = org.into();
        validate_segment("org", &org)?;
        Ok(Self::Org { org })
    }

    /// Construct and validate a repository favicon key.
    pub fn repo(org: impl Into<String>, repo: impl Into<String>) -> Result<Self> {
        let org = org.into();
        let repo = repo.into();
        validate_segment("org", &org)?;
        validate_segment("repo", &repo)?;
        Ok(Self::Repo { org, repo })
    }

    /// Return the organisation segment.
    pub fn org_name(&self) -> &str {
        match self {
            Self::Org { org } | Self::Repo { org, .. } => org,
        }
    }

    /// Return the repository segment if this is a repository icon.
    pub fn repo_name(&self) -> Option<&str> {
        match self {
            Self::Org { .. } => None,
            Self::Repo { repo, .. } => Some(repo),
        }
    }

    /// Return the canonical string identifier (`<org>` or `<org>/<repo>`).
    pub fn as_id(&self) -> String {
        self.to_string()
    }
}

impl fmt::Display for IconKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Org { org } => write!(f, "{org}"),
            Self::Repo { org, repo } => write!(f, "{org}/{repo}"),
        }
    }
}

impl FromStr for IconKey {
    type Err = DepotError;

    fn from_str(s: &str) -> Result<Self> {
        if s.is_empty() || s.starts_with('/') || s.ends_with('/') || s.contains('\\') {
            return Err(DepotError::Icon(format!("invalid icon key '{s}'")));
        }
        let mut parts = s.split('/');
        let org = parts.next().unwrap_or_default();
        match (parts.next(), parts.next()) {
            (None, None) => Self::org(org),
            (Some(repo), None) => Self::repo(org, repo),
            _ => Err(DepotError::Icon(format!(
                "invalid icon key '{s}': expected '<org>' or '<org>/<repo>'"
            ))),
        }
    }
}

/// Validate a single path-safe identifier segment.
fn validate_segment(label: &str, segment: &str) -> Result<()> {
    if segment.is_empty() {
        return Err(DepotError::Icon(format!("{label} must not be empty")));
    }
    if segment == "." || segment == ".." || segment.starts_with('.') || segment.contains("..") {
        return Err(DepotError::Icon(format!(
            "invalid {label} '{segment}': path traversal or hidden segments are not allowed"
        )));
    }
    if !segment
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(DepotError::Icon(format!(
            "invalid {label} '{segment}': only ASCII letters, digits, '.', '-', and '_' are allowed"
        )));
    }
    Ok(())
}

/// Manifest of all canonical icons stored on a node, used for cross-node diffing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct IconManifest {
    pub icons: Vec<IconAsset>,
}

impl IconManifest {
    /// Return icons present in `remote` that should be pulled into `self`.
    ///
    /// When `authority_wins` is `true` (e.g. a `CentralNode` pulling from a `CentralHub`),
    /// any missing icon or icon with a differing SHA-256 whose timestamp is `>=` local is pulled.
    /// When `authority_wins` is `false` (e.g. `PeerToPeer` mode), differing digests are pulled
    /// only when `remote.updated_at > local.updated_at`.
    pub fn diff_pull(&self, remote: &IconManifest, authority_wins: bool) -> Vec<IconAsset> {
        let local_map: BTreeMap<&str, &IconAsset> =
            self.icons.iter().map(|a| (a.id.as_str(), a)).collect();

        let mut to_pull = Vec::new();
        for remote_asset in &remote.icons {
            match local_map.get(remote_asset.id.as_str()) {
                None => to_pull.push(remote_asset.clone()),
                Some(local_asset) => {
                    if local_asset.sha256 != remote_asset.sha256 {
                        let should_pull = if authority_wins {
                            remote_asset.updated_at >= local_asset.updated_at
                        } else {
                            remote_asset.updated_at > local_asset.updated_at
                        };
                        if should_pull {
                            to_pull.push(remote_asset.clone());
                        }
                    }
                }
            }
        }
        to_pull
    }

    /// Return icons present in `self` that are missing on `remote` or strictly newer than `remote`.
    pub fn diff_push(&self, remote: &IconManifest) -> Vec<IconAsset> {
        let remote_map: BTreeMap<&str, &IconAsset> =
            remote.icons.iter().map(|a| (a.id.as_str(), a)).collect();

        let mut to_push = Vec::new();
        for local_asset in &self.icons {
            match remote_map.get(local_asset.id.as_str()) {
                None => to_push.push(local_asset.clone()),
                Some(remote_asset) => {
                    if local_asset.sha256 != remote_asset.sha256
                        && local_asset.updated_at > remote_asset.updated_at
                    {
                        to_push.push(local_asset.clone());
                    }
                }
            }
        }
        to_push
    }
}

/// Optional local projection directory configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionConfig {
    /// Directory where canonical icons are projected atomically.
    pub dir: PathBuf,
    /// Optional filename template supporting `{org}`, `{repo}`, `{key}`, and `{ext}`.
    ///
    /// Defaults to `<org>-<repo>.<ext>` for repo icons and `<org>.<ext>` for org avatars.
    pub template: Option<String>,
}

impl ProjectionConfig {
    /// Construct a new projection config with default filename layout.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            template: None,
        }
    }

    /// Set a custom filename template.
    pub fn with_template(mut self, template: Option<String>) -> Self {
        self.template = template;
        self
    }

    /// Render the safe projected filename for `key` and `media_type`.
    pub fn render_filename(&self, key: &IconKey, media_type: IconMediaType) -> Result<String> {
        let ext = media_type.extension();
        let filename = match &self.template {
            Some(tpl) if !tpl.trim().is_empty() => {
                let flat_key = match key {
                    IconKey::Org { org } => org.clone(),
                    IconKey::Repo { org, repo } => format!("{org}-{repo}"),
                };
                tpl.replace("{org}", key.org_name())
                    .replace("{repo}", key.repo_name().unwrap_or_default())
                    .replace("{key}", &flat_key)
                    .replace("{ext}", ext)
            }
            _ => match key {
                IconKey::Org { org } => format!("{org}.{ext}"),
                IconKey::Repo { org, repo } => format!("{org}-{repo}.{ext}"),
            },
        };

        if filename.is_empty()
            || filename.contains('/')
            || filename.contains('\\')
            || filename.contains("..")
            || filename.starts_with('.')
        {
            return Err(DepotError::Icon(format!(
                "invalid projected icon filename '{filename}'"
            )));
        }
        Ok(filename)
    }
}

/// Content-addressed local store for canonical repository favicons and organisation avatars.
#[derive(Debug, Clone)]
pub struct IconStore {
    root_dir: PathBuf,
    projection: Option<ProjectionConfig>,
}

impl IconStore {
    /// Create a new [`IconStore`] rooted at `root_dir`.
    pub fn new(root_dir: impl Into<PathBuf>) -> Self {
        Self {
            root_dir: root_dir.into(),
            projection: None,
        }
    }

    /// Attach an optional local projection directory configuration.
    pub fn with_projection(mut self, projection: Option<ProjectionConfig>) -> Self {
        self.projection = projection;
        self
    }

    /// Return the root storage directory.
    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    /// Return the configured projection settings, if any.
    pub fn projection(&self) -> Option<&ProjectionConfig> {
        self.projection.as_ref()
    }

    fn blobs_dir(&self) -> PathBuf {
        self.root_dir.join("blobs")
    }

    fn org_index_dir(&self) -> PathBuf {
        self.root_dir.join("index").join("orgs")
    }

    fn repo_index_dir(&self) -> PathBuf {
        self.root_dir.join("index").join("repos")
    }

    fn blob_path(&self, sha256: &str) -> PathBuf {
        self.blobs_dir().join(sha256)
    }

    fn metadata_path(&self, key: &IconKey) -> PathBuf {
        match key {
            IconKey::Org { org } => self.org_index_dir().join(format!("{org}.json")),
            IconKey::Repo { org, repo } => {
                self.repo_index_dir().join(org).join(format!("{repo}.json"))
            }
        }
    }

    /// Store or update an icon asset using the current UTC timestamp.
    pub fn put(
        &self,
        key: &IconKey,
        content_type: Option<&str>,
        bytes: &[u8],
    ) -> Result<IconAsset> {
        self.put_with_timestamp(key, content_type, bytes, Utc::now())
    }

    /// Store or update an icon asset with an explicit `updated_at` timestamp (used during sync).
    pub fn put_with_timestamp(
        &self,
        key: &IconKey,
        content_type: Option<&str>,
        bytes: &[u8],
        updated_at: DateTime<Utc>,
    ) -> Result<IconAsset> {
        if bytes.is_empty() {
            return Err(DepotError::Icon(
                "icon payload must not be empty".to_string(),
            ));
        }

        let media_type = IconMediaType::resolve(content_type, None, bytes)?;
        let sha256 = compute_sha256(bytes);

        let blob_path = self.blob_path(&sha256);
        if !blob_path.exists() {
            write_atomic(&blob_path, bytes)?;
        }

        let asset = IconAsset {
            id: key.as_id(),
            content_type: media_type.content_type().to_string(),
            sha256,
            size_bytes: bytes.len() as u64,
            updated_at,
        };

        let meta_bytes = serde_json::to_vec_pretty(&asset)?;
        write_atomic(&self.metadata_path(key), &meta_bytes)?;

        self.write_projection(key, media_type, bytes)?;

        Ok(asset)
    }

    /// Alias for [`Self::put`] when ingesting raw icon bytes.
    pub fn ingest_from_bytes(
        &self,
        key: &IconKey,
        content_type: Option<&str>,
        bytes: &[u8],
    ) -> Result<IconAsset> {
        self.put(key, content_type, bytes)
    }

    /// Ingest the canonical favicon from a local repository directory using the resolution order:
    /// `favicon.svg`, `favicon.png`, `favicon.ico`.
    ///
    /// Returns `Ok(None)` if none of the canonical favicon files exist in `repo_dir`.
    pub fn ingest_from_repo_dir(
        &self,
        org: &str,
        repo: &str,
        repo_dir: &Path,
    ) -> Result<Option<IconAsset>> {
        let key = IconKey::repo(org, repo)?;
        for filename in CANONICAL_FAVICON_FILENAMES {
            let candidate = repo_dir.join(filename);
            if candidate.is_file() {
                let bytes = fs::read(&candidate)?;
                let media_type = IconMediaType::resolve(None, Some(&candidate), &bytes)?;
                let asset = self.put(&key, Some(media_type.content_type()), &bytes)?;
                return Ok(Some(asset));
            }
        }
        Ok(None)
    }

    /// Fetch an icon from an HTTP(S) URL and store it under `key`.
    pub async fn ingest_from_url(
        &self,
        key: &IconKey,
        url: &str,
        client: &reqwest::Client,
    ) -> Result<IconAsset> {
        let resp = client.get(url).send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        let header_ct = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let bytes = resp.bytes().await?;
        let path_hint = Path::new(url.split('?').next().unwrap_or(url));
        let media_type = IconMediaType::resolve(header_ct.as_deref(), Some(path_hint), &bytes)?;
        self.put(key, Some(media_type.content_type()), &bytes)
    }

    /// Read stored metadata for `key`, if present.
    pub fn get_metadata(&self, key: &IconKey) -> Result<Option<IconAsset>> {
        let meta_path = self.metadata_path(key);
        if !meta_path.is_file() {
            return Ok(None);
        }
        let raw = fs::read(&meta_path)?;
        let asset: IconAsset = serde_json::from_slice(&raw)?;
        Ok(Some(asset))
    }

    /// Read stored metadata and raw icon bytes for `key`, if present.
    pub fn get(&self, key: &IconKey) -> Result<Option<(IconAsset, Vec<u8>)>> {
        let Some(asset) = self.get_metadata(key)? else {
            return Ok(None);
        };
        let blob_path = self.blob_path(&asset.sha256);
        if !blob_path.is_file() {
            return Err(DepotError::Icon(format!(
                "missing content-addressed blob '{}' for icon '{}'",
                asset.sha256, asset.id
            )));
        }
        let bytes = fs::read(&blob_path)?;
        Ok(Some((asset, bytes)))
    }

    /// List all stored icons (optionally filtered by `prefix`) sorted deterministically by `id`.
    pub fn manifest(&self, prefix: Option<&str>) -> Result<IconManifest> {
        let mut icons = Vec::new();
        let prefix = prefix.filter(|p| !p.is_empty());

        let org_dir = self.org_index_dir();
        if org_dir.is_dir() {
            for entry in fs::read_dir(&org_dir)? {
                let entry = entry?;
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) == Some("json") && path.is_file() {
                    let raw = fs::read(&path)?;
                    let asset: IconAsset = serde_json::from_slice(&raw)?;
                    if prefix.is_none_or(|p| asset.id.starts_with(p)) {
                        icons.push(asset);
                    }
                }
            }
        }

        let repo_dir = self.repo_index_dir();
        if repo_dir.is_dir() {
            for org_entry in fs::read_dir(&repo_dir)? {
                let org_entry = org_entry?;
                let org_path = org_entry.path();
                if !org_path.is_dir() {
                    continue;
                }
                for repo_entry in fs::read_dir(&org_path)? {
                    let repo_entry = repo_entry?;
                    let path = repo_entry.path();
                    if path.extension().and_then(|e| e.to_str()) == Some("json") && path.is_file() {
                        let raw = fs::read(&path)?;
                        let asset: IconAsset = serde_json::from_slice(&raw)?;
                        if prefix.is_none_or(|p| asset.id.starts_with(p)) {
                            icons.push(asset);
                        }
                    }
                }
            }
        }

        icons.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(IconManifest { icons })
    }

    /// Return the total number of icons currently stored.
    pub fn count(&self) -> Result<usize> {
        Ok(self.manifest(None)?.icons.len())
    }

    /// Atomically refresh all projected icons in `projection_dir`, returning the count written.
    pub fn sync_projections(&self) -> Result<usize> {
        if self.projection.is_none() {
            return Ok(0);
        }
        let manifest = self.manifest(None)?;
        let mut written = 0usize;
        for asset in &manifest.icons {
            let key: IconKey = asset.id.parse()?;
            let media_type = IconMediaType::from_content_type(&asset.content_type)?;
            let blob_path = self.blob_path(&asset.sha256);
            if blob_path.is_file() {
                let bytes = fs::read(&blob_path)?;
                self.write_projection(&key, media_type, &bytes)?;
                written += 1;
            }
        }
        Ok(written)
    }

    fn write_projection(
        &self,
        key: &IconKey,
        media_type: IconMediaType,
        bytes: &[u8],
    ) -> Result<()> {
        let Some(projection) = &self.projection else {
            return Ok(());
        };

        let filename = projection.render_filename(key, media_type)?;
        let target = projection.dir.join(&filename);
        write_atomic(&target, bytes)?;

        // Remove stale projection files for the same key with a different extension.
        for other in IconMediaType::ALL {
            if other == media_type {
                continue;
            }
            if let Ok(other_name) = projection.render_filename(key, other)
                && other_name != filename
            {
                let other_path = projection.dir.join(other_name);
                if other_path.is_file() {
                    let _ = fs::remove_file(other_path);
                }
            }
        }
        Ok(())
    }
}

/// Compute lowercase hex SHA-256 digest of `bytes`.
pub fn compute_sha256(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Atomically write `contents` to `dest` via a sibling temporary file and `rename`.
fn write_atomic(dest: &Path, contents: &[u8]) -> Result<()> {
    let parent = dest.parent().ok_or_else(|| {
        DepotError::Icon(format!(
            "destination path '{}' has no parent",
            dest.display()
        ))
    })?;
    fs::create_dir_all(parent)?;

    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".tmp-{}-{seq}", std::process::id());
    let tmp_path = parent.join(tmp_name);

    let write_res = (|| -> std::io::Result<()> {
        let mut file = fs::File::create(&tmp_path)?;
        file.write_all(contents)?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(DepotError::Io(err));
    }

    if let Err(err) = fs::rename(&tmp_path, dest) {
        let _ = fs::remove_file(&tmp_path);
        return Err(DepotError::Io(err));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn temp_dir(label: &str) -> PathBuf {
        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "agent-depot-icons-test-{label}-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn validates_icon_keys_and_rejects_traversal() {
        assert_eq!(
            "ergondev".parse::<IconKey>().unwrap(),
            IconKey::Org {
                org: "ergondev".to_string()
            }
        );
        assert_eq!(
            "ergondev/agent-depot".parse::<IconKey>().unwrap(),
            IconKey::Repo {
                org: "ergondev".to_string(),
                repo: "agent-depot".to_string()
            }
        );

        for bad in [
            "",
            "/",
            "/ergondev",
            "ergondev/",
            "..",
            ".",
            "../etc/passwd",
            "ergondev/..",
            "ergondev/.hidden",
            "ergondev/a/b",
            "ergondev\\repo",
            "ergon dev",
        ] {
            assert!(
                bad.parse::<IconKey>().is_err(),
                "expected '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn canonical_repo_ingestion_prefers_svg_then_png_then_ico() {
        let base = temp_dir("canonical-order");
        let store_dir = base.join("store");
        let repo_dir = base.join("repo");
        fs::create_dir_all(&repo_dir).unwrap();

        let store = IconStore::new(&store_dir);

        // 1. Only ICO exists.
        let ico_bytes = [0x00, 0x00, 0x01, 0x00, 0x01, 0x00];
        fs::write(repo_dir.join("favicon.ico"), ico_bytes).unwrap();
        let a1 = store
            .ingest_from_repo_dir("ergondev", "demo", &repo_dir)
            .unwrap()
            .unwrap();
        assert_eq!(a1.content_type, "image/x-icon");

        // 2. Add PNG -> PNG wins over ICO.
        let png_bytes = b"\x89PNG\r\n\x1a\nfake-png";
        fs::write(repo_dir.join("favicon.png"), png_bytes).unwrap();
        let a2 = store
            .ingest_from_repo_dir("ergondev", "demo", &repo_dir)
            .unwrap()
            .unwrap();
        assert_eq!(a2.content_type, "image/png");

        // 3. Add SVG -> SVG wins over PNG and ICO.
        let svg_bytes = b"<svg xmlns=\"http://www.w3.org/2000/svg\"></svg>";
        fs::write(repo_dir.join("favicon.svg"), svg_bytes).unwrap();
        let a3 = store
            .ingest_from_repo_dir("ergondev", "demo", &repo_dir)
            .unwrap()
            .unwrap();
        assert_eq!(a3.content_type, "image/svg+xml");

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn stores_content_addressed_and_updates_projection() {
        let base = temp_dir("projection");
        let store_dir = base.join("store");
        let proj_dir = base.join("proj");

        let store =
            IconStore::new(&store_dir).with_projection(Some(ProjectionConfig::new(&proj_dir)));

        let repo_key = IconKey::repo("ergondev", "agent-depot").unwrap();
        let org_key = IconKey::org("ergondev").unwrap();

        let png_bytes = b"\x89PNG\r\n\x1a\npng-payload";
        let svg_bytes = b"<svg xmlns=\"http://www.w3.org/2000/svg\"><circle r=\"4\"/></svg>";

        let asset1 = store.put(&repo_key, Some("image/png"), png_bytes).unwrap();
        assert_eq!(asset1.sha256, compute_sha256(png_bytes));
        assert_eq!(
            fs::read(proj_dir.join("ergondev-agent-depot.png")).unwrap(),
            png_bytes
        );

        // Replace with SVG: projection should write .svg and remove stale .png.
        let asset2 = store
            .put(&repo_key, Some("image/svg+xml"), svg_bytes)
            .unwrap();
        assert_eq!(asset2.content_type, "image/svg+xml");
        assert_eq!(
            fs::read(proj_dir.join("ergondev-agent-depot.svg")).unwrap(),
            svg_bytes
        );
        assert!(!proj_dir.join("ergondev-agent-depot.png").exists());

        // Org avatar coexists cleanly with repo icons under the same org.
        let org_asset = store.put(&org_key, Some("image/png"), png_bytes).unwrap();
        assert_eq!(org_asset.id, "ergondev");
        assert_eq!(fs::read(proj_dir.join("ergondev.png")).unwrap(), png_bytes);

        let manifest = store.manifest(None).unwrap();
        assert_eq!(manifest.icons.len(), 2);
        assert_eq!(manifest.icons[0].id, "ergondev");
        assert_eq!(manifest.icons[1].id, "ergondev/agent-depot");

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn manifest_diff_pull_and_push_rules() {
        let t0 = Utc::now();
        let t1 = t0 + Duration::seconds(10);

        let local = IconManifest {
            icons: vec![
                IconAsset {
                    id: "org/same".to_string(),
                    content_type: "image/svg+xml".to_string(),
                    sha256: "aaa".to_string(),
                    size_bytes: 10,
                    updated_at: t0,
                },
                IconAsset {
                    id: "org/local-newer".to_string(),
                    content_type: "image/svg+xml".to_string(),
                    sha256: "bbb-new".to_string(),
                    size_bytes: 12,
                    updated_at: t1,
                },
                IconAsset {
                    id: "org/local-only".to_string(),
                    content_type: "image/png".to_string(),
                    sha256: "ccc".to_string(),
                    size_bytes: 20,
                    updated_at: t0,
                },
            ],
        };

        let remote = IconManifest {
            icons: vec![
                IconAsset {
                    id: "org/same".to_string(),
                    content_type: "image/svg+xml".to_string(),
                    sha256: "aaa".to_string(),
                    size_bytes: 10,
                    updated_at: t0,
                },
                IconAsset {
                    id: "org/local-newer".to_string(),
                    content_type: "image/svg+xml".to_string(),
                    sha256: "bbb-old".to_string(),
                    size_bytes: 11,
                    updated_at: t0,
                },
                IconAsset {
                    id: "org/remote-only".to_string(),
                    content_type: "image/png".to_string(),
                    sha256: "ddd".to_string(),
                    size_bytes: 30,
                    updated_at: t0,
                },
            ],
        };

        let pull_p2p = local.diff_pull(&remote, false);
        assert_eq!(pull_p2p.len(), 1);
        assert_eq!(pull_p2p[0].id, "org/remote-only");

        let push = local.diff_push(&remote);
        assert_eq!(push.len(), 2);
        assert_eq!(push[0].id, "org/local-newer");
        assert_eq!(push[1].id, "org/local-only");
    }
}
