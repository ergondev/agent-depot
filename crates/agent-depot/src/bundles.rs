//! Git `bundle-uri` chain generation, storage, manifest rendering, and hub hydration.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tracing::{debug, info};

use crate::domain::{MirrorStatus, RepoId};
use crate::error::{DepotError, Result};
use crate::icons::compute_sha256;
use crate::mirrors::{MirrorLayout, MirrorManager};
use crate::s3::ObjectStore;

/// Default maximum bundle chain length before compacting into a fresh base bundle.
pub const DEFAULT_MAX_CHAIN_LENGTH: usize = 5;

/// Bundle manifest format version.
pub const BUNDLE_MANIFEST_VERSION: u32 = 1;

/// Git `bundle-uri` heuristic used by `agent-depot` manifests.
pub const BUNDLE_HEURISTIC_CREATION_TOKEN: &str = "creationToken";

static BUNDLE_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Kind of Git bundle in a `bundle-uri` chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BundleKind {
    /// Complete repository snapshot (`git bundle create <file> --all`).
    Base,
    /// Incremental delta bundle excluding previously bundled ref tips.
    Incremental,
}

impl BundleKind {
    /// Short stable label for IDs and Prometheus metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Base => "base",
            Self::Incremental => "incremental",
        }
    }
}

/// Metadata entry for a single `.bundle` object in a chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleEntry {
    pub id: String,
    pub kind: BundleKind,
    pub creation_token: u64,
    pub sha256: String,
    pub size_bytes: u64,
    pub object_key: String,
    pub version_id: Option<String>,
    pub refs: BTreeMap<String, String>,
    pub created_at: DateTime<Utc>,
}

/// Persisted manifest describing a repository's Git `bundle-uri` chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleManifest {
    pub org: String,
    pub repo: String,
    pub version: u32,
    pub heuristic: String,
    pub bundles: Vec<BundleEntry>,
}

impl BundleManifest {
    /// Render a Git-standard `bundle-uri` INI list conforming to Git's `bundle-uri` specification.
    pub fn render_git_bundle_list(&self, base_url: &str) -> String {
        let base = base_url.trim_end_matches('/');
        let mut out = String::new();
        out.push_str("[bundle]\n");
        out.push_str(&format!("\tversion = {}\n", self.version));
        out.push_str("\tmode = all\n");
        out.push_str(&format!("\theuristic = {}\n", self.heuristic));

        let mut sorted: Vec<&BundleEntry> = self.bundles.iter().collect();
        sorted.sort_by_key(|e| e.creation_token);

        for entry in sorted {
            out.push_str(&format!("[bundle \"{}\"]\n", entry.id));
            out.push_str(&format!(
                "\turi = {base}/v1/bundles/{}/{}/{}\n",
                self.org, self.repo, entry.id
            ));
            out.push_str(&format!("\tcreationToken = {}\n", entry.creation_token));
        }

        out
    }

    /// Return the total size of all bundles in this manifest.
    pub fn total_bytes(&self) -> u64 {
        self.bundles.iter().map(|b| b.size_bytes).sum()
    }
}

/// Manages generating, persisting, serving, and hydrating Git `bundle-uri` chains.
#[derive(Clone)]
pub struct BundleManager {
    mirrors: MirrorManager,
    store: Arc<dyn ObjectStore>,
    max_chain_length: usize,
    bundle_uri_base_url: Option<String>,
}

impl BundleManager {
    /// Create a new [`BundleManager`] over `mirrors` and `store`.
    pub fn new(mirrors: MirrorManager, store: Arc<dyn ObjectStore>) -> Self {
        Self {
            mirrors,
            store,
            max_chain_length: DEFAULT_MAX_CHAIN_LENGTH,
            bundle_uri_base_url: None,
        }
    }

    /// Set the maximum bundle chain length before compacting into a fresh base bundle.
    pub fn with_max_chain_length(mut self, max_chain_length: usize) -> Self {
        self.max_chain_length = max_chain_length.max(1);
        self
    }

    /// Configure the optional public/cluster base URL rendered into Git `bundle-uri` lists.
    pub fn with_bundle_uri_base_url(mut self, base_url: Option<String>) -> Self {
        self.bundle_uri_base_url = base_url
            .map(|u| u.trim().trim_end_matches('/').to_string())
            .filter(|u| !u.is_empty());
        self
    }

    /// Return the configured maximum chain length.
    pub fn max_chain_length(&self) -> usize {
        self.max_chain_length
    }

    /// Return the configured `bundle-uri` base URL, if any.
    pub fn bundle_uri_base_url(&self) -> Option<&str> {
        self.bundle_uri_base_url.as_deref()
    }

    /// Borrow the backing [`ObjectStore`].
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// Compute the canonical manifest object key `bundles/{org}/{repo}/manifest.json`.
    pub fn manifest_key(org: &str, repo: &str) -> Result<String> {
        MirrorLayout::validate_segment("org", org)?;
        MirrorLayout::validate_segment("repo", repo)?;
        Ok(format!("bundles/{org}/{repo}/manifest.json"))
    }

    /// Compute the canonical bundle object key `bundles/{org}/{repo}/{bundle_id}.bundle`.
    pub fn bundle_object_key(org: &str, repo: &str, bundle_id: &str) -> Result<String> {
        MirrorLayout::validate_segment("org", org)?;
        MirrorLayout::validate_segment("repo", repo)?;
        MirrorLayout::validate_segment("bundle_id", bundle_id)?;
        Ok(format!("bundles/{org}/{repo}/{bundle_id}.bundle"))
    }

    /// Load the persisted [`BundleManifest`] for `org`/`repo`, or `Ok(None)` if none exists.
    pub async fn get_manifest(&self, org: &str, repo: &str) -> Result<Option<BundleManifest>> {
        let key = Self::manifest_key(org, repo)?;
        let Some(obj) = self.store.get_object(&key).await? else {
            return Ok(None);
        };
        let manifest: BundleManifest = serde_json::from_slice(&obj.body).map_err(|e| {
            DepotError::Mirror(format!("failed to parse bundle manifest '{key}': {e}"))
        })?;
        Ok(Some(manifest))
    }

    /// Download raw `.bundle` bytes and its matching [`BundleEntry`] from the object store.
    pub async fn download_bundle(
        &self,
        org: &str,
        repo: &str,
        bundle_id: &str,
    ) -> Result<Option<(Vec<u8>, BundleEntry)>> {
        MirrorLayout::validate_segment("org", org)?;
        MirrorLayout::validate_segment("repo", repo)?;
        MirrorLayout::validate_segment("bundle_id", bundle_id)?;

        let Some(manifest) = self.get_manifest(org, repo).await? else {
            return Ok(None);
        };
        let Some(entry) = manifest.bundles.into_iter().find(|b| b.id == bundle_id) else {
            return Ok(None);
        };

        let Some(obj) = self.store.get_object(&entry.object_key).await? else {
            return Ok(None);
        };
        Ok(Some((obj.body, entry)))
    }

    /// Generate a base or incremental Git bundle for the mirrored repository `org`/`repo`.
    ///
    /// - Creates a **base** bundle when no manifest exists, when `force_base` is `true`,
    ///   or when the existing chain length has reached `max_chain_length` (compaction).
    /// - Creates an **incremental** bundle excluding previously bundled commit tips when
    ///   new commits exist.
    /// - If no new commits exist since the latest bundle and `force_base` is `false`,
    ///   returns the existing manifest cleanly without uploading an empty bundle.
    pub async fn generate_bundle(
        &self,
        org: &str,
        repo: &str,
        force_base: bool,
    ) -> Result<BundleManifest> {
        let bare_path = self.mirrors.layout().bare_path(org, repo)?;
        if !bare_path.is_dir() || !bare_path.join("HEAD").is_file() {
            return Err(DepotError::NotFound(format!(
                "mirror for '{org}/{repo}' does not exist at {}",
                bare_path.display()
            )));
        }

        let current_refs = read_repo_refs(&bare_path).await?;
        if current_refs.is_empty() {
            return Err(DepotError::Mirror(format!(
                "mirror '{org}/{repo}' has no refs to bundle"
            )));
        }

        let existing = self.get_manifest(org, repo).await?;
        let should_base = match (&existing, force_base) {
            (_, true) => true,
            (None, false) => true,
            (Some(m), false) => m.bundles.is_empty() || m.bundles.len() >= self.max_chain_length,
        };

        let (kind, creation_token, exclude_tips) = if should_base {
            (BundleKind::Base, 1u64, Vec::new())
        } else {
            let prev_manifest = existing.as_ref().expect("checked Some above");
            let latest = prev_manifest
                .bundles
                .last()
                .expect("checked non-empty above");

            if latest.refs == current_refs {
                debug!(
                    org,
                    repo, "no ref changes since latest bundle; returning existing manifest"
                );
                return Ok(prev_manifest.clone());
            }

            let mut prev_tips = BTreeSet::new();
            for entry in &prev_manifest.bundles {
                for sha in entry.refs.values() {
                    prev_tips.insert(sha.clone());
                }
            }

            // Keep only tips that resolve to commits present in the bare mirror.
            let mut commit_excludes = Vec::new();
            for sha in prev_tips {
                if let Ok(obj_type) = run_git(&bare_path, &["cat-file", "-t", &sha]).await
                    && obj_type.trim() == "commit"
                {
                    commit_excludes.push(sha);
                }
            }

            // Check whether any new commits exist beyond previously bundled tips.
            if !commit_excludes.is_empty() {
                let mut rev_args = vec![
                    "rev-list".to_string(),
                    "--count".to_string(),
                    "--all".to_string(),
                ];
                for tip in &commit_excludes {
                    rev_args.push(format!("^{tip}"));
                }
                let rev_refs: Vec<&str> = rev_args.iter().map(String::as_str).collect();
                if let Ok(count_out) = run_git(&bare_path, &rev_refs).await
                    && count_out.trim().parse::<u64>().unwrap_or(1) == 0
                {
                    debug!(
                        org,
                        repo, "no new commits since latest bundle; returning existing manifest"
                    );
                    return Ok(prev_manifest.clone());
                }
            }

            let next_token = latest.creation_token.saturating_add(1);
            (BundleKind::Incremental, next_token, commit_excludes)
        };

        let seq = BUNDLE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_dir = self.mirrors.layout().mirrors_dir().join(".tmp-bundles");
        tokio::fs::create_dir_all(&tmp_dir).await?;
        let tmp_path = tmp_dir.join(format!("{org}-{repo}-{}-{seq}.bundle", std::process::id()));
        let tmp_str = tmp_path.to_str().ok_or_else(|| {
            DepotError::Mirror("temporary bundle path is not valid UTF-8".to_string())
        })?;

        let mut git_args = vec![
            "bundle".to_string(),
            "create".to_string(),
            tmp_str.to_string(),
            "--all".to_string(),
        ];
        for tip in &exclude_tips {
            git_args.push(format!("^{tip}"));
        }
        let git_arg_refs: Vec<&str> = git_args.iter().map(String::as_str).collect();

        let create_res = run_git(&bare_path, &git_arg_refs).await;
        let bytes = match create_res {
            Ok(_) => {
                let data = tokio::fs::read(&tmp_path).await;
                let _ = tokio::fs::remove_file(&tmp_path).await;
                data?
            }
            Err(err) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(err);
            }
        };

        let sha256 = compute_sha256(&bytes);
        let size_bytes = bytes.len() as u64;
        let short_sha = &sha256[..12];
        let bundle_id = format!("{}-{creation_token:06}-{short_sha}", kind.as_str());
        let object_key = Self::bundle_object_key(org, repo, &bundle_id)?;

        let put_out = self
            .store
            .put_object(&object_key, bytes, "application/octet-stream")
            .await?;

        let entry = BundleEntry {
            id: bundle_id,
            kind,
            creation_token,
            sha256,
            size_bytes,
            object_key,
            version_id: put_out.version_id,
            refs: current_refs,
            created_at: Utc::now(),
        };

        let bundles = if should_base {
            vec![entry.clone()]
        } else {
            let mut list = existing.map(|m| m.bundles).unwrap_or_default();
            list.push(entry.clone());
            list
        };

        let manifest = BundleManifest {
            org: org.to_string(),
            repo: repo.to_string(),
            version: BUNDLE_MANIFEST_VERSION,
            heuristic: BUNDLE_HEURISTIC_CREATION_TOKEN.to_string(),
            bundles,
        };

        let manifest_key = Self::manifest_key(org, repo)?;
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        self.store
            .put_object(&manifest_key, manifest_bytes, "application/json")
            .await?;

        info!(
            org,
            repo,
            bundle_id = %entry.id,
            kind = entry.kind.as_str(),
            creation_token = entry.creation_token,
            size_bytes = entry.size_bytes,
            chain_len = manifest.bundles.len(),
            "generated and uploaded git bundle"
        );

        Ok(manifest)
    }

    /// Hydrate a local mirror on a `CentralNode` from a hub's `bundle-uri` manifest endpoint.
    ///
    /// When `upstream_url` is provided, delegates to
    /// [`MirrorManager::sync_repo_with_options`] with `--bundle-uri=<manifest_url>` and optional
    /// `--filter=blob:none`. When `upstream_url` is `None`, downloads the hub's base/incremental
    /// bundles directly and initializes the bare mirror from the base bundle.
    pub async fn hydrate_mirror_from_hub(
        &self,
        hub_url: &str,
        org: &str,
        repo: &str,
        upstream_url: Option<&str>,
        partial_clone: bool,
    ) -> Result<MirrorStatus> {
        MirrorLayout::validate_segment("org", org)?;
        MirrorLayout::validate_segment("repo", repo)?;
        let hub = hub_url.trim_end_matches('/');
        let manifest_url = format!("{hub}/v1/bundles/{org}/{repo}/manifest");
        let repo_id = RepoId::new("git", org, repo)?;

        if let Some(upstream) = upstream_url.map(str::trim).filter(|s| !s.is_empty()) {
            return self
                .mirrors
                .sync_repo_with_options(&repo_id, upstream, Some(&manifest_url), partial_clone)
                .await;
        }

        // Fallback: fetch JSON manifest and bundle files directly from the hub HTTP API.
        let http = reqwest::Client::new();
        let resp = http
            .get(&manifest_url)
            .query(&[("format", "json")])
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus { status, body });
        }
        let manifest: BundleManifest = resp.json().await?;
        let base_entry = manifest
            .bundles
            .iter()
            .find(|b| b.kind == BundleKind::Base)
            .or_else(|| manifest.bundles.first())
            .ok_or_else(|| {
                DepotError::NotFound(format!("hub bundle manifest for '{org}/{repo}' is empty"))
            })?;

        let tmp_dir = self.mirrors.layout().mirrors_dir().join(".tmp-bundles");
        tokio::fs::create_dir_all(&tmp_dir).await?;
        let seq = BUNDLE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let base_bundle_path = tmp_dir.join(format!(
            "hydrate-{org}-{repo}-{}-{seq}.bundle",
            std::process::id()
        ));

        let bundle_url = format!("{hub}/v1/bundles/{org}/{repo}/{}", base_entry.id);
        let bresp = http.get(&bundle_url).send().await?;
        if !bresp.status().is_success() {
            let status = bresp.status().as_u16();
            let body = bresp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus { status, body });
        }
        let bytes = bresp.bytes().await?;
        let actual_sha = compute_sha256(&bytes);
        if actual_sha != base_entry.sha256 {
            return Err(DepotError::Mirror(format!(
                "bundle sha256 mismatch for '{}': expected {}, got {actual_sha}",
                base_entry.id, base_entry.sha256
            )));
        }
        tokio::fs::write(&base_bundle_path, &bytes).await?;

        let bundle_source = format!("file://{}", base_bundle_path.display());
        let res = self
            .mirrors
            .sync_repo_with_options(&repo_id, &bundle_source, None, partial_clone)
            .await;
        let _ = tokio::fs::remove_file(&base_bundle_path).await;
        res
    }
}

async fn read_repo_refs(bare_path: &Path) -> Result<BTreeMap<String, String>> {
    let output = run_git(
        bare_path,
        &[
            "for-each-ref",
            "--format=%(objectname) %(refname)",
            "refs/heads",
            "refs/tags",
        ],
    )
    .await?;

    let mut refs = BTreeMap::new();
    for line in output.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((sha, refname)) = trimmed.split_once(' ') {
            refs.insert(refname.to_string(), sha.to_string());
        }
    }
    Ok(refs)
}

async fn run_git(cwd: &Path, args: &[&str]) -> Result<String> {
    let output = Command::new("git")
        .arg("-c")
        .arg("safe.directory=*")
        .args(args)
        .current_dir(cwd)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(DepotError::Mirror(format!(
            "git {} failed: {stderr}",
            args.join(" ")
        )));
    }

    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}
