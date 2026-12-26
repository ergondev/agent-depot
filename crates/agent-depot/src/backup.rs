//! Scheduled and on-demand Git repository archive backups backed by [`ObjectStore`].

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::RepoId;
use crate::error::{DepotError, Result};
use crate::icons::compute_sha256;
use crate::mirrors::{MirrorLayout, MirrorManager};
use crate::s3::ObjectStore;

static BACKUP_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Manifest describing a stored `.tar.gz` repository archive backup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    pub org: String,
    pub repo: String,
    pub git_ref: String,
    pub timestamp: String,
    pub created_at: DateTime<Utc>,
    pub sha256: String,
    pub size_bytes: u64,
    pub archive_key: String,
    pub manifest_key: String,
    pub archive_etag: String,
    pub archive_version_id: Option<String>,
}

/// Manages exporting repository snapshots, uploading manifests to an [`ObjectStore`],
/// listing available backups, and restoring verified archives.
#[derive(Clone)]
pub struct BackupManager {
    mirrors: MirrorManager,
    store: Arc<dyn ObjectStore>,
    default_ref: String,
    retention_count: Option<usize>,
}

impl BackupManager {
    /// Create a new [`BackupManager`].
    pub fn new(
        mirrors: MirrorManager,
        store: Arc<dyn ObjectStore>,
        default_ref: impl Into<String>,
    ) -> Self {
        Self {
            mirrors,
            store,
            default_ref: default_ref.into(),
            retention_count: None,
        }
    }

    /// Configure the maximum number of backups to retain per repository (`None` keeps all).
    pub fn with_retention_count(mut self, retention_count: Option<usize>) -> Self {
        self.retention_count = retention_count;
        self
    }

    /// Return the configured per-repository retention count, if any.
    pub fn retention_count(&self) -> Option<usize> {
        self.retention_count
    }

    /// Return the configured default git ref.
    pub fn default_ref(&self) -> &str {
        &self.default_ref
    }

    /// Borrow the backing [`ObjectStore`].
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// Export a `.tar.gz` snapshot for `repo` at `git_ref` (or [`Self::default_ref`]),
    /// compute its SHA-256 digest, upload the archive and manifest JSON to [`ObjectStore`],
    /// and return the resulting [`BackupManifest`].
    pub async fn backup_repo(
        &self,
        repo: &RepoId,
        git_ref: Option<&str>,
    ) -> Result<BackupManifest> {
        MirrorLayout::validate_segment("org", &repo.owner)?;
        MirrorLayout::validate_segment("repo", &repo.name)?;

        let resolved_ref = git_ref
            .map(str::trim)
            .filter(|r| !r.is_empty())
            .unwrap_or(&self.default_ref);

        let seq = BACKUP_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = self
            .mirrors
            .layout()
            .mirrors_dir()
            .join(".tmp-backups")
            .join(format!(
                "{}-{}-{}-{seq}.tar.gz",
                repo.owner,
                repo.name,
                std::process::id(),
            ));

        let export_res = self
            .mirrors
            .export_archive(repo, resolved_ref, &tmp_path)
            .await;

        let bytes = match export_res {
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
        let created_at = Utc::now();
        let timestamp = created_at.format("%Y%m%dT%H%M%SZ").to_string();

        let archive_key = format!(
            "archives/{}/{}/{timestamp}-{sha256}.tar.gz",
            repo.owner, repo.name
        );
        let manifest_key = format!(
            "archives/{}/{}/{timestamp}-{sha256}.manifest.json",
            repo.owner, repo.name
        );

        let put_archive = self
            .store
            .put_object(&archive_key, bytes, "application/gzip")
            .await?;

        let manifest = BackupManifest {
            org: repo.owner.clone(),
            repo: repo.name.clone(),
            git_ref: resolved_ref.to_string(),
            timestamp,
            created_at,
            sha256,
            size_bytes,
            archive_key,
            manifest_key: manifest_key.clone(),
            archive_etag: put_archive.etag,
            archive_version_id: put_archive.version_id,
        };

        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        self.store
            .put_object(&manifest_key, manifest_bytes, "application/json")
            .await?;

        if let Some(keep) = self.retention_count
            && keep > 0
        {
            let _ = self.prune_backups(&repo.owner, &repo.name, keep).await?;
        }

        Ok(manifest)
    }

    /// Prune old backups for `org`/`repo`, retaining at most `keep` newest archives.
    ///
    /// Deletes both the archive object and manifest object for every pruned backup.
    /// Returns the number of backups removed.
    pub async fn prune_backups(&self, org: &str, repo: &str, keep: usize) -> Result<usize> {
        if keep == 0 {
            return Ok(0);
        }
        let manifests = self.list_backups(Some(org), Some(repo)).await?;
        if manifests.len() <= keep {
            return Ok(0);
        }
        let mut pruned = 0usize;
        for old in manifests.into_iter().skip(keep) {
            self.store.delete_object(&old.archive_key).await?;
            self.store.delete_object(&old.manifest_key).await?;
            pruned += 1;
        }
        Ok(pruned)
    }

    /// Back up every managed mirror currently known to [`MirrorManager`].
    ///
    /// Returns per-repository outcomes so a single failure does not abort the rest.
    pub async fn backup_all(&self) -> Result<Vec<(RepoId, Result<BackupManifest>)>> {
        let mirrors = self.mirrors.list_mirrors().await?;
        let mut outcomes = Vec::with_capacity(mirrors.len());
        for mirror in mirrors {
            let res = self.backup_repo(&mirror.repo, None).await;
            outcomes.push((mirror.repo, res));
        }
        Ok(outcomes)
    }

    /// List stored backups, optionally filtered by `org` and `repo`, sorted newest-first.
    pub async fn list_backups(
        &self,
        org: Option<&str>,
        repo: Option<&str>,
    ) -> Result<Vec<BackupManifest>> {
        let prefix = match (org, repo) {
            (Some(o), Some(r)) => {
                MirrorLayout::validate_segment("org", o)?;
                MirrorLayout::validate_segment("repo", r)?;
                format!("archives/{o}/{r}/")
            }
            (Some(o), None) => {
                MirrorLayout::validate_segment("org", o)?;
                format!("archives/{o}/")
            }
            (None, Some(_)) => {
                return Err(DepotError::Backup(
                    "org filter is required when filtering backups by repo".to_string(),
                ));
            }
            (None, None) => "archives/".to_string(),
        };

        let objects = self.store.list_objects(&prefix).await?;
        let mut manifests = Vec::new();
        for summary in objects {
            if !summary.key.ends_with(".manifest.json") {
                continue;
            }
            if let Some(obj) = self.store.get_object(&summary.key).await? {
                let manifest: BackupManifest = serde_json::from_slice(&obj.body).map_err(|e| {
                    DepotError::Backup(format!(
                        "failed to parse backup manifest '{}': {e}",
                        summary.key
                    ))
                })?;
                manifests.push(manifest);
            }
        }

        manifests.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| b.archive_key.cmp(&a.archive_key))
        });
        Ok(manifests)
    }

    /// Download and verify a backup archive against its manifest, then write it atomically
    /// to `dest_path`.
    pub async fn restore_backup(&self, manifest: &BackupManifest, dest_path: &Path) -> Result<u64> {
        let data = self
            .store
            .get_object(&manifest.archive_key)
            .await?
            .ok_or_else(|| {
                DepotError::NotFound(format!(
                    "backup archive '{}' not found in object store",
                    manifest.archive_key
                ))
            })?;

        let actual_size = data.body.len() as u64;
        if actual_size != manifest.size_bytes {
            return Err(DepotError::Backup(format!(
                "backup size mismatch for '{}': expected {}, got {actual_size}",
                manifest.archive_key, manifest.size_bytes
            )));
        }

        let actual_sha = compute_sha256(&data.body);
        if actual_sha != manifest.sha256 {
            return Err(DepotError::Backup(format!(
                "backup sha256 mismatch for '{}': expected {}, got {actual_sha}",
                manifest.archive_key, manifest.sha256
            )));
        }

        if let Some(parent) = dest_path.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent).await?;
        }
        let seq = BACKUP_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(".tmp-restore-{}-{seq}", std::process::id(),);
        let tmp_path = dest_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|p| p.join(&tmp_name))
            .unwrap_or_else(|| std::path::PathBuf::from(&tmp_name));

        tokio::fs::write(&tmp_path, &data.body).await?;
        tokio::fs::rename(&tmp_path, dest_path).await?;
        Ok(actual_size)
    }
}
