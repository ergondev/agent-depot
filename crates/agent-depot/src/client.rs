use std::path::{Path, PathBuf};
use std::sync::Arc;

use agent_depot_proto::v1::depot_service_client::DepotServiceClient;
use agent_depot_proto::v1::{
    BackupManifestMsg, BundleEntryMsg, BundleManifestMsg, CreateWorktreeRequest,
    CreateWorktreeResponse, EvictCacheRequest, FinishWorktreeRequest, FinishWorktreeResponse,
    GenerateBundleRequest, GetBundleManifestRequest, GetCacheStatsRequest, GetIconBlobRequest,
    GetIconBlobResponse, GetIconManifestRequest, GetIconManifestResponse, GetStatusRequest,
    GetStatusResponse, ListBackupsRequest, ListMirrorsRequest, ListMirrorsResponse,
    ListWorktreesRequest, ListWorktreesResponse, SweepWorktreesRequest, SweepWorktreesResponse,
    SyncPeersRequest, SyncPeersResponse, TriggerBackupRequest, TriggerMirrorSyncRequest,
    TriggerMirrorSyncResponse,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tonic::transport::Channel;

use crate::artefacts::{
    ArtefactManager, ArtefactMountPlan, ArtefactObjectMeta, ArtefactSnapshotManifest,
    CreateSnapshotRequest, ResolveArtefactMountRequest, RestoreSnapshotReport,
};
use crate::backup::{BackupManager, BackupManifest};
use crate::bundles::{BundleEntry, BundleKind, BundleManager, BundleManifest};
use crate::cache::{CacheStats, CargoSparseCache, EvictionReport, NpmCache, OciCache};
use crate::domain::{IconAsset, MirrorState, MirrorStatus, NodeStatus, RepoId, SyncMode};
use crate::error::{DepotError, Result};
use crate::external_mounts::{
    ExternalMountDriver, ExternalMountPlan, ExternalMountRegistry, ExternalMountSpec,
    FileDeckClient, host_bind_list_dir, host_bind_stat_path, resolve_confined_subpath,
};
use crate::icons::IconStore;
use crate::mirrors::MirrorManager;
use crate::scratch::{
    EphemeralScratchContract, MountValidationResult, ResolveScratchRequest,
    StorageCatalogueContract, canonical_storage_catalogue, resolve_scratch_contract,
};
use crate::traits::CacheBackend;
use crate::worktrees::{
    CreateWorktreeParams, FinishWorktreeResult, SkippedWorktree, SweepReport, SweptWorktree,
    WorktreeInfo, WorktreeManager,
};

/// JSON payload returned by `/healthz` and `/readyz`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeResponse {
    pub status: String,
}

/// Parameters for creating or synchronizing a bare git mirror.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorSyncParams {
    pub forge: Option<String>,
    pub org: String,
    pub repo: String,
    pub upstream_url: Option<String>,
    #[serde(default)]
    pub force: bool,
}

/// Result of a mirror synchronization call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorSyncResult {
    pub accepted: bool,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<MirrorStatus>,
}

/// Unified async client trait implemented by [`EmbeddedDepotClient`],
/// [`DepotHttpClient`], and [`DepotGrpcClient`].
#[async_trait]
pub trait DepotClient: Send + Sync {
    /// Query node status.
    async fn status(&self) -> Result<NodeStatus>;

    /// List managed bare git mirrors, optionally filtered by forge or owner/org.
    async fn list_mirrors(
        &self,
        forge_filter: Option<&str>,
        owner_filter: Option<&str>,
    ) -> Result<Vec<MirrorStatus>>;

    /// Create or synchronize a bare git mirror.
    async fn sync_mirror(&self, params: &MirrorSyncParams) -> Result<MirrorSyncResult>;

    /// Create a managed task worktree.
    async fn create_worktree(&self, params: &CreateWorktreeParams) -> Result<WorktreeInfo>;

    /// Remove a managed task worktree.
    async fn finish_worktree(
        &self,
        org: &str,
        repo: &str,
        task: &str,
        force: bool,
    ) -> Result<FinishWorktreeResult>;

    /// List managed task worktrees.
    async fn list_worktrees(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<WorktreeInfo>>;

    /// Sweep stale clean task worktrees.
    async fn sweep_worktrees(&self, max_age_secs: u64, dry_run: bool) -> Result<SweepReport>;

    /// List canonical icons stored in the icon hub.
    async fn list_icons(&self, prefix: Option<&str>) -> Result<Vec<IconAsset>>;

    /// Return combined pull-through cache statistics.
    async fn cache_stats(&self) -> Result<CacheStats>;

    /// Evict least-recently-used pull-through cache entries.
    async fn cache_evict(&self, max_bytes: Option<u64>) -> Result<EvictionReport>;

    /// Create and upload a repository archive backup.
    async fn trigger_backup(
        &self,
        forge: Option<&str>,
        org: &str,
        repo: &str,
        git_ref: Option<&str>,
    ) -> Result<BackupManifest>;

    /// List stored repository archive backup manifests.
    async fn list_backups(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<BackupManifest>>;

    /// Generate a base or incremental Git bundle for `org`/`repo`.
    async fn generate_bundle(
        &self,
        org: &str,
        repo: &str,
        force_base: bool,
    ) -> Result<BundleManifest>;

    /// Fetch the persisted Git `bundle-uri` manifest for `org`/`repo`.
    async fn get_bundle_manifest(&self, org: &str, repo: &str) -> Result<BundleManifest>;

    /// List artefact objects in `namespace`, optionally filtered by key prefix.
    async fn list_artefacts(
        &self,
        namespace: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<ArtefactObjectMeta>>;

    /// Upload a namespaced artefact object.
    async fn put_artefact(
        &self,
        namespace: &str,
        key: &str,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> Result<ArtefactObjectMeta>;

    /// Download a namespaced artefact object and its metadata.
    async fn get_artefact(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<(Vec<u8>, ArtefactObjectMeta)>;

    /// Create a content-addressed directory snapshot manifest.
    async fn create_artefact_snapshot(
        &self,
        req: &CreateSnapshotRequest,
    ) -> Result<ArtefactSnapshotManifest>;

    /// Restore a snapshot manifest into `target_dir`.
    async fn restore_artefact_snapshot(
        &self,
        namespace: &str,
        snapshot_id: &str,
        target_dir: &Path,
    ) -> Result<RestoreSnapshotReport>;

    /// Resolve a mounted parent access plan for a namespace.
    async fn resolve_artefact_mount(
        &self,
        req: &ResolveArtefactMountRequest,
    ) -> Result<ArtefactMountPlan>;

    /// Return the canonical `storage-catalogue-v1` document.
    async fn storage_contract(&self) -> Result<StorageCatalogueContract>;

    /// Resolve and validate an ephemeral `/scratch` contract.
    async fn resolve_scratch_contract(
        &self,
        req: &ResolveScratchRequest,
    ) -> Result<EphemeralScratchContract>;

    /// List registered external partition and drive mounts (`external-mounts-v1`).
    async fn list_external_mounts(&self) -> Result<Vec<ExternalMountSpec>> {
        Err(DepotError::Internal(
            "external mounts not supported by this client".into(),
        ))
    }

    /// Register or replace an external mount specification.
    async fn register_external_mount(&self, _spec: ExternalMountSpec) -> Result<ExternalMountSpec> {
        Err(DepotError::Internal(
            "external mounts not supported by this client".into(),
        ))
    }

    /// Resolve a container mount plan and evaluate `project-access-v1`.
    async fn plan_external_mount(
        &self,
        _mount_id: &str,
        _caller: &crate::project_access::ProjectAccessCaller,
        _operation: Option<crate::project_access::ProjectAccessOperation>,
    ) -> Result<ExternalMountPlan> {
        Err(DepotError::Internal(
            "external mounts not supported by this client".into(),
        ))
    }

    /// List directory entries within a registered external mount.
    async fn list_external_mount_dir(
        &self,
        _mount_id: &str,
        _subpath: &str,
    ) -> Result<serde_json::Value> {
        Err(DepotError::Internal(
            "external mounts not supported by this client".into(),
        ))
    }

    /// Stat a path within a registered external mount.
    async fn stat_external_mount_path(
        &self,
        _mount_id: &str,
        _subpath: &str,
    ) -> Result<serde_json::Value> {
        Err(DepotError::Internal(
            "external mounts not supported by this client".into(),
        ))
    }
}

/// In-process Rust embedding client for `agent-depot` (zero network hop).
#[derive(Clone)]
pub struct EmbeddedDepotClient {
    status_fn: Arc<dyn Fn() -> NodeStatus + Send + Sync>,
    mirrors: MirrorManager,
    worktrees: WorktreeManager,
    icons: IconStore,
    cargo_cache: CargoSparseCache,
    npm_cache: NpmCache,
    oci_cache: OciCache,
    backups: BackupManager,
    bundles: Option<BundleManager>,
    artefacts: Option<ArtefactManager>,
    storage_contract: Option<StorageCatalogueContract>,
    scratch_config: crate::config::ScratchConfig,
    external_mounts: Option<ExternalMountRegistry>,
    filedeck: Option<FileDeckClient>,
    default_cache_max_bytes: Option<u64>,
}

impl EmbeddedDepotClient {
    /// Construct a new in-process [`EmbeddedDepotClient`] wrapping core managers directly.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        status_fn: Arc<dyn Fn() -> NodeStatus + Send + Sync>,
        mirrors: MirrorManager,
        worktrees: WorktreeManager,
        icons: IconStore,
        cargo_cache: CargoSparseCache,
        npm_cache: NpmCache,
        oci_cache: OciCache,
        backups: BackupManager,
        default_cache_max_bytes: Option<u64>,
    ) -> Self {
        Self {
            status_fn,
            mirrors,
            worktrees,
            icons,
            cargo_cache,
            npm_cache,
            oci_cache,
            backups,
            bundles: None,
            artefacts: None,
            storage_contract: None,
            scratch_config: crate::config::ScratchConfig::default(),
            external_mounts: None,
            filedeck: None,
            default_cache_max_bytes,
        }
    }

    /// Attach a [`BundleManager`] so `generate_bundle` and `get_bundle_manifest` run in-process.
    pub fn with_bundles(mut self, bundles: BundleManager) -> Self {
        self.bundles = Some(bundles);
        self
    }

    /// Attach an [`ArtefactManager`] so artefact/snapshot/mount methods run in-process.
    pub fn with_artefacts(mut self, artefacts: ArtefactManager) -> Self {
        self.artefacts = Some(artefacts);
        self
    }

    /// Attach a [`StorageCatalogueContract`] and [`crate::config::ScratchConfig`]
    /// so `storage_contract` and `resolve_scratch_contract` run in-process.
    pub fn with_contracts(
        mut self,
        storage_contract: StorageCatalogueContract,
        scratch_config: crate::config::ScratchConfig,
    ) -> Self {
        self.storage_contract = Some(storage_contract);
        self.scratch_config = scratch_config;
        self
    }

    /// Attach an [`ExternalMountRegistry`] and optional [`FileDeckClient`] so
    /// external mount operations run in-process.
    pub fn with_external_mounts(
        mut self,
        registry: ExternalMountRegistry,
        filedeck: Option<FileDeckClient>,
    ) -> Self {
        self.external_mounts = Some(registry);
        self.filedeck = filedeck;
        self
    }
}

#[async_trait]
impl DepotClient for EmbeddedDepotClient {
    async fn status(&self) -> Result<NodeStatus> {
        Ok((self.status_fn)())
    }

    async fn list_mirrors(
        &self,
        forge_filter: Option<&str>,
        owner_filter: Option<&str>,
    ) -> Result<Vec<MirrorStatus>> {
        let forge_f = forge_filter.map(str::trim).filter(|s| !s.is_empty());
        let owner_f = owner_filter.map(str::trim).filter(|s| !s.is_empty());
        let all = self.mirrors.list_mirrors().await?;
        Ok(all
            .into_iter()
            .filter(|m| forge_f.is_none_or(|f| m.repo.forge == f))
            .filter(|m| owner_f.is_none_or(|o| m.org == o))
            .collect())
    }

    async fn sync_mirror(&self, params: &MirrorSyncParams) -> Result<MirrorSyncResult> {
        let forge = params.forge.as_deref().unwrap_or("git");
        let repo_id = RepoId::new(forge, &params.org, &params.repo)?;
        self.mirrors.layout().bare_path_for(&repo_id)?;
        let status = match params.upstream_url.as_deref() {
            Some(url) if !url.trim().is_empty() => self.mirrors.sync_repo(&repo_id, url).await?,
            _ => self.mirrors.sync_existing_repo(&repo_id).await?,
        };
        let head = status.head_sha.as_deref().unwrap_or("unborn");
        Ok(MirrorSyncResult {
            accepted: true,
            message: format!("synced {repo_id} at {head}"),
            status: Some(status),
        })
    }

    async fn create_worktree(&self, params: &CreateWorktreeParams) -> Result<WorktreeInfo> {
        self.worktrees
            .create_worktree(
                &params.org,
                &params.repo,
                &params.task,
                &params.branch,
                &params.base_ref,
            )
            .await
    }

    async fn finish_worktree(
        &self,
        org: &str,
        repo: &str,
        task: &str,
        force: bool,
    ) -> Result<FinishWorktreeResult> {
        self.worktrees
            .finish_worktree(org, repo, task, force)
            .await?;
        Ok(FinishWorktreeResult {
            removed: true,
            message: format!("removed worktree '{org}/{task}/{repo}'"),
        })
    }

    async fn list_worktrees(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<WorktreeInfo>> {
        self.worktrees.list_worktrees(org_filter, repo_filter).await
    }

    async fn sweep_worktrees(&self, max_age_secs: u64, dry_run: bool) -> Result<SweepReport> {
        self.worktrees.sweep_worktrees(max_age_secs, dry_run).await
    }

    async fn list_icons(&self, prefix: Option<&str>) -> Result<Vec<IconAsset>> {
        let manifest = self.icons.manifest(prefix)?;
        Ok(manifest.icons)
    }

    async fn cache_stats(&self) -> Result<CacheStats> {
        let cargo = self.cargo_cache.stats().await?;
        let npm = self.npm_cache.stats().await?;
        let oci = self.oci_cache.stats().await?;
        Ok(CacheStats {
            entries: cargo.entries,
            stored_bytes: cargo.stored_bytes,
            hits: cargo.hits + npm.hits + oci.hits,
            misses: cargo.misses + npm.misses + oci.misses,
            revalidated: cargo.revalidated + npm.revalidated + oci.revalidated,
            stale: cargo.stale + npm.stale + oci.stale,
            errors: cargo.errors + npm.errors + oci.errors,
        })
    }

    async fn cache_evict(&self, max_bytes: Option<u64>) -> Result<EvictionReport> {
        let limit = max_bytes.or(self.default_cache_max_bytes);
        self.cargo_cache.store().evict_lru(limit).await
    }

    async fn trigger_backup(
        &self,
        forge: Option<&str>,
        org: &str,
        repo: &str,
        git_ref: Option<&str>,
    ) -> Result<BackupManifest> {
        let repo_id = RepoId::new(forge.unwrap_or("git"), org, repo)?;
        self.backups.backup_repo(&repo_id, git_ref).await
    }

    async fn list_backups(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<BackupManifest>> {
        self.backups.list_backups(org_filter, repo_filter).await
    }

    async fn generate_bundle(
        &self,
        org: &str,
        repo: &str,
        force_base: bool,
    ) -> Result<BundleManifest> {
        let bundles = self.bundles.as_ref().ok_or_else(|| {
            DepotError::Internal("BundleManager is not attached to EmbeddedDepotClient".into())
        })?;
        bundles.generate_bundle(org, repo, force_base).await
    }

    async fn get_bundle_manifest(&self, org: &str, repo: &str) -> Result<BundleManifest> {
        let bundles = self.bundles.as_ref().ok_or_else(|| {
            DepotError::Internal("BundleManager is not attached to EmbeddedDepotClient".into())
        })?;
        bundles
            .get_manifest(org, repo)
            .await?
            .ok_or_else(|| DepotError::NotFound(format!("no bundle manifest for '{org}/{repo}'")))
    }

    async fn list_artefacts(
        &self,
        namespace: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<ArtefactObjectMeta>> {
        let artefacts = self.artefacts.as_ref().ok_or_else(|| {
            DepotError::Internal("ArtefactManager is not attached to EmbeddedDepotClient".into())
        })?;
        artefacts.list_objects(namespace, prefix).await
    }

    async fn put_artefact(
        &self,
        namespace: &str,
        key: &str,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> Result<ArtefactObjectMeta> {
        let artefacts = self.artefacts.as_ref().ok_or_else(|| {
            DepotError::Internal("ArtefactManager is not attached to EmbeddedDepotClient".into())
        })?;
        artefacts
            .put_object(namespace, key, bytes, content_type)
            .await
    }

    async fn get_artefact(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<(Vec<u8>, ArtefactObjectMeta)> {
        let artefacts = self.artefacts.as_ref().ok_or_else(|| {
            DepotError::Internal("ArtefactManager is not attached to EmbeddedDepotClient".into())
        })?;
        artefacts.get_object(namespace, key).await
    }

    async fn create_artefact_snapshot(
        &self,
        req: &CreateSnapshotRequest,
    ) -> Result<ArtefactSnapshotManifest> {
        let artefacts = self.artefacts.as_ref().ok_or_else(|| {
            DepotError::Internal("ArtefactManager is not attached to EmbeddedDepotClient".into())
        })?;
        artefacts.create_snapshot(req.clone()).await
    }

    async fn restore_artefact_snapshot(
        &self,
        namespace: &str,
        snapshot_id: &str,
        target_dir: &Path,
    ) -> Result<RestoreSnapshotReport> {
        let artefacts = self.artefacts.as_ref().ok_or_else(|| {
            DepotError::Internal("ArtefactManager is not attached to EmbeddedDepotClient".into())
        })?;
        artefacts
            .restore_snapshot(namespace, snapshot_id, target_dir)
            .await
    }

    async fn resolve_artefact_mount(
        &self,
        req: &ResolveArtefactMountRequest,
    ) -> Result<ArtefactMountPlan> {
        let artefacts = self.artefacts.as_ref().ok_or_else(|| {
            DepotError::Internal("ArtefactManager is not attached to EmbeddedDepotClient".into())
        })?;
        artefacts.resolve_mount(req.clone())
    }

    async fn storage_contract(&self) -> Result<StorageCatalogueContract> {
        Ok(self
            .storage_contract
            .clone()
            .unwrap_or_else(|| canonical_storage_catalogue(&crate::config::Config::default())))
    }

    async fn resolve_scratch_contract(
        &self,
        req: &ResolveScratchRequest,
    ) -> Result<EphemeralScratchContract> {
        resolve_scratch_contract(&self.scratch_config, req.clone())
    }

    async fn list_external_mounts(&self) -> Result<Vec<ExternalMountSpec>> {
        let reg = self.external_mounts.as_ref().ok_or_else(|| {
            DepotError::Internal(
                "ExternalMountRegistry is not attached to EmbeddedDepotClient".into(),
            )
        })?;
        Ok(reg.list())
    }

    async fn register_external_mount(&self, spec: ExternalMountSpec) -> Result<ExternalMountSpec> {
        let reg = self.external_mounts.as_ref().ok_or_else(|| {
            DepotError::Internal(
                "ExternalMountRegistry is not attached to EmbeddedDepotClient".into(),
            )
        })?;
        reg.register(spec)
    }

    async fn plan_external_mount(
        &self,
        mount_id: &str,
        caller: &crate::project_access::ProjectAccessCaller,
        operation: Option<crate::project_access::ProjectAccessOperation>,
    ) -> Result<ExternalMountPlan> {
        let reg = self.external_mounts.as_ref().ok_or_else(|| {
            DepotError::Internal(
                "ExternalMountRegistry is not attached to EmbeddedDepotClient".into(),
            )
        })?;
        reg.plan_for_caller(mount_id, caller, operation)
    }

    async fn list_external_mount_dir(
        &self,
        mount_id: &str,
        subpath: &str,
    ) -> Result<serde_json::Value> {
        let reg = self.external_mounts.as_ref().ok_or_else(|| {
            DepotError::Internal(
                "ExternalMountRegistry is not attached to EmbeddedDepotClient".into(),
            )
        })?;
        let spec = reg.get(mount_id).ok_or_else(|| {
            DepotError::NotFound(format!("external mount '{mount_id}' not found"))
        })?;
        match spec.driver {
            ExternalMountDriver::HostBind => host_bind_list_dir(&spec.source_path, subpath).await,
            ExternalMountDriver::FiledeckEmbedded => {
                let target = resolve_confined_subpath(&spec.source_path, subpath)?;
                let fd = if let Some(ref url) = spec.filedeck_url {
                    FileDeckClient::new(url.clone(), None)
                } else {
                    self.filedeck.clone().ok_or_else(|| {
                        DepotError::Config(
                            "no FileDeck URL configured for filedeck_embedded mount".into(),
                        )
                    })?
                };
                fd.list_dir(&spec.node, &target).await
            }
            other => Err(DepotError::Config(format!(
                "directory listing is not supported directly for driver {other:?}"
            ))),
        }
    }

    async fn stat_external_mount_path(
        &self,
        mount_id: &str,
        subpath: &str,
    ) -> Result<serde_json::Value> {
        let reg = self.external_mounts.as_ref().ok_or_else(|| {
            DepotError::Internal(
                "ExternalMountRegistry is not attached to EmbeddedDepotClient".into(),
            )
        })?;
        let spec = reg.get(mount_id).ok_or_else(|| {
            DepotError::NotFound(format!("external mount '{mount_id}' not found"))
        })?;
        match spec.driver {
            ExternalMountDriver::HostBind => host_bind_stat_path(&spec.source_path, subpath).await,
            ExternalMountDriver::FiledeckEmbedded => {
                let target = resolve_confined_subpath(&spec.source_path, subpath)?;
                let fd = if let Some(ref url) = spec.filedeck_url {
                    FileDeckClient::new(url.clone(), None)
                } else {
                    self.filedeck.clone().ok_or_else(|| {
                        DepotError::Config(
                            "no FileDeck URL configured for filedeck_embedded mount".into(),
                        )
                    })?
                };
                fd.stat_path(&spec.node, &target).await
            }
            other => Err(DepotError::Config(format!(
                "stat is not supported directly for driver {other:?}"
            ))),
        }
    }
}

/// Typed async HTTP client for an `agent-depot` node.
#[derive(Debug, Clone)]
pub struct DepotHttpClient {
    base_url: String,
    http: reqwest::Client,
}

impl DepotHttpClient {
    /// Create a new HTTP client targeting `base_url` (e.g. `http://127.0.0.1:8080`).
    pub fn new(base_url: impl Into<String>) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        Self {
            base_url,
            http: reqwest::Client::new(),
        }
    }

    /// Create a new HTTP client using a caller-supplied [`reqwest::Client`].
    pub fn with_client(base_url: impl Into<String>, http: reqwest::Client) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        Self { base_url, http }
    }

    /// Query `GET /healthz`.
    pub async fn healthz(&self) -> Result<ProbeResponse> {
        let resp = self
            .http
            .get(format!("{}/healthz", self.base_url))
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Query `GET /readyz`, returning `Ok(true)` on 200 and `Ok(false)` on 503.
    pub async fn readyz(&self) -> Result<bool> {
        let resp = self
            .http
            .get(format!("{}/readyz", self.base_url))
            .send()
            .await?;
        let status = resp.status();
        if status.is_success() {
            Ok(true)
        } else if status.as_u16() == 503 {
            Ok(false)
        } else {
            let body = resp.text().await.unwrap_or_default();
            Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            })
        }
    }

    /// Query `GET /metrics` and return the raw Prometheus text exposition payload.
    pub async fn metrics(&self) -> Result<String> {
        let resp = self
            .http
            .get(format!("{}/metrics", self.base_url))
            .send()
            .await?;
        let status = resp.status();
        let body = resp.text().await?;
        if !status.is_success() {
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(body)
    }

    /// Query `GET /v1/status`.
    pub async fn status(&self) -> Result<NodeStatus> {
        let resp = self
            .http
            .get(format!("{}/v1/status", self.base_url))
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Query `GET /v1/mirrors`.
    pub async fn list_mirrors(
        &self,
        forge_filter: Option<&str>,
        owner_filter: Option<&str>,
    ) -> Result<Vec<MirrorStatus>> {
        let resp = self
            .http
            .get(format!("{}/v1/mirrors", self.base_url))
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        #[derive(Deserialize)]
        struct Envelope {
            mirrors: Vec<MirrorStatus>,
        }
        let forge_f = forge_filter.map(str::trim).filter(|s| !s.is_empty());
        let owner_f = owner_filter.map(str::trim).filter(|s| !s.is_empty());
        Ok(resp
            .json::<Envelope>()
            .await?
            .mirrors
            .into_iter()
            .filter(|m| forge_f.is_none_or(|f| m.repo.forge == f))
            .filter(|m| owner_f.is_none_or(|o| m.org == o))
            .collect())
    }

    /// Call `POST /v1/mirrors/{org}/{repo}/sync`.
    pub async fn sync_mirror(&self, params: &MirrorSyncParams) -> Result<MirrorSyncResult> {
        #[derive(Serialize)]
        struct Body<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            upstream_url: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            forge: Option<&'a str>,
        }
        let resp = self
            .http
            .post(format!(
                "{}/v1/mirrors/{}/{}/sync",
                self.base_url, params.org, params.repo
            ))
            .json(&Body {
                upstream_url: params.upstream_url.as_deref(),
                forge: params.forge.as_deref(),
            })
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        let mirror_status: MirrorStatus = resp.json().await?;
        let head = mirror_status.head_sha.as_deref().unwrap_or("unborn");
        Ok(MirrorSyncResult {
            accepted: true,
            message: format!("synced {} at {head}", mirror_status.repo),
            status: Some(mirror_status),
        })
    }

    /// Query `GET /v1/icons/manifest`.
    pub async fn list_icons(&self, prefix: Option<&str>) -> Result<Vec<IconAsset>> {
        let mut req = self
            .http
            .get(format!("{}/v1/icons/manifest", self.base_url));
        if let Some(p) = prefix.filter(|s| !s.is_empty()) {
            req = req.query(&[("prefix", p)]);
        }
        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        #[derive(Deserialize)]
        struct Envelope {
            icons: Vec<IconAsset>,
        }
        Ok(resp.json::<Envelope>().await?.icons)
    }

    /// Query `POST /v1/sync/icons`.
    pub async fn sync_icons(
        &self,
        peers: &[String],
        full_resync: bool,
    ) -> Result<serde_json::Value> {
        #[derive(Serialize)]
        struct Body<'a> {
            peer_ids: &'a [String],
            full_resync: bool,
        }
        let resp = self
            .http
            .post(format!("{}/v1/sync/icons", self.base_url))
            .json(&Body {
                peer_ids: peers,
                full_resync,
            })
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Query `GET /v1/cache/stats`.
    pub async fn cache_stats(&self) -> Result<CacheStats> {
        let resp = self
            .http
            .get(format!("{}/v1/cache/stats", self.base_url))
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `POST /v1/cache/evict`.
    pub async fn cache_evict(&self, max_bytes: Option<u64>) -> Result<EvictionReport> {
        #[derive(Serialize)]
        struct Body {
            #[serde(skip_serializing_if = "Option::is_none")]
            max_bytes: Option<u64>,
        }
        let resp = self
            .http
            .post(format!("{}/v1/cache/evict", self.base_url))
            .json(&Body { max_bytes })
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `POST /v1/backups/{org}/{repo}`.
    pub async fn trigger_backup(
        &self,
        forge: Option<&str>,
        org: &str,
        repo: &str,
        git_ref: Option<&str>,
    ) -> Result<BackupManifest> {
        #[derive(Serialize)]
        struct Body<'a> {
            #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
            git_ref: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            forge: Option<&'a str>,
        }
        let resp = self
            .http
            .post(format!("{}/v1/backups/{org}/{repo}", self.base_url))
            .json(&Body { git_ref, forge })
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `GET /v1/backups` or `GET /v1/backups/{org}/{repo}`.
    pub async fn list_backups(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<BackupManifest>> {
        let url = match (
            org_filter.filter(|s| !s.is_empty()),
            repo_filter.filter(|s| !s.is_empty()),
        ) {
            (Some(o), Some(r)) => format!("{}/v1/backups/{o}/{r}", self.base_url),
            _ => format!("{}/v1/backups", self.base_url),
        };
        let resp = self.http.get(url).send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        #[derive(Deserialize)]
        struct Envelope {
            backups: Vec<BackupManifest>,
        }
        let org_f = org_filter.map(str::trim).filter(|s| !s.is_empty());
        let repo_f = repo_filter.map(str::trim).filter(|s| !s.is_empty());
        Ok(resp
            .json::<Envelope>()
            .await?
            .backups
            .into_iter()
            .filter(|b| org_f.is_none_or(|o| b.org == o))
            .filter(|b| repo_f.is_none_or(|r| b.repo == r))
            .collect())
    }

    /// Call `POST /lfs/{org}/{repo}/objects/verify`.
    pub async fn lfs_verify(&self, org: &str, repo: &str, oid: &str, size: u64) -> Result<()> {
        let resp = self
            .http
            .post(format!("{}/lfs/{org}/{repo}/objects/verify", self.base_url))
            .json(&serde_json::json!({ "oid": oid, "size": size }))
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(())
    }

    /// Query `GET /v1/worktrees`.
    pub async fn list_worktrees(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<WorktreeInfo>> {
        let mut req = self.http.get(format!("{}/v1/worktrees", self.base_url));
        if let Some(org) = org_filter.filter(|s| !s.is_empty()) {
            req = req.query(&[("org", org)]);
        }
        if let Some(repo) = repo_filter.filter(|s| !s.is_empty()) {
            req = req.query(&[("repo", repo)]);
        }
        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        #[derive(Deserialize)]
        struct Envelope {
            worktrees: Vec<WorktreeInfo>,
        }
        Ok(resp.json::<Envelope>().await?.worktrees)
    }

    /// Call `POST /v1/worktrees`.
    pub async fn create_worktree(&self, params: &CreateWorktreeParams) -> Result<WorktreeInfo> {
        let resp = self
            .http
            .post(format!("{}/v1/worktrees", self.base_url))
            .json(params)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `DELETE /v1/worktrees/{org}/{task}/{repo}`.
    pub async fn finish_worktree(
        &self,
        org: &str,
        task: &str,
        repo: &str,
        force: bool,
    ) -> Result<FinishWorktreeResult> {
        let mut req = self.http.delete(format!(
            "{}/v1/worktrees/{org}/{task}/{repo}",
            self.base_url
        ));
        if force {
            req = req.query(&[("force", "true")]);
        }
        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `POST /v1/bundles/{org}/{repo}`.
    pub async fn generate_bundle(
        &self,
        org: &str,
        repo: &str,
        force_base: bool,
    ) -> Result<BundleManifest> {
        let mut req = self
            .http
            .post(format!("{}/v1/bundles/{org}/{repo}", self.base_url));
        if force_base {
            req = req.query(&[("force_base", "true")]);
        }
        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `GET /v1/bundles/{org}/{repo}/manifest?format=json`.
    pub async fn get_bundle_manifest(&self, org: &str, repo: &str) -> Result<BundleManifest> {
        let resp = self
            .http
            .get(format!(
                "{}/v1/bundles/{org}/{repo}/manifest",
                self.base_url
            ))
            .query(&[("format", "json")])
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `GET /v1/bundles/{org}/{repo}/manifest` and return the Git INI `bundle-uri` list.
    pub async fn get_bundle_list_ini(&self, org: &str, repo: &str) -> Result<String> {
        let resp = self
            .http
            .get(format!(
                "{}/v1/bundles/{org}/{repo}/manifest",
                self.base_url
            ))
            .send()
            .await?;
        let status = resp.status();
        let body = resp.text().await?;
        if !status.is_success() {
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(body)
    }

    /// Call `POST /v1/worktrees/sweep`.
    pub async fn sweep_worktrees(&self, max_age_secs: u64, dry_run: bool) -> Result<SweepReport> {
        #[derive(Serialize)]
        struct SweepBody {
            max_age_secs: u64,
            dry_run: bool,
        }
        let resp = self
            .http
            .post(format!("{}/v1/worktrees/sweep", self.base_url))
            .json(&SweepBody {
                max_age_secs,
                dry_run,
            })
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `GET /v1/artefacts/{namespace}`.
    pub async fn list_artefacts(
        &self,
        namespace: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<ArtefactObjectMeta>> {
        let mut req = self
            .http
            .get(format!("{}/v1/artefacts/{namespace}", self.base_url));
        if let Some(p) = prefix.filter(|s| !s.is_empty()) {
            req = req.query(&[("prefix", p)]);
        }
        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        #[derive(Deserialize)]
        struct Envelope {
            objects: Vec<ArtefactObjectMeta>,
        }
        Ok(resp.json::<Envelope>().await?.objects)
    }

    /// Call `PUT /v1/artefacts/{namespace}/{key}`.
    pub async fn put_artefact(
        &self,
        namespace: &str,
        key: &str,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> Result<ArtefactObjectMeta> {
        let resp = self
            .http
            .put(format!("{}/v1/artefacts/{namespace}/{key}", self.base_url))
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(bytes)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `GET /v1/artefacts/{namespace}/{key}`.
    pub async fn get_artefact(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<(Vec<u8>, ArtefactObjectMeta)> {
        let resp = self
            .http
            .get(format!("{}/v1/artefacts/{namespace}/{key}", self.base_url))
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        let sha256 = resp
            .headers()
            .get("x-artefact-sha256")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_string();
        let body = resp.bytes().await?.to_vec();
        let size_bytes = body.len() as u64;
        let meta = ArtefactObjectMeta {
            namespace: namespace.to_string(),
            key: key.to_string(),
            sha256,
            size_bytes,
            content_type,
            updated_at: Utc::now(),
        };
        Ok((body, meta))
    }

    /// Call `POST /v1/artefacts/snapshots`.
    pub async fn create_artefact_snapshot(
        &self,
        req: &CreateSnapshotRequest,
    ) -> Result<ArtefactSnapshotManifest> {
        let resp = self
            .http
            .post(format!("{}/v1/artefacts/snapshots", self.base_url))
            .json(req)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `POST /v1/artefacts/snapshots/{namespace}/{snapshot_id}/restore`.
    pub async fn restore_artefact_snapshot(
        &self,
        namespace: &str,
        snapshot_id: &str,
        target_dir: &Path,
    ) -> Result<RestoreSnapshotReport> {
        #[derive(Serialize)]
        struct Body {
            target_dir: PathBuf,
        }
        let resp = self
            .http
            .post(format!(
                "{}/v1/artefacts/snapshots/{namespace}/{snapshot_id}/restore",
                self.base_url
            ))
            .json(&Body {
                target_dir: target_dir.to_path_buf(),
            })
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `POST /v1/artefacts/mounts/resolve`.
    pub async fn resolve_artefact_mount(
        &self,
        req: &ResolveArtefactMountRequest,
    ) -> Result<ArtefactMountPlan> {
        let resp = self
            .http
            .post(format!("{}/v1/artefacts/mounts/resolve", self.base_url))
            .json(req)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `GET /v1/contracts/storage`.
    pub async fn storage_contract(&self) -> Result<StorageCatalogueContract> {
        let resp = self
            .http
            .get(format!("{}/v1/contracts/storage", self.base_url))
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `POST /v1/scratch/contract/resolve`.
    pub async fn resolve_scratch_contract(
        &self,
        req: &ResolveScratchRequest,
    ) -> Result<EphemeralScratchContract> {
        let resp = self
            .http
            .post(format!("{}/v1/scratch/contract/resolve", self.base_url))
            .json(req)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }

    /// Call `POST /v1/contracts/validate-mounts`.
    pub async fn validate_mounts(&self, mounts: &[String]) -> Result<MountValidationResult> {
        #[derive(Serialize)]
        struct Body<'a> {
            mounts: &'a [String],
        }
        let resp = self
            .http
            .post(format!("{}/v1/contracts/validate-mounts", self.base_url))
            .json(&Body { mounts })
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json().await?)
    }
}

#[async_trait]
impl DepotClient for DepotHttpClient {
    async fn status(&self) -> Result<NodeStatus> {
        self.status().await
    }

    async fn list_mirrors(
        &self,
        forge_filter: Option<&str>,
        owner_filter: Option<&str>,
    ) -> Result<Vec<MirrorStatus>> {
        self.list_mirrors(forge_filter, owner_filter).await
    }

    async fn sync_mirror(&self, params: &MirrorSyncParams) -> Result<MirrorSyncResult> {
        self.sync_mirror(params).await
    }

    async fn create_worktree(&self, params: &CreateWorktreeParams) -> Result<WorktreeInfo> {
        self.create_worktree(params).await
    }

    async fn finish_worktree(
        &self,
        org: &str,
        repo: &str,
        task: &str,
        force: bool,
    ) -> Result<FinishWorktreeResult> {
        self.finish_worktree(org, task, repo, force).await
    }

    async fn list_worktrees(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<WorktreeInfo>> {
        self.list_worktrees(org_filter, repo_filter).await
    }

    async fn sweep_worktrees(&self, max_age_secs: u64, dry_run: bool) -> Result<SweepReport> {
        self.sweep_worktrees(max_age_secs, dry_run).await
    }

    async fn list_icons(&self, prefix: Option<&str>) -> Result<Vec<IconAsset>> {
        self.list_icons(prefix).await
    }

    async fn cache_stats(&self) -> Result<CacheStats> {
        self.cache_stats().await
    }

    async fn cache_evict(&self, max_bytes: Option<u64>) -> Result<EvictionReport> {
        self.cache_evict(max_bytes).await
    }

    async fn trigger_backup(
        &self,
        forge: Option<&str>,
        org: &str,
        repo: &str,
        git_ref: Option<&str>,
    ) -> Result<BackupManifest> {
        self.trigger_backup(forge, org, repo, git_ref).await
    }

    async fn list_backups(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<BackupManifest>> {
        self.list_backups(org_filter, repo_filter).await
    }

    async fn generate_bundle(
        &self,
        org: &str,
        repo: &str,
        force_base: bool,
    ) -> Result<BundleManifest> {
        self.generate_bundle(org, repo, force_base).await
    }

    async fn get_bundle_manifest(&self, org: &str, repo: &str) -> Result<BundleManifest> {
        self.get_bundle_manifest(org, repo).await
    }

    async fn list_artefacts(
        &self,
        namespace: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<ArtefactObjectMeta>> {
        self.list_artefacts(namespace, prefix).await
    }

    async fn put_artefact(
        &self,
        namespace: &str,
        key: &str,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> Result<ArtefactObjectMeta> {
        self.put_artefact(namespace, key, bytes, content_type).await
    }

    async fn get_artefact(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<(Vec<u8>, ArtefactObjectMeta)> {
        self.get_artefact(namespace, key).await
    }

    async fn create_artefact_snapshot(
        &self,
        req: &CreateSnapshotRequest,
    ) -> Result<ArtefactSnapshotManifest> {
        self.create_artefact_snapshot(req).await
    }

    async fn restore_artefact_snapshot(
        &self,
        namespace: &str,
        snapshot_id: &str,
        target_dir: &Path,
    ) -> Result<RestoreSnapshotReport> {
        self.restore_artefact_snapshot(namespace, snapshot_id, target_dir)
            .await
    }

    async fn resolve_artefact_mount(
        &self,
        req: &ResolveArtefactMountRequest,
    ) -> Result<ArtefactMountPlan> {
        self.resolve_artefact_mount(req).await
    }

    async fn storage_contract(&self) -> Result<StorageCatalogueContract> {
        self.storage_contract().await
    }

    async fn resolve_scratch_contract(
        &self,
        req: &ResolveScratchRequest,
    ) -> Result<EphemeralScratchContract> {
        self.resolve_scratch_contract(req).await
    }
}

/// Typed async gRPC client for `agent_depot.v1.DepotService`.
#[derive(Debug, Clone)]
pub struct DepotGrpcClient {
    inner: DepotServiceClient<Channel>,
}

impl DepotGrpcClient {
    /// Connect to an `agent-depot` gRPC endpoint (e.g. `http://127.0.0.1:9090`).
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self> {
        let inner = DepotServiceClient::connect(endpoint.into()).await?;
        Ok(Self { inner })
    }

    /// Call `DepotService::GetStatus` and convert into a typed [`NodeStatus`].
    pub async fn get_status(&mut self) -> Result<NodeStatus> {
        let resp: GetStatusResponse = self
            .inner
            .get_status(GetStatusRequest {})
            .await?
            .into_inner();
        let sync_mode: SyncMode = resp.sync_mode.parse().unwrap_or_default();
        Ok(NodeStatus {
            node_id: resp.node_id,
            version: resp.version,
            sync_mode,
            ready: resp.ready,
            uptime_seconds: resp.uptime_seconds,
            http_addr: resp.http_addr,
            grpc_addr: resp.grpc_addr,
        })
    }

    /// Call `DepotService::ListMirrors`.
    pub async fn list_mirrors(
        &mut self,
        forge_filter: Option<String>,
        owner_filter: Option<String>,
    ) -> Result<ListMirrorsResponse> {
        let resp = self
            .inner
            .list_mirrors(ListMirrorsRequest {
                forge_filter: forge_filter.unwrap_or_default(),
                owner_filter: owner_filter.unwrap_or_default(),
            })
            .await?
            .into_inner();
        Ok(resp)
    }

    /// Call `DepotService::TriggerMirrorSync`.
    pub async fn trigger_mirror_sync(
        &mut self,
        repo: &RepoId,
        force: bool,
    ) -> Result<TriggerMirrorSyncResponse> {
        let resp = self
            .inner
            .trigger_mirror_sync(TriggerMirrorSyncRequest {
                repo: Some(agent_depot_proto::v1::RepoId {
                    forge: repo.forge.clone(),
                    owner: repo.owner.clone(),
                    name: repo.name.clone(),
                }),
                force,
            })
            .await?
            .into_inner();
        Ok(resp)
    }

    /// Call `DepotService::GetIconManifest`.
    pub async fn get_icon_manifest(
        &mut self,
        prefix: Option<String>,
    ) -> Result<GetIconManifestResponse> {
        let resp = self
            .inner
            .get_icon_manifest(GetIconManifestRequest {
                prefix: prefix.unwrap_or_default(),
            })
            .await?
            .into_inner();
        Ok(resp)
    }

    /// Call `DepotService::GetIconBlob`.
    pub async fn get_icon_blob(&mut self, id: impl Into<String>) -> Result<GetIconBlobResponse> {
        let resp = self
            .inner
            .get_icon_blob(GetIconBlobRequest { id: id.into() })
            .await?
            .into_inner();
        Ok(resp)
    }

    /// Call `DepotService::SyncPeers`.
    pub async fn sync_peers(
        &mut self,
        peer_ids: Vec<String>,
        full_resync: bool,
    ) -> Result<SyncPeersResponse> {
        let resp = self
            .inner
            .sync_peers(SyncPeersRequest {
                peer_ids,
                full_resync,
            })
            .await?
            .into_inner();
        Ok(resp)
    }

    /// Call `DepotService::CreateWorktree`.
    pub async fn create_worktree(
        &mut self,
        params: &CreateWorktreeParams,
    ) -> Result<CreateWorktreeResponse> {
        let resp = self
            .inner
            .create_worktree(CreateWorktreeRequest {
                org: params.org.clone(),
                repo: params.repo.clone(),
                task: params.task.clone(),
                branch: params.branch.clone(),
                base_ref: params.base_ref.clone(),
            })
            .await?
            .into_inner();
        Ok(resp)
    }

    /// Call `DepotService::ListWorktrees`.
    pub async fn list_worktrees(
        &mut self,
        org_filter: Option<String>,
        repo_filter: Option<String>,
    ) -> Result<ListWorktreesResponse> {
        let resp = self
            .inner
            .list_worktrees(ListWorktreesRequest {
                org_filter: org_filter.unwrap_or_default(),
                repo_filter: repo_filter.unwrap_or_default(),
            })
            .await?
            .into_inner();
        Ok(resp)
    }

    /// Call `DepotService::FinishWorktree`.
    pub async fn finish_worktree(
        &mut self,
        org: impl Into<String>,
        repo: impl Into<String>,
        task: impl Into<String>,
        force: bool,
    ) -> Result<FinishWorktreeResponse> {
        let resp = self
            .inner
            .finish_worktree(FinishWorktreeRequest {
                org: org.into(),
                repo: repo.into(),
                task: task.into(),
                force,
            })
            .await?
            .into_inner();
        Ok(resp)
    }

    /// Call `DepotService::SweepWorktrees`.
    pub async fn sweep_worktrees(
        &mut self,
        max_age_secs: u64,
        dry_run: bool,
    ) -> Result<SweepWorktreesResponse> {
        let resp = self
            .inner
            .sweep_worktrees(SweepWorktreesRequest {
                max_age_secs,
                dry_run,
            })
            .await?
            .into_inner();
        Ok(resp)
    }

    /// Call `DepotService::GetCacheStats`.
    pub async fn get_cache_stats(&mut self) -> Result<CacheStats> {
        let resp = self
            .inner
            .get_cache_stats(GetCacheStatsRequest {})
            .await?
            .into_inner();
        Ok(CacheStats {
            entries: resp.entries,
            stored_bytes: resp.stored_bytes,
            hits: resp.hits,
            misses: resp.misses,
            revalidated: resp.revalidated,
            stale: resp.stale,
            errors: resp.errors,
        })
    }

    /// Call `DepotService::EvictCache`.
    pub async fn evict_cache(&mut self, max_bytes: Option<u64>) -> Result<EvictionReport> {
        let resp = self
            .inner
            .evict_cache(EvictCacheRequest {
                has_max_bytes: max_bytes.is_some(),
                max_bytes: max_bytes.unwrap_or(0),
            })
            .await?
            .into_inner();
        Ok(EvictionReport {
            evicted_entries: resp.evicted_entries,
            freed_bytes: resp.evicted_bytes,
            remaining_entries: resp.remaining_entries,
            remaining_bytes: resp.remaining_bytes,
        })
    }

    /// Call `DepotService::TriggerBackup`.
    pub async fn trigger_backup(
        &mut self,
        forge: Option<String>,
        org: impl Into<String>,
        repo: impl Into<String>,
        git_ref: Option<String>,
    ) -> Result<BackupManifest> {
        let resp = self
            .inner
            .trigger_backup(TriggerBackupRequest {
                forge: forge.unwrap_or_default(),
                org: org.into(),
                repo: repo.into(),
                git_ref: git_ref.unwrap_or_default(),
            })
            .await?
            .into_inner();
        let msg = resp
            .manifest
            .ok_or_else(|| DepotError::Internal("TriggerBackup returned empty manifest".into()))?;
        Ok(backup_manifest_from_proto(msg))
    }

    /// Call `DepotService::ListBackups`.
    pub async fn list_backups(
        &mut self,
        org_filter: Option<String>,
        repo_filter: Option<String>,
    ) -> Result<Vec<BackupManifest>> {
        let resp = self
            .inner
            .list_backups(ListBackupsRequest {
                org_filter: org_filter.unwrap_or_default(),
                repo_filter: repo_filter.unwrap_or_default(),
            })
            .await?
            .into_inner();
        Ok(resp
            .backups
            .into_iter()
            .map(backup_manifest_from_proto)
            .collect())
    }

    /// Call `DepotService::GenerateBundle`.
    pub async fn generate_bundle(
        &mut self,
        org: impl Into<String>,
        repo: impl Into<String>,
        force_base: bool,
    ) -> Result<BundleManifest> {
        let resp = self
            .inner
            .generate_bundle(GenerateBundleRequest {
                org: org.into(),
                repo: repo.into(),
                force_base,
            })
            .await?
            .into_inner();
        let msg = resp
            .manifest
            .ok_or_else(|| DepotError::Internal("GenerateBundle returned empty manifest".into()))?;
        Ok(bundle_manifest_from_proto(msg))
    }

    /// Call `DepotService::GetBundleManifest`.
    pub async fn get_bundle_manifest(
        &mut self,
        org: impl Into<String>,
        repo: impl Into<String>,
    ) -> Result<BundleManifest> {
        let resp = self
            .inner
            .get_bundle_manifest(GetBundleManifestRequest {
                org: org.into(),
                repo: repo.into(),
            })
            .await?
            .into_inner();
        let msg = resp.manifest.ok_or_else(|| {
            DepotError::Internal("GetBundleManifest returned empty manifest".into())
        })?;
        Ok(bundle_manifest_from_proto(msg))
    }
}

#[async_trait]
impl DepotClient for DepotGrpcClient {
    async fn status(&self) -> Result<NodeStatus> {
        let mut this = self.clone();
        this.get_status().await
    }

    async fn list_mirrors(
        &self,
        forge_filter: Option<&str>,
        owner_filter: Option<&str>,
    ) -> Result<Vec<MirrorStatus>> {
        let mut this = self.clone();
        let resp = DepotGrpcClient::list_mirrors(
            &mut this,
            forge_filter.map(ToOwned::to_owned),
            owner_filter.map(ToOwned::to_owned),
        )
        .await?;
        Ok(resp
            .mirrors
            .into_iter()
            .filter_map(|m| {
                let r = m.repo?;
                let state = match m.state.as_str() {
                    "syncing" => MirrorState::Syncing,
                    "ready" => MirrorState::Ready,
                    "failed" => MirrorState::Failed,
                    _ => MirrorState::Pending,
                };
                let last_synced_at = if m.last_synced_at.is_empty() {
                    None
                } else {
                    DateTime::parse_from_rfc3339(&m.last_synced_at)
                        .ok()
                        .map(|d| d.with_timezone(&Utc))
                };
                Some(MirrorStatus {
                    repo: RepoId {
                        forge: r.forge,
                        owner: r.owner.clone(),
                        name: r.name.clone(),
                    },
                    org: r.owner,
                    repo_name: r.name,
                    state,
                    default_branch: None,
                    head_sha: None,
                    last_synced_at,
                    last_error: if m.last_error.is_empty() {
                        None
                    } else {
                        Some(m.last_error)
                    },
                    size_bytes: m.size_bytes,
                    bare_path: Default::default(),
                    base_path: Default::default(),
                })
            })
            .collect())
    }

    async fn sync_mirror(&self, params: &MirrorSyncParams) -> Result<MirrorSyncResult> {
        let mut this = self.clone();
        let repo_id = RepoId::new(
            params.forge.as_deref().unwrap_or("git"),
            &params.org,
            &params.repo,
        )?;
        let resp = this.trigger_mirror_sync(&repo_id, params.force).await?;
        Ok(MirrorSyncResult {
            accepted: resp.accepted,
            message: resp.message,
            status: None,
        })
    }

    async fn create_worktree(&self, params: &CreateWorktreeParams) -> Result<WorktreeInfo> {
        let mut this = self.clone();
        let resp = DepotGrpcClient::create_worktree(&mut this, params).await?;
        let wt = resp
            .worktree
            .ok_or_else(|| DepotError::Internal("CreateWorktree returned empty worktree".into()))?;
        Ok(worktree_from_proto(wt))
    }

    async fn finish_worktree(
        &self,
        org: &str,
        repo: &str,
        task: &str,
        force: bool,
    ) -> Result<FinishWorktreeResult> {
        let mut this = self.clone();
        let resp = DepotGrpcClient::finish_worktree(&mut this, org, repo, task, force).await?;
        Ok(FinishWorktreeResult {
            removed: resp.removed,
            message: resp.message,
        })
    }

    async fn list_worktrees(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<WorktreeInfo>> {
        let mut this = self.clone();
        let resp = DepotGrpcClient::list_worktrees(
            &mut this,
            org_filter.map(ToOwned::to_owned),
            repo_filter.map(ToOwned::to_owned),
        )
        .await?;
        Ok(resp
            .worktrees
            .into_iter()
            .map(worktree_from_proto)
            .collect())
    }

    async fn sweep_worktrees(&self, max_age_secs: u64, dry_run: bool) -> Result<SweepReport> {
        let mut this = self.clone();
        let resp = DepotGrpcClient::sweep_worktrees(&mut this, max_age_secs, dry_run).await?;
        Ok(SweepReport {
            dry_run: resp.dry_run,
            swept: resp
                .swept
                .into_iter()
                .map(|s| SweptWorktree {
                    org: s.org,
                    repo: s.repo,
                    task: s.task,
                    path: s.path.into(),
                    reason: s.reason,
                })
                .collect(),
            skipped: resp
                .skipped
                .into_iter()
                .map(|s| SkippedWorktree {
                    org: s.org,
                    repo: s.repo,
                    task: s.task,
                    path: s.path.into(),
                    reason: s.reason,
                })
                .collect(),
        })
    }

    async fn list_icons(&self, prefix: Option<&str>) -> Result<Vec<IconAsset>> {
        let mut this = self.clone();
        let resp = this
            .get_icon_manifest(prefix.map(ToOwned::to_owned))
            .await?;
        Ok(resp
            .icons
            .into_iter()
            .map(|a| IconAsset {
                id: a.id,
                content_type: a.content_type,
                sha256: a.sha256,
                size_bytes: a.size_bytes,
                updated_at: DateTime::parse_from_rfc3339(&a.updated_at)
                    .map(|d| d.with_timezone(&Utc))
                    .unwrap_or_else(|_| Utc::now()),
            })
            .collect())
    }

    async fn cache_stats(&self) -> Result<CacheStats> {
        let mut this = self.clone();
        this.get_cache_stats().await
    }

    async fn cache_evict(&self, max_bytes: Option<u64>) -> Result<EvictionReport> {
        let mut this = self.clone();
        this.evict_cache(max_bytes).await
    }

    async fn trigger_backup(
        &self,
        forge: Option<&str>,
        org: &str,
        repo: &str,
        git_ref: Option<&str>,
    ) -> Result<BackupManifest> {
        let mut this = self.clone();
        DepotGrpcClient::trigger_backup(
            &mut this,
            forge.map(ToOwned::to_owned),
            org,
            repo,
            git_ref.map(ToOwned::to_owned),
        )
        .await
    }

    async fn list_backups(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<BackupManifest>> {
        let mut this = self.clone();
        DepotGrpcClient::list_backups(
            &mut this,
            org_filter.map(ToOwned::to_owned),
            repo_filter.map(ToOwned::to_owned),
        )
        .await
    }

    async fn generate_bundle(
        &self,
        org: &str,
        repo: &str,
        force_base: bool,
    ) -> Result<BundleManifest> {
        let mut this = self.clone();
        DepotGrpcClient::generate_bundle(&mut this, org, repo, force_base).await
    }

    async fn get_bundle_manifest(&self, org: &str, repo: &str) -> Result<BundleManifest> {
        let mut this = self.clone();
        DepotGrpcClient::get_bundle_manifest(&mut this, org, repo).await
    }

    async fn list_artefacts(
        &self,
        _namespace: &str,
        _prefix: Option<&str>,
    ) -> Result<Vec<ArtefactObjectMeta>> {
        Err(DepotError::Internal(
            "artefact operations are currently supported via HTTP or embedded client".into(),
        ))
    }

    async fn put_artefact(
        &self,
        _namespace: &str,
        _key: &str,
        _bytes: Vec<u8>,
        _content_type: &str,
    ) -> Result<ArtefactObjectMeta> {
        Err(DepotError::Internal(
            "artefact operations are currently supported via HTTP or embedded client".into(),
        ))
    }

    async fn get_artefact(
        &self,
        _namespace: &str,
        _key: &str,
    ) -> Result<(Vec<u8>, ArtefactObjectMeta)> {
        Err(DepotError::Internal(
            "artefact operations are currently supported via HTTP or embedded client".into(),
        ))
    }

    async fn create_artefact_snapshot(
        &self,
        _req: &CreateSnapshotRequest,
    ) -> Result<ArtefactSnapshotManifest> {
        Err(DepotError::Internal(
            "artefact operations are currently supported via HTTP or embedded client".into(),
        ))
    }

    async fn restore_artefact_snapshot(
        &self,
        _namespace: &str,
        _snapshot_id: &str,
        _target_dir: &Path,
    ) -> Result<RestoreSnapshotReport> {
        Err(DepotError::Internal(
            "artefact operations are currently supported via HTTP or embedded client".into(),
        ))
    }

    async fn resolve_artefact_mount(
        &self,
        _req: &ResolveArtefactMountRequest,
    ) -> Result<ArtefactMountPlan> {
        Err(DepotError::Internal(
            "artefact operations are currently supported via HTTP or embedded client".into(),
        ))
    }

    async fn storage_contract(&self) -> Result<StorageCatalogueContract> {
        Err(DepotError::Internal(
            "contract operations are currently supported via HTTP or embedded client".into(),
        ))
    }

    async fn resolve_scratch_contract(
        &self,
        _req: &ResolveScratchRequest,
    ) -> Result<EphemeralScratchContract> {
        Err(DepotError::Internal(
            "contract operations are currently supported via HTTP or embedded client".into(),
        ))
    }
}

fn worktree_from_proto(wt: agent_depot_proto::v1::WorktreeInfo) -> WorktreeInfo {
    WorktreeInfo {
        org: wt.org,
        repo: wt.repo,
        task: wt.task,
        path: wt.path.into(),
        branch: wt.branch,
        head_sha: wt.head_sha,
        dirty: wt.dirty,
        age_secs: wt.age_secs,
    }
}

fn backup_manifest_from_proto(m: BackupManifestMsg) -> BackupManifest {
    let created_at = DateTime::parse_from_rfc3339(&m.created_at)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    BackupManifest {
        org: m.org,
        repo: m.repo,
        git_ref: m.git_ref,
        timestamp: m.timestamp,
        created_at,
        sha256: m.sha256,
        size_bytes: m.size_bytes,
        archive_key: m.archive_key,
        manifest_key: m.manifest_key,
        archive_etag: m.archive_etag,
        archive_version_id: if m.archive_version_id.is_empty() {
            None
        } else {
            Some(m.archive_version_id)
        },
    }
}

fn bundle_manifest_from_proto(m: BundleManifestMsg) -> BundleManifest {
    let bundles = m.bundles.into_iter().map(bundle_entry_from_proto).collect();
    BundleManifest {
        org: m.org,
        repo: m.repo,
        version: m.version,
        heuristic: m.heuristic,
        bundles,
    }
}

fn bundle_entry_from_proto(e: BundleEntryMsg) -> BundleEntry {
    let kind = if e.kind == "incremental" {
        BundleKind::Incremental
    } else {
        BundleKind::Base
    };
    let created_at = DateTime::parse_from_rfc3339(&e.created_at)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    let refs = e.refs.into_iter().collect();
    BundleEntry {
        id: e.id,
        kind,
        creation_token: e.creation_token,
        sha256: e.sha256,
        size_bytes: e.size_bytes,
        object_key: e.object_key,
        version_id: if e.version_id.is_empty() {
            None
        } else {
            Some(e.version_id)
        },
        refs,
        created_at,
    }
}

/// Combined typed client supporting both HTTP and gRPC endpoints of an `agent-depot` node.
#[derive(Debug, Clone)]
pub struct DepotNodeClient {
    http: Option<DepotHttpClient>,
    grpc: Option<DepotGrpcClient>,
}

impl DepotNodeClient {
    /// Create a client configured with an HTTP endpoint.
    pub fn from_http(http_base_url: impl Into<String>) -> Self {
        Self {
            http: Some(DepotHttpClient::new(http_base_url)),
            grpc: None,
        }
    }

    /// Create a client connected to a gRPC endpoint.
    pub async fn connect_grpc(grpc_endpoint: impl Into<String>) -> Result<Self> {
        let grpc = DepotGrpcClient::connect(grpc_endpoint).await?;
        Ok(Self {
            http: None,
            grpc: Some(grpc),
        })
    }

    /// Create a client configured with both HTTP and gRPC endpoints.
    pub async fn connect(
        http_base_url: impl Into<String>,
        grpc_endpoint: impl Into<String>,
    ) -> Result<Self> {
        let grpc = DepotGrpcClient::connect(grpc_endpoint).await?;
        Ok(Self {
            http: Some(DepotHttpClient::new(http_base_url)),
            grpc: Some(grpc),
        })
    }

    /// Borrow the HTTP client if configured.
    pub fn http(&self) -> Option<&DepotHttpClient> {
        self.http.as_ref()
    }

    /// Mutably borrow the gRPC client if configured.
    pub fn grpc_mut(&mut self) -> Option<&mut DepotGrpcClient> {
        self.grpc.as_mut()
    }
}
