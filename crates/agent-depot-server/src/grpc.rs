use agent_depot::{BackupManifest, BundleManifest, CacheBackend, CacheStats, DepotError, RepoId};
use agent_depot_proto::v1::depot_service_server::{DepotService, DepotServiceServer};
use agent_depot_proto::v1::{
    BackupManifestMsg, BundleEntryMsg, BundleManifestMsg, CreateWorktreeRequest,
    CreateWorktreeResponse, EvictCacheRequest, EvictCacheResponse, FinishWorktreeRequest,
    FinishWorktreeResponse, GenerateBundleRequest, GenerateBundleResponse,
    GetBundleManifestRequest, GetBundleManifestResponse, GetCacheStatsRequest,
    GetCacheStatsResponse, GetIconBlobRequest, GetIconBlobResponse, GetIconManifestRequest,
    GetIconManifestResponse, GetStatusRequest, GetStatusResponse, ListBackupsRequest,
    ListBackupsResponse, ListMirrorsRequest, ListMirrorsResponse, ListWorktreesRequest,
    ListWorktreesResponse, SweepWorktreesRequest, SweepWorktreesResponse, SyncPeersRequest,
    SyncPeersResponse, TriggerBackupRequest, TriggerBackupResponse, TriggerMirrorSyncRequest,
    TriggerMirrorSyncResponse,
};
use tonic::{Request, Response, Status};

use crate::icons_service::{
    handle_grpc_get_icon_blob, handle_grpc_get_icon_manifest, handle_grpc_sync_peers,
};
use crate::mirrors_service;
use crate::state::AppState;
use crate::worktrees_service;

/// gRPC implementation of `agent_depot.v1.DepotService`.
#[derive(Clone)]
pub struct DepotGrpcService {
    state: AppState,
}

impl DepotGrpcService {
    /// Wrap [`AppState`] in a [`DepotServiceServer`].
    pub fn into_server(state: AppState) -> DepotServiceServer<Self> {
        DepotServiceServer::new(Self { state })
    }
}

#[tonic::async_trait]
impl DepotService for DepotGrpcService {
    async fn get_status(
        &self,
        _request: Request<GetStatusRequest>,
    ) -> Result<Response<GetStatusResponse>, Status> {
        let status = self.state.status();
        self.state.metrics().record_grpc_request("GetStatus", "OK");
        Ok(Response::new(GetStatusResponse {
            node_id: status.node_id,
            version: status.version,
            sync_mode: status.sync_mode.to_string(),
            ready: status.ready,
            uptime_seconds: status.uptime_seconds,
            http_addr: status.http_addr,
            grpc_addr: status.grpc_addr,
        }))
    }

    async fn list_mirrors(
        &self,
        request: Request<ListMirrorsRequest>,
    ) -> Result<Response<ListMirrorsResponse>, Status> {
        let resp = mirrors_service::list_mirrors_grpc(&self.state, request.into_inner())
            .await
            .map_err(|err| *err)?;
        Ok(Response::new(resp))
    }

    async fn trigger_mirror_sync(
        &self,
        request: Request<TriggerMirrorSyncRequest>,
    ) -> Result<Response<TriggerMirrorSyncResponse>, Status> {
        let resp = mirrors_service::trigger_mirror_sync_grpc(&self.state, request.into_inner())
            .await
            .map_err(|err| *err)?;
        Ok(Response::new(resp))
    }

    async fn get_icon_manifest(
        &self,
        request: Request<GetIconManifestRequest>,
    ) -> Result<Response<GetIconManifestResponse>, Status> {
        let prefix = request.into_inner().prefix;
        match handle_grpc_get_icon_manifest(&self.state, &prefix) {
            Ok(resp) => {
                self.state
                    .metrics()
                    .record_grpc_request("GetIconManifest", "OK");
                Ok(Response::new(resp))
            }
            Err(status) => {
                self.state
                    .metrics()
                    .record_grpc_request("GetIconManifest", &format!("{:?}", status.code()));
                Err(*status)
            }
        }
    }

    async fn get_icon_blob(
        &self,
        request: Request<GetIconBlobRequest>,
    ) -> Result<Response<GetIconBlobResponse>, Status> {
        let id = request.into_inner().id;
        match handle_grpc_get_icon_blob(&self.state, &id) {
            Ok(resp) => {
                self.state
                    .metrics()
                    .record_grpc_request("GetIconBlob", "OK");
                Ok(Response::new(resp))
            }
            Err(status) => {
                self.state
                    .metrics()
                    .record_grpc_request("GetIconBlob", &format!("{:?}", status.code()));
                Err(*status)
            }
        }
    }

    async fn sync_peers(
        &self,
        request: Request<SyncPeersRequest>,
    ) -> Result<Response<SyncPeersResponse>, Status> {
        let req = request.into_inner();
        match handle_grpc_sync_peers(&self.state, req.peer_ids, req.full_resync).await {
            Ok(resp) => {
                self.state.metrics().record_grpc_request("SyncPeers", "OK");
                Ok(Response::new(resp))
            }
            Err(status) => {
                self.state
                    .metrics()
                    .record_grpc_request("SyncPeers", &format!("{:?}", status.code()));
                Err(*status)
            }
        }
    }

    async fn create_worktree(
        &self,
        request: Request<CreateWorktreeRequest>,
    ) -> Result<Response<CreateWorktreeResponse>, Status> {
        let resp = worktrees_service::create_worktree_grpc(&self.state, request.into_inner())
            .await
            .map_err(|err| *err)?;
        Ok(Response::new(resp))
    }

    async fn list_worktrees(
        &self,
        request: Request<ListWorktreesRequest>,
    ) -> Result<Response<ListWorktreesResponse>, Status> {
        let resp = worktrees_service::list_worktrees_grpc(&self.state, request.into_inner())
            .await
            .map_err(|err| *err)?;
        Ok(Response::new(resp))
    }

    async fn finish_worktree(
        &self,
        request: Request<FinishWorktreeRequest>,
    ) -> Result<Response<FinishWorktreeResponse>, Status> {
        let resp = worktrees_service::finish_worktree_grpc(&self.state, request.into_inner())
            .await
            .map_err(|err| *err)?;
        Ok(Response::new(resp))
    }

    async fn sweep_worktrees(
        &self,
        request: Request<SweepWorktreesRequest>,
    ) -> Result<Response<SweepWorktreesResponse>, Status> {
        let resp = worktrees_service::sweep_worktrees_grpc(&self.state, request.into_inner())
            .await
            .map_err(|err| *err)?;
        Ok(Response::new(resp))
    }

    async fn get_cache_stats(
        &self,
        _request: Request<GetCacheStatsRequest>,
    ) -> Result<Response<GetCacheStatsResponse>, Status> {
        let cargo = self
            .state
            .cargo_cache()
            .stats()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let npm = self
            .state
            .npm_cache()
            .stats()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let oci = self
            .state
            .oci_cache()
            .stats()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let combined = CacheStats {
            entries: cargo.entries,
            stored_bytes: cargo.stored_bytes,
            hits: cargo.hits + npm.hits + oci.hits,
            misses: cargo.misses + npm.misses + oci.misses,
            revalidated: cargo.revalidated + npm.revalidated + oci.revalidated,
            stale: cargo.stale + npm.stale + oci.stale,
            errors: cargo.errors + npm.errors + oci.errors,
        };
        self.state
            .metrics()
            .set_cache_stored_bytes(combined.stored_bytes);
        self.state
            .metrics()
            .record_grpc_request("GetCacheStats", "OK");
        Ok(Response::new(GetCacheStatsResponse {
            entries: combined.entries,
            stored_bytes: combined.stored_bytes,
            hits: combined.hits,
            misses: combined.misses,
            revalidated: combined.revalidated,
            stale: combined.stale,
            errors: combined.errors,
        }))
    }

    async fn evict_cache(
        &self,
        request: Request<EvictCacheRequest>,
    ) -> Result<Response<EvictCacheResponse>, Status> {
        let req = request.into_inner();
        let max_bytes = if req.has_max_bytes {
            Some(req.max_bytes)
        } else {
            self.state.config().cache.max_bytes
        };
        let report = self
            .state
            .cargo_cache()
            .store()
            .evict_lru(max_bytes)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        self.state
            .metrics()
            .set_cache_stored_bytes(report.remaining_bytes);
        self.state.metrics().record_grpc_request("EvictCache", "OK");
        Ok(Response::new(EvictCacheResponse {
            evicted_entries: report.evicted_entries,
            evicted_bytes: report.freed_bytes,
            remaining_entries: report.remaining_entries,
            remaining_bytes: report.remaining_bytes,
        }))
    }

    async fn trigger_backup(
        &self,
        request: Request<TriggerBackupRequest>,
    ) -> Result<Response<TriggerBackupResponse>, Status> {
        let req = request.into_inner();
        let forge = if req.forge.trim().is_empty() {
            "git"
        } else {
            req.forge.trim()
        };
        let repo_id = RepoId::new(forge, &req.org, &req.repo).map_err(|e| {
            self.state
                .metrics()
                .record_grpc_request("TriggerBackup", "INVALID_ARGUMENT");
            Status::invalid_argument(e.to_string())
        })?;
        let git_ref = if req.git_ref.trim().is_empty() {
            None
        } else {
            Some(req.git_ref.trim())
        };
        match self.state.backups().backup_repo(&repo_id, git_ref).await {
            Ok(manifest) => {
                self.state.metrics().record_backup("manual", "ok");
                self.state
                    .metrics()
                    .record_grpc_request("TriggerBackup", "OK");
                Ok(Response::new(TriggerBackupResponse {
                    manifest: Some(backup_manifest_to_proto(manifest)),
                }))
            }
            Err(err) => {
                self.state.metrics().record_backup("manual", "error");
                let status = match &err {
                    DepotError::InvalidRepoId(_) | DepotError::Backup(_) => {
                        Status::invalid_argument(err.to_string())
                    }
                    DepotError::NotFound(_) => Status::not_found(err.to_string()),
                    _ => Status::internal(err.to_string()),
                };
                self.state
                    .metrics()
                    .record_grpc_request("TriggerBackup", &format!("{:?}", status.code()));
                Err(status)
            }
        }
    }

    async fn list_backups(
        &self,
        request: Request<ListBackupsRequest>,
    ) -> Result<Response<ListBackupsResponse>, Status> {
        let req = request.into_inner();
        let org = (!req.org_filter.trim().is_empty()).then_some(req.org_filter.trim());
        let repo = (!req.repo_filter.trim().is_empty()).then_some(req.repo_filter.trim());
        match self.state.backups().list_backups(org, repo).await {
            Ok(backups) => {
                self.state
                    .metrics()
                    .record_grpc_request("ListBackups", "OK");
                Ok(Response::new(ListBackupsResponse {
                    backups: backups.into_iter().map(backup_manifest_to_proto).collect(),
                }))
            }
            Err(err) => {
                let status = match &err {
                    DepotError::InvalidRepoId(_) | DepotError::Backup(_) => {
                        Status::invalid_argument(err.to_string())
                    }
                    _ => Status::internal(err.to_string()),
                };
                self.state
                    .metrics()
                    .record_grpc_request("ListBackups", &format!("{:?}", status.code()));
                Err(status)
            }
        }
    }

    async fn generate_bundle(
        &self,
        request: Request<GenerateBundleRequest>,
    ) -> Result<Response<GenerateBundleResponse>, Status> {
        let req = request.into_inner();
        match self
            .state
            .bundles()
            .generate_bundle(&req.org, &req.repo, req.force_base)
            .await
        {
            Ok(manifest) => {
                if let Some(latest) = manifest.bundles.last() {
                    self.state.metrics().record_bundle_generated(
                        latest.kind.as_str(),
                        "ok",
                        latest.size_bytes,
                    );
                }
                self.state
                    .metrics()
                    .record_grpc_request("GenerateBundle", "OK");
                Ok(Response::new(GenerateBundleResponse {
                    manifest: Some(bundle_manifest_to_proto(manifest)),
                }))
            }
            Err(err) => {
                let kind = if req.force_base {
                    "base"
                } else {
                    "incremental"
                };
                self.state
                    .metrics()
                    .record_bundle_generated(kind, "error", 0);
                let status = match &err {
                    DepotError::InvalidRepoId(_) => Status::invalid_argument(err.to_string()),
                    DepotError::NotFound(_) => Status::not_found(err.to_string()),
                    _ => Status::internal(err.to_string()),
                };
                self.state
                    .metrics()
                    .record_grpc_request("GenerateBundle", &format!("{:?}", status.code()));
                Err(status)
            }
        }
    }

    async fn get_bundle_manifest(
        &self,
        request: Request<GetBundleManifestRequest>,
    ) -> Result<Response<GetBundleManifestResponse>, Status> {
        let req = request.into_inner();
        match self.state.bundles().get_manifest(&req.org, &req.repo).await {
            Ok(Some(manifest)) => {
                self.state
                    .metrics()
                    .record_grpc_request("GetBundleManifest", "OK");
                Ok(Response::new(GetBundleManifestResponse {
                    manifest: Some(bundle_manifest_to_proto(manifest)),
                }))
            }
            Ok(None) => {
                self.state
                    .metrics()
                    .record_grpc_request("GetBundleManifest", "NOT_FOUND");
                Err(Status::not_found(format!(
                    "no bundle manifest found for '{}/{}'",
                    req.org, req.repo
                )))
            }
            Err(err) => {
                let status = match &err {
                    DepotError::InvalidRepoId(_) => Status::invalid_argument(err.to_string()),
                    _ => Status::internal(err.to_string()),
                };
                self.state
                    .metrics()
                    .record_grpc_request("GetBundleManifest", &format!("{:?}", status.code()));
                Err(status)
            }
        }
    }
}

fn bundle_manifest_to_proto(m: BundleManifest) -> BundleManifestMsg {
    BundleManifestMsg {
        org: m.org,
        repo: m.repo,
        version: m.version,
        heuristic: m.heuristic,
        bundles: m
            .bundles
            .into_iter()
            .map(|e| BundleEntryMsg {
                id: e.id,
                kind: e.kind.as_str().to_string(),
                creation_token: e.creation_token,
                sha256: e.sha256,
                size_bytes: e.size_bytes,
                object_key: e.object_key,
                version_id: e.version_id.unwrap_or_default(),
                refs: e.refs.into_iter().collect(),
                created_at: e.created_at.to_rfc3339(),
            })
            .collect(),
    }
}

fn backup_manifest_to_proto(m: BackupManifest) -> BackupManifestMsg {
    BackupManifestMsg {
        org: m.org,
        repo: m.repo,
        git_ref: m.git_ref,
        timestamp: m.timestamp,
        created_at: m.created_at.to_rfc3339(),
        sha256: m.sha256,
        size_bytes: m.size_bytes,
        archive_key: m.archive_key,
        manifest_key: m.manifest_key,
        archive_etag: m.archive_etag,
        archive_version_id: m.archive_version_id.unwrap_or_default(),
    }
}
