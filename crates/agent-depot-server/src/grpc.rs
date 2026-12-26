use agent_depot_proto::v1::depot_service_server::{DepotService, DepotServiceServer};
use agent_depot_proto::v1::{
    CreateWorktreeRequest, CreateWorktreeResponse, FinishWorktreeRequest, FinishWorktreeResponse,
    GetIconBlobRequest, GetIconBlobResponse, GetIconManifestRequest, GetIconManifestResponse,
    GetStatusRequest, GetStatusResponse, ListMirrorsRequest, ListMirrorsResponse,
    ListWorktreesRequest, ListWorktreesResponse, SweepWorktreesRequest, SweepWorktreesResponse,
    SyncPeersRequest, SyncPeersResponse, TriggerMirrorSyncRequest, TriggerMirrorSyncResponse,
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
}
