use agent_depot_proto::v1::depot_service_client::DepotServiceClient;
use agent_depot_proto::v1::{
    CreateWorktreeRequest, CreateWorktreeResponse, FinishWorktreeRequest, FinishWorktreeResponse,
    GetIconBlobRequest, GetIconBlobResponse, GetIconManifestRequest, GetIconManifestResponse,
    GetStatusRequest, GetStatusResponse, ListMirrorsRequest, ListMirrorsResponse,
    ListWorktreesRequest, ListWorktreesResponse, SweepWorktreesRequest, SweepWorktreesResponse,
    SyncPeersRequest, SyncPeersResponse, TriggerMirrorSyncRequest, TriggerMirrorSyncResponse,
};
use serde::{Deserialize, Serialize};
use tonic::transport::Channel;

use crate::domain::{NodeStatus, RepoId, SyncMode};
use crate::error::{DepotError, Result};
use crate::worktrees::{CreateWorktreeParams, FinishWorktreeResult, SweepReport, WorktreeInfo};

/// JSON payload returned by `/healthz` and `/readyz`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeResponse {
    pub status: String,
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
}

/// Combined typed client supporting both HTTP and gRPC endpoints of an `agent-depot` node.
#[derive(Debug, Clone)]
pub struct DepotClient {
    http: Option<DepotHttpClient>,
    grpc: Option<DepotGrpcClient>,
}

impl DepotClient {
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
