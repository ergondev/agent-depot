use agent_depot::{
    CreateWorktreeParams, DepotError, FinishWorktreeResult, SkippedWorktree, SweepReport,
    SweptWorktree, WorktreeInfo,
};
use agent_depot_proto::v1::{
    CreateWorktreeRequest, CreateWorktreeResponse, FinishWorktreeRequest, FinishWorktreeResponse,
    ListWorktreesRequest, ListWorktreesResponse, SkippedWorktree as ProtoSkippedWorktree,
    SweepWorktreesRequest, SweepWorktreesResponse, SweptWorktree as ProtoSweptWorktree,
    WorktreeInfo as ProtoWorktreeInfo,
};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tonic::Status;

use crate::state::AppState;

/// HTTP JSON response envelope for `GET /v1/worktrees`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListWorktreesHttpResponse {
    pub worktrees: Vec<WorktreeInfo>,
}

/// Optional query parameters for `GET /v1/worktrees`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ListWorktreesQuery {
    pub org: Option<String>,
    pub repo: Option<String>,
}

/// Optional query parameters for `DELETE /v1/worktrees/{org}/{task}/{repo}`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct FinishWorktreeQuery {
    #[serde(default)]
    pub force: bool,
}

/// Optional JSON request body for `POST /v1/worktrees/sweep`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SweepWorktreesHttpRequest {
    #[serde(default)]
    pub max_age_secs: u64,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// Build the HTTP sub-router for worktree lifecycle endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/v1/worktrees",
            get(list_worktrees_http).post(create_worktree_http),
        )
        .route("/v1/worktrees/sweep", post(sweep_worktrees_http))
        .route(
            "/v1/worktrees/{org}/{task}/{repo}",
            delete(finish_worktree_http),
        )
}

async fn refresh_active_gauge(state: &AppState) {
    if let Ok(all) = state.worktrees().list_worktrees(None, None).await {
        state.metrics().set_worktrees_active(all.len());
    }
}

async fn list_worktrees_http(
    State(state): State<AppState>,
    Query(query): Query<ListWorktreesQuery>,
) -> Response {
    let org_filter = query.org.as_deref();
    let repo_filter = query.repo.as_deref();
    match state
        .worktrees()
        .list_worktrees(org_filter, repo_filter)
        .await
    {
        Ok(worktrees) => {
            if org_filter.is_none() && repo_filter.is_none() {
                state.metrics().set_worktrees_active(worktrees.len());
            }
            state.metrics().record_worktree_op("list", "success");
            (
                StatusCode::OK,
                Json(ListWorktreesHttpResponse { worktrees }),
            )
                .into_response()
        }
        Err(err) => {
            state.metrics().record_worktree_op("list", "error");
            depot_error_to_http(err)
        }
    }
}

async fn create_worktree_http(State(state): State<AppState>, body: Bytes) -> Response {
    let params: CreateWorktreeParams = match serde_json::from_slice(&body) {
        Ok(parsed) => parsed,
        Err(err) => {
            state.metrics().record_worktree_op("create", "error");
            return (
                StatusCode::BAD_REQUEST,
                Json(ErrorBody {
                    error: format!("invalid JSON request body: {err}"),
                }),
            )
                .into_response();
        }
    };

    match state
        .worktrees()
        .create_worktree(
            &params.org,
            &params.repo,
            &params.task,
            &params.branch,
            &params.base_ref,
        )
        .await
    {
        Ok(info) => {
            state.metrics().record_worktree_op("create", "success");
            refresh_active_gauge(&state).await;
            (StatusCode::CREATED, Json(info)).into_response()
        }
        Err(err) => {
            state.metrics().record_worktree_op("create", "error");
            depot_error_to_http(err)
        }
    }
}

async fn finish_worktree_http(
    State(state): State<AppState>,
    Path((org, task, repo)): Path<(String, String, String)>,
    Query(query): Query<FinishWorktreeQuery>,
) -> Response {
    match state
        .worktrees()
        .finish_worktree(&org, &repo, &task, query.force)
        .await
    {
        Ok(()) => {
            state.metrics().record_worktree_op("finish", "success");
            refresh_active_gauge(&state).await;
            (
                StatusCode::OK,
                Json(FinishWorktreeResult {
                    removed: true,
                    message: format!("removed worktree {org}/{task}/{repo}"),
                }),
            )
                .into_response()
        }
        Err(err) => {
            state.metrics().record_worktree_op("finish", "error");
            depot_error_to_http(err)
        }
    }
}

async fn sweep_worktrees_http(State(state): State<AppState>, body: Bytes) -> Response {
    let payload: SweepWorktreesHttpRequest = if body.is_empty() {
        SweepWorktreesHttpRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(parsed) => parsed,
            Err(err) => {
                state.metrics().record_worktree_op("sweep", "error");
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ErrorBody {
                        error: format!("invalid JSON request body: {err}"),
                    }),
                )
                    .into_response();
            }
        }
    };

    match state
        .worktrees()
        .sweep_worktrees(payload.max_age_secs, payload.dry_run)
        .await
    {
        Ok(report) => {
            state.metrics().record_worktree_op("sweep", "success");
            if !payload.dry_run {
                refresh_active_gauge(&state).await;
            }
            (StatusCode::OK, Json(report)).into_response()
        }
        Err(err) => {
            state.metrics().record_worktree_op("sweep", "error");
            depot_error_to_http(err)
        }
    }
}

/// Handle gRPC `DepotService::CreateWorktree`.
pub async fn create_worktree_grpc(
    state: &AppState,
    req: CreateWorktreeRequest,
) -> Result<CreateWorktreeResponse, Box<Status>> {
    match state
        .worktrees()
        .create_worktree(&req.org, &req.repo, &req.task, &req.branch, &req.base_ref)
        .await
    {
        Ok(info) => {
            state.metrics().record_worktree_op("create", "success");
            refresh_active_gauge(state).await;
            state.metrics().record_grpc_request("CreateWorktree", "OK");
            Ok(CreateWorktreeResponse {
                worktree: Some(to_proto_worktree_info(info)),
            })
        }
        Err(err) => {
            state.metrics().record_worktree_op("create", "error");
            let grpc_err = depot_error_to_grpc(err);
            state.metrics().record_grpc_request(
                "CreateWorktree",
                &format!("{:?}", grpc_err.code()).to_ascii_uppercase(),
            );
            Err(Box::new(grpc_err))
        }
    }
}

/// Handle gRPC `DepotService::ListWorktrees`.
pub async fn list_worktrees_grpc(
    state: &AppState,
    req: ListWorktreesRequest,
) -> Result<ListWorktreesResponse, Box<Status>> {
    let org_filter = (!req.org_filter.trim().is_empty()).then_some(req.org_filter.trim());
    let repo_filter = (!req.repo_filter.trim().is_empty()).then_some(req.repo_filter.trim());
    match state
        .worktrees()
        .list_worktrees(org_filter, repo_filter)
        .await
    {
        Ok(worktrees) => {
            if org_filter.is_none() && repo_filter.is_none() {
                state.metrics().set_worktrees_active(worktrees.len());
            }
            state.metrics().record_worktree_op("list", "success");
            state.metrics().record_grpc_request("ListWorktrees", "OK");
            Ok(ListWorktreesResponse {
                worktrees: worktrees.into_iter().map(to_proto_worktree_info).collect(),
            })
        }
        Err(err) => {
            state.metrics().record_worktree_op("list", "error");
            let grpc_err = depot_error_to_grpc(err);
            state.metrics().record_grpc_request(
                "ListWorktrees",
                &format!("{:?}", grpc_err.code()).to_ascii_uppercase(),
            );
            Err(Box::new(grpc_err))
        }
    }
}

/// Handle gRPC `DepotService::FinishWorktree`.
pub async fn finish_worktree_grpc(
    state: &AppState,
    req: FinishWorktreeRequest,
) -> Result<FinishWorktreeResponse, Box<Status>> {
    match state
        .worktrees()
        .finish_worktree(&req.org, &req.repo, &req.task, req.force)
        .await
    {
        Ok(()) => {
            state.metrics().record_worktree_op("finish", "success");
            refresh_active_gauge(state).await;
            state.metrics().record_grpc_request("FinishWorktree", "OK");
            Ok(FinishWorktreeResponse {
                removed: true,
                message: format!("removed worktree {}/{}/{}", req.org, req.task, req.repo),
            })
        }
        Err(err) => {
            state.metrics().record_worktree_op("finish", "error");
            let grpc_err = depot_error_to_grpc(err);
            state.metrics().record_grpc_request(
                "FinishWorktree",
                &format!("{:?}", grpc_err.code()).to_ascii_uppercase(),
            );
            Err(Box::new(grpc_err))
        }
    }
}

/// Handle gRPC `DepotService::SweepWorktrees`.
pub async fn sweep_worktrees_grpc(
    state: &AppState,
    req: SweepWorktreesRequest,
) -> Result<SweepWorktreesResponse, Box<Status>> {
    match state
        .worktrees()
        .sweep_worktrees(req.max_age_secs, req.dry_run)
        .await
    {
        Ok(report) => {
            state.metrics().record_worktree_op("sweep", "success");
            if !req.dry_run {
                refresh_active_gauge(state).await;
            }
            state.metrics().record_grpc_request("SweepWorktrees", "OK");
            Ok(to_proto_sweep_response(report))
        }
        Err(err) => {
            state.metrics().record_worktree_op("sweep", "error");
            let grpc_err = depot_error_to_grpc(err);
            state.metrics().record_grpc_request(
                "SweepWorktrees",
                &format!("{:?}", grpc_err.code()).to_ascii_uppercase(),
            );
            Err(Box::new(grpc_err))
        }
    }
}

fn to_proto_worktree_info(info: WorktreeInfo) -> ProtoWorktreeInfo {
    ProtoWorktreeInfo {
        org: info.org,
        repo: info.repo,
        task: info.task,
        path: info.path.to_string_lossy().into_owned(),
        branch: info.branch,
        head_sha: info.head_sha,
        dirty: info.dirty,
        age_secs: info.age_secs,
    }
}

fn to_proto_sweep_response(report: SweepReport) -> SweepWorktreesResponse {
    SweepWorktreesResponse {
        dry_run: report.dry_run,
        swept: report
            .swept
            .into_iter()
            .map(|entry: SweptWorktree| ProtoSweptWorktree {
                org: entry.org,
                repo: entry.repo,
                task: entry.task,
                path: entry.path.to_string_lossy().into_owned(),
                reason: entry.reason,
            })
            .collect(),
        skipped: report
            .skipped
            .into_iter()
            .map(|entry: SkippedWorktree| ProtoSkippedWorktree {
                org: entry.org,
                repo: entry.repo,
                task: entry.task,
                path: entry.path.to_string_lossy().into_owned(),
                reason: entry.reason,
            })
            .collect(),
    }
}

fn depot_error_to_http(err: DepotError) -> Response {
    let status = match &err {
        DepotError::InvalidRepoId(_) => StatusCode::BAD_REQUEST,
        DepotError::Worktree(msg) if msg.starts_with("invalid ") => StatusCode::BAD_REQUEST,
        DepotError::NotFound(_) => StatusCode::NOT_FOUND,
        DepotError::Conflict(_) => StatusCode::CONFLICT,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(ErrorBody {
            error: err.to_string(),
        }),
    )
        .into_response()
}

fn depot_error_to_grpc(err: DepotError) -> Status {
    match err {
        DepotError::InvalidRepoId(msg) => Status::invalid_argument(msg),
        DepotError::Worktree(msg) if msg.starts_with("invalid ") => Status::invalid_argument(msg),
        DepotError::NotFound(msg) => Status::not_found(msg),
        DepotError::Conflict(msg) => Status::failed_precondition(msg),
        other => Status::internal(other.to_string()),
    }
}
