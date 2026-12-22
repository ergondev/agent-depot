use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use agent_depot::{DepotError, MirrorStatus, RepoId};
use agent_depot_proto::v1::{
    ListMirrorsRequest, ListMirrorsResponse, MirrorStatus as ProtoMirrorStatus,
    RepoId as ProtoRepoId, TriggerMirrorSyncRequest, TriggerMirrorSyncResponse,
};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::header::{CONTENT_DISPOSITION, CONTENT_TYPE};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tonic::Status;

use crate::state::AppState;

static ARCHIVE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// HTTP JSON response envelope for `GET /v1/mirrors`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListMirrorsHttpResponse {
    pub mirrors: Vec<MirrorStatus>,
}

/// Optional JSON request body for `POST /v1/mirrors/{org}/{repo}/sync`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncMirrorHttpRequest {
    /// Upstream git clone URL. Required for initial mirror creation; optional for re-syncs.
    pub upstream_url: Option<String>,
    /// Logical forge name (defaults to `"git"`).
    pub forge: Option<String>,
}

/// Query parameters for `GET /v1/mirrors/{org}/{repo}/archive`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ArchiveQuery {
    /// Git ref to archive (branch, tag, or commit SHA; defaults to `"HEAD"`).
    #[serde(rename = "ref")]
    pub git_ref: Option<String>,
}

/// Structured HTTP error body for mirror endpoints.
#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// Build the HTTP sub-router for mirror endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/mirrors", get(list_mirrors_http))
        .route("/v1/mirrors/{org}/{repo}/sync", post(sync_mirror_http))
        .route("/v1/mirrors/{org}/{repo}/archive", get(archive_mirror_http))
}

async fn list_mirrors_http(State(state): State<AppState>) -> Response {
    match state.mirrors().list_mirrors().await {
        Ok(mirrors) => {
            state.metrics().set_mirrors_managed(mirrors.len());
            (StatusCode::OK, Json(ListMirrorsHttpResponse { mirrors })).into_response()
        }
        Err(err) => depot_error_to_http(err),
    }
}

async fn sync_mirror_http(
    State(state): State<AppState>,
    Path((org, repo)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    let payload: SyncMirrorHttpRequest = if body.is_empty() {
        SyncMirrorHttpRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(parsed) => parsed,
            Err(err) => {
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

    let forge = payload.forge.unwrap_or_else(|| "git".to_string());
    let repo_id = match RepoId::new(forge, &org, &repo) {
        Ok(id) => id,
        Err(err) => return depot_error_to_http(err),
    };

    if let Err(err) = state.mirrors().layout().bare_path_for(&repo_id) {
        return depot_error_to_http(err);
    }

    let started = Instant::now();
    let result = match payload.upstream_url.as_deref() {
        Some(url) if !url.trim().is_empty() => state.mirrors().sync_repo(&repo_id, url).await,
        _ => state.mirrors().sync_existing_repo(&repo_id).await,
    };
    let elapsed = started.elapsed().as_secs_f64();

    match result {
        Ok(status) => {
            state
                .metrics()
                .record_mirror_sync(&repo_id.owner, &repo_id.name, true, elapsed);
            if let Ok(all) = state.mirrors().list_mirrors().await {
                state.metrics().set_mirrors_managed(all.len());
            }
            (StatusCode::OK, Json(status)).into_response()
        }
        Err(err) => {
            state
                .metrics()
                .record_mirror_sync(&repo_id.owner, &repo_id.name, false, elapsed);
            depot_error_to_http(err)
        }
    }
}

async fn archive_mirror_http(
    State(state): State<AppState>,
    Path((org, repo)): Path<(String, String)>,
    Query(query): Query<ArchiveQuery>,
) -> Response {
    let repo_id = match RepoId::new("git", &org, &repo) {
        Ok(id) => id,
        Err(err) => return depot_error_to_http(err),
    };

    if let Err(err) = state.mirrors().layout().bare_path_for(&repo_id) {
        return depot_error_to_http(err);
    }

    let git_ref = query
        .git_ref
        .as_deref()
        .filter(|r| !r.is_empty())
        .unwrap_or("HEAD");

    let seq = ARCHIVE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = state
        .mirrors()
        .layout()
        .mirrors_dir()
        .join(".tmp-archives")
        .join(format!(
            "{}-{}-{}-{}.tar.gz",
            repo_id.owner,
            repo_id.name,
            std::process::id(),
            seq
        ));

    let export_res = state
        .mirrors()
        .export_archive(&repo_id, git_ref, &tmp_path)
        .await;

    if let Err(err) = export_res {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return depot_error_to_http(err);
    }

    let bytes = tokio::fs::read(&tmp_path).await;
    let _ = tokio::fs::remove_file(&tmp_path).await;

    match bytes {
        Ok(data) => {
            let mut resp = (StatusCode::OK, data).into_response();
            resp.headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/gzip"));
            if let Ok(disposition) =
                HeaderValue::from_str(&format!("attachment; filename=\"{}.tar.gz\"", repo_id.name))
            {
                resp.headers_mut().insert(CONTENT_DISPOSITION, disposition);
            }
            resp
        }
        Err(err) => depot_error_to_http(DepotError::Io(err)),
    }
}

/// Handle gRPC `DepotService::ListMirrors`.
pub async fn list_mirrors_grpc(
    state: &AppState,
    req: ListMirrorsRequest,
) -> Result<ListMirrorsResponse, Box<Status>> {
    let mirrors = state.mirrors().list_mirrors().await.map_err(|err| {
        state
            .metrics()
            .record_grpc_request("ListMirrors", "INTERNAL");
        Box::new(depot_error_to_grpc(err))
    })?;

    state.metrics().set_mirrors_managed(mirrors.len());

    let forge_filter = req.forge_filter.trim();
    let owner_filter = req.owner_filter.trim();

    let proto_mirrors: Vec<ProtoMirrorStatus> = mirrors
        .into_iter()
        .filter(|m| forge_filter.is_empty() || m.repo.forge == forge_filter)
        .filter(|m| owner_filter.is_empty() || m.org == owner_filter)
        .map(to_proto_mirror_status)
        .collect();

    state.metrics().record_grpc_request("ListMirrors", "OK");
    Ok(ListMirrorsResponse {
        mirrors: proto_mirrors,
    })
}

/// Handle gRPC `DepotService::TriggerMirrorSync`.
pub async fn trigger_mirror_sync_grpc(
    state: &AppState,
    req: TriggerMirrorSyncRequest,
) -> Result<TriggerMirrorSyncResponse, Box<Status>> {
    let proto_repo = match req.repo {
        Some(r) => r,
        None => {
            state
                .metrics()
                .record_grpc_request("TriggerMirrorSync", "INVALID_ARGUMENT");
            return Err(Box::new(Status::invalid_argument("repo is required")));
        }
    };

    let repo_id =
        RepoId::new(proto_repo.forge, proto_repo.owner, proto_repo.name).map_err(|err| {
            state
                .metrics()
                .record_grpc_request("TriggerMirrorSync", "INVALID_ARGUMENT");
            Box::new(depot_error_to_grpc(err))
        })?;

    if let Err(err) = state.mirrors().layout().bare_path_for(&repo_id) {
        state
            .metrics()
            .record_grpc_request("TriggerMirrorSync", "INVALID_ARGUMENT");
        return Err(Box::new(depot_error_to_grpc(err)));
    }

    let started = Instant::now();
    let result = state.mirrors().sync_existing_repo(&repo_id).await;
    let elapsed = started.elapsed().as_secs_f64();

    match result {
        Ok(status) => {
            state
                .metrics()
                .record_mirror_sync(&repo_id.owner, &repo_id.name, true, elapsed);
            if let Ok(all) = state.mirrors().list_mirrors().await {
                state.metrics().set_mirrors_managed(all.len());
            }
            state
                .metrics()
                .record_grpc_request("TriggerMirrorSync", "OK");
            let head = status.head_sha.as_deref().unwrap_or("unborn");
            Ok(TriggerMirrorSyncResponse {
                accepted: true,
                message: format!("synced {repo_id} at {head}"),
            })
        }
        Err(err) => {
            state
                .metrics()
                .record_mirror_sync(&repo_id.owner, &repo_id.name, false, elapsed);
            let grpc_err = depot_error_to_grpc(err);
            state.metrics().record_grpc_request(
                "TriggerMirrorSync",
                &format!("{:?}", grpc_err.code()).to_ascii_uppercase(),
            );
            Err(Box::new(grpc_err))
        }
    }
}

fn to_proto_mirror_status(status: MirrorStatus) -> ProtoMirrorStatus {
    ProtoMirrorStatus {
        repo: Some(ProtoRepoId {
            forge: status.repo.forge,
            owner: status.repo.owner,
            name: status.repo.name,
        }),
        state: status.state.to_string(),
        last_synced_at: status
            .last_synced_at
            .map(|ts| ts.to_rfc3339())
            .unwrap_or_default(),
        last_error: status.last_error.unwrap_or_default(),
        size_bytes: status.size_bytes,
    }
}

fn depot_error_to_http(err: DepotError) -> Response {
    let status = match &err {
        DepotError::InvalidRepoId(_) => StatusCode::BAD_REQUEST,
        DepotError::NotFound(_) => StatusCode::NOT_FOUND,
        DepotError::Mirror(msg) if msg.starts_with("invalid ") => StatusCode::BAD_REQUEST,
        DepotError::Mirror(_) => StatusCode::BAD_GATEWAY,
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
        DepotError::NotFound(msg) => Status::not_found(msg),
        DepotError::Mirror(msg) if msg.starts_with("invalid ") => Status::invalid_argument(msg),
        other => Status::internal(other.to_string()),
    }
}
