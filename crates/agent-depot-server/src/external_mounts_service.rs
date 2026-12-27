//! HTTP endpoints for external partitions and drives + embedded FileDeck integration
//! (`external-mounts-v1`).

use agent_depot::{
    DepotError, EXTERNAL_MOUNTS_SCHEMA_VERSION, ExternalMountDriver, ExternalMountSpec,
    FileDeckClient, ProjectAccessCaller, ProjectAccessOperation, host_bind_list_dir,
    host_bind_stat_path, resolve_confined_subpath,
};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::state::AppState;

/// Response body for `GET /v1/external-mounts`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ListExternalMountsResponse {
    pub schema_version: String,
    pub mounts: Vec<ExternalMountSpec>,
}

/// Request body for `POST /v1/external-mounts/{mount_id}/plan`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PlanExternalMountRequest {
    pub caller: ProjectAccessCaller,
    #[serde(default)]
    pub operation: Option<ProjectAccessOperation>,
}

/// Query parameters for `GET /v1/external-mounts/{mount_id}/ls` and `/stat`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct ExternalPathQuery {
    #[serde(default)]
    pub path: Option<String>,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// Build the HTTP sub-router for `/v1/external-mounts` endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/v1/external-mounts",
            get(list_external_mounts_http).post(register_external_mount_http),
        )
        .route(
            "/v1/external-mounts/{mount_id}",
            delete(unregister_external_mount_http),
        )
        .route(
            "/v1/external-mounts/{mount_id}/plan",
            post(plan_external_mount_http),
        )
        .route(
            "/v1/external-mounts/{mount_id}/ls",
            get(list_external_mount_dir_http),
        )
        .route(
            "/v1/external-mounts/{mount_id}/stat",
            get(stat_external_mount_path_http),
        )
        .route(
            "/v1/external-mounts/{mount_id}/mounts",
            get(list_filedeck_mounts_http),
        )
}

async fn list_external_mounts_http(State(state): State<AppState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(ListExternalMountsResponse {
            schema_version: EXTERNAL_MOUNTS_SCHEMA_VERSION.to_string(),
            mounts: state.external_mounts().list(),
        }),
    )
}

async fn register_external_mount_http(
    State(state): State<AppState>,
    Json(spec): Json<ExternalMountSpec>,
) -> Response {
    match state.external_mounts().register(spec) {
        Ok(registered) => (StatusCode::CREATED, Json(registered)).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn unregister_external_mount_http(
    State(state): State<AppState>,
    Path(mount_id): Path<String>,
) -> Response {
    match state.external_mounts().unregister(&mount_id) {
        Ok(removed) => (StatusCode::OK, Json(removed)).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn plan_external_mount_http(
    State(state): State<AppState>,
    Path(mount_id): Path<String>,
    Json(req): Json<PlanExternalMountRequest>,
) -> Response {
    match state
        .external_mounts()
        .plan_for_caller(&mount_id, &req.caller, req.operation)
    {
        Ok(plan) => (StatusCode::OK, Json(plan)).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

fn resolve_filedeck_client(
    state: &AppState,
    spec: &ExternalMountSpec,
) -> Result<FileDeckClient, DepotError> {
    if let Some(ref url) = spec.filedeck_url
        && !url.trim().is_empty()
    {
        return Ok(FileDeckClient::new(url.clone(), None));
    }
    state.filedeck_client().cloned().ok_or_else(|| {
        DepotError::Config(
            "no FileDeck URL configured (set AGENT_DEPOT_FILEDECK_URL/FILEDECK_URL or per-mount filedeck_url)".into(),
        )
    })
}

async fn list_external_mount_dir_http(
    State(state): State<AppState>,
    Path(mount_id): Path<String>,
    Query(query): Query<ExternalPathQuery>,
) -> Response {
    let Some(spec) = state.external_mounts().get(&mount_id) else {
        return depot_error_to_http(DepotError::NotFound(format!(
            "external mount '{mount_id}' not found"
        )));
    };
    let subpath = query.path.as_deref().unwrap_or("");
    let result = match spec.driver {
        ExternalMountDriver::HostBind => host_bind_list_dir(&spec.source_path, subpath).await,
        ExternalMountDriver::FiledeckEmbedded => {
            match resolve_confined_subpath(&spec.source_path, subpath) {
                Ok(target) => match resolve_filedeck_client(&state, &spec) {
                    Ok(fd) => fd.list_dir(&spec.node, &target).await,
                    Err(err) => Err(err),
                },
                Err(err) => Err(err),
            }
        }
        other => Err(DepotError::Config(format!(
            "directory listing is not supported directly for driver {other:?}"
        ))),
    };
    match result {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn stat_external_mount_path_http(
    State(state): State<AppState>,
    Path(mount_id): Path<String>,
    Query(query): Query<ExternalPathQuery>,
) -> Response {
    let Some(spec) = state.external_mounts().get(&mount_id) else {
        return depot_error_to_http(DepotError::NotFound(format!(
            "external mount '{mount_id}' not found"
        )));
    };
    let subpath = query.path.as_deref().unwrap_or("");
    let result = match spec.driver {
        ExternalMountDriver::HostBind => host_bind_stat_path(&spec.source_path, subpath).await,
        ExternalMountDriver::FiledeckEmbedded => {
            match resolve_confined_subpath(&spec.source_path, subpath) {
                Ok(target) => match resolve_filedeck_client(&state, &spec) {
                    Ok(fd) => fd.stat_path(&spec.node, &target).await,
                    Err(err) => Err(err),
                },
                Err(err) => Err(err),
            }
        }
        other => Err(DepotError::Config(format!(
            "stat is not supported directly for driver {other:?}"
        ))),
    };
    match result {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn list_filedeck_mounts_http(
    State(state): State<AppState>,
    Path(mount_id): Path<String>,
) -> Response {
    let Some(spec) = state.external_mounts().get(&mount_id) else {
        return depot_error_to_http(DepotError::NotFound(format!(
            "external mount '{mount_id}' not found"
        )));
    };
    if spec.driver != ExternalMountDriver::FiledeckEmbedded {
        return depot_error_to_http(DepotError::Config(format!(
            "mount '{mount_id}' uses driver {:?}; /mounts is only supported for filedeck_embedded",
            spec.driver
        )));
    }
    match resolve_filedeck_client(&state, &spec) {
        Ok(fd) => match fd.list_mounts(&spec.node).await {
            Ok(value) => (StatusCode::OK, Json(value)).into_response(),
            Err(err) => depot_error_to_http(err),
        },
        Err(err) => depot_error_to_http(err),
    }
}

fn depot_error_to_http(err: DepotError) -> Response {
    let status = match &err {
        DepotError::Config(_) | DepotError::Scratch(_) => StatusCode::BAD_REQUEST,
        DepotError::NotFound(_) => StatusCode::NOT_FOUND,
        DepotError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
        DepotError::Forbidden(_) => StatusCode::FORBIDDEN,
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
