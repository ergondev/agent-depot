//! HTTP endpoints for canonical storage catalogue, ephemeral scratch contract
//! resolution, and mount-overlap validation.

use agent_depot::{
    DepotError, PROJECT_ACCESS_SCHEMA_VERSION, ProjectAccessCaller, ProjectAccessDecision,
    ProjectAccessOperation, ProjectResourceMeta, ResolveScratchRequest,
    canonical_storage_catalogue, evaluate_project_access, resolve_scratch_contract,
    validate_mounts_against_protected,
};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::state::AppState;

/// Request body for `POST /v1/contracts/validate-mounts`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ValidateMountsRequest {
    pub mounts: Vec<String>,
}

/// Request body for `POST /v1/contracts/project-access/evaluate`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EvaluateProjectAccessRequest {
    pub caller: ProjectAccessCaller,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub resource: Option<ProjectResourceMeta>,
    pub operation: ProjectAccessOperation,
}

/// Response body for `POST /v1/contracts/project-access/evaluate`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EvaluateProjectAccessResponse {
    pub schema_version: String,
    pub resource: ProjectResourceMeta,
    pub decision: ProjectAccessDecision,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// Build the HTTP sub-router for storage/scratch contract and validation endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/contracts/storage", get(get_storage_contract_http))
        .route("/v1/contracts/validate-mounts", post(validate_mounts_http))
        .route(
            "/v1/contracts/project-access/evaluate",
            post(evaluate_project_access_http),
        )
        .route(
            "/v1/scratch/contract/resolve",
            post(resolve_scratch_contract_http),
        )
}

async fn get_storage_contract_http(State(state): State<AppState>) -> impl IntoResponse {
    let contract = canonical_storage_catalogue(state.config());
    (StatusCode::OK, Json(contract))
}

async fn resolve_scratch_contract_http(
    State(state): State<AppState>,
    Json(req): Json<ResolveScratchRequest>,
) -> Response {
    match resolve_scratch_contract(&state.config().scratch, req) {
        Ok(contract) => (StatusCode::OK, Json(contract)).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn validate_mounts_http(Json(req): Json<ValidateMountsRequest>) -> impl IntoResponse {
    let result = validate_mounts_against_protected(&req.mounts);
    (StatusCode::OK, Json(result))
}

async fn evaluate_project_access_http(
    State(state): State<AppState>,
    Json(req): Json<EvaluateProjectAccessRequest>,
) -> Response {
    let resource = match (req.resource, req.namespace.as_deref()) {
        (Some(explicit), _) => explicit,
        (None, Some(ns)) => match state
            .config()
            .artefacts
            .project_access
            .resolve_namespace_meta(ns)
        {
            Ok(meta) => meta,
            Err(err) => return depot_error_to_http(err),
        },
        (None, None) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ErrorBody {
                    error: "either 'namespace' or 'resource' must be provided".to_string(),
                }),
            )
                .into_response();
        }
    };
    let decision = evaluate_project_access(&req.caller, &resource, req.operation);
    (
        StatusCode::OK,
        Json(EvaluateProjectAccessResponse {
            schema_version: PROJECT_ACCESS_SCHEMA_VERSION.to_string(),
            resource,
            decision,
        }),
    )
        .into_response()
}

fn depot_error_to_http(err: DepotError) -> Response {
    let status = match &err {
        DepotError::Scratch(_) | DepotError::Config(_) => StatusCode::BAD_REQUEST,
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
