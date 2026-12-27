//! HTTP endpoints for canonical storage catalogue, ephemeral scratch contract
//! resolution, and mount-overlap validation.

use agent_depot::{
    DepotError, ResolveScratchRequest, canonical_storage_catalogue, resolve_scratch_contract,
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
