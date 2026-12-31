//! HTTP handlers for content-addressed turn-end commit handoff and torn-commit fencing.

use agent_depot::{
    CommitTurnRequest, ContentDigest, DepotError, McpRole, QuarantineEntry,
    authenticate_mcp_request,
};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, ETAG};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::state::AppState;

/// Header carrying the `sha256:<hex>` content digest for turn-commit blobs.
pub const X_CONTENT_DIGEST: HeaderName = HeaderName::from_static("x-content-digest");

/// Required authorization level for a turn-commit HTTP endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TurnCommitAccess {
    Read,
    Write,
    Admin,
}

/// Response envelope for `GET /v1/turn-commits/scopes/{scope_id}/head`.
#[derive(Debug, Serialize, Deserialize)]
pub struct TurnHeadResponse {
    pub head: agent_depot::TurnHead,
    pub manifest: agent_depot::TurnCommitManifest,
}

/// Response envelope for `GET /v1/turn-commits/quarantine`.
#[derive(Debug, Serialize, Deserialize)]
pub struct QuarantineListResponse {
    pub entries: Vec<QuarantineEntry>,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<&'static str>,
}

#[derive(Debug, Serialize)]
struct EpochConflictBody {
    error: String,
    code: &'static str,
    scope_id: String,
    attempted_epoch: u64,
    current_epoch: u64,
    current_commit_digest: String,
}

/// Build the HTTP sub-router for turn-end commit handoff endpoints with pre-body
/// authentication middleware and an explicit request body size limit (`max_body_bytes`).
///
/// Authentication runs in outer Axum middleware BEFORE `DefaultBodyLimit` and body extractors
/// (`Bytes`, `Json`) so unauthenticated requests are rejected immediately with `401 Unauthorized`
/// without buffering or parsing request bodies.
///
/// Scope-specific routes are mounted under `/v1/turn-commits/scopes/{scope_id}...` so a scope
/// named `recover` or `quarantine` can never collide with administrative endpoints.
pub fn routes(state: AppState, max_body_bytes: usize) -> Router<AppState> {
    let write_routes = Router::new()
        .route("/v1/turn-commits/blobs", put(put_blob_http))
        .route("/v1/turn-commits/scopes/{scope_id}", post(commit_turn_http))
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            require_write_auth,
        ));

    let read_routes = Router::new()
        .route(
            "/v1/turn-commits/blobs/{digest}",
            get(get_blob_http).head(head_blob_http),
        )
        .route(
            "/v1/turn-commits/scopes/{scope_id}/head",
            get(get_head_http),
        )
        .route(
            "/v1/turn-commits/scopes/{scope_id}/commits/{commit_digest}",
            get(get_commit_http),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            require_read_auth,
        ));

    let admin_routes = Router::new()
        .route("/v1/turn-commits/recover", post(recover_torn_commits_http))
        .route("/v1/turn-commits/quarantine", get(list_quarantine_http))
        .layer(middleware::from_fn_with_state(state, require_admin_auth));

    Router::new()
        .merge(write_routes)
        .merge(read_routes)
        .merge(admin_routes)
}

async fn require_read_auth(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if let Err(resp) = authorize_turn_commit(&state, request.headers(), TurnCommitAccess::Read) {
        return resp;
    }
    next.run(request).await
}

async fn require_write_auth(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if let Err(resp) = authorize_turn_commit(&state, request.headers(), TurnCommitAccess::Write) {
        return resp;
    }
    next.run(request).await
}

async fn require_admin_auth(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if let Err(resp) = authorize_turn_commit(&state, request.headers(), TurnCommitAccess::Admin) {
        return resp;
    }
    next.run(request).await
}

/// Authorize a turn-commit HTTP request against the server's bearer token policies.
///
/// Fail-closed by default (`mcp.acl_enabled == true`):
/// - Every route requires a valid `Authorization: Bearer <token>` header.
/// - `Read` routes require `ReadOnly`, `Write`, or `Admin` role.
/// - `Write` routes require `Write` or `Admin` role.
/// - `Admin` routes (`/recover`, `/quarantine`) require `Admin` role.
#[allow(clippy::result_large_err)]
fn authorize_turn_commit(
    state: &AppState,
    headers: &HeaderMap,
    access: TurnCommitAccess,
) -> Result<(), Response> {
    let auth_header = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok());
    let principal = match authenticate_mcp_request(&state.config().mcp, auth_header) {
        Ok(p) => p,
        Err(DepotError::Unauthorized(msg)) => {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(ErrorBody {
                    error: msg,
                    code: Some("unauthorized"),
                }),
            )
                .into_response());
        }
        Err(err) => return Err(depot_error_to_http(err)),
    };

    let allowed = match access {
        TurnCommitAccess::Read => true,
        TurnCommitAccess::Write => principal.role.can_write(),
        TurnCommitAccess::Admin => principal.role == McpRole::Admin,
    };

    if !allowed {
        let required = match access {
            TurnCommitAccess::Read => "read_only, write, or admin",
            TurnCommitAccess::Write => "write or admin",
            TurnCommitAccess::Admin => "admin",
        };
        return Err((
            StatusCode::FORBIDDEN,
            Json(ErrorBody {
                error: format!(
                    "principal '{}' does not have required role ({required}) for turn-commit operation",
                    principal.name
                ),
                code: Some("forbidden"),
            }),
        )
            .into_response());
    }

    Ok(())
}

async fn put_blob_http(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    let expected_digest = match headers.get(&X_CONTENT_DIGEST) {
        Some(raw) => match raw.to_str() {
            Ok(s) => match ContentDigest::parse(s) {
                Ok(d) => Some(d),
                Err(err) => return depot_error_to_http(err),
            },
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ErrorBody {
                        error: "x-content-digest header is not valid UTF-8".to_string(),
                        code: Some("invalid_digest"),
                    }),
                )
                    .into_response();
            }
        },
        None => None,
    };

    match state
        .turn_commits()
        .put_blob(&body, expected_digest.as_ref())
        .await
    {
        Ok(result) => {
            let status = if result.deduplicated {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            let digest_str = result.digest.as_str().to_string();
            let mut resp = (status, Json(result)).into_response();
            if let Ok(val) = HeaderValue::from_str(&digest_str) {
                resp.headers_mut().insert(X_CONTENT_DIGEST, val);
            }
            if let Ok(etag) = HeaderValue::from_str(&format!("\"{digest_str}\"")) {
                resp.headers_mut().insert(ETAG, etag);
            }
            resp
        }
        Err(err) => depot_error_to_http(err),
    }
}

async fn get_blob_http(State(state): State<AppState>, Path(digest_raw): Path<String>) -> Response {
    let digest = match ContentDigest::parse(&digest_raw) {
        Ok(d) => d,
        Err(err) => return depot_error_to_http(err),
    };

    match state.turn_commits().get_blob(&digest).await {
        Ok(Some(bytes)) => {
            let len = bytes.len();
            let mut resp = (StatusCode::OK, bytes).into_response();
            resp.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
            if let Ok(val) = HeaderValue::from_str(&len.to_string()) {
                resp.headers_mut().insert(CONTENT_LENGTH, val);
            }
            if let Ok(val) = HeaderValue::from_str(digest.as_str()) {
                resp.headers_mut().insert(X_CONTENT_DIGEST, val);
            }
            if let Ok(etag) = HeaderValue::from_str(&format!("\"{digest}\"")) {
                resp.headers_mut().insert(ETAG, etag);
            }
            resp
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("blob '{digest}' not found"),
                code: Some("not_found"),
            }),
        )
            .into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn head_blob_http(State(state): State<AppState>, Path(digest_raw): Path<String>) -> Response {
    let digest = match ContentDigest::parse(&digest_raw) {
        Ok(d) => d,
        Err(err) => return depot_error_to_http(err),
    };

    match state.turn_commits().blob_exists(&digest).await {
        Ok(true) => {
            let mut resp = StatusCode::OK.into_response();
            if let Ok(val) = HeaderValue::from_str(digest.as_str()) {
                resp.headers_mut().insert(X_CONTENT_DIGEST, val);
            }
            resp
        }
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn commit_turn_http(
    State(state): State<AppState>,
    Path(scope_id): Path<String>,
    Json(request): Json<CommitTurnRequest>,
) -> Response {
    match state.turn_commits().commit_turn(&scope_id, request).await {
        Ok(result) => {
            let digest_str = result.head.commit_digest.as_str().to_string();
            let mut resp = (StatusCode::CREATED, Json(result)).into_response();
            if let Ok(val) = HeaderValue::from_str(&digest_str) {
                resp.headers_mut().insert(X_CONTENT_DIGEST, val);
            }
            resp
        }
        Err(err) => depot_error_to_http(err),
    }
}

async fn get_head_http(State(state): State<AppState>, Path(scope_id): Path<String>) -> Response {
    match state.turn_commits().get_head(&scope_id).await {
        Ok(Some((head, manifest))) => {
            (StatusCode::OK, Json(TurnHeadResponse { head, manifest })).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("no committed head found for scope '{scope_id}'"),
                code: Some("not_found"),
            }),
        )
            .into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn get_commit_http(
    State(state): State<AppState>,
    Path((scope_id, digest_raw)): Path<(String, String)>,
) -> Response {
    let digest = match ContentDigest::parse(&digest_raw) {
        Ok(d) => d,
        Err(err) => return depot_error_to_http(err),
    };

    match state.turn_commits().get_commit(&scope_id, &digest).await {
        Ok(Some(manifest)) => (StatusCode::OK, Json(manifest)).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("commit '{digest}' not found for scope '{scope_id}'"),
                code: Some("not_found"),
            }),
        )
            .into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn recover_torn_commits_http(State(state): State<AppState>) -> Response {
    match state.turn_commits().recover_torn_commits().await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn list_quarantine_http(State(state): State<AppState>) -> Response {
    match state.turn_commits().list_quarantine_async().await {
        Ok(entries) => (StatusCode::OK, Json(QuarantineListResponse { entries })).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

fn depot_error_to_http(err: DepotError) -> Response {
    match err {
        DepotError::EpochConflict {
            scope_id,
            attempted_epoch,
            current_epoch,
            current_commit_digest,
        } => {
            let message = format!(
                "stale epoch {attempted_epoch} for scope '{scope_id}': current head is epoch {current_epoch} ({current_commit_digest})"
            );
            (
                StatusCode::CONFLICT,
                Json(EpochConflictBody {
                    error: message,
                    code: "stale_epoch",
                    scope_id,
                    attempted_epoch,
                    current_epoch,
                    current_commit_digest,
                }),
            )
                .into_response()
        }
        DepotError::Conflict(_) | DepotError::PreconditionFailed(_) => (
            StatusCode::CONFLICT,
            Json(ErrorBody {
                error: err.to_string(),
                code: Some("conflict"),
            }),
        )
            .into_response(),
        DepotError::Unauthorized(_) => (
            StatusCode::UNAUTHORIZED,
            Json(ErrorBody {
                error: err.to_string(),
                code: Some("unauthorized"),
            }),
        )
            .into_response(),
        DepotError::Forbidden(_) => (
            StatusCode::FORBIDDEN,
            Json(ErrorBody {
                error: err.to_string(),
                code: Some("forbidden"),
            }),
        )
            .into_response(),
        DepotError::NotFound(_) => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: err.to_string(),
                code: Some("not_found"),
            }),
        )
            .into_response(),
        DepotError::TurnCommit(_) => (
            StatusCode::BAD_REQUEST,
            Json(ErrorBody {
                error: err.to_string(),
                code: Some("invalid_request"),
            }),
        )
            .into_response(),
        DepotError::Integrity(_) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(ErrorBody {
                error: err.to_string(),
                code: Some("integrity_error"),
            }),
        )
            .into_response(),
        other => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorBody {
                error: other.to_string(),
                code: Some("internal_error"),
            }),
        )
            .into_response(),
    }
}
