use std::path::PathBuf;

use agent_depot::{
    ArtefactObjectMeta, ArtefactSnapshotManifest, CreateSnapshotRequest, DepotError,
    ProjectAccessCaller, ProjectAccessOperation, ResolveArtefactMountRequest,
    authenticate_mcp_request, evaluate_project_access,
};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::state::AppState;

/// Header carrying the SHA-256 hex digest of an artefact object.
pub const X_ARTEFACT_SHA256: HeaderName = HeaderName::from_static("x-artefact-sha256");

/// Optional query parameters for `GET /v1/artefacts/{namespace}`.
#[derive(Debug, Default, Deserialize)]
pub struct ListArtefactsQuery {
    pub prefix: Option<String>,
}

/// Response envelope for `GET /v1/artefacts/{namespace}`.
#[derive(Debug, Serialize, Deserialize)]
pub struct ListArtefactsResponse {
    pub objects: Vec<ArtefactObjectMeta>,
}

/// Response envelope for `GET /v1/artefacts/snapshots/{namespace}`.
#[derive(Debug, Serialize, Deserialize)]
pub struct ListSnapshotsResponse {
    pub snapshots: Vec<ArtefactSnapshotManifest>,
}

/// Request body for `POST /v1/artefacts/snapshots/{namespace}/{snapshot_id}/restore`.
#[derive(Debug, Serialize, Deserialize)]
pub struct RestoreSnapshotHttpRequest {
    pub target_dir: PathBuf,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// Build the HTTP sub-router for stateful artefact, snapshot, and mount planning endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/artefacts/snapshots", post(create_snapshot_http))
        .route(
            "/v1/artefacts/snapshots/{namespace}",
            get(list_snapshots_http),
        )
        .route(
            "/v1/artefacts/snapshots/{namespace}/{snapshot_id}",
            get(get_snapshot_http),
        )
        .route(
            "/v1/artefacts/snapshots/{namespace}/{snapshot_id}/restore",
            post(restore_snapshot_http),
        )
        .route("/v1/artefacts/mounts/resolve", post(resolve_mount_http))
        .route("/v1/artefacts/{namespace}", get(list_objects_http))
        .route(
            "/v1/artefacts/{namespace}/{*key}",
            get(get_object_http)
                .head(head_object_http)
                .put(put_object_http)
                .delete(delete_object_http),
        )
}

fn ensure_enabled(state: &AppState) -> Option<Response> {
    if !state.config().artefacts.enabled {
        Some(
            (
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: "artefacts are disabled".to_string(),
                }),
            )
                .into_response(),
        )
    } else {
        None
    }
}

fn check_project_bearer(
    state: &AppState,
    headers: &HeaderMap,
    namespace: &str,
    operation: ProjectAccessOperation,
) -> Option<Response> {
    let auth = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())?;
    let principal = authenticate_mcp_request(&state.config().mcp, Some(auth)).ok()?;
    let pid = principal.project_id?;
    let caller = ProjectAccessCaller {
        principal_id: principal.name,
        project_id: Some(pid),
        verified: true,
    };
    let resource = match state
        .config()
        .artefacts
        .project_access
        .resolve_namespace_meta(namespace)
    {
        Ok(meta) => meta,
        Err(err) => return Some(depot_error_to_http(err)),
    };
    let decision = evaluate_project_access(&caller, &resource, operation);
    if decision.is_auto_granted() {
        None
    } else {
        Some((StatusCode::FORBIDDEN, Json(decision)).into_response())
    }
}

async fn list_objects_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(namespace): Path<String>,
    Query(query): Query<ListArtefactsQuery>,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) =
        check_project_bearer(&state, &headers, &namespace, ProjectAccessOperation::Read)
    {
        return resp;
    }
    match state
        .artefacts()
        .list_objects(&namespace, query.prefix.as_deref())
        .await
    {
        Ok(objects) => {
            state.metrics().record_artefact_op("list", "ok");
            (StatusCode::OK, Json(ListArtefactsResponse { objects })).into_response()
        }
        Err(err) => {
            state.metrics().record_artefact_op("list", "error");
            depot_error_to_http(err)
        }
    }
}

async fn put_object_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, key)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) =
        check_project_bearer(&state, &headers, &namespace, ProjectAccessOperation::Edit)
    {
        return resp;
    }
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream");
    match state
        .artefacts()
        .put_object(&namespace, &key, body.to_vec(), content_type)
        .await
    {
        Ok(meta) => {
            state.metrics().record_artefact_op("put", "ok");
            state
                .metrics()
                .record_artefact_bytes("put", meta.size_bytes);
            let mut resp = (StatusCode::CREATED, Json(meta.clone())).into_response();
            if let Ok(hv) = HeaderValue::from_str(&meta.sha256) {
                resp.headers_mut().insert(X_ARTEFACT_SHA256, hv);
            }
            resp
        }
        Err(err) => {
            state.metrics().record_artefact_op("put", "error");
            depot_error_to_http(err)
        }
    }
}

async fn get_object_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, key)): Path<(String, String)>,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) =
        check_project_bearer(&state, &headers, &namespace, ProjectAccessOperation::Read)
    {
        return resp;
    }
    match state.artefacts().get_object(&namespace, &key).await {
        Ok((bytes, meta)) => {
            state.metrics().record_artefact_op("get", "ok");
            state
                .metrics()
                .record_artefact_bytes("get", meta.size_bytes);
            let mut resp = (StatusCode::OK, bytes).into_response();
            apply_meta_headers(&mut resp, &meta);
            resp
        }
        Err(err) => {
            state.metrics().record_artefact_op("get", "error");
            depot_error_to_http(err)
        }
    }
}

async fn head_object_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, key)): Path<(String, String)>,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) =
        check_project_bearer(&state, &headers, &namespace, ProjectAccessOperation::Read)
    {
        return resp;
    }
    match state.artefacts().head_object(&namespace, &key).await {
        Ok(meta) => {
            state.metrics().record_artefact_op("head", "ok");
            let mut resp = StatusCode::OK.into_response();
            apply_meta_headers(&mut resp, &meta);
            resp
        }
        Err(err) => {
            state.metrics().record_artefact_op("head", "error");
            depot_error_to_http(err)
        }
    }
}

async fn delete_object_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, key)): Path<(String, String)>,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) =
        check_project_bearer(&state, &headers, &namespace, ProjectAccessOperation::Edit)
    {
        return resp;
    }
    match state.artefacts().delete_object(&namespace, &key).await {
        Ok(()) => {
            state.metrics().record_artefact_op("delete", "ok");
            StatusCode::NO_CONTENT.into_response()
        }
        Err(err) => {
            state.metrics().record_artefact_op("delete", "error");
            depot_error_to_http(err)
        }
    }
}

async fn create_snapshot_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateSnapshotRequest>,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) = check_project_bearer(
        &state,
        &headers,
        &req.namespace,
        ProjectAccessOperation::Edit,
    ) {
        return resp;
    }
    match state.artefacts().create_snapshot(req).await {
        Ok(manifest) => {
            state.metrics().record_artefact_snapshot("create");
            state
                .metrics()
                .record_artefact_bytes("snapshot_create", manifest.total_bytes);
            (StatusCode::CREATED, Json(manifest)).into_response()
        }
        Err(err) => {
            state
                .metrics()
                .record_artefact_op("snapshot_create", "error");
            depot_error_to_http(err)
        }
    }
}

async fn list_snapshots_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(namespace): Path<String>,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) =
        check_project_bearer(&state, &headers, &namespace, ProjectAccessOperation::Read)
    {
        return resp;
    }
    match state.artefacts().list_snapshots(&namespace).await {
        Ok(snapshots) => {
            state.metrics().record_artefact_snapshot("list");
            (StatusCode::OK, Json(ListSnapshotsResponse { snapshots })).into_response()
        }
        Err(err) => {
            state.metrics().record_artefact_op("snapshot_list", "error");
            depot_error_to_http(err)
        }
    }
}

async fn get_snapshot_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, snapshot_id)): Path<(String, String)>,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) =
        check_project_bearer(&state, &headers, &namespace, ProjectAccessOperation::Read)
    {
        return resp;
    }
    match state
        .artefacts()
        .get_snapshot(&namespace, &snapshot_id)
        .await
    {
        Ok(manifest) => {
            state.metrics().record_artefact_snapshot("get");
            (StatusCode::OK, Json(manifest)).into_response()
        }
        Err(err) => {
            state.metrics().record_artefact_op("snapshot_get", "error");
            depot_error_to_http(err)
        }
    }
}

async fn restore_snapshot_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, snapshot_id)): Path<(String, String)>,
    Json(req): Json<RestoreSnapshotHttpRequest>,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) =
        check_project_bearer(&state, &headers, &namespace, ProjectAccessOperation::Edit)
    {
        return resp;
    }
    match state
        .artefacts()
        .restore_snapshot(&namespace, &snapshot_id, &req.target_dir)
        .await
    {
        Ok(report) => {
            state.metrics().record_artefact_snapshot("restore");
            state
                .metrics()
                .record_artefact_bytes("snapshot_restore", report.bytes_restored);
            (StatusCode::OK, Json(report)).into_response()
        }
        Err(err) => {
            state
                .metrics()
                .record_artefact_op("snapshot_restore", "error");
            depot_error_to_http(err)
        }
    }
}

async fn resolve_mount_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ResolveArtefactMountRequest>,
) -> Response {
    if let Some(resp) = ensure_enabled(&state) {
        return resp;
    }
    if let Some(resp) = check_project_bearer(
        &state,
        &headers,
        &req.namespace,
        ProjectAccessOperation::Read,
    ) {
        return resp;
    }
    match state.artefacts().resolve_mount(req) {
        Ok(plan) => {
            state.metrics().record_artefact_op("mount_resolve", "ok");
            (StatusCode::OK, Json(plan)).into_response()
        }
        Err(err) => {
            state.metrics().record_artefact_op("mount_resolve", "error");
            depot_error_to_http(err)
        }
    }
}

fn apply_meta_headers(resp: &mut Response, meta: &ArtefactObjectMeta) {
    if let Ok(ct) = HeaderValue::from_str(&meta.content_type) {
        resp.headers_mut().insert(CONTENT_TYPE, ct);
    }
    if let Ok(cl) = HeaderValue::from_str(&meta.size_bytes.to_string()) {
        resp.headers_mut().insert(CONTENT_LENGTH, cl);
    }
    if let Ok(sha) = HeaderValue::from_str(&meta.sha256) {
        resp.headers_mut().insert(X_ARTEFACT_SHA256, sha);
    }
}

fn depot_error_to_http(err: DepotError) -> Response {
    let status = match &err {
        DepotError::Artefact(_) => StatusCode::BAD_REQUEST,
        DepotError::NotFound(_) => StatusCode::NOT_FOUND,
        DepotError::HttpStatus { .. } | DepotError::Http(_) => StatusCode::BAD_GATEWAY,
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
