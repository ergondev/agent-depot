use agent_depot::{DepotError, LFS_MEDIA_TYPE, LfsBatchRequest, LfsObjectSpec};
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE, ETAG, HOST};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Serialize;

use crate::state::AppState;

const X_AMZ_VERSION_ID: HeaderName = HeaderName::from_static("x-amz-version-id");

#[derive(Debug, Serialize)]
struct LfsErrorBody {
    message: String,
}

/// Build the HTTP sub-router for Git LFS Batch API v1 endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/lfs/{org}/{repo}/objects/batch", post(batch_http))
        .route("/lfs/{org}/{repo}/objects/verify", post(verify_http))
        .route(
            "/lfs/{org}/{repo}/objects/{oid}",
            get(get_object_http)
                .head(head_object_http)
                .put(put_object_http),
        )
}

async fn batch_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((org, repo)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    if !state.config().lfs.enabled {
        return lfs_error(StatusCode::NOT_FOUND, "Git LFS is disabled");
    }

    let req: LfsBatchRequest = match serde_json::from_slice(&body) {
        Ok(parsed) => parsed,
        Err(err) => {
            state.metrics().record_lfs_request("batch", "bad_request");
            return lfs_error(
                StatusCode::BAD_REQUEST,
                &format!("invalid LFS batch request JSON: {err}"),
            );
        }
    };

    let base_url = request_base_url(&headers, &state);
    match state.lfs().process_batch(&org, &repo, &base_url, req).await {
        Ok(resp) => {
            state.metrics().record_lfs_request("batch", "ok");
            lfs_json(StatusCode::OK, &resp)
        }
        Err(err) => {
            state.metrics().record_lfs_request("batch", "error");
            depot_error_to_lfs(err)
        }
    }
}

async fn put_object_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((org, repo, oid)): Path<(String, String, String)>,
    body: Bytes,
) -> Response {
    if !state.config().lfs.enabled {
        return lfs_error(StatusCode::NOT_FOUND, "Git LFS is disabled");
    }

    let expected_size = headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());

    match state
        .lfs()
        .put_object(&org, &repo, &oid, body.to_vec(), expected_size)
        .await
    {
        Ok(res) => {
            state.metrics().record_lfs_request("upload", "ok");
            if !res.already_existed {
                state.metrics().record_lfs_bytes("upload", res.size_bytes);
            }
            let mut resp = StatusCode::OK.into_response();
            if let Ok(etag) = HeaderValue::from_str(&format!("\"{}\"", res.oid)) {
                resp.headers_mut().insert(ETAG, etag);
            }
            if let Some(vid) = res.version_id
                && let Ok(hv) = HeaderValue::from_str(&vid)
            {
                resp.headers_mut().insert(X_AMZ_VERSION_ID, hv);
            }
            resp
        }
        Err(err) => {
            let status = match &err {
                DepotError::Lfs(_) | DepotError::InvalidRepoId(_) => {
                    state.metrics().record_lfs_request("upload", "rejected");
                    StatusCode::UNPROCESSABLE_ENTITY
                }
                _ => {
                    state.metrics().record_lfs_request("upload", "error");
                    StatusCode::INTERNAL_SERVER_ERROR
                }
            };
            lfs_error(status, &err.to_string())
        }
    }
}

async fn get_object_http(
    State(state): State<AppState>,
    Path((org, repo, oid)): Path<(String, String, String)>,
) -> Response {
    if !state.config().lfs.enabled {
        return lfs_error(StatusCode::NOT_FOUND, "Git LFS is disabled");
    }

    match state.lfs().get_object(&org, &repo, &oid).await {
        Ok(Some((bytes, version_id))) => {
            let len = bytes.len() as u64;
            state.metrics().record_lfs_request("download", "ok");
            state.metrics().record_lfs_bytes("download", len);
            let mut resp = (StatusCode::OK, bytes).into_response();
            resp.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
            if let Ok(etag) = HeaderValue::from_str(&format!("\"{oid}\"")) {
                resp.headers_mut().insert(ETAG, etag);
            }
            if let Ok(cl) = HeaderValue::from_str(&len.to_string()) {
                resp.headers_mut().insert(CONTENT_LENGTH, cl);
            }
            if let Some(vid) = version_id
                && let Ok(hv) = HeaderValue::from_str(&vid)
            {
                resp.headers_mut().insert(X_AMZ_VERSION_ID, hv);
            }
            resp
        }
        Ok(None) => {
            state.metrics().record_lfs_request("download", "not_found");
            lfs_error(StatusCode::NOT_FOUND, "LFS object not found")
        }
        Err(err) => {
            state.metrics().record_lfs_request("download", "error");
            depot_error_to_lfs(err)
        }
    }
}

async fn head_object_http(
    State(state): State<AppState>,
    Path((org, repo, oid)): Path<(String, String, String)>,
) -> Response {
    if !state.config().lfs.enabled {
        return StatusCode::NOT_FOUND.into_response();
    }

    match state.lfs().head_object(&org, &repo, &oid).await {
        Ok(Some(meta)) => {
            state.metrics().record_lfs_request("head", "ok");
            let mut resp = StatusCode::OK.into_response();
            resp.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
            if let Ok(etag) = HeaderValue::from_str(&format!("\"{oid}\"")) {
                resp.headers_mut().insert(ETAG, etag);
            }
            if let Ok(cl) = HeaderValue::from_str(&meta.size_bytes.to_string()) {
                resp.headers_mut().insert(CONTENT_LENGTH, cl);
            }
            if let Some(vid) = meta.version_id
                && let Ok(hv) = HeaderValue::from_str(&vid)
            {
                resp.headers_mut().insert(X_AMZ_VERSION_ID, hv);
            }
            resp
        }
        Ok(None) => {
            state.metrics().record_lfs_request("head", "not_found");
            StatusCode::NOT_FOUND.into_response()
        }
        Err(err) => {
            state.metrics().record_lfs_request("head", "error");
            depot_error_to_lfs(err)
        }
    }
}

async fn verify_http(
    State(state): State<AppState>,
    Path((org, repo)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    if !state.config().lfs.enabled {
        return lfs_error(StatusCode::NOT_FOUND, "Git LFS is disabled");
    }

    let spec: LfsObjectSpec = match serde_json::from_slice(&body) {
        Ok(parsed) => parsed,
        Err(err) => {
            state.metrics().record_lfs_request("verify", "bad_request");
            return lfs_error(
                StatusCode::BAD_REQUEST,
                &format!("invalid LFS verify request JSON: {err}"),
            );
        }
    };

    match state.lfs().verify_object(&org, &repo, &spec).await {
        Ok(()) => {
            state.metrics().record_lfs_request("verify", "ok");
            StatusCode::OK.into_response()
        }
        Err(err) => {
            state.metrics().record_lfs_request("verify", "error");
            depot_error_to_lfs(err)
        }
    }
}

fn lfs_json<T: Serialize>(status: StatusCode, value: &T) -> Response {
    let body = serde_json::to_vec(value).unwrap_or_default();
    let mut resp = (status, body).into_response();
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(LFS_MEDIA_TYPE));
    resp
}

fn lfs_error(status: StatusCode, message: &str) -> Response {
    lfs_json(
        status,
        &LfsErrorBody {
            message: message.to_string(),
        },
    )
}

fn depot_error_to_lfs(err: DepotError) -> Response {
    let status = match &err {
        DepotError::InvalidRepoId(_) | DepotError::Lfs(_) => StatusCode::UNPROCESSABLE_ENTITY,
        DepotError::NotFound(_) => StatusCode::NOT_FOUND,
        DepotError::HttpStatus { .. } | DepotError::Http(_) => StatusCode::BAD_GATEWAY,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    lfs_error(status, &err.to_string())
}

fn request_base_url(headers: &HeaderMap, state: &AppState) -> String {
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("http");
    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get(HOST))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| state.status().http_addr);
    format!("{scheme}://{host}")
}
