//! HTTP handlers for Git `bundle-uri` chain generation, manifests, and bundle streaming.

use agent_depot::DepotError;
use axum::extract::{Path, Query, State};
use axum::http::header::{ACCEPT, CONTENT_LENGTH, CONTENT_TYPE, ETAG, HOST};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::state::AppState;

/// Optional query parameters for `POST /v1/bundles/{org}/{repo}`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct GenerateBundleQuery {
    #[serde(default)]
    pub force_base: bool,
}

/// Optional query parameters for `GET /v1/bundles/{org}/{repo}/manifest`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct BundleManifestQuery {
    #[serde(default)]
    pub format: Option<String>,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// Build the HTTP sub-router for Git `bundle-uri` endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/bundles/{org}/{repo}", post(generate_bundle_http))
        .route(
            "/v1/bundles/{org}/{repo}/manifest",
            get(get_bundle_manifest_http),
        )
        .route(
            "/v1/bundles/{org}/{repo}/{bundle_id}",
            get(download_bundle_http),
        )
}

async fn generate_bundle_http(
    State(state): State<AppState>,
    Path((org, repo)): Path<(String, String)>,
    Query(query): Query<GenerateBundleQuery>,
) -> Response {
    let prev_len = state
        .bundles()
        .get_manifest(&org, &repo)
        .await
        .ok()
        .flatten()
        .map(|m| m.bundles.len())
        .unwrap_or(0);
    let prev_token = state
        .bundles()
        .get_manifest(&org, &repo)
        .await
        .ok()
        .flatten()
        .and_then(|m| m.bundles.last().map(|b| b.creation_token))
        .unwrap_or(0);

    match state
        .bundles()
        .generate_bundle(&org, &repo, query.force_base)
        .await
    {
        Ok(manifest) => {
            if let Some(latest) = manifest.bundles.last() {
                let is_new = query.force_base
                    || manifest.bundles.len() != prev_len
                    || latest.creation_token != prev_token;
                if is_new {
                    state.metrics().record_bundle_generated(
                        latest.kind.as_str(),
                        "ok",
                        latest.size_bytes,
                    );
                }
            }
            (StatusCode::OK, Json(manifest)).into_response()
        }
        Err(err) => {
            let kind = if query.force_base {
                "base"
            } else {
                "incremental"
            };
            state.metrics().record_bundle_generated(kind, "error", 0);
            depot_error_to_http(err)
        }
    }
}

async fn get_bundle_manifest_http(
    State(state): State<AppState>,
    Path((org, repo)): Path<(String, String)>,
    Query(query): Query<BundleManifestQuery>,
    headers: HeaderMap,
) -> Response {
    let manifest = match state.bundles().get_manifest(&org, &repo).await {
        Ok(Some(m)) => m,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("no bundle manifest found for '{org}/{repo}'"),
                }),
            )
                .into_response();
        }
        Err(err) => return depot_error_to_http(err),
    };

    let wants_json = query
        .format
        .as_deref()
        .is_some_and(|f| f.eq_ignore_ascii_case("json"))
        || headers
            .get(ACCEPT)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("application/json"));

    if wants_json {
        return (StatusCode::OK, Json(manifest)).into_response();
    }

    let base_url = state
        .bundles()
        .bundle_uri_base_url()
        .map(ToOwned::to_owned)
        .or_else(|| {
            headers
                .get(HOST)
                .and_then(|v| v.to_str().ok())
                .map(|host| format!("http://{host}"))
        })
        .unwrap_or_else(|| format!("http://{}", state.status().http_addr));

    let body = manifest.render_git_bundle_list(&base_url);
    let mut resp = (StatusCode::OK, body).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

async fn download_bundle_http(
    State(state): State<AppState>,
    Path((org, repo, bundle_id)): Path<(String, String, String)>,
) -> Response {
    match state
        .bundles()
        .download_bundle(&org, &repo, &bundle_id)
        .await
    {
        Ok(Some((bytes, entry))) => {
            let len = bytes.len();
            let mut resp = (StatusCode::OK, bytes).into_response();
            resp.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
            if let Ok(val) = HeaderValue::from_str(&len.to_string()) {
                resp.headers_mut().insert(CONTENT_LENGTH, val);
            }
            if let Ok(etag) = HeaderValue::from_str(&format!("\"{}\"", entry.sha256)) {
                resp.headers_mut().insert(ETAG, etag);
            }
            resp
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("bundle '{bundle_id}' not found for '{org}/{repo}'"),
            }),
        )
            .into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

fn depot_error_to_http(err: DepotError) -> Response {
    let status = match &err {
        DepotError::InvalidRepoId(_) => StatusCode::BAD_REQUEST,
        DepotError::NotFound(_) => StatusCode::NOT_FOUND,
        DepotError::Mirror(msg) if msg.starts_with("invalid ") => StatusCode::BAD_REQUEST,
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
