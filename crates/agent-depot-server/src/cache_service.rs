use agent_depot::{CACHE_BACKEND_CARGO, CacheBackend, CacheFetchResponse, DepotError};
use axum::extract::{Path, State};
use axum::http::header::{CONTENT_TYPE, ETAG, HOST};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;

use crate::state::AppState;

const X_CACHE_HEADER: HeaderName = HeaderName::from_static("x-cache");

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// Build the HTTP sub-router for pull-through cache endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/cache/cargo/index/{*path}", get(cargo_index_http))
        .route(
            "/cache/cargo/crates/{crate_name}/{version}/download",
            get(cargo_crate_download_http),
        )
        .route("/v1/cache/stats", get(cache_stats_http))
}

async fn cargo_index_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(path): Path<String>,
) -> Response {
    let base_url = request_base_url(&headers, &state);
    match state.cargo_cache().fetch_index(&path, &base_url).await {
        Ok(fetched) => {
            record_fetch_metrics(&state, &fetched).await;
            let default_ct = if path == "config.json" {
                "application/json"
            } else {
                "text/plain; charset=utf-8"
            };
            build_cache_response(fetched, default_ct)
        }
        Err(err) => {
            state
                .metrics()
                .record_cache_request(CACHE_BACKEND_CARGO, "error");
            depot_error_to_http(err)
        }
    }
}

async fn cargo_crate_download_http(
    State(state): State<AppState>,
    Path((crate_name, version)): Path<(String, String)>,
) -> Response {
    match state.cargo_cache().fetch_crate(&crate_name, &version).await {
        Ok(fetched) => {
            record_fetch_metrics(&state, &fetched).await;
            build_cache_response(fetched, "application/gzip")
        }
        Err(err) => {
            state
                .metrics()
                .record_cache_request(CACHE_BACKEND_CARGO, "error");
            depot_error_to_http(err)
        }
    }
}

async fn cache_stats_http(State(state): State<AppState>) -> Response {
    match state.cargo_cache().stats().await {
        Ok(stats) => {
            state.metrics().set_cache_stored_bytes(stats.stored_bytes);
            (StatusCode::OK, Json(stats)).into_response()
        }
        Err(err) => depot_error_to_http(err),
    }
}

async fn record_fetch_metrics(state: &AppState, fetched: &CacheFetchResponse) {
    state
        .metrics()
        .record_cache_request(CACHE_BACKEND_CARGO, fetched.outcome.as_metric_label());
    if let Some(duration) = fetched.upstream_duration_seconds {
        state
            .metrics()
            .observe_cache_upstream_duration(CACHE_BACKEND_CARGO, duration);
    }
    if let Ok((_, stored_bytes)) = state.cargo_cache().store().storage_usage().await {
        state.metrics().set_cache_stored_bytes(stored_bytes);
    }
}

fn build_cache_response(fetched: CacheFetchResponse, default_content_type: &str) -> Response {
    let mut resp = (StatusCode::OK, fetched.data).into_response();
    let ct = fetched
        .content_type
        .as_deref()
        .unwrap_or(default_content_type);
    if let Ok(val) = HeaderValue::from_str(ct) {
        resp.headers_mut().insert(CONTENT_TYPE, val);
    }
    if let Some(etag) = fetched.etag
        && let Ok(val) = HeaderValue::from_str(&etag)
    {
        resp.headers_mut().insert(ETAG, val);
    }
    if let Ok(val) = HeaderValue::from_str(fetched.outcome.as_metric_label()) {
        resp.headers_mut().insert(X_CACHE_HEADER, val);
    }
    resp
}

fn request_base_url(headers: &HeaderMap, state: &AppState) -> String {
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("http");

    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get(HOST))
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| state.status().http_addr);

    format!("{scheme}://{host}")
}

fn depot_error_to_http(err: DepotError) -> Response {
    let status = match &err {
        DepotError::NotFound(_) => StatusCode::NOT_FOUND,
        DepotError::Cache(msg) if msg.starts_with("invalid ") => StatusCode::BAD_REQUEST,
        DepotError::Http(_) | DepotError::HttpStatus { .. } => StatusCode::BAD_GATEWAY,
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
