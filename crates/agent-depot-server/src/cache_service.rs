use agent_depot::{
    CACHE_BACKEND_BUILD, CACHE_BACKEND_CARGO, CACHE_BACKEND_NPM, CACHE_BACKEND_OCI, CacheBackend,
    CacheFetchResponse, CacheStats, CacheTier, DOCKER_CONTENT_DIGEST_HEADER,
    DOCKER_DISTRIBUTION_API_VERSION_HEADER, DepotError, OciFetchResponse, SharedBuildCacheStats,
};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::header::{ACCEPT, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, ETAG, HOST};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::state::AppState;

const X_CACHE_HEADER: HeaderName = HeaderName::from_static("x-cache");
const X_CACHE_TIER_HEADER: HeaderName = HeaderName::from_static("x-cache-tier");

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

#[derive(Debug, Default, Deserialize)]
struct TarballQuery {
    sha256: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct BuildCacheQuery {
    no_peer_forward: Option<String>,
}

#[derive(Debug, Serialize)]
struct ExtendedCacheStats {
    #[serde(flatten)]
    totals: CacheStats,
    build: SharedBuildCacheStats,
    sharing_mode: String,
    trust_domain: String,
}

#[derive(Debug, Default, Deserialize)]
struct EvictRequest {
    max_bytes: Option<u64>,
}

/// Build the HTTP sub-router for pull-through cache endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/cache/cargo/index/{*path}", get(cargo_index_http))
        .route(
            "/cache/cargo/crates/{crate_name}/{version}/download",
            get(cargo_crate_download_http),
        )
        .route("/cache/npm/tarballs/{*path}", get(npm_tarball_http))
        .route("/cache/npm/{package}", get(npm_packument_http))
        .route(
            "/cache/npm/{scope}/{package}",
            get(npm_scoped_packument_http),
        )
        .route("/cache/oci/v2/", get(oci_v2_ping_http))
        .route("/cache/oci/v2", get(oci_v2_ping_http))
        .route("/cache/oci/v2/{*path}", get(oci_v2_dispatch_http))
        .route(
            "/cache/build/{trust_domain}/{tool}/{digest}",
            get(build_cache_get_http)
                .head(build_cache_head_http)
                .put(build_cache_put_http),
        )
        .route("/v1/cache/stats", get(cache_stats_http))
        .route("/v1/cache/evict", post(cache_evict_http))
}

async fn cargo_index_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(path): Path<String>,
) -> Response {
    let base_url = request_base_url(&headers, &state);
    match state.cargo_cache().fetch_index(&path, &base_url).await {
        Ok(fetched) => {
            record_fetch_metrics(&state, CACHE_BACKEND_CARGO, &fetched).await;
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
            record_fetch_metrics(&state, CACHE_BACKEND_CARGO, &fetched).await;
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

async fn npm_packument_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(package): Path<String>,
) -> Response {
    let base_url = request_base_url(&headers, &state);
    serve_npm_packument(&state, &package, &base_url).await
}

async fn npm_scoped_packument_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((scope, package)): Path<(String, String)>,
) -> Response {
    if !scope.starts_with('@') {
        state
            .metrics()
            .record_cache_request(CACHE_BACKEND_NPM, "error");
        return depot_error_to_http(DepotError::Cache(format!(
            "invalid scoped npm package '{scope}/{package}'"
        )));
    }
    let base_url = request_base_url(&headers, &state);
    let combined = format!("{scope}/{package}");
    serve_npm_packument(&state, &combined, &base_url).await
}

async fn serve_npm_packument(state: &AppState, package: &str, base_url: &str) -> Response {
    match state.npm_cache().fetch_packument(package, base_url).await {
        Ok(fetched) => {
            record_fetch_metrics(state, CACHE_BACKEND_NPM, &fetched).await;
            build_cache_response(fetched, "application/json")
        }
        Err(err) => {
            state
                .metrics()
                .record_cache_request(CACHE_BACKEND_NPM, "error");
            depot_error_to_http(err)
        }
    }
}

async fn npm_tarball_http(
    State(state): State<AppState>,
    Path(path): Path<String>,
    Query(query): Query<TarballQuery>,
) -> Response {
    match state
        .npm_cache()
        .fetch_tarball(&path, query.sha256.as_deref())
        .await
    {
        Ok(fetched) => {
            record_fetch_metrics(&state, CACHE_BACKEND_NPM, &fetched).await;
            build_cache_response(fetched, "application/gzip")
        }
        Err(err) => {
            state
                .metrics()
                .record_cache_request(CACHE_BACKEND_NPM, "error");
            depot_error_to_http(err)
        }
    }
}

async fn oci_v2_ping_http() -> Response {
    let mut resp = (StatusCode::OK, Json(serde_json::json!({}))).into_response();
    resp.headers_mut().insert(
        HeaderName::from_static(DOCKER_DISTRIBUTION_API_VERSION_HEADER),
        HeaderValue::from_static("registry/2.0"),
    );
    resp
}

async fn oci_v2_dispatch_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(path): Path<String>,
) -> Response {
    if let Some((name, reference)) = split_oci_path(&path, "/manifests/") {
        let accept = headers.get(ACCEPT).and_then(|v| v.to_str().ok());
        return match state
            .oci_cache()
            .fetch_manifest(name, reference, accept)
            .await
        {
            Ok(fetched) => {
                record_fetch_metrics(&state, CACHE_BACKEND_OCI, &fetched.fetch).await;
                build_oci_response(fetched, "application/vnd.oci.image.manifest.v1+json")
            }
            Err(err) => {
                state
                    .metrics()
                    .record_cache_request(CACHE_BACKEND_OCI, "error");
                depot_error_to_http(err)
            }
        };
    }

    if let Some((name, digest)) = split_oci_path(&path, "/blobs/") {
        return match state.oci_cache().fetch_blob(name, digest).await {
            Ok(fetched) => {
                record_fetch_metrics(&state, CACHE_BACKEND_OCI, &fetched.fetch).await;
                build_oci_response(fetched, "application/octet-stream")
            }
            Err(err) => {
                state
                    .metrics()
                    .record_cache_request(CACHE_BACKEND_OCI, "error");
                depot_error_to_http(err)
            }
        };
    }

    (
        StatusCode::NOT_FOUND,
        Json(ErrorBody {
            error: format!("unknown OCI v2 path '/v2/{path}'"),
        }),
    )
        .into_response()
}

fn split_oci_path<'a>(path: &'a str, marker: &str) -> Option<(&'a str, &'a str)> {
    let idx = path.rfind(marker)?;
    let name = &path[..idx];
    let tail = &path[idx + marker.len()..];
    if name.is_empty() || tail.is_empty() {
        return None;
    }
    Some((name, tail))
}

async fn build_cache_get_http(
    State(state): State<AppState>,
    Path((trust_domain, tool, digest)): Path<(String, String, String)>,
    Query(query): Query<BuildCacheQuery>,
) -> Response {
    let no_forward = query
        .no_peer_forward
        .as_deref()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let allow_peer_pull = !no_forward;

    match state
        .build_cache()
        .get(&trust_domain, &tool, &digest, allow_peer_pull)
        .await
    {
        Ok(Some(fetched)) => {
            let len = fetched.bytes.len() as u64;
            state
                .metrics()
                .record_cache_tier_hit(CACHE_BACKEND_BUILD, fetched.tier.as_metric_label());
            state.metrics().record_cache_request(
                CACHE_BACKEND_BUILD,
                if fetched.tier == CacheTier::L1Local {
                    "hit"
                } else {
                    "miss"
                },
            );
            match fetched.tier {
                CacheTier::L1Local => {
                    if no_forward {
                        state.metrics().record_cache_cross_node_bytes("tx", len);
                    }
                }
                CacheTier::L2Peer | CacheTier::L2ObjectStore => {
                    state.metrics().record_cache_cross_node_bytes("rx", len);
                }
            }

            let mut resp = (StatusCode::OK, fetched.bytes).into_response();
            let ct = fetched
                .content_type
                .as_deref()
                .unwrap_or("application/octet-stream");
            if let Ok(val) = HeaderValue::from_str(ct) {
                resp.headers_mut().insert(CONTENT_TYPE, val);
            }
            if let Ok(val) = HeaderValue::from_str(fetched.tier.as_header_value()) {
                resp.headers_mut().insert(X_CACHE_TIER_HEADER, val);
            }
            if let Ok(val) = HeaderValue::from_str(&len.to_string()) {
                resp.headers_mut().insert(CONTENT_LENGTH, val);
            }
            resp
        }
        Ok(None) => {
            state
                .metrics()
                .record_cache_request(CACHE_BACKEND_BUILD, "miss");
            StatusCode::NOT_FOUND.into_response()
        }
        Err(err) => {
            state
                .metrics()
                .record_cache_request(CACHE_BACKEND_BUILD, "error");
            depot_error_to_http(err)
        }
    }
}

async fn build_cache_head_http(
    State(state): State<AppState>,
    Path((trust_domain, tool, digest)): Path<(String, String, String)>,
) -> Response {
    match state
        .build_cache()
        .head(&trust_domain, &tool, &digest)
        .await
    {
        Ok(Some((tier, size_bytes))) => {
            let mut resp = StatusCode::OK.into_response();
            if let Ok(val) = HeaderValue::from_str(tier.as_header_value()) {
                resp.headers_mut().insert(X_CACHE_TIER_HEADER, val);
            }
            if let Ok(val) = HeaderValue::from_str(&size_bytes.to_string()) {
                resp.headers_mut().insert(CONTENT_LENGTH, val);
            }
            resp
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn build_cache_put_http(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((trust_domain, tool, digest)): Path<(String, String, String)>,
    body: Bytes,
) -> Response {
    let auth_header = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok());
    if !state.build_cache().is_write_authorized(auth_header) {
        return (
            StatusCode::FORBIDDEN,
            Json(ErrorBody {
                error: "build cache writes are disabled; provide a valid warmer bearer token"
                    .to_string(),
            }),
        )
            .into_response();
    }

    let content_type = headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok());
    let len = body.len() as u64;
    match state
        .build_cache()
        .put(&trust_domain, &tool, &digest, content_type, &body)
        .await
    {
        Ok(sha256) => {
            state.metrics().record_cache_cross_node_bytes("rx", len);
            if let Ok((_, stored_bytes)) = state.build_cache().store().storage_usage().await {
                state.metrics().set_cache_stored_bytes(stored_bytes);
            }
            (
                StatusCode::CREATED,
                Json(serde_json::json!({
                    "trust_domain": trust_domain,
                    "tool": tool,
                    "digest": digest,
                    "sha256": sha256,
                    "size_bytes": len,
                })),
            )
                .into_response()
        }
        Err(err) => {
            state
                .metrics()
                .record_cache_request(CACHE_BACKEND_BUILD, "error");
            depot_error_to_http(err)
        }
    }
}

async fn cache_stats_http(State(state): State<AppState>) -> Response {
    let cargo = match state.cargo_cache().stats().await {
        Ok(s) => s,
        Err(err) => return depot_error_to_http(err),
    };
    let npm = match state.npm_cache().stats().await {
        Ok(s) => s,
        Err(err) => return depot_error_to_http(err),
    };
    let oci = match state.oci_cache().stats().await {
        Ok(s) => s,
        Err(err) => return depot_error_to_http(err),
    };
    let build = match state.build_cache().stats().await {
        Ok(s) => s,
        Err(err) => return depot_error_to_http(err),
    };

    let totals = CacheStats {
        entries: cargo.entries,
        stored_bytes: cargo.stored_bytes,
        hits: cargo.hits + npm.hits + oci.hits + build.stats.hits,
        misses: cargo.misses + npm.misses + oci.misses + build.stats.misses,
        revalidated: cargo.revalidated + npm.revalidated + oci.revalidated,
        stale: cargo.stale + npm.stale + oci.stale,
        errors: cargo.errors + npm.errors + oci.errors + build.stats.errors,
    };

    state.metrics().set_cache_stored_bytes(totals.stored_bytes);
    let sharing_mode = build.sharing_mode.as_str().to_string();
    let trust_domain = build.trust_domain.clone();
    (
        StatusCode::OK,
        Json(ExtendedCacheStats {
            totals,
            build,
            sharing_mode,
            trust_domain,
        }),
    )
        .into_response()
}

async fn cache_evict_http(State(state): State<AppState>, body: Bytes) -> Response {
    let max_bytes = if body.is_empty() {
        state.config().cache.max_bytes
    } else {
        match serde_json::from_slice::<EvictRequest>(&body) {
            Ok(req) => req.max_bytes.or(state.config().cache.max_bytes),
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ErrorBody {
                        error: format!("invalid evict request body: {err}"),
                    }),
                )
                    .into_response();
            }
        }
    };

    match state.cargo_cache().store().evict_lru(max_bytes).await {
        Ok(report) => {
            state
                .metrics()
                .set_cache_stored_bytes(report.remaining_bytes);
            (StatusCode::OK, Json(report)).into_response()
        }
        Err(err) => depot_error_to_http(err),
    }
}

async fn record_fetch_metrics(state: &AppState, backend: &str, fetched: &CacheFetchResponse) {
    state
        .metrics()
        .record_cache_request(backend, fetched.outcome.as_metric_label());
    if let Some(duration) = fetched.upstream_duration_seconds {
        state
            .metrics()
            .observe_cache_upstream_duration(backend, duration);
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

fn build_oci_response(fetched: OciFetchResponse, default_content_type: &str) -> Response {
    let content_length = fetched.content_length;
    let digest = fetched.docker_content_digest;
    let mut resp = build_cache_response(fetched.fetch, default_content_type);
    if let Ok(val) = HeaderValue::from_str(&digest) {
        resp.headers_mut()
            .insert(HeaderName::from_static(DOCKER_CONTENT_DIGEST_HEADER), val);
    }
    resp.headers_mut().insert(
        HeaderName::from_static(DOCKER_DISTRIBUTION_API_VERSION_HEADER),
        HeaderValue::from_static("registry/2.0"),
    );
    if let Ok(val) = HeaderValue::from_str(&content_length.to_string()) {
        resp.headers_mut().insert(CONTENT_LENGTH, val);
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
        DepotError::Cache(msg) if msg.contains("digest verification failed") => {
            StatusCode::BAD_GATEWAY
        }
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
