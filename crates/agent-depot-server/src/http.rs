use axum::Json;
use axum::Router;
use axum::extract::{MatchedPath, Request, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use agent_depot::ProbeResponse;

use crate::artefacts_service;
use crate::backup_service;
use crate::bundles_service;
use crate::cache_service;
use crate::contracts_service;
use crate::external_mounts_service;
use crate::icons_service::{
    get_icon_manifest_http, get_org_icon_http, get_repo_icon_http, put_org_icon_http,
    put_repo_icon_http, sync_icons_http,
};
use crate::lfs_service;
use crate::mcp_service;
use crate::mirrors_service;
use crate::scratch_reclaim_service;
use crate::state::AppState;
use crate::turn_commits_service;
use crate::webhooks::{handle_github_webhook, handle_gitlab_webhook};
use crate::worktrees_service;

const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Build the `axum` HTTP router for health probes, metrics, webhooks, and status endpoints.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/v1/status", get(status))
        .route("/v1/icons/manifest", get(get_icon_manifest_http))
        .route(
            "/v1/icons/{org}",
            get(get_org_icon_http).put(put_org_icon_http),
        )
        .route(
            "/v1/icons/{org}/{repo}",
            get(get_repo_icon_http).put(put_repo_icon_http),
        )
        .route("/v1/sync/icons", post(sync_icons_http))
        .merge(mirrors_service::routes())
        .merge(worktrees_service::routes())
        .merge(cache_service::routes())
        .merge(backup_service::routes())
        .merge(bundles_service::routes())
        .merge(lfs_service::routes())
        .merge(artefacts_service::routes())
        .merge(turn_commits_service::routes(
            state.clone(),
            state.config().turn_commits.max_body_bytes,
        ))
        .merge(contracts_service::routes())
        .merge(scratch_reclaim_service::routes())
        .merge(external_mounts_service::routes())
        .merge(mcp_service::routes())
        .route("/webhooks/github", post(handle_github_webhook))
        .route("/webhooks/gitlab", post(handle_gitlab_webhook))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            record_http_metrics,
        ))
        .with_state(state)
}

async fn record_http_metrics(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let method = request.method().as_str().to_string();
    let path = request
        .extensions()
        .get::<MatchedPath>()
        .map(|matched| matched.as_str().to_string())
        .unwrap_or_else(|| request.uri().path().to_string());

    let response = next.run(request).await;
    state
        .metrics()
        .record_http_request(&method, &path, response.status().as_u16());
    response
}

async fn healthz() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(ProbeResponse {
            status: "ok".to_string(),
        }),
    )
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    if state.is_ready() {
        (
            StatusCode::OK,
            Json(ProbeResponse {
                status: "ready".to_string(),
            }),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ProbeResponse {
                status: "not_ready".to_string(),
            }),
        )
    }
}

async fn metrics(State(state): State<AppState>) -> Response {
    if !state.config().observability.metrics_enabled {
        return (StatusCode::NOT_FOUND, "metrics disabled").into_response();
    }

    match state.metrics().render_text() {
        Ok(body) => {
            let mut resp = (StatusCode::OK, body).into_response();
            resp.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static(PROMETHEUS_CONTENT_TYPE),
            );
            resp
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to encode metrics: {err}"),
        )
            .into_response(),
    }
}

async fn status(State(state): State<AppState>) -> impl IntoResponse {
    (StatusCode::OK, Json(state.status()))
}
