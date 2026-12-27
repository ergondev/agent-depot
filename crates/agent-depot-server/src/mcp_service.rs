//! Stateless Streamable HTTP MCP endpoint (`/mcp`).
//!
//! Enforces strict statelessness (zero `Mcp-Session-Id` headers issued, stored,
//! or required), returns `405 Method Not Allowed` with `Allow: POST` for `GET`
//! and `DELETE` requests, and evaluates multi-layer default-deny ACLs on every
//! `POST /mcp` call.

use std::sync::Arc;

use agent_depot::{
    EmbeddedDepotClient, JsonRpcRequest, JsonRpcResponse, ProbeResponse, authenticate_mcp_request,
    dispatch_mcp_request, rpc_code,
};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::{ALLOW, AUTHORIZATION};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::Value;

use crate::state::AppState;

/// Build the HTTP sub-router for the stateless Streamable HTTP MCP server.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/mcp",
            post(mcp_post_http)
                .get(mcp_method_not_allowed)
                .delete(mcp_method_not_allowed),
        )
        .route("/mcp/healthz", get(mcp_healthz))
        .route("/mcp/readyz", get(mcp_readyz))
}

async fn mcp_method_not_allowed() -> Response {
    let mut resp = (
        StatusCode::METHOD_NOT_ALLOWED,
        Json(serde_json::json!({
            "error": "stateless MCP server only accepts POST /mcp"
        })),
    )
        .into_response();
    resp.headers_mut()
        .insert(ALLOW, HeaderValue::from_static("POST"));
    resp
}

async fn mcp_healthz(State(state): State<AppState>) -> impl IntoResponse {
    if !state.config().mcp.enabled {
        return (
            StatusCode::NOT_FOUND,
            Json(ProbeResponse {
                status: "disabled".to_string(),
            }),
        );
    }
    (
        StatusCode::OK,
        Json(ProbeResponse {
            status: "ok".to_string(),
        }),
    )
}

async fn mcp_readyz(State(state): State<AppState>) -> impl IntoResponse {
    if !state.config().mcp.enabled {
        return (
            StatusCode::NOT_FOUND,
            Json(ProbeResponse {
                status: "disabled".to_string(),
            }),
        );
    }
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

async fn mcp_post_http(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    if !state.config().mcp.enabled {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "MCP server is disabled" })),
        )
            .into_response();
    }

    let auth_header = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok());
    let principal = match authenticate_mcp_request(&state.config().mcp, auth_header) {
        Ok(p) => p,
        Err(err) => {
            state
                .metrics()
                .record_mcp_request("auth", "none", "unauthorized");
            return (
                StatusCode::UNAUTHORIZED,
                Json(JsonRpcResponse::err(
                    Value::Null,
                    rpc_code::FORBIDDEN,
                    err.to_string(),
                )),
            )
                .into_response();
        }
    };

    let req: JsonRpcRequest = match serde_json::from_slice(&body) {
        Ok(parsed) => parsed,
        Err(err) => {
            state
                .metrics()
                .record_mcp_request("parse", "none", "parse_error");
            return (
                StatusCode::BAD_REQUEST,
                Json(JsonRpcResponse::err(
                    Value::Null,
                    rpc_code::PARSE_ERROR,
                    format!("invalid JSON-RPC payload: {err}"),
                )),
            )
                .into_response();
        }
    };

    let status_state = state.clone();
    let embedded = EmbeddedDepotClient::new(
        Arc::new(move || status_state.status()),
        state.mirrors().clone(),
        state.worktrees().clone(),
        state.icon_store().clone(),
        state.cargo_cache().clone(),
        state.npm_cache().clone(),
        state.oci_cache().clone(),
        state.backups().clone(),
        state.config().cache.max_bytes,
    )
    .with_bundles(state.bundles().clone())
    .with_artefacts(state.artefacts().clone())
    .with_contracts(
        agent_depot::canonical_storage_catalogue(state.config()),
        state.config().scratch.clone(),
    )
    .with_external_mounts(
        state.external_mounts().clone(),
        state.filedeck_client().cloned(),
    );

    let outcome = dispatch_mcp_request(&embedded, &principal, agent_depot::VERSION, req).await;
    state.metrics().record_mcp_request(
        &outcome.method,
        outcome.tool.as_deref().unwrap_or("none"),
        outcome.result_label,
    );

    match outcome.response {
        None => StatusCode::ACCEPTED.into_response(),
        Some(rpc_resp) => {
            let http_status = if outcome.forbidden {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::OK
            };
            (http_status, Json(rpc_resp)).into_response()
        }
    }
}
