//! HTTP endpoints, gRPC helpers, and cross-node sync engine for canonical icons.

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, ETAG, IF_NONE_MATCH};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

use agent_depot::{
    DepotError, DepotGrpcClient, IconAsset, IconKey, IconManifest, IconStore, Result, SyncMode,
};
use agent_depot_proto::v1::{
    GetIconBlobResponse, GetIconManifestResponse, IconAsset as ProtoIconAsset, PeerInfo,
    SyncPeersResponse,
};

use crate::metrics::Metrics;
use crate::state::AppState;

const ICON_CACHE_CONTROL: &str = "public, max-age=300, must-revalidate";

/// Optional query parameters for `GET /v1/icons/manifest`.
#[derive(Debug, Default, Deserialize)]
pub struct ManifestQuery {
    pub prefix: Option<String>,
}

/// Optional JSON request body for `POST /v1/sync/icons`.
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct SyncIconsRequest {
    /// Optional subset of peer endpoints to sync (used in `PeerToPeer` mode).
    pub peers: Vec<String>,
    /// When `true`, force re-fetching all icons from upstream/peers even if SHA-256 matches.
    pub full_resync: bool,
}

/// Per-endpoint sync outcome returned by [`sync_icons`] and `POST /v1/sync/icons`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerSyncOutcome {
    pub endpoint: String,
    pub state: String,
    pub pulled: usize,
    pub pushed: usize,
    pub last_seen_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Aggregate result of a cross-node icon sync run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IconSyncReport {
    pub mode: SyncMode,
    pub pulled: usize,
    pub pushed: usize,
    pub peers: Vec<PeerSyncOutcome>,
}

/// Error JSON payload for icon HTTP endpoints.
#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

fn json_error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(ErrorBody { error: msg.into() })).into_response()
}

/// Format a strong HTTP `ETag` header value for a SHA-256 digest.
fn format_etag(sha256: &str) -> String {
    format!("\"{sha256}\"")
}

/// Check whether an `If-None-Match` header matches `sha256`.
fn etag_matches(headers: &HeaderMap, sha256: &str) -> bool {
    let Some(raw) = headers.get(IF_NONE_MATCH).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let expected = format_etag(sha256);
    raw.split(',').any(|candidate| {
        let trimmed = candidate.trim();
        if trimmed == "*" {
            return true;
        }
        let normalized = trimmed.strip_prefix("W/").unwrap_or(trimmed);
        normalized == expected || normalized.trim_matches('"') == sha256
    })
}

/// Convert domain [`IconAsset`] to protobuf [`ProtoIconAsset`].
pub fn asset_to_proto(asset: &IconAsset) -> ProtoIconAsset {
    ProtoIconAsset {
        id: asset.id.clone(),
        content_type: asset.content_type.clone(),
        sha256: asset.sha256.clone(),
        size_bytes: asset.size_bytes,
        updated_at: asset.updated_at.to_rfc3339(),
    }
}

/// Convert protobuf [`ProtoIconAsset`] to domain [`IconAsset`].
pub fn proto_to_asset(proto: ProtoIconAsset) -> IconAsset {
    let updated_at = DateTime::parse_from_rfc3339(&proto.updated_at)
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    IconAsset {
        id: proto.id,
        content_type: proto.content_type,
        sha256: proto.sha256,
        size_bytes: proto.size_bytes,
        updated_at,
    }
}

/// `GET /v1/icons/manifest` — return JSON manifest of all stored canonical icons.
pub async fn get_icon_manifest_http(
    State(state): State<AppState>,
    Query(query): Query<ManifestQuery>,
) -> Response {
    match state.icon_store().manifest(query.prefix.as_deref()) {
        Ok(manifest) => {
            state.metrics().record_icon_request("manifest", "ok");
            if query.prefix.as_deref().unwrap_or_default().is_empty() {
                state.metrics().set_icons_stored(manifest.icons.len());
            }
            (StatusCode::OK, Json(manifest)).into_response()
        }
        Err(err) => {
            state.metrics().record_icon_request("manifest", "error");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
        }
    }
}

/// `GET /v1/icons/{org}` — serve canonical organisation avatar bytes with `ETag` and `304`.
pub async fn get_org_icon_http(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
) -> Response {
    let key = match IconKey::org(org) {
        Ok(k) => k,
        Err(err) => {
            state.metrics().record_icon_request("get", "invalid");
            return json_error(StatusCode::BAD_REQUEST, err.to_string());
        }
    };
    serve_icon(&state, &key, &headers)
}

/// `GET /v1/icons/{org}/{repo}` — serve canonical repository favicon bytes with `ETag` and `304`.
pub async fn get_repo_icon_http(
    State(state): State<AppState>,
    Path((org, repo)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let key = match IconKey::repo(org, repo) {
        Ok(k) => k,
        Err(err) => {
            state.metrics().record_icon_request("get", "invalid");
            return json_error(StatusCode::BAD_REQUEST, err.to_string());
        }
    };
    serve_icon(&state, &key, &headers)
}

fn serve_icon(state: &AppState, key: &IconKey, headers: &HeaderMap) -> Response {
    let entry = match state.icon_store().get(key) {
        Ok(Some(found)) => found,
        Ok(None) => {
            state.metrics().record_icon_request("get", "not_found");
            return json_error(StatusCode::NOT_FOUND, format!("icon '{key}' not found"));
        }
        Err(err) => {
            state.metrics().record_icon_request("get", "error");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
        }
    };

    let (asset, bytes) = entry;
    let etag_val = format_etag(&asset.sha256);

    if etag_matches(headers, &asset.sha256) {
        state.metrics().record_icon_request("get", "not_modified");
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        if let Ok(hv) = HeaderValue::from_str(&etag_val) {
            resp.headers_mut().insert(ETAG, hv);
        }
        resp.headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static(ICON_CACHE_CONTROL));
        return resp;
    }

    state.metrics().record_icon_request("get", "ok");
    let mut resp = (StatusCode::OK, bytes).into_response();
    if let Ok(ct) = HeaderValue::from_str(&asset.content_type) {
        resp.headers_mut().insert(CONTENT_TYPE, ct);
    }
    if let Ok(hv) = HeaderValue::from_str(&etag_val) {
        resp.headers_mut().insert(ETAG, hv);
    }
    resp.headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static(ICON_CACHE_CONTROL));
    resp
}

/// `PUT /v1/icons/{org}` — store or update an organisation avatar.
pub async fn put_org_icon_http(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let key = match IconKey::org(org) {
        Ok(k) => k,
        Err(err) => {
            state.metrics().record_icon_request("put", "invalid");
            return json_error(StatusCode::BAD_REQUEST, err.to_string());
        }
    };
    store_icon(&state, &key, &headers, &body)
}

/// `PUT /v1/icons/{org}/{repo}` — store or update a repository favicon.
pub async fn put_repo_icon_http(
    State(state): State<AppState>,
    Path((org, repo)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let key = match IconKey::repo(org, repo) {
        Ok(k) => k,
        Err(err) => {
            state.metrics().record_icon_request("put", "invalid");
            return json_error(StatusCode::BAD_REQUEST, err.to_string());
        }
    };
    store_icon(&state, &key, &headers, &body)
}

fn store_icon(state: &AppState, key: &IconKey, headers: &HeaderMap, body: &[u8]) -> Response {
    let content_type = headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok());
    match state.icon_store().put(key, content_type, body) {
        Ok(asset) => {
            state.metrics().record_icon_request("put", "ok");
            if let Ok(count) = state.icon_store().count() {
                state.metrics().set_icons_stored(count);
            }
            state.notify_peer_sync();
            let etag_val = format_etag(&asset.sha256);
            let mut resp = (StatusCode::OK, Json(asset)).into_response();
            if let Ok(hv) = HeaderValue::from_str(&etag_val) {
                resp.headers_mut().insert(ETAG, hv);
            }
            resp
        }
        Err(DepotError::Icon(msg)) => {
            state.metrics().record_icon_request("put", "invalid");
            json_error(StatusCode::BAD_REQUEST, msg)
        }
        Err(err) => {
            state.metrics().record_icon_request("put", "error");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
        }
    }
}

/// `POST /v1/sync/icons` — trigger on-demand icon sync with central hub or configured peers.
pub async fn sync_icons_http(State(state): State<AppState>, body: Bytes) -> Response {
    let req: SyncIconsRequest = if body.is_empty() {
        SyncIconsRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(parsed) => parsed,
            Err(err) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    format!("invalid sync request JSON: {err}"),
                );
            }
        }
    };

    match sync_icons(&state, &req.peers, req.full_resync).await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(err) => json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

/// Handle gRPC `DepotService::GetIconManifest`.
pub fn handle_grpc_get_icon_manifest(
    state: &AppState,
    prefix: &str,
) -> std::result::Result<GetIconManifestResponse, Box<tonic::Status>> {
    let filter = (!prefix.is_empty()).then_some(prefix);
    match state.icon_store().manifest(filter) {
        Ok(manifest) => {
            state.metrics().record_icon_request("grpc_manifest", "ok");
            Ok(GetIconManifestResponse {
                icons: manifest.icons.iter().map(asset_to_proto).collect(),
            })
        }
        Err(err) => {
            state
                .metrics()
                .record_icon_request("grpc_manifest", "error");
            Err(Box::new(tonic::Status::internal(err.to_string())))
        }
    }
}

/// Handle gRPC `DepotService::GetIconBlob`.
pub fn handle_grpc_get_icon_blob(
    state: &AppState,
    id: &str,
) -> std::result::Result<GetIconBlobResponse, Box<tonic::Status>> {
    let key: IconKey = id.parse().map_err(|err: DepotError| {
        state.metrics().record_icon_request("grpc_blob", "invalid");
        Box::new(tonic::Status::invalid_argument(err.to_string()))
    })?;

    match state.icon_store().get(&key) {
        Ok(Some((asset, data))) => {
            state.metrics().record_icon_request("grpc_blob", "ok");
            Ok(GetIconBlobResponse {
                metadata: Some(asset_to_proto(&asset)),
                data,
            })
        }
        Ok(None) => {
            state
                .metrics()
                .record_icon_request("grpc_blob", "not_found");
            Err(Box::new(tonic::Status::not_found(format!(
                "icon '{key}' not found"
            ))))
        }
        Err(err) => {
            state.metrics().record_icon_request("grpc_blob", "error");
            Err(Box::new(tonic::Status::internal(err.to_string())))
        }
    }
}

/// Handle gRPC `DepotService::SyncPeers`.
pub async fn handle_grpc_sync_peers(
    state: &AppState,
    peer_ids: Vec<String>,
    full_resync: bool,
) -> std::result::Result<SyncPeersResponse, Box<tonic::Status>> {
    let report = sync_icons(state, &peer_ids, full_resync)
        .await
        .map_err(|err| Box::new(tonic::Status::internal(err.to_string())))?;

    let peers = report
        .peers
        .into_iter()
        .map(|p| PeerInfo {
            node_id: p.endpoint.clone(),
            endpoint: p.endpoint,
            state: p.state,
            last_seen_at: p.last_seen_at.to_rfc3339(),
        })
        .collect();

    Ok(SyncPeersResponse {
        peers,
        accepted: true,
    })
}

/// Execute cross-node icon synchronization according to the node's configured [`SyncMode`].
pub async fn sync_icons(
    state: &AppState,
    override_peers: &[String],
    full_resync: bool,
) -> Result<IconSyncReport> {
    let sync_cfg = &state.config().sync;
    let mode = sync_cfg.mode;
    let store = state.icon_store();
    let metrics = state.metrics();
    let http = reqwest::Client::new();

    let mut report = IconSyncReport {
        mode,
        pulled: 0,
        pushed: 0,
        peers: Vec::new(),
    };

    match mode {
        SyncMode::Standalone | SyncMode::CentralHub => {
            // Standalone and CentralHub nodes are authoritative sources and do not pull upstream.
            return Ok(report);
        }
        SyncMode::CentralNode => {
            if let Some(hub_endpoint) = &sync_cfg.hub_endpoint {
                let outcome = sync_with_endpoint(
                    store,
                    metrics,
                    &http,
                    mode,
                    hub_endpoint,
                    true,
                    sync_cfg.push_to_hub,
                    full_resync,
                )
                .await;
                report.pulled += outcome.pulled;
                report.pushed += outcome.pushed;
                report.peers.push(outcome);
            }
        }
        SyncMode::PeerToPeer => {
            let targets: Vec<String> = if override_peers.is_empty() {
                sync_cfg.peers.clone()
            } else {
                override_peers.to_vec()
            };
            for peer in &targets {
                let outcome = sync_with_endpoint(
                    store,
                    metrics,
                    &http,
                    mode,
                    peer,
                    false,
                    false,
                    full_resync,
                )
                .await;
                report.pulled += outcome.pulled;
                report.pushed += outcome.pushed;
                report.peers.push(outcome);
            }
        }
    }

    if let Ok(count) = store.count() {
        metrics.set_icons_stored(count);
    }

    Ok(report)
}

#[allow(clippy::too_many_arguments)]
async fn sync_with_endpoint(
    store: &IconStore,
    metrics: &Metrics,
    http: &reqwest::Client,
    mode: SyncMode,
    endpoint: &str,
    authority_wins: bool,
    push_updates: bool,
    full_resync: bool,
) -> PeerSyncOutcome {
    let mode_label = mode.to_string();
    let now = Utc::now();

    let local_manifest = match store.manifest(None) {
        Ok(m) => m,
        Err(err) => {
            metrics.record_icon_sync(&mode_label, "pull", "error");
            return PeerSyncOutcome {
                endpoint: endpoint.to_string(),
                state: "error".to_string(),
                pulled: 0,
                pushed: 0,
                last_seen_at: now,
                error: Some(err.to_string()),
            };
        }
    };

    // Fetch remote manifest via HTTP first; fall back to gRPC if the endpoint is a gRPC listener.
    let remote = fetch_remote_manifest(http, endpoint).await;
    let (remote_manifest, transport) = match remote {
        Ok(pair) => pair,
        Err(err) => {
            warn!(endpoint = %endpoint, error = %err, "failed to fetch remote icon manifest");
            metrics.record_icon_sync(&mode_label, "pull", "error");
            return PeerSyncOutcome {
                endpoint: endpoint.to_string(),
                state: "unreachable".to_string(),
                pulled: 0,
                pushed: 0,
                last_seen_at: now,
                error: Some(err.to_string()),
            };
        }
    };

    let to_pull = if full_resync {
        remote_manifest.icons.clone()
    } else {
        local_manifest.diff_pull(&remote_manifest, authority_wins)
    };

    let mut pulled = 0usize;
    let mut last_error: Option<String> = None;

    for asset in &to_pull {
        let key: IconKey = match asset.id.parse() {
            Ok(k) => k,
            Err(err) => {
                warn!(icon_id = %asset.id, error = %err, "skipping invalid remote icon key");
                continue;
            }
        };

        let fetched = match transport {
            RemoteTransport::Http => fetch_icon_blob_http(http, endpoint, &key).await,
            RemoteTransport::Grpc => fetch_icon_blob_grpc(endpoint, &key).await,
        };

        match fetched {
            Ok((content_type, bytes, updated_at)) => {
                let ts = updated_at.unwrap_or(asset.updated_at);
                match store.put_with_timestamp(&key, Some(&content_type), &bytes, ts) {
                    Ok(_) => {
                        pulled += 1;
                        metrics.record_icon_sync(&mode_label, "pull", "ok");
                    }
                    Err(err) => {
                        warn!(icon_id = %asset.id, error = %err, "failed to persist synced icon");
                        metrics.record_icon_sync(&mode_label, "pull", "error");
                        last_error = Some(err.to_string());
                    }
                }
            }
            Err(err) => {
                warn!(endpoint = %endpoint, icon_id = %asset.id, error = %err, "failed to fetch remote icon blob");
                metrics.record_icon_sync(&mode_label, "pull", "error");
                last_error = Some(err.to_string());
            }
        }
    }

    let mut pushed = 0usize;
    if push_updates {
        let push_http_base = match transport {
            RemoteTransport::Http => Some(endpoint.to_string()),
            RemoteTransport::Grpc => match DepotGrpcClient::connect(endpoint).await {
                Ok(mut grpc) => match grpc.get_status().await {
                    Ok(status) if !status.http_addr.is_empty() => {
                        Some(format!("http://{}", status.http_addr))
                    }
                    _ => None,
                },
                Err(_) => None,
            },
        };
        if let Some(http_base) = push_http_base {
            let to_push = local_manifest.diff_push(&remote_manifest);
            for asset in &to_push {
                let Ok(key) = asset.id.parse::<IconKey>() else {
                    continue;
                };
                let Ok(Some((meta, bytes))) = store.get(&key) else {
                    continue;
                };
                match push_icon_blob_http(http, &http_base, &key, &meta.content_type, bytes).await {
                    Ok(()) => {
                        pushed += 1;
                        metrics.record_icon_sync(&mode_label, "push", "ok");
                    }
                    Err(err) => {
                        warn!(endpoint = %http_base, icon_id = %asset.id, error = %err, "failed to push local icon to hub");
                        metrics.record_icon_sync(&mode_label, "push", "error");
                        last_error = Some(err.to_string());
                    }
                }
            }
        }
    }

    debug!(
        endpoint = %endpoint,
        mode = %mode_label,
        pulled,
        pushed,
        "completed icon sync with endpoint"
    );

    PeerSyncOutcome {
        endpoint: endpoint.to_string(),
        state: if last_error.is_some() {
            "degraded".to_string()
        } else {
            "synced".to_string()
        },
        pulled,
        pushed,
        last_seen_at: Utc::now(),
        error: last_error,
    }
}

#[derive(Debug, Clone, Copy)]
enum RemoteTransport {
    Http,
    Grpc,
}

async fn fetch_remote_manifest(
    http: &reqwest::Client,
    endpoint: &str,
) -> Result<(IconManifest, RemoteTransport)> {
    let base = endpoint.trim_end_matches('/');
    let url = format!("{base}/v1/icons/manifest");

    match http.get(&url).send().await {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(manifest) = resp.json::<IconManifest>().await {
                return Ok((manifest, RemoteTransport::Http));
            }
        }
        Ok(_) | Err(_) => {}
    }

    // Fallback to gRPC DepotService::GetIconManifest for gRPC-only peer endpoints.
    let mut grpc = DepotGrpcClient::connect(endpoint).await?;
    let resp = grpc.get_icon_manifest(None).await?;
    let icons = resp.icons.into_iter().map(proto_to_asset).collect();
    Ok((IconManifest { icons }, RemoteTransport::Grpc))
}

async fn fetch_icon_blob_http(
    http: &reqwest::Client,
    endpoint: &str,
    key: &IconKey,
) -> Result<(String, Vec<u8>, Option<DateTime<Utc>>)> {
    let base = endpoint.trim_end_matches('/');
    let url = format!("{base}/v1/icons/{key}");
    let resp = http.get(&url).send().await?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(DepotError::HttpStatus {
            status: status.as_u16(),
            body,
        });
    }
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    let bytes = resp.bytes().await?.to_vec();
    Ok((content_type, bytes, None))
}

async fn fetch_icon_blob_grpc(
    endpoint: &str,
    key: &IconKey,
) -> Result<(String, Vec<u8>, Option<DateTime<Utc>>)> {
    let mut grpc = DepotGrpcClient::connect(endpoint).await?;
    let resp = grpc.get_icon_blob(key.as_id()).await?;
    let (content_type, updated_at) = match resp.metadata {
        Some(meta) => {
            let asset = proto_to_asset(meta);
            (asset.content_type, Some(asset.updated_at))
        }
        None => ("application/octet-stream".to_string(), None),
    };
    Ok((content_type, resp.data, updated_at))
}

async fn push_icon_blob_http(
    http: &reqwest::Client,
    endpoint: &str,
    key: &IconKey,
    content_type: &str,
    bytes: Vec<u8>,
) -> Result<()> {
    let base = endpoint.trim_end_matches('/');
    let url = format!("{base}/v1/icons/{key}");
    let resp = http
        .put(&url)
        .header(reqwest::header::CONTENT_TYPE, content_type)
        .body(bytes)
        .send()
        .await?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(DepotError::HttpStatus {
            status: status.as_u16(),
            body,
        });
    }
    Ok(())
}
