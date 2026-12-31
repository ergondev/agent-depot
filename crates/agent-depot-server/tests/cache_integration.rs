use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use agent_depot::cache::disk::compute_sha256_hex;
use agent_depot::{CacheStats, Config, EvictionReport};
use agent_depot_server::DepotServer;
use axum::Router;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, ETAG, IF_NONE_MATCH, WWW_AUTHENTICATE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(prefix: &str) -> Self {
        let seq = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("agent-depot-{prefix}-{}-{seq}", std::process::id()));
        std::fs::create_dir_all(&path).expect("create test dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[derive(Clone, Default)]
struct MockUpstreamState {
    index_requests: Arc<AtomicU64>,
    crate_requests: Arc<AtomicU64>,
    fail_upstream: Arc<AtomicBool>,
}

const CONFIG_JSON_ETAG: &str = "\"cfg-v1\"";
const SERDE_INDEX_ETAG: &str = "\"serde-v1\"";
const SERDE_INDEX_BODY: &str = "{\"name\":\"serde\",\"vers\":\"1.0.215\",\"deps\":[],\"cksum\":\"deadbeef\",\"features\":{},\"yanked\":false}\n";
const SERDE_CRATE_BYTES: &[u8] = b"\x1f\x8b\x08\x00mock-serde-1.0.215-tarball-payload";

async fn mock_index_handler(
    State(state): State<MockUpstreamState>,
    headers: HeaderMap,
    AxumPath(path): AxumPath<String>,
) -> Response {
    state.index_requests.fetch_add(1, Ordering::SeqCst);
    if state.fail_upstream.load(Ordering::SeqCst) {
        return (StatusCode::SERVICE_UNAVAILABLE, "upstream unavailable").into_response();
    }

    let (body, etag, content_type): (&[u8], &str, &str) = match path.as_str() {
        "config.json" => (
            br#"{"dl":"https://static.crates.io/crates","api":"https://crates.io"}"#,
            CONFIG_JSON_ETAG,
            "application/json",
        ),
        "se/rd/serde" => (
            SERDE_INDEX_BODY.as_bytes(),
            SERDE_INDEX_ETAG,
            "text/plain; charset=utf-8",
        ),
        _ => return (StatusCode::NOT_FOUND, "not found").into_response(),
    };

    if let Some(inm) = headers.get(IF_NONE_MATCH).and_then(|v| v.to_str().ok())
        && inm == etag
    {
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        resp.headers_mut()
            .insert(ETAG, HeaderValue::from_str(etag).unwrap());
        return resp;
    }

    let mut resp = (StatusCode::OK, body.to_vec()).into_response();
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_str(content_type).unwrap());
    resp.headers_mut()
        .insert(ETAG, HeaderValue::from_str(etag).unwrap());
    resp
}

async fn mock_crate_handler(
    State(state): State<MockUpstreamState>,
    AxumPath((crate_name, filename)): AxumPath<(String, String)>,
) -> Response {
    state.crate_requests.fetch_add(1, Ordering::SeqCst);
    if state.fail_upstream.load(Ordering::SeqCst) {
        return (StatusCode::SERVICE_UNAVAILABLE, "upstream unavailable").into_response();
    }

    if crate_name == "serde" && filename == "serde-1.0.215.crate" {
        let mut resp = (StatusCode::OK, SERDE_CRATE_BYTES.to_vec()).into_response();
        resp.headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/gzip"));
        return resp;
    }

    (StatusCode::NOT_FOUND, "crate not found").into_response()
}

async fn start_mock_upstream() -> (SocketAddr, MockUpstreamState, oneshot::Sender<()>) {
    let state = MockUpstreamState::default();
    let app = Router::new()
        .route("/index/{*path}", get(mock_index_handler))
        .route("/crates/{crate_name}/{filename}", get(mock_crate_handler))
        .with_state(state.clone());

    let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .await
        .expect("bind mock upstream");
    let addr = listener.local_addr().expect("mock upstream local addr");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    (addr, state, shutdown_tx)
}

#[tokio::test]
async fn cargo_sparse_cache_end_to_end_revalidation_stale_fallback_and_metrics() {
    let (upstream_addr, upstream_state, upstream_shutdown) = start_mock_upstream().await;
    let dir = TestDir::new("cargo-cache-e2e");

    let mut config = Config::default();
    config.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    config.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    config.storage.data_dir = dir.path().join("data");
    config.storage.mirrors_dir = dir.path().join("mirrors");
    config.storage.worktrees_dir = dir.path().join("worktrees");
    config.storage.icons_dir = dir.path().join("icons");
    config.storage.cache_dir = dir.path().join("cache");
    config.cache.cargo.upstream_index_url = format!("http://{upstream_addr}/index");
    config.cache.cargo.upstream_download_url = format!("http://{upstream_addr}/crates");

    let server = DepotServer::bind(config).await.expect("bind depot server");
    let http_addr = server.http_addr();
    let (depot_shutdown_tx, depot_shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        server
            .serve_with_shutdown(async move {
                let _ = depot_shutdown_rx.await;
            })
            .await
    });

    let client = reqwest::Client::new();
    let depot_base = format!("http://{http_addr}");

    // 1. config.json rewrites `dl` to point back at this depot.
    let cfg_resp = client
        .get(format!("{depot_base}/cache/cargo/index/config.json"))
        .send()
        .await
        .expect("fetch config.json");
    assert_eq!(cfg_resp.status(), StatusCode::OK);
    assert_eq!(
        cfg_resp
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("miss")
    );
    let cfg_json: serde_json::Value = cfg_resp.json().await.expect("parse config.json");
    assert_eq!(
        cfg_json["dl"],
        format!("{depot_base}/cache/cargo/crates/{{crate}}/{{version}}/download")
    );
    assert_eq!(cfg_json["api"], "https://crates.io");

    // 2. Cold index fetch (`miss`) -> warm ETag revalidation (`revalidated` on 304).
    let idx_cold = client
        .get(format!("{depot_base}/cache/cargo/index/se/rd/serde"))
        .send()
        .await
        .expect("cold index fetch");
    assert_eq!(idx_cold.status(), StatusCode::OK);
    assert_eq!(
        idx_cold
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("miss")
    );
    assert_eq!(idx_cold.text().await.unwrap(), SERDE_INDEX_BODY);

    let idx_warm = client
        .get(format!("{depot_base}/cache/cargo/index/se/rd/serde"))
        .send()
        .await
        .expect("warm index revalidation");
    assert_eq!(idx_warm.status(), StatusCode::OK);
    assert_eq!(
        idx_warm
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("revalidated")
    );
    assert_eq!(idx_warm.text().await.unwrap(), SERDE_INDEX_BODY);

    // 3. Cold `.crate` fetch (`miss`) -> warm immutable cache hit (`hit`, upstream not called again).
    let crate_cold = client
        .get(format!(
            "{depot_base}/cache/cargo/crates/serde/1.0.215/download"
        ))
        .send()
        .await
        .expect("cold crate fetch");
    assert_eq!(crate_cold.status(), StatusCode::OK);
    assert_eq!(
        crate_cold
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("miss")
    );
    assert_eq!(
        crate_cold.bytes().await.unwrap().as_ref(),
        SERDE_CRATE_BYTES
    );
    assert_eq!(upstream_state.crate_requests.load(Ordering::SeqCst), 1);

    let crate_warm = client
        .get(format!(
            "{depot_base}/cache/cargo/crates/serde/1.0.215/download"
        ))
        .send()
        .await
        .expect("warm crate fetch");
    assert_eq!(crate_warm.status(), StatusCode::OK);
    assert_eq!(
        crate_warm
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("hit")
    );
    assert_eq!(
        crate_warm.bytes().await.unwrap().as_ref(),
        SERDE_CRATE_BYTES
    );
    assert_eq!(
        upstream_state.crate_requests.load(Ordering::SeqCst),
        1,
        "upstream must not be called a second time for cached .crate"
    );

    // 4. Offline / unreachable upstream triggers graceful stale fallback for cached index.
    let _ = upstream_shutdown.send(());
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let idx_stale = client
        .get(format!("{depot_base}/cache/cargo/index/se/rd/serde"))
        .send()
        .await
        .expect("stale index fetch");
    assert_eq!(idx_stale.status(), StatusCode::OK);
    assert_eq!(
        idx_stale
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("stale")
    );
    assert_eq!(idx_stale.text().await.unwrap(), SERDE_INDEX_BODY);

    // 5. Path traversal rejection (encoded `..` segments must return 400 Bad Request).
    let bad_index = client
        .get(format!("{depot_base}/cache/cargo/index/se/rd/..%2fsecret"))
        .send()
        .await
        .expect("traversal index request");
    assert_eq!(bad_index.status(), StatusCode::BAD_REQUEST);

    let bad_crate = client
        .get(format!(
            "{depot_base}/cache/cargo/crates/..%2fserde/1.0.0/download"
        ))
        .send()
        .await
        .expect("traversal crate request");
    assert_eq!(bad_crate.status(), StatusCode::BAD_REQUEST);

    // 6. Verify `/v1/cache/stats` JSON counters.
    let stats: CacheStats = client
        .get(format!("{depot_base}/v1/cache/stats"))
        .send()
        .await
        .expect("fetch cache stats")
        .error_for_status()
        .unwrap()
        .json()
        .await
        .expect("parse cache stats");
    assert_eq!(stats.entries, 3, "config.json + se/rd/serde + serde.crate");
    assert!(stats.stored_bytes > 0);
    assert_eq!(stats.hits, 1);
    assert_eq!(stats.misses, 3);
    assert_eq!(stats.revalidated, 1);
    assert_eq!(stats.stale, 1);

    // 7. Verify `/metrics` Prometheus counters and gauges.
    let metrics_text = client
        .get(format!("{depot_base}/metrics"))
        .send()
        .await
        .expect("fetch metrics")
        .text()
        .await
        .expect("read metrics text");
    assert!(
        metrics_text
            .contains(r#"agent_depot_cache_requests_total{ecosystem="cargo",result="hit"} 1"#),
        "missing hit metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"agent_depot_cache_requests_total{ecosystem="cargo",result="miss"} 3"#),
        "missing miss metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains(
            r#"agent_depot_cache_requests_total{ecosystem="cargo",result="revalidated"} 1"#
        ),
        "missing revalidated metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"agent_depot_cache_requests_total{ecosystem="cargo",result="stale"} 1"#),
        "missing stale metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"agent_depot_cache_requests_total{ecosystem="cargo",result="error"} 2"#),
        "missing error metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains("agent_depot_cache_stored_bytes "),
        "missing stored_bytes gauge in:\n{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"agent_depot_cache_upstream_duration_seconds_count{ecosystem="cargo"}"#),
        "missing upstream duration histogram in:\n{metrics_text}"
    );

    let _ = depot_shutdown_tx.send(());
    server_handle
        .await
        .expect("join server")
        .expect("clean shutdown");
}

// ---------------------------------------------------------------------------
// npm + OCI mock upstream integration tests
// ---------------------------------------------------------------------------

const NPM_LODASH_ETAG: &str = "\"lodash-v1\"";
const NPM_SCOPED_ETAG: &str = "\"scoped-v1\"";
const NPM_LODASH_TARBALL: &[u8] = b"\x1f\x8b\x08\x00mock-lodash-4.17.21-tgz";
const NPM_SCOPED_TARBALL: &[u8] = b"\x1f\x8b\x08\x00mock-scope-demo-1.0.0-tgz";

const OCI_MANIFEST_MEDIA_TYPE: &str = "application/vnd.oci.image.manifest.v1+json";
const OCI_MANIFEST_BYTES: &[u8] = br#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:0000000000000000000000000000000000000000000000000000000000000000","size":2},"layers":[]}"#;
const OCI_BLOB_BYTES: &[u8] = b"mock-oci-layer-tar-gzip-bytes-for-testing-parity";
const OCI_TEST_TOKEN: &str = "test-bearer-token-xyz";

#[derive(Clone, Default)]
struct MockEcosystemState {
    npm_packument_requests: Arc<AtomicU64>,
    npm_tarball_requests: Arc<AtomicU64>,
    oci_token_requests: Arc<AtomicU64>,
    oci_manifest_requests: Arc<AtomicU64>,
    oci_blob_requests: Arc<AtomicU64>,
    corrupt_oci_blob: Arc<AtomicBool>,
    token_realm: String,
    expected_blob_digest: String,
    expected_manifest_digest: String,
}

#[derive(Debug, Deserialize)]
struct TokenQuery {
    service: Option<String>,
    scope: Option<String>,
}

async fn mock_npm_handler(
    State(state): State<MockEcosystemState>,
    headers: HeaderMap,
    AxumPath(path): AxumPath<String>,
) -> Response {
    if path.ends_with(".tgz") {
        state.npm_tarball_requests.fetch_add(1, Ordering::SeqCst);
        let bytes = match path.as_str() {
            "lodash/-/lodash-4.17.21.tgz" => NPM_LODASH_TARBALL,
            "@scope/demo/-/demo-1.0.0.tgz" => NPM_SCOPED_TARBALL,
            _ => return (StatusCode::NOT_FOUND, "tarball not found").into_response(),
        };
        let mut resp = (StatusCode::OK, bytes.to_vec()).into_response();
        resp.headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/gzip"));
        return resp;
    }

    state.npm_packument_requests.fetch_add(1, Ordering::SeqCst);
    let (pkg_name, ver, tarball_suffix, etag) = match path.as_str() {
        "lodash" => (
            "lodash",
            "4.17.21",
            "lodash/-/lodash-4.17.21.tgz",
            NPM_LODASH_ETAG,
        ),
        "@scope/demo" => (
            "@scope/demo",
            "1.0.0",
            "@scope/demo/-/demo-1.0.0.tgz",
            NPM_SCOPED_ETAG,
        ),
        _ => return (StatusCode::NOT_FOUND, "package not found").into_response(),
    };

    if let Some(inm) = headers.get(IF_NONE_MATCH).and_then(|v| v.to_str().ok())
        && inm == etag
    {
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        resp.headers_mut()
            .insert(ETAG, HeaderValue::from_str(etag).unwrap());
        return resp;
    }

    let body = serde_json::json!({
        "name": pkg_name,
        "versions": {
            ver: {
                "name": pkg_name,
                "version": ver,
                "dist": {
                    "tarball": format!("https://registry.npmjs.org/{tarball_suffix}")
                }
            }
        }
    });
    let mut resp = (StatusCode::OK, serde_json::to_vec(&body).unwrap()).into_response();
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    resp.headers_mut()
        .insert(ETAG, HeaderValue::from_str(etag).unwrap());
    resp
}

async fn mock_oci_token_handler(
    State(state): State<MockEcosystemState>,
    Query(query): Query<TokenQuery>,
) -> Response {
    state.oci_token_requests.fetch_add(1, Ordering::SeqCst);
    assert_eq!(query.service.as_deref(), Some("mock-registry"));
    assert!(query.scope.as_deref().is_some());
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({ "token": OCI_TEST_TOKEN })),
    )
        .into_response()
}

fn require_bearer(
    state: &MockEcosystemState,
    headers: &HeaderMap,
    scope: &str,
) -> Option<Response> {
    let expected = format!("Bearer {OCI_TEST_TOKEN}");
    if headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()) == Some(expected.as_str()) {
        return None;
    }
    let challenge = format!(
        "Bearer realm=\"{}\",service=\"mock-registry\",scope=\"{scope}\"",
        state.token_realm
    );
    let mut resp = (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    resp.headers_mut()
        .insert(WWW_AUTHENTICATE, HeaderValue::from_str(&challenge).unwrap());
    Some(resp)
}

async fn mock_oci_v2_handler(
    State(state): State<MockEcosystemState>,
    headers: HeaderMap,
    AxumPath(path): AxumPath<String>,
) -> Response {
    if let Some(idx) = path.rfind("/manifests/") {
        let repo = &path[..idx];
        let reference = &path[idx + "/manifests/".len()..];
        let scope = format!("repository:{repo}:pull");
        if let Some(unauth) = require_bearer(&state, &headers, &scope) {
            return unauth;
        }
        state.oci_manifest_requests.fetch_add(1, Ordering::SeqCst);

        if repo != "library/alpine"
            || (reference != "latest" && reference != state.expected_manifest_digest)
        {
            return (StatusCode::NOT_FOUND, "manifest not found").into_response();
        }

        if let Some(inm) = headers.get(IF_NONE_MATCH).and_then(|v| v.to_str().ok())
            && inm == state.expected_manifest_digest
        {
            let mut resp = StatusCode::NOT_MODIFIED.into_response();
            resp.headers_mut().insert(
                ETAG,
                HeaderValue::from_str(&state.expected_manifest_digest).unwrap(),
            );
            return resp;
        }

        let mut resp = (StatusCode::OK, OCI_MANIFEST_BYTES.to_vec()).into_response();
        resp.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static(OCI_MANIFEST_MEDIA_TYPE),
        );
        resp.headers_mut().insert(
            "docker-content-digest",
            HeaderValue::from_str(&state.expected_manifest_digest).unwrap(),
        );
        resp.headers_mut().insert(
            ETAG,
            HeaderValue::from_str(&state.expected_manifest_digest).unwrap(),
        );
        return resp;
    }

    if let Some(idx) = path.rfind("/blobs/") {
        let repo = &path[..idx];
        let digest = &path[idx + "/blobs/".len()..];
        let scope = format!("repository:{repo}:pull");
        if let Some(unauth) = require_bearer(&state, &headers, &scope) {
            return unauth;
        }
        state.oci_blob_requests.fetch_add(1, Ordering::SeqCst);

        if digest != state.expected_blob_digest {
            return (StatusCode::NOT_FOUND, "blob not found").into_response();
        }

        let payload = if state.corrupt_oci_blob.load(Ordering::SeqCst) {
            b"tampered-corrupt-blob-bytes".to_vec()
        } else {
            OCI_BLOB_BYTES.to_vec()
        };

        let mut resp = (StatusCode::OK, payload).into_response();
        resp.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        return resp;
    }

    (StatusCode::NOT_FOUND, "not found").into_response()
}

async fn start_mock_ecosystem_upstream() -> (SocketAddr, MockEcosystemState, oneshot::Sender<()>) {
    let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .await
        .expect("bind mock ecosystem upstream");
    let addr = listener.local_addr().expect("mock ecosystem addr");

    let state = MockEcosystemState {
        token_realm: format!("http://{addr}/token"),
        expected_blob_digest: format!("sha256:{}", compute_sha256_hex(OCI_BLOB_BYTES)),
        expected_manifest_digest: format!("sha256:{}", compute_sha256_hex(OCI_MANIFEST_BYTES)),
        ..MockEcosystemState::default()
    };

    let app = Router::new()
        .route("/npm/{*path}", get(mock_npm_handler))
        .route("/token", get(mock_oci_token_handler))
        .route("/v2/{*path}", get(mock_oci_v2_handler))
        .with_state(state.clone());

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    (addr, state, shutdown_tx)
}

#[tokio::test]
async fn npm_and_oci_cache_parity_auth_digest_stale_and_eviction() {
    let (upstream_addr, upstream_state, upstream_shutdown) = start_mock_ecosystem_upstream().await;
    let dir = TestDir::new("npm-oci-cache-e2e");

    let mut config = Config::default();
    config.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    config.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    config.storage.data_dir = dir.path().join("data");
    config.storage.mirrors_dir = dir.path().join("mirrors");
    config.storage.worktrees_dir = dir.path().join("worktrees");
    config.storage.icons_dir = dir.path().join("icons");
    config.storage.cache_dir = dir.path().join("cache");
    config.cache.npm.upstream_registry_url = format!("http://{upstream_addr}/npm");
    config.cache.oci.upstream_registry_url = format!("http://{upstream_addr}");

    let server = DepotServer::bind(config).await.expect("bind depot server");
    let http_addr = server.http_addr();
    let (depot_shutdown_tx, depot_shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        server
            .serve_with_shutdown(async move {
                let _ = depot_shutdown_rx.await;
            })
            .await
    });

    let client = reqwest::Client::new();
    let depot_base = format!("http://{http_addr}");

    // 1. npm unscoped packument: cold miss -> tarball URL rewritten -> warm 304 revalidation.
    let npm_cold = client
        .get(format!("{depot_base}/cache/npm/lodash"))
        .send()
        .await
        .expect("npm cold packument");
    assert_eq!(npm_cold.status(), StatusCode::OK);
    assert_eq!(
        npm_cold
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("miss")
    );
    let npm_json: serde_json::Value = npm_cold.json().await.unwrap();
    assert_eq!(
        npm_json["versions"]["4.17.21"]["dist"]["tarball"],
        format!("{depot_base}/cache/npm/tarballs/lodash/-/lodash-4.17.21.tgz")
    );

    let npm_warm = client
        .get(format!("{depot_base}/cache/npm/lodash"))
        .send()
        .await
        .expect("npm warm packument");
    assert_eq!(npm_warm.status(), StatusCode::OK);
    assert_eq!(
        npm_warm
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("revalidated")
    );

    // 2. npm scoped packument works via both `/@scope/demo` and URL-encoded `/@scope%2fdemo`.
    let scoped_cold = client
        .get(format!("{depot_base}/cache/npm/@scope/demo"))
        .send()
        .await
        .expect("npm scoped cold packument");
    assert_eq!(scoped_cold.status(), StatusCode::OK);
    assert_eq!(
        scoped_cold
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("miss")
    );
    let scoped_json: serde_json::Value = scoped_cold.json().await.unwrap();
    assert_eq!(
        scoped_json["versions"]["1.0.0"]["dist"]["tarball"],
        format!("{depot_base}/cache/npm/tarballs/@scope/demo/-/demo-1.0.0.tgz")
    );

    let scoped_encoded = client
        .get(format!("{depot_base}/cache/npm/@scope%2fdemo"))
        .send()
        .await
        .expect("npm scoped encoded packument");
    assert_eq!(scoped_encoded.status(), StatusCode::OK);
    assert_eq!(
        scoped_encoded
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("revalidated")
    );

    // 3. npm tarball: cold miss -> warm immutable hit (zero second upstream request).
    let lodash_sha = compute_sha256_hex(NPM_LODASH_TARBALL);
    let tgz_cold = client
        .get(format!(
            "{depot_base}/cache/npm/tarballs/lodash/-/lodash-4.17.21.tgz?sha256={lodash_sha}"
        ))
        .send()
        .await
        .expect("npm tarball cold");
    assert_eq!(tgz_cold.status(), StatusCode::OK);
    assert_eq!(
        tgz_cold
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("miss")
    );
    assert_eq!(tgz_cold.bytes().await.unwrap().as_ref(), NPM_LODASH_TARBALL);
    assert_eq!(
        upstream_state.npm_tarball_requests.load(Ordering::SeqCst),
        1
    );

    let tgz_warm = client
        .get(format!(
            "{depot_base}/cache/npm/tarballs/lodash/-/lodash-4.17.21.tgz?sha256={lodash_sha}"
        ))
        .send()
        .await
        .expect("npm tarball warm");
    assert_eq!(tgz_warm.status(), StatusCode::OK);
    assert_eq!(
        tgz_warm
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("hit")
    );
    assert_eq!(
        upstream_state.npm_tarball_requests.load(Ordering::SeqCst),
        1
    );

    // npm tarball SHA-256 verification failure rejects bad digest.
    let bad_sha = "0".repeat(64);
    let tgz_bad = client
        .get(format!(
            "{depot_base}/cache/npm/tarballs/@scope/demo/-/demo-1.0.0.tgz?sha256={bad_sha}"
        ))
        .send()
        .await
        .expect("npm tarball bad sha");
    assert_eq!(tgz_bad.status(), StatusCode::BAD_GATEWAY);

    // 4. OCI v2 ping returns Docker-Distribution-Api-Version: registry/2.0.
    let ping = client
        .get(format!("{depot_base}/cache/oci/v2/"))
        .send()
        .await
        .expect("oci ping");
    assert_eq!(ping.status(), StatusCode::OK);
    assert_eq!(
        ping.headers()
            .get("docker-distribution-api-version")
            .and_then(|v| v.to_str().ok()),
        Some("registry/2.0")
    );

    // 5. OCI manifest cold miss triggers bearer auth challenge exchange and preserves headers.
    let manifest_cold = client
        .get(format!(
            "{depot_base}/cache/oci/v2/library/alpine/manifests/latest"
        ))
        .send()
        .await
        .expect("oci manifest cold");
    assert_eq!(manifest_cold.status(), StatusCode::OK);
    assert_eq!(
        manifest_cold
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("miss")
    );
    assert_eq!(
        manifest_cold
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some(OCI_MANIFEST_MEDIA_TYPE)
    );
    assert_eq!(
        manifest_cold
            .headers()
            .get("docker-content-digest")
            .and_then(|v| v.to_str().ok()),
        Some(upstream_state.expected_manifest_digest.as_str())
    );
    assert_eq!(upstream_state.oci_token_requests.load(Ordering::SeqCst), 1);

    // Warm manifest revalidation (304) reuses cached bearer token (no extra token exchange).
    let manifest_warm = client
        .get(format!(
            "{depot_base}/cache/oci/v2/library/alpine/manifests/latest"
        ))
        .send()
        .await
        .expect("oci manifest warm");
    assert_eq!(manifest_warm.status(), StatusCode::OK);
    assert_eq!(
        manifest_warm
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("revalidated")
    );
    assert_eq!(upstream_state.oci_token_requests.load(Ordering::SeqCst), 1);

    // 6. OCI blob digest mismatch is rejected before caching.
    upstream_state
        .corrupt_oci_blob
        .store(true, Ordering::SeqCst);
    let blob_bad = client
        .get(format!(
            "{depot_base}/cache/oci/v2/library/alpine/blobs/{}",
            upstream_state.expected_blob_digest
        ))
        .send()
        .await
        .expect("oci corrupt blob");
    assert_eq!(blob_bad.status(), StatusCode::BAD_GATEWAY);

    // Good OCI blob: cold miss -> warm hit (zero second upstream request).
    upstream_state
        .corrupt_oci_blob
        .store(false, Ordering::SeqCst);
    let blob_cold = client
        .get(format!(
            "{depot_base}/cache/oci/v2/library/alpine/blobs/{}",
            upstream_state.expected_blob_digest
        ))
        .send()
        .await
        .expect("oci blob cold");
    assert_eq!(blob_cold.status(), StatusCode::OK);
    assert_eq!(
        blob_cold
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("miss")
    );
    assert_eq!(blob_cold.bytes().await.unwrap().as_ref(), OCI_BLOB_BYTES);
    let blob_reqs_after_miss = upstream_state.oci_blob_requests.load(Ordering::SeqCst);

    let blob_warm = client
        .get(format!(
            "{depot_base}/cache/oci/v2/library/alpine/blobs/{}",
            upstream_state.expected_blob_digest
        ))
        .send()
        .await
        .expect("oci blob warm");
    assert_eq!(blob_warm.status(), StatusCode::OK);
    assert_eq!(
        blob_warm
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("hit")
    );
    assert_eq!(
        upstream_state.oci_blob_requests.load(Ordering::SeqCst),
        blob_reqs_after_miss
    );

    // 7. Offline upstream triggers graceful stale fallback for both npm packument and OCI manifest.
    let _ = upstream_shutdown.send(());
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let npm_stale = client
        .get(format!("{depot_base}/cache/npm/lodash"))
        .send()
        .await
        .expect("npm stale");
    assert_eq!(npm_stale.status(), StatusCode::OK);
    assert_eq!(
        npm_stale
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("stale")
    );

    let oci_stale = client
        .get(format!(
            "{depot_base}/cache/oci/v2/library/alpine/manifests/latest"
        ))
        .send()
        .await
        .expect("oci stale");
    assert_eq!(oci_stale.status(), StatusCode::OK);
    assert_eq!(
        oci_stale
            .headers()
            .get("x-cache")
            .and_then(|v| v.to_str().ok()),
        Some("stale")
    );

    // 8. Verify `/metrics` uses `ecosystem="npm|oci"` labels.
    let metrics_text = client
        .get(format!("{depot_base}/metrics"))
        .send()
        .await
        .expect("metrics")
        .text()
        .await
        .unwrap();
    for expected in [
        r#"agent_depot_cache_requests_total{ecosystem="npm",result="miss"} 3"#,
        r#"agent_depot_cache_requests_total{ecosystem="npm",result="hit"} 1"#,
        r#"agent_depot_cache_requests_total{ecosystem="npm",result="revalidated"} 2"#,
        r#"agent_depot_cache_requests_total{ecosystem="npm",result="stale"} 1"#,
        r#"agent_depot_cache_requests_total{ecosystem="npm",result="error"} 1"#,
        r#"agent_depot_cache_requests_total{ecosystem="oci",result="miss"} 2"#,
        r#"agent_depot_cache_requests_total{ecosystem="oci",result="hit"} 1"#,
        r#"agent_depot_cache_requests_total{ecosystem="oci",result="revalidated"} 1"#,
        r#"agent_depot_cache_requests_total{ecosystem="oci",result="stale"} 1"#,
        r#"agent_depot_cache_requests_total{ecosystem="oci",result="error"} 1"#,
    ] {
        assert!(
            metrics_text.contains(expected),
            "missing metric `{expected}` in:\n{metrics_text}"
        );
    }

    // 9. Verify `POST /v1/cache/evict` runs LRU eviction across shared store.
    let evict_report: EvictionReport = client
        .post(format!("{depot_base}/v1/cache/evict"))
        .json(&serde_json::json!({ "max_bytes": 1 }))
        .send()
        .await
        .expect("evict")
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(evict_report.evicted_entries >= 4);
    assert!(evict_report.freed_bytes > 0);

    let _ = depot_shutdown_tx.send(());
    server_handle
        .await
        .expect("join server")
        .expect("clean shutdown");
}
