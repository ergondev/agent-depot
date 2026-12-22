use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use agent_depot::{CacheStats, Config};
use agent_depot_server::DepotServer;
use axum::Router;
use axum::extract::{Path as AxumPath, State};
use axum::http::header::{CONTENT_TYPE, ETAG, IF_NONE_MATCH};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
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
            .contains(r#"agent_depot_cache_requests_total{backend="cargo",result="hit"} 1"#),
        "missing hit metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"agent_depot_cache_requests_total{backend="cargo",result="miss"} 3"#),
        "missing miss metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains(
            r#"agent_depot_cache_requests_total{backend="cargo",result="revalidated"} 1"#
        ),
        "missing revalidated metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"agent_depot_cache_requests_total{backend="cargo",result="stale"} 1"#),
        "missing stale metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"agent_depot_cache_requests_total{backend="cargo",result="error"} 2"#),
        "missing error metric in:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains("agent_depot_cache_stored_bytes "),
        "missing stored_bytes gauge in:\n{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"agent_depot_cache_upstream_duration_seconds_count{backend="cargo"}"#),
        "missing upstream duration histogram in:\n{metrics_text}"
    );

    let _ = depot_shutdown_tx.send(());
    server_handle
        .await
        .expect("join server")
        .expect("clean shutdown");
}
