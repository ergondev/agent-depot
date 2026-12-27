use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use agent_depot::cache::disk::compute_sha256_hex;
use agent_depot::{CacheSharingMode, Config};
use agent_depot_server::DepotServer;
use reqwest::StatusCode;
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

fn free_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind port 0");
    listener.local_addr().expect("local addr")
}

async fn start_node(mut config: Config, dir: &Path) -> (SocketAddr, oneshot::Sender<()>) {
    config.storage.data_dir = dir.join("data");
    config.storage.mirrors_dir = dir.join("mirrors");
    config.storage.worktrees_dir = dir.join("worktrees");
    config.storage.icons_dir = dir.join("icons");
    config.storage.cache_dir = dir.join("cache");
    config.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    config.server.grpc_bind = free_addr();

    let server = DepotServer::bind(config).await.expect("bind depot server");
    let http_addr = server.http_addr();
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = server
            .serve_with_shutdown(async move {
                let _ = rx.await;
            })
            .await;
    });

    // Wait briefly for readiness.
    let client = reqwest::Client::new();
    let url = format!("http://{http_addr}/readyz");
    for _ in 0..50 {
        if let Ok(resp) = client.get(&url).send().await
            && resp.status() == StatusCode::OK
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    (http_addr, tx)
}

#[tokio::test]
async fn peer_pull_through_populates_l1_and_survives_peer_shutdown() {
    let dir_a = TestDir::new("peer-a");
    let dir_b = TestDir::new("peer-b");
    let warmer_token = "warmer-token-for-node-a";

    let mut cfg_a = Config::default();
    cfg_a.node.id = "node-a".to_string();
    cfg_a.cache.sharing.build_cache_allow_writes = false;
    cfg_a.cache.sharing.build_cache_write_tokens = vec![warmer_token.to_string()];
    let (addr_a, shutdown_a) = start_node(cfg_a, dir_a.path()).await;

    let mut cfg_b = Config::default();
    cfg_b.node.id = "node-b".to_string();
    cfg_b.cache.sharing.mode = CacheSharingMode::PeerPull;
    cfg_b.cache.sharing.peer_endpoints = vec![format!("http://{addr_a}")];
    cfg_b.cache.sharing.build_cache_allow_writes = false;
    let (addr_b, shutdown_b) = start_node(cfg_b, dir_b.path()).await;

    let client = reqwest::Client::new();
    let payload = b"compiled-crate-artifact-payload";
    let digest = compute_sha256_hex(payload);

    // Node A warmer PUTs with valid bearer token.
    let put_url_a = format!("http://{addr_a}/cache/build/team-a/sccache/{digest}");
    let resp = client
        .put(&put_url_a)
        .bearer_auth(warmer_token)
        .body(payload.to_vec())
        .send()
        .await
        .expect("put to node A");
    assert_eq!(resp.status(), StatusCode::CREATED);

    // Node B GETs -> first fetch pulls from Node A (l2-peer).
    let get_url_b = format!("http://{addr_b}/cache/build/team-a/sccache/{digest}");
    let resp1 = client.get(&get_url_b).send().await.expect("first get on B");
    assert_eq!(resp1.status(), StatusCode::OK);
    assert_eq!(
        resp1
            .headers()
            .get("x-cache-tier")
            .and_then(|v| v.to_str().ok()),
        Some("l2-peer")
    );
    assert_eq!(resp1.bytes().await.unwrap().as_ref(), payload);

    // Shut down Node A to verify offline L1 fallback on Node B.
    let _ = shutdown_a.send(());
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Ensure port A is closed before second fetch.
    let _ = TcpListener::bind(addr_a).await;

    let resp2 = client
        .get(&get_url_b)
        .send()
        .await
        .expect("second get on B offline");
    assert_eq!(resp2.status(), StatusCode::OK);
    assert_eq!(
        resp2
            .headers()
            .get("x-cache-tier")
            .and_then(|v| v.to_str().ok()),
        Some("l1")
    );
    assert_eq!(resp2.bytes().await.unwrap().as_ref(), payload);

    // Verify metrics exposition contains tiered cache counters.
    let metrics_text = client
        .get(format!("http://{addr_b}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains("agent_depot_cache_tier_hits_total"));
    assert!(metrics_text.contains("agent_depot_cache_cross_node_bytes_total"));

    let _ = shutdown_b.send(());
}

#[tokio::test]
async fn object_store_l2_write_through_and_read_through() {
    let dir_a = TestDir::new("l2-a");
    let dir_b = TestDir::new("l2-b");
    let shared_l2 = TestDir::new("l2-shared");

    let mut cfg_a = Config::default();
    cfg_a.node.id = "l2-writer".to_string();
    cfg_a.cache.sharing.mode = CacheSharingMode::ObjectStoreL2;
    cfg_a.cache.sharing.build_cache_allow_writes = true;
    cfg_a.object_store.local_dir = Some(shared_l2.path().to_path_buf());
    let (addr_a, shutdown_a) = start_node(cfg_a, dir_a.path()).await;

    let mut cfg_b = Config::default();
    cfg_b.node.id = "l2-reader".to_string();
    cfg_b.cache.sharing.mode = CacheSharingMode::ObjectStoreL2;
    cfg_b.cache.sharing.build_cache_allow_writes = false;
    cfg_b.object_store.local_dir = Some(shared_l2.path().to_path_buf());
    let (addr_b, shutdown_b) = start_node(cfg_b, dir_b.path()).await;

    let client = reqwest::Client::new();
    let payload = b"shared-l2-build-artifact";
    let digest = compute_sha256_hex(payload);

    let resp = client
        .put(format!(
            "http://{addr_a}/cache/build/ci-main/cargo/{digest}"
        ))
        .body(payload.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    // Node B has empty L1 -> fetches from L2 object store.
    let get_url_b = format!("http://{addr_b}/cache/build/ci-main/cargo/{digest}");
    let resp1 = client.get(&get_url_b).send().await.unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    assert_eq!(
        resp1
            .headers()
            .get("x-cache-tier")
            .and_then(|v| v.to_str().ok()),
        Some("l2-object-store")
    );
    assert_eq!(resp1.bytes().await.unwrap().as_ref(), payload);

    // Second GET hits L1 locally.
    let resp2 = client.get(&get_url_b).send().await.unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    assert_eq!(
        resp2
            .headers()
            .get("x-cache-tier")
            .and_then(|v| v.to_str().ok()),
        Some("l1")
    );

    let _ = shutdown_a.send(());
    let _ = shutdown_b.send(());
}

#[tokio::test]
async fn read_only_worker_denies_put_without_valid_token_and_isolates_domains() {
    let dir = TestDir::new("ro-worker");
    let mut cfg = Config::default();
    cfg.cache.sharing.build_cache_allow_writes = false;
    cfg.cache.sharing.build_cache_write_tokens = vec!["valid-warmer-token".to_string()];
    let (addr, shutdown) = start_node(cfg, dir.path()).await;

    let client = reqwest::Client::new();
    let payload = b"domain-isolated-artifact";
    let digest = compute_sha256_hex(payload);
    let url_a = format!("http://{addr}/cache/build/domain-a/uv/{digest}");
    let url_b = format!("http://{addr}/cache/build/domain-b/uv/{digest}");

    // No token -> 403 Forbidden.
    let r_none = client
        .put(&url_a)
        .body(payload.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(r_none.status(), StatusCode::FORBIDDEN);

    // Wrong token -> 403 Forbidden.
    let r_bad = client
        .put(&url_a)
        .bearer_auth("wrong-token")
        .body(payload.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(r_bad.status(), StatusCode::FORBIDDEN);

    // Valid token -> 201 Created.
    let r_ok = client
        .put(&url_a)
        .bearer_auth("valid-warmer-token")
        .body(payload.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(r_ok.status(), StatusCode::CREATED);

    // Domain A sees object; Domain B gets 404.
    assert_eq!(
        client.get(&url_a).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        client.get(&url_b).send().await.unwrap().status(),
        StatusCode::NOT_FOUND
    );

    // HEAD check returns 200 for domain A and 404 for domain B.
    assert_eq!(
        client.head(&url_a).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        client.head(&url_b).send().await.unwrap().status(),
        StatusCode::NOT_FOUND
    );

    // Verify /v1/cache/stats includes build stats, sharing_mode, and trust_domain.
    let stats: serde_json::Value = client
        .get(format!("http://{addr}/v1/cache/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(stats.get("build").is_some());
    assert_eq!(stats["sharing_mode"], "local_only");
    assert_eq!(stats["trust_domain"], "default");

    let _ = shutdown.send(());
}
