use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use agent_depot::{Config, DepotGrpcClient, IconAsset, IconManifest, SyncMode, compute_sha256};
use agent_depot_server::DepotServer;
use agent_depot_server::icons_service::IconSyncReport;
use reqwest::StatusCode;
use reqwest::header::{CACHE_CONTROL, CONTENT_TYPE, ETAG, IF_NONE_MATCH};
use tokio::sync::oneshot;

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_test_dir(label: &str) -> PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "agent-depot-icons-it-{label}-{}-{seq}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn node_config(node_id: &str, base_dir: &Path, mode: SyncMode) -> Config {
    let mut cfg = Config::default();
    cfg.node.id = node_id.to_string();
    cfg.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.storage.data_dir = base_dir.join("data");
    cfg.storage.icons_dir = base_dir.join("icons");
    cfg.storage.icons_projection_dir = Some(base_dir.join("projection"));
    cfg.sync.mode = mode;
    cfg
}

struct RunningNode {
    http_url: String,
    grpc_url: String,
    shutdown_tx: oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<agent_depot::Result<()>>,
}

impl RunningNode {
    async fn start(cfg: Config) -> Self {
        let server = DepotServer::bind(cfg).await.expect("bind server");
        let http_url = format!("http://{}", server.http_addr());
        let grpc_url = format!("http://{}", server.grpc_addr());
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .serve_with_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        tokio::task::yield_now().await;
        Self {
            http_url,
            grpc_url,
            shutdown_tx,
            handle,
        }
    }

    async fn stop(self) {
        let _ = self.shutdown_tx.send(());
        let res = self.handle.await.expect("join server task");
        assert!(res.is_ok(), "server exited with error: {res:?}");
    }
}

#[tokio::test]
async fn icon_upload_etag_304_projection_and_grpc_endpoints() {
    let base = temp_test_dir("upload-etag-grpc");
    let cfg = node_config("icon-hub-single", &base, SyncMode::Standalone);
    let node = RunningNode::start(cfg).await;
    let http = reqwest::Client::new();

    let svg_bytes = b"<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 16 16\"></svg>";
    let png_bytes = b"\x89PNG\r\n\x1a\nfake-org-avatar-bytes";
    let expected_svg_sha = compute_sha256(svg_bytes);

    // PUT repo favicon
    let put_repo = http
        .put(format!("{}/v1/icons/ergondev/agent-depot", node.http_url))
        .header(CONTENT_TYPE, "image/svg+xml")
        .body(svg_bytes.as_slice())
        .send()
        .await
        .expect("PUT repo icon");
    assert_eq!(put_repo.status(), StatusCode::OK);
    let asset: IconAsset = put_repo.json().await.expect("parse IconAsset");
    assert_eq!(asset.id, "ergondev/agent-depot");
    assert_eq!(asset.content_type, "image/svg+xml");
    assert_eq!(asset.sha256, expected_svg_sha);

    // PUT org avatar
    let put_org = http
        .put(format!("{}/v1/icons/ergondev", node.http_url))
        .header(CONTENT_TYPE, "image/png")
        .body(png_bytes.as_slice())
        .send()
        .await
        .expect("PUT org icon");
    assert_eq!(put_org.status(), StatusCode::OK);

    // Verify local projection files were written atomically
    let proj_dir = base.join("projection");
    assert_eq!(
        fs::read(proj_dir.join("ergondev-agent-depot.svg")).expect("projected repo svg"),
        svg_bytes
    );
    assert_eq!(
        fs::read(proj_dir.join("ergondev.png")).expect("projected org png"),
        png_bytes
    );

    // GET repo favicon -> 200 with Content-Type, strong ETag, Cache-Control
    let get_resp = http
        .get(format!("{}/v1/icons/ergondev/agent-depot", node.http_url))
        .send()
        .await
        .expect("GET repo icon");
    assert_eq!(get_resp.status(), StatusCode::OK);
    assert_eq!(
        get_resp.headers().get(CONTENT_TYPE).unwrap(),
        "image/svg+xml"
    );
    let etag = get_resp
        .headers()
        .get(ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(etag, format!("\"{expected_svg_sha}\""));
    assert!(get_resp.headers().contains_key(CACHE_CONTROL));
    assert_eq!(get_resp.bytes().await.unwrap().as_ref(), svg_bytes);

    // GET with matching If-None-Match -> 304 Not Modified
    let not_mod = http
        .get(format!("{}/v1/icons/ergondev/agent-depot", node.http_url))
        .header(IF_NONE_MATCH, &etag)
        .send()
        .await
        .expect("GET with If-None-Match");
    assert_eq!(not_mod.status(), StatusCode::NOT_MODIFIED);
    assert!(not_mod.bytes().await.unwrap().is_empty());

    // GET /v1/icons/manifest
    let manifest: IconManifest = http
        .get(format!("{}/v1/icons/manifest", node.http_url))
        .send()
        .await
        .expect("GET manifest")
        .json()
        .await
        .expect("parse manifest");
    assert_eq!(manifest.icons.len(), 2);

    // gRPC GetIconManifest & GetIconBlob
    let mut grpc = DepotGrpcClient::connect(&node.grpc_url)
        .await
        .expect("connect gRPC");
    let grpc_manifest = grpc
        .get_icon_manifest(Some("ergondev/".to_string()))
        .await
        .expect("gRPC GetIconManifest");
    assert_eq!(grpc_manifest.icons.len(), 1);
    assert_eq!(grpc_manifest.icons[0].id, "ergondev/agent-depot");
    assert_eq!(grpc_manifest.icons[0].sha256, expected_svg_sha);

    let grpc_blob = grpc
        .get_icon_blob("ergondev/agent-depot")
        .await
        .expect("gRPC GetIconBlob");
    assert_eq!(grpc_blob.data, svg_bytes);
    assert_eq!(
        grpc_blob.metadata.as_ref().unwrap().sha256,
        expected_svg_sha
    );

    // Verify Prometheus metrics
    let metrics = http
        .get(format!("{}/metrics", node.http_url))
        .send()
        .await
        .expect("GET /metrics")
        .text()
        .await
        .unwrap();
    assert!(metrics.contains("agent_depot_icons_stored 2"));
    assert!(metrics.contains("agent_depot_icon_requests_total{"));

    node.stop().await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn central_hub_mode_pulls_from_hub_and_pushes_local_updates() {
    let hub_dir = temp_test_dir("central-hub");
    let leaf_dir = temp_test_dir("central-leaf");

    let hub_cfg = node_config("central-hub", &hub_dir, SyncMode::CentralHub);
    let hub = RunningNode::start(hub_cfg).await;

    let mut leaf_cfg = node_config("central-leaf", &leaf_dir, SyncMode::CentralNode);
    leaf_cfg.sync.hub_endpoint = Some(hub.http_url.clone());
    leaf_cfg.sync.push_to_hub = true;
    let leaf = RunningNode::start(leaf_cfg).await;

    let http = reqwest::Client::new();
    let hub_svg =
        b"<svg xmlns=\"http://www.w3.org/2000/svg\"><rect width=\"8\" height=\"8\"/></svg>";
    let leaf_png = b"\x89PNG\r\n\x1a\nleaf-pushed-icon";

    // Upload an icon to the central hub.
    assert_eq!(
        http.put(format!("{}/v1/icons/ergondev/hub-repo", hub.http_url))
            .header(CONTENT_TYPE, "image/svg+xml")
            .body(hub_svg.as_slice())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Upload a distinct local icon to the leaf node.
    assert_eq!(
        http.put(format!("{}/v1/icons/ergondev/leaf-repo", leaf.http_url))
            .header(CONTENT_TYPE, "image/png")
            .body(leaf_png.as_slice())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Trigger on-demand sync on the leaf node.
    let sync_resp = http
        .post(format!("{}/v1/sync/icons", leaf.http_url))
        .send()
        .await
        .expect("POST /v1/sync/icons");
    assert_eq!(sync_resp.status(), StatusCode::OK);
    let report: IconSyncReport = sync_resp.json().await.expect("parse IconSyncReport");
    assert_eq!(report.mode, SyncMode::CentralNode);
    assert_eq!(report.pulled, 1);
    assert_eq!(report.pushed, 1);

    // Leaf now serves hub-repo icon and wrote its local projection.
    let leaf_get = http
        .get(format!("{}/v1/icons/ergondev/hub-repo", leaf.http_url))
        .send()
        .await
        .unwrap();
    assert_eq!(leaf_get.status(), StatusCode::OK);
    assert_eq!(leaf_get.bytes().await.unwrap().as_ref(), hub_svg);
    assert_eq!(
        fs::read(leaf_dir.join("projection").join("ergondev-hub-repo.svg")).unwrap(),
        hub_svg
    );

    // Hub now also has leaf-repo icon pushed from leaf.
    let hub_get = http
        .get(format!("{}/v1/icons/ergondev/leaf-repo", hub.http_url))
        .send()
        .await
        .unwrap();
    assert_eq!(hub_get.status(), StatusCode::OK);
    assert_eq!(hub_get.bytes().await.unwrap().as_ref(), leaf_png);

    // Verify sync metrics recorded on leaf.
    let metrics = http
        .get(format!("{}/metrics", leaf.http_url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics.contains("agent_depot_icon_sync_total{"));
    assert!(metrics.contains("agent_depot_icons_stored 2"));

    leaf.stop().await;
    hub.stop().await;
    let _ = fs::remove_dir_all(&hub_dir);
    let _ = fs::remove_dir_all(&leaf_dir);
}

#[tokio::test]
async fn peer_to_peer_mode_syncs_missing_and_newer_icons_across_peers() {
    let dir_a = temp_test_dir("p2p-a");
    let dir_b = temp_test_dir("p2p-b");

    // Start Peer A first with empty peers; we will test gRPC SyncPeers + HTTP /v1/sync/icons.
    let cfg_a = node_config("peer-a", &dir_a, SyncMode::PeerToPeer);
    let peer_a = RunningNode::start(cfg_a).await;

    // Peer B is configured with Peer A's gRPC endpoint to also exercise gRPC manifest/blob sync.
    let mut cfg_b = node_config("peer-b", &dir_b, SyncMode::PeerToPeer);
    cfg_b.sync.peers = vec![peer_a.grpc_url.clone()];
    let peer_b = RunningNode::start(cfg_b).await;

    let http = reqwest::Client::new();
    let icon_a =
        b"<svg xmlns=\"http://www.w3.org/2000/svg\"><circle cx=\"4\" cy=\"4\" r=\"4\"/></svg>";
    let icon_b = b"\x89PNG\r\n\x1a\npeer-b-unique-icon";

    // Upload icon_a to Peer A and icon_b to Peer B.
    assert_eq!(
        http.put(format!("{}/v1/icons/ergondev/from-a", peer_a.http_url))
            .header(CONTENT_TYPE, "image/svg+xml")
            .body(icon_a.as_slice())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        http.put(format!("{}/v1/icons/ergondev/from-b", peer_b.http_url))
            .header(CONTENT_TYPE, "image/png")
            .body(icon_b.as_slice())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Peer B pulls from Peer A via HTTP POST /v1/sync/icons (targeting Peer A's gRPC endpoint).
    let b_sync: IconSyncReport = http
        .post(format!("{}/v1/sync/icons", peer_b.http_url))
        .send()
        .await
        .expect("Peer B sync")
        .json()
        .await
        .unwrap();
    assert_eq!(b_sync.mode, SyncMode::PeerToPeer);
    assert_eq!(b_sync.pulled, 1);

    // Peer A pulls from Peer B via gRPC SyncPeers specifying Peer B's HTTP endpoint.
    let mut grpc_a = DepotGrpcClient::connect(&peer_a.grpc_url)
        .await
        .expect("connect Peer A gRPC");
    let a_sync = grpc_a
        .sync_peers(vec![peer_b.http_url.clone()], false)
        .await
        .expect("Peer A gRPC SyncPeers");
    assert!(a_sync.accepted);
    assert_eq!(a_sync.peers.len(), 1);
    assert_eq!(a_sync.peers[0].state, "synced");

    // Both peers now converge on the exact same 2-icon manifest.
    let manifest_a: IconManifest = http
        .get(format!("{}/v1/icons/manifest", peer_a.http_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let manifest_b: IconManifest = http
        .get(format!("{}/v1/icons/manifest", peer_b.http_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(manifest_a.icons.len(), 2);
    assert_eq!(manifest_b.icons.len(), 2);
    assert_eq!(manifest_a.icons[0].sha256, manifest_b.icons[0].sha256);
    assert_eq!(manifest_a.icons[1].sha256, manifest_b.icons[1].sha256);

    peer_b.stop().await;
    peer_a.stop().await;
    let _ = fs::remove_dir_all(&dir_a);
    let _ = fs::remove_dir_all(&dir_b);
}
