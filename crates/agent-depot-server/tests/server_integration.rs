use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use agent_depot::{Config, DepotError, DepotNodeClient, RepoId, SyncMode, VERSION};
use agent_depot_server::DepotServer;
use tokio::sync::oneshot;

fn ephemeral_config(node_id: &str) -> Config {
    let mut cfg = Config::default();
    cfg.node.id = node_id.to_string();
    cfg.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let base = std::env::temp_dir().join(format!(
        "agent-depot-server-int-{node_id}-{}",
        std::process::id()
    ));
    cfg.storage.data_dir = base.join("data");
    cfg.storage.mirrors_dir = base.join("mirrors");
    cfg
}

#[tokio::test]
async fn http_probes_metrics_status_and_grpc_end_to_end() {
    let server = DepotServer::bind(ephemeral_config("test-node-1"))
        .await
        .expect("bind server");

    // Readiness must start false before serving begins.
    assert!(!server.state().is_ready());

    let http_url = format!("http://{}", server.http_addr());
    let grpc_url = format!("http://{}", server.grpc_addr());

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let state_handle = server.state().clone();

    let server_task = tokio::spawn(async move {
        server
            .serve_with_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait briefly for serve_with_shutdown to flip readiness to true.
    tokio::task::yield_now().await;

    let mut client = DepotNodeClient::connect(&http_url, &grpc_url)
        .await
        .expect("connect client");

    let http = client.http().expect("http client configured");

    let health = http.healthz().await.expect("GET /healthz");
    assert_eq!(health.status, "ok");

    assert!(http.readyz().await.expect("GET /readyz"));

    // Flip readiness to false and confirm /readyz returns 503.
    state_handle.set_ready(false);
    assert!(!http.readyz().await.expect("GET /readyz while not ready"));
    state_handle.set_ready(true);
    assert!(http.readyz().await.expect("GET /readyz after recovery"));

    let http_status = http.status().await.expect("GET /v1/status");
    assert_eq!(http_status.node_id, "test-node-1");
    assert_eq!(http_status.version, VERSION);
    assert_eq!(http_status.sync_mode, SyncMode::Standalone);
    assert!(http_status.ready);

    // gRPC GetStatus
    let grpc = client.grpc_mut().expect("grpc client configured");
    let grpc_status = grpc.get_status().await.expect("gRPC GetStatus");
    assert_eq!(grpc_status.node_id, "test-node-1");
    assert_eq!(grpc_status.version, VERSION);
    assert_eq!(grpc_status.sync_mode, SyncMode::Standalone);
    assert!(grpc_status.ready);

    // ListMirrors returns an empty list on a fresh storage root; TriggerMirrorSync returns NOT_FOUND for an unknown mirror.
    let mirrors_resp = grpc
        .list_mirrors(None, None)
        .await
        .expect("ListMirrors should succeed");
    assert!(mirrors_resp.mirrors.is_empty());

    let repo = RepoId::new("github", "ergondev", "agent-depot").unwrap();
    let err = grpc
        .trigger_mirror_sync(&repo, false)
        .await
        .expect_err("TriggerMirrorSync should return NOT_FOUND for uninitialized mirror");
    match err {
        DepotError::GrpcStatus(status) => assert_eq!(status.code(), tonic::Code::NotFound),
        other => panic!("unexpected error variant: {other:?}"),
    }

    // GetIconManifest returns an empty list on a fresh storage root; GetIconBlob returns NOT_FOUND.
    let icon_manifest = grpc
        .get_icon_manifest(None)
        .await
        .expect("GetIconManifest should succeed");
    assert!(icon_manifest.icons.is_empty());

    let err = grpc
        .get_icon_blob("ergondev/nonexistent")
        .await
        .expect_err("GetIconBlob should return NOT_FOUND for missing icon");
    match err {
        DepotError::GrpcStatus(status) => assert_eq!(status.code(), tonic::Code::NotFound),
        other => panic!("unexpected error variant: {other:?}"),
    }

    // Check Prometheus metrics output after HTTP + gRPC traffic.
    let metrics_text = client
        .http()
        .unwrap()
        .metrics()
        .await
        .expect("GET /metrics");
    assert!(metrics_text.contains("agent_depot_ready 1"));
    assert!(metrics_text.contains("agent_depot_build_info{"));
    assert!(metrics_text.contains("agent_depot_http_requests_total{"));
    assert!(metrics_text.contains("agent_depot_grpc_requests_total{"));

    // Trigger clean graceful shutdown drain.
    shutdown_tx.send(()).expect("send shutdown");
    let server_res = server_task.await.expect("join server task");
    assert!(
        server_res.is_ok(),
        "server exited with error: {server_res:?}"
    );

    // Readiness must be false once shutdown is triggered.
    assert!(!state_handle.is_ready());
}
