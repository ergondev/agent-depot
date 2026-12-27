use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use agent_depot::{
    ARTEFACT_SNAPSHOT_SCHEMA_VERSION, ArtefactHydrationMode, ArtefactMountPlan, ArtefactObjectMeta,
    ArtefactSnapshotManifest, Config, CreateSnapshotRequest, McpConfig, McpRole, McpTokenPolicy,
    ResolveArtefactMountRequest, RestoreSnapshotReport, SCOPE_ARTEFACTS_READ,
    SCOPE_ARTEFACTS_WRITE, TOOL_ARTEFACT_LIST, TOOL_ARTEFACT_MOUNT_RESOLVE,
    TOOL_ARTEFACT_SNAPSHOT_CREATE, TOOL_ARTEFACT_SNAPSHOT_RESTORE, compute_sha256,
};
use agent_depot_server::DepotServer;
use agent_depot_server::artefacts_service::{
    ListArtefactsResponse, ListSnapshotsResponse, X_ARTEFACT_SHA256,
};
use reqwest::{Client, StatusCode};
use serde_json::json;
use tokio::sync::oneshot;

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_root(label: &str) -> PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "agent-depot-artefacts-it-{label}-{}-{seq}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn start_server(
    root: &Path,
) -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let mut cfg = Config::default();
    cfg.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.storage.data_dir = root.join("data");
    cfg.storage.mirrors_dir = root.join("mirrors");
    cfg.storage.worktrees_dir = root.join("worktrees");
    cfg.storage.icons_dir = root.join("icons");
    cfg.storage.cache_dir = root.join("cache");
    cfg.object_store.local_dir = Some(root.join("bucket"));
    cfg.mcp = McpConfig {
        enabled: true,
        acl_enabled: true,
        tokens: vec![
            McpTokenPolicy {
                token: "reader-token".to_string(),
                principal: "reader".to_string(),
                role: McpRole::ReadOnly,
                allowed_tools: vec![SCOPE_ARTEFACTS_READ.to_string()],
                allowed_repos: vec![],
                project_id: None,
            },
            McpTokenPolicy {
                token: "writer-token".to_string(),
                principal: "writer".to_string(),
                role: McpRole::Write,
                allowed_tools: vec![SCOPE_ARTEFACTS_WRITE.to_string()],
                allowed_repos: vec![],
                project_id: None,
            },
        ],
        unauthenticated_policy: Default::default(),
    };

    let server = DepotServer::bind(cfg).await.unwrap();
    let http_addr = server.http_addr();
    let (tx, rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        server
            .serve_with_shutdown(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    (http_addr, tx, handle)
}

#[tokio::test]
async fn http_artefacts_crud_snapshot_restore_mount_and_metrics() {
    let root = temp_root("e2e");
    let (http_addr, shutdown_tx, handle) = start_server(&root).await;
    let base = format!("http://{http_addr}");
    let http = Client::new();

    // 1. Upload object via PUT.
    let payload = b"stateful-artefact-bytes".to_vec();
    let expected_sha = compute_sha256(&payload);
    let put_resp = http
        .put(format!("{base}/v1/artefacts/demo/notes/run.log"))
        .header("content-type", "text/plain")
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::CREATED);
    assert_eq!(
        put_resp
            .headers()
            .get(X_ARTEFACT_SHA256)
            .and_then(|v| v.to_str().ok()),
        Some(expected_sha.as_str())
    );
    let put_meta: ArtefactObjectMeta = put_resp.json().await.unwrap();
    assert_eq!(put_meta.namespace, "demo");
    assert_eq!(put_meta.key, "notes/run.log");
    assert_eq!(put_meta.sha256, expected_sha);

    // 2. List objects with prefix filter.
    let list_resp: ListArtefactsResponse = http
        .get(format!("{base}/v1/artefacts/demo?prefix=notes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list_resp.objects.len(), 1);
    assert_eq!(list_resp.objects[0].key, "notes/run.log");

    // 3. HEAD object.
    let head_resp = http
        .head(format!("{base}/v1/artefacts/demo/notes/run.log"))
        .send()
        .await
        .unwrap();
    assert_eq!(head_resp.status(), StatusCode::OK);
    assert_eq!(
        head_resp
            .headers()
            .get(X_ARTEFACT_SHA256)
            .and_then(|v| v.to_str().ok()),
        Some(expected_sha.as_str())
    );

    // 4. GET object and verify SHA-256 header + body.
    let get_resp = http
        .get(format!("{base}/v1/artefacts/demo/notes/run.log"))
        .send()
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    assert_eq!(
        get_resp
            .headers()
            .get(X_ARTEFACT_SHA256)
            .and_then(|v| v.to_str().ok()),
        Some(expected_sha.as_str())
    );
    let body = get_resp.bytes().await.unwrap();
    assert_eq!(body.as_ref(), payload.as_slice());

    // 5. Snapshot -> restore across two directories (simulating cross-machine migration).
    let machine_a = root.join("machine-a");
    let machine_b = root.join("machine-b");
    std::fs::create_dir_all(machine_a.join("models")).unwrap();
    std::fs::write(machine_a.join("models/weights.bin"), b"0123456789abcdef").unwrap();
    std::fs::write(
        machine_a.join("models/weights-copy.bin"),
        b"0123456789abcdef",
    )
    .unwrap();
    std::fs::write(machine_a.join("config.toml"), b"mode = \"prod\"\n").unwrap();

    let snap_req = CreateSnapshotRequest {
        namespace: "ml-jobs".to_string(),
        source_dir: machine_a.clone(),
        snapshot_id: Some("mig-001".to_string()),
        parent_snapshot_id: None,
        volume: Some("vol-a".to_string()),
        git_repo: Some("https://github.com/example/ml-jobs".to_string()),
        git_ref: Some("main".to_string()),
        git_bundle_uri: None,
        labels: BTreeMap::from([("stage".to_string(), "handoff".to_string())]),
    };
    let snap_resp = http
        .post(format!("{base}/v1/artefacts/snapshots"))
        .json(&snap_req)
        .send()
        .await
        .unwrap();
    assert_eq!(snap_resp.status(), StatusCode::CREATED);
    let manifest: ArtefactSnapshotManifest = snap_resp.json().await.unwrap();
    assert_eq!(manifest.schema_version, ARTEFACT_SNAPSHOT_SCHEMA_VERSION);
    assert_eq!(manifest.total_files, 3);

    let snaps_list: ListSnapshotsResponse = http
        .get(format!("{base}/v1/artefacts/snapshots/ml-jobs"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snaps_list.snapshots.len(), 1);
    assert_eq!(snaps_list.snapshots[0].snapshot_id, "mig-001");

    let fetched_manifest: ArtefactSnapshotManifest = http
        .get(format!("{base}/v1/artefacts/snapshots/ml-jobs/mig-001"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched_manifest.snapshot_id, "mig-001");

    let restore_resp = http
        .post(format!(
            "{base}/v1/artefacts/snapshots/ml-jobs/mig-001/restore"
        ))
        .json(&json!({ "target_dir": machine_b }))
        .send()
        .await
        .unwrap();
    assert_eq!(restore_resp.status(), StatusCode::OK);
    let report: RestoreSnapshotReport = restore_resp.json().await.unwrap();
    assert_eq!(report.files_restored, 3);
    assert_eq!(
        std::fs::read(machine_b.join("models/weights.bin")).unwrap(),
        b"0123456789abcdef"
    );
    assert_eq!(
        std::fs::read(machine_b.join("config.toml")).unwrap(),
        b"mode = \"prod\"\n"
    );

    // 6. Mounted parent access resolution.
    let mount_resp = http
        .post(format!("{base}/v1/artefacts/mounts/resolve"))
        .json(&ResolveArtefactMountRequest {
            namespace: "ml-jobs".to_string(),
            mount_root: None,
            snapshot_id: None,
            read_only: true,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(mount_resp.status(), StatusCode::OK);
    let mount_plan: ArtefactMountPlan = mount_resp.json().await.unwrap();
    assert_eq!(
        mount_plan.hydration_mode,
        ArtefactHydrationMode::MountedParent
    );
    assert_eq!(mount_plan.mount_path, PathBuf::from("/artefacts/ml-jobs"));
    assert_eq!(
        mount_plan.env.get("AGENT_DEPOT_ARTEFACTS_DIR"),
        Some(&"/artefacts/ml-jobs".to_string())
    );

    // 7. MCP scope enforcement (artefacts:read allows list/mount, denies snapshot create/restore).
    let read_list_resp = http
        .post(format!("{base}/mcp"))
        .bearer_auth("reader-token")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": TOOL_ARTEFACT_LIST,
                "arguments": { "namespace": "demo" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(read_list_resp.status(), StatusCode::OK);

    let read_mount_resp = http
        .post(format!("{base}/mcp"))
        .bearer_auth("reader-token")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": TOOL_ARTEFACT_MOUNT_RESOLVE,
                "arguments": { "namespace": "demo" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(read_mount_resp.status(), StatusCode::OK);

    let read_write_denied = http
        .post(format!("{base}/mcp"))
        .bearer_auth("reader-token")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": TOOL_ARTEFACT_SNAPSHOT_CREATE,
                "arguments": {
                    "namespace": "demo",
                    "source_dir": machine_a.display().to_string()
                }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(read_write_denied.status(), StatusCode::FORBIDDEN);

    let writer_restore_resp = http
        .post(format!("{base}/mcp"))
        .bearer_auth("writer-token")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": TOOL_ARTEFACT_SNAPSHOT_RESTORE,
                "arguments": {
                    "namespace": "ml-jobs",
                    "snapshot_id": "mig-001",
                    "target_dir": root.join("machine-c").display().to_string()
                }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(writer_restore_resp.status(), StatusCode::OK);

    // 8. Delete object.
    let del_resp = http
        .delete(format!("{base}/v1/artefacts/demo/notes/run.log"))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::NO_CONTENT);
    let missing_resp = http
        .head(format!("{base}/v1/artefacts/demo/notes/run.log"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);

    // 9. Verify Prometheus metrics are exported.
    let metrics_text = http
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains("agent_depot_artefact_ops_total"));
    assert!(metrics_text.contains("agent_depot_artefact_bytes_total"));
    assert!(metrics_text.contains("agent_depot_artefact_snapshots_total"));

    let _ = shutdown_tx.send(());
    handle.await.unwrap();
    let _ = std::fs::remove_dir_all(&root);
}
