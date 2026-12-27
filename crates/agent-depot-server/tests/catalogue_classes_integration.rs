use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use agent_depot::{
    Config, CrossNodeTransferManifest, FileClassDurability, McpConfig, McpRole, McpTokenPolicy,
    SCOPE_CONTRACTS_READ, STORAGE_CATALOGUE_SCHEMA_VERSION, STORAGE_INVENTORY_SCHEMA_VERSION,
    StorageInventoryEntry, StorageInventorySnapshot, TOOL_STORAGE_FILE_CLASSES_LIST,
    TRANSFER_MANIFEST_SCHEMA_VERSION, TransferConflictPolicy,
};
use agent_depot_server::DepotServer;
use agent_depot_server::contracts_service::{
    FileClassesResponse, ValidateInventoryResponse, ValidateTransferManifestResponse,
};
use reqwest::{Client, StatusCode};
use serde_json::json;
use tokio::sync::oneshot;

const SAMPLE_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_root(label: &str) -> PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "agent-depot-catalogue-it-{label}-{}-{seq}",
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
                token: "contracts-reader".to_string(),
                principal: "contracts-reader".to_string(),
                role: McpRole::ReadOnly,
                allowed_tools: vec![SCOPE_CONTRACTS_READ.to_string()],
                allowed_repos: vec![],
                project_id: None,
            },
            McpTokenPolicy {
                token: "no-contracts".to_string(),
                principal: "no-contracts".to_string(),
                role: McpRole::ReadOnly,
                allowed_tools: vec!["depot_cache_stats".to_string()],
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
async fn http_file_classes_inventory_transfer_manifest_and_mcp_tool() {
    let root = temp_root("e2e");
    let (http_addr, shutdown_tx, handle) = start_server(&root).await;
    let base = format!("http://{http_addr}");
    let http = Client::new();

    // 1. GET /v1/contracts/file-classes
    let classes_resp = http
        .get(format!("{base}/v1/contracts/file-classes"))
        .send()
        .await
        .unwrap();
    assert_eq!(classes_resp.status(), StatusCode::OK);
    let body: FileClassesResponse = classes_resp.json().await.unwrap();
    assert_eq!(body.schema_version, STORAGE_CATALOGUE_SCHEMA_VERSION);
    assert_eq!(body.file_classes.len(), 14);
    assert!(body.file_classes.iter().any(|c| {
        c.id == "external_drives"
            && c.durability == FileClassDurability::Durable
            && c.writer_model == agent_depot::FileClassWriterModel::ExternalManaged
            && c.default_mount_or_prefix == "/external/{mount_id}"
    }));

    // 2. POST /v1/contracts/inventory/validate (valid)
    let valid_inv = StorageInventorySnapshot {
        schema_version: STORAGE_INVENTORY_SCHEMA_VERSION.to_string(),
        captured_at: "2026-12-28T00:00:00Z".to_string(),
        node_id: "node-1".to_string(),
        stale: false,
        entries: vec![StorageInventoryEntry {
            class_id: "reports".to_string(),
            tier: agent_depot::FileClassTier::D,
            owner: "platform".to_string(),
            node: "node-1".to_string(),
            backing_store: "s3://example-artefacts/reports".to_string(),
            used_bytes: 512,
            capacity_bytes: Some(4096),
            object_count: Some(4),
            retention_policy: "long_term_versioned".to_string(),
            rpo_seconds: Some(3600),
            rto_seconds: Some(900),
            encrypted: false,
            evidence_timestamp: "2026-12-28T00:00:00Z".to_string(),
        }],
    };
    let inv_ok = http
        .post(format!("{base}/v1/contracts/inventory/validate"))
        .json(&valid_inv)
        .send()
        .await
        .unwrap();
    assert_eq!(inv_ok.status(), StatusCode::OK);
    let inv_ok_body: ValidateInventoryResponse = inv_ok.json().await.unwrap();
    assert!(inv_ok_body.valid);
    assert_eq!(inv_ok_body.entry_count, 1);

    // 3. POST /v1/contracts/inventory/validate (invalid: used > capacity)
    let mut bad_inv = valid_inv;
    bad_inv.entries[0].used_bytes = 8192;
    let inv_bad = http
        .post(format!("{base}/v1/contracts/inventory/validate"))
        .json(&bad_inv)
        .send()
        .await
        .unwrap();
    assert_eq!(inv_bad.status(), StatusCode::BAD_REQUEST);

    // 4. POST /v1/contracts/transfer-manifest/validate (valid)
    let valid_tx = CrossNodeTransferManifest {
        schema_version: TRANSFER_MANIFEST_SCHEMA_VERSION.to_string(),
        transfer_id: "tx-integration-1".to_string(),
        source_node: "node-1".to_string(),
        destination_node: "node-2".to_string(),
        source_class_id: "exports".to_string(),
        destination_class_id: "exports".to_string(),
        source_path: "/artefacts/exports/app.tar.zst".to_string(),
        destination_path: "/artefacts/exports/app.tar.zst".to_string(),
        sha256: SAMPLE_SHA256.to_string(),
        size_bytes: 4096,
        resume_token: None,
        conflict_policy: TransferConflictPolicy::Fail,
        created_at: "2026-12-28T00:00:00Z".to_string(),
        audit_actor: "integration-test".to_string(),
    };
    let tx_ok = http
        .post(format!("{base}/v1/contracts/transfer-manifest/validate"))
        .json(&valid_tx)
        .send()
        .await
        .unwrap();
    assert_eq!(tx_ok.status(), StatusCode::OK);
    let tx_ok_body: ValidateTransferManifestResponse = tx_ok.json().await.unwrap();
    assert!(tx_ok_body.valid);
    assert_eq!(tx_ok_body.transfer_id, "tx-integration-1");

    // 5. POST /v1/contracts/transfer-manifest/validate (external_drives allowed with valid SHA-256)
    let mut ext_tx = valid_tx.clone();
    ext_tx.destination_class_id = "external_drives".to_string();
    ext_tx.destination_path = "/external/media/app.tar.zst".to_string();
    let tx_ext = http
        .post(format!("{base}/v1/contracts/transfer-manifest/validate"))
        .json(&ext_tx)
        .send()
        .await
        .unwrap();
    assert_eq!(tx_ext.status(), StatusCode::OK);

    // 5b. POST /v1/contracts/transfer-manifest/validate (invalid: durable to filedeck_trash)
    let mut bad_tx = valid_tx;
    bad_tx.destination_class_id = "filedeck_trash".to_string();
    let tx_bad = http
        .post(format!("{base}/v1/contracts/transfer-manifest/validate"))
        .json(&bad_tx)
        .send()
        .await
        .unwrap();
    assert_eq!(tx_bad.status(), StatusCode::BAD_REQUEST);

    // 6. MCP storage_file_classes_list allowed under contracts:read
    let mcp_ok = http
        .post(format!("{base}/mcp"))
        .bearer_auth("contracts-reader")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": TOOL_STORAGE_FILE_CLASSES_LIST,
                "arguments": {}
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_ok.status(), StatusCode::OK);
    let mcp_body: serde_json::Value = mcp_ok.json().await.unwrap();
    assert_eq!(
        mcp_body["result"]["structuredContent"]["schema_version"],
        STORAGE_CATALOGUE_SCHEMA_VERSION
    );
    assert_eq!(
        mcp_body["result"]["structuredContent"]["file_classes"]
            .as_array()
            .unwrap()
            .len(),
        14
    );

    // 7. MCP storage_file_classes_list denied without contracts:read
    let mcp_denied = http
        .post(format!("{base}/mcp"))
        .bearer_auth("no-contracts")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": TOOL_STORAGE_FILE_CLASSES_LIST,
                "arguments": {}
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_denied.status(), StatusCode::FORBIDDEN);

    let _ = shutdown_tx.send(());
    handle.await.unwrap();
    let _ = std::fs::remove_dir_all(&root);
}
