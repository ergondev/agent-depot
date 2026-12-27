use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use agent_depot::{
    Config, EPHEMERAL_SCRATCH_SCHEMA_VERSION, EphemeralScratchContract, McpConfig, McpRole,
    McpTokenPolicy, MountValidationResult, ResolveScratchRequest, SCOPE_CONTRACTS_READ,
    STORAGE_CATALOGUE_SCHEMA_VERSION, StorageCatalogueContract, TOOL_SCRATCH_CONTRACT_RESOLVE,
    TOOL_STORAGE_CONTRACT_GET,
};
use agent_depot_server::DepotServer;
use reqwest::{Client, StatusCode};
use serde_json::json;
use tokio::sync::oneshot;

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_root(label: &str) -> PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "agent-depot-scratch-it-{label}-{}-{seq}",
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
async fn http_contracts_scratch_resolve_validate_mounts_and_mcp_scopes() {
    let root = temp_root("e2e");
    let (http_addr, shutdown_tx, handle) = start_server(&root).await;
    let base = format!("http://{http_addr}");
    let http = Client::new();

    // 1. GET /v1/contracts/storage
    let storage_resp = http
        .get(format!("{base}/v1/contracts/storage"))
        .send()
        .await
        .unwrap();
    assert_eq!(storage_resp.status(), StatusCode::OK);
    let catalogue: StorageCatalogueContract = storage_resp.json().await.unwrap();
    assert_eq!(catalogue.schema_version, STORAGE_CATALOGUE_SCHEMA_VERSION);
    assert_eq!(catalogue.fixed_mounts.len(), 5);
    assert_eq!(catalogue.tiers.tier_e.mount_path, "/scratch");
    assert_eq!(
        catalogue.tiers.tier_e.marker_file,
        "/scratch/.EPHEMERAL_SCRATCH"
    );
    assert!(
        catalogue
            .toolset_cache_path_policy
            .single_toolset_scoped_string
    );

    // 2. POST /v1/scratch/contract/resolve (valid)
    let resolve_resp = http
        .post(format!("{base}/v1/scratch/contract/resolve"))
        .json(&ResolveScratchRequest {
            session_id: Some("task-42".to_string()),
            mount_path: Some("/scratch".to_string()),
            quota_bytes: Some(4 * 1024 * 1024 * 1024),
            ttl_seconds: Some(7200),
            durable_artefacts_dir: None,
            durable_workspace_dir: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resolve_resp.status(), StatusCode::OK);
    let resolved: EphemeralScratchContract = resolve_resp.json().await.unwrap();
    assert_eq!(resolved.schema_version, EPHEMERAL_SCRATCH_SCHEMA_VERSION);
    assert_eq!(resolved.session_id.as_deref(), Some("task-42"));
    assert!(resolved.ephemeral);
    assert!(resolved.may_disappear_at_any_time);
    assert_eq!(resolved.marker_path, "/scratch/.EPHEMERAL_SCRATCH");
    assert_eq!(
        resolved.env.get("ERGON_SCRATCH_EPHEMERAL"),
        Some(&"1".to_string())
    );
    assert_eq!(
        resolved.env.get("AGENT_SCRATCH_EPHEMERAL"),
        Some(&"1".to_string())
    );

    // 3. POST /v1/scratch/contract/resolve (invalid protected overlap)
    let bad_resolve = http
        .post(format!("{base}/v1/scratch/contract/resolve"))
        .json(&json!({ "mountPath": "/workspace/scratch" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_resolve.status(), StatusCode::BAD_REQUEST);

    // 4. POST /v1/contracts/validate-mounts (valid & conflicting)
    let valid_mounts: MountValidationResult = http
        .post(format!("{base}/v1/contracts/validate-mounts"))
        .json(&json!({ "mounts": ["/opt/foo", "/opt/foobar"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(valid_mounts.valid);
    assert!(valid_mounts.conflicts.is_empty());

    let conflict_mounts: MountValidationResult = http
        .post(format!("{base}/v1/contracts/validate-mounts"))
        .json(&json!({ "mounts": ["/cache/custom", "/opt/a", "/opt/a/b"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!conflict_mounts.valid);
    assert!(conflict_mounts.conflicts.len() >= 2);

    // 5. MCP contracts:read scope allows storage_contract_get and scratch_contract_resolve.
    let mcp_storage_ok = http
        .post(format!("{base}/mcp"))
        .bearer_auth("contracts-reader")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": TOOL_STORAGE_CONTRACT_GET,
                "arguments": {}
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_storage_ok.status(), StatusCode::OK);
    let body: serde_json::Value = mcp_storage_ok.json().await.unwrap();
    assert_eq!(
        body["result"]["structuredContent"]["schemaVersion"],
        STORAGE_CATALOGUE_SCHEMA_VERSION
    );

    let mcp_scratch_ok = http
        .post(format!("{base}/mcp"))
        .bearer_auth("contracts-reader")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": TOOL_SCRATCH_CONTRACT_RESOLVE,
                "arguments": { "session_id": "mcp-1", "quota_bytes": 1073741824 }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_scratch_ok.status(), StatusCode::OK);
    let body: serde_json::Value = mcp_scratch_ok.json().await.unwrap();
    assert_eq!(
        body["result"]["structuredContent"]["schemaVersion"],
        EPHEMERAL_SCRATCH_SCHEMA_VERSION
    );

    // 6. MCP token without contracts:read is denied.
    let mcp_denied = http
        .post(format!("{base}/mcp"))
        .bearer_auth("no-contracts")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": TOOL_STORAGE_CONTRACT_GET,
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
