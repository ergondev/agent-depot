use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use agent_depot::{
    BucketPolicyOverride, Config, McpConfig, McpRole, McpTokenPolicy,
    PROJECT_ACCESS_SCHEMA_VERSION, ProjectResourceScope, ProjectResourceSensitivity,
    TOOL_ARTEFACT_LIST, TOOL_ARTEFACT_MOUNT_RESOLVE, TOOL_PROJECT_BUCKET_ACCESS_CHECK,
};
use agent_depot_server::DepotServer;
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tokio::sync::oneshot;

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_root(label: &str) -> PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "agent-depot-project-access-it-{label}-{}-{seq}",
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
    cfg.artefacts.project_access.overrides = vec![BucketPolicyOverride {
        namespace: "projects/alpha/secrets".to_string(),
        owner_project_id: Some("alpha".to_string()),
        scope: ProjectResourceScope::ProjectOwned,
        sensitivity: ProjectResourceSensitivity::HighRisk,
        require_approval: true,
        labels: BTreeMap::new(),
    }];
    cfg.mcp = McpConfig {
        enabled: true,
        acl_enabled: true,
        tokens: vec![
            McpTokenPolicy {
                token: "alpha-token".to_string(),
                principal: "agent-alpha".to_string(),
                role: McpRole::ReadOnly,
                allowed_tools: vec![],
                allowed_repos: vec![],
                project_id: Some("alpha".to_string()),
            },
            McpTokenPolicy {
                token: "beta-token".to_string(),
                principal: "agent-beta".to_string(),
                role: McpRole::ReadOnly,
                allowed_tools: vec![],
                allowed_repos: vec![],
                project_id: Some("beta".to_string()),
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
async fn project_access_contract_endpoint_http_and_mcp_isolation() {
    let root = temp_root("e2e");
    let (http_addr, shutdown_tx, handle) = start_server(&root).await;
    let base = format!("http://{http_addr}");
    let http = Client::new();

    // 1. POST /v1/contracts/project-access/evaluate
    let cases = vec![
        // Own-project read -> auto_granted
        (
            json!({
                "caller": { "principal_id": "a", "project_id": "alpha", "verified": true },
                "namespace": "projects/alpha/builds",
                "operation": "read"
            }),
            "auto_granted",
        ),
        // Own-project edit -> auto_granted
        (
            json!({
                "caller": { "principal_id": "a", "project_id": "alpha", "verified": true },
                "namespace": "projects/alpha",
                "operation": "edit"
            }),
            "auto_granted",
        ),
        // Cross-project -> requires_approval
        (
            json!({
                "caller": { "principal_id": "a", "project_id": "alpha", "verified": true },
                "namespace": "projects/beta/builds",
                "operation": "read"
            }),
            "requires_approval",
        ),
        // High-risk override -> requires_approval
        (
            json!({
                "caller": { "principal_id": "a", "project_id": "alpha", "verified": true },
                "namespace": "projects/alpha/secrets/key",
                "operation": "read"
            }),
            "requires_approval",
        ),
        // delete_resource -> requires_approval
        (
            json!({
                "caller": { "principal_id": "a", "project_id": "alpha", "verified": true },
                "namespace": "projects/alpha",
                "operation": "delete_resource"
            }),
            "requires_approval",
        ),
        // unverified -> denied
        (
            json!({
                "caller": { "principal_id": "a", "project_id": "alpha", "verified": false },
                "namespace": "projects/alpha",
                "operation": "read"
            }),
            "denied",
        ),
    ];

    for (payload, expected_decision) in cases {
        let resp = http
            .post(format!("{base}/v1/contracts/project-access/evaluate"))
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["schema_version"], PROJECT_ACCESS_SCHEMA_VERSION);
        assert_eq!(body["decision"]["decision"], expected_decision);
    }

    // 2. HTTP /v1/artefacts/... own-project read+edit auto-grant vs cross-project 403
    let put_own = http
        .put(format!("{base}/v1/artefacts/projects%2Falpha/out.txt"))
        .bearer_auth("alpha-token")
        .body("alpha-data")
        .send()
        .await
        .unwrap();
    assert_eq!(put_own.status(), StatusCode::CREATED);

    let get_own = http
        .get(format!("{base}/v1/artefacts/projects%2Falpha/out.txt"))
        .bearer_auth("alpha-token")
        .send()
        .await
        .unwrap();
    assert_eq!(get_own.status(), StatusCode::OK);
    assert_eq!(get_own.text().await.unwrap(), "alpha-data");

    let list_own = http
        .get(format!("{base}/v1/artefacts/projects%2Falpha"))
        .bearer_auth("alpha-token")
        .send()
        .await
        .unwrap();
    assert_eq!(list_own.status(), StatusCode::OK);

    // Cross-project GET & PUT must return 403 Forbidden with structured decision JSON
    let cross_get = http
        .get(format!("{base}/v1/artefacts/projects%2Falpha/out.txt"))
        .bearer_auth("beta-token")
        .send()
        .await
        .unwrap();
    assert_eq!(cross_get.status(), StatusCode::FORBIDDEN);
    let cross_body: Value = cross_get.json().await.unwrap();
    assert_eq!(cross_body["decision"], "requires_approval");

    let cross_put = http
        .put(format!("{base}/v1/artefacts/projects%2Falpha/evil.txt"))
        .bearer_auth("beta-token")
        .body("nope")
        .send()
        .await
        .unwrap();
    assert_eq!(cross_put.status(), StatusCode::FORBIDDEN);

    // High-risk override on own project returns 403 Forbidden
    let hr_put = http
        .put(format!(
            "{base}/v1/artefacts/projects%2Falpha%2Fsecrets/token"
        ))
        .bearer_auth("alpha-token")
        .body("secret")
        .send()
        .await
        .unwrap();
    assert_eq!(hr_put.status(), StatusCode::FORBIDDEN);
    let hr_body: Value = hr_put.json().await.unwrap();
    assert_eq!(hr_body["decision"], "requires_approval");

    // 3. MCP project-scoped principal auto-grant vs cross-project denial
    // alpha-token has empty allowed_tools and ReadOnly role, yet is auto-granted on projects/alpha & projects/alpha/builds
    let mcp_list_own: Value = http
        .post(format!("{base}/mcp"))
        .bearer_auth("alpha-token")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": TOOL_ARTEFACT_LIST,
                "arguments": { "namespace": "projects/alpha" }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        mcp_list_own["error"].is_null(),
        "unexpected error: {mcp_list_own}"
    );
    assert_eq!(mcp_list_own["result"]["isError"], false);

    let mcp_mount_sub: Value = http
        .post(format!("{base}/mcp"))
        .bearer_auth("alpha-token")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": TOOL_ARTEFACT_MOUNT_RESOLVE,
                "arguments": { "namespace": "projects/alpha/builds" }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        mcp_mount_sub["error"].is_null(),
        "unexpected error: {mcp_mount_sub}"
    );
    assert_eq!(mcp_mount_sub["result"]["isError"], false);

    let mcp_list_cross: Value = http
        .post(format!("{base}/mcp"))
        .bearer_auth("alpha-token")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": TOOL_ARTEFACT_LIST,
                "arguments": { "namespace": "projects/beta" }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(mcp_list_cross["error"].is_object());
    let err_msg = mcp_list_cross["error"]["message"].as_str().unwrap();
    assert!(err_msg.contains("requires_approval"), "got: {err_msg}");
    assert!(err_msg.contains("cross-project"), "got: {err_msg}");

    let mcp_check: Value = http
        .post(format!("{base}/mcp"))
        .bearer_auth("alpha-token")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": TOOL_PROJECT_BUCKET_ACCESS_CHECK,
                "arguments": { "namespace": "projects/alpha/builds", "operation": "edit" }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        mcp_check["error"].is_null(),
        "unexpected error: {mcp_check}"
    );
    assert_eq!(
        mcp_check["result"]["structuredContent"]["decision"]["decision"],
        "auto_granted"
    );

    let _ = shutdown_tx.send(());
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&root);
}
