use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use agent_depot::{
    Config, EXTERNAL_MOUNTS_SCHEMA_VERSION, ExternalMountAccessMode, ExternalMountDriver,
    ExternalMountSpec, McpConfig, McpRole, McpTokenPolicy, ProjectAccessCaller,
    ProjectResourceScope, SCOPE_CONTRACTS_READ, TOOL_EXTERNAL_MOUNT_LS, TOOL_EXTERNAL_MOUNT_PLAN,
    TOOL_EXTERNAL_MOUNT_REGISTER, TOOL_EXTERNAL_MOUNT_STAT, TOOL_EXTERNAL_MOUNTS_LIST,
};
use agent_depot_server::DepotServer;
use agent_depot_server::external_mounts_service::ListExternalMountsResponse;
use reqwest::{Client, StatusCode};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_root(label: &str) -> PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "agent-depot-ext-mounts-it-{label}-{}-{seq}",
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
                token: "reader".to_string(),
                principal: "reader-agent".to_string(),
                role: McpRole::ReadOnly,
                allowed_tools: vec![SCOPE_CONTRACTS_READ.to_string()],
                allowed_repos: vec![],
                project_id: Some("alpha".to_string()),
            },
            McpTokenPolicy {
                token: "writer".to_string(),
                principal: "writer-agent".to_string(),
                role: McpRole::Write,
                allowed_tools: vec![
                    SCOPE_CONTRACTS_READ.to_string(),
                    TOOL_EXTERNAL_MOUNT_REGISTER.to_string(),
                ],
                allowed_repos: vec![],
                project_id: Some("alpha".to_string()),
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
async fn http_and_mcp_external_mounts_host_bind_and_filedeck() {
    let root = temp_root("e2e");
    let media_dir = root.join("media");
    std::fs::create_dir_all(&media_dir).unwrap();
    std::fs::write(media_dir.join("sample.txt"), b"media-bytes").unwrap();

    // Start mock FileDeck server.
    let fd_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fd_addr = fd_listener.local_addr().unwrap();
    let fd_task = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut sock, _) = fd_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            let first = req.lines().next().unwrap_or("");
            let body = if first.starts_with("GET /api/nodes/node-fd/api/mounts ") {
                r#"[{"path":"/mnt/plex","label":"plex"}]"#
            } else if first.starts_with("GET /api/nodes/node-fd/api/list?") {
                r#"{"entries":[{"name":"film.mkv","is_dir":false}]}"#
            } else {
                r#"{"name":"film.mkv","size":2048,"is_dir":false}"#
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    let (http_addr, shutdown_tx, handle) = start_server(&root).await;
    let base = format!("http://{http_addr}");
    let http = Client::new();

    // 1. Register local HostBind mount via HTTP.
    let host_spec = ExternalMountSpec {
        mount_id: "local-media".to_string(),
        display_name: "Local Media".to_string(),
        driver: ExternalMountDriver::HostBind,
        node: "local".to_string(),
        source_path: media_dir.to_string_lossy().to_string(),
        container_mount_path: "/external/local-media".to_string(),
        access_mode: ExternalMountAccessMode::ReadOnly,
        filedeck_url: None,
        owner_project_id: Some("alpha".to_string()),
        scope: ProjectResourceScope::ProjectOwned,
        require_approval: false,
        tags: vec!["media".to_string()],
    };
    let reg_resp = http
        .post(format!("{base}/v1/external-mounts"))
        .json(&host_spec)
        .send()
        .await
        .unwrap();
    assert_eq!(reg_resp.status(), StatusCode::CREATED);

    // 2. Register FileDeck-backed mount via MCP writer token.
    let mcp_reg = http
        .post(format!("{base}/mcp"))
        .bearer_auth("writer")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": TOOL_EXTERNAL_MOUNT_REGISTER,
                "arguments": {
                    "mount_id": "fd-plex",
                    "display_name": "FileDeck Plex",
                    "driver": "filedeck_embedded",
                    "node": "node-fd",
                    "source_path": "/mnt/plex",
                    "container_mount_path": "/external/fd-plex",
                    "access_mode": "read_write",
                    "filedeck_url": format!("http://{fd_addr}"),
                    "owner_project_id": "alpha",
                    "scope": "project_owned",
                    "tags": ["plex"]
                }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_reg.status(), StatusCode::OK);

    // 3. List mounts via HTTP and MCP.
    let list_resp: ListExternalMountsResponse = http
        .get(format!("{base}/v1/external-mounts"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list_resp.schema_version, EXTERNAL_MOUNTS_SCHEMA_VERSION);
    assert_eq!(list_resp.mounts.len(), 2);

    let mcp_list = http
        .post(format!("{base}/mcp"))
        .bearer_auth("reader")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": TOOL_EXTERNAL_MOUNTS_LIST, "arguments": {} }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_list.status(), StatusCode::OK);

    // 4. Plan access evaluation (auto_granted for owner, requires_approval for other).
    let plan_ok: serde_json::Value = http
        .post(format!("{base}/v1/external-mounts/local-media/plan"))
        .json(&json!({
            "caller": ProjectAccessCaller {
                principal_id: "a".to_string(),
                project_id: Some("alpha".to_string()),
                verified: true,
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(plan_ok["access_decision"]["decision"], "auto_granted");
    assert_eq!(plan_ok["read_only"], true);

    let mcp_plan = http
        .post(format!("{base}/mcp"))
        .bearer_auth("reader")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": TOOL_EXTERNAL_MOUNT_PLAN,
                "arguments": { "mount_id": "fd-plex" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_plan.status(), StatusCode::OK);
    let mcp_plan_body: serde_json::Value = mcp_plan.json().await.unwrap();
    assert_eq!(
        mcp_plan_body["result"]["structuredContent"]["access_decision"]["decision"],
        "auto_granted"
    );

    // 5. Local HostBind ls + stat + traversal rejection.
    let ls_resp: serde_json::Value = http
        .get(format!("{base}/v1/external-mounts/local-media/ls"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ls_resp["entries"][0]["name"], "sample.txt");

    let stat_bad = http
        .get(format!(
            "{base}/v1/external-mounts/local-media/stat?path=../secret"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(stat_bad.status(), StatusCode::BAD_REQUEST);

    let mcp_ls = http
        .post(format!("{base}/mcp"))
        .bearer_auth("reader")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": TOOL_EXTERNAL_MOUNT_LS,
                "arguments": { "mount_id": "local-media" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_ls.status(), StatusCode::OK);

    let mcp_stat = http
        .post(format!("{base}/mcp"))
        .bearer_auth("reader")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": TOOL_EXTERNAL_MOUNT_STAT,
                "arguments": { "mount_id": "local-media", "path": "sample.txt" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_stat.status(), StatusCode::OK);

    // 6. FileDeck proxy endpoints (/mounts, /ls, /stat).
    let fd_mounts: serde_json::Value = http
        .get(format!("{base}/v1/external-mounts/fd-plex/mounts"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fd_mounts[0]["label"], "plex");

    let fd_ls: serde_json::Value = http
        .get(format!("{base}/v1/external-mounts/fd-plex/ls"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fd_ls["entries"][0]["name"], "film.mkv");

    let fd_stat: serde_json::Value = http
        .get(format!(
            "{base}/v1/external-mounts/fd-plex/stat?path=film.mkv"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fd_stat["size"], 2048);

    // 7. Delete mount.
    let del_resp = http
        .delete(format!("{base}/v1/external-mounts/local-media"))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::OK);

    fd_task.await.unwrap();
    let _ = shutdown_tx.send(());
    handle.await.unwrap();
    let _ = std::fs::remove_dir_all(&root);
}
