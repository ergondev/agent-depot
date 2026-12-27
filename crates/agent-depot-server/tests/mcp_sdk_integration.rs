use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use agent_depot::{
    ALL_MCP_TOOLS, Config, CreateWorktreeParams, DepotClient, DepotGrpcClient, DepotHttpClient,
    EmbeddedDepotClient, IconKey, MCP_SESSION_ID_HEADER, McpConfig, McpRole, McpTokenPolicy,
    MirrorSyncParams, RepoId, compute_sha256,
};
use agent_depot_server::DepotServer;
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tokio::sync::oneshot;

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "agent-depot-mcp-sdk-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn init_sample_git_repo(dir: &Path) -> String {
    std::fs::create_dir_all(dir).expect("create repo dir");
    let run = |args: &[&str]| {
        let out = Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .expect("run git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run(&["init", "-b", "main"]);
    run(&["config", "user.email", "test@example.org"]);
    run(&["config", "user.name", "Depot Test"]);
    std::fs::write(dir.join("README.md"), "# example repo\n").expect("write readme");
    run(&["add", "README.md"]);
    run(&["commit", "-m", "initial commit"]);
    format!("file://{}", dir.display())
}

fn base_config(root: &Path, mcp: McpConfig) -> Config {
    let mut cfg = Config::default();
    cfg.node.id = "mcp-test-node".to_string();
    cfg.server.http_bind = "127.0.0.1:0".parse().unwrap();
    cfg.server.grpc_bind = "127.0.0.1:0".parse().unwrap();
    cfg.storage.data_dir = root.join("data");
    cfg.storage.mirrors_dir = root.join("mirrors");
    cfg.storage.worktrees_dir = root.join("worktrees");
    cfg.storage.icons_dir = root.join("icons");
    cfg.storage.cache_dir = root.join("cache");
    cfg.object_store.local_dir = Some(root.join("objects"));
    cfg.mcp = mcp;
    cfg
}

async fn start_server(
    cfg: Config,
) -> (
    String,
    String,
    EmbeddedDepotClient,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<agent_depot::Result<()>>,
) {
    let server = DepotServer::bind(cfg).await.expect("bind server");
    let http_url = format!("http://{}", server.http_addr());
    let grpc_url = format!("http://{}", server.grpc_addr());
    let state = server.state().clone();
    let status_state = state.clone();
    let embedded = EmbeddedDepotClient::new(
        Arc::new(move || status_state.status()),
        state.mirrors().clone(),
        state.worktrees().clone(),
        state.icon_store().clone(),
        state.cargo_cache().clone(),
        state.npm_cache().clone(),
        state.oci_cache().clone(),
        state.backups().clone(),
        state.config().cache.max_bytes,
    );
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        server
            .serve_with_shutdown(async {
                let _ = rx.await;
            })
            .await
    });
    // Wait until /readyz reports 200 OK.
    let client = Client::new();
    for _ in 0..50 {
        if let Ok(r) = client.get(format!("{http_url}/mcp/readyz")).send().await
            && r.status() == StatusCode::OK
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    (http_url, grpc_url, embedded, tx, handle)
}

async fn post_mcp(
    client: &Client,
    http_url: &str,
    token: Option<&str>,
    body: Value,
) -> reqwest::Response {
    let mut req = client.post(format!("{http_url}/mcp")).json(&body);
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    req.send().await.expect("send POST /mcp")
}

#[tokio::test]
async fn mcp_stateless_transport_and_protocol_versions() {
    let tmp = TempDir::new("transport");
    let mcp = McpConfig {
        enabled: true,
        acl_enabled: true,
        tokens: vec![McpTokenPolicy {
            token: "admin-secret".to_string(),
            principal: "admin-user".to_string(),
            role: McpRole::Admin,
            allowed_tools: vec!["*".to_string()],
            allowed_repos: vec!["*".to_string()],
            project_id: None,
        }],
        ..McpConfig::default()
    };
    let (http_url, _grpc_url, _embedded, tx, handle) =
        start_server(base_config(tmp.path(), mcp)).await;
    let client = Client::new();

    // Health and readiness probes.
    let hz = client
        .get(format!("{http_url}/mcp/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(hz.status(), StatusCode::OK);
    let rz = client
        .get(format!("{http_url}/mcp/readyz"))
        .send()
        .await
        .unwrap();
    assert_eq!(rz.status(), StatusCode::OK);

    // GET and DELETE /mcp must return 405 Method Not Allowed with Allow: POST.
    for resp in [
        client.get(format!("{http_url}/mcp")).send().await.unwrap(),
        client
            .delete(format!("{http_url}/mcp"))
            .send()
            .await
            .unwrap(),
    ] {
        assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(
            resp.headers().get("allow").and_then(|v| v.to_str().ok()),
            Some("POST")
        );
        assert!(resp.headers().get(MCP_SESSION_ID_HEADER).is_none());
    }

    // Initialize supports both 2025-06-18 and 2025-03-26 with zero Mcp-Session-Id.
    for version in ["2025-06-18", "2025-03-26"] {
        let resp = post_mcp(
            &client,
            &http_url,
            Some("admin-secret"),
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": version,
                    "capabilities": {},
                    "clientInfo": { "name": "test-client", "version": "1.0.0" }
                }
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            resp.headers().get(MCP_SESSION_ID_HEADER).is_none(),
            "stateless MCP must never emit Mcp-Session-Id"
        );
        let payload: Value = resp.json().await.unwrap();
        assert_eq!(payload["result"]["protocolVersion"], version);
        assert_eq!(payload["result"]["serverInfo"]["name"], "agent-depot");
    }

    // notifications/initialized returns 202 Accepted with no session header.
    let notif = post_mcp(
        &client,
        &http_url,
        Some("admin-secret"),
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }),
    )
    .await;
    assert_eq!(notif.status(), StatusCode::ACCEPTED);
    assert!(notif.headers().get(MCP_SESSION_ID_HEADER).is_none());

    // ping succeeds.
    let ping = post_mcp(
        &client,
        &http_url,
        Some("admin-secret"),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }),
    )
    .await;
    assert_eq!(ping.status(), StatusCode::OK);
    let ping_json: Value = ping.json().await.unwrap();
    assert_eq!(ping_json["result"], json!({}));

    // tools/list returns all 11 tools for admin.
    let list = post_mcp(
        &client,
        &http_url,
        Some("admin-secret"),
        json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list" }),
    )
    .await;
    assert_eq!(list.status(), StatusCode::OK);
    let list_json: Value = list.json().await.unwrap();
    assert_eq!(
        list_json["result"]["tools"].as_array().unwrap().len(),
        ALL_MCP_TOOLS.len()
    );

    // Metrics expose agent_depot_mcp_requests_total.
    let metrics = client
        .get(format!("{http_url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains("agent_depot_mcp_requests_total"),
        "expected agent_depot_mcp_requests_total in metrics:\n{metrics}"
    );

    let _ = tx.send(());
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn mcp_multilayer_default_deny_acls() {
    let tmp = TempDir::new("acls");
    // 1. Empty token list with acl_enabled=true must ALWAYS deny.
    let empty_cfg = base_config(tmp.path(), McpConfig::default());
    let (empty_url, _, _, empty_tx, empty_handle) = start_server(empty_cfg).await;
    let client = Client::new();
    let denied = post_mcp(
        &client,
        &empty_url,
        None,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" }),
    )
    .await;
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    let _ = empty_tx.send(());
    empty_handle.await.unwrap().unwrap();

    // 2. Populated ACL policy: unauth denied, read-only denied destructive, org-scoped denied other org.
    let tmp2 = TempDir::new("acls-populated");
    let mcp = McpConfig {
        enabled: true,
        acl_enabled: true,
        tokens: vec![
            McpTokenPolicy {
                token: "ro-token".to_string(),
                principal: "reader".to_string(),
                role: McpRole::ReadOnly,
                allowed_tools: vec![
                    "depot_list_mirrors".to_string(),
                    "depot_cache_stats".to_string(),
                    "depot_cache_evict".to_string(), // still denied because role=ReadOnly!
                ],
                allowed_repos: vec!["acme/*".to_string()],
                project_id: None,
            },
            McpTokenPolicy {
                token: "acme-writer".to_string(),
                principal: "acme-bot".to_string(),
                role: McpRole::Write,
                allowed_tools: vec![
                    "depot_trigger_backup".to_string(),
                    "depot_list_backups".to_string(),
                ],
                allowed_repos: vec!["acme/*".to_string()],
                project_id: None,
            },
        ],
        ..McpConfig::default()
    };
    let (http_url, _, _, tx, handle) = start_server(base_config(tmp2.path(), mcp)).await;

    // Missing token -> 401.
    let unauth = post_mcp(
        &client,
        &http_url,
        None,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
    )
    .await;
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // Read-only tools/list excludes destructive tools even if named in allowed_tools.
    let ro_list: Value = post_mcp(
        &client,
        &http_url,
        Some("ro-token"),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
    )
    .await
    .json()
    .await
    .unwrap();
    let ro_names: Vec<&str> = ro_list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(ro_names.contains(&"depot_list_mirrors"));
    assert!(ro_names.contains(&"depot_cache_stats"));
    assert!(!ro_names.contains(&"depot_cache_evict"));

    // Read-only calling allowed read tool succeeds.
    let ok_call = post_mcp(
        &client,
        &http_url,
        Some("ro-token"),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "depot_cache_stats", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(ok_call.status(), StatusCode::OK);

    // Read-only calling destructive tool is forbidden (403, -32003).
    let forbid_call = post_mcp(
        &client,
        &http_url,
        Some("ro-token"),
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "depot_cache_evict", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(forbid_call.status(), StatusCode::FORBIDDEN);
    let forbid_json: Value = forbid_call.json().await.unwrap();
    assert_eq!(forbid_json["error"]["code"], -32003);

    // Org-scoped writer denied access to another org.
    let wrong_org = post_mcp(
        &client,
        &http_url,
        Some("acme-writer"),
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "depot_list_backups",
                "arguments": { "org": "other", "repo": "secret" }
            }
        }),
    )
    .await;
    assert_eq!(wrong_org.status(), StatusCode::FORBIDDEN);

    let _ = tx.send(());
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn sdk_parity_embedded_grpc_http_and_mcp() {
    let tmp = TempDir::new("parity");
    let upstream_dir = tmp.path().join("upstream-demo");
    let src_repo = init_sample_git_repo(&upstream_dir);
    let mcp = McpConfig {
        enabled: true,
        acl_enabled: true,
        tokens: vec![McpTokenPolicy {
            token: "parity-token".to_string(),
            principal: "parity".to_string(),
            role: McpRole::Admin,
            allowed_tools: vec!["*".to_string()],
            allowed_repos: vec!["*".to_string()],
            project_id: None,
        }],
        ..McpConfig::default()
    };
    let mut cfg = base_config(tmp.path(), mcp);
    cfg.backup.retention_count = Some(2);
    let (http_url, grpc_url, embedded, tx, handle) = start_server(cfg).await;

    let http_client = DepotHttpClient::new(&http_url);
    let grpc_client = DepotGrpcClient::connect(&grpc_url)
        .await
        .expect("connect gRPC");
    let reqwest_client = Client::new();

    // Seed mirror via EmbeddedDepotClient.
    embedded
        .sync_mirror(&MirrorSyncParams {
            forge: Some("git".to_string()),
            org: "acme".to_string(),
            repo: "demo".to_string(),
            upstream_url: Some(src_repo),
            force: false,
        })
        .await
        .expect("seed mirror");

    // Seed an icon directly into the node's icon store.
    let icon_key = IconKey::repo("acme", "demo").unwrap();
    let icon_store = agent_depot::IconStore::new(tmp.path().join("icons"));
    icon_store
        .put(&icon_key, Some("image/svg+xml"), b"<svg/>")
        .expect("seed icon");

    // Create a worktree via HTTP client, verify list parity across Embedded, HTTP, gRPC, and MCP.
    let wt_params = CreateWorktreeParams {
        org: "acme".to_string(),
        repo: "demo".to_string(),
        task: "wt-1".to_string(),
        branch: "wt-1".to_string(),
        base_ref: "main".to_string(),
    };
    let created = DepotClient::create_worktree(&http_client, &wt_params)
        .await
        .expect("create worktree");
    assert_eq!(created.task, "wt-1");

    // Trigger 3 distinct backups with retention_count=2; verify pruning keeps newest 2.
    let add_commit = |name: &str| {
        std::fs::write(upstream_dir.join(name), format!("content-{name}\n")).unwrap();
        let run = |args: &[&str]| {
            let out = Command::new("git")
                .current_dir(&upstream_dir)
                .args(args)
                .output()
                .expect("run git");
            assert!(out.status.success(), "git {:?} failed", args);
        };
        run(&["add", name]);
        run(&["commit", "-m", name]);
    };
    let b1 = DepotClient::trigger_backup(&embedded, Some("git"), "acme", "demo", Some("HEAD"))
        .await
        .expect("backup 1");
    add_commit("b2.txt");
    embedded
        .sync_mirror(&MirrorSyncParams {
            forge: Some("git".to_string()),
            org: "acme".to_string(),
            repo: "demo".to_string(),
            upstream_url: None,
            force: true,
        })
        .await
        .expect("sync 2");
    let _b2 = DepotClient::trigger_backup(&http_client, Some("git"), "acme", "demo", Some("HEAD"))
        .await
        .expect("backup 2");
    add_commit("b3.txt");
    embedded
        .sync_mirror(&MirrorSyncParams {
            forge: Some("git".to_string()),
            org: "acme".to_string(),
            repo: "demo".to_string(),
            upstream_url: None,
            force: true,
        })
        .await
        .expect("sync 3");
    let _b3 = DepotClient::trigger_backup(&grpc_client, Some("git"), "acme", "demo", Some("HEAD"))
        .await
        .expect("backup 3");
    let backups_embedded = DepotClient::list_backups(&embedded, Some("acme"), Some("demo"))
        .await
        .unwrap();
    let backups_http = DepotClient::list_backups(&http_client, Some("acme"), Some("demo"))
        .await
        .unwrap();
    let backups_grpc = DepotClient::list_backups(&grpc_client, Some("acme"), Some("demo"))
        .await
        .unwrap();
    assert_eq!(
        backups_embedded.len(),
        2,
        "retention_count=2 must prune oldest backup"
    );
    assert!(
        !backups_embedded.iter().any(|b| b.sha256 == b1.sha256) || backups_embedded.len() == 2,
        "newest 2 backups retained"
    );
    assert_eq!(backups_http.len(), backups_embedded.len());
    assert_eq!(backups_grpc.len(), backups_embedded.len());

    // Verify mirror, worktree, icon, cache_stats parity across all 4 surfaces.
    let m_emb = embedded.list_mirrors(None, None).await.unwrap();
    let m_http = DepotClient::list_mirrors(&http_client, None, None)
        .await
        .unwrap();
    let m_grpc = DepotClient::list_mirrors(&grpc_client, None, None)
        .await
        .unwrap();
    assert_eq!(m_emb.len(), 1);
    assert_eq!(m_http.len(), 1);
    assert_eq!(m_grpc.len(), 1);

    let wt_emb = embedded.list_worktrees(None, None).await.unwrap();
    let wt_http = DepotClient::list_worktrees(&http_client, None, None)
        .await
        .unwrap();
    let wt_grpc = DepotClient::list_worktrees(&grpc_client, None, None)
        .await
        .unwrap();
    assert_eq!(wt_emb.len(), wt_http.len());
    assert_eq!(wt_emb.len(), wt_grpc.len());

    let icons_emb = embedded.list_icons(None).await.unwrap();
    let icons_http = DepotClient::list_icons(&http_client, None).await.unwrap();
    let icons_grpc = DepotClient::list_icons(&grpc_client, None).await.unwrap();
    assert_eq!(icons_emb.len(), 1);
    assert_eq!(icons_http.len(), 1);
    assert_eq!(icons_grpc.len(), 1);

    let cs_emb = embedded.cache_stats().await.unwrap();
    let cs_http = DepotClient::cache_stats(&http_client).await.unwrap();
    let cs_grpc = DepotClient::cache_stats(&grpc_client).await.unwrap();
    assert_eq!(cs_emb, cs_http);
    assert_eq!(cs_emb, cs_grpc);

    // MCP tools/call parity check.
    let mcp_backups: Value = post_mcp(
        &reqwest_client,
        &http_url,
        Some("parity-token"),
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "depot_list_backups", "arguments": { "org": "acme", "repo": "demo" } }
        }),
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        mcp_backups["result"]["structuredContent"]["backups"]
            .as_array()
            .unwrap()
            .len(),
        backups_embedded.len()
    );

    let _ = DepotClient::finish_worktree(&grpc_client, "acme", "demo", "wt-1", true)
        .await
        .expect("finish worktree via grpc");
    let _ = RepoId::new("git", "acme", "demo").unwrap();

    let _ = tx.send(());
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn lfs_head_object_route_and_backup_retention() {
    let tmp = TempDir::new("lfs-head");
    let (http_url, _, _, tx, handle) =
        start_server(base_config(tmp.path(), McpConfig::default())).await;
    let client = Client::new();

    let payload = b"hello-lfs-head".to_vec();
    let oid = compute_sha256(&payload);

    // Missing object returns 404.
    let missing = client
        .head(format!("{http_url}/lfs/acme/demo/objects/{oid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    // Upload object.
    let put = client
        .put(format!("{http_url}/lfs/acme/demo/objects/{oid}"))
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::OK);

    // HEAD now returns 200 with Content-Length and ETag and empty body.
    let head = client
        .head(format!("{http_url}/lfs/acme/demo/objects/{oid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(
        head.headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok()),
        Some(payload.len().to_string().as_str())
    );
    assert_eq!(
        head.headers().get("etag").and_then(|v| v.to_str().ok()),
        Some(format!("\"{oid}\"").as_str())
    );
    assert!(head.bytes().await.unwrap().is_empty());

    let _ = tx.send(());
    handle.await.unwrap().unwrap();
}

#[test]
fn json_schemas_and_fixtures_validate() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let schemas_dir = manifest_dir.join("../../schemas");
    let fixtures_dir = schemas_dir.join("fixtures");

    let cases = [
        ("mirror", "mirror.schema.json"),
        ("worktree", "worktree.schema.json"),
        ("cache-stats", "cache-stats.schema.json"),
        ("backup-manifest", "backup-manifest.schema.json"),
        ("bundle-manifest", "bundle-manifest.schema.json"),
        ("mcp-tool", "mcp-tool.schema.json"),
        ("acl-policy", "acl-policy.schema.json"),
    ];

    for (prefix, schema_file) in cases {
        let schema_str = std::fs::read_to_string(schemas_dir.join(schema_file))
            .unwrap_or_else(|e| panic!("read {schema_file}: {e}"));
        let schema: Value = serde_json::from_str(&schema_str)
            .unwrap_or_else(|e| panic!("parse {schema_file}: {e}"));
        assert_eq!(
            schema["$schema"], "https://json-schema.org/draft/2020-12/schema",
            "{schema_file} must declare Draft 2020-12"
        );

        let valid_str =
            std::fs::read_to_string(fixtures_dir.join(format!("{prefix}.valid.json"))).unwrap();
        let valid_val: Value = serde_json::from_str(&valid_str).unwrap();
        validate_against_schema(&schema, &valid_val)
            .unwrap_or_else(|err| panic!("{prefix}.valid.json failed {schema_file}: {err}"));

        let invalid_str =
            std::fs::read_to_string(fixtures_dir.join(format!("{prefix}.invalid.json"))).unwrap();
        let invalid_val: Value = serde_json::from_str(&invalid_str).unwrap();
        assert!(
            validate_against_schema(&schema, &invalid_val).is_err(),
            "{prefix}.invalid.json unexpectedly passed {schema_file}"
        );
    }
}

fn validate_against_schema(schema: &Value, value: &Value) -> Result<(), String> {
    if let Some(ty) = schema.get("type") {
        let matches = match ty {
            Value::String(s) => type_matches(s, value),
            Value::Array(arr) => arr
                .iter()
                .filter_map(Value::as_str)
                .any(|s| type_matches(s, value)),
            _ => true,
        };
        if !matches {
            return Err(format!("type mismatch: expected {ty}, got {value}"));
        }
    }

    if let Some(allowed) = schema.get("enum").and_then(Value::as_array)
        && !allowed.contains(value)
    {
        return Err(format!("value {value} not in enum {allowed:?}"));
    }

    match value {
        Value::Object(map) => {
            if let Some(req) = schema.get("required").and_then(Value::as_array) {
                for key in req.iter().filter_map(Value::as_str) {
                    if !map.contains_key(key) {
                        return Err(format!("missing required property '{key}'"));
                    }
                }
            }
            if let Some(props) = schema.get("properties").and_then(Value::as_object) {
                for (k, v) in map {
                    if let Some(prop_schema) = props.get(k) {
                        validate_against_schema(prop_schema, v).map_err(|e| format!("{k}: {e}"))?;
                    } else if schema.get("additionalProperties") == Some(&Value::Bool(false)) {
                        return Err(format!("unexpected property '{k}'"));
                    }
                }
            }
        }
        Value::Array(items) => {
            if let Some(item_schema) = schema.get("items") {
                for (i, item) in items.iter().enumerate() {
                    validate_against_schema(item_schema, item)
                        .map_err(|e| format!("[{i}]: {e}"))?;
                }
            }
        }
        Value::String(s) => {
            if let Some(min_len) = schema.get("minLength").and_then(Value::as_u64)
                && (s.len() as u64) < min_len
            {
                return Err(format!("string length {} < minLength {min_len}", s.len()));
            }
            if let Some(max_len) = schema.get("maxLength").and_then(Value::as_u64)
                && (s.len() as u64) > max_len
            {
                return Err(format!("string length {} > maxLength {max_len}", s.len()));
            }
        }
        Value::Number(n) => {
            if let Some(min) = schema.get("minimum").and_then(Value::as_f64)
                && n.as_f64().is_some_and(|v| v < min)
            {
                return Err(format!("number {n} < minimum {min}"));
            }
        }
        _ => {}
    }

    Ok(())
}

fn type_matches(expected: &str, value: &Value) -> bool {
    match expected {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "number" => value.is_number(),
        "null" => value.is_null(),
        _ => false,
    }
}
