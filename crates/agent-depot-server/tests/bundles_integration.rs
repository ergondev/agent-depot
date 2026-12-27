use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use agent_depot::{
    BundleKind, BundleManifest, Config, DepotClient, DepotGrpcClient, DepotHttpClient,
    EmbeddedDepotClient, McpConfig, McpRole, McpTokenPolicy, MirrorSyncParams, RepoId,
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
            "agent-depot-bundles-{prefix}-{}-{id}",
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

fn run_git(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-c")
        .arg("safe.directory=*")
        .current_dir(cwd)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} in {} failed: {}",
        args,
        cwd.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_upstream_repo(dir: &Path) -> String {
    std::fs::create_dir_all(dir).expect("create upstream dir");
    run_git(dir, &["init", "-b", "main"]);
    run_git(dir, &["config", "user.email", "test@example.org"]);
    run_git(dir, &["config", "user.name", "Depot Test"]);
    std::fs::write(dir.join("README.md"), "# bundle demo\n").expect("write readme");
    run_git(dir, &["add", "README.md"]);
    run_git(dir, &["commit", "-m", "initial commit"]);
    format!("file://{}", dir.display())
}

fn add_commit(dir: &Path, filename: &str, content: &str) -> String {
    std::fs::write(dir.join(filename), content).expect("write file");
    run_git(dir, &["add", filename]);
    run_git(dir, &["commit", "-m", &format!("add {filename}")]);
    run_git(dir, &["rev-parse", "HEAD"])
}

fn test_config(root: &Path, max_chain: usize, mcp: McpConfig) -> Config {
    let mut cfg = Config::default();
    cfg.node.id = "bundles-test-node".to_string();
    cfg.server.http_bind = "127.0.0.1:0".parse().unwrap();
    cfg.server.grpc_bind = "127.0.0.1:0".parse().unwrap();
    cfg.storage.data_dir = root.join("data");
    cfg.storage.mirrors_dir = root.join("mirrors");
    cfg.storage.worktrees_dir = root.join("worktrees");
    cfg.storage.icons_dir = root.join("icons");
    cfg.storage.cache_dir = root.join("cache");
    cfg.object_store.local_dir = Some(root.join("objects"));
    cfg.sync.bundles_enabled = true;
    cfg.sync.bundle_max_chain_length = max_chain;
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
    )
    .with_bundles(state.bundles().clone());

    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        server
            .serve_with_shutdown(async {
                let _ = rx.await;
            })
            .await
    });

    let client = Client::new();
    for _ in 0..50 {
        if let Ok(r) = client.get(format!("{http_url}/readyz")).send().await
            && r.status() == StatusCode::OK
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    (http_url, grpc_url, embedded, tx, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bundle_chain_base_incremental_ini_clone_and_noop() {
    let tmp = TempDir::new("chain");
    let upstream = tmp.path().join("upstream");
    let upstream_url = init_upstream_repo(&upstream);

    let (http_url, grpc_url, embedded, tx, handle) =
        start_server(test_config(tmp.path(), 5, McpConfig::default())).await;
    let http_client = DepotHttpClient::new(&http_url);
    let grpc_client = DepotGrpcClient::connect(&grpc_url).await.unwrap();
    let reqwest_client = Client::new();

    // Seed the mirror.
    embedded
        .sync_mirror(&MirrorSyncParams {
            forge: Some("git".to_string()),
            org: "acme".to_string(),
            repo: "demo".to_string(),
            upstream_url: Some(upstream_url.clone()),
            force: false,
        })
        .await
        .expect("initial mirror sync");

    // 1. First bundle is a Base bundle with creationToken = 1.
    let m1 = DepotClient::generate_bundle(&http_client, "acme", "demo", false)
        .await
        .expect("generate base bundle");
    assert_eq!(m1.version, 1);
    assert_eq!(m1.heuristic, "creationToken");
    assert_eq!(m1.bundles.len(), 1);
    assert_eq!(m1.bundles[0].kind, BundleKind::Base);
    assert_eq!(m1.bundles[0].creation_token, 1);

    // Calling generate again with no new commits returns the same manifest cleanly (no empty bundle).
    let m1_noop = DepotClient::generate_bundle(&grpc_client, "acme", "demo", false)
        .await
        .expect("noop generate");
    assert_eq!(m1_noop.bundles.len(), 1);
    assert_eq!(m1_noop.bundles[0].id, m1.bundles[0].id);

    // 2. Add a new commit on upstream, sync mirror, generate incremental bundle.
    let latest_sha = add_commit(&upstream, "feature.txt", "hello incremental\n");
    embedded
        .sync_mirror(&MirrorSyncParams {
            forge: Some("git".to_string()),
            org: "acme".to_string(),
            repo: "demo".to_string(),
            upstream_url: None,
            force: true,
        })
        .await
        .expect("second mirror sync");

    let m2 = DepotClient::generate_bundle(&http_client, "acme", "demo", false)
        .await
        .expect("generate incremental bundle");
    assert_eq!(m2.bundles.len(), 2);
    assert_eq!(m2.bundles[0].kind, BundleKind::Base);
    assert_eq!(m2.bundles[0].creation_token, 1);
    assert_eq!(m2.bundles[1].kind, BundleKind::Incremental);
    assert_eq!(m2.bundles[1].creation_token, 2);

    // 3. GET /v1/bundles/{org}/{repo}/manifest returns Git INI by default.
    let ini = http_client
        .get_bundle_list_ini("acme", "demo")
        .await
        .expect("fetch INI manifest");
    assert!(ini.contains("[bundle]"), "expected [bundle] header: {ini}");
    assert!(ini.contains("version = 1"), "expected version = 1: {ini}");
    assert!(ini.contains("mode = all"), "expected mode = all: {ini}");
    assert!(
        ini.contains("heuristic = creationToken"),
        "expected creationToken heuristic: {ini}"
    );
    assert!(
        ini.contains(&format!("[bundle \"{}\"]", m2.bundles[0].id)),
        "expected base bundle section: {ini}"
    );
    assert!(
        ini.contains(&format!("[bundle \"{}\"]", m2.bundles[1].id)),
        "expected incremental bundle section: {ini}"
    );

    // Accept: application/json returns JSON BundleManifest.
    let json_resp = reqwest_client
        .get(format!("{http_url}/v1/bundles/acme/demo/manifest"))
        .header("accept", "application/json")
        .send()
        .await
        .unwrap();
    assert_eq!(json_resp.status(), StatusCode::OK);
    let m2_json: BundleManifest = json_resp.json().await.unwrap();
    assert_eq!(m2_json.bundles.len(), 2);

    // 4. Streaming bundle endpoint returns octet-stream, ETag, and Content-Length.
    let b0_resp = reqwest_client
        .get(format!(
            "{http_url}/v1/bundles/acme/demo/{}",
            m2.bundles[0].id
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(b0_resp.status(), StatusCode::OK);
    assert_eq!(
        b0_resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/octet-stream")
    );
    assert_eq!(
        b0_resp.headers().get("etag").and_then(|v| v.to_str().ok()),
        Some(format!("\"{}\"", m2.bundles[0].sha256).as_str())
    );
    let b0_bytes = b0_resp.bytes().await.unwrap();
    assert_eq!(b0_bytes.len() as u64, m2.bundles[0].size_bytes);

    // Verify downloaded base bundle with real `git bundle verify`.
    let local_bundle = tmp.path().join("verify.bundle");
    std::fs::write(&local_bundle, &b0_bytes).unwrap();
    run_git(
        &upstream,
        &["bundle", "verify", local_bundle.to_str().unwrap()],
    );

    // 5. Real `git clone --bundle-uri=...` succeeds and checks out the latest commit!
    let dest = tmp.path().join("cloned-with-bundle-uri");
    let manifest_url = format!("{http_url}/v1/bundles/acme/demo/manifest");
    run_git(
        tmp.path(),
        &[
            "-c",
            "transfer.bundleURI=true",
            "clone",
            &format!("--bundle-uri={manifest_url}"),
            &upstream_url,
            dest.to_str().unwrap(),
        ],
    );
    let cloned_head = run_git(&dest, &["rev-parse", "HEAD"]);
    assert_eq!(cloned_head, latest_sha);
    assert!(dest.join("feature.txt").is_file());

    // 6. Metrics are exposed on /metrics.
    let metrics = http_client.metrics().await.unwrap();
    assert!(metrics.contains("agent_depot_bundles_generated_total"));
    assert!(metrics.contains("agent_depot_bundle_bytes_total"));

    let _ = tx.send(());
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn bundle_chain_compacts_when_max_chain_length_reached() {
    let tmp = TempDir::new("compact");
    let upstream = tmp.path().join("upstream");
    let upstream_url = init_upstream_repo(&upstream);

    // max_chain_length = 2: base (len 1) -> inc (len 2) -> next generate compacts to fresh base (len 1).
    let (http_url, _, embedded, tx, handle) =
        start_server(test_config(tmp.path(), 2, McpConfig::default())).await;
    let http_client = DepotHttpClient::new(&http_url);

    embedded
        .sync_mirror(&MirrorSyncParams {
            forge: Some("git".to_string()),
            org: "acme".to_string(),
            repo: "compact".to_string(),
            upstream_url: Some(upstream_url),
            force: false,
        })
        .await
        .unwrap();

    let m1 = DepotClient::generate_bundle(&http_client, "acme", "compact", false)
        .await
        .unwrap();
    assert_eq!(m1.bundles.len(), 1);
    assert_eq!(m1.bundles[0].kind, BundleKind::Base);

    add_commit(&upstream, "c2.txt", "two\n");
    embedded
        .sync_mirror(&MirrorSyncParams {
            forge: Some("git".to_string()),
            org: "acme".to_string(),
            repo: "compact".to_string(),
            upstream_url: None,
            force: true,
        })
        .await
        .unwrap();
    let m2 = DepotClient::generate_bundle(&http_client, "acme", "compact", false)
        .await
        .unwrap();
    assert_eq!(m2.bundles.len(), 2);
    assert_eq!(m2.bundles[1].kind, BundleKind::Incremental);

    add_commit(&upstream, "c3.txt", "three\n");
    embedded
        .sync_mirror(&MirrorSyncParams {
            forge: Some("git".to_string()),
            org: "acme".to_string(),
            repo: "compact".to_string(),
            upstream_url: None,
            force: true,
        })
        .await
        .unwrap();
    let m3 = DepotClient::generate_bundle(&http_client, "acme", "compact", false)
        .await
        .unwrap();
    assert_eq!(
        m3.bundles.len(),
        1,
        "chain should compact back into a single fresh base bundle"
    );
    assert_eq!(m3.bundles[0].kind, BundleKind::Base);
    assert_eq!(m3.bundles[0].creation_token, 1);

    let _ = tx.send(());
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn partial_clone_config_and_filter_blob_none_clone() {
    let tmp = TempDir::new("partial");
    let upstream = tmp.path().join("upstream");
    let upstream_url = init_upstream_repo(&upstream);

    let layout = agent_depot::MirrorLayout::new(tmp.path().join("mirrors"), tmp.path().join("wt"));
    let mirrors = agent_depot::MirrorManager::new(layout.clone());
    let repo_id = RepoId::new("git", "acme", "partial").unwrap();

    let status = mirrors.sync_repo(&repo_id, &upstream_url).await.unwrap();
    assert_eq!(
        run_git(
            &status.bare_path,
            &["config", "--get", "uploadpack.allowFilter"]
        ),
        "true"
    );
    assert_eq!(
        run_git(
            &status.bare_path,
            &["config", "--get", "uploadpack.allowAnySHA1InWant"]
        ),
        "true"
    );

    let dest = tmp.path().join("partial-dest");
    let mirror_url = format!("file://{}", status.bare_path.display());
    run_git(
        tmp.path(),
        &[
            "clone",
            "--filter=blob:none",
            &mirror_url,
            dest.to_str().unwrap(),
        ],
    );
    assert!(dest.join("README.md").is_file());
    assert_eq!(
        run_git(&dest, &["config", "--get", "remote.origin.promisor"]),
        "true"
    );
    assert_eq!(
        run_git(
            &dest,
            &["config", "--get", "remote.origin.partialclonefilter"]
        ),
        "blob:none"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_bundle_tools_enforce_acl() {
    let tmp = TempDir::new("mcp-acl");
    let upstream = tmp.path().join("upstream");
    let upstream_url = init_upstream_repo(&upstream);

    let mcp = McpConfig {
        enabled: true,
        acl_enabled: true,
        tokens: vec![
            McpTokenPolicy {
                token: "ro-token".to_string(),
                principal: "reader".to_string(),
                role: McpRole::ReadOnly,
                allowed_tools: vec![
                    "depot_generate_bundle".to_string(),
                    "depot_get_bundle_manifest".to_string(),
                ],
                allowed_repos: vec!["acme/demo".to_string()],
                project_id: None,
            },
            McpTokenPolicy {
                token: "rw-token".to_string(),
                principal: "writer".to_string(),
                role: McpRole::Write,
                allowed_tools: vec![
                    "depot_generate_bundle".to_string(),
                    "depot_get_bundle_manifest".to_string(),
                ],
                allowed_repos: vec!["acme/demo".to_string()],
                project_id: None,
            },
        ],
        ..McpConfig::default()
    };

    let (http_url, _, embedded, tx, handle) = start_server(test_config(tmp.path(), 5, mcp)).await;
    let client = Client::new();

    embedded
        .sync_mirror(&MirrorSyncParams {
            forge: Some("git".to_string()),
            org: "acme".to_string(),
            repo: "demo".to_string(),
            upstream_url: Some(upstream_url),
            force: false,
        })
        .await
        .unwrap();

    let call = |token: &str, name: &str, args: Value| {
        let client = client.clone();
        let url = format!("{http_url}/mcp");
        let token = token.to_string();
        let name = name.to_string();
        async move {
            client
                .post(url)
                .header("authorization", format!("Bearer {token}"))
                .json(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": { "name": name, "arguments": args }
                }))
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };

    // ReadOnly token cannot invoke depot_generate_bundle (denied with -32003).
    let ro_gen = call(
        "ro-token",
        "depot_generate_bundle",
        json!({ "org": "acme", "repo": "demo" }),
    )
    .await;
    assert_eq!(ro_gen["error"]["code"], -32003);

    // Write token can invoke depot_generate_bundle for allowed repo.
    let rw_gen = call(
        "rw-token",
        "depot_generate_bundle",
        json!({ "org": "acme", "repo": "demo" }),
    )
    .await;
    assert_eq!(rw_gen["result"]["isError"], false);
    assert_eq!(
        rw_gen["result"]["structuredContent"]["bundles"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // Write token is denied for a different repo outside allowed_repos.
    let rw_other = call(
        "rw-token",
        "depot_get_bundle_manifest",
        json!({ "org": "other", "repo": "secret" }),
    )
    .await;
    assert_eq!(rw_other["error"]["code"], -32003);

    // ReadOnly token can read manifest for allowed repo.
    let ro_get = call(
        "ro-token",
        "depot_get_bundle_manifest",
        json!({ "org": "acme", "repo": "demo" }),
    )
    .await;
    assert_eq!(ro_get["result"]["isError"], false);
    assert_eq!(ro_get["result"]["structuredContent"]["org"], "acme");

    let _ = tx.send(());
    handle.await.unwrap().unwrap();
}
