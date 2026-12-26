use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_depot::{
    Config, Forge, GitHubAppConfig, GitHubForge, GitLabConfig, GitLabForge, RepoId, SyncMode,
    inject_url_credentials, redact_url_credentials,
};
use agent_depot_server::DepotServer;
use agent_depot_server::reconciler::{ReconcileQueue, ReconcileTrigger};
use agent_depot_server::webhooks::WebhookRegistry;
use axum::extract::Path as AxumPath;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(prefix: &str) -> Self {
        let seq = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "agent-depot-live-{prefix}-{}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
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

fn run_git(cwd: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "Test Author")
        .env("GIT_AUTHOR_EMAIL", "test@example.org")
        .env("GIT_COMMITTER_NAME", "Test Committer")
        .env("GIT_COMMITTER_EMAIL", "test@example.org")
        .env("GIT_AUTHOR_DATE", "1700000000 +0000")
        .env("GIT_COMMITTER_DATE", "1700000000 +0000")
        .output()
        .expect("spawn git");
    assert!(
        output.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn init_upstream_with_favicon(root: &Path, name: &str, svg: &str) -> (PathBuf, String) {
    let repo_dir = root.join(name);
    std::fs::create_dir_all(&repo_dir).expect("create upstream repo");
    run_git(&repo_dir, &["init", "-b", "main"]);
    std::fs::write(repo_dir.join("README.md"), "hello v1\n").expect("write README");
    std::fs::write(repo_dir.join("favicon.svg"), svg).expect("write favicon");
    run_git(&repo_dir, &["add", "README.md", "favicon.svg"]);
    run_git(&repo_dir, &["commit", "-m", "initial commit"]);
    let sha = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    (repo_dir, sha)
}

fn commit_favicon_update(repo_dir: &Path, readme: &str, svg: &str) -> String {
    std::fs::write(repo_dir.join("README.md"), readme).expect("write README");
    std::fs::write(repo_dir.join("favicon.svg"), svg).expect("write favicon");
    run_git(repo_dir, &["add", "README.md", "favicon.svg"]);
    run_git(repo_dir, &["commit", "-m", "update readme and favicon"]);
    run_git(repo_dir, &["rev-parse", "HEAD"])
}

fn test_config(root: &Path, node_id: &str) -> Config {
    let mut cfg = Config::default();
    cfg.node.id = node_id.to_string();
    cfg.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.storage.data_dir = root.join("data");
    cfg.storage.mirrors_dir = root.join("mirrors");
    cfg.storage.worktrees_dir = root.join("worktrees");
    cfg.storage.icons_dir = root.join("icons");
    cfg.storage.cache_dir = root.join("cache");
    cfg.sync.reconcile_interval_seconds = 3600;
    cfg.sync.reconcile_jitter_seconds = 0;
    cfg
}

async fn spawn_mock_server(router: Router) -> (String, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("mock local_addr");
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await;
    });
    (format!("http://{addr}"), tx)
}

#[tokio::test]
async fn signed_github_push_webhook_syncs_mirror_base_favicon_and_metrics() {
    let root = TestDir::new("webhook-live");
    let svg_v1 = r#"<svg xmlns="http://www.w3.org/2000/svg"><circle r="4"/></svg>"#;
    let svg_v2 = r#"<svg xmlns="http://www.w3.org/2000/svg"><rect width="8" height="8"/></svg>"#;
    let (upstream_dir, sha1) = init_upstream_with_favicon(root.path(), "upstream-demo", svg_v1);
    let clone_url = upstream_dir.to_str().unwrap().to_string();

    let mock_router = Router::new().route(
        "/repos/{owner}/{repo}",
        get(move |AxumPath((owner, repo)): AxumPath<(String, String)>| {
            let url = clone_url.clone();
            async move {
                Json(json!({
                    "name": repo,
                    "owner": { "login": owner },
                    "clone_url": url,
                    "default_branch": "main",
                    "archived": false,
                    "private": false
                }))
            }
        }),
    );
    let (mock_url, mock_shutdown) = spawn_mock_server(mock_router).await;

    let webhook_secret = "live-webhook-secret";
    let github_forge = Arc::new(GitHubForge::new(GitHubAppConfig {
        name: "github".to_string(),
        api_url: mock_url,
        ..GitHubAppConfig::default()
    }));
    let registry =
        WebhookRegistry::default().with_github(github_forge, Some(webhook_secret.to_string()));

    let cfg = test_config(root.path(), "live-reconcile-node");
    let queue_dir = cfg.storage.queue_dir();
    let queue = ReconcileQueue::open_persistent(&queue_dir).expect("open persistent queue");
    let server = DepotServer::bind_with_live_reconciler(cfg, registry, queue)
        .await
        .expect("bind live server");

    let http_url = format!("http://{}", server.http_addr());
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .serve_with_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    tokio::task::yield_now().await;
    let client = reqwest::Client::new();

    // 1. Send signed push webhook -> live reconciler clones bare mirror, updates .base, ingests favicon.svg.
    let push_v1 = serde_json::to_vec(&json!({
        "ref": "refs/heads/main",
        "after": sha1,
        "repository": { "full_name": "ergondev/live-demo" }
    }))
    .unwrap();
    let sig_v1 = GitHubForge::sign_payload(webhook_secret, &push_v1).unwrap();
    let resp = client
        .post(format!("{http_url}/webhooks/github"))
        .header("X-GitHub-Event", "push")
        .header("X-GitHub-Delivery", "del-1")
        .header("X-Hub-Signature-256", sig_v1)
        .body(push_v1)
        .send()
        .await
        .expect("send push v1");
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    let base_path = root.path().join("worktrees/ergondev/.base/live-demo");
    let bare_path = root.path().join("mirrors/ergondev/live-demo");

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let icon_resp = client
                .get(format!("{http_url}/v1/icons/ergondev/live-demo"))
                .send()
                .await;
            if let Ok(r) = icon_resp
                && r.status() == StatusCode::OK
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("live reconciler synced mirror and ingested favicon v1");

    assert!(bare_path.join("HEAD").is_file());
    assert_eq!(run_git(&base_path, &["rev-parse", "HEAD"]), sha1);

    let icon_v1 = client
        .get(format!("{http_url}/v1/icons/ergondev/live-demo"))
        .send()
        .await
        .unwrap();
    assert_eq!(icon_v1.status(), StatusCode::OK);
    assert_eq!(
        icon_v1.headers().get("content-type").unwrap(),
        "image/svg+xml"
    );
    assert_eq!(icon_v1.text().await.unwrap(), svg_v1);

    // 2. Push a new commit with updated favicon.svg and verify mirror, .base, and icon update automatically.
    let sha2 = commit_favicon_update(&upstream_dir, "hello v2\n", svg_v2);
    let push_v2 = serde_json::to_vec(&json!({
        "ref": "refs/heads/main",
        "after": sha2,
        "repository": { "full_name": "ergondev/live-demo" }
    }))
    .unwrap();
    let sig_v2 = GitHubForge::sign_payload(webhook_secret, &push_v2).unwrap();
    let resp = client
        .post(format!("{http_url}/webhooks/github"))
        .header("X-GitHub-Event", "push")
        .header("X-GitHub-Delivery", "del-2")
        .header("X-Hub-Signature-256", sig_v2)
        .body(push_v2)
        .send()
        .await
        .expect("send push v2");
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(r) = client
                .get(format!("{http_url}/v1/icons/ergondev/live-demo"))
                .send()
                .await
                && r.status() == StatusCode::OK
                && r.text().await.unwrap_or_default() == svg_v2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("live reconciler updated mirror and favicon v2");

    assert_eq!(run_git(&base_path, &["rev-parse", "HEAD"]), sha2);

    let metrics_text = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(resp) = client.get(format!("{http_url}/metrics")).send().await
                && let Ok(text) = resp.text().await
                && text.contains(
                    "agent_depot_reconcile_runs_total{result=\"ok\",trigger=\"webhook\"} 2",
                )
            {
                break text;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("reconciler metrics updated after second webhook");
    assert!(metrics_text.contains("agent_depot_webhooks_total{event=\"push\",forge=\"github\"} 2"));
    assert!(
        metrics_text
            .contains("agent_depot_reconcile_runs_total{result=\"ok\",trigger=\"webhook\"} 2")
    );
    assert!(metrics_text.contains(
        "agent_depot_mirror_sync_total{org=\"ergondev\",repo=\"live-demo\",result=\"success\"} 2"
    ));
    assert!(metrics_text.contains("agent_depot_mirrors_managed 1"));
    assert!(metrics_text.contains("agent_depot_icons_stored 1"));

    let _ = mock_shutdown.send(());
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), server_task)
        .await
        .expect("server stopped promptly")
        .expect("join")
        .expect("clean exit");
}

#[tokio::test]
async fn mock_github_app_jwt_exchange_and_github_gitlab_org_discovery() {
    let key_dir = TestDir::new("rsa-key");
    let key_path = key_dir.path().join("app.pem");
    let status = Command::new("openssl")
        .args([
            "genpkey",
            "-algorithm",
            "RSA",
            "-pkeyopt",
            "rsa_keygen_bits:2048",
            "-out",
            key_path.to_str().unwrap(),
        ])
        .status()
        .expect("run openssl genpkey");
    assert!(status.success(), "openssl genpkey failed");
    let pem = std::fs::read_to_string(&key_path).expect("read generated PEM");

    let captured_jwt = Arc::new(Mutex::new(None::<String>));
    let jwt_slot = captured_jwt.clone();

    let mock_router = Router::new()
        .route(
            "/app/installations/{installation_id}/access_tokens",
            post(move |headers: HeaderMap| {
                let slot = jwt_slot.clone();
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    let jwt = auth.strip_prefix("Bearer ").unwrap_or_default().to_string();
                    *slot.lock().unwrap() = Some(jwt);
                    (
                        StatusCode::CREATED,
                        Json(json!({
                            "token": "ghs_mock_installation_token",
                            "expires_at": "2099-01-01T00:00:00Z"
                        })),
                    )
                }
            }),
        )
        .route(
            "/orgs/{org}/repos",
            get(|headers: HeaderMap| async move {
                let auth = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default();
                if auth != "Bearer ghs_mock_installation_token" {
                    return (StatusCode::UNAUTHORIZED, Json(json!({"error": "bad token"})))
                        .into_response();
                }
                (
                    StatusCode::OK,
                    Json(json!([
                        {
                            "name": "public-repo",
                            "owner": { "login": "ergondev" },
                            "clone_url": "https://github.com/ergondev/public-repo.git",
                            "default_branch": "main",
                            "archived": false,
                            "private": false
                        },
                        {
                            "name": "private-repo",
                            "owner": { "login": "ergondev" },
                            "clone_url": "https://github.com/ergondev/private-repo.git",
                            "default_branch": "main",
                            "archived": false,
                            "private": true
                        }
                    ])),
                )
                    .into_response()
            }),
        )
        .route(
            "/groups/{group}/projects",
            get(|headers: HeaderMap| async move {
                let token = headers
                    .get("private-token")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default();
                if token != "gl-mock-private-token" {
                    return (StatusCode::UNAUTHORIZED, Json(json!({"error": "bad token"})))
                        .into_response();
                }
                (
                    StatusCode::OK,
                    Json(json!([
                        {
                            "path_with_namespace": "ergondev/gl-public",
                            "http_url_to_repo": "https://gitlab.example.org/ergondev/gl-public.git",
                            "default_branch": "main",
                            "archived": false,
                            "visibility": "public"
                        },
                        {
                            "path_with_namespace": "ergondev/gl-private",
                            "http_url_to_repo": "https://gitlab.example.org/ergondev/gl-private.git",
                            "default_branch": "develop",
                            "archived": false,
                            "visibility": "private"
                        }
                    ])),
                )
                    .into_response()
            }),
        );

    let (mock_url, mock_shutdown) = spawn_mock_server(mock_router).await;

    let gh = GitHubForge::new(GitHubAppConfig {
        name: "github".to_string(),
        api_url: mock_url.clone(),
        app_id: Some(42),
        installation_id: Some(9001),
        ..GitHubAppConfig::default()
    })
    .with_private_key_pem(Some(pem));

    let gh_repos = gh
        .list_org_repos("ergondev")
        .await
        .expect("list GH org repos");
    assert_eq!(gh_repos.len(), 2);
    assert!(
        gh_repos
            .iter()
            .any(|r| r.repo.name == "public-repo" && !r.private)
    );
    assert!(
        gh_repos
            .iter()
            .any(|r| r.repo.name == "private-repo" && r.private)
    );

    let jwt = captured_jwt.lock().unwrap().clone().expect("JWT captured");
    let parts: Vec<&str> = jwt.split('.').collect();
    assert_eq!(parts.len(), 3, "JWT must have 3 dot-separated parts");
    let header: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[0]).unwrap()).unwrap();
    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
    assert_eq!(header["alg"], "RS256");
    assert_eq!(claims["iss"], "42");

    // Verify authenticated clone URL and redaction helpers never leak secrets.
    let auth_gh_url = gh
        .authenticated_clone_url("https://github.com/ergondev/private-repo.git")
        .await
        .unwrap();
    assert_eq!(
        auth_gh_url,
        "https://x-access-token:ghs_mock_installation_token@github.com/ergondev/private-repo.git"
    );
    let redacted = redact_url_credentials(&auth_gh_url);
    assert!(!redacted.contains("ghs_mock_installation_token"));
    assert!(redacted.contains("https://***@github.com/ergondev/private-repo.git"));

    // Verify GitLab discovery parity.
    let gl = GitLabForge::new(GitLabConfig {
        name: "gitlab".to_string(),
        api_url: mock_url,
        token_env: None,
        webhook_secret_env: None,
    })
    .with_token(Some("gl-mock-private-token".to_string()));

    let gl_repos = gl
        .list_org_repos("ergondev")
        .await
        .expect("list GL group repos");
    assert_eq!(gl_repos.len(), 2);
    assert!(
        gl_repos
            .iter()
            .any(|r| r.repo.name == "gl-public" && !r.private)
    );
    assert!(
        gl_repos
            .iter()
            .any(|r| r.repo.name == "gl-private" && r.private)
    );

    let auth_gl_url = gl
        .authenticated_clone_url("https://gitlab.example.org/ergondev/gl-private.git")
        .await
        .unwrap();
    assert_eq!(
        auth_gl_url,
        inject_url_credentials(
            "https://gitlab.example.org/ergondev/gl-private.git",
            "oauth2",
            "gl-mock-private-token"
        )
    );
    assert!(!redact_url_credentials(&auth_gl_url).contains("gl-mock-private-token"));

    let _ = mock_shutdown.send(());
}

#[tokio::test]
async fn durable_queue_replays_pending_and_in_flight_jobs_across_restart() {
    let root = TestDir::new("queue-restart");
    let svg = r#"<svg xmlns="http://www.w3.org/2000/svg"><circle r="6"/></svg>"#;
    let (upstream_a, sha_a) = init_upstream_with_favicon(root.path(), "upstream-a", svg);
    let (upstream_b, sha_b) = init_upstream_with_favicon(root.path(), "upstream-b", svg);
    let url_a = upstream_a.to_str().unwrap().to_string();
    let url_b = upstream_b.to_str().unwrap().to_string();

    let cfg = test_config(root.path(), "restart-node");
    let queue_dir = cfg.storage.queue_dir();

    // Simulate a daemon that enqueued two repos, popped repo-a (in-flight), and crashed.
    let repo_a = RepoId::new("github", "ergondev", "repo-a").unwrap();
    let repo_b = RepoId::new("github", "ergondev", "repo-b").unwrap();
    {
        let q = ReconcileQueue::open_persistent(&queue_dir).expect("open queue before crash");
        assert!(q.enqueue_repo(repo_a.clone(), ReconcileTrigger::Manual));
        assert!(q.enqueue_repo(repo_b.clone(), ReconcileTrigger::Manual));
        let in_flight = q.pop().expect("pop repo_a into in_flight");
        assert_eq!(q.in_flight_len(), 1);
        assert_eq!(q.len(), 1);
        drop(in_flight);
    }

    let mock_router = Router::new().route(
        "/repos/{owner}/{repo}",
        get(move |AxumPath((owner, repo)): AxumPath<(String, String)>| {
            let ua = url_a.clone();
            let ub = url_b.clone();
            async move {
                let clone_url = if repo == "repo-a" { ua } else { ub };
                Json(json!({
                    "name": repo,
                    "owner": { "login": owner },
                    "clone_url": clone_url,
                    "default_branch": "main",
                    "archived": false,
                    "private": false
                }))
            }
        }),
    );
    let (mock_url, mock_shutdown) = spawn_mock_server(mock_router).await;

    let registry = WebhookRegistry::default().with_github(
        Arc::new(GitHubForge::new(GitHubAppConfig {
            name: "github".to_string(),
            api_url: mock_url,
            ..GitHubAppConfig::default()
        })),
        Some("secret".to_string()),
    );

    // Restart: reopen persistent queue and boot live DepotServer.
    let recovered_queue = ReconcileQueue::open_persistent(&queue_dir).expect("reopen queue");
    assert_eq!(recovered_queue.len(), 2);

    let server = DepotServer::bind_with_live_reconciler(cfg, registry, recovered_queue.clone())
        .await
        .expect("bind restarted server");

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .serve_with_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let base_a = root.path().join("worktrees/ergondev/.base/repo-a");
    let base_b = root.path().join("worktrees/ergondev/.base/repo-b");

    tokio::time::timeout(Duration::from_secs(10), async {
        while !recovered_queue.is_empty()
            || recovered_queue.in_flight_len() > 0
            || !base_a.join(".git").exists()
            || !base_b.join(".git").exists()
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("restarted server replayed both unfinished syncs");

    assert_eq!(run_git(&base_a, &["rev-parse", "HEAD"]), sha_a);
    assert_eq!(run_git(&base_b, &["rev-parse", "HEAD"]), sha_b);
    assert!(queue_dir.join("queue.jsonl").is_file());

    let _ = mock_shutdown.send(());
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), server_task)
        .await
        .expect("server stopped cleanly")
        .expect("join")
        .expect("exit ok");
}

#[tokio::test]
async fn central_node_background_sync_loop_pulls_icons_from_hub_automatically() {
    let hub_root = TestDir::new("hub");
    let node_root = TestDir::new("node");
    let svg = r#"<svg xmlns="http://www.w3.org/2000/svg"><circle r="10"/></svg>"#;

    let mut hub_cfg = test_config(hub_root.path(), "central-hub");
    hub_cfg.sync.mode = SyncMode::CentralHub;
    let hub = DepotServer::bind(hub_cfg).await.expect("bind hub");
    let hub_http = format!("http://{}", hub.http_addr());
    let (hub_tx, hub_rx) = oneshot::channel::<()>();
    let hub_task = tokio::spawn(async move {
        hub.serve_with_shutdown(async move {
            let _ = hub_rx.await;
        })
        .await
    });

    tokio::task::yield_now().await;
    let client = reqwest::Client::new();
    let put_resp = client
        .put(format!("{hub_http}/v1/icons/ergondev/hub-app"))
        .header("content-type", "image/svg+xml")
        .body(svg)
        .send()
        .await
        .expect("upload icon to hub");
    assert_eq!(put_resp.status(), StatusCode::OK);

    // Boot CentralNode; startup background sync loop should pull the icon automatically.
    let mut node_cfg = test_config(node_root.path(), "central-node");
    node_cfg.sync.mode = SyncMode::CentralNode;
    node_cfg.sync.hub_endpoint = Some(hub_http);
    let node = DepotServer::bind(node_cfg).await.expect("bind node");
    let node_http = format!("http://{}", node.http_addr());
    let (node_tx, node_rx) = oneshot::channel::<()>();
    let node_task = tokio::spawn(async move {
        node.serve_with_shutdown(async move {
            let _ = node_rx.await;
        })
        .await
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(resp) = client
                .get(format!("{node_http}/v1/icons/ergondev/hub-app"))
                .send()
                .await
                && resp.status() == StatusCode::OK
            {
                assert_eq!(resp.text().await.unwrap(), svg);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("central node automatically pulled icon from hub on startup");

    node_tx.send(()).unwrap();
    hub_tx.send(()).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), node_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(3), hub_task).await;
}
