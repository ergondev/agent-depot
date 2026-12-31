use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use agent_depot::{
    Config, DepotError, DepotNodeClient, MirrorLayout, MirrorManager, MirrorState, RepoId,
};
use agent_depot_server::DepotServer;
use agent_depot_server::mirrors_service::ListMirrorsHttpResponse;
use tokio::sync::oneshot;

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(prefix: &str) -> Self {
        let seq = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("agent-depot-{prefix}-{}-{seq}", std::process::id()));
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

fn init_local_upstream(root: &Path, name: &str) -> (PathBuf, String) {
    let repo_dir = root.join(name);
    std::fs::create_dir_all(&repo_dir).expect("create upstream dir");
    run_git(&repo_dir, &["init", "-b", "main"]);
    std::fs::write(repo_dir.join("README.md"), "hello v1\n").expect("write README");
    run_git(&repo_dir, &["add", "README.md"]);
    run_git(&repo_dir, &["commit", "-m", "initial commit"]);
    let sha = run_git(&repo_dir, &["rev-parse", "HEAD"]);
    (repo_dir, sha)
}

fn commit_upstream_file(repo_dir: &Path, file: &str, content: &str, msg: &str) -> String {
    std::fs::write(repo_dir.join(file), content).expect("write file");
    run_git(repo_dir, &["add", file]);
    run_git(repo_dir, &["commit", "-m", msg]);
    run_git(repo_dir, &["rev-parse", "HEAD"])
}

#[tokio::test]
async fn mirror_sync_base_fast_forward_task_isolation_and_archive() {
    let root = TestDir::new("mirrors-core");
    let (upstream_dir, sha1) = init_local_upstream(root.path(), "upstream-demo");
    let mirrors_dir = root.path().join("mirrors");
    let worktrees_dir = root.path().join("worktrees");

    // Pre-create a user task worktree that must never be mutated by MirrorManager.
    let user_task_dir = worktrees_dir.join("ergondev").join("task-123").join("demo");
    std::fs::create_dir_all(&user_task_dir).expect("create user task dir");
    let sentinel_file = user_task_dir.join("LOCAL_WIP.txt");
    std::fs::write(&sentinel_file, "do not touch").expect("write sentinel");

    let manager = MirrorManager::new(MirrorLayout::new(&mirrors_dir, &worktrees_dir));
    let repo = RepoId::new("github", "ergondev", "demo").unwrap();
    let upstream_url = upstream_dir.to_str().unwrap();

    // 1. Initial sync creates bare mirror and .base checkout in git-base layout.
    let status1 = manager
        .sync_repo(&repo, upstream_url)
        .await
        .expect("initial sync");
    assert_eq!(status1.org, "ergondev");
    assert_eq!(status1.repo_name, "demo");
    assert_eq!(status1.state, MirrorState::Ready);
    assert_eq!(status1.default_branch.as_deref(), Some("main"));
    assert_eq!(status1.head_sha.as_deref(), Some(sha1.as_str()));
    assert!(status1.last_synced_at.is_some());
    assert_eq!(status1.bare_path, mirrors_dir.join("ergondev/demo"));
    assert_eq!(status1.base_path, worktrees_dir.join("ergondev/.base/demo"));
    assert!(status1.bare_path.join("HEAD").is_file());
    assert_eq!(
        std::fs::read_to_string(status1.base_path.join("README.md")).unwrap(),
        "hello v1\n"
    );

    // 2. Subsequent commit on upstream fast-forwards bare mirror and .base checkout.
    let sha2 = commit_upstream_file(&upstream_dir, "README.md", "hello v2\n", "update readme");
    assert_ne!(sha1, sha2);

    // Concurrent syncs on the same repo should serialize cleanly without corruption.
    let (res_a, res_b) = tokio::join!(
        manager.sync_repo(&repo, upstream_url),
        manager.sync_repo(&repo, upstream_url),
    );
    let status2 = res_a.expect("concurrent sync A");
    let status2b = res_b.expect("concurrent sync B");
    assert_eq!(status2.head_sha.as_deref(), Some(sha2.as_str()));
    assert_eq!(status2b.head_sha.as_deref(), Some(sha2.as_str()));
    assert_eq!(
        std::fs::read_to_string(status2.base_path.join("README.md")).unwrap(),
        "hello v2\n"
    );

    // User task worktree must remain completely untouched.
    assert_eq!(
        std::fs::read_to_string(&sentinel_file).unwrap(),
        "do not touch"
    );

    // 3. list_mirrors discovers the synced repo cleanly.
    let listed = manager.list_mirrors().await.expect("list_mirrors");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].org, "ergondev");
    assert_eq!(listed[0].repo_name, "demo");
    assert_eq!(listed[0].head_sha.as_deref(), Some(sha2.as_str()));

    // 4. export_archive produces deterministic .tar.gz snapshots.
    let archive_a = root.path().join("exports/a.tar.gz");
    let archive_b = root.path().join("exports/b.tar.gz");
    let size_a = manager
        .export_archive(&repo, "main", &archive_a)
        .await
        .expect("export archive A");
    let size_b = manager
        .export_archive(&repo, "main", &archive_b)
        .await
        .expect("export archive B");
    assert!(size_a > 0);
    assert_eq!(size_a, size_b);

    let bytes_a = std::fs::read(&archive_a).unwrap();
    let bytes_b = std::fs::read(&archive_b).unwrap();
    assert_eq!(
        bytes_a, bytes_b,
        "git archive tar.gz should be deterministic"
    );
    assert_eq!(&bytes_a[..2], &[0x1f, 0x8b], "must be valid gzip magic");

    let tar_list = Command::new("tar")
        .args(["-tzf", archive_a.to_str().unwrap()])
        .output()
        .expect("run tar -tzf");
    assert!(tar_list.status.success());
    let listing = String::from_utf8_lossy(&tar_list.stdout);
    assert!(
        listing.contains("demo/README.md"),
        "archive listing: {listing}"
    );

    // 5. Path traversal rejection.
    let bad_repo = RepoId::new("github", "..", "demo").unwrap();
    assert!(manager.sync_repo(&bad_repo, upstream_url).await.is_err());
    let bad_repo2 = RepoId::new("github", "ergondev", ".base").unwrap();
    assert!(manager.sync_repo(&bad_repo2, upstream_url).await.is_err());
}

#[tokio::test]
async fn http_and_grpc_mirror_endpoints_and_metrics_end_to_end() {
    let root = TestDir::new("mirrors-server");
    let (upstream_dir, sha1) = init_local_upstream(root.path(), "upstream-api");

    let mut cfg = Config::default();
    cfg.node.id = "mirror-test-node".to_string();
    cfg.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.storage.data_dir = root.path().join("data");
    cfg.storage.mirrors_dir = root.path().join("mirrors");
    cfg.storage.worktrees_dir = root.path().join("worktrees");

    let server = DepotServer::bind(cfg).await.expect("bind server");
    let http_url = format!("http://{}", server.http_addr());
    let grpc_url = format!("http://{}", server.grpc_addr());

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .serve_with_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });
    tokio::task::yield_now().await;

    let http = reqwest::Client::new();

    // 1. POST /v1/mirrors/{org}/{repo}/sync initializes mirror + .base.
    let sync_resp = http
        .post(format!("{http_url}/v1/mirrors/ergondev/api-demo/sync"))
        .json(&serde_json::json!({
            "upstream_url": upstream_dir.to_str().unwrap(),
            "forge": "github"
        }))
        .send()
        .await
        .expect("POST sync");
    assert_eq!(sync_resp.status(), reqwest::StatusCode::OK);
    let synced: agent_depot::MirrorStatus = sync_resp.json().await.expect("parse sync JSON");
    assert_eq!(synced.org, "ergondev");
    assert_eq!(synced.repo_name, "api-demo");
    assert_eq!(synced.head_sha.as_deref(), Some(sha1.as_str()));

    // 2. GET /v1/mirrors lists the synced mirror.
    let list_resp = http
        .get(format!("{http_url}/v1/mirrors"))
        .send()
        .await
        .expect("GET /v1/mirrors");
    assert_eq!(list_resp.status(), reqwest::StatusCode::OK);
    let listed: ListMirrorsHttpResponse = list_resp.json().await.expect("parse list JSON");
    assert_eq!(listed.mirrors.len(), 1);
    assert_eq!(listed.mirrors[0].head_sha.as_deref(), Some(sha1.as_str()));

    // 3. GET /v1/mirrors/{org}/{repo}/archive returns a valid .tar.gz archive.
    let archive_resp = http
        .get(format!(
            "{http_url}/v1/mirrors/ergondev/api-demo/archive?ref=main"
        ))
        .send()
        .await
        .expect("GET archive");
    assert_eq!(archive_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        archive_resp.headers().get("content-type").unwrap(),
        "application/gzip"
    );
    let archive_bytes = archive_resp.bytes().await.expect("read archive bytes");
    assert!(archive_bytes.len() > 2);
    assert_eq!(&archive_bytes[..2], &[0x1f, 0x8b]);

    // 4. Path traversal via HTTP returns 400 Bad Request.
    let bad_http = http
        .post(format!("{http_url}/v1/mirrors/ergondev/.base/sync"))
        .json(&serde_json::json!({
            "upstream_url": upstream_dir.to_str().unwrap()
        }))
        .send()
        .await
        .expect("POST invalid repo");
    assert_eq!(bad_http.status(), reqwest::StatusCode::BAD_REQUEST);

    // 5. Commit a new change upstream and trigger sync via gRPC TriggerMirrorSync.
    let sha2 = commit_upstream_file(&upstream_dir, "NEW.txt", "from grpc\n", "second commit");

    let mut client = DepotNodeClient::connect(&http_url, &grpc_url)
        .await
        .expect("connect DepotNodeClient");
    let grpc = client.grpc_mut().unwrap();

    let repo_id = RepoId::new("github", "ergondev", "api-demo").unwrap();
    let trigger_resp = grpc
        .trigger_mirror_sync(&repo_id, false)
        .await
        .expect("gRPC TriggerMirrorSync");
    assert!(trigger_resp.accepted);
    assert!(trigger_resp.message.contains(&sha2));

    // Verify gRPC ListMirrors with and without filters.
    let grpc_list = grpc
        .list_mirrors(Some("github".to_string()), Some("ergondev".to_string()))
        .await
        .expect("gRPC ListMirrors");
    assert_eq!(grpc_list.mirrors.len(), 1);
    assert_eq!(grpc_list.mirrors[0].state, "ready");

    let grpc_filtered_empty = grpc
        .list_mirrors(None, Some("other-org".to_string()))
        .await
        .expect("gRPC ListMirrors filtered");
    assert!(grpc_filtered_empty.mirrors.is_empty());

    // Invalid repo via gRPC returns INVALID_ARGUMENT.
    let bad_grpc_repo = RepoId::new("github", "ergondev", "..bad").unwrap();
    let err = grpc
        .trigger_mirror_sync(&bad_grpc_repo, false)
        .await
        .expect_err("expected invalid argument");
    match err {
        DepotError::GrpcStatus(status) => {
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
        }
        other => panic!("unexpected error: {other:?}"),
    }

    // 6. Verify Prometheus mirror metrics are exposed on /metrics.
    let metrics_text = client
        .http()
        .unwrap()
        .metrics()
        .await
        .expect("GET /metrics");
    assert!(
        metrics_text.contains(
            "agent_depot_mirror_sync_total{org=\"ergondev\",repo=\"api-demo\",result=\"success\"} 2"
        ),
        "missing mirror_sync_total metric:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains(
            "agent_depot_mirror_sync_duration_seconds_count{org=\"ergondev\",repo=\"api-demo\"} 2"
        ),
        "missing mirror_sync_duration_seconds metric:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains("agent_depot_mirrors_managed 1"),
        "missing mirrors_managed metric:\n{metrics_text}"
    );

    shutdown_tx.send(()).expect("send shutdown");
    server_task
        .await
        .expect("join server task")
        .expect("clean server shutdown");
}
