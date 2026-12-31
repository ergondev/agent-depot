use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use agent_depot::{
    Config, CreateWorktreeParams, DepotError, DepotNodeClient, MirrorLayout, MirrorManager, RepoId,
    WorktreeManager,
};
use agent_depot_server::DepotServer;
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

async fn start_test_server(
    mirrors_dir: PathBuf,
    worktrees_dir: PathBuf,
) -> (SocketAddr, SocketAddr, oneshot::Sender<()>) {
    let mut config = Config::default();
    config.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    config.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    config.storage.data_dir = mirrors_dir
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join("data");
    config.storage.mirrors_dir = mirrors_dir;
    config.storage.worktrees_dir = worktrees_dir;

    let server = DepotServer::bind(config).await.expect("bind server");
    let http_addr = server.http_addr();
    let grpc_addr = server.grpc_addr();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        let _ = server
            .serve_with_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    // Wait briefly for readiness.
    let http_url = format!("http://{http_addr}");
    let client = reqwest::Client::new();
    for _ in 0..50 {
        if let Ok(resp) = client.get(format!("{http_url}/readyz")).send().await
            && resp.status().is_success()
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    (http_addr, grpc_addr, shutdown_tx)
}

#[tokio::test]
async fn worktree_manager_concurrent_lifecycle_and_safety_guards() {
    let root = TestDir::new("worktrees-core");
    let (upstream_dir, sha1) = init_local_upstream(root.path(), "upstream-app");
    let mirrors_dir = root.path().join("mirrors");
    let worktrees_dir = root.path().join("worktrees");

    let layout = MirrorLayout::new(&mirrors_dir, &worktrees_dir);
    let mirrors = MirrorManager::new(layout.clone());
    let repo = RepoId::new("github", "ergondev", "app").unwrap();
    mirrors
        .sync_repo(&repo, upstream_dir.to_str().unwrap())
        .await
        .expect("initial mirror sync");

    let base_path = layout.base_path("ergondev", "app").unwrap();
    let base_head_before = run_git(&base_path, &["rev-parse", "HEAD"]);
    assert_eq!(base_head_before, sha1);

    let manager = WorktreeManager::new(layout.clone());

    // Reject path traversal and reserved .base task name.
    for bad in ["..", ".base", ".hidden", "a/b", "a\\b", "bad\0name"] {
        assert!(matches!(
            manager
                .create_worktree("ergondev", "app", bad, "feat/bad", "main")
                .await,
            Err(DepotError::InvalidRepoId(_))
        ));
        assert!(matches!(
            manager.finish_worktree("ergondev", "app", bad, true).await,
            Err(DepotError::InvalidRepoId(_))
        ));
    }

    // Create multiple isolated worktrees concurrently on the same mirror.
    let (r1, r2, r3) = tokio::join!(
        manager.create_worktree("ergondev", "app", "task-1", "feat/task-1", "main"),
        manager.create_worktree("ergondev", "app", "task-2", "feat/task-2", "main"),
        manager.create_worktree("ergondev", "app", "task-3", "feat/task-3", "main"),
    );
    let wt1 = r1.expect("create task-1");
    let wt2 = r2.expect("create task-2");
    let wt3 = r3.expect("create task-3");

    assert_eq!(wt1.branch, "feat/task-1");
    assert_eq!(wt2.branch, "feat/task-2");
    assert_eq!(wt3.branch, "feat/task-3");
    assert_eq!(wt1.head_sha, sha1);
    assert!(!wt1.dirty);

    // .base must remain completely untouched.
    assert_eq!(run_git(&base_path, &["rev-parse", "HEAD"]), sha1);
    assert!(run_git(&base_path, &["status", "--porcelain"]).is_empty());

    // List excludes .base and shows all 3 active task worktrees.
    let listed = manager
        .list_worktrees(Some("ergondev"), Some("app"))
        .await
        .expect("list worktrees");
    assert_eq!(listed.len(), 3);
    assert!(listed.iter().all(|w| w.task != ".base"));

    // Dirty task-2 and verify finish refuses without force=true.
    std::fs::write(wt2.path.join("UNCOMMITTED.txt"), "wip").expect("dirty wt2");
    let finish_err = manager
        .finish_worktree("ergondev", "app", "task-2", false)
        .await
        .expect_err("dirty finish must fail without force");
    assert!(matches!(finish_err, DepotError::Conflict(_)));
    assert!(wt2.path.exists());

    // Dry-run sweep selects clean task-1 & task-3, skips dirty task-2, and never touches .base.
    let dry_report = manager.sweep_worktrees(0, true).await.expect("dry sweep");
    assert!(dry_report.dry_run);
    assert_eq!(dry_report.swept.len(), 2);
    assert_eq!(dry_report.skipped.len(), 1);
    assert_eq!(dry_report.skipped[0].task, "task-2");
    assert_eq!(dry_report.skipped[0].reason, "dirty");
    assert!(wt1.path.exists());
    assert!(wt3.path.exists());

    // Real sweep removes clean task-1 & task-3, keeps dirty task-2 and .base.
    let sweep_report = manager.sweep_worktrees(0, false).await.expect("real sweep");
    assert!(!sweep_report.dry_run);
    assert_eq!(sweep_report.swept.len(), 2);
    assert_eq!(sweep_report.skipped.len(), 1);
    assert!(!wt1.path.exists());
    assert!(!wt3.path.exists());
    assert!(wt2.path.exists());
    assert!(base_path.exists());
    assert_eq!(run_git(&base_path, &["rev-parse", "HEAD"]), sha1);

    // Forced finish removes dirty task-2 cleanly and removes empty parent task dir.
    manager
        .finish_worktree("ergondev", "app", "task-2", true)
        .await
        .expect("forced finish task-2");
    assert!(!wt2.path.exists());
    assert!(!wt2.path.parent().unwrap().exists());
    assert!(base_path.exists());
    assert!(layout.bare_path("ergondev", "app").unwrap().exists());
}

#[tokio::test]
async fn worktrees_http_grpc_roundtrip_and_metrics() {
    let root = TestDir::new("worktrees-api");
    let (upstream_dir, sha1) = init_local_upstream(root.path(), "upstream-api");
    let mirrors_dir = root.path().join("mirrors");
    let worktrees_dir = root.path().join("worktrees");

    let layout = MirrorLayout::new(&mirrors_dir, &worktrees_dir);
    let mirrors = MirrorManager::new(layout.clone());
    let repo = RepoId::new("github", "ergondev", "api").unwrap();
    mirrors
        .sync_repo(&repo, upstream_dir.to_str().unwrap())
        .await
        .expect("initial sync");

    let (http_addr, grpc_addr, shutdown_tx) =
        start_test_server(mirrors_dir.clone(), worktrees_dir.clone()).await;

    let mut client =
        DepotNodeClient::connect(format!("http://{http_addr}"), format!("http://{grpc_addr}"))
            .await
            .expect("connect depot client");

    // HTTP create + list.
    let http_params = CreateWorktreeParams {
        org: "ergondev".to_string(),
        repo: "api".to_string(),
        task: "http-task".to_string(),
        branch: "feat/http-task".to_string(),
        base_ref: "main".to_string(),
    };
    let created_http = client
        .http()
        .unwrap()
        .create_worktree(&http_params)
        .await
        .expect("http create worktree");
    assert_eq!(created_http.task, "http-task");
    assert_eq!(created_http.head_sha, sha1);

    // HTTP rejects reserved .base task targeting.
    let bad_params = CreateWorktreeParams {
        org: "ergondev".to_string(),
        repo: "api".to_string(),
        task: ".base".to_string(),
        branch: "feat/evil".to_string(),
        base_ref: "main".to_string(),
    };
    assert!(matches!(
        client.http().unwrap().create_worktree(&bad_params).await,
        Err(DepotError::HttpStatus { status: 400, .. })
    ));

    // gRPC create + list.
    let grpc_params = CreateWorktreeParams {
        org: "ergondev".to_string(),
        repo: "api".to_string(),
        task: "grpc-task".to_string(),
        branch: "feat/grpc-task".to_string(),
        base_ref: "main".to_string(),
    };
    let created_grpc = client
        .grpc_mut()
        .unwrap()
        .create_worktree(&grpc_params)
        .await
        .expect("grpc create worktree")
        .worktree
        .expect("worktree info");
    assert_eq!(created_grpc.task, "grpc-task");

    let grpc_list = client
        .grpc_mut()
        .unwrap()
        .list_worktrees(Some("ergondev".into()), Some("api".into()))
        .await
        .expect("grpc list worktrees");
    assert_eq!(grpc_list.worktrees.len(), 2);

    let http_list = client
        .http()
        .unwrap()
        .list_worktrees(Some("ergondev"), Some("api"))
        .await
        .expect("http list worktrees");
    assert_eq!(http_list.len(), 2);

    // Dirty http-task and confirm HTTP DELETE without force returns 409 Conflict.
    std::fs::write(created_http.path.join("DIRTY.txt"), "x").expect("dirty http-task");
    assert!(matches!(
        client
            .http()
            .unwrap()
            .finish_worktree("ergondev", "http-task", "api", false)
            .await,
        Err(DepotError::HttpStatus { status: 409, .. })
    ));

    // HTTP sweep dry-run skips dirty http-task and selects clean grpc-task.
    let sweep_http = client
        .http()
        .unwrap()
        .sweep_worktrees(0, true)
        .await
        .expect("http dry sweep");
    assert_eq!(sweep_http.swept.len(), 1);
    assert_eq!(sweep_http.swept[0].task, "grpc-task");
    assert_eq!(sweep_http.skipped.len(), 1);
    assert_eq!(sweep_http.skipped[0].task, "http-task");

    // gRPC finish grpc-task, HTTP forced finish http-task.
    let grpc_finish = client
        .grpc_mut()
        .unwrap()
        .finish_worktree("ergondev", "api", "grpc-task", false)
        .await
        .expect("grpc finish");
    assert!(grpc_finish.removed);

    let http_finish = client
        .http()
        .unwrap()
        .finish_worktree("ergondev", "http-task", "api", true)
        .await
        .expect("http forced finish");
    assert!(http_finish.removed);

    // gRPC sweep on empty list succeeds cleanly.
    let grpc_sweep = client
        .grpc_mut()
        .unwrap()
        .sweep_worktrees(0, false)
        .await
        .expect("grpc sweep");
    assert!(grpc_sweep.swept.is_empty());

    // Prometheus metrics expose active gauge and operation counters.
    let metrics_text = client.http().unwrap().metrics().await.expect("get metrics");
    assert!(
        metrics_text.contains("agent_depot_worktrees_active 0"),
        "expected agent_depot_worktrees_active 0 in metrics:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains("agent_depot_worktree_ops_total"),
        "expected agent_depot_worktree_ops_total in metrics"
    );

    let _ = shutdown_tx.send(());
}

fn git_version_at_least(major: u32, minor: u32) -> bool {
    let output = Command::new("git")
        .arg("--version")
        .output()
        .expect("git --version");
    let text = String::from_utf8_lossy(&output.stdout);
    let version = text.split_whitespace().nth(2).unwrap_or("");
    let mut parts = version.split('.');
    let got_major = parts
        .next()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(0);
    let got_minor = parts
        .next()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(0);
    (got_major, got_minor) >= (major, minor)
}

#[cfg(unix)]
fn set_mode_recursive(path: &Path, make_writable: bool) {
    use std::os::unix::fs::PermissionsExt;

    let mut stack = vec![path.to_path_buf()];
    let mut dirs = Vec::new();
    while let Some(current) = stack.pop() {
        let Ok(meta) = std::fs::symlink_metadata(&current) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            if make_writable {
                let mut perms = meta.permissions();
                perms.set_mode(perms.mode() | 0o200);
                let _ = std::fs::set_permissions(&current, perms);
            }
            if let Ok(entries) = std::fs::read_dir(&current) {
                for entry in entries.flatten() {
                    stack.push(entry.path());
                }
            }
            dirs.push(current);
        } else {
            let mut perms = meta.permissions();
            let mode = perms.mode();
            let new_mode = if make_writable {
                mode | 0o200
            } else {
                mode & !0o222
            };
            perms.set_mode(new_mode);
            let _ = std::fs::set_permissions(&current, perms);
        }
    }
    if !make_writable {
        for dir in dirs.into_iter().rev() {
            if let Ok(meta) = std::fs::metadata(&dir) {
                let mut perms = meta.permissions();
                perms.set_mode(perms.mode() & !0o222);
                let _ = std::fs::set_permissions(&dir, perms);
            }
        }
    }
}

#[tokio::test]
async fn three_layer_isolation_gc_guards_alternates_relative_paths_and_prune_safety() {
    let root = TestDir::new("worktrees-3layer");
    let (upstream_dir, sha1) = init_local_upstream(root.path(), "upstream-iso");
    let mirrors_dir = root.path().join("mirrors");
    let worktrees_dir = root.path().join("worktrees");

    // Create an extra branch upstream so we can delete it later and trigger mirror pruning.
    run_git(&upstream_dir, &["checkout", "-b", "ephemeral-upstream"]);
    std::fs::write(upstream_dir.join("TEMP.txt"), "temp\n").expect("write TEMP.txt");
    run_git(&upstream_dir, &["add", "TEMP.txt"]);
    run_git(&upstream_dir, &["commit", "-m", "ephemeral branch"]);
    run_git(&upstream_dir, &["checkout", "main"]);

    let layout = MirrorLayout::new(&mirrors_dir, &worktrees_dir);
    let mirrors = MirrorManager::new(layout.clone());
    let repo = RepoId::new("github", "ergondev", "iso").unwrap();
    mirrors
        .sync_repo(&repo, upstream_dir.to_str().unwrap())
        .await
        .expect("initial mirror sync");

    let bare_path = layout.bare_path("ergondev", "iso").unwrap();
    let base_path = layout.base_path("ergondev", "iso").unwrap();

    // 4. Bare-mirror GC guards are configured.
    assert_eq!(
        run_git(&bare_path, &["config", "--get", "gc.pruneExpire"]),
        "never"
    );
    assert_eq!(run_git(&bare_path, &["config", "--get", "gc.auto"]), "0");
    assert_eq!(
        run_git(&bare_path, &["config", "--get", "gc.worktreePruneExpire"]),
        "never"
    );
    assert_eq!(
        run_git(&bare_path, &["config", "--get", "repack.writeBitmaps"]),
        "false"
    );

    // 2. .base is a standalone normal git repository (directory, not gitfile)
    //    with objects/info/alternates pointing at bare mirror objects, and
    //    no worktrees attached to the bare mirror.
    assert!(
        base_path.join(".git").is_dir(),
        ".base/.git must be a directory (standalone repo)"
    );
    assert!(!bare_path.join("worktrees").exists());

    let alternates_path = base_path.join(".git/objects/info/alternates");
    let alternates = std::fs::read_to_string(&alternates_path).expect("read alternates");
    let canonical_bare_objects =
        std::fs::canonicalize(bare_path.join("objects")).expect("canonical bare objects");
    assert!(
        alternates
            .lines()
            .any(|l| l.trim() == canonical_bare_objects.to_str().unwrap()),
        "alternates '{alternates}' must contain '{}'",
        canonical_bare_objects.display()
    );

    // 3. worktree.useRelativePaths is enabled on .base.
    assert_eq!(
        run_git(
            &base_path,
            &["config", "--get", "worktree.useRelativePaths"]
        ),
        "true"
    );

    // 1. Mirror prune isolation: create a task worktree with a local commit,
    //    update upstream (delete branch + advance main), sync mirror again,
    //    and assert the task branch and commit remain completely untouched.
    let manager = WorktreeManager::new(layout.clone());
    let wt = manager
        .create_worktree("ergondev", "iso", "task-iso", "task/feature-1", "main")
        .await
        .expect("create task-iso worktree");
    assert_eq!(wt.head_sha, sha1);
    assert!(!bare_path.join("worktrees").exists());

    // Relative gitdir check on Git >= 2.48.
    let gitfile_content = std::fs::read_to_string(wt.path.join(".git")).expect("read wt .git");
    if git_version_at_least(2, 48) {
        let gitdir = gitfile_content
            .trim()
            .strip_prefix("gitdir:")
            .expect("gitfile must start with gitdir:")
            .trim();
        assert!(
            !gitdir.starts_with('/'),
            "expected relative gitdir path on git >= 2.48, got '{gitdir}'"
        );
    }

    std::fs::write(wt.path.join("FEATURE.txt"), "feature work\n").expect("write feature");
    run_git(&wt.path, &["add", "FEATURE.txt"]);
    run_git(&wt.path, &["commit", "-m", "task feature commit"]);
    let feature_sha = run_git(&wt.path, &["rev-parse", "HEAD"]);

    // Advance upstream main and delete ephemeral-upstream.
    std::fs::write(upstream_dir.join("README.md"), "hello v2\n").expect("update README");
    run_git(&upstream_dir, &["add", "README.md"]);
    run_git(&upstream_dir, &["commit", "-m", "advance main"]);
    let main_sha2 = run_git(&upstream_dir, &["rev-parse", "HEAD"]);
    run_git(&upstream_dir, &["branch", "-D", "ephemeral-upstream"]);

    // Sync bare mirror (runs `git remote update --prune`) and .base.
    mirrors
        .sync_repo(&repo, upstream_dir.to_str().unwrap())
        .await
        .expect("resync mirror after upstream prune");

    assert_eq!(run_git(&base_path, &["rev-parse", "HEAD"]), main_sha2);
    assert_eq!(
        run_git(&wt.path, &["rev-parse", "HEAD"]),
        feature_sha,
        "task worktree commit must survive mirror prune"
    );
    assert_eq!(
        run_git(&base_path, &["rev-parse", "refs/heads/task/feature-1"]),
        feature_sha,
        "task branch ref in .base must survive mirror prune"
    );

    // 2b. Read-only bare mirror boundary: creating, committing, and finishing a worktree
    //     must succeed even when the bare mirror is chmod -R a-w.
    #[cfg(unix)]
    {
        set_mode_recursive(&bare_path, false);
        let ro_res = async {
            let wt_ro = manager
                .create_worktree("ergondev", "iso", "task-ro", "task/readonly-test", "main")
                .await?;
            std::fs::write(wt_ro.path.join("RO.txt"), "ok\n").expect("write RO.txt");
            run_git(&wt_ro.path, &["add", "RO.txt"]);
            run_git(&wt_ro.path, &["commit", "-m", "commit under ro mirror"]);
            manager
                .finish_worktree("ergondev", "iso", "task-ro", false)
                .await
        }
        .await;
        set_mode_recursive(&bare_path, true);
        ro_res.expect("create/commit/finish must succeed with read-only bare mirror");
    }

    // Finish task-iso cleanly and ensure .base and bare mirror stay intact.
    manager
        .finish_worktree("ergondev", "iso", "task-iso", false)
        .await
        .expect("finish task-iso");
    assert!(base_path.join(".git").is_dir());
    assert!(bare_path.join("HEAD").is_file());
    assert!(!bare_path.join("worktrees").exists());
}
