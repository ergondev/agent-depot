use std::fs::{self, File};
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use agent_depot::{Config, McpRole, McpTokenPolicy, ScratchReclaimReport};
use agent_depot_server::DepotServer;
use agent_depot_server::scratch_reclaim_service::ScratchReclaimStatusResponse;
use reqwest::{Client, StatusCode};
use tokio::sync::oneshot;

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_root(label: &str) -> PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "agent-depot-scratch-reclaim-it-{label}-{}-{seq}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_sized_file(path: &Path, size: usize) {
    let mut f = File::create(path).unwrap();
    f.write_all(&vec![b'a'; size]).unwrap();
}

async fn start_server(
    root: &Path,
    scratch_dir: &Path,
    quota_bytes: u64,
    ttl_seconds: u64,
    interval_seconds: u64,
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
    cfg.scratch.mount_path = scratch_dir.to_path_buf();
    cfg.scratch.default_quota_bytes = quota_bytes;
    cfg.scratch.reclaim_threshold_pct = 75;
    cfg.scratch.soft_quota_pct = 80;
    cfg.scratch.default_ttl_seconds = ttl_seconds;
    cfg.scratch.reclaim_enabled = true;
    cfg.scratch.reclaim_interval_seconds = interval_seconds;
    cfg.mcp.tokens.push(McpTokenPolicy {
        token: "test-admin-reclaim-token".to_string(),
        principal: "test-admin".to_string(),
        role: McpRole::Admin,
        allowed_tools: Vec::new(),
        allowed_repos: Vec::new(),
        project_id: None,
    });
    cfg.mcp.tokens.push(McpTokenPolicy {
        token: "test-readonly-wildcard-token".to_string(),
        principal: "test-readonly".to_string(),
        role: McpRole::ReadOnly,
        allowed_tools: vec!["*".to_string()],
        allowed_repos: Vec::new(),
        project_id: None,
    });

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
    tokio::time::sleep(Duration::from_millis(80)).await;
    (http_addr, tx, handle)
}

#[tokio::test]
async fn background_reclaimer_evicts_ttl_and_quota_and_exposes_metrics() {
    let root = temp_root("daemon");
    let scratch_dir = root.join("scratch");
    fs::create_dir_all(&scratch_dir).unwrap();

    // Marker file must never be deleted even when very old.
    let marker = scratch_dir.join(".EPHEMERAL_SCRATCH");
    write_sized_file(&marker, 64);
    fs::OpenOptions::new()
        .write(true)
        .open(&marker)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(10_000))
        .unwrap();

    // Expired entry (older than TTL=2s by both mtime and ctime, since reclaim uses max(mtime, ctime)).
    let expired = scratch_dir.join("expired.bin");
    write_sized_file(&expired, 4096);
    tokio::time::sleep(Duration::from_millis(2100)).await;

    // Fresh entries that push usage over 75% of quota (16384 bytes).
    // 4 x 4096 = 16384 bytes -> expect 2 oldest evicted so remaining = 8192 (< 12288).
    for (idx, name) in ["f1", "f2", "f3", "f4"].iter().enumerate() {
        let p = scratch_dir.join(name);
        write_sized_file(&p, 4096);
        if idx < 3 {
            // Ensure distinct ctime/mtime ordering across f1..f4.
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    let (http_addr, shutdown_tx, handle) = start_server(&root, &scratch_dir, 16384, 2, 60).await;
    let base = format!("http://{http_addr}");
    let http = Client::new();

    // Startup sweep should have already run and evicted expired + quota pressure entries.
    let status_resp = http
        .get(format!("{base}/v1/scratch/reclaim/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let status: ScratchReclaimStatusResponse = status_resp.json().await.unwrap();
    assert!(status.enabled);
    assert_eq!(status.reclaim_threshold_pct, 75);
    assert_eq!(status.soft_quota_pct, 80);
    let report = status.last_report.expect("startup reclaim report");
    assert!(!report.skipped);
    assert_eq!(report.evicted_ttl_entries, 1);
    assert_eq!(report.evicted_ttl_bytes, 4096);
    assert_eq!(report.evicted_quota_entries, 2);
    assert_eq!(report.evicted_quota_bytes, 8192);
    assert_eq!(report.used_bytes_after, 8192);

    assert!(marker.exists());
    assert!(!expired.exists());
    assert!(!scratch_dir.join("f1").exists());
    assert!(!scratch_dir.join("f2").exists());
    assert!(scratch_dir.join("f3").exists());
    assert!(scratch_dir.join("f4").exists());

    // Unauthenticated manual trigger must be rejected.
    let unauth_resp = http
        .post(format!("{base}/v1/scratch/reclaim"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);

    // ReadOnly token with wildcard "*" must still be rejected (N5).
    let ro_resp = http
        .post(format!("{base}/v1/scratch/reclaim"))
        .bearer_auth("test-readonly-wildcard-token")
        .send()
        .await
        .unwrap();
    assert_eq!(ro_resp.status(), StatusCode::UNAUTHORIZED);

    // Authenticated manual trigger returns a clean report with no additional evictions.
    let manual_resp = http
        .post(format!("{base}/v1/scratch/reclaim"))
        .bearer_auth("test-admin-reclaim-token")
        .send()
        .await
        .unwrap();
    assert_eq!(manual_resp.status(), StatusCode::OK);
    let manual_report: ScratchReclaimReport = manual_resp.json().await.unwrap();
    assert_eq!(manual_report.total_evicted_entries(), 0);
    assert_eq!(manual_report.used_bytes_after, 8192);

    // /metrics exposes scratch telemetry.
    let metrics_text = http
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains("agent_depot_scratch_used_bytes 8192"));
    assert!(metrics_text.contains("agent_depot_scratch_quota_bytes 16384"));
    assert!(metrics_text.contains("agent_depot_scratch_evicted_entries_total{reason=\"ttl\"} 1"));
    assert!(metrics_text.contains("agent_depot_scratch_evicted_entries_total{reason=\"quota\"} 2"));
    assert!(metrics_text.contains("agent_depot_scratch_evicted_bytes_total{reason=\"ttl\"} 4096"));
    assert!(
        metrics_text.contains("agent_depot_scratch_evicted_bytes_total{reason=\"quota\"} 8192")
    );
    assert!(
        metrics_text.contains(
            "agent_depot_scratch_reclaim_runs_total{result=\"ok\",trigger=\"scheduled\"} 1"
        )
    );
    assert!(
        metrics_text
            .contains("agent_depot_scratch_reclaim_runs_total{result=\"ok\",trigger=\"manual\"} 1")
    );

    let _ = shutdown_tx.send(());
    handle.await.unwrap();
    let _ = fs::remove_dir_all(&root);
}
