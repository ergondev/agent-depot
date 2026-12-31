use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use agent_depot::{
    CommitTurnRequest, Config, ContentDigest, DepotError, LocalFsObjectStore, McpRole,
    McpTokenPolicy, TurnBlobInput, TurnCommitKind, TurnCommitStore, validate_blob_path,
    validate_scope_id,
};
use agent_depot_server::DepotServer;
use base64::Engine as _;
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tokio::sync::oneshot;

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

const READ_TOKEN: &str = "test-turn-commits-read-token";
const WRITE_TOKEN: &str = "test-turn-commits-write-token";
const ADMIN_TOKEN: &str = "test-turn-commits-admin-token";

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "agent-depot-turn-commits-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn test_config(root: &Path) -> Config {
    let mut cfg = Config::default();
    cfg.node.id = "turn-commits-test-node".to_string();
    cfg.server.http_bind = "127.0.0.1:0".parse().unwrap();
    cfg.server.grpc_bind = "127.0.0.1:0".parse().unwrap();
    cfg.storage.data_dir = root.join("data");
    cfg.storage.mirrors_dir = root.join("mirrors");
    cfg.storage.worktrees_dir = root.join("worktrees");
    cfg.storage.icons_dir = root.join("icons");
    cfg.storage.cache_dir = root.join("cache");
    cfg.object_store.local_dir = Some(root.join("objects"));
    cfg.mcp.acl_enabled = true;
    cfg.mcp.tokens = vec![
        McpTokenPolicy {
            token: READ_TOKEN.to_string(),
            principal: "reader".to_string(),
            role: McpRole::ReadOnly,
            allowed_tools: vec!["*".to_string()],
            allowed_repos: vec!["*".to_string()],
            project_id: None,
        },
        McpTokenPolicy {
            token: WRITE_TOKEN.to_string(),
            principal: "writer".to_string(),
            role: McpRole::Write,
            allowed_tools: vec!["*".to_string()],
            allowed_repos: vec!["*".to_string()],
            project_id: None,
        },
        McpTokenPolicy {
            token: ADMIN_TOKEN.to_string(),
            principal: "admin".to_string(),
            role: McpRole::Admin,
            allowed_tools: vec!["*".to_string()],
            allowed_repos: vec!["*".to_string()],
            project_id: None,
        },
    ];
    cfg
}

async fn start_server(cfg: Config) -> (String, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let server = DepotServer::bind(cfg).await.expect("bind server");
    let base_url = format!("http://{}", server.http_addr());
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = server
            .serve_with_shutdown(async move {
                let _ = rx.await;
            })
            .await;
    });
    // Wait until /readyz returns 200 OK.
    let client = Client::new();
    for _ in 0..50 {
        if let Ok(resp) = client.get(format!("{base_url}/readyz")).send().await
            && resp.status().is_success()
        {
            return (base_url, tx, handle);
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("server did not become ready in time");
}

fn inline_commit_req(epoch: u64, data: &[u8]) -> CommitTurnRequest {
    CommitTurnRequest {
        epoch,
        writer_id: Some(format!("writer-{epoch}")),
        blobs: vec![TurnBlobInput {
            path: "session/state.txt".to_string(),
            kind: TurnCommitKind::Session,
            digest: None,
            size_bytes: None,
            content_type: Some("text/plain".to_string()),
            data_base64: Some(base64::engine::general_purpose::STANDARD.encode(data)),
        }],
        metadata: BTreeMap::new(),
    }
}

#[tokio::test]
async fn content_addressed_blob_dedup_and_tamper_detection() {
    let tmp = TempDir::new("blobs");
    let store = TurnCommitStore::new(tmp.path().join("turn-commits"));

    let payload = b"immutable turn workspace snapshot payload";
    let expected = ContentDigest::compute(payload);

    // Wrong digest rejected on write.
    let wrong = ContentDigest::compute(b"different payload");
    let err = store
        .put_blob(payload, Some(&wrong))
        .await
        .expect_err("wrong digest must fail");
    assert!(matches!(err, DepotError::Integrity(_)));

    // First write stores blob.
    let first = store
        .put_blob(payload, Some(&expected))
        .await
        .expect("first put");
    assert_eq!(first.digest, expected);
    assert_eq!(first.size_bytes, payload.len() as u64);
    assert!(!first.deduplicated);

    // Second write deduplicates.
    let second = store.put_blob(payload, None).await.expect("second put");
    assert_eq!(second.digest, expected);
    assert!(second.deduplicated);

    // Read verifies integrity.
    let fetched = store
        .get_blob(&expected)
        .await
        .expect("get blob")
        .expect("blob exists");
    assert_eq!(fetched, payload);

    // Tamper with stored blob on disk and verify read detects corruption.
    let blob_path = store
        .blobs_dir()
        .join(expected.prefix())
        .join(expected.hex());
    fs::write(&blob_path, b"corrupted bytes").expect("tamper blob");

    let err = store
        .get_blob(&expected)
        .await
        .expect_err("tampered blob read must fail");
    assert!(matches!(err, DepotError::Integrity(_)));

    // Subsequent put_blob also detects corrupted existing blob.
    let err = store
        .put_blob(payload, Some(&expected))
        .await
        .expect_err("tampered existing blob must fail dedup check");
    assert!(matches!(err, DepotError::Integrity(_)));
}

#[tokio::test]
async fn atomic_turn_handoff_and_stale_epoch_fencing_via_http() {
    let tmp = TempDir::new("http-fencing");
    let cfg = test_config(tmp.path());
    let objects_dir = cfg.object_store.local_dir.clone().unwrap();
    let (base_url, shutdown, handle) = start_server(cfg).await;
    let client = Client::new();

    // Upload a reusable blob via HTTP.
    let shared_bytes = b"shared-session-context-v1";
    let shared_digest = ContentDigest::compute(shared_bytes);
    let put_resp = client
        .put(format!("{base_url}/v1/turn-commits/blobs"))
        .bearer_auth(WRITE_TOKEN)
        .header("x-content-digest", shared_digest.as_str())
        .body(shared_bytes.to_vec())
        .send()
        .await
        .expect("put blob");
    assert_eq!(put_resp.status(), StatusCode::CREATED);
    let put_json: Value = put_resp.json().await.expect("put json");
    assert_eq!(put_json["digest"], shared_digest.as_str());
    assert_eq!(put_json["deduplicated"], false);

    // Verify ObjectStore mirroring was wired by AppState.
    assert!(
        fs::read_dir(&objects_dir)
            .map(|mut d| d.next().is_some())
            .unwrap_or(false),
        "DepotServer must mirror turn-commit objects to configured ObjectStore"
    );

    // Deduplicated re-upload returns 200 OK with deduplicated: true.
    let dedup_resp = client
        .put(format!("{base_url}/v1/turn-commits/blobs"))
        .bearer_auth(WRITE_TOKEN)
        .body(shared_bytes.to_vec())
        .send()
        .await
        .expect("dedup put");
    assert_eq!(dedup_resp.status(), StatusCode::OK);
    let dedup_json: Value = dedup_resp.json().await.expect("dedup json");
    assert_eq!(dedup_json["deduplicated"], true);

    // Reject epoch 0.
    let zero_resp = client
        .post(format!("{base_url}/v1/turn-commits/scopes/session-alpha"))
        .bearer_auth(WRITE_TOKEN)
        .json(&json!({ "epoch": 0, "blobs": [] }))
        .send()
        .await
        .expect("zero epoch");
    assert_eq!(zero_resp.status(), StatusCode::BAD_REQUEST);

    // Commit epoch 1 with one referenced blob and one inline base64 blob.
    let inline_bytes = b"workspace-diff-epoch-1";
    let inline_b64 = base64::engine::general_purpose::STANDARD.encode(inline_bytes);
    let c1_resp = client
        .post(format!("{base_url}/v1/turn-commits/scopes/session-alpha"))
        .bearer_auth(WRITE_TOKEN)
        .json(&json!({
            "epoch": 1,
            "writer_id": "writer-a",
            "blobs": [
                {
                    "path": "session/context.bin",
                    "kind": "session",
                    "digest": shared_digest.as_str(),
                },
                {
                    "path": "workspace/patch.diff",
                    "kind": "workspace",
                    "data_base64": inline_b64,
                }
            ],
            "metadata": { "turn": "1" }
        }))
        .send()
        .await
        .expect("commit epoch 1");
    assert_eq!(c1_resp.status(), StatusCode::CREATED);
    let c1_json: Value = c1_resp.json().await.expect("c1 json");
    assert_eq!(c1_json["head"]["epoch"], 1);
    let c1_digest = c1_json["head"]["commit_digest"]
        .as_str()
        .expect("c1 digest")
        .to_string();

    // Commit epoch 2 advancing from epoch 1.
    let c2_resp = client
        .post(format!("{base_url}/v1/turn-commits/scopes/session-alpha"))
        .bearer_auth(WRITE_TOKEN)
        .json(&json!({
            "epoch": 2,
            "writer_id": "writer-b",
            "blobs": [
                {
                    "path": "session/context.bin",
                    "kind": "session",
                    "digest": shared_digest.as_str(),
                }
            ],
            "metadata": { "turn": "2" }
        }))
        .send()
        .await
        .expect("commit epoch 2");
    assert_eq!(c2_resp.status(), StatusCode::CREATED);
    let c2_json: Value = c2_resp.json().await.expect("c2 json");
    assert_eq!(c2_json["head"]["epoch"], 2);
    assert_eq!(c2_json["head"]["previous_commit_digest"], c1_digest);
    let c2_digest = c2_json["head"]["commit_digest"]
        .as_str()
        .expect("c2 digest")
        .to_string();

    // Stale equal epoch (2) rejected with 409 Conflict and structured payload.
    let stale_eq = client
        .post(format!("{base_url}/v1/turn-commits/scopes/session-alpha"))
        .bearer_auth(WRITE_TOKEN)
        .json(&json!({ "epoch": 2, "blobs": [] }))
        .send()
        .await
        .expect("stale equal epoch");
    assert_eq!(stale_eq.status(), StatusCode::CONFLICT);
    let stale_eq_json: Value = stale_eq.json().await.expect("stale eq json");
    assert_eq!(stale_eq_json["code"], "stale_epoch");
    assert_eq!(stale_eq_json["scope_id"], "session-alpha");
    assert_eq!(stale_eq_json["attempted_epoch"], 2);
    assert_eq!(stale_eq_json["current_epoch"], 2);
    assert_eq!(stale_eq_json["current_commit_digest"], c2_digest);

    // Stale lower epoch (1) also rejected with 409 Conflict.
    let stale_low = client
        .post(format!("{base_url}/v1/turn-commits/scopes/session-alpha"))
        .bearer_auth(WRITE_TOKEN)
        .json(&json!({ "epoch": 1, "blobs": [] }))
        .send()
        .await
        .expect("stale low epoch");
    assert_eq!(stale_low.status(), StatusCode::CONFLICT);
    let stale_low_json: Value = stale_low.json().await.expect("stale low json");
    assert_eq!(stale_low_json["current_epoch"], 2);
    assert_eq!(stale_low_json["current_commit_digest"], c2_digest);

    // Head still points to complete epoch 2 commit (readable with read-only token).
    let head_resp = client
        .get(format!(
            "{base_url}/v1/turn-commits/scopes/session-alpha/head"
        ))
        .bearer_auth(READ_TOKEN)
        .send()
        .await
        .expect("get head");
    assert_eq!(head_resp.status(), StatusCode::OK);
    let head_json: Value = head_resp.json().await.expect("head json");
    assert_eq!(head_json["head"]["epoch"], 2);
    assert_eq!(head_json["head"]["commit_digest"], c2_digest);
    assert_eq!(head_json["manifest"]["epoch"], 2);

    // Historical commit epoch 1 remains readable and verified.
    let hist_resp = client
        .get(format!(
            "{base_url}/v1/turn-commits/scopes/session-alpha/commits/{c1_digest}"
        ))
        .bearer_auth(READ_TOKEN)
        .send()
        .await
        .expect("get commit 1");
    assert_eq!(hist_resp.status(), StatusCode::OK);
    let hist_json: Value = hist_resp.json().await.expect("hist json");
    assert_eq!(hist_json["epoch"], 1);

    let _ = shutdown.send(());
    let _ = handle.await;
}

#[tokio::test]
async fn turn_commit_routes_enforce_auth_epoch_jump_body_limit_and_no_route_collision() {
    let tmp = TempDir::new("auth-and-bounds");
    let cfg = test_config(tmp.path());
    let (base_url, shutdown, handle) = start_server(cfg).await;
    let client = Client::new();

    // Unauthenticated requests are rejected with 401 Unauthorized on every route.
    assert_eq!(
        client
            .put(format!("{base_url}/v1/turn-commits/blobs"))
            .body("anon")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(format!("{base_url}/v1/turn-commits/scopes/victim"))
            .json(&json!({ "epoch": 1, "blobs": [] }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(format!("{base_url}/v1/turn-commits/scopes/victim/head"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(format!("{base_url}/v1/turn-commits/recover"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(format!("{base_url}/v1/turn-commits/quarantine"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // ReadOnly token cannot write or call admin routes.
    assert_eq!(
        client
            .put(format!("{base_url}/v1/turn-commits/blobs"))
            .bearer_auth(READ_TOKEN)
            .body("nope")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{base_url}/v1/turn-commits/scopes/victim"))
            .bearer_auth(READ_TOKEN)
            .json(&json!({ "epoch": 1, "blobs": [] }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{base_url}/v1/turn-commits/recover"))
            .bearer_auth(WRITE_TOKEN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .get(format!("{base_url}/v1/turn-commits/quarantine"))
            .bearer_auth(WRITE_TOKEN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // Admin token can invoke /recover and /quarantine.
    assert_eq!(
        client
            .post(format!("{base_url}/v1/turn-commits/recover"))
            .bearer_auth(ADMIN_TOKEN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!("{base_url}/v1/turn-commits/quarantine"))
            .bearer_auth(ADMIN_TOKEN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // u64::MAX epoch jump is rejected with 400 Bad Request and does NOT poison the scope.
    assert_eq!(
        client
            .post(format!("{base_url}/v1/turn-commits/scopes/victim"))
            .bearer_auth(WRITE_TOKEN)
            .json(&json!({ "epoch": u64::MAX, "blobs": [] }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        client
            .post(format!("{base_url}/v1/turn-commits/scopes/victim"))
            .bearer_auth(WRITE_TOKEN)
            .json(&json!({ "epoch": 1, "blobs": [] }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // Scopes named "recover" and "quarantine" do not collide with admin routes.
    assert_eq!(
        client
            .post(format!("{base_url}/v1/turn-commits/scopes/recover"))
            .bearer_auth(WRITE_TOKEN)
            .json(&json!({ "epoch": 1, "blobs": [] }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        client
            .post(format!("{base_url}/v1/turn-commits/scopes/quarantine"))
            .bearer_auth(WRITE_TOKEN)
            .json(&json!({ "epoch": 1, "blobs": [] }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    // 3 MiB blob upload succeeds (explicit 64 MiB default body limit, not Axum's 2 MiB default).
    let large_blob = vec![0x5au8; 3 << 20];
    assert_eq!(
        client
            .put(format!("{base_url}/v1/turn-commits/blobs"))
            .bearer_auth(WRITE_TOKEN)
            .body(large_blob)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    let _ = shutdown.send(());
    let _ = handle.await;
}

#[tokio::test]
async fn torn_commit_quarantine_and_zero_partial_read_recovery() {
    let tmp = TempDir::new("torn-recovery");
    let cfg = test_config(tmp.path());
    let tc_root = cfg.storage.data_dir.join("turn-commits");
    let store = TurnCommitStore::new(&tc_root);

    // Commit a valid epoch 1 head.
    let c1 = store
        .commit_turn(
            "scope-chaos-08",
            CommitTurnRequest {
                epoch: 1,
                writer_id: Some("writer-primary".to_string()),
                blobs: vec![TurnBlobInput {
                    path: "artifact/out.txt".to_string(),
                    kind: TurnCommitKind::Artifact,
                    digest: None,
                    size_bytes: None,
                    content_type: Some("text/plain".to_string()),
                    data_base64: Some(
                        base64::engine::general_purpose::STANDARD.encode(b"epoch-1-complete"),
                    ),
                }],
                metadata: BTreeMap::new(),
            },
        )
        .await
        .expect("epoch 1 commit");

    // Simulate a mid-commit crash: leave an unsealed staging directory and a stray temp file.
    let torn_dir = store.staging_dir().join("scope-chaos-08-epoch-2-crashed");
    fs::create_dir_all(&torn_dir).expect("create torn dir");
    fs::write(
        torn_dir.join("state.json"),
        serde_json::to_vec_pretty(&json!({
            "scope_id": "scope-chaos-08",
            "epoch": 2,
            "phase": "sealing",
            "started_at": "2026-12-31T10:00:00Z"
        }))
        .unwrap(),
    )
    .expect("write torn state");
    fs::write(torn_dir.join("manifest.json"), b"{partial-json").expect("write partial manifest");
    fs::write(store.staging_dir().join(".blob-stray-tmp"), b"half-written")
        .expect("write stray tmp");

    // Before recovery: readers MUST still see the complete epoch 1 commit, never partial data.
    let (head_before, manifest_before) = store
        .get_head("scope-chaos-08")
        .await
        .expect("get head before")
        .expect("head exists");
    assert_eq!(head_before.epoch, 1);
    assert_eq!(head_before.commit_digest, c1.head.commit_digest);
    assert_eq!(manifest_before.epoch, 1);

    // Start DepotServer over this directory: startup recovery must automatically quarantine torn entries.
    let (base_url, shutdown, handle) = start_server(cfg).await;
    let client = Client::new();

    // Staging directory must now be empty.
    let remaining: Vec<_> = fs::read_dir(store.staging_dir())
        .expect("read staging")
        .collect();
    assert!(
        remaining.is_empty(),
        "staging dir must be empty after startup recovery"
    );

    // Quarantine must contain both torn entries with reason metadata.
    let q_resp = client
        .get(format!("{base_url}/v1/turn-commits/quarantine"))
        .bearer_auth(ADMIN_TOKEN)
        .send()
        .await
        .expect("list quarantine");
    assert_eq!(q_resp.status(), StatusCode::OK);
    let q_json: Value = q_resp.json().await.expect("quarantine json");
    let entries = q_json["entries"].as_array().expect("entries array");
    assert_eq!(entries.len(), 2);

    // Head pointer must remain strictly at epoch 1.
    let (head_after, _) = store
        .get_head("scope-chaos-08")
        .await
        .expect("get head after")
        .expect("head exists");
    assert_eq!(head_after.epoch, 1);
    assert_eq!(head_after.commit_digest, c1.head.commit_digest);

    // Subsequent epoch 2 commit succeeds cleanly after recovery.
    let c2_resp = client
        .post(format!("{base_url}/v1/turn-commits/scopes/scope-chaos-08"))
        .bearer_auth(WRITE_TOKEN)
        .json(&json!({
            "epoch": 2,
            "blobs": []
        }))
        .send()
        .await
        .expect("epoch 2 after recovery");
    assert_eq!(c2_resp.status(), StatusCode::CREATED);

    let _ = shutdown.send(());
    let _ = handle.await;
}

#[tokio::test]
async fn startup_recovery_failure_fails_closed() {
    let tmp = TempDir::new("startup-fail-closed");
    let cfg = test_config(tmp.path());
    let tc_root = cfg.storage.data_dir.join("turn-commits");
    fs::create_dir_all(&tc_root).expect("create turn-commits root");
    // Corrupt the staging path by making it a regular file so recovery fails.
    fs::write(tc_root.join("staging"), b"not-a-directory").expect("write blocking file");

    let server = DepotServer::bind(cfg).await.expect("bind server");
    let state = server.state().clone();
    let res = server.serve_with_shutdown(std::future::pending()).await;
    assert!(
        res.is_err(),
        "startup must fail closed when turn-commit recovery fails"
    );
    assert!(
        !state.is_ready(),
        "server must never flip readiness to true when startup recovery fails"
    );
}

#[tokio::test]
async fn manifest_tamper_and_missing_blob_detection_in_recovery() {
    let tmp = TempDir::new("manifest-and-blob-tamper");
    let store = TurnCommitStore::new(tmp.path().join("turn-commits"));

    let c1 = store
        .commit_turn("scope-tamper", inline_commit_req(1, b"blob-payload"))
        .await
        .expect("commit");

    // Delete blobs directory: recovery MUST detect the missing referenced blob.
    fs::remove_dir_all(store.blobs_dir()).expect("remove blobs dir");
    let report = store
        .recover_torn_commits()
        .await
        .expect("recover missing blob");
    assert_eq!(report.verified_heads, 0);
    assert_eq!(report.integrity_issues.len(), 1);
    assert!(
        report.integrity_issues[0].reason.contains("missing"),
        "expected missing blob issue, got: {}",
        report.integrity_issues[0].reason
    );

    // Also tamper manifest on disk and verify get_head + recovery catch it.
    let manifest_path = store
        .commits_dir()
        .join("scope-tamper")
        .join(format!("{}.json", c1.head.commit_digest.hex()));
    fs::write(&manifest_path, b"{\"tampered\": true}").expect("tamper manifest");

    let err = store
        .get_head("scope-tamper")
        .await
        .expect_err("tampered manifest must fail read");
    assert!(matches!(err, DepotError::Integrity(_)));

    let report2 = store
        .recover_torn_commits()
        .await
        .expect("recover tampered manifest");
    assert_eq!(report2.verified_heads, 0);
    assert_eq!(report2.integrity_issues.len(), 1);
    assert_eq!(report2.integrity_issues[0].scope_id, "scope-tamper");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_store_instances_cross_process_epoch_fencing() {
    let tmp = TempDir::new("two-instance-fencing");
    let root = tmp.path().join("turn-commits");

    // Race epochs 6 vs 7 across two independent TurnCommitStore instances.
    for i in 0..80 {
        let scope = format!("race-6-7-{i}");
        let a = TurnCommitStore::new(&root);
        let b = TurnCommitStore::new(&root);
        let s1 = scope.clone();
        let s2 = scope.clone();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let barrier2 = barrier.clone();

        let h1 = tokio::spawn(async move {
            barrier.wait().await;
            a.commit_turn(&s1, inline_commit_req(6, b"six")).await
        });
        let h2 = tokio::spawn(async move {
            barrier2.wait().await;
            b.commit_turn(&s2, inline_commit_req(7, b"seven")).await
        });

        let (r1, r2) = (h1.await.unwrap(), h2.await.unwrap());
        let (head, _) = TurnCommitStore::new(&root)
            .get_head(&scope)
            .await
            .expect("get head")
            .expect("head exists");
        if r2.is_ok() {
            assert_eq!(
                head.epoch, 7,
                "epoch 7 was acknowledged for {scope} so head must never regress to 6"
            );
        } else {
            assert!(r1.is_ok(), "at least one writer must succeed");
        }
    }

    // Race duplicate epoch 6 vs 6 across two independent TurnCommitStore instances.
    for i in 0..50 {
        let scope = format!("race-dup-{i}");
        let a = TurnCommitStore::new(&root);
        let b = TurnCommitStore::new(&root);
        let s1 = scope.clone();
        let s2 = scope.clone();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let barrier2 = barrier.clone();

        let h1 = tokio::spawn(async move {
            barrier.wait().await;
            a.commit_turn(&s1, inline_commit_req(6, b"dup-a")).await
        });
        let h2 = tokio::spawn(async move {
            barrier2.wait().await;
            b.commit_turn(&s2, inline_commit_req(6, b"dup-b")).await
        });

        let (r1, r2) = (h1.await.unwrap(), h2.await.unwrap());
        assert!(
            r1.is_ok() ^ r2.is_ok(),
            "exactly one duplicate epoch 6 commit must succeed (r1={}, r2={})",
            r1.is_ok(),
            r2.is_ok()
        );
        let loser = if r1.is_err() { r1 } else { r2 };
        assert!(
            matches!(loser, Err(DepotError::EpochConflict { .. })),
            "losing duplicate epoch must fail with EpochConflict"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_recovery_never_disrupts_live_commits() {
    let tmp = TempDir::new("recover-vs-live");
    let store = TurnCommitStore::new(tmp.path().join("turn-commits"));
    let recover_store = store.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_reader = stop.clone();

    let recover_task = tokio::spawn(async move {
        let mut recover_runs = 0usize;
        while !stop_reader.load(Ordering::Relaxed) {
            let report = recover_store
                .recover_torn_commits()
                .await
                .expect("concurrent recovery must not error");
            assert!(
                report.quarantined.is_empty(),
                "concurrent recovery must never quarantine live commits: {:?}",
                report.quarantined
            );
            recover_runs += 1;
            tokio::task::yield_now().await;
        }
        recover_runs
    });

    for epoch in 1..=100u64 {
        let payload = format!("live-epoch-{epoch}");
        store
            .commit_turn("live-scope", inline_commit_req(epoch, payload.as_bytes()))
            .await
            .unwrap_or_else(|e| panic!("live commit epoch {epoch} failed under recovery: {e}"));
    }

    stop.store(true, Ordering::Relaxed);
    let runs = recover_task.await.expect("recover task");
    assert!(runs > 0, "recovery loop must have executed concurrently");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_readers_never_observe_partial_commit() {
    let tmp = TempDir::new("concurrent-mt");
    let store = Arc::new(TurnCommitStore::new(tmp.path().join("turn-commits")));
    let done = Arc::new(AtomicBool::new(false));

    let mut readers = Vec::new();
    for _ in 0..2 {
        let reader_store = store.clone();
        let reader_done = done.clone();
        readers.push(tokio::spawn(async move {
            let mut last_epoch = 0u64;
            let mut seen = BTreeSet::new();
            while !reader_done.load(Ordering::Acquire) {
                match reader_store.get_head("scope-race").await {
                    Ok(None) => {}
                    Ok(Some((head, manifest))) => {
                        assert_eq!(head.epoch, manifest.epoch);
                        assert!(head.epoch >= last_epoch, "head epoch must never regress");
                        assert_eq!(manifest.blobs.len(), 1);
                        let blob = reader_store
                            .get_blob(&manifest.blobs[0].digest)
                            .await
                            .expect("blob read must never fail")
                            .expect("referenced blob must exist");
                        let expected = format!("payload-for-epoch-{}", head.epoch);
                        assert_eq!(blob, expected.as_bytes());
                        last_epoch = head.epoch;
                        seen.insert(head.epoch);
                    }
                    Err(e) => panic!("concurrent reader observed error: {e}"),
                }
            }
            seen
        }));
    }

    for epoch in 1..=40u64 {
        let payload = format!("payload-for-epoch-{epoch}");
        store
            .commit_turn("scope-race", inline_commit_req(epoch, payload.as_bytes()))
            .await
            .expect("commit succeeds");
    }

    done.store(true, Ordering::Release);
    let mut all_seen = BTreeSet::new();
    for handle in readers {
        all_seen.extend(handle.await.expect("reader task finished without errors"));
    }

    assert!(
        all_seen.len() >= 3 && all_seen.iter().any(|&e| e < 40),
        "multi-threaded readers must observe intermediate committed epochs, saw: {all_seen:?}"
    );

    let (final_head, _) = store
        .get_head("scope-race")
        .await
        .expect("get final head")
        .expect("final head exists");
    assert_eq!(final_head.epoch, 40);
}

#[tokio::test]
async fn object_store_mirroring_and_cold_node_hydration_prevents_epoch_reset() {
    let tmp = TempDir::new("object-store-hydration");
    let obj_store: Arc<dyn agent_depot::ObjectStore> = Arc::new(LocalFsObjectStore::new(
        tmp.path().join("shared-objects"),
        "",
    ));

    // Node A commits epochs 1..=3.
    let node_a = TurnCommitStore::new(tmp.path().join("node-a"))
        .with_object_store(obj_store.clone(), "turn-commits");
    for epoch in 1..=3u64 {
        let payload = format!("node-a-epoch-{epoch}");
        node_a
            .commit_turn("ha-scope", inline_commit_req(epoch, payload.as_bytes()))
            .await
            .expect("node A commit");
    }

    // Node B starts completely cold (empty local directory) sharing the same ObjectStore.
    let node_b = TurnCommitStore::new(tmp.path().join("node-b"))
        .with_object_store(obj_store.clone(), "turn-commits");

    // Cold-start recovery hydrates heads from ObjectStore and verifies manifests & blobs.
    let report = node_b
        .recover_torn_commits()
        .await
        .expect("node B cold recovery");
    assert_eq!(report.verified_heads, 1);
    assert!(report.integrity_issues.is_empty());

    // Node B sees epoch 3 and its blob payload.
    let (head, manifest) = node_b
        .get_head("ha-scope")
        .await
        .expect("node B get head")
        .expect("head hydrated");
    assert_eq!(head.epoch, 3);
    let blob = node_b
        .get_blob(&manifest.blobs[0].digest)
        .await
        .expect("node B get blob")
        .expect("blob hydrated");
    assert_eq!(blob, b"node-a-epoch-3");

    // Node B MUST reject epoch 1..=3 (never resets to epoch 1!).
    let stale = node_b
        .commit_turn("ha-scope", inline_commit_req(1, b"stale"))
        .await
        .expect_err("cold replacement node must reject epoch 1");
    assert!(matches!(
        stale,
        DepotError::EpochConflict {
            current_epoch: 3,
            ..
        }
    ));

    // Node B accepts epoch 4 cleanly.
    let c4 = node_b
        .commit_turn("ha-scope", inline_commit_req(4, b"node-b-epoch-4"))
        .await
        .expect("node B epoch 4");
    assert_eq!(c4.head.epoch, 4);
}

#[tokio::test]
async fn invalid_inputs_rejected_before_staging_and_symlink_quarantine_safe() {
    let tmp = TempDir::new("validation-and-symlink");
    let store = TurnCommitStore::new(tmp.path().join("turn-commits"));
    let outside = tmp.path().join("outside");
    fs::create_dir_all(&outside).expect("create outside dir");

    store.recover_torn_commits().await.expect("init layout");

    // Symlink in staging must NOT allow quarantine-reason.json to be written outside store root.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside, store.staging_dir().join("evil-link"))
            .expect("create symlink");
        let report = store.recover_torn_commits().await.expect("recover symlink");
        assert_eq!(report.quarantined.len(), 1);
        assert!(
            !outside.join("quarantine-reason.json").exists(),
            "quarantine must never follow symlinks outside the store root"
        );
    }

    // Scope ID validation rejects ".", "..", and leading dots.
    assert!(validate_scope_id(".").is_err());
    assert!(validate_scope_id("..").is_err());
    assert!(validate_scope_id(".hidden").is_err());
    assert!(
        store
            .commit_turn(".", inline_commit_req(1, b"x"))
            .await
            .is_err()
    );

    // Blob path validation rejects traversal, absolute, control chars, trailing slash, and "./a".
    for bad in [
        "../x", "/abs", "a/../b", "a\0b", "a\\b", "a\nb", "a\rb", "a/", "./a", "a//b",
    ] {
        assert!(
            validate_blob_path(bad).is_err(),
            "expected blob path {bad:?} to be rejected"
        );
    }

    // Duplicate blob paths rejected BEFORE creating any staging or quarantine dir.
    let quarantine_before = store.list_quarantine().expect("list quarantine").len();
    let mut dup_req = inline_commit_req(1, b"one");
    dup_req
        .blobs
        .push(inline_commit_req(1, b"two").blobs.remove(0));
    assert!(store.commit_turn("dup-scope", dup_req).await.is_err());

    // Invalid blob paths rejected BEFORE creating any staging or quarantine dir.
    for _ in 0..20 {
        let mut bad_req = inline_commit_req(1, b"bad");
        bad_req.blobs[0].path = "../escape".to_string();
        assert!(store.commit_turn("bad-scope", bad_req).await.is_err());
    }
    let quarantine_after = store.list_quarantine().expect("list quarantine").len();
    assert_eq!(
        quarantine_before, quarantine_after,
        "invalid commit requests must not create quarantine directories"
    );
}

#[test]
fn invariant_zero_vendor_storage_hardcoding_across_repository() {
    // Construct forbidden tokens dynamically so this test file contains no raw references.
    let forbidden = [
        ["hoard", "db"].concat(),
        ["lin", "stor"].concat(),
        ["dr", "bd"].concat(),
    ];

    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut stack = vec![repo_root];
    let mut scanned = 0usize;

    while let Some(dir) = stack.pop() {
        let entries = fs::read_dir(&dir)
            .unwrap_or_else(|e| panic!("failed to read dir {}: {e}", dir.display()));
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str == ".git" || name_str == "target" || name_str == "Cargo.lock" {
                continue;
            }
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_dir() {
                stack.push(path);
            } else if meta.file_type().is_file() {
                let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
                if matches!(ext, "rs" | "yaml" | "yml" | "sh" | "toml") {
                    scanned += 1;
                    let content = fs::read_to_string(&path)
                        .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()))
                        .to_ascii_lowercase();
                    for token in &forbidden {
                        assert!(
                            !content.contains(token),
                            "forbidden storage-specific reference '{token}' found in {}",
                            path.display()
                        );
                    }
                }
            }
        }
    }

    assert!(
        scanned > 10,
        "expected to scan repository source files, only scanned {scanned}"
    );
}

struct FlakyObjectStore {
    inner: LocalFsObjectStore,
    down: AtomicBool,
}

#[async_trait::async_trait]
impl agent_depot::ObjectStore for FlakyObjectStore {
    async fn put_object(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
    ) -> agent_depot::Result<agent_depot::PutObjectOutput> {
        if self.down.load(Ordering::SeqCst) {
            return Err(DepotError::ObjectStore("503 unavailable".to_string()));
        }
        self.inner.put_object(key, body, content_type).await
    }

    async fn put_object_if_match(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        expected_etag: Option<&str>,
    ) -> agent_depot::Result<agent_depot::PutObjectOutput> {
        if self.down.load(Ordering::SeqCst) {
            return Err(DepotError::ObjectStore("503 unavailable".to_string()));
        }
        self.inner
            .put_object_if_match(key, body, content_type, expected_etag)
            .await
    }

    async fn get_object(&self, key: &str) -> agent_depot::Result<Option<agent_depot::ObjectData>> {
        self.inner.get_object(key).await
    }

    async fn head_object(
        &self,
        key: &str,
    ) -> agent_depot::Result<Option<agent_depot::ObjectMetadata>> {
        if self.down.load(Ordering::SeqCst) {
            return Err(DepotError::ObjectStore("503 unavailable".to_string()));
        }
        self.inner.head_object(key).await
    }

    async fn list_objects(
        &self,
        prefix: &str,
    ) -> agent_depot::Result<Vec<agent_depot::ObjectSummary>> {
        self.inner.list_objects(prefix).await
    }

    async fn delete_object(&self, key: &str) -> agent_depot::Result<()> {
        self.inner.delete_object(key).await
    }
}

struct GatedObjectStore {
    inner: LocalFsObjectStore,
    gate_put_head: AtomicBool,
    gate_get_head: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl GatedObjectStore {
    fn new(inner: LocalFsObjectStore) -> Self {
        Self {
            inner,
            gate_put_head: AtomicBool::new(false),
            gate_get_head: AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }
}

#[async_trait::async_trait]
impl agent_depot::ObjectStore for GatedObjectStore {
    async fn put_object(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
    ) -> agent_depot::Result<agent_depot::PutObjectOutput> {
        self.inner.put_object(key, body, content_type).await
    }

    async fn put_object_if_match(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        expected_etag: Option<&str>,
    ) -> agent_depot::Result<agent_depot::PutObjectOutput> {
        if key.contains("/heads/") && self.gate_put_head.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner
            .put_object_if_match(key, body, content_type, expected_etag)
            .await
    }

    async fn get_object(&self, key: &str) -> agent_depot::Result<Option<agent_depot::ObjectData>> {
        let res = self.inner.get_object(key).await;
        if key.contains("/heads/") && self.gate_get_head.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        res
    }

    async fn head_object(
        &self,
        key: &str,
    ) -> agent_depot::Result<Option<agent_depot::ObjectMetadata>> {
        self.inner.head_object(key).await
    }

    async fn list_objects(
        &self,
        prefix: &str,
    ) -> agent_depot::Result<Vec<agent_depot::ObjectSummary>> {
        self.inner.list_objects(prefix).await
    }

    async fn delete_object(&self, key: &str) -> agent_depot::Result<()> {
        self.inner.delete_object(key).await
    }
}

/// Regression test for B1: dropping an in-flight `commit_turn` future (e.g. HTTP client
/// disconnect) must NOT release scope or staging locks while the commit is still completing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b1_dropped_commit_future_keeps_locks_until_completion_and_cannot_regress_head() {
    let tmp = TempDir::new("b1-cancel");
    let gated = Arc::new(GatedObjectStore::new(LocalFsObjectStore::new(
        tmp.path().join("objects"),
        "",
    )));
    let store =
        TurnCommitStore::new(tmp.path().join("node")).with_object_store(gated.clone(), "tc");

    for e in 1..=5 {
        store
            .commit_turn("s", inline_commit_req(e, format!("e{e}").as_bytes()))
            .await
            .expect("seed epoch");
    }

    // Arm the gate so epoch 6 pauses inside its critical section (right at head publish).
    gated.gate_put_head.store(true, Ordering::SeqCst);
    let mut epoch6_fut = Box::pin(store.commit_turn("s", inline_commit_req(6, b"six")));

    // Poll epoch 6 until it reaches the gated head publish, then DROP the future
    // (simulating an HTTP client disconnect mid-commit).
    tokio::select! {
        _ = gated.entered.notified() => {}
        res = &mut epoch6_fut => panic!("epoch 6 finished before hitting gate: {res:?}"),
    }
    drop(epoch6_fut);

    // Start epoch 7 while epoch 6's detached task is still paused holding the scope lock.
    let store_for_7 = store.clone();
    let mut epoch7_task = tokio::spawn(async move {
        store_for_7
            .commit_turn("s", inline_commit_req(7, b"seven"))
            .await
    });

    // Epoch 7 must NOT complete while epoch 6 is still in flight.
    let raced = tokio::time::timeout(std::time::Duration::from_millis(150), &mut epoch7_task).await;
    assert!(
        raced.is_err(),
        "epoch 7 must wait for dropped epoch 6 detached task to release scope lock"
    );

    // Release epoch 6; epoch 6 finishes cleanly and then epoch 7 acquires the lock and commits.
    gated.release.notify_one();
    let c7 = epoch7_task
        .await
        .expect("join epoch 7")
        .expect("epoch 7 must succeed after epoch 6 completes");
    assert_eq!(c7.head.epoch, 7);

    // Final head must be epoch 7 (never regressed to 6) and a duplicate epoch 7 must conflict.
    let (final_head, _) = store
        .get_head("s")
        .await
        .expect("get head")
        .expect("head exists");
    assert_eq!(final_head.epoch, 7);
    assert_eq!(final_head.commit_digest, c7.head.commit_digest);

    let dup7 = store
        .commit_turn("s", inline_commit_req(7, b"dup-seven"))
        .await
        .expect_err("duplicate epoch 7 must fail with EpochConflict");
    assert!(matches!(
        dup7,
        DepotError::EpochConflict {
            current_epoch: 7,
            ..
        }
    ));
}

/// Regression test for B2: two warm nodes sharing only `ObjectStore` must fence via conditional
/// CAS so a stale node cannot overwrite a newer epoch committed by another node.
#[tokio::test]
async fn b2_two_node_shared_object_store_cas_fencing_blocks_stale_warm_node() {
    let tmp = TempDir::new("b2-cas");
    let obj_store: Arc<dyn agent_depot::ObjectStore> =
        Arc::new(LocalFsObjectStore::new(tmp.path().join("s3"), ""));
    let mk_node = |name: &str| {
        TurnCommitStore::new(tmp.path().join(name)).with_object_store(obj_store.clone(), "tc")
    };

    let node_a = mk_node("node-a");
    let node_b = mk_node("node-b");

    for e in 1..=5 {
        node_a
            .commit_turn("s", inline_commit_req(e, b"a"))
            .await
            .expect("node A commit");
    }

    node_b.recover_torn_commits().await.expect("node B recover");
    for e in 6..=10 {
        node_b
            .commit_turn("s", inline_commit_req(e, format!("b{e}").as_bytes()))
            .await
            .expect("node B commit");
    }

    // Stale warm Node A attempts epoch 6 -> MUST be rejected with EpochConflict (409).
    let stale = node_a
        .commit_turn("s", inline_commit_req(6, b"zombie"))
        .await
        .expect_err("stale warm node must be fenced by ObjectStore CAS");
    assert!(matches!(
        stale,
        DepotError::EpochConflict {
            attempted_epoch: 6,
            current_epoch: 10,
            ..
        }
    ));

    // Node A's local head is refreshed to epoch 10, and cold Node C sees epoch 10.
    assert_eq!(node_a.get_head("s").await.unwrap().unwrap().0.epoch, 10);
    let node_c = mk_node("node-c");
    assert_eq!(node_c.get_head("s").await.unwrap().unwrap().0.epoch, 10);

    // Cold Node C must also reject epoch 7.
    let stale_c = node_c
        .commit_turn("s", inline_commit_req(7, b"c"))
        .await
        .expect_err("cold node C must reject epoch 7");
    assert!(matches!(
        stale_c,
        DepotError::EpochConflict {
            current_epoch: 10,
            ..
        }
    ));

    // Simultaneous CAS race on epoch 11 between Node A and Node B: exactly one wins.
    let (r_a, r_b) = tokio::join!(
        node_a.commit_turn("s", inline_commit_req(11, b"race-a")),
        node_b.commit_turn("s", inline_commit_req(11, b"race-b")),
    );
    let successes = [r_a.is_ok(), r_b.is_ok()]
        .into_iter()
        .filter(|&ok| ok)
        .count();
    let conflicts = [
        matches!(
            r_a,
            Err(DepotError::EpochConflict {
                current_epoch: 11,
                ..
            })
        ),
        matches!(
            r_b,
            Err(DepotError::EpochConflict {
                current_epoch: 11,
                ..
            })
        ),
    ]
    .into_iter()
    .filter(|&c| c)
    .count();
    assert_eq!(
        successes, 1,
        "exactly one node must win the epoch 11 CAS race"
    );
    assert_eq!(conflicts, 1, "the losing node must receive EpochConflict");
    assert_eq!(node_c.get_head("s").await.unwrap().unwrap().0.epoch, 11);
}

/// Regression test for B3: a stalled reader hydrating an older head from `ObjectStore` must take
/// the per-scope lock and never overwrite a newer locally committed head.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b3_stalled_head_hydration_cannot_overwrite_newer_local_commit() {
    let tmp = TempDir::new("b3-hydrate-race");
    let gated = Arc::new(GatedObjectStore::new(LocalFsObjectStore::new(
        tmp.path().join("s3"),
        "",
    )));
    let node_a =
        TurnCommitStore::new(tmp.path().join("node-a")).with_object_store(gated.clone(), "tc");
    for e in 1..=5 {
        node_a
            .commit_turn("s", inline_commit_req(e, b"a"))
            .await
            .expect("seed epoch");
    }

    let node_b =
        TurnCommitStore::new(tmp.path().join("node-b")).with_object_store(gated.clone(), "tc");

    // Arm gate so the reader fetches epoch 5 from ObjectStore and stalls BEFORE hydrating disk.
    gated.gate_get_head.store(true, Ordering::SeqCst);
    let reader_store = node_b.clone();
    let reader_task = tokio::spawn(async move { reader_store.get_head("s").await });
    gated.entered.notified().await;

    // While the reader is stalled with epoch 5, commit epoch 6 on node B.
    let c6 = node_b
        .commit_turn("s", inline_commit_req(6, b"six"))
        .await
        .expect("commit epoch 6");
    assert_eq!(c6.head.epoch, 6);

    // Now release the stalled reader; it must acquire the scope lock, observe epoch 6 >= 5,
    // and NOT overwrite local head.json.
    gated.release.notify_one();
    let reader_res = reader_task
        .await
        .expect("join reader")
        .expect("reader ok")
        .expect("head present");
    assert_eq!(reader_res.0.epoch, 6);

    let (final_head, _) = node_b
        .get_head("s")
        .await
        .expect("final get_head")
        .expect("final head exists");
    assert_eq!(final_head.epoch, 6);
    assert_eq!(final_head.commit_digest, c6.head.commit_digest);
}

/// Regression test for B4: committing a referenced blob whose earlier upload failed to mirror
/// must either mirror it to `ObjectStore` before sealing or fail closed if `ObjectStore` is down.
#[tokio::test]
async fn b4_commit_mirrors_unmirrored_referenced_blob_or_fails_closed() {
    let tmp = TempDir::new("b4-unmirrored-ref");
    let flaky = Arc::new(FlakyObjectStore {
        inner: LocalFsObjectStore::new(tmp.path().join("s3"), ""),
        down: AtomicBool::new(true),
    });
    let node_a =
        TurnCommitStore::new(tmp.path().join("node-a")).with_object_store(flaky.clone(), "tc");

    let payload = b"referenced-payload-written-while-s3-down";
    let digest = ContentDigest::compute(payload);

    // put_blob writes locally then fails to mirror while ObjectStore is down.
    assert!(node_a.put_blob(payload, None).await.is_err());

    let make_ref_req = |epoch: u64| CommitTurnRequest {
        epoch,
        writer_id: Some("writer-a".to_string()),
        blobs: vec![TurnBlobInput {
            path: "session/ref.bin".to_string(),
            kind: TurnCommitKind::Session,
            digest: Some(digest.clone()),
            size_bytes: None,
            content_type: None,
            data_base64: None,
        }],
        metadata: BTreeMap::new(),
    };

    // While ObjectStore is STILL down, commit by digest must fail closed.
    assert!(node_a.commit_turn("s", make_ref_req(1)).await.is_err());
    assert!(node_a.get_head("s").await.unwrap().is_none());

    // Once ObjectStore recovers, commit by digest mirrors the local blob so cold nodes verify 100%.
    flaky.down.store(false, Ordering::SeqCst);
    let committed = node_a
        .commit_turn("s", make_ref_req(1))
        .await
        .expect("commit must succeed and mirror referenced blob once ObjectStore recovers");
    assert_eq!(committed.head.epoch, 1);

    let node_c =
        TurnCommitStore::new(tmp.path().join("node-c")).with_object_store(flaky.clone(), "tc");
    let report = node_c
        .recover_torn_commits()
        .await
        .expect("cold node recovery");
    assert_eq!(report.verified_heads, 1);
    assert!(
        report.integrity_issues.is_empty(),
        "cold node must verify 100% of referenced blobs: {:?}",
        report.integrity_issues
    );
    assert_eq!(
        node_c.get_blob(&digest).await.unwrap().as_deref(),
        Some(payload.as_slice())
    );
}

/// Regression test for H2: unauthenticated turn-commit requests are rejected in Axum middleware
/// with 401 Unauthorized BEFORE buffering request bodies or parsing JSON.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h2_unauthenticated_requests_rejected_before_buffering_body_or_parsing_json() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let tmp = TempDir::new("h2-preauth-body");
    let cfg = test_config(tmp.path());
    let (base_url, shutdown, handle) = start_server(cfg).await;
    let addr = base_url.strip_prefix("http://").unwrap();

    // 1) Send PUT headers advertising a 60 MiB body with NO Authorization header, without
    // sending any body bytes. Middleware must reject with 401 immediately without waiting for body.
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let declared_len: usize = 60 << 20;
    stream
        .write_all(
            format!(
                "PUT /v1/turn-commits/blobs HTTP/1.1\r\nHost: localhost\r\nContent-Length: {declared_len}\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .expect("write headers");

    let mut resp_buf = [0u8; 256];
    let n = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        stream.read(&mut resp_buf),
    )
    .await
    .expect("server must respond 401 immediately without waiting for 60 MiB body")
    .expect("read response");
    let head = String::from_utf8_lossy(&resp_buf[..n]);
    assert!(
        head.starts_with("HTTP/1.1 401"),
        "expected immediate 401 Unauthorized, got: {head:?}"
    );

    // 2) Anonymous POST with malformed JSON must return 401 Unauthorized (not 400 Bad Request).
    let client = Client::new();
    let bad_json_resp = client
        .post(format!("{base_url}/v1/turn-commits/scopes/s"))
        .header("content-type", "application/json")
        .body("{malformed-json")
        .send()
        .await
        .expect("send malformed json");
    assert_eq!(bad_json_resp.status(), StatusCode::UNAUTHORIZED);

    let _ = shutdown.send(());
    let _ = handle.await;
}
