use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use agent_depot::{
    CommitTurnRequest, Config, ContentDigest, DepotError, TurnBlobInput, TurnCommitKind,
    TurnCommitStore,
};
use agent_depot_server::DepotServer;
use base64::Engine as _;
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tokio::sync::oneshot;

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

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
    let (base_url, shutdown, handle) = start_server(cfg).await;
    let client = Client::new();

    // Upload a reusable blob via HTTP.
    let shared_bytes = b"shared-session-context-v1";
    let shared_digest = ContentDigest::compute(shared_bytes);
    let put_resp = client
        .put(format!("{base_url}/v1/turn-commits/blobs"))
        .header("x-content-digest", shared_digest.as_str())
        .body(shared_bytes.to_vec())
        .send()
        .await
        .expect("put blob");
    assert_eq!(put_resp.status(), StatusCode::CREATED);
    let put_json: Value = put_resp.json().await.expect("put json");
    assert_eq!(put_json["digest"], shared_digest.as_str());
    assert_eq!(put_json["deduplicated"], false);

    // Deduplicated re-upload returns 200 OK with deduplicated: true.
    let dedup_resp = client
        .put(format!("{base_url}/v1/turn-commits/blobs"))
        .body(shared_bytes.to_vec())
        .send()
        .await
        .expect("dedup put");
    assert_eq!(dedup_resp.status(), StatusCode::OK);
    let dedup_json: Value = dedup_resp.json().await.expect("dedup json");
    assert_eq!(dedup_json["deduplicated"], true);

    // Reject epoch 0.
    let zero_resp = client
        .post(format!("{base_url}/v1/turn-commits/session-alpha"))
        .json(&json!({ "epoch": 0, "blobs": [] }))
        .send()
        .await
        .expect("zero epoch");
    assert_eq!(zero_resp.status(), StatusCode::BAD_REQUEST);

    // Commit epoch 1 with one referenced blob and one inline base64 blob.
    let inline_bytes = b"workspace-diff-epoch-1";
    let inline_b64 = base64::engine::general_purpose::STANDARD.encode(inline_bytes);
    let c1_resp = client
        .post(format!("{base_url}/v1/turn-commits/session-alpha"))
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
        .post(format!("{base_url}/v1/turn-commits/session-alpha"))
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
        .post(format!("{base_url}/v1/turn-commits/session-alpha"))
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
        .post(format!("{base_url}/v1/turn-commits/session-alpha"))
        .json(&json!({ "epoch": 1, "blobs": [] }))
        .send()
        .await
        .expect("stale low epoch");
    assert_eq!(stale_low.status(), StatusCode::CONFLICT);
    let stale_low_json: Value = stale_low.json().await.expect("stale low json");
    assert_eq!(stale_low_json["current_epoch"], 2);
    assert_eq!(stale_low_json["current_commit_digest"], c2_digest);

    // Head still points to complete epoch 2 commit.
    let head_resp = client
        .get(format!("{base_url}/v1/turn-commits/session-alpha/head"))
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
            "{base_url}/v1/turn-commits/session-alpha/commits/{c1_digest}"
        ))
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
        .post(format!("{base_url}/v1/turn-commits/scope-chaos-08"))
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
async fn manifest_tamper_detection_on_read() {
    let tmp = TempDir::new("manifest-tamper");
    let store = TurnCommitStore::new(tmp.path().join("turn-commits"));

    let c1 = store
        .commit_turn(
            "scope-tamper",
            CommitTurnRequest {
                epoch: 1,
                writer_id: None,
                blobs: Vec::new(),
                metadata: BTreeMap::new(),
            },
        )
        .await
        .expect("commit");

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

    let report = store.recover_torn_commits().await.expect("recover scan");
    assert_eq!(report.integrity_issues.len(), 1);
    assert_eq!(report.integrity_issues[0].scope_id, "scope-tamper");
}

#[tokio::test]
async fn concurrent_readers_never_observe_partial_commit() {
    let tmp = TempDir::new("concurrent");
    let store = Arc::new(TurnCommitStore::new(tmp.path().join("turn-commits")));

    let reader_store = store.clone();
    let reader = tokio::spawn(async move {
        let mut last_epoch = 0u64;
        for _ in 0..200 {
            if let Ok(Some((head, manifest))) = reader_store.get_head("scope-race").await {
                assert_eq!(head.epoch, manifest.epoch);
                assert!(head.epoch >= last_epoch, "head epoch must never regress");
                last_epoch = head.epoch;
            }
            tokio::task::yield_now().await;
        }
    });

    for epoch in 1..=25u64 {
        let payload = format!("payload-for-epoch-{epoch}");
        store
            .commit_turn(
                "scope-race",
                CommitTurnRequest {
                    epoch,
                    writer_id: Some("race-writer".to_string()),
                    blobs: vec![TurnBlobInput {
                        path: "session/state.txt".to_string(),
                        kind: TurnCommitKind::Session,
                        digest: None,
                        size_bytes: None,
                        content_type: Some("text/plain".to_string()),
                        data_base64: Some(
                            base64::engine::general_purpose::STANDARD.encode(payload.as_bytes()),
                        ),
                    }],
                    metadata: BTreeMap::new(),
                },
            )
            .await
            .expect("commit succeeds");
    }

    reader.await.expect("reader task finished without errors");
    let (final_head, _) = store
        .get_head("scope-race")
        .await
        .expect("get final head")
        .expect("final head exists");
    assert_eq!(final_head.epoch, 25);
}

#[test]
fn invariant_zero_vendor_storage_hardcoding_in_turn_commit_modules() {
    // Construct forbidden tokens dynamically so this test file contains no raw references.
    let forbidden = [
        ["hoard", "db"].concat(),
        ["lin", "stor"].concat(),
        ["dr", "bd"].concat(),
    ];

    let files = [
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../agent-depot/src/turn_commits.rs"),
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/turn_commits_service.rs"),
    ];

    for file in &files {
        let content = fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", file.display()))
            .to_ascii_lowercase();
        for token in &forbidden {
            assert!(
                !content.contains(token),
                "forbidden storage-specific reference '{token}' found in {}",
                file.display()
            );
        }
    }
}
