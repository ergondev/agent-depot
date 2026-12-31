use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agent_depot::{
    BackupManifest, Config, LFS_MEDIA_TYPE, LfsBatchRequest, LfsBatchResponse, LfsObjectSpec,
    LfsOperation, RepoId, compute_sha256,
};
use agent_depot_server::DepotServer;
use agent_depot_server::backup_service::ListBackupsResponse;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, ETAG};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use reqwest::Client;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

const X_AMZ_DATE: HeaderName = HeaderName::from_static("x-amz-date");
const X_AMZ_CONTENT_SHA256: HeaderName = HeaderName::from_static("x-amz-content-sha256");
const X_AMZ_VERSION_ID: HeaderName = HeaderName::from_static("x-amz-version-id");

#[derive(Clone)]
struct StoredObject {
    body: Vec<u8>,
    content_type: String,
    etag: String,
    version_id: String,
}

#[derive(Clone, Default)]
struct MockS3State {
    objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    seen_auth_headers: Arc<Mutex<Vec<String>>>,
    version_seq: Arc<AtomicU64>,
}

impl MockS3State {
    fn record_sigv4(&self, headers: &HeaderMap) -> bool {
        let Some(auth) = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
            return false;
        };
        if !auth.starts_with("AWS4-HMAC-SHA256 Credential=")
            || !auth.contains("SignedHeaders=")
            || !auth.contains("Signature=")
        {
            return false;
        }
        if headers.get(X_AMZ_DATE).is_none() || headers.get(X_AMZ_CONTENT_SHA256).is_none() {
            return false;
        }
        self.seen_auth_headers
            .lock()
            .unwrap()
            .push(auth.to_string());
        true
    }
}

async fn s3_put_object(
    State(state): State<MockS3State>,
    headers: HeaderMap,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    body: Bytes,
) -> Response {
    if !state.record_sigv4(&headers) {
        return (StatusCode::FORBIDDEN, "missing or invalid SigV4 headers").into_response();
    }
    let full_key = format!("{bucket}/{key}");
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    let etag = compute_sha256(&body);
    let version = state.version_seq.fetch_add(1, Ordering::SeqCst) + 1;
    let version_id = format!("ver-{version}");

    state.objects.lock().unwrap().insert(
        full_key,
        StoredObject {
            body: body.to_vec(),
            content_type,
            etag: etag.clone(),
            version_id: version_id.clone(),
        },
    );

    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut()
        .insert(ETAG, HeaderValue::from_str(&format!("\"{etag}\"")).unwrap());
    resp.headers_mut().insert(
        X_AMZ_VERSION_ID,
        HeaderValue::from_str(&version_id).unwrap(),
    );
    resp
}

async fn s3_get_object(
    State(state): State<MockS3State>,
    headers: HeaderMap,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> Response {
    if !state.record_sigv4(&headers) {
        return (StatusCode::FORBIDDEN, "missing or invalid SigV4 headers").into_response();
    }
    let full_key = format!("{bucket}/{key}");
    let entry = state.objects.lock().unwrap().get(&full_key).cloned();
    let Some(obj) = entry else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let len = obj.body.len();
    let mut resp = (StatusCode::OK, obj.body).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_str(&obj.content_type).unwrap(),
    );
    resp.headers_mut().insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&len.to_string()).unwrap(),
    );
    resp.headers_mut().insert(
        ETAG,
        HeaderValue::from_str(&format!("\"{}\"", obj.etag)).unwrap(),
    );
    resp.headers_mut().insert(
        X_AMZ_VERSION_ID,
        HeaderValue::from_str(&obj.version_id).unwrap(),
    );
    resp
}

async fn s3_head_object(
    State(state): State<MockS3State>,
    headers: HeaderMap,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> Response {
    if !state.record_sigv4(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let full_key = format!("{bucket}/{key}");
    let entry = state.objects.lock().unwrap().get(&full_key).cloned();
    let Some(obj) = entry else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_str(&obj.content_type).unwrap(),
    );
    resp.headers_mut().insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&obj.body.len().to_string()).unwrap(),
    );
    resp.headers_mut().insert(
        ETAG,
        HeaderValue::from_str(&format!("\"{}\"", obj.etag)).unwrap(),
    );
    resp.headers_mut().insert(
        X_AMZ_VERSION_ID,
        HeaderValue::from_str(&obj.version_id).unwrap(),
    );
    resp
}

async fn s3_delete_object(
    State(state): State<MockS3State>,
    headers: HeaderMap,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> Response {
    if !state.record_sigv4(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let full_key = format!("{bucket}/{key}");
    state.objects.lock().unwrap().remove(&full_key);
    StatusCode::NO_CONTENT.into_response()
}

async fn s3_list_bucket(
    State(state): State<MockS3State>,
    headers: HeaderMap,
    AxumPath(bucket): AxumPath<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if !state.record_sigv4(&headers) {
        return (StatusCode::FORBIDDEN, "missing or invalid SigV4 headers").into_response();
    }
    let prefix = params.get("prefix").cloned().unwrap_or_default();
    let bucket_prefix = format!("{bucket}/");
    let mut entries: Vec<(String, usize, String)> = state
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(k, v)| {
            let rel = k.strip_prefix(&bucket_prefix)?;
            if prefix.is_empty() || rel.starts_with(&prefix) {
                Some((rel.to_string(), v.body.len(), v.etag.clone()))
            } else {
                None
            }
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>"#,
    );
    for (key, size, etag) in entries {
        xml.push_str(&format!(
            "<Contents><Key>{key}</Key><Size>{size}</Size><ETag>&quot;{etag}&quot;</ETag></Contents>"
        ));
    }
    xml.push_str("</ListBucketResult>");

    let mut resp = (StatusCode::OK, xml).into_response();
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/xml"));
    resp
}

async fn spawn_mock_s3() -> (SocketAddr, MockS3State, oneshot::Sender<()>) {
    let state = MockS3State::default();
    let router = Router::new()
        .route("/{bucket}", get(s3_list_bucket))
        .route(
            "/{bucket}/{*key}",
            put(s3_put_object)
                .get(s3_get_object)
                .head(s3_head_object)
                .delete(s3_delete_object),
        )
        .with_state(state.clone());

    let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .await
        .expect("bind mock s3");
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    (addr, state, tx)
}

fn temp_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "agent-depot-{label}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run_git(cwd: &Path, args: &[&str]) {
    let output = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "Depot Tester")
        .env("GIT_AUTHOR_EMAIL", "tester@example.org")
        .env("GIT_COMMITTER_NAME", "Depot Tester")
        .env("GIT_COMMITTER_EMAIL", "tester@example.org")
        .output()
        .expect("spawn git");
    assert!(
        output.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
}

fn init_sample_repo(dir: &Path) {
    run_git(dir, &["init", "-b", "main"]);
    std::fs::write(dir.join("README.md"), "# sample backup repo\n").unwrap();
    run_git(dir, &["add", "README.md"]);
    run_git(dir, &["commit", "-m", "initial commit"]);
}

#[tokio::test]
async fn mock_s3_backup_and_git_lfs_end_to_end() {
    let (s3_addr, s3_state, s3_shutdown) = spawn_mock_s3().await;
    let work_root = temp_dir("backup-lfs-e2e");
    let upstream_dir = work_root.join("upstream-repo");
    std::fs::create_dir_all(&upstream_dir).unwrap();
    init_sample_repo(&upstream_dir);

    let mut config = Config::default();
    config.server.http_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    config.server.grpc_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    config.storage.data_dir = work_root.join("data");
    config.storage.mirrors_dir = work_root.join("mirrors");
    config.storage.worktrees_dir = work_root.join("worktrees");
    config.storage.icons_dir = work_root.join("icons");
    config.storage.cache_dir = work_root.join("cache");
    config.object_store.endpoint_url = Some(format!("http://{s3_addr}"));
    config.object_store.region = "us-east-1".to_string();
    config.object_store.bucket = "depot-test".to_string();
    config.object_store.prefix = "env-a".to_string();
    config.object_store.path_style = true;
    config.object_store.access_key_id = Some("TESTACCESSKEY".to_string());
    config.object_store.secret_access_key = Some("TESTSECRETKEY".to_string());
    config.backup.default_ref = "main".to_string();
    config.lfs.enabled = true;

    let server = DepotServer::bind(config).await.expect("bind depot server");
    let http_addr = server.http_addr();
    let backup_manager = server.state().backups().clone();
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let task = tokio::spawn(server.serve_with_shutdown(async {
        let _ = shutdown_rx.await;
    }));

    let client = Client::new();
    let base_url = format!("http://{http_addr}");

    // 1. Seed a mirror so archive backup can export it.
    let upstream_url = format!("file://{}", upstream_dir.display());
    let sync_resp = client
        .post(format!("{base_url}/v1/mirrors/acme/demo/sync"))
        .json(&serde_json::json!({ "upstream_url": upstream_url }))
        .send()
        .await
        .unwrap();
    assert_eq!(sync_resp.status(), StatusCode::OK);

    // 2. Trigger on-demand backup via HTTP POST.
    let create_resp = client
        .post(format!("{base_url}/v1/backups/acme/demo"))
        .json(&serde_json::json!({ "ref": "main" }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let manifest: BackupManifest = create_resp.json().await.unwrap();
    assert_eq!(manifest.org, "acme");
    assert_eq!(manifest.repo, "demo");
    assert!(manifest.archive_key.starts_with("archives/acme/demo/"));
    assert!(manifest.archive_key.ends_with(".tar.gz"));
    assert_eq!(manifest.archive_version_id.as_deref(), Some("ver-1"));
    assert!(manifest.size_bytes > 0);

    // Confirm SigV4 prefixing inside mock S3.
    {
        let keys: Vec<String> = s3_state.objects.lock().unwrap().keys().cloned().collect();
        assert!(
            keys.iter()
                .any(|k| k.starts_with("depot-test/env-a/archives/acme/demo/"))
        );
    }

    // 3. List backups via both endpoints.
    let list_all: ListBackupsResponse = client
        .get(format!("{base_url}/v1/backups"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list_all.backups.len(), 1);
    assert_eq!(list_all.backups[0].sha256, manifest.sha256);

    let list_repo: ListBackupsResponse = client
        .get(format!("{base_url}/v1/backups/acme/demo"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list_repo.backups.len(), 1);

    // 4. Restore backup and verify digest matches.
    let restore_path = work_root.join("restored.tar.gz");
    let restored_size = backup_manager
        .restore_backup(&manifest, &restore_path)
        .await
        .unwrap();
    assert_eq!(restored_size, manifest.size_bytes);
    let restored_bytes = std::fs::read(&restore_path).unwrap();
    assert_eq!(compute_sha256(&restored_bytes), manifest.sha256);

    // Ensure RepoId validation still matches mirror layout.
    let _repo_id = RepoId::new("git", "acme", "demo").unwrap();

    // 5. Git LFS Batch API upload -> PUT -> already-present skip -> verify -> download.
    let payload = b"large-binary-lfs-payload-for-round-trip-verification".to_vec();
    let oid = compute_sha256(&payload);
    let size = payload.len() as u64;

    let upload_batch_req = LfsBatchRequest {
        operation: LfsOperation::Upload,
        transfers: vec!["basic".to_string()],
        objects: vec![LfsObjectSpec {
            oid: oid.clone(),
            size,
        }],
        hash_algo: Some("sha256".to_string()),
    };

    let batch_resp = client
        .post(format!("{base_url}/lfs/acme/demo/objects/batch"))
        .header(CONTENT_TYPE, LFS_MEDIA_TYPE)
        .json(&upload_batch_req)
        .send()
        .await
        .unwrap();
    assert_eq!(batch_resp.status(), StatusCode::OK);
    assert_eq!(
        batch_resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some(LFS_MEDIA_TYPE)
    );
    let batch: LfsBatchResponse = batch_resp.json().await.unwrap();
    assert_eq!(batch.objects.len(), 1);
    let actions = batch.objects[0].actions.as_ref().expect("upload actions");
    let upload_action = actions.get("upload").expect("upload href");
    let verify_action = actions.get("verify").expect("verify href");

    // 5a. Reject digest mismatch with 422.
    let bad_put = client
        .put(&upload_action.href)
        .body(b"corrupted-payload".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(bad_put.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 5b. Upload verified payload.
    let put_resp = client
        .put(&upload_action.href)
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);
    assert!(put_resp.headers().get(X_AMZ_VERSION_ID).is_some());

    // Confirm LFS key layout in bucket.
    let expected_s3_key = format!(
        "depot-test/env-a/lfs/acme/demo/{}/{}/{oid}",
        &oid[0..2],
        &oid[2..4]
    );
    assert!(
        s3_state
            .objects
            .lock()
            .unwrap()
            .contains_key(&expected_s3_key)
    );

    // 5c. Subsequent upload batch omits actions because the object already exists.
    let skip_batch: LfsBatchResponse = client
        .post(format!("{base_url}/lfs/acme/demo/objects/batch"))
        .header(CONTENT_TYPE, LFS_MEDIA_TYPE)
        .json(&upload_batch_req)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(skip_batch.objects[0].actions.is_none());
    assert!(skip_batch.objects[0].error.is_none());

    // 5d. Verify object.
    let verify_resp = client
        .post(&verify_action.href)
        .header(CONTENT_TYPE, LFS_MEDIA_TYPE)
        .json(&LfsObjectSpec {
            oid: oid.clone(),
            size,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(verify_resp.status(), StatusCode::OK);

    // 5e. Download batch + GET object.
    let download_batch: LfsBatchResponse = client
        .post(format!("{base_url}/lfs/acme/demo/objects/batch"))
        .header(CONTENT_TYPE, LFS_MEDIA_TYPE)
        .json(&LfsBatchRequest {
            operation: LfsOperation::Download,
            transfers: vec!["basic".to_string()],
            objects: vec![LfsObjectSpec {
                oid: oid.clone(),
                size,
            }],
            hash_algo: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let dl_href = download_batch.objects[0]
        .actions
        .as_ref()
        .unwrap()
        .get("download")
        .unwrap()
        .href
        .clone();

    let dl_resp = client.get(&dl_href).send().await.unwrap();
    assert_eq!(dl_resp.status(), StatusCode::OK);
    assert_eq!(
        dl_resp.headers().get(ETAG).and_then(|v| v.to_str().ok()),
        Some(format!("\"{oid}\"").as_str())
    );
    let dl_bytes = dl_resp.bytes().await.unwrap();
    assert_eq!(dl_bytes.as_ref(), payload.as_slice());

    // 6. Verify Prometheus metrics are exposed.
    let metrics_text = client
        .get(format!("{base_url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains("agent_depot_backups_total{result=\"ok\",trigger=\"manual\"} 1"));
    assert!(
        metrics_text
            .contains("agent_depot_lfs_requests_total{operation=\"upload\",result=\"ok\"} 1")
    );
    assert!(
        metrics_text
            .contains("agent_depot_lfs_requests_total{operation=\"upload\",result=\"rejected\"} 1")
    );
    assert!(
        metrics_text
            .contains("agent_depot_lfs_requests_total{operation=\"download\",result=\"ok\"} 1")
    );
    assert!(metrics_text.contains(&format!(
        "agent_depot_lfs_bytes_total{{direction=\"upload\"}} {size}"
    )));
    assert!(metrics_text.contains(&format!(
        "agent_depot_lfs_bytes_total{{direction=\"download\"}} {size}"
    )));

    // Confirm SigV4 headers were validated on every S3 call.
    assert!(!s3_state.seen_auth_headers.lock().unwrap().is_empty());

    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("depot server shut down in time")
        .expect("depot server task panicked")
        .expect("depot server returned error");

    let _ = s3_shutdown.send(());
    let _ = std::fs::remove_dir_all(&work_root);
}
