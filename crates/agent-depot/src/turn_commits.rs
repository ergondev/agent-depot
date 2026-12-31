//! Content-addressed bundle store with atomic turn-end commit handoff and torn-commit fencing.
//!
//! All persistence uses standard POSIX filesystem primitives (write, `sync_all`, atomic `rename`,
//! parent-directory `sync_all`, and advisory `flock` cross-process locks) and optionally mirrors
//! immutable objects, sealed manifests, and head pointers through the crate's S3-compatible
//! [`ObjectStore`] trait.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::error::{DepotError, Result};
use crate::icons::compute_sha256;
use crate::s3::ObjectStore;

/// Current schema version for [`TurnCommitManifest`].
pub const TURN_COMMIT_SCHEMA_VERSION: u32 = 1;

/// Digest prefix required for content-addressed references.
pub const SHA256_DIGEST_PREFIX: &str = "sha256:";

/// Maximum allowed length for a `scope_id` segment.
pub const MAX_SCOPE_ID_LEN: usize = 128;

/// Default maximum single-commit epoch increment above the current head epoch
/// (or above 0 for an initial commit). Prevents `u64::MAX` lockout poisoning.
pub const DEFAULT_MAX_EPOCH_JUMP: u64 = 1024;

/// Default maximum HTTP request body size in bytes for turn-commit blob uploads
/// and commit payloads (64 MiB).
pub const DEFAULT_MAX_TURN_COMMIT_BODY_BYTES: usize = 64 * 1024 * 1024;

const OBJECT_STORE_MAX_RETRIES: usize = 3;

static STAGING_NONCE: AtomicU64 = AtomicU64::new(0);

/// Validated content-addressed SHA-256 digest formatted as `sha256:<64-lowercase-hex>`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ContentDigest(String);

impl ContentDigest {
    /// Compute the `sha256:<hex>` digest of `bytes`.
    pub fn compute(bytes: &[u8]) -> Self {
        let hex = compute_sha256(bytes);
        Self(format!("{SHA256_DIGEST_PREFIX}{hex}"))
    }

    /// Parse and validate a `sha256:<64-lowercase-hex>` digest string.
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        let hex = trimmed.strip_prefix(SHA256_DIGEST_PREFIX).ok_or_else(|| {
            DepotError::Integrity(format!(
                "invalid content digest '{trimmed}': expected '{SHA256_DIGEST_PREFIX}<64-hex>'"
            ))
        })?;
        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(DepotError::Integrity(format!(
                "invalid content digest '{trimmed}': expected 64 hexadecimal characters"
            )));
        }
        Ok(Self(format!(
            "{SHA256_DIGEST_PREFIX}{}",
            hex.to_ascii_lowercase()
        )))
    }

    /// Return the full `sha256:<hex>` string.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Return the 64-character lowercase hex portion without the `sha256:` prefix.
    pub fn hex(&self) -> &str {
        self.0.strip_prefix(SHA256_DIGEST_PREFIX).unwrap_or(&self.0)
    }

    /// Return the 2-character fan-out directory prefix.
    pub fn prefix(&self) -> &str {
        &self.hex()[..2]
    }
}

impl fmt::Display for ContentDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for ContentDigest {
    type Error = DepotError;

    fn try_from(value: String) -> Result<Self> {
        Self::parse(&value)
    }
}

impl From<ContentDigest> for String {
    fn from(value: ContentDigest) -> Self {
        value.0
    }
}

/// Classification of an immutable blob inside a turn-end commit bundle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnCommitKind {
    /// Session state, transcripts, or checkpoints.
    Session,
    /// Workspace snapshot or patch bundle.
    Workspace,
    /// Output or intermediate build artifact.
    Artifact,
}

/// Verified reference to an immutable blob included in a [`TurnCommitManifest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnBlobRef {
    pub path: String,
    pub digest: ContentDigest,
    pub size_bytes: u64,
    pub kind: TurnCommitKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}

/// Input item for a turn-end commit request.
///
/// Callers may either reference an already-stored blob by `digest`, or pass
/// `data_base64` to store and verify the blob atomically as part of the commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnBlobInput {
    pub path: String,
    pub kind: TurnCommitKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<ContentDigest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_base64: Option<String>,
}

/// Sealed immutable manifest committed at the end of a turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnCommitManifest {
    pub schema_version: u32,
    pub scope_id: String,
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_commit_digest: Option<ContentDigest>,
    pub blobs: Vec<TurnBlobRef>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    pub committed_at: DateTime<Utc>,
}

impl TurnCommitManifest {
    /// Serialize the manifest deterministically as JSON bytes.
    pub fn to_canonical_json(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec_pretty(self)?)
    }

    /// Compute the SHA-256 content digest of the canonical manifest JSON.
    pub fn sealed_digest(&self) -> Result<ContentDigest> {
        let bytes = self.to_canonical_json()?;
        Ok(ContentDigest::compute(&bytes))
    }
}

/// Atomic head pointer for a single `scope_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnHead {
    pub scope_id: String,
    pub epoch: u64,
    pub commit_digest: ContentDigest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_commit_digest: Option<ContentDigest>,
    pub committed_at: DateTime<Utc>,
}

/// Request payload for an atomic turn-end commit handoff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitTurnRequest {
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_id: Option<String>,
    #[serde(default)]
    pub blobs: Vec<TurnBlobInput>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

/// Result returned after storing a content-addressed blob.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutBlobResult {
    pub digest: ContentDigest,
    pub size_bytes: u64,
    pub deduplicated: bool,
}

/// Result returned after an atomic turn-end commit succeeds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitTurnResult {
    pub head: TurnHead,
    pub manifest: TurnCommitManifest,
    pub stored_blobs: usize,
    pub deduplicated_blobs: usize,
}

/// Metadata recorded when a torn/incomplete staging entry is quarantined.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuarantineEntry {
    pub quarantine_id: String,
    pub original_name: String,
    pub reason: String,
    pub quarantined_at: DateTime<Utc>,
    pub file_count: usize,
}

/// Head pointer integrity anomaly detected during recovery verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadIntegrityIssue {
    pub scope_id: String,
    pub epoch: u64,
    pub commit_digest: String,
    pub reason: String,
}

/// Summary of a startup or on-demand recovery scan.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub quarantined: Vec<QuarantineEntry>,
    pub verified_heads: usize,
    pub integrity_issues: Vec<HeadIntegrityIssue>,
}

/// Staging phase metadata written to `staging/<id>/state.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StagingState {
    scope_id: String,
    epoch: u64,
    phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    commit_digest: Option<ContentDigest>,
    started_at: DateTime<Utc>,
}

/// Pre-validated blob input resolved before any staging directory is created.
enum ValidatedBlobInput {
    Inline {
        path: String,
        kind: TurnCommitKind,
        content_type: Option<String>,
        bytes: Vec<u8>,
        digest: ContentDigest,
    },
    Referenced {
        path: String,
        kind: TurnCommitKind,
        content_type: Option<String>,
        digest: ContentDigest,
        expected_size: Option<u64>,
    },
}

/// Content-addressed bundle store with atomic turn-end commit handoff and fencing.
#[derive(Clone)]
pub struct TurnCommitStore {
    root_dir: PathBuf,
    object_store: Option<Arc<dyn ObjectStore>>,
    object_prefix: String,
    max_epoch_jump: u64,
    scope_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
}

impl TurnCommitStore {
    /// Open or initialize a [`TurnCommitStore`] rooted at `root_dir`.
    pub fn new(root_dir: impl Into<PathBuf>) -> Self {
        Self {
            root_dir: root_dir.into(),
            object_store: None,
            object_prefix: "turn-commits".to_string(),
            max_epoch_jump: DEFAULT_MAX_EPOCH_JUMP,
            scope_locks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Optionally mirror immutable blobs, sealed manifests, and heads to an S3-compatible
    /// [`ObjectStore`].
    pub fn with_object_store(
        mut self,
        store: Arc<dyn ObjectStore>,
        prefix: impl Into<String>,
    ) -> Self {
        let trimmed = prefix.into().trim().trim_matches('/').to_string();
        self.object_store = Some(store);
        if !trimmed.is_empty() {
            self.object_prefix = trimmed;
        }
        self
    }

    /// Override the maximum single-commit epoch jump allowed above the current head epoch.
    pub fn with_max_epoch_jump(mut self, max_epoch_jump: u64) -> Self {
        self.max_epoch_jump = max_epoch_jump.max(1);
        self
    }

    /// Return the configured maximum single-commit epoch jump.
    pub fn max_epoch_jump(&self) -> u64 {
        self.max_epoch_jump
    }

    /// Return the root directory for local POSIX storage.
    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    /// Return the `blobs/` directory path.
    pub fn blobs_dir(&self) -> PathBuf {
        self.root_dir.join("blobs")
    }

    /// Return the `commits/` directory path.
    pub fn commits_dir(&self) -> PathBuf {
        self.root_dir.join("commits")
    }

    /// Return the `heads/` directory path.
    pub fn heads_dir(&self) -> PathBuf {
        self.root_dir.join("heads")
    }

    /// Return the `staging/` directory path.
    pub fn staging_dir(&self) -> PathBuf {
        self.root_dir.join("staging")
    }

    /// Return the `quarantine/` directory path.
    pub fn quarantine_dir(&self) -> PathBuf {
        self.root_dir.join("quarantine")
    }

    /// Return the `locks/` directory path used for cross-process advisory file locks.
    pub fn locks_dir(&self) -> PathBuf {
        self.root_dir.join("locks")
    }

    fn ensure_layout_sync(&self) -> Result<()> {
        ensure_layout_at(&self.root_dir)
    }

    fn blob_path(&self, digest: &ContentDigest) -> PathBuf {
        self.blobs_dir().join(digest.prefix()).join(digest.hex())
    }

    fn commit_scope_dir(&self, scope_id: &str) -> PathBuf {
        self.commits_dir().join(scope_id)
    }

    fn commit_path(&self, scope_id: &str, digest: &ContentDigest) -> PathBuf {
        self.commit_scope_dir(scope_id)
            .join(format!("{}.json", digest.hex()))
    }

    fn head_path(&self, scope_id: &str) -> PathBuf {
        self.heads_dir().join(format!("{scope_id}.json"))
    }

    fn scope_lock_path(&self, scope_id: &str) -> PathBuf {
        self.locks_dir().join(format!("scope-{scope_id}.lock"))
    }

    fn staging_lock_path(&self, entry_name: &str) -> PathBuf {
        self.locks_dir().join(format!("staging-{entry_name}.lock"))
    }

    fn blob_object_key(&self, digest: &ContentDigest) -> String {
        format!(
            "{}/blobs/{}/{}",
            self.object_prefix,
            digest.prefix(),
            digest.hex()
        )
    }

    fn commit_object_key(&self, scope_id: &str, digest: &ContentDigest) -> String {
        format!(
            "{}/commits/{scope_id}/{}.json",
            self.object_prefix,
            digest.hex()
        )
    }

    fn head_object_key(&self, scope_id: &str) -> String {
        format!("{}/heads/{scope_id}.json", self.object_prefix)
    }

    fn heads_object_prefix(&self) -> String {
        format!("{}/heads/", self.object_prefix)
    }

    async fn scope_lock(&self, scope_id: &str) -> Arc<Mutex<()>> {
        let mut map = self.scope_locks.lock().await;
        map.entry(scope_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    async fn run_blocking<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce() -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        tokio::task::spawn_blocking(f)
            .await
            .map_err(|e| DepotError::Internal(format!("blocking storage task failed: {e}")))?
    }

    /// Store an immutable content-addressed blob, verifying SHA-256 on write and deduplicating.
    pub async fn put_blob(
        &self,
        bytes: &[u8],
        expected_digest: Option<&ContentDigest>,
    ) -> Result<PutBlobResult> {
        let actual = ContentDigest::compute(bytes);
        if let Some(expected) = expected_digest
            && expected != &actual
        {
            return Err(DepotError::Integrity(format!(
                "blob digest mismatch on write: expected {expected}, computed {actual}"
            )));
        }

        let root_dir = self.root_dir.clone();
        let target = self.blob_path(&actual);
        let blobs_dir = self.blobs_dir();
        let staging_dir = self.staging_dir();
        let actual_clone = actual.clone();
        let data = bytes.to_vec();
        let data_for_fs = data.clone();

        let deduplicated = self
            .run_blocking(move || {
                ensure_layout_at(&root_dir)?;
                if target.exists() {
                    let existing = fs::read(&target)?;
                    let existing_digest = ContentDigest::compute(&existing);
                    if existing_digest != actual_clone {
                        return Err(DepotError::Integrity(format!(
                            "stored blob '{actual_clone}' failed integrity check: computed {existing_digest}"
                        )));
                    }
                    // Complete the POSIX durability chain even on the dedup path.
                    sync_file(&target)?;
                    if let Some(parent) = target.parent() {
                        sync_dir(parent)?;
                    }
                    sync_dir(&blobs_dir)?;
                    Ok(true)
                } else {
                    let tmp_name = format!(
                        ".blob-{}-{}-{}",
                        actual_clone.hex(),
                        std::process::id(),
                        next_nonce()
                    );
                    let lock_path = root_dir
                        .join("locks")
                        .join(format!("staging-{tmp_name}.lock"));
                    let _staging_lock = FileLockGuard::lock_exclusive(&lock_path)?;
                    let tmp_path = staging_dir.join(&tmp_name);
                    let res = (|| -> Result<()> {
                        write_file_durable(&tmp_path, &data_for_fs)?;
                        if let Some(parent) = target.parent() {
                            fs::create_dir_all(parent)?;
                            sync_dir(&blobs_dir)?;
                            fs::rename(&tmp_path, &target)?;
                            sync_dir(parent)?;
                        }
                        sync_dir(&staging_dir)?;
                        Ok(())
                    })();
                    if res.is_err() {
                        let _ = fs::remove_file(&tmp_path);
                        let _ = sync_dir(&staging_dir);
                    }
                    let _ = fs::remove_file(&lock_path);
                    res?;
                    Ok(false)
                }
            })
            .await?;

        if let Some(store) = &self.object_store {
            let key = self.blob_object_key(&actual);
            let needs_upload = !deduplicated || store.head_object(&key).await?.is_none();
            if needs_upload {
                put_object_with_retry(store.as_ref(), &key, data, "application/octet-stream")
                    .await?;
            }
        }

        Ok(PutBlobResult {
            digest: actual,
            size_bytes: bytes.len() as u64,
            deduplicated,
        })
    }

    /// Retrieve an immutable blob by digest, verifying SHA-256 on read and hydrating local cache on miss.
    pub async fn get_blob(&self, digest: &ContentDigest) -> Result<Option<Vec<u8>>> {
        let path = self.blob_path(digest);
        let local = self
            .run_blocking(move || {
                if path.is_file() {
                    Ok(Some(fs::read(&path)?))
                } else {
                    Ok(None)
                }
            })
            .await?;

        let (bytes, hydrated_from_remote) = match local {
            Some(bytes) => (bytes, false),
            None => {
                let Some(store) = &self.object_store else {
                    return Ok(None);
                };
                let key = self.blob_object_key(digest);
                let Some(obj) = store.get_object(&key).await? else {
                    return Ok(None);
                };
                (obj.body, true)
            }
        };

        let actual = ContentDigest::compute(&bytes);
        if &actual != digest {
            return Err(DepotError::Integrity(format!(
                "blob '{digest}' failed integrity check on read: computed {actual}"
            )));
        }

        if hydrated_from_remote {
            let root_dir = self.root_dir.clone();
            let target = self.blob_path(digest);
            let blobs_dir = self.blobs_dir();
            let staging_dir = self.staging_dir();
            let hex = digest.hex().to_string();
            let hydrate_bytes = bytes.clone();
            let _ = self
                .run_blocking(move || {
                    ensure_layout_at(&root_dir)?;
                    if target.is_file() {
                        return Ok(());
                    }
                    let tmp_name = format!(
                        ".hydrate-blob-{hex}-{}-{}",
                        std::process::id(),
                        next_nonce()
                    );
                    let lock_path = root_dir
                        .join("locks")
                        .join(format!("staging-{tmp_name}.lock"));
                    let _lock = FileLockGuard::lock_exclusive(&lock_path)?;
                    let tmp_path = staging_dir.join(&tmp_name);
                    let res = (|| -> Result<()> {
                        write_file_durable(&tmp_path, &hydrate_bytes)?;
                        if let Some(parent) = target.parent() {
                            fs::create_dir_all(parent)?;
                            sync_dir(&blobs_dir)?;
                            fs::rename(&tmp_path, &target)?;
                            sync_dir(parent)?;
                        }
                        sync_dir(&staging_dir)?;
                        Ok(())
                    })();
                    if res.is_err() {
                        let _ = fs::remove_file(&tmp_path);
                    }
                    let _ = fs::remove_file(&lock_path);
                    res
                })
                .await;
        }

        Ok(Some(bytes))
    }

    /// Return `true` if a blob with `digest` exists locally or in the configured object store.
    pub async fn blob_exists(&self, digest: &ContentDigest) -> Result<bool> {
        let path = self.blob_path(digest);
        let local_exists = self.run_blocking(move || Ok(path.is_file())).await?;
        if local_exists {
            return Ok(true);
        }
        if let Some(store) = &self.object_store {
            let key = self.blob_object_key(digest);
            return Ok(store.head_object(&key).await?.is_some());
        }
        Ok(false)
    }

    /// Atomically commit a turn-end bundle using staging -> verification -> seal -> pointer swap.
    ///
    /// Enforces cross-process monotone `epoch` fencing and bounded epoch jumps:
    /// - If `request.epoch <= current_head.epoch`, returns [`DepotError::EpochConflict`] without
    ///   modifying staging or head state.
    /// - If `request.epoch - current_epoch > max_epoch_jump`, returns [`DepotError::TurnCommit`].
    /// - All request inputs are validated before any staging directory is created.
    pub async fn commit_turn(
        &self,
        scope_id: &str,
        request: CommitTurnRequest,
    ) -> Result<CommitTurnResult> {
        validate_scope_id(scope_id)?;
        if request.epoch == 0 {
            return Err(DepotError::TurnCommit(
                "epoch must be >= 1 for turn-end commits".to_string(),
            ));
        }

        // Validate all blob paths, uniqueness, base64 payloads, sizes, and digests BEFORE
        // creating any staging directory so invalid requests leave zero quarantine entries.
        let validated_blobs = prevalidate_blob_inputs(&request.blobs)?;

        // Run the entire locked commit critical section on a detached task that owns the
        // in-process scope lock, cross-process scope flock, and staging flock until the commit
        // finishes or cleanly quarantines. If the caller (for example an HTTP request handler on
        // client disconnect) drops this future mid-flight, the detached task runs to completion
        // holding its locks so no concurrent epoch can race or regress the head.
        let store = self.clone();
        let scope_owned = scope_id.to_string();
        let handle = tokio::spawn(async move {
            store
                .commit_turn_detached(&scope_owned, request, validated_blobs)
                .await
        });
        handle
            .await
            .map_err(|e| DepotError::Internal(format!("detached commit task failed: {e}")))?
    }

    async fn commit_turn_detached(
        &self,
        scope_id: &str,
        request: CommitTurnRequest,
        validated_blobs: Vec<ValidatedBlobInput>,
    ) -> Result<CommitTurnResult> {
        let root_dir = self.root_dir.clone();
        self.run_blocking(move || ensure_layout_at(&root_dir))
            .await?;

        let mem_lock = self.scope_lock(scope_id).await;
        let _mem_guard = mem_lock.lock_owned().await;

        // Cross-process advisory flock held from head read/hydration through head swap + fsync.
        let scope_lock_path = self.scope_lock_path(scope_id);
        let _file_lock = self
            .run_blocking(move || FileLockGuard::lock_exclusive(&scope_lock_path))
            .await?;

        let (current_head, observed_remote_etag) =
            self.read_head_and_etag_under_lock(scope_id).await?;
        let base_epoch = current_head.as_ref().map_or(0, |h| h.epoch);
        if let Some(ref head) = current_head
            && request.epoch <= head.epoch
        {
            return Err(DepotError::EpochConflict {
                scope_id: scope_id.to_string(),
                attempted_epoch: request.epoch,
                current_epoch: head.epoch,
                current_commit_digest: head.commit_digest.as_str().to_string(),
            });
        }

        if request.epoch.saturating_sub(base_epoch) > self.max_epoch_jump {
            return Err(DepotError::TurnCommit(format!(
                "epoch jump too large for scope '{scope_id}': attempted {} from current epoch {base_epoch} (max jump {})",
                request.epoch, self.max_epoch_jump
            )));
        }

        let stage_name = format!(
            "{scope_id}-epoch-{}-{}-{}",
            request.epoch,
            std::process::id(),
            next_nonce()
        );
        let stage_dir = self.staging_dir().join(&stage_name);
        let stage_lock_path = self.staging_lock_path(&stage_name);
        let staging_dir = self.staging_dir();

        // Acquire per-staging-entry flock BEFORE creating `stage_dir` so concurrent
        // `recover_torn_commits()` can never quarantine a live commit.
        let stage_lock_path_for_acquire = stage_lock_path.clone();
        let stage_dir_for_create = stage_dir.clone();
        let staging_dir_for_create = staging_dir.clone();
        let _staging_lock = self
            .run_blocking(move || {
                let guard = FileLockGuard::lock_exclusive(&stage_lock_path_for_acquire)?;
                fs::create_dir_all(&stage_dir_for_create)?;
                sync_dir(&staging_dir_for_create)?;
                Ok(guard)
            })
            .await?;

        let commit_res = self
            .execute_staged_commit(
                scope_id,
                &request,
                validated_blobs,
                current_head.as_ref(),
                observed_remote_etag.as_deref(),
                &stage_dir,
            )
            .await;

        let quarantine_dir = self.quarantine_dir();
        let scope_owned = scope_id.to_string();
        let epoch = request.epoch;
        match commit_res {
            Ok(result) => {
                // Only clean staging after the head pointer swap has been fsynced.
                let _ = self
                    .run_blocking(move || {
                        let _ = fs::remove_dir_all(&stage_dir);
                        let _ = sync_dir(&staging_dir);
                        let _ = fs::remove_file(&stage_lock_path);
                        Ok(())
                    })
                    .await;
                Ok(result)
            }
            Err(err) => {
                let reason =
                    format!("failed commit for scope '{scope_owned}' epoch {epoch}: {err}");
                let _ = self
                    .run_blocking(move || {
                        let _ = quarantine_entry(&stage_dir, &quarantine_dir, &reason);
                        let _ = sync_dir(&staging_dir);
                        let _ = sync_dir(&quarantine_dir);
                        let _ = fs::remove_file(&stage_lock_path);
                        Ok(())
                    })
                    .await;
                Err(err)
            }
        }
    }

    async fn execute_staged_commit(
        &self,
        scope_id: &str,
        request: &CommitTurnRequest,
        validated_blobs: Vec<ValidatedBlobInput>,
        current_head: Option<&TurnHead>,
        observed_remote_etag: Option<&str>,
        stage_dir: &Path,
    ) -> Result<CommitTurnResult> {
        let state_path = stage_dir.join("state.json");
        let initial_state = StagingState {
            scope_id: scope_id.to_string(),
            epoch: request.epoch,
            phase: "staging".to_string(),
            commit_digest: None,
            started_at: Utc::now(),
        };
        let state_bytes = serde_json::to_vec_pretty(&initial_state)?;
        let state_path_clone = state_path.clone();
        self.run_blocking(move || write_file_durable(&state_path_clone, &state_bytes))
            .await?;

        let mut blob_refs = Vec::with_capacity(validated_blobs.len());
        let mut stored_blobs = 0usize;
        let mut deduplicated_blobs = 0usize;

        for input in validated_blobs {
            let resolved = match input {
                ValidatedBlobInput::Inline {
                    path,
                    kind,
                    content_type,
                    bytes,
                    digest,
                } => {
                    let put = self.put_blob(&bytes, Some(&digest)).await?;
                    if put.deduplicated {
                        deduplicated_blobs += 1;
                    } else {
                        stored_blobs += 1;
                    }
                    TurnBlobRef {
                        path,
                        digest: put.digest,
                        size_bytes: put.size_bytes,
                        kind,
                        content_type,
                    }
                }
                ValidatedBlobInput::Referenced {
                    path,
                    kind,
                    content_type,
                    digest,
                    expected_size,
                } => {
                    let Some(bytes) = self.get_blob(&digest).await? else {
                        return Err(DepotError::NotFound(format!(
                            "referenced blob '{digest}' for path '{path}' not found"
                        )));
                    };
                    if let Some(expected_len) = expected_size
                        && expected_len != bytes.len() as u64
                    {
                        return Err(DepotError::Integrity(format!(
                            "size mismatch for blob '{path}': expected {expected_len}, got {}",
                            bytes.len()
                        )));
                    }
                    // Confirm the referenced blob is durable in ObjectStore before sealing the
                    // manifest. If an earlier upload wrote locally while ObjectStore was down,
                    // mirror the verified local bytes now and fail closed if mirroring fails.
                    if let Some(store) = &self.object_store {
                        let key = self.blob_object_key(&digest);
                        if store.head_object(&key).await?.is_none() {
                            put_object_with_retry(
                                store.as_ref(),
                                &key,
                                bytes.clone(),
                                "application/octet-stream",
                            )
                            .await?;
                        }
                    }
                    deduplicated_blobs += 1;
                    TurnBlobRef {
                        path,
                        digest,
                        size_bytes: bytes.len() as u64,
                        kind,
                        content_type,
                    }
                }
            };
            blob_refs.push(resolved);
        }

        blob_refs.sort_by(|a, b| a.path.cmp(&b.path).then_with(|| a.digest.cmp(&b.digest)));

        let committed_at = Utc::now();
        let manifest = TurnCommitManifest {
            schema_version: TURN_COMMIT_SCHEMA_VERSION,
            scope_id: scope_id.to_string(),
            epoch: request.epoch,
            writer_id: request.writer_id.clone(),
            previous_commit_digest: current_head.map(|h| h.commit_digest.clone()),
            blobs: blob_refs,
            metadata: request.metadata.clone(),
            committed_at,
        };

        let manifest_bytes = manifest.to_canonical_json()?;
        let commit_digest = ContentDigest::compute(&manifest_bytes);

        let sealing_state = StagingState {
            scope_id: scope_id.to_string(),
            epoch: request.epoch,
            phase: "sealing".to_string(),
            commit_digest: Some(commit_digest.clone()),
            started_at: initial_state.started_at,
        };
        let sealing_bytes = serde_json::to_vec_pretty(&sealing_state)?;
        let staged_manifest = stage_dir.join("manifest.json");
        let commits_dir = self.commits_dir();
        let commit_dir = self.commit_scope_dir(scope_id);
        let final_manifest = self.commit_path(scope_id, &commit_digest);
        let manifest_bytes_for_fs = manifest_bytes.clone();
        let commit_digest_for_fs = commit_digest.clone();

        self.run_blocking(move || {
            write_file_durable(&state_path, &sealing_bytes)?;
            write_file_durable(&staged_manifest, &manifest_bytes_for_fs)?;

            fs::create_dir_all(&commit_dir)?;
            sync_dir(&commits_dir)?;
            fs::rename(&staged_manifest, &final_manifest)?;
            sync_dir(&commit_dir)?;

            // Verify the sealed manifest on disk before mirroring or advancing the head pointer.
            let disk_manifest = fs::read(&final_manifest)?;
            let disk_digest = ContentDigest::compute(&disk_manifest);
            if disk_digest != commit_digest_for_fs {
                return Err(DepotError::Integrity(format!(
                    "sealed manifest failed read-back check: expected {commit_digest_for_fs}, got {disk_digest}"
                )));
            }
            Ok(())
        })
        .await?;

        let head = TurnHead {
            scope_id: scope_id.to_string(),
            epoch: request.epoch,
            commit_digest: commit_digest.clone(),
            previous_commit_digest: current_head.map(|h| h.commit_digest.clone()),
            committed_at,
        };
        let head_bytes = serde_json::to_vec_pretty(&head)?;

        if let Some(store) = &self.object_store {
            let manifest_key = self.commit_object_key(scope_id, &commit_digest);
            put_object_with_retry(
                store.as_ref(),
                &manifest_key,
                manifest_bytes,
                "application/json",
            )
            .await?;

            let head_key = self.head_object_key(scope_id);
            match put_object_if_match_with_retry(
                store.as_ref(),
                &head_key,
                head_bytes.clone(),
                "application/json",
                observed_remote_etag,
                &head,
            )
            .await
            {
                Ok(()) => {}
                Err(DepotError::PreconditionFailed(msg)) => {
                    // Another node won the CAS race on ObjectStore. Refresh local head if remote
                    // is newer (we still hold the scope lock) and return a structured 409 conflict.
                    if let Ok(Some(remote_obj)) = store.get_object(&head_key).await
                        && let Ok(remote_head) =
                            serde_json::from_slice::<TurnHead>(&remote_obj.body)
                        && remote_head.scope_id == scope_id
                    {
                        let root_dir = self.root_dir.clone();
                        let scope_owned = scope_id.to_string();
                        let remote_head_clone = remote_head.clone();
                        let remote_bytes = remote_obj.body;
                        let _ = self
                            .run_blocking(move || {
                                write_head_if_newer_under_lock_sync(
                                    &root_dir,
                                    &scope_owned,
                                    remote_head_clone,
                                    &remote_bytes,
                                )
                            })
                            .await;
                        return Err(DepotError::EpochConflict {
                            scope_id: scope_id.to_string(),
                            attempted_epoch: request.epoch,
                            current_epoch: remote_head.epoch,
                            current_commit_digest: remote_head.commit_digest.as_str().to_string(),
                        });
                    }
                    return Err(DepotError::Conflict(format!(
                        "concurrent head update detected for scope '{scope_id}': {msg}"
                    )));
                }
                Err(err) => return Err(err),
            }
        }

        // Atomic pointer swap: readers see either the previous complete commit or the new one.
        let staged_head = stage_dir.join("head.json");
        let final_head = self.head_path(scope_id);
        let heads_dir = self.heads_dir();
        self.run_blocking(move || {
            write_file_durable(&staged_head, &head_bytes)?;
            fs::rename(&staged_head, &final_head)?;
            sync_dir(&heads_dir)?;
            Ok(())
        })
        .await?;

        Ok(CommitTurnResult {
            head,
            manifest,
            stored_blobs,
            deduplicated_blobs,
        })
    }

    /// Return the current committed [`TurnHead`] and verified [`TurnCommitManifest`] for `scope_id`.
    pub async fn get_head(&self, scope_id: &str) -> Result<Option<(TurnHead, TurnCommitManifest)>> {
        validate_scope_id(scope_id)?;
        let Some(head) = self.read_head_or_hydrate(scope_id).await? else {
            return Ok(None);
        };
        let manifest = self
            .get_commit(scope_id, &head.commit_digest)
            .await?
            .ok_or_else(|| {
                DepotError::Integrity(format!(
                    "head pointer for '{scope_id}' epoch {} references missing manifest {}",
                    head.epoch, head.commit_digest
                ))
            })?;
        Ok(Some((head, manifest)))
    }

    /// Retrieve a sealed [`TurnCommitManifest`] by digest, verifying its SHA-256 checksum and
    /// hydrating local cache on miss when an object store is configured.
    pub async fn get_commit(
        &self,
        scope_id: &str,
        commit_digest: &ContentDigest,
    ) -> Result<Option<TurnCommitManifest>> {
        validate_scope_id(scope_id)?;
        let path = self.commit_path(scope_id, commit_digest);
        let local = self
            .run_blocking(move || {
                if path.is_file() {
                    Ok(Some(fs::read(&path)?))
                } else {
                    Ok(None)
                }
            })
            .await?;

        let (bytes, hydrated_from_remote) = match local {
            Some(bytes) => (bytes, false),
            None => {
                let Some(store) = &self.object_store else {
                    return Ok(None);
                };
                let key = self.commit_object_key(scope_id, commit_digest);
                let Some(obj) = store.get_object(&key).await? else {
                    return Ok(None);
                };
                (obj.body, true)
            }
        };

        let actual = ContentDigest::compute(&bytes);
        if &actual != commit_digest {
            return Err(DepotError::Integrity(format!(
                "commit manifest '{commit_digest}' for scope '{scope_id}' failed integrity check: computed {actual}"
            )));
        }

        let manifest: TurnCommitManifest = serde_json::from_slice(&bytes).map_err(|e| {
            DepotError::Integrity(format!(
                "commit manifest '{commit_digest}' for scope '{scope_id}' is invalid JSON: {e}"
            ))
        })?;

        if hydrated_from_remote {
            let root_dir = self.root_dir.clone();
            let commits_dir = self.commits_dir();
            let commit_dir = self.commit_scope_dir(scope_id);
            let final_manifest = self.commit_path(scope_id, commit_digest);
            let staging_dir = self.staging_dir();
            let hex = commit_digest.hex().to_string();
            let scope_owned = scope_id.to_string();
            let _ = self
                .run_blocking(move || {
                    ensure_layout_at(&root_dir)?;
                    if final_manifest.is_file() {
                        return Ok(());
                    }
                    let tmp_name = format!(
                        ".hydrate-commit-{scope_owned}-{hex}-{}-{}",
                        std::process::id(),
                        next_nonce()
                    );
                    let lock_path = root_dir
                        .join("locks")
                        .join(format!("staging-{tmp_name}.lock"));
                    let _lock = FileLockGuard::lock_exclusive(&lock_path)?;
                    let tmp_path = staging_dir.join(&tmp_name);
                    let res = (|| -> Result<()> {
                        write_file_durable(&tmp_path, &bytes)?;
                        fs::create_dir_all(&commit_dir)?;
                        sync_dir(&commits_dir)?;
                        fs::rename(&tmp_path, &final_manifest)?;
                        sync_dir(&commit_dir)?;
                        sync_dir(&staging_dir)?;
                        Ok(())
                    })();
                    if res.is_err() {
                        let _ = fs::remove_file(&tmp_path);
                    }
                    let _ = fs::remove_file(&lock_path);
                    res
                })
                .await;
        }

        Ok(Some(manifest))
    }

    /// Scan `staging/` and quarantine incomplete/torn commits without disrupting live writers
    /// or advancing any head pointer.
    ///
    /// Also hydrates mirrored heads from any configured [`ObjectStore`] and verifies every
    /// committed head's manifest checksum and referenced blobs.
    pub async fn recover_torn_commits(&self) -> Result<RecoveryReport> {
        let root_dir = self.root_dir.clone();
        self.run_blocking(move || ensure_layout_at(&root_dir))
            .await?;

        // Hydrate any heads present in the object store that are missing or newer than local.
        if let Some(store) = &self.object_store {
            let prefix = self.heads_object_prefix();
            let objects = store.list_objects(&prefix).await?;
            for summary in objects {
                if let Some(file_name) = summary.key.strip_prefix(&prefix)
                    && let Some(scope_id) = file_name.strip_suffix(".json")
                    && validate_scope_id(scope_id).is_ok()
                {
                    let _ = self.read_head_or_hydrate(scope_id).await?;
                }
            }
        }

        let staging = self.staging_dir();
        let quarantine = self.quarantine_dir();
        let locks = self.locks_dir();
        let quarantined = self
            .run_blocking(move || {
                let mut quarantined = Vec::new();
                if staging.is_dir() {
                    let mut entries: Vec<PathBuf> = fs::read_dir(&staging)?
                        .filter_map(|e| e.ok().map(|de| de.path()))
                        .collect();
                    entries.sort();

                    for entry_path in entries {
                        let Some(entry_name) = entry_path.file_name().and_then(|n| n.to_str())
                        else {
                            continue;
                        };
                        let lock_path = locks.join(format!("staging-{entry_name}.lock"));
                        // Non-blocking lock probe: if a live writer holds this staging lock, skip it!
                        let Some(_lock_guard) = FileLockGuard::try_lock_exclusive(&lock_path)?
                        else {
                            continue;
                        };

                        // Re-check existence without following symlinks in case the live writer
                        // just finished and cleaned up right before we acquired the lock.
                        if fs::symlink_metadata(&entry_path).is_err() {
                            let _ = fs::remove_file(&lock_path);
                            continue;
                        }

                        let reason = describe_torn_staging_entry(&entry_path);
                        let q = quarantine_entry(&entry_path, &quarantine, &reason)?;
                        let _ = fs::remove_file(&lock_path);
                        quarantined.push(q);
                    }
                    sync_dir(&staging)?;
                    sync_dir(&quarantine)?;
                }
                Ok(quarantined)
            })
            .await?;

        let mut report = RecoveryReport {
            quarantined,
            verified_heads: 0,
            integrity_issues: Vec::new(),
        };

        let heads = self.heads_dir();
        let head_files = self
            .run_blocking(move || {
                if !heads.is_dir() {
                    return Ok(Vec::new());
                }
                let mut files: Vec<PathBuf> = fs::read_dir(&heads)?
                    .filter_map(|e| e.ok().map(|de| de.path()))
                    .filter(|p| {
                        fs::symlink_metadata(p)
                            .map(|m| m.file_type().is_file())
                            .unwrap_or(false)
                            && p.extension().and_then(|e| e.to_str()) == Some("json")
                    })
                    .collect();
                files.sort();
                Ok(files)
            })
            .await?;

        for head_path in head_files {
            let scope_fallback = head_path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("unknown")
                .to_string();
            let head_path_clone = head_path.clone();
            let raw = match self
                .run_blocking(move || Ok(fs::read(&head_path_clone)?))
                .await
            {
                Ok(b) => b,
                Err(e) => {
                    report.integrity_issues.push(HeadIntegrityIssue {
                        scope_id: scope_fallback,
                        epoch: 0,
                        commit_digest: String::new(),
                        reason: format!("failed to read head file: {e}"),
                    });
                    continue;
                }
            };
            let head: TurnHead = match serde_json::from_slice(&raw) {
                Ok(h) => h,
                Err(e) => {
                    report.integrity_issues.push(HeadIntegrityIssue {
                        scope_id: scope_fallback,
                        epoch: 0,
                        commit_digest: String::new(),
                        reason: format!("corrupt head JSON: {e}"),
                    });
                    continue;
                }
            };
            match self.get_commit(&head.scope_id, &head.commit_digest).await {
                Ok(Some(manifest)) => {
                    if manifest.scope_id != head.scope_id || manifest.epoch != head.epoch {
                        let reason = format!(
                            "manifest scope/epoch mismatch: expected {}/{}, got {}/{}",
                            head.scope_id, head.epoch, manifest.scope_id, manifest.epoch
                        );
                        report.integrity_issues.push(HeadIntegrityIssue {
                            scope_id: head.scope_id,
                            epoch: head.epoch,
                            commit_digest: head.commit_digest.as_str().to_string(),
                            reason,
                        });
                        continue;
                    }
                    let mut all_blobs_ok = true;
                    for blob_ref in &manifest.blobs {
                        match self.get_blob(&blob_ref.digest).await {
                            Ok(Some(bytes)) => {
                                if bytes.len() as u64 != blob_ref.size_bytes {
                                    all_blobs_ok = false;
                                    report.integrity_issues.push(HeadIntegrityIssue {
                                        scope_id: head.scope_id.clone(),
                                        epoch: head.epoch,
                                        commit_digest: head.commit_digest.as_str().to_string(),
                                        reason: format!(
                                            "referenced blob '{}' ({}) size mismatch: expected {}, got {}",
                                            blob_ref.path,
                                            blob_ref.digest,
                                            blob_ref.size_bytes,
                                            bytes.len()
                                        ),
                                    });
                                }
                            }
                            Ok(None) => {
                                all_blobs_ok = false;
                                report.integrity_issues.push(HeadIntegrityIssue {
                                    scope_id: head.scope_id.clone(),
                                    epoch: head.epoch,
                                    commit_digest: head.commit_digest.as_str().to_string(),
                                    reason: format!(
                                        "referenced blob '{}' ({}) is missing",
                                        blob_ref.path, blob_ref.digest
                                    ),
                                });
                            }
                            Err(e) => {
                                all_blobs_ok = false;
                                report.integrity_issues.push(HeadIntegrityIssue {
                                    scope_id: head.scope_id.clone(),
                                    epoch: head.epoch,
                                    commit_digest: head.commit_digest.as_str().to_string(),
                                    reason: format!(
                                        "referenced blob '{}' ({}) failed verification: {e}",
                                        blob_ref.path, blob_ref.digest
                                    ),
                                });
                            }
                        }
                    }
                    if all_blobs_ok {
                        report.verified_heads += 1;
                    }
                }
                Ok(None) => {
                    report.integrity_issues.push(HeadIntegrityIssue {
                        scope_id: head.scope_id,
                        epoch: head.epoch,
                        commit_digest: head.commit_digest.as_str().to_string(),
                        reason: "referenced commit manifest is missing".to_string(),
                    });
                }
                Err(e) => {
                    report.integrity_issues.push(HeadIntegrityIssue {
                        scope_id: head.scope_id,
                        epoch: head.epoch,
                        commit_digest: head.commit_digest.as_str().to_string(),
                        reason: e.to_string(),
                    });
                }
            }
        }

        Ok(report)
    }

    /// List all quarantined torn/incomplete staging entries.
    pub fn list_quarantine(&self) -> Result<Vec<QuarantineEntry>> {
        let dir = self.quarantine_dir();
        let Ok(dir_meta) = fs::symlink_metadata(&dir) else {
            return Ok(Vec::new());
        };
        if !dir_meta.file_type().is_dir() {
            return Ok(Vec::new());
        }
        let mut entries = Vec::new();
        for item in fs::read_dir(&dir)? {
            let item = item?;
            let path = item.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if !meta.file_type().is_dir() {
                continue;
            }
            let reason_path = path.join("quarantine-reason.json");
            let Ok(reason_meta) = fs::symlink_metadata(&reason_path) else {
                continue;
            };
            if reason_meta.file_type().is_file() {
                let raw = fs::read(&reason_path)?;
                if let Ok(parsed) = serde_json::from_slice::<QuarantineEntry>(&raw) {
                    entries.push(parsed);
                }
            }
        }
        entries.sort_by(|a, b| a.quarantine_id.cmp(&b.quarantine_id));
        Ok(entries)
    }

    /// Async wrapper around [`Self::list_quarantine`] executing filesystem I/O in `spawn_blocking`.
    pub async fn list_quarantine_async(&self) -> Result<Vec<QuarantineEntry>> {
        let store = self.clone();
        self.run_blocking(move || store.list_quarantine()).await
    }

    /// Read local and (when configured) remote head + ETag while the caller ALREADY holds
    /// the in-process scope mutex and cross-process scope flock.
    async fn read_head_and_etag_under_lock(
        &self,
        scope_id: &str,
    ) -> Result<(Option<TurnHead>, Option<String>)> {
        let path = self.head_path(scope_id);
        let scope_owned = scope_id.to_string();
        let local = self
            .run_blocking(move || read_head_file_sync(&path, &scope_owned))
            .await?;

        let Some(store) = &self.object_store else {
            return Ok((local, None));
        };

        let key = self.head_object_key(scope_id);
        let Some((remote_bytes, remote_etag)) = store.get_with_etag(&key).await? else {
            return Ok((local, None));
        };
        let remote_head: TurnHead = serde_json::from_slice(&remote_bytes).map_err(|e| {
            DepotError::Integrity(format!(
                "corrupt mirrored head pointer for scope '{scope_id}': {e}"
            ))
        })?;
        if remote_head.scope_id != scope_id {
            return Err(DepotError::Integrity(format!(
                "mirrored head pointer scope mismatch: expected '{scope_id}', got '{}'",
                remote_head.scope_id
            )));
        }

        let effective_head = if local.as_ref().is_none_or(|l| remote_head.epoch > l.epoch) {
            let root_dir = self.root_dir.clone();
            let scope_for_write = scope_id.to_string();
            let written = self
                .run_blocking(move || {
                    write_head_if_newer_under_lock_sync(
                        &root_dir,
                        &scope_for_write,
                        remote_head,
                        &remote_bytes,
                    )
                })
                .await?;
            Some(written)
        } else {
            local
        };

        Ok((effective_head, Some(remote_etag)))
    }

    async fn read_head_or_hydrate(&self, scope_id: &str) -> Result<Option<TurnHead>> {
        let path = self.head_path(scope_id);
        let scope_owned = scope_id.to_string();
        let local = self
            .run_blocking(move || read_head_file_sync(&path, &scope_owned))
            .await?;

        let Some(store) = &self.object_store else {
            return Ok(local);
        };
        let key = self.head_object_key(scope_id);
        let Some(obj) = store.get_object(&key).await? else {
            return Ok(local);
        };
        let remote_head: TurnHead = serde_json::from_slice(&obj.body).map_err(|e| {
            DepotError::Integrity(format!(
                "corrupt mirrored head pointer for scope '{scope_id}': {e}"
            ))
        })?;
        if remote_head.scope_id != scope_id {
            return Err(DepotError::Integrity(format!(
                "mirrored head pointer scope mismatch: expected '{scope_id}', got '{}'",
                remote_head.scope_id
            )));
        }

        if local.as_ref().is_some_and(|l| l.epoch >= remote_head.epoch) {
            return Ok(local);
        }

        // Hydrate local head under the per-scope lock on a detached task so a stalled or
        // cancelled reader can never overwrite a newer locally committed head.
        let hydrated = self
            .hydrate_head_locked(scope_id, remote_head, obj.body)
            .await?;
        Ok(Some(hydrated))
    }

    async fn hydrate_head_locked(
        &self,
        scope_id: &str,
        candidate_head: TurnHead,
        candidate_bytes: Vec<u8>,
    ) -> Result<TurnHead> {
        let store = self.clone();
        let scope_owned = scope_id.to_string();
        let handle = tokio::spawn(async move {
            let root_dir = store.root_dir.clone();
            let scope_lock_path = store.scope_lock_path(&scope_owned);
            let mem_lock = store.scope_lock(&scope_owned).await;
            let _mem_guard = mem_lock.lock_owned().await;

            store
                .run_blocking(move || {
                    ensure_layout_at(&root_dir)?;
                    let _scope_flock = FileLockGuard::lock_exclusive(&scope_lock_path)?;
                    write_head_if_newer_under_lock_sync(
                        &root_dir,
                        &scope_owned,
                        candidate_head,
                        &candidate_bytes,
                    )
                })
                .await
        });
        handle
            .await
            .map_err(|e| DepotError::Internal(format!("head hydration task failed: {e}")))?
    }

    #[allow(dead_code)]
    fn ensure_layout(&self) -> Result<()> {
        self.ensure_layout_sync()
    }
}

fn write_head_if_newer_under_lock_sync(
    root_dir: &Path,
    scope_id: &str,
    candidate_head: TurnHead,
    candidate_bytes: &[u8],
) -> Result<TurnHead> {
    ensure_layout_at(root_dir)?;
    let heads_dir = root_dir.join("heads");
    let staging_dir = root_dir.join("staging");
    let final_head = heads_dir.join(format!("{scope_id}.json"));

    if let Some(existing) = read_head_file_sync(&final_head, scope_id)?
        && existing.epoch >= candidate_head.epoch
    {
        return Ok(existing);
    }

    let tmp_name = format!(
        ".hydrate-head-{scope_id}-{}-{}",
        std::process::id(),
        next_nonce()
    );
    let lock_path = root_dir
        .join("locks")
        .join(format!("staging-{tmp_name}.lock"));
    let _lock = FileLockGuard::lock_exclusive(&lock_path)?;
    let tmp_path = staging_dir.join(&tmp_name);
    let res = (|| -> Result<()> {
        write_file_durable(&tmp_path, candidate_bytes)?;
        fs::rename(&tmp_path, &final_head)?;
        sync_dir(&heads_dir)?;
        sync_dir(&staging_dir)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    let _ = fs::remove_file(&lock_path);
    res?;
    Ok(candidate_head)
}

fn read_head_file_sync(path: &Path, scope_id: &str) -> Result<Option<TurnHead>> {
    if !path.is_file() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    let head: TurnHead = serde_json::from_slice(&bytes).map_err(|e| {
        DepotError::Integrity(format!("corrupt head pointer for scope '{scope_id}': {e}"))
    })?;
    Ok(Some(head))
}

fn ensure_layout_at(root_dir: &Path) -> Result<()> {
    fs::create_dir_all(root_dir)?;
    for sub in [
        "blobs",
        "commits",
        "heads",
        "staging",
        "quarantine",
        "locks",
    ] {
        let dir = root_dir.join(sub);
        fs::create_dir_all(&dir)?;
        sync_dir(&dir)?;
    }
    sync_dir(root_dir)?;
    Ok(())
}

fn prevalidate_blob_inputs(blobs: &[TurnBlobInput]) -> Result<Vec<ValidatedBlobInput>> {
    let mut seen_paths = HashSet::with_capacity(blobs.len());
    let mut validated = Vec::with_capacity(blobs.len());

    for input in blobs {
        validate_blob_path(&input.path)?;
        if !seen_paths.insert(input.path.as_str()) {
            return Err(DepotError::TurnCommit(format!(
                "duplicate blob path '{}' in commit request",
                input.path
            )));
        }
        match (&input.data_base64, &input.digest) {
            (Some(b64), expected) => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(b64.trim())
                    .map_err(|e| {
                        DepotError::TurnCommit(format!(
                            "invalid base64 payload for blob '{}': {e}",
                            input.path
                        ))
                    })?;
                if let Some(expected_len) = input.size_bytes
                    && expected_len != bytes.len() as u64
                {
                    return Err(DepotError::Integrity(format!(
                        "size mismatch for blob '{}': expected {expected_len}, got {}",
                        input.path,
                        bytes.len()
                    )));
                }
                let actual = ContentDigest::compute(&bytes);
                if let Some(exp) = expected
                    && exp != &actual
                {
                    return Err(DepotError::Integrity(format!(
                        "blob digest mismatch for '{}': expected {exp}, computed {actual}",
                        input.path
                    )));
                }
                validated.push(ValidatedBlobInput::Inline {
                    path: input.path.clone(),
                    kind: input.kind,
                    content_type: input.content_type.clone(),
                    bytes,
                    digest: actual,
                });
            }
            (None, Some(digest)) => {
                validated.push(ValidatedBlobInput::Referenced {
                    path: input.path.clone(),
                    kind: input.kind,
                    content_type: input.content_type.clone(),
                    digest: digest.clone(),
                    expected_size: input.size_bytes,
                });
            }
            (None, None) => {
                return Err(DepotError::TurnCommit(format!(
                    "blob '{}' must specify either 'digest' or 'data_base64'",
                    input.path
                )));
            }
        }
    }

    Ok(validated)
}

async fn put_object_with_retry(
    store: &dyn ObjectStore,
    key: &str,
    body: Vec<u8>,
    content_type: &str,
) -> Result<()> {
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match store.put_object(key, body.clone(), content_type).await {
            Ok(_) => return Ok(()),
            Err(err) if attempt < OBJECT_STORE_MAX_RETRIES => {
                let backoff_ms = 25u64 * (1u64 << (attempt - 1));
                tracing::warn!(
                    key = %key,
                    attempt,
                    error = %err,
                    "object store upload failed; retrying"
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn put_object_if_match_with_retry(
    store: &dyn ObjectStore,
    key: &str,
    body: Vec<u8>,
    content_type: &str,
    expected_etag: Option<&str>,
    expected_head: &TurnHead,
) -> Result<()> {
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match store
            .put_object_if_match(key, body.clone(), content_type, expected_etag)
            .await
        {
            Ok(_) => return Ok(()),
            Err(DepotError::PreconditionFailed(msg)) => {
                // On a retry after a transient transport error, our earlier attempt may have
                // succeeded on the server before the response arrived. Check idempotently.
                if attempt > 1
                    && let Ok(Some(obj)) = store.get_object(key).await
                    && let Ok(remote) = serde_json::from_slice::<TurnHead>(&obj.body)
                    && remote.scope_id == expected_head.scope_id
                    && remote.epoch == expected_head.epoch
                    && remote.commit_digest == expected_head.commit_digest
                {
                    return Ok(());
                }
                return Err(DepotError::PreconditionFailed(msg));
            }
            Err(err) if attempt < OBJECT_STORE_MAX_RETRIES => {
                let backoff_ms = 25u64 * (1u64 << (attempt - 1));
                tracing::warn!(
                    key = %key,
                    attempt,
                    error = %err,
                    "conditional object store head upload failed; retrying"
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

/// Validate a logical commit scope identifier (no path separators, leading dots, or traversal).
pub fn validate_scope_id(scope_id: &str) -> Result<()> {
    if scope_id.is_empty() || scope_id.len() > MAX_SCOPE_ID_LEN {
        return Err(DepotError::TurnCommit(format!(
            "invalid scope_id '{scope_id}': length must be 1..={MAX_SCOPE_ID_LEN}"
        )));
    }
    if scope_id == "."
        || scope_id == ".."
        || scope_id.starts_with('.')
        || scope_id.contains("..")
        || !scope_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
    {
        return Err(DepotError::TurnCommit(format!(
            "invalid scope_id '{scope_id}': allowed characters are [A-Za-z0-9._-] without leading '.' or '..'"
        )));
    }
    Ok(())
}

/// Validate a canonical relative blob path inside a turn-end commit manifest.
pub fn validate_blob_path(path: &str) -> Result<()> {
    if path.is_empty()
        || path.contains('\\')
        || path.starts_with('/')
        || path.ends_with('/')
        || path.contains("//")
        || path.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return Err(DepotError::TurnCommit(format!(
            "invalid blob path '{path}': must be a canonical non-empty relative POSIX path without control characters"
        )));
    }
    let p = Path::new(path);
    if p.is_absolute() {
        return Err(DepotError::TurnCommit(format!(
            "invalid blob path '{path}': absolute paths are forbidden"
        )));
    }
    let mut normal_count = 0usize;
    for comp in p.components() {
        match comp {
            Component::Normal(_) => normal_count += 1,
            Component::CurDir
            | Component::ParentDir
            | Component::RootDir
            | Component::Prefix(_) => {
                return Err(DepotError::TurnCommit(format!(
                    "invalid blob path '{path}': non-canonical or traversal path segments are forbidden"
                )));
            }
        }
    }
    if normal_count == 0 {
        return Err(DepotError::TurnCommit(format!(
            "invalid blob path '{path}': path must contain a filename"
        )));
    }
    Ok(())
}

/// RAII cross-process advisory file lock backed by `flock(2)` on Unix.
struct FileLockGuard {
    _file: File,
}

impl FileLockGuard {
    fn lock_exclusive(path: &Path) -> Result<Self> {
        let file = open_lock_file(path)?;
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            loop {
                let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
                if rc == 0 {
                    break;
                }
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(DepotError::Io(err));
            }
        }
        Ok(Self { _file: file })
    }

    fn try_lock_exclusive(path: &Path) -> Result<Option<Self>> {
        let file = open_lock_file(path)?;
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            loop {
                let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
                if rc == 0 {
                    return Ok(Some(Self { _file: file }));
                }
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.raw_os_error() == Some(libc::EWOULDBLOCK)
                    || err.raw_os_error() == Some(libc::EAGAIN)
                {
                    return Ok(None);
                }
                return Err(DepotError::Io(err));
            }
        }
        #[cfg(not(unix))]
        {
            Ok(Some(Self { _file: file }))
        }
    }
}

fn open_lock_file(path: &Path) -> Result<File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            DepotError::TurnCommit("lock file path contains interior NUL byte".to_string())
        })?;
        let fd = unsafe {
            libc::open(
                c_path.as_ptr(),
                libc::O_CREAT | libc::O_RDWR | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                0o600,
            )
        };
        if fd < 0 {
            return Err(DepotError::Io(std::io::Error::last_os_error()));
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }
    #[cfg(not(unix))]
    {
        Ok(fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(path)?)
    }
}

fn next_nonce() -> u64 {
    STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
}

fn write_file_durable(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = File::create(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn sync_file(path: &Path) -> Result<()> {
    let file = File::open(path)?;
    file.sync_all()?;
    Ok(())
}

fn sync_dir(path: &Path) -> Result<()> {
    let dir = File::open(path)?;
    dir.sync_all()?;
    Ok(())
}

fn describe_torn_staging_entry(path: &Path) -> String {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return "missing staging entry".to_string();
    };
    if meta.file_type().is_symlink() {
        return "unexpected symlink left in staging directory".to_string();
    }
    if meta.file_type().is_file() {
        return "stray temporary file left in staging directory".to_string();
    }
    let state_path = path.join("state.json");
    if let Ok(state_meta) = fs::symlink_metadata(&state_path)
        && state_meta.file_type().is_file()
        && let Ok(raw) = fs::read(&state_path)
        && let Ok(state) = serde_json::from_slice::<StagingState>(&raw)
    {
        return format!(
            "incomplete staged commit left in phase '{}' for scope '{}' epoch {}",
            state.phase, state.scope_id, state.epoch
        );
    }
    "incomplete staging directory left behind by interrupted commit".to_string()
}

fn count_files(path: &Path) -> usize {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return 0;
    };
    if meta.file_type().is_symlink() || meta.file_type().is_file() {
        return 1;
    }
    if !meta.file_type().is_dir() {
        return 0;
    }
    let mut total = 0usize;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            total += count_files(&entry.path());
        }
    }
    total
}

fn quarantine_entry(
    entry_path: &Path,
    quarantine_root: &Path,
    reason: &str,
) -> Result<QuarantineEntry> {
    fs::create_dir_all(quarantine_root)?;
    let now = Utc::now();
    let original_name = entry_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("unknown")
        .to_string();
    let quarantine_id = format!(
        "{original_name}-{}-{}",
        now.timestamp_millis(),
        next_nonce()
    );
    let dest_dir = quarantine_root.join(&quarantine_id);

    let entry_meta = fs::symlink_metadata(entry_path)?;
    let file_count = count_files(entry_path);

    // Only move real directories directly as `dest_dir`; symlinks and files are placed inside
    // a freshly created real directory so `quarantine-reason.json` can never escape via a symlink.
    if entry_meta.file_type().is_dir() {
        fs::rename(entry_path, &dest_dir)?;
    } else {
        fs::create_dir_all(&dest_dir)?;
        let target_file = dest_dir.join(&original_name);
        fs::rename(entry_path, &target_file)?;
    }

    let meta = QuarantineEntry {
        quarantine_id,
        original_name,
        reason: reason.to_string(),
        quarantined_at: now,
        file_count,
    };
    write_file_durable(
        &dest_dir.join("quarantine-reason.json"),
        &serde_json::to_vec_pretty(&meta)?,
    )?;
    sync_dir(&dest_dir)?;
    sync_dir(quarantine_root)?;
    Ok(meta)
}
