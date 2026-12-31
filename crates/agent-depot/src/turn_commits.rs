//! Content-addressed bundle store with atomic turn-end commit handoff and torn-commit fencing.
//!
//! All persistence uses standard POSIX filesystem primitives (write, `sync_all`, atomic `rename`,
//! parent-directory `sync_all`) and optionally mirrors immutable objects through the crate's
//! S3-compatible [`ObjectStore`] trait.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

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

/// Content-addressed bundle store with atomic turn-end commit handoff and fencing.
#[derive(Clone)]
pub struct TurnCommitStore {
    root_dir: PathBuf,
    object_store: Option<Arc<dyn ObjectStore>>,
    object_prefix: String,
    scope_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
}

impl TurnCommitStore {
    /// Open or initialize a [`TurnCommitStore`] rooted at `root_dir`.
    pub fn new(root_dir: impl Into<PathBuf>) -> Self {
        Self {
            root_dir: root_dir.into(),
            object_store: None,
            object_prefix: "turn-commits".to_string(),
            scope_locks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Optionally mirror immutable blobs and sealed manifests to an S3-compatible [`ObjectStore`].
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

    fn ensure_layout(&self) -> Result<()> {
        for dir in [
            self.blobs_dir(),
            self.commits_dir(),
            self.heads_dir(),
            self.staging_dir(),
            self.quarantine_dir(),
        ] {
            fs::create_dir_all(&dir)?;
        }
        Ok(())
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

    async fn scope_lock(&self, scope_id: &str) -> Arc<Mutex<()>> {
        let mut map = self.scope_locks.lock().await;
        map.entry(scope_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Store an immutable content-addressed blob, verifying SHA-256 on write and deduplicating.
    pub async fn put_blob(
        &self,
        bytes: &[u8],
        expected_digest: Option<&ContentDigest>,
    ) -> Result<PutBlobResult> {
        self.ensure_layout()?;
        let actual = ContentDigest::compute(bytes);
        if let Some(expected) = expected_digest
            && expected != &actual
        {
            return Err(DepotError::Integrity(format!(
                "blob digest mismatch on write: expected {expected}, computed {actual}"
            )));
        }

        let target = self.blob_path(&actual);
        let deduplicated = if target.exists() {
            let existing = fs::read(&target)?;
            let existing_digest = ContentDigest::compute(&existing);
            if existing_digest != actual {
                return Err(DepotError::Integrity(format!(
                    "stored blob '{actual}' failed integrity check: computed {existing_digest}"
                )));
            }
            true
        } else {
            let tmp_name = format!(
                ".blob-{}-{}-{}",
                actual.hex(),
                std::process::id(),
                next_nonce()
            );
            let tmp_path = self.staging_dir().join(tmp_name);
            write_file_durable(&tmp_path, bytes)?;
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
                fs::rename(&tmp_path, &target)?;
                sync_dir(parent)?;
            }
            sync_dir(&self.staging_dir())?;
            false
        };

        if let Some(store) = &self.object_store
            && !deduplicated
        {
            let key = self.blob_object_key(&actual);
            store
                .put_object(&key, bytes.to_vec(), "application/octet-stream")
                .await?;
        }

        Ok(PutBlobResult {
            digest: actual,
            size_bytes: bytes.len() as u64,
            deduplicated,
        })
    }

    /// Retrieve an immutable blob by digest, verifying SHA-256 on read.
    pub async fn get_blob(&self, digest: &ContentDigest) -> Result<Option<Vec<u8>>> {
        let path = self.blob_path(digest);
        let bytes = if path.is_file() {
            fs::read(&path)?
        } else if let Some(store) = &self.object_store {
            let key = self.blob_object_key(digest);
            let Some(obj) = store.get_object(&key).await? else {
                return Ok(None);
            };
            obj.body
        } else {
            return Ok(None);
        };

        let actual = ContentDigest::compute(&bytes);
        if &actual != digest {
            return Err(DepotError::Integrity(format!(
                "blob '{digest}' failed integrity check on read: computed {actual}"
            )));
        }
        Ok(Some(bytes))
    }

    /// Return `true` if a blob with `digest` exists locally or in the configured object store.
    pub async fn blob_exists(&self, digest: &ContentDigest) -> Result<bool> {
        if self.blob_path(digest).is_file() {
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
    /// Enforces monotone `epoch` fencing: if `request.epoch <= current_head.epoch`, returns
    /// [`DepotError::EpochConflict`] without modifying staging or head state.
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

        self.ensure_layout()?;
        let lock = self.scope_lock(scope_id).await;
        let _guard = lock.lock().await;

        let current_head = self.read_head_file(scope_id)?;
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

        let stage_name = format!(
            "{scope_id}-epoch-{}-{}-{}",
            request.epoch,
            std::process::id(),
            next_nonce()
        );
        let stage_dir = self.staging_dir().join(&stage_name);
        fs::create_dir_all(&stage_dir)?;
        sync_dir(&self.staging_dir())?;

        let commit_res = self
            .execute_staged_commit(scope_id, &request, current_head.as_ref(), &stage_dir)
            .await;

        match commit_res {
            Ok(result) => {
                // Only clean staging after the head pointer swap has been fsynced.
                let _ = fs::remove_dir_all(&stage_dir);
                let _ = sync_dir(&self.staging_dir());
                Ok(result)
            }
            Err(err) => {
                // Leave failed staging dir quarantined so no partial artifacts remain active.
                let _ = quarantine_entry(
                    &stage_dir,
                    &self.quarantine_dir(),
                    &format!(
                        "failed commit for scope '{scope_id}' epoch {}: {err}",
                        request.epoch
                    ),
                );
                let _ = sync_dir(&self.staging_dir());
                let _ = sync_dir(&self.quarantine_dir());
                Err(err)
            }
        }
    }

    async fn execute_staged_commit(
        &self,
        scope_id: &str,
        request: &CommitTurnRequest,
        current_head: Option<&TurnHead>,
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
        write_file_durable(&state_path, &serde_json::to_vec_pretty(&initial_state)?)?;

        let mut blob_refs = Vec::with_capacity(request.blobs.len());
        let mut stored_blobs = 0usize;
        let mut deduplicated_blobs = 0usize;

        for input in &request.blobs {
            validate_blob_path(&input.path)?;
            let resolved = match (&input.data_base64, &input.digest) {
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
                    let put = self.put_blob(&bytes, expected.as_ref()).await?;
                    if put.deduplicated {
                        deduplicated_blobs += 1;
                    } else {
                        stored_blobs += 1;
                    }
                    TurnBlobRef {
                        path: input.path.clone(),
                        digest: put.digest,
                        size_bytes: put.size_bytes,
                        kind: input.kind,
                        content_type: input.content_type.clone(),
                    }
                }
                (None, Some(digest)) => {
                    let Some(bytes) = self.get_blob(digest).await? else {
                        return Err(DepotError::NotFound(format!(
                            "referenced blob '{digest}' for path '{}' not found",
                            input.path
                        )));
                    };
                    if let Some(expected_len) = input.size_bytes
                        && expected_len != bytes.len() as u64
                    {
                        return Err(DepotError::Integrity(format!(
                            "size mismatch for blob '{}': expected {expected_len}, got {}",
                            input.path,
                            bytes.len()
                        )));
                    }
                    deduplicated_blobs += 1;
                    TurnBlobRef {
                        path: input.path.clone(),
                        digest: digest.clone(),
                        size_bytes: bytes.len() as u64,
                        kind: input.kind,
                        content_type: input.content_type.clone(),
                    }
                }
                (None, None) => {
                    return Err(DepotError::TurnCommit(format!(
                        "blob '{}' must specify either 'digest' or 'data_base64'",
                        input.path
                    )));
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
        write_file_durable(&state_path, &serde_json::to_vec_pretty(&sealing_state)?)?;

        let staged_manifest = stage_dir.join("manifest.json");
        write_file_durable(&staged_manifest, &manifest_bytes)?;

        let commit_dir = self.commit_scope_dir(scope_id);
        fs::create_dir_all(&commit_dir)?;
        let final_manifest = self.commit_path(scope_id, &commit_digest);
        fs::rename(&staged_manifest, &final_manifest)?;
        sync_dir(&commit_dir)?;

        // Verify the sealed manifest on disk before advancing the head pointer.
        let disk_manifest = fs::read(&final_manifest)?;
        let disk_digest = ContentDigest::compute(&disk_manifest);
        if disk_digest != commit_digest {
            return Err(DepotError::Integrity(format!(
                "sealed manifest failed read-back check: expected {commit_digest}, got {disk_digest}"
            )));
        }

        if let Some(store) = &self.object_store {
            let key = self.commit_object_key(scope_id, &commit_digest);
            store
                .put_object(&key, manifest_bytes, "application/json")
                .await?;
        }

        let head = TurnHead {
            scope_id: scope_id.to_string(),
            epoch: request.epoch,
            commit_digest: commit_digest.clone(),
            previous_commit_digest: current_head.map(|h| h.commit_digest.clone()),
            committed_at,
        };
        let staged_head = stage_dir.join("head.json");
        write_file_durable(&staged_head, &serde_json::to_vec_pretty(&head)?)?;

        // Atomic pointer swap: readers see either the previous complete commit or the new one.
        let final_head = self.head_path(scope_id);
        fs::rename(&staged_head, &final_head)?;
        sync_dir(&self.heads_dir())?;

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
        let Some(head) = self.read_head_file(scope_id)? else {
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

    /// Retrieve a sealed [`TurnCommitManifest`] by digest and verify its SHA-256 checksum.
    pub async fn get_commit(
        &self,
        scope_id: &str,
        commit_digest: &ContentDigest,
    ) -> Result<Option<TurnCommitManifest>> {
        validate_scope_id(scope_id)?;
        let path = self.commit_path(scope_id, commit_digest);
        let bytes = if path.is_file() {
            fs::read(&path)?
        } else if let Some(store) = &self.object_store {
            let key = self.commit_object_key(scope_id, commit_digest);
            let Some(obj) = store.get_object(&key).await? else {
                return Ok(None);
            };
            obj.body
        } else {
            return Ok(None);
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
        Ok(Some(manifest))
    }

    /// Scan `staging/` and quarantine incomplete/torn commits without advancing any head pointer.
    ///
    /// Also verifies every existing head pointer's referenced manifest checksum.
    pub async fn recover_torn_commits(&self) -> Result<RecoveryReport> {
        self.ensure_layout()?;
        let mut report = RecoveryReport::default();

        let staging = self.staging_dir();
        if staging.is_dir() {
            let mut entries: Vec<PathBuf> = fs::read_dir(&staging)?
                .filter_map(|e| e.ok().map(|de| de.path()))
                .collect();
            entries.sort();

            for entry_path in entries {
                let reason = describe_torn_staging_entry(&entry_path);
                let q = quarantine_entry(&entry_path, &self.quarantine_dir(), &reason)?;
                report.quarantined.push(q);
            }
            sync_dir(&staging)?;
            sync_dir(&self.quarantine_dir())?;
        }

        let heads = self.heads_dir();
        if heads.is_dir() {
            let mut head_files: Vec<PathBuf> = fs::read_dir(&heads)?
                .filter_map(|e| e.ok().map(|de| de.path()))
                .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("json"))
                .collect();
            head_files.sort();

            for head_path in head_files {
                let scope_fallback = head_path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("unknown")
                    .to_string();
                let raw = match fs::read(&head_path) {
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
                    Ok(Some(_)) => {
                        report.verified_heads += 1;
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
        }

        Ok(report)
    }

    /// List all quarantined torn/incomplete staging entries.
    pub fn list_quarantine(&self) -> Result<Vec<QuarantineEntry>> {
        let dir = self.quarantine_dir();
        if !dir.is_dir() {
            return Ok(Vec::new());
        }
        let mut entries = Vec::new();
        for item in fs::read_dir(&dir)? {
            let item = item?;
            let path = item.path();
            if !path.is_dir() {
                continue;
            }
            let reason_path = path.join("quarantine-reason.json");
            if reason_path.is_file() {
                let raw = fs::read(&reason_path)?;
                if let Ok(parsed) = serde_json::from_slice::<QuarantineEntry>(&raw) {
                    entries.push(parsed);
                }
            }
        }
        entries.sort_by(|a, b| a.quarantine_id.cmp(&b.quarantine_id));
        Ok(entries)
    }

    fn read_head_file(&self, scope_id: &str) -> Result<Option<TurnHead>> {
        let path = self.head_path(scope_id);
        if !path.is_file() {
            return Ok(None);
        }
        let bytes = fs::read(&path)?;
        let head: TurnHead = serde_json::from_slice(&bytes).map_err(|e| {
            DepotError::Integrity(format!("corrupt head pointer for scope '{scope_id}': {e}"))
        })?;
        Ok(Some(head))
    }
}

/// Validate a logical commit scope identifier (no path separators or traversal).
pub fn validate_scope_id(scope_id: &str) -> Result<()> {
    if scope_id.is_empty() || scope_id.len() > MAX_SCOPE_ID_LEN {
        return Err(DepotError::TurnCommit(format!(
            "invalid scope_id '{scope_id}': length must be 1..={MAX_SCOPE_ID_LEN}"
        )));
    }
    if scope_id.contains("..")
        || !scope_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
    {
        return Err(DepotError::TurnCommit(format!(
            "invalid scope_id '{scope_id}': allowed characters are [A-Za-z0-9._-] without '..'"
        )));
    }
    Ok(())
}

/// Validate a relative blob path inside a turn-end commit manifest.
pub fn validate_blob_path(path: &str) -> Result<()> {
    if path.is_empty() || path.contains('\0') || path.contains('\\') {
        return Err(DepotError::TurnCommit(format!(
            "invalid blob path '{path}': must be a non-empty relative POSIX path"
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
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(DepotError::TurnCommit(format!(
                    "invalid blob path '{path}': path traversal is forbidden"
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

fn next_nonce() -> u64 {
    STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
}

fn write_file_durable(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = File::create(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn sync_dir(path: &Path) -> Result<()> {
    let dir = File::open(path)?;
    dir.sync_all()?;
    Ok(())
}

fn describe_torn_staging_entry(path: &Path) -> String {
    if path.is_file() {
        return "stray temporary file left in staging directory".to_string();
    }
    let state_path = path.join("state.json");
    if state_path.is_file()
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
    if path.is_file() {
        return 1;
    }
    if !path.is_dir() {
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

    let file_count = count_files(entry_path);
    if entry_path.is_dir() {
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
    Ok(meta)
}
