//! Bucket-backed Git LFS Batch API v1 protocol types and validation helpers.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::error::{DepotError, Result};
use crate::icons::compute_sha256;
use crate::mirrors::MirrorLayout;
use crate::s3::{ObjectMetadata, ObjectStore};

/// Official Git LFS JSON media type.
pub const LFS_MEDIA_TYPE: &str = "application/vnd.git-lfs+json";

/// Git LFS batch operation requested by a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LfsOperation {
    Upload,
    Download,
}

/// Object descriptor in a Git LFS batch or verify request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsObjectSpec {
    pub oid: String,
    pub size: u64,
}

/// Request body for `POST /lfs/{org}/{repo}/objects/batch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsBatchRequest {
    pub operation: LfsOperation,
    #[serde(default)]
    pub transfers: Vec<String>,
    pub objects: Vec<LfsObjectSpec>,
    #[serde(default)]
    pub hash_algo: Option<String>,
}

/// Single HTTP transfer action returned to a Git LFS client.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsAction {
    pub href: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub header: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_in: Option<u64>,
}

/// Per-object error returned inside a Git LFS batch response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsObjectError {
    pub code: u16,
    pub message: String,
}

/// Per-object entry in a Git LFS batch response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsBatchResponseObject {
    pub oid: String,
    pub size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authenticated: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actions: Option<BTreeMap<String, LfsAction>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<LfsObjectError>,
}

/// Response body for `POST /lfs/{org}/{repo}/objects/batch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LfsBatchResponse {
    pub transfer: String,
    pub objects: Vec<LfsBatchResponseObject>,
    pub hash_algo: String,
}

/// Result of storing a verified Git LFS object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LfsPutResult {
    pub oid: String,
    pub size_bytes: u64,
    pub etag: String,
    pub version_id: Option<String>,
    pub already_existed: bool,
}

/// Validate a Git LFS `oid` (must be 64 lowercase ASCII hexadecimal characters for SHA-256).
pub fn validate_lfs_oid(oid: &str) -> Result<()> {
    if oid.len() != 64
        || !oid
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(DepotError::Lfs(format!(
            "invalid LFS oid '{oid}': expected 64 lowercase hex SHA-256 characters"
        )));
    }
    Ok(())
}

/// Build the object-store key for a Git LFS object:
/// `lfs/<org>/<repo>/<oid[0..2]>/<oid[2..4]>/<oid>`.
pub fn lfs_object_key(org: &str, repo: &str, oid: &str) -> Result<String> {
    MirrorLayout::validate_segment("org", org)?;
    MirrorLayout::validate_segment("repo", repo)?;
    validate_lfs_oid(oid)?;
    Ok(format!(
        "lfs/{org}/{repo}/{}/{}/{}",
        &oid[0..2],
        &oid[2..4],
        oid
    ))
}

/// Core Git LFS service backed by an [`ObjectStore`].
#[derive(Clone)]
pub struct LfsStore {
    store: Arc<dyn ObjectStore>,
    max_object_bytes: Option<u64>,
}

impl LfsStore {
    /// Create a new [`LfsStore`].
    pub fn new(store: Arc<dyn ObjectStore>, max_object_bytes: Option<u64>) -> Self {
        Self {
            store,
            max_object_bytes,
        }
    }

    /// Return the optional configured object size limit.
    pub fn max_object_bytes(&self) -> Option<u64> {
        self.max_object_bytes
    }

    /// Process a Git LFS Batch API v1 request and construct transfer actions pointing
    /// back to `base_url`.
    pub async fn process_batch(
        &self,
        org: &str,
        repo: &str,
        base_url: &str,
        req: LfsBatchRequest,
    ) -> Result<LfsBatchResponse> {
        MirrorLayout::validate_segment("org", org)?;
        MirrorLayout::validate_segment("repo", repo)?;

        if let Some(ref algo) = req.hash_algo
            && algo != "sha256"
        {
            return Err(DepotError::Lfs(format!(
                "unsupported hash_algo '{algo}'; only 'sha256' is supported"
            )));
        }

        let base = base_url.trim_end_matches('/');
        let mut response_objects = Vec::with_capacity(req.objects.len());

        for spec in req.objects {
            if let Err(err) = validate_lfs_oid(&spec.oid) {
                response_objects.push(LfsBatchResponseObject {
                    oid: spec.oid,
                    size: spec.size,
                    authenticated: None,
                    actions: None,
                    error: Some(LfsObjectError {
                        code: 422,
                        message: err.to_string(),
                    }),
                });
                continue;
            }

            if let Some(max_bytes) = self.max_object_bytes
                && spec.size > max_bytes
            {
                response_objects.push(LfsBatchResponseObject {
                    oid: spec.oid,
                    size: spec.size,
                    authenticated: None,
                    actions: None,
                    error: Some(LfsObjectError {
                        code: 422,
                        message: format!(
                            "object size {} exceeds configured limit {max_bytes}",
                            spec.size
                        ),
                    }),
                });
                continue;
            }

            let key = lfs_object_key(org, repo, &spec.oid)?;
            let existing = self.store.head_object(&key).await?;
            let object_href = format!("{base}/lfs/{org}/{repo}/objects/{}", spec.oid);

            match req.operation {
                LfsOperation::Upload => {
                    if let Some(meta) = existing
                        && meta.size_bytes == spec.size
                    {
                        // Object is already present in the store; omit actions per LFS spec.
                        response_objects.push(LfsBatchResponseObject {
                            oid: spec.oid,
                            size: spec.size,
                            authenticated: Some(true),
                            actions: None,
                            error: None,
                        });
                    } else {
                        let mut actions = BTreeMap::new();
                        let mut upload_headers = BTreeMap::new();
                        upload_headers.insert(
                            "Content-Type".to_string(),
                            "application/octet-stream".to_string(),
                        );
                        actions.insert(
                            "upload".to_string(),
                            LfsAction {
                                href: object_href,
                                header: upload_headers,
                                expires_in: None,
                            },
                        );

                        let mut verify_headers = BTreeMap::new();
                        verify_headers
                            .insert("Content-Type".to_string(), LFS_MEDIA_TYPE.to_string());
                        actions.insert(
                            "verify".to_string(),
                            LfsAction {
                                href: format!("{base}/lfs/{org}/{repo}/objects/verify"),
                                header: verify_headers,
                                expires_in: None,
                            },
                        );

                        response_objects.push(LfsBatchResponseObject {
                            oid: spec.oid,
                            size: spec.size,
                            authenticated: Some(true),
                            actions: Some(actions),
                            error: None,
                        });
                    }
                }
                LfsOperation::Download => {
                    if existing.is_some() {
                        let mut actions = BTreeMap::new();
                        actions.insert(
                            "download".to_string(),
                            LfsAction {
                                href: object_href,
                                header: BTreeMap::new(),
                                expires_in: None,
                            },
                        );
                        response_objects.push(LfsBatchResponseObject {
                            oid: spec.oid,
                            size: spec.size,
                            authenticated: Some(true),
                            actions: Some(actions),
                            error: None,
                        });
                    } else {
                        response_objects.push(LfsBatchResponseObject {
                            oid: spec.oid,
                            size: spec.size,
                            authenticated: None,
                            actions: None,
                            error: Some(LfsObjectError {
                                code: 404,
                                message: "object not found".to_string(),
                            }),
                        });
                    }
                }
            }
        }

        Ok(LfsBatchResponse {
            transfer: "basic".to_string(),
            objects: response_objects,
            hash_algo: "sha256".to_string(),
        })
    }

    /// Verify SHA-256 digest and optional expected size, then store the object immutably.
    pub async fn put_object(
        &self,
        org: &str,
        repo: &str,
        oid: &str,
        body: Vec<u8>,
        expected_size: Option<u64>,
    ) -> Result<LfsPutResult> {
        let key = lfs_object_key(org, repo, oid)?;
        let actual_size = body.len() as u64;

        if let Some(max_bytes) = self.max_object_bytes
            && actual_size > max_bytes
        {
            return Err(DepotError::Lfs(format!(
                "object size {actual_size} exceeds configured limit {max_bytes}"
            )));
        }

        if let Some(expected) = expected_size
            && actual_size != expected
        {
            return Err(DepotError::Lfs(format!(
                "size mismatch for '{oid}': expected {expected}, got {actual_size}"
            )));
        }

        let actual_oid = compute_sha256(&body);
        if actual_oid != oid {
            return Err(DepotError::Lfs(format!(
                "digest mismatch: expected sha256 '{oid}', computed '{actual_oid}'"
            )));
        }

        if let Some(existing) = self.store.head_object(&key).await?
            && existing.size_bytes == actual_size
        {
            return Ok(LfsPutResult {
                oid: oid.to_string(),
                size_bytes: actual_size,
                etag: existing.etag.unwrap_or_else(|| oid.to_string()),
                version_id: existing.version_id,
                already_existed: true,
            });
        }

        let put = self
            .store
            .put_object(&key, body, "application/octet-stream")
            .await?;

        Ok(LfsPutResult {
            oid: oid.to_string(),
            size_bytes: actual_size,
            etag: put.etag,
            version_id: put.version_id,
            already_existed: false,
        })
    }

    /// Retrieve metadata for an LFS object without downloading its body.
    pub async fn head_object(
        &self,
        org: &str,
        repo: &str,
        oid: &str,
    ) -> Result<Option<ObjectMetadata>> {
        let key = lfs_object_key(org, repo, oid)?;
        self.store.head_object(&key).await
    }

    /// Retrieve an LFS object's bytes and metadata, or `Ok(None)` if missing.
    pub async fn get_object(
        &self,
        org: &str,
        repo: &str,
        oid: &str,
    ) -> Result<Option<(Vec<u8>, Option<String>)>> {
        let key = lfs_object_key(org, repo, oid)?;
        Ok(self
            .store
            .get_object(&key)
            .await?
            .map(|data| (data.body, data.metadata.version_id)))
    }

    /// Verify that an LFS object exists and matches the declared byte size.
    pub async fn verify_object(&self, org: &str, repo: &str, spec: &LfsObjectSpec) -> Result<()> {
        let key = lfs_object_key(org, repo, &spec.oid)?;
        let meta =
            self.store.head_object(&key).await?.ok_or_else(|| {
                DepotError::NotFound(format!("LFS object '{}' not found", spec.oid))
            })?;
        if meta.size_bytes != spec.size {
            return Err(DepotError::Lfs(format!(
                "size mismatch for '{}': expected {}, stored {}",
                spec.oid, spec.size, meta.size_bytes
            )));
        }
        Ok(())
    }
}
