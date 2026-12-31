//! Lightweight S3-compatible object storage trait, AWS SigV4 HTTP client,
//! and local filesystem fallback implementation.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use reqwest::header::{
    CONTENT_LENGTH, CONTENT_TYPE, ETAG, HOST, HeaderMap, HeaderName, HeaderValue, LAST_MODIFIED,
};
use reqwest::{Client, Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::ObjectStoreConfig;
use crate::error::{DepotError, Result};

type HmacSha256 = Hmac<Sha256>;

static LOCAL_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Metadata returned by `put_object`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutObjectOutput {
    pub key: String,
    pub etag: String,
    pub version_id: Option<String>,
    pub size_bytes: u64,
}

/// Object metadata returned by `head_object` and bundled with `get_object`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMetadata {
    pub key: String,
    pub size_bytes: u64,
    pub etag: Option<String>,
    pub content_type: Option<String>,
    pub version_id: Option<String>,
    pub last_modified: Option<DateTime<Utc>>,
}

/// Full object payload and metadata returned by `get_object`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectData {
    pub metadata: ObjectMetadata,
    pub body: Vec<u8>,
}

/// Entry returned by `list_objects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectSummary {
    pub key: String,
    pub size_bytes: u64,
    pub etag: Option<String>,
    pub last_modified: Option<DateTime<Utc>>,
}

/// Object storage abstraction supporting S3-compatible services and local filesystem fallback.
#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Store `body` at `key` with the given `content_type`.
    async fn put_object(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
    ) -> Result<PutObjectOutput>;

    /// Conditionally store `body` at `key` using compare-and-swap semantics.
    ///
    /// - `expected_etag == None` requires the object not to exist (`If-None-Match: *`).
    /// - `expected_etag == Some(etag)` requires the current object's ETag to match `etag`
    ///   (`If-Match: "<etag>"`).
    ///
    /// Returns [`DepotError::PreconditionFailed`] when the precondition is not satisfied.
    async fn put_object_if_match(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        expected_etag: Option<&str>,
    ) -> Result<PutObjectOutput>;

    /// Fetch object contents and its ETag, or `Ok(None)` when missing.
    async fn get_with_etag(&self, key: &str) -> Result<Option<(Vec<u8>, String)>> {
        match self.get_object(key).await? {
            None => Ok(None),
            Some(obj) => {
                let etag = obj.metadata.etag.ok_or_else(|| {
                    DepotError::ObjectStore(format!(
                        "object '{key}' response did not include an ETag"
                    ))
                })?;
                Ok(Some((obj.body, etag)))
            }
        }
    }

    /// Fetch object contents and metadata, or `Ok(None)` when missing.
    async fn get_object(&self, key: &str) -> Result<Option<ObjectData>>;

    /// Fetch object metadata without downloading the body, or `Ok(None)` when missing.
    async fn head_object(&self, key: &str) -> Result<Option<ObjectMetadata>>;

    /// List objects whose logical key starts with `prefix`.
    async fn list_objects(&self, prefix: &str) -> Result<Vec<ObjectSummary>>;

    /// Delete the object at `key`. Deleting a missing object succeeds idempotently.
    async fn delete_object(&self, key: &str) -> Result<()>;
}

/// Validated connection settings for [`S3ObjectStore`].
#[derive(Clone, PartialEq, Eq)]
pub struct S3ClientConfig {
    pub endpoint_url: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub path_style: bool,
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl std::fmt::Debug for S3ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3ClientConfig")
            .field("endpoint_url", &self.endpoint_url)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("path_style", &self.path_style)
            .field("access_key_id", &"<redacted>")
            .field("secret_access_key", &"<redacted>")
            .finish()
    }
}

impl S3ClientConfig {
    /// Resolve [`S3ClientConfig`] from [`ObjectStoreConfig`], consulting configured env var names
    /// when inline credentials are absent.
    pub fn from_object_store_config(cfg: &ObjectStoreConfig) -> Result<Self> {
        let endpoint_url = cfg
            .endpoint_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                DepotError::Config("object_store.endpoint_url is required for S3".to_string())
            })?
            .trim_end_matches('/')
            .to_string();

        if cfg.bucket.trim().is_empty() {
            return Err(DepotError::Config(
                "object_store.bucket must not be empty".to_string(),
            ));
        }

        let access_key_id = cfg
            .access_key_id
            .clone()
            .or_else(|| {
                cfg.access_key_id_env
                    .as_deref()
                    .and_then(|name| std::env::var(name).ok())
            })
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                DepotError::Config(
                    "S3 access_key_id is required (set AGENT_DEPOT_S3_ACCESS_KEY_ID or access_key_id_env)"
                        .to_string(),
                )
            })?;

        let secret_access_key = cfg
            .secret_access_key
            .clone()
            .or_else(|| {
                cfg.secret_access_key_env
                    .as_deref()
                    .and_then(|name| std::env::var(name).ok())
            })
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                DepotError::Config(
                    "S3 secret_access_key is required (set AGENT_DEPOT_S3_SECRET_ACCESS_KEY or secret_access_key_env)"
                        .to_string(),
                )
            })?;

        Ok(Self {
            endpoint_url,
            region: cfg.region.trim().to_string(),
            bucket: cfg.bucket.trim().to_string(),
            prefix: normalize_prefix(&cfg.prefix),
            path_style: cfg.path_style,
            access_key_id,
            secret_access_key,
        })
    }
}

/// Build an [`ObjectStore`] from [`ObjectStoreConfig`], using [`S3ObjectStore`] when
/// `endpoint_url` is configured and falling back to [`LocalFsObjectStore`] otherwise.
pub fn build_object_store(
    config: &ObjectStoreConfig,
    fallback_dir: &Path,
) -> Result<Arc<dyn ObjectStore>> {
    if config
        .endpoint_url
        .as_deref()
        .is_some_and(|u| !u.trim().is_empty())
    {
        let s3_cfg = S3ClientConfig::from_object_store_config(config)?;
        Ok(Arc::new(S3ObjectStore::new(s3_cfg)?))
    } else {
        let root = config
            .local_dir
            .clone()
            .unwrap_or_else(|| fallback_dir.to_path_buf());
        Ok(Arc::new(LocalFsObjectStore::new(root, &config.prefix)))
    }
}

/// Computed AWS Signature Version 4 headers for an HTTP request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SigV4Headers {
    pub authorization: String,
    pub amz_date: String,
    pub content_sha256: String,
}

/// AWS SigV4 credential tuple (redacted in `Debug` output).
#[derive(Clone, Copy)]
pub struct SigV4Credentials<'a> {
    pub region: &'a str,
    pub access_key_id: &'a str,
    pub secret_access_key: &'a str,
}

impl std::fmt::Debug for SigV4Credentials<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SigV4Credentials")
            .field("region", &self.region)
            .field("access_key_id", &"<redacted>")
            .field("secret_access_key", &"<redacted>")
            .finish()
    }
}

/// Compute AWS SigV4 authorization headers for an S3 request.
pub fn sign_s3_request(
    method: &str,
    url: &Url,
    extra_headers: &BTreeMap<String, String>,
    payload_sha256_hex: &str,
    credentials: SigV4Credentials<'_>,
    timestamp: DateTime<Utc>,
) -> SigV4Headers {
    let region = credentials.region;
    let access_key_id = credentials.access_key_id;
    let secret_access_key = credentials.secret_access_key;
    let amz_date = timestamp.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = timestamp.format("%Y%m%d").to_string();
    let service = "s3";

    let host = match url.port() {
        Some(port) => format!("{}:{}", url.host_str().unwrap_or_default(), port),
        None => url.host_str().unwrap_or_default().to_string(),
    };

    let mut canonical_headers_map: BTreeMap<String, String> = BTreeMap::new();
    canonical_headers_map.insert("host".to_string(), host);
    canonical_headers_map.insert(
        "x-amz-content-sha256".to_string(),
        payload_sha256_hex.to_string(),
    );
    canonical_headers_map.insert("x-amz-date".to_string(), amz_date.clone());
    for (k, v) in extra_headers {
        let lower = k.trim().to_ascii_lowercase();
        let trimmed = v.split_whitespace().collect::<Vec<_>>().join(" ");
        canonical_headers_map.insert(lower, trimmed);
    }

    let mut canonical_headers = String::new();
    let mut signed_headers_parts = Vec::with_capacity(canonical_headers_map.len());
    for (k, v) in &canonical_headers_map {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v);
        canonical_headers.push('\n');
        signed_headers_parts.push(k.as_str());
    }
    let signed_headers = signed_headers_parts.join(";");

    let canonical_uri = encode_s3_uri_path(url.path());
    let canonical_query = canonical_query_string(url);

    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method.to_ascii_uppercase(),
        canonical_uri,
        canonical_query,
        canonical_headers,
        signed_headers,
        payload_sha256_hex,
    );

    let credential_scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let signing_key = derive_signing_key(secret_access_key, &date_stamp, region, service);
    let signature = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key_id}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );

    SigV4Headers {
        authorization,
        amz_date,
        content_sha256: payload_sha256_hex.to_string(),
    }
}

fn derive_signing_key(secret: &str, date_stamp: &str, region: &str, service: &str) -> Vec<u8> {
    let k_secret = format!("AWS4{secret}");
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts keys of any length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn aws_percent_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        let is_unreserved = byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'_' | b'.' | b'~')
            || (!encode_slash && byte == b'/');
        if is_unreserved {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push_str(&format!("{byte:02X}"));
        }
    }
    out
}

fn encode_s3_uri_path(path: &str) -> String {
    if path.is_empty() {
        return "/".to_string();
    }
    aws_percent_encode(path, false)
}

fn canonical_query_string(url: &Url) -> String {
    let mut pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(k, v)| (aws_percent_encode(&k, true), aws_percent_encode(&v, true)))
        .collect();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn normalize_prefix(prefix: &str) -> String {
    prefix.trim().trim_matches('/').to_string()
}

/// Validate a logical object key and reject traversal sequences.
pub fn normalize_object_key(key: &str) -> Result<String> {
    let trimmed = key.trim_start_matches('/');
    if trimmed.is_empty() {
        return Err(DepotError::ObjectStore(
            "object key must not be empty".to_string(),
        ));
    }
    if trimmed.contains('\0') || trimmed.contains('\\') {
        return Err(DepotError::ObjectStore(format!(
            "invalid object key '{key}': contains disallowed characters"
        )));
    }
    for segment in trimmed.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(DepotError::ObjectStore(format!(
                "invalid object key '{key}': path traversal or empty segment is not allowed"
            )));
        }
    }
    Ok(trimmed.to_string())
}

fn join_prefix(prefix: &str, key: &str) -> String {
    if prefix.is_empty() {
        key.to_string()
    } else if key.is_empty() {
        prefix.to_string()
    } else {
        format!("{prefix}/{}", key.trim_start_matches('/'))
    }
}

fn strip_store_prefix(prefix: &str, full_key: &str) -> String {
    if prefix.is_empty() {
        return full_key.to_string();
    }
    let with_slash = format!("{prefix}/");
    full_key
        .strip_prefix(&with_slash)
        .unwrap_or(full_key)
        .to_string()
}

/// S3-compatible HTTP [`ObjectStore`] authenticated with AWS SigV4.
#[derive(Clone)]
pub struct S3ObjectStore {
    config: S3ClientConfig,
    http: Client,
}

impl S3ObjectStore {
    /// Construct a new [`S3ObjectStore`].
    pub fn new(config: S3ClientConfig) -> Result<Self> {
        // Validate endpoint URL eagerly.
        let parsed = Url::parse(&config.endpoint_url).map_err(|e| {
            DepotError::Config(format!(
                "invalid object_store.endpoint_url '{}': {e}",
                config.endpoint_url
            ))
        })?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(DepotError::Config(format!(
                "unsupported object_store.endpoint_url scheme '{}'; expected http or https",
                parsed.scheme()
            )));
        }

        let http = Client::builder().build().map_err(DepotError::Http)?;
        Ok(Self { config, http })
    }

    fn build_object_url(&self, full_key: &str) -> Result<Url> {
        let base = Url::parse(&self.config.endpoint_url)
            .map_err(|e| DepotError::ObjectStore(format!("invalid endpoint URL: {e}")))?;

        let mut url = base.clone();
        if self.config.path_style {
            let mut path = base.path().trim_end_matches('/').to_string();
            path.push('/');
            path.push_str(&aws_percent_encode(&self.config.bucket, true));
            if !full_key.is_empty() {
                for segment in full_key.split('/') {
                    path.push('/');
                    path.push_str(&aws_percent_encode(segment, true));
                }
            }
            url.set_path(&path);
        } else {
            let host = base.host_str().ok_or_else(|| {
                DepotError::ObjectStore("S3 endpoint URL has no host".to_string())
            })?;
            let vh_host = format!("{}.{host}", self.config.bucket);
            url.set_host(Some(&vh_host)).map_err(|e| {
                DepotError::ObjectStore(format!("invalid virtual-host bucket URL: {e}"))
            })?;
            let mut path = base.path().trim_end_matches('/').to_string();
            if full_key.is_empty() {
                path.push('/');
            } else {
                for segment in full_key.split('/') {
                    path.push('/');
                    path.push_str(&aws_percent_encode(segment, true));
                }
            }
            url.set_path(&path);
        }
        Ok(url)
    }

    fn build_bucket_url(&self) -> Result<Url> {
        self.build_object_url("")
    }

    fn apply_sigv4(
        &self,
        method: &Method,
        url: &Url,
        payload_sha256: &str,
        content_type: Option<&str>,
        conditional_header: Option<(&str, &str)>,
    ) -> Result<HeaderMap> {
        let mut extra = BTreeMap::new();
        if let Some(ct) = content_type {
            extra.insert("content-type".to_string(), ct.to_string());
        }
        if let Some((name, value)) = conditional_header {
            extra.insert(name.to_ascii_lowercase(), value.to_string());
        }
        let sig = sign_s3_request(
            method.as_str(),
            url,
            &extra,
            payload_sha256,
            SigV4Credentials {
                region: &self.config.region,
                access_key_id: &self.config.access_key_id,
                secret_access_key: &self.config.secret_access_key,
            },
            Utc::now(),
        );

        let mut headers = HeaderMap::new();
        let host = match url.port() {
            Some(port) => format!("{}:{}", url.host_str().unwrap_or_default(), port),
            None => url.host_str().unwrap_or_default().to_string(),
        };
        headers.insert(
            HOST,
            HeaderValue::from_str(&host)
                .map_err(|e| DepotError::ObjectStore(format!("invalid host header: {e}")))?,
        );
        headers.insert(
            HeaderName::from_static("x-amz-date"),
            HeaderValue::from_str(&sig.amz_date)
                .map_err(|e| DepotError::ObjectStore(format!("invalid x-amz-date header: {e}")))?,
        );
        headers.insert(
            HeaderName::from_static("x-amz-content-sha256"),
            HeaderValue::from_str(&sig.content_sha256).map_err(|e| {
                DepotError::ObjectStore(format!("invalid x-amz-content-sha256 header: {e}"))
            })?,
        );
        headers.insert(
            reqwest::header::AUTHORIZATION,
            HeaderValue::from_str(&sig.authorization).map_err(|e| {
                DepotError::ObjectStore(format!("invalid authorization header: {e}"))
            })?,
        );
        if let Some(ct) = content_type {
            headers.insert(
                CONTENT_TYPE,
                HeaderValue::from_str(ct).map_err(|e| {
                    DepotError::ObjectStore(format!("invalid content-type header: {e}"))
                })?,
            );
        }
        if let Some((name, value)) = conditional_header {
            let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                DepotError::ObjectStore(format!("invalid conditional header name '{name}': {e}"))
            })?;
            let header_val = HeaderValue::from_str(value).map_err(|e| {
                DepotError::ObjectStore(format!("invalid conditional header value '{value}': {e}"))
            })?;
            headers.insert(header_name, header_val);
        }
        Ok(headers)
    }

    async fn put_object_inner(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        conditional_header: Option<(&str, String)>,
    ) -> Result<PutObjectOutput> {
        let normalized = normalize_object_key(key)?;
        let full_key = join_prefix(&self.config.prefix, &normalized);
        let url = self.build_object_url(&full_key)?;
        let payload_hash = sha256_hex(&body);
        let size_bytes = body.len() as u64;

        let cond_ref = conditional_header.as_ref().map(|(k, v)| (*k, v.as_str()));
        let headers = self.apply_sigv4(
            &Method::PUT,
            &url,
            &payload_hash,
            Some(content_type),
            cond_ref,
        )?;
        let resp = self
            .http
            .put(url)
            .headers(headers)
            .body(body)
            .send()
            .await?;

        if !resp.status().is_success() {
            let status_code = resp.status();
            let status = status_code.as_u16();
            let text = resp.text().await.unwrap_or_default();
            if conditional_header.is_some()
                && (status_code == StatusCode::PRECONDITION_FAILED
                    || status_code == StatusCode::CONFLICT)
            {
                return Err(DepotError::PreconditionFailed(format!(
                    "conditional put failed for '{normalized}' (HTTP {status}): {text}"
                )));
            }
            return Err(DepotError::HttpStatus { status, body: text });
        }

        let etag = extract_header(resp.headers(), ETAG)
            .map(|e| trim_etag(&e))
            .unwrap_or(payload_hash);
        let version_id =
            extract_header(resp.headers(), HeaderName::from_static("x-amz-version-id"));

        Ok(PutObjectOutput {
            key: normalized,
            etag,
            version_id,
            size_bytes,
        })
    }
}

#[async_trait]
impl ObjectStore for S3ObjectStore {
    async fn put_object(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
    ) -> Result<PutObjectOutput> {
        self.put_object_inner(key, body, content_type, None).await
    }

    async fn put_object_if_match(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        expected_etag: Option<&str>,
    ) -> Result<PutObjectOutput> {
        let cond = match expected_etag {
            None => ("if-none-match", "*".to_string()),
            Some(etag) => ("if-match", format!("\"{}\"", trim_etag(etag))),
        };
        self.put_object_inner(key, body, content_type, Some(cond))
            .await
    }

    async fn get_object(&self, key: &str) -> Result<Option<ObjectData>> {
        let normalized = normalize_object_key(key)?;
        let full_key = join_prefix(&self.config.prefix, &normalized);
        let url = self.build_object_url(&full_key)?;
        let empty_hash = sha256_hex(&[]);
        let headers = self.apply_sigv4(&Method::GET, &url, &empty_hash, None, None)?;

        let resp = self.http.get(url).headers(headers).send().await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus { status, body: text });
        }

        let resp_headers = resp.headers().clone();
        let body = resp.bytes().await?.to_vec();
        let size_bytes = extract_header(&resp_headers, CONTENT_LENGTH)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(body.len() as u64);
        let etag = extract_header(&resp_headers, ETAG).map(|e| trim_etag(&e));
        let content_type = extract_header(&resp_headers, CONTENT_TYPE);
        let version_id = extract_header(&resp_headers, HeaderName::from_static("x-amz-version-id"));
        let last_modified =
            extract_header(&resp_headers, LAST_MODIFIED).and_then(|s| parse_http_date(&s));

        Ok(Some(ObjectData {
            metadata: ObjectMetadata {
                key: normalized,
                size_bytes,
                etag,
                content_type,
                version_id,
                last_modified,
            },
            body,
        }))
    }

    async fn head_object(&self, key: &str) -> Result<Option<ObjectMetadata>> {
        let normalized = normalize_object_key(key)?;
        let full_key = join_prefix(&self.config.prefix, &normalized);
        let url = self.build_object_url(&full_key)?;
        let empty_hash = sha256_hex(&[]);
        let headers = self.apply_sigv4(&Method::HEAD, &url, &empty_hash, None, None)?;

        let resp = self.http.head(url).headers(headers).send().await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            return Err(DepotError::HttpStatus {
                status,
                body: String::new(),
            });
        }

        let size_bytes = extract_header(resp.headers(), CONTENT_LENGTH)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        let etag = extract_header(resp.headers(), ETAG).map(|e| trim_etag(&e));
        let content_type = extract_header(resp.headers(), CONTENT_TYPE);
        let version_id =
            extract_header(resp.headers(), HeaderName::from_static("x-amz-version-id"));
        let last_modified =
            extract_header(resp.headers(), LAST_MODIFIED).and_then(|s| parse_http_date(&s));

        Ok(Some(ObjectMetadata {
            key: normalized,
            size_bytes,
            etag,
            content_type,
            version_id,
            last_modified,
        }))
    }

    async fn list_objects(&self, prefix: &str) -> Result<Vec<ObjectSummary>> {
        let clean_prefix = prefix.trim_start_matches('/');
        let full_prefix = join_prefix(&self.config.prefix, clean_prefix);
        let empty_hash = sha256_hex(&[]);

        let mut results = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut url = self.build_bucket_url()?;
            {
                let mut q = url.query_pairs_mut();
                q.append_pair("list-type", "2");
                if !full_prefix.is_empty() {
                    q.append_pair("prefix", &full_prefix);
                }
                if let Some(ref token) = continuation_token {
                    q.append_pair("continuation-token", token);
                }
            }

            let headers = self.apply_sigv4(&Method::GET, &url, &empty_hash, None, None)?;
            let resp = self.http.get(url).headers(headers).send().await?;
            if !resp.status().is_success() {
                let status = resp.status().as_u16();
                let text = resp.text().await.unwrap_or_default();
                return Err(DepotError::HttpStatus { status, body: text });
            }

            let xml = resp.text().await?;
            let (mut page_items, next_token) = parse_list_bucket_result(&xml);
            for item in &mut page_items {
                item.key = strip_store_prefix(&self.config.prefix, &item.key);
            }
            results.extend(page_items);

            match next_token {
                Some(tok) if !tok.is_empty() => continuation_token = Some(tok),
                _ => break,
            }
        }

        results.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(results)
    }

    async fn delete_object(&self, key: &str) -> Result<()> {
        let normalized = normalize_object_key(key)?;
        let full_key = join_prefix(&self.config.prefix, &normalized);
        let url = self.build_object_url(&full_key)?;
        let empty_hash = sha256_hex(&[]);
        let headers = self.apply_sigv4(&Method::DELETE, &url, &empty_hash, None, None)?;

        let resp = self.http.delete(url).headers(headers).send().await?;
        if resp.status() == StatusCode::NOT_FOUND || resp.status().is_success() {
            return Ok(());
        }
        let status = resp.status().as_u16();
        let text = resp.text().await.unwrap_or_default();
        Err(DepotError::HttpStatus { status, body: text })
    }
}

fn extract_header(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn trim_etag(etag: &str) -> String {
    etag.trim().trim_matches('"').to_string()
}

fn parse_http_date(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc2822(raw)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
        .or_else(|| {
            DateTime::parse_from_rfc3339(raw)
                .ok()
                .map(|dt| dt.with_timezone(&Utc))
        })
}

fn parse_list_bucket_result(xml: &str) -> (Vec<ObjectSummary>, Option<String>) {
    let mut items = Vec::new();
    let mut cursor = xml;
    while let Some(start) = cursor.find("<Contents>") {
        let after_start = &cursor[start + "<Contents>".len()..];
        let Some(end) = after_start.find("</Contents>") else {
            break;
        };
        let block = &after_start[..end];
        if let Some(key) = extract_xml_tag(block, "Key") {
            let size_bytes = extract_xml_tag(block, "Size")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let etag = extract_xml_tag(block, "ETag").map(|e| trim_etag(&e));
            let last_modified =
                extract_xml_tag(block, "LastModified").and_then(|s| parse_http_date(&s));
            items.push(ObjectSummary {
                key,
                size_bytes,
                etag,
                last_modified,
            });
        }
        cursor = &after_start[end + "</Contents>".len()..];
    }

    let is_truncated =
        extract_xml_tag(xml, "IsTruncated").is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let next_token = if is_truncated {
        extract_xml_tag(xml, "NextContinuationToken")
    } else {
        None
    };

    (items, next_token)
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let rest = &xml[start..];
    let end = rest.find(&close)?;
    Some(xml_unescape(&rest[..end]))
}

fn xml_unescape(raw: &str) -> String {
    raw.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LocalObjectMeta {
    etag: String,
    content_type: String,
    size_bytes: u64,
    last_modified: DateTime<Utc>,
}

/// Local filesystem fallback implementation of [`ObjectStore`].
#[derive(Debug, Clone)]
pub struct LocalFsObjectStore {
    root: PathBuf,
    prefix: String,
}

impl LocalFsObjectStore {
    /// Create a new [`LocalFsObjectStore`] rooted at `root`.
    pub fn new(root: impl Into<PathBuf>, prefix: &str) -> Self {
        Self {
            root: root.into(),
            prefix: normalize_prefix(prefix),
        }
    }

    /// Return the root directory path.
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn data_path(&self, full_key: &str) -> PathBuf {
        self.root.join(full_key)
    }

    fn meta_path(&self, full_key: &str) -> PathBuf {
        self.root.join(".meta").join(format!("{full_key}.json"))
    }

    fn lock_path(&self, full_key: &str) -> PathBuf {
        let key_hash = sha256_hex(full_key.as_bytes());
        self.root.join(".locks").join(format!("{key_hash}.lock"))
    }

    async fn put_object_local(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        condition: Option<Option<&str>>,
    ) -> Result<PutObjectOutput> {
        let normalized = normalize_object_key(key)?;
        let full_key = join_prefix(&self.config_prefix(), &normalized);
        let data_path = self.data_path(&full_key);
        let meta_path = self.meta_path(&full_key);
        let lock_path = self.lock_path(&full_key);
        let content_type_owned = content_type.to_string();
        let expected_cond = condition.map(|opt| opt.map(trim_etag));
        let normalized_for_task = normalized.clone();

        tokio::task::spawn_blocking(move || -> Result<PutObjectOutput> {
            let _guard = LocalKeyLock::lock_exclusive(&lock_path)?;

            if let Some(expected_opt) = expected_cond {
                let exists = data_path.is_file();
                match expected_opt {
                    None => {
                        if exists {
                            return Err(DepotError::PreconditionFailed(format!(
                                "conditional put failed for '{normalized_for_task}': object already exists"
                            )));
                        }
                    }
                    Some(expected_etag) => {
                        if !exists {
                            return Err(DepotError::PreconditionFailed(format!(
                                "conditional put failed for '{normalized_for_task}': object does not exist"
                            )));
                        }
                        let current_bytes = std::fs::read(&data_path)?;
                        let current_etag = sha256_hex(&current_bytes);
                        if current_etag != expected_etag {
                            return Err(DepotError::PreconditionFailed(format!(
                                "conditional put failed for '{normalized_for_task}': etag mismatch (expected '{expected_etag}', current '{current_etag}')"
                            )));
                        }
                    }
                }
            }

            let etag = sha256_hex(&body);
            let size_bytes = body.len() as u64;
            let meta = LocalObjectMeta {
                etag: etag.clone(),
                content_type: content_type_owned,
                size_bytes,
                last_modified: Utc::now(),
            };

            write_atomic_durable_sync(&data_path, &body)?;
            let meta_json = serde_json::to_vec(&meta)?;
            write_atomic_durable_sync(&meta_path, &meta_json)?;

            Ok(PutObjectOutput {
                key: normalized_for_task,
                etag,
                version_id: None,
                size_bytes,
            })
        })
        .await
        .map_err(|e| DepotError::Internal(format!("local object store put task failed: {e}")))?
    }
}

#[async_trait]
impl ObjectStore for LocalFsObjectStore {
    async fn put_object(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
    ) -> Result<PutObjectOutput> {
        self.put_object_local(key, body, content_type, None).await
    }

    async fn put_object_if_match(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        expected_etag: Option<&str>,
    ) -> Result<PutObjectOutput> {
        self.put_object_local(key, body, content_type, Some(expected_etag))
            .await
    }

    async fn get_object(&self, key: &str) -> Result<Option<ObjectData>> {
        let normalized = normalize_object_key(key)?;
        let full_key = join_prefix(&self.prefix, &normalized);
        let data_path = self.data_path(&full_key);

        let body = match tokio::fs::read(&data_path).await {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(DepotError::Io(err)),
        };

        let meta = read_local_meta(&self.meta_path(&full_key)).await;
        let size_bytes = body.len() as u64;
        // Derive ETag directly from the atomically read payload so (body, etag) is always consistent.
        let etag = sha256_hex(&body);
        let content_type = meta.as_ref().map(|m| m.content_type.clone());
        let last_modified = meta.map(|m| m.last_modified);

        Ok(Some(ObjectData {
            metadata: ObjectMetadata {
                key: normalized,
                size_bytes,
                etag: Some(etag),
                content_type,
                version_id: None,
                last_modified,
            },
            body,
        }))
    }

    async fn head_object(&self, key: &str) -> Result<Option<ObjectMetadata>> {
        let normalized = normalize_object_key(key)?;
        let full_key = join_prefix(&self.prefix, &normalized);
        let data_path = self.data_path(&full_key);

        let fs_meta = match tokio::fs::metadata(&data_path).await {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(DepotError::Io(err)),
        };

        let meta = read_local_meta(&self.meta_path(&full_key)).await;
        Ok(Some(ObjectMetadata {
            key: normalized,
            size_bytes: fs_meta.len(),
            etag: meta.as_ref().map(|m| m.etag.clone()),
            content_type: meta.as_ref().map(|m| m.content_type.clone()),
            version_id: None,
            last_modified: meta.map(|m| m.last_modified),
        }))
    }

    async fn list_objects(&self, prefix: &str) -> Result<Vec<ObjectSummary>> {
        let clean_prefix = prefix.trim_start_matches('/');
        let full_prefix = join_prefix(&self.prefix, clean_prefix);

        let mut results = Vec::new();
        if !self.root.exists() {
            return Ok(results);
        }

        let root = self.root.clone();
        let store_prefix = self.prefix.clone();
        let collected =
            tokio::task::spawn_blocking(move || -> std::io::Result<Vec<ObjectSummary>> {
                let mut out = Vec::new();
                walk_local_objects(&root, &root, &store_prefix, &full_prefix, &mut out)?;
                out.sort_by(|a, b| a.key.cmp(&b.key));
                Ok(out)
            })
            .await
            .map_err(|e| DepotError::Internal(format!("list_objects task failed: {e}")))??;

        results.extend(collected);
        Ok(results)
    }

    async fn delete_object(&self, key: &str) -> Result<()> {
        let normalized = normalize_object_key(key)?;
        let full_key = join_prefix(&self.prefix, &normalized);
        let data_path = self.data_path(&full_key);
        let meta_path = self.meta_path(&full_key);
        let lock_path = self.lock_path(&full_key);

        tokio::task::spawn_blocking(move || -> Result<()> {
            let _guard = LocalKeyLock::lock_exclusive(&lock_path)?;
            for path in [data_path, meta_path] {
                match std::fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(DepotError::Io(err)),
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| DepotError::Internal(format!("local object store delete task failed: {e}")))?
    }
}

impl LocalFsObjectStore {
    fn config_prefix(&self) -> String {
        self.prefix.clone()
    }
}

struct LocalKeyLock {
    _file: std::fs::File,
}

impl LocalKeyLock {
    fn lock_exclusive(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        #[cfg(unix)]
        let file = {
            use std::ffi::CString;
            use std::os::fd::FromRawFd;
            use std::os::unix::ffi::OsStrExt;

            let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
                DepotError::ObjectStore("object lock path contains interior NUL byte".to_string())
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
            unsafe { std::fs::File::from_raw_fd(fd) }
        };
        #[cfg(not(unix))]
        let file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(path)?;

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
}

fn write_atomic_durable_sync(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write as _;

    let parent = path
        .parent()
        .ok_or_else(|| DepotError::ObjectStore("object path has no parent".to_string()))?;
    std::fs::create_dir_all(parent)?;

    let seq = LOCAL_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".tmp-{}-{seq}", std::process::id());
    let tmp_path = parent.join(tmp_name);
    {
        let mut f = std::fs::File::create(&tmp_path)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp_path, path)?;
    if let Ok(dir) = std::fs::File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

async fn read_local_meta(path: &Path) -> Option<LocalObjectMeta> {
    let bytes = tokio::fs::read(path).await.ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn walk_local_objects(
    root: &Path,
    dir: &Path,
    store_prefix: &str,
    full_prefix: &str,
    out: &mut Vec<ObjectSummary>,
) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        let ft = entry.file_type()?;
        if ft.is_dir() {
            walk_local_objects(root, &path, store_prefix, full_prefix, out)?;
        } else if ft.is_file() {
            let Ok(rel) = path.strip_prefix(root) else {
                continue;
            };
            let full_key = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            if !full_prefix.is_empty() && !full_key.starts_with(full_prefix) {
                continue;
            }
            let meta_path = root.join(".meta").join(format!("{full_key}.json"));
            let meta = std::fs::read(&meta_path)
                .ok()
                .and_then(|b| serde_json::from_slice::<LocalObjectMeta>(&b).ok());
            let size_bytes = entry.metadata()?.len();
            out.push(ObjectSummary {
                key: strip_store_prefix(store_prefix, &full_key),
                size_bytes,
                etag: meta.as_ref().map(|m| m.etag.clone()),
                last_modified: meta.map(|m| m.last_modified),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sigv4_produces_deterministic_authorization_header() {
        let url = Url::parse("http://127.0.0.1:9000/my-bucket/archives/org/repo/a.tar.gz?list-type=2&prefix=archives%2F").unwrap();
        let ts = DateTime::parse_from_rfc3339("2026-12-27T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let payload_hash = sha256_hex(b"hello world");

        let mut extra = BTreeMap::new();
        extra.insert("content-type".to_string(), "application/gzip".to_string());

        let creds = SigV4Credentials {
            region: "us-east-1",
            access_key_id: "AKIAEXAMPLE",
            secret_access_key: "SECRETEXAMPLE",
        };
        let sig1 = sign_s3_request("PUT", &url, &extra, &payload_hash, creds, ts);
        let sig2 = sign_s3_request("PUT", &url, &extra, &payload_hash, creds, ts);

        assert_eq!(sig1, sig2);
        assert_eq!(sig1.amz_date, "20261227T000000Z");
        assert!(sig1.authorization.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261227/us-east-1/s3/aws4_request, SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date, Signature="
        ));
    }

    #[test]
    fn rejects_traversal_object_keys() {
        assert!(normalize_object_key("../secret").is_err());
        assert!(normalize_object_key("a/../b").is_err());
        assert!(normalize_object_key("").is_err());
        assert!(normalize_object_key("a//b").is_err());
        assert_eq!(
            normalize_object_key("/archives/org/repo/snap.tar.gz").unwrap(),
            "archives/org/repo/snap.tar.gz"
        );
    }

    #[test]
    fn parses_list_bucket_result_xml() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok-1</NextContinuationToken>
  <Contents>
    <Key>pfx/archives/org/repo/one.tar.gz</Key>
    <Size>42</Size>
    <ETag>&quot;abc123&quot;</ETag>
    <LastModified>2026-12-27T00:00:00Z</LastModified>
  </Contents>
</ListBucketResult>"#;

        let (items, next) = parse_list_bucket_result(xml);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].key, "pfx/archives/org/repo/one.tar.gz");
        assert_eq!(items[0].size_bytes, 42);
        assert_eq!(items[0].etag.as_deref(), Some("abc123"));
        assert_eq!(next.as_deref(), Some("tok-1"));
    }

    #[tokio::test]
    async fn local_fs_object_store_round_trip() {
        let root = std::env::temp_dir().join(format!(
            "agent-depot-local-store-test-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        let store = LocalFsObjectStore::new(&root, "depot");

        let put = store
            .put_object(
                "lfs/org/repo/ab/cd/abcdef",
                b"payload".to_vec(),
                "application/octet-stream",
            )
            .await
            .unwrap();
        assert_eq!(put.size_bytes, 7);
        assert!(put.version_id.is_none());

        let head = store
            .head_object("lfs/org/repo/ab/cd/abcdef")
            .await
            .unwrap()
            .expect("head exists");
        assert_eq!(head.size_bytes, 7);
        assert_eq!(head.etag.as_deref(), Some(put.etag.as_str()));

        let got = store
            .get_object("lfs/org/repo/ab/cd/abcdef")
            .await
            .unwrap()
            .expect("get exists");
        assert_eq!(got.body, b"payload");

        let listed = store.list_objects("lfs/org/").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].key, "lfs/org/repo/ab/cd/abcdef");

        store
            .delete_object("lfs/org/repo/ab/cd/abcdef")
            .await
            .unwrap();
        assert!(
            store
                .head_object("lfs/org/repo/ab/cd/abcdef")
                .await
                .unwrap()
                .is_none()
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn s3_config_debug_redacts_credentials() {
        let cfg = S3ClientConfig {
            endpoint_url: "https://s3.example.org".to_string(),
            region: "us-east-1".to_string(),
            bucket: "b".to_string(),
            prefix: String::new(),
            path_style: true,
            access_key_id: "SUPER_SECRET_AK".to_string(),
            secret_access_key: "SUPER_SECRET_SK".to_string(),
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("SUPER_SECRET_AK"));
        assert!(!rendered.contains("SUPER_SECRET_SK"));
        assert!(rendered.contains("<redacted>"));
    }

    #[tokio::test]
    async fn local_fs_object_store_conditional_cas_and_concurrent_race() {
        let root = std::env::temp_dir().join(format!(
            "agent-depot-local-cas-test-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        let store = Arc::new(LocalFsObjectStore::new(&root, "depot"));

        // If-None-Match: * succeeds when key does not exist.
        let created = store
            .put_object_if_match("heads/s.json", b"v1".to_vec(), "application/json", None)
            .await
            .expect("create-only put must succeed");

        // Second If-None-Match: * fails with PreconditionFailed.
        let dup_err = store
            .put_object_if_match("heads/s.json", b"v2".to_vec(), "application/json", None)
            .await
            .expect_err("create-only put must fail when object exists");
        assert!(matches!(dup_err, DepotError::PreconditionFailed(_)));

        // get_with_etag returns matching payload and ETag.
        let (bytes, etag) = store
            .get_with_etag("heads/s.json")
            .await
            .unwrap()
            .expect("object exists");
        assert_eq!(bytes, b"v1");
        assert_eq!(etag, created.etag);

        // Wrong ETag fails with PreconditionFailed.
        let bad_etag = store
            .put_object_if_match(
                "heads/s.json",
                b"v2".to_vec(),
                "application/json",
                Some("0000000000000000"),
            )
            .await
            .expect_err("mismatched ETag must fail");
        assert!(matches!(bad_etag, DepotError::PreconditionFailed(_)));

        // Missing key with Some(etag) fails with PreconditionFailed.
        let missing_err = store
            .put_object_if_match(
                "heads/missing.json",
                b"v1".to_vec(),
                "application/json",
                Some(&etag),
            )
            .await
            .expect_err("If-Match on missing object must fail");
        assert!(matches!(missing_err, DepotError::PreconditionFailed(_)));

        // 16 concurrent CAS writers racing on the same ETag: exactly 1 wins.
        let mut tasks = Vec::new();
        for i in 0..16u32 {
            let s = store.clone();
            let exp = etag.clone();
            tasks.push(tokio::spawn(async move {
                s.put_object_if_match(
                    "heads/s.json",
                    format!("winner-{i}").into_bytes(),
                    "application/json",
                    Some(&exp),
                )
                .await
            }));
        }
        let mut winners = 0usize;
        let mut conflicts = 0usize;
        for t in tasks {
            match t.await.unwrap() {
                Ok(_) => winners += 1,
                Err(DepotError::PreconditionFailed(_)) => conflicts += 1,
                Err(other) => panic!("unexpected error in CAS race: {other}"),
            }
        }
        assert_eq!(winners, 1);
        assert_eq!(conflicts, 15);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn sigv4_signs_conditional_cas_headers() {
        let url = Url::parse("http://127.0.0.1:9000/my-bucket/turn-commits/heads/s.json").unwrap();
        let ts = DateTime::parse_from_rfc3339("2026-12-31T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let payload_hash = sha256_hex(b"{}");
        let mut extra = BTreeMap::new();
        extra.insert("content-type".to_string(), "application/json".to_string());
        extra.insert("if-match".to_string(), "\"abc123\"".to_string());

        let creds = SigV4Credentials {
            region: "us-east-1",
            access_key_id: "AKIAEXAMPLE",
            secret_access_key: "SECRETEXAMPLE",
        };
        let sig = sign_s3_request("PUT", &url, &extra, &payload_hash, creds, ts);
        assert!(
            sig.authorization.contains(
                "SignedHeaders=content-type;host;if-match;x-amz-content-sha256;x-amz-date"
            ),
            "If-Match header must be included in SigV4 SignedHeaders: {}",
            sig.authorization
        );
    }
}
