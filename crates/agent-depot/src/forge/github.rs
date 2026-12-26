use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;

use crate::domain::RepoId;
use crate::error::{DepotError, Result};
use crate::forge::{
    Forge, ForgeEvent, ForgeEventKind, ForgeRepoMetadata, header_value, inject_url_credentials,
};

type HmacSha256 = Hmac<Sha256>;

/// Configuration for a GitHub App or GitHub API forge integration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GitHubAppConfig {
    /// Logical forge name used in [`RepoId::forge`].
    pub name: String,
    /// Base GitHub API URL (for example `https://api.github.com`).
    pub api_url: String,
    /// Optional GitHub App ID.
    pub app_id: Option<u64>,
    /// Optional GitHub App installation ID.
    pub installation_id: Option<u64>,
    /// Optional environment variable holding the GitHub App private key PEM.
    pub private_key_env: Option<String>,
    /// Optional environment variable holding a bearer API token.
    pub token_env: Option<String>,
    /// Optional environment variable holding the webhook HMAC-SHA256 secret.
    pub webhook_secret_env: Option<String>,
}

impl Default for GitHubAppConfig {
    fn default() -> Self {
        Self {
            name: "github".to_string(),
            api_url: "https://api.github.com".to_string(),
            app_id: None,
            installation_id: None,
            private_key_env: None,
            token_env: None,
            webhook_secret_env: None,
        }
    }
}

/// GitHub App installation access token returned by the token exchange endpoint.
///
/// The secret `token` value is redacted in [`fmt::Debug`] output.
#[derive(Clone, PartialEq, Eq, Deserialize)]
pub struct InstallationToken {
    pub token: String,
    pub expires_at: Option<String>,
}

impl fmt::Debug for InstallationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InstallationToken")
            .field("token", &"[REDACTED]")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    expires_at_unix: u64,
}

/// GitHub forge adapter implementing webhook verification, event parsing,
/// GitHub App JWT/installation token auth, and repository discovery.
#[derive(Clone)]
pub struct GitHubForge {
    config: GitHubAppConfig,
    http: reqwest::Client,
    token_override: Option<String>,
    private_key_pem_override: Option<String>,
    cached_installation_token: Arc<Mutex<Option<CachedToken>>>,
}

impl fmt::Debug for GitHubForge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GitHubForge")
            .field("config", &self.config)
            .field("has_token_override", &self.token_override.is_some())
            .field(
                "has_private_key_override",
                &self.private_key_pem_override.is_some(),
            )
            .finish()
    }
}

impl GitHubForge {
    /// Create a new [`GitHubForge`] from configuration.
    pub fn new(config: GitHubAppConfig) -> Self {
        Self {
            config,
            http: reqwest::Client::new(),
            token_override: None,
            private_key_pem_override: None,
            cached_installation_token: Arc::new(Mutex::new(None)),
        }
    }

    /// Supply an explicit bearer token directly instead of reading from `token_env`.
    pub fn with_token(mut self, token: Option<String>) -> Self {
        self.token_override = token.filter(|s| !s.is_empty());
        self
    }

    /// Supply an explicit GitHub App private key PEM instead of reading from `private_key_env`.
    pub fn with_private_key_pem(mut self, pem: Option<String>) -> Self {
        self.private_key_pem_override = pem.filter(|s| !s.trim().is_empty());
        self
    }

    /// Borrow the underlying [`GitHubAppConfig`].
    pub fn config(&self) -> &GitHubAppConfig {
        &self.config
    }

    /// Mint a short-lived RS256 GitHub App JWT using a PKCS#1 or PKCS#8 RSA private key PEM.
    pub fn mint_app_jwt(
        &self,
        private_key_pem: &str,
        app_id: u64,
        now_unix: u64,
    ) -> Result<String> {
        let key_pair = decode_rsa_key_pair_pem(private_key_pem)?;
        let header_json = serde_json::to_vec(&json!({
            "alg": "RS256",
            "typ": "JWT",
        }))?;
        let claims_json = serde_json::to_vec(&json!({
            "iat": now_unix.saturating_sub(60),
            "exp": now_unix.saturating_add(540),
            "iss": app_id.to_string(),
        }))?;

        let header_b64 = URL_SAFE_NO_PAD.encode(header_json);
        let claims_b64 = URL_SAFE_NO_PAD.encode(claims_json);
        let signing_input = format!("{header_b64}.{claims_b64}");

        let rng = SystemRandom::new();
        let mut signature = vec![0u8; key_pair.public().modulus_len()];
        key_pair
            .sign(
                &RSA_PKCS1_SHA256,
                &rng,
                signing_input.as_bytes(),
                &mut signature,
            )
            .map_err(|_| DepotError::Forge("failed to sign github app JWT".to_string()))?;

        let sig_b64 = URL_SAFE_NO_PAD.encode(signature);
        Ok(format!("{signing_input}.{sig_b64}"))
    }

    /// Exchange a GitHub App JWT for an installation access token.
    pub async fn exchange_installation_token(
        &self,
        jwt: &str,
        installation_id: u64,
    ) -> Result<InstallationToken> {
        let base = self.config.api_url.trim_end_matches('/');
        let url = format!("{base}/app/installations/{installation_id}/access_tokens");

        let resp = self
            .http
            .post(&url)
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .header("User-Agent", format!("agent-depot/{}", crate::VERSION))
            .bearer_auth(jwt)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }

        let token: InstallationToken = resp.json().await?;
        if token.token.is_empty() {
            return Err(DepotError::Forge(
                "github installation token response contained an empty token".to_string(),
            ));
        }
        Ok(token)
    }

    /// Resolve a usable bearer token from cache, GitHub App JWT exchange, or static token config.
    pub async fn resolve_auth_token(&self) -> Result<Option<String>> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        if let (Some(app_id), Some(installation_id)) =
            (self.config.app_id, self.config.installation_id)
        {
            let pem = self.private_key_pem_override.clone().or_else(|| {
                self.config
                    .private_key_env
                    .as_deref()
                    .and_then(|key| std::env::var(key).ok())
                    .filter(|s| !s.trim().is_empty())
            });

            if let Some(pem) = pem {
                {
                    let cache = self.cached_installation_token.lock().await;
                    if let Some(cached) = cache.as_ref()
                        && cached.expires_at_unix > now.saturating_add(60)
                    {
                        return Ok(Some(cached.token.clone()));
                    }
                }

                let jwt = self.mint_app_jwt(&pem, app_id, now)?;
                let exchanged = self
                    .exchange_installation_token(&jwt, installation_id)
                    .await?;
                let expires_at_unix = exchanged
                    .expires_at
                    .as_deref()
                    .and_then(|ts| DateTime::parse_from_rfc3339(ts).ok())
                    .map(|dt| dt.with_timezone(&Utc).timestamp().max(0) as u64)
                    .unwrap_or_else(|| now.saturating_add(3000));

                let mut cache = self.cached_installation_token.lock().await;
                *cache = Some(CachedToken {
                    token: exchanged.token.clone(),
                    expires_at_unix,
                });
                return Ok(Some(exchanged.token));
            }
        }

        if let Some(token) = &self.token_override {
            return Ok(Some(token.clone()));
        }

        if let Some(env_key) = &self.config.token_env
            && let Ok(token) = std::env::var(env_key)
            && !token.is_empty()
        {
            return Ok(Some(token));
        }

        Ok(None)
    }

    /// Compute the `sha256=<hex>` signature header value for a GitHub webhook payload.
    pub fn sign_payload(secret: &str, body: &[u8]) -> Result<String> {
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
            .map_err(|e| DepotError::Forge(format!("invalid HMAC key: {e}")))?;
        mac.update(body);
        let digest = mac.finalize().into_bytes();
        Ok(format!("sha256={}", hex::encode(digest)))
    }

    fn extract_repo(&self, payload: &Value) -> Result<Option<RepoId>> {
        let Some(repo) = payload.get("repository") else {
            return Ok(None);
        };

        if let Some(full_name) = repo.get("full_name").and_then(Value::as_str)
            && let Some((owner, name)) = full_name.split_once('/')
        {
            return RepoId::new(&self.config.name, owner, name).map(Some);
        }

        let owner = repo
            .get("owner")
            .and_then(|o| o.get("login").or_else(|| o.get("name")))
            .and_then(Value::as_str);
        let name = repo.get("name").and_then(Value::as_str);

        match (owner, name) {
            (Some(owner), Some(name)) => RepoId::new(&self.config.name, owner, name).map(Some),
            _ => Ok(None),
        }
    }
}

#[async_trait]
impl Forge for GitHubForge {
    fn name(&self) -> &str {
        &self.config.name
    }

    fn verify_webhook(
        &self,
        headers: &BTreeMap<String, String>,
        body: &[u8],
        secret: &str,
    ) -> Result<()> {
        if secret.is_empty() {
            return Err(DepotError::Forge(
                "github webhook secret is not configured".to_string(),
            ));
        }

        let signature = header_value(headers, "x-hub-signature-256")
            .ok_or_else(|| DepotError::Forge("missing X-Hub-Signature-256 header".to_string()))?;

        let provided_hex = signature.strip_prefix("sha256=").ok_or_else(|| {
            DepotError::Forge("invalid X-Hub-Signature-256 format: missing sha256= prefix".into())
        })?;

        let provided_bytes = hex::decode(provided_hex).map_err(|_| {
            DepotError::Forge("invalid X-Hub-Signature-256 format: invalid hex".to_string())
        })?;

        let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
            .map_err(|e| DepotError::Forge(format!("invalid HMAC key: {e}")))?;
        mac.update(body);
        let expected_bytes = mac.finalize().into_bytes();

        if provided_bytes.len() != expected_bytes.len()
            || provided_bytes
                .as_slice()
                .ct_eq(expected_bytes.as_slice())
                .unwrap_u8()
                != 1
        {
            return Err(DepotError::Forge(
                "github webhook signature mismatch".to_string(),
            ));
        }

        Ok(())
    }

    fn parse_webhook(&self, headers: &BTreeMap<String, String>, body: &[u8]) -> Result<ForgeEvent> {
        let event_name = header_value(headers, "x-github-event")
            .ok_or_else(|| DepotError::Forge("missing X-GitHub-Event header".to_string()))?;
        let delivery_id = header_value(headers, "x-github-delivery").map(ToOwned::to_owned);
        let payload: Value = serde_json::from_slice(body)?;
        let repo = self.extract_repo(&payload)?;

        let kind = match event_name {
            "ping" => ForgeEventKind::Ping,
            "push" => {
                let ref_name = payload
                    .get("ref")
                    .and_then(Value::as_str)
                    .ok_or_else(|| DepotError::Forge("github push payload missing 'ref'".into()))?
                    .to_string();
                let after_sha = payload
                    .get("after")
                    .and_then(Value::as_str)
                    .ok_or_else(|| DepotError::Forge("github push payload missing 'after'".into()))?
                    .to_string();
                ForgeEventKind::Push {
                    ref_name,
                    after_sha,
                }
            }
            "repository" => {
                let action = payload
                    .get("action")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                match action {
                    "created" => ForgeEventKind::RepositoryCreated,
                    "archived" => ForgeEventKind::RepositoryArchived,
                    "renamed" => {
                        let previous_name = payload
                            .get("changes")
                            .and_then(|c| c.get("repository"))
                            .and_then(|r| r.get("name"))
                            .and_then(|n| n.get("from"))
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned);
                        ForgeEventKind::RepositoryRenamed { previous_name }
                    }
                    "deleted" => ForgeEventKind::RepositoryDeleted,
                    "edited" | "unarchived" | "publicized" | "privatized" | "transferred" => {
                        ForgeEventKind::RepositoryUpdated
                    }
                    other => ForgeEventKind::Other(format!("repository:{other}")),
                }
            }
            "organization" => {
                let organization = payload
                    .get("organization")
                    .and_then(|o| o.get("login"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                ForgeEventKind::OrgMetadataUpdated { organization }
            }
            other => ForgeEventKind::Other(other.to_string()),
        };

        Ok(ForgeEvent {
            delivery_id,
            repo,
            kind,
        })
    }

    async fn fetch_repo_metadata(&self, repo: &RepoId) -> Result<ForgeRepoMetadata> {
        let base = self.config.api_url.trim_end_matches('/');
        let url = format!("{base}/repos/{}/{}", repo.owner, repo.name);

        let mut req = self
            .http
            .get(&url)
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .header("User-Agent", format!("agent-depot/{}", crate::VERSION));

        if let Some(token) = self.resolve_auth_token().await? {
            req = req.bearer_auth(token);
        }

        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(DepotError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }

        #[derive(Deserialize)]
        struct GitHubRepoResponse {
            clone_url: String,
            default_branch: Option<String>,
            #[serde(default)]
            archived: bool,
            #[serde(default)]
            private: bool,
        }

        let data: GitHubRepoResponse = resp.json().await?;
        Ok(ForgeRepoMetadata {
            repo: repo.clone(),
            clone_url: data.clone_url,
            default_branch: data.default_branch.unwrap_or_else(|| "main".to_string()),
            archived: data.archived,
            private: data.private,
        })
    }

    async fn list_org_repos(&self, org: &str) -> Result<Vec<ForgeRepoMetadata>> {
        let base = self.config.api_url.trim_end_matches('/');
        let token = self.resolve_auth_token().await?;
        let mut repos = Vec::new();
        let mut page = 1u32;

        loop {
            let url = format!("{base}/orgs/{org}/repos?type=all&per_page=100&page={page}");
            let mut req = self
                .http
                .get(&url)
                .header("Accept", "application/vnd.github+json")
                .header("X-GitHub-Api-Version", "2022-11-28")
                .header("User-Agent", format!("agent-depot/{}", crate::VERSION));

            if let Some(tok) = token.as_deref() {
                req = req.bearer_auth(tok);
            }

            let resp = req.send().await?;
            let status = resp.status();
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                return Err(DepotError::HttpStatus {
                    status: status.as_u16(),
                    body,
                });
            }

            #[derive(Deserialize)]
            struct GitHubOrgRepo {
                name: String,
                owner: Option<GitHubOwner>,
                clone_url: String,
                default_branch: Option<String>,
                #[serde(default)]
                archived: bool,
                #[serde(default)]
                private: bool,
            }

            #[derive(Deserialize)]
            struct GitHubOwner {
                login: String,
            }

            let batch: Vec<GitHubOrgRepo> = resp.json().await?;
            let batch_len = batch.len();
            for item in batch {
                let owner = item
                    .owner
                    .map(|o| o.login)
                    .unwrap_or_else(|| org.to_string());
                let repo_id = RepoId::new(&self.config.name, owner, item.name)?;
                repos.push(ForgeRepoMetadata {
                    repo: repo_id,
                    clone_url: item.clone_url,
                    default_branch: item.default_branch.unwrap_or_else(|| "main".to_string()),
                    archived: item.archived,
                    private: item.private,
                });
            }

            if batch_len < 100 {
                break;
            }
            page = page.saturating_add(1);
        }

        Ok(repos)
    }

    async fn authenticated_clone_url(&self, clone_url: &str) -> Result<String> {
        if let Some(token) = self.resolve_auth_token().await? {
            return Ok(inject_url_credentials(clone_url, "x-access-token", &token));
        }
        Ok(clone_url.to_string())
    }
}

fn extract_pem_body(pem: &str, begin_marker: &str, end_marker: &str) -> Result<String> {
    let start = pem
        .find(begin_marker)
        .ok_or_else(|| DepotError::Forge("missing PEM begin marker".to_string()))?
        + begin_marker.len();
    let end = pem[start..]
        .find(end_marker)
        .ok_or_else(|| DepotError::Forge("missing PEM end marker".to_string()))?
        + start;
    let cleaned: String = pem[start..end]
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    if cleaned.is_empty() {
        return Err(DepotError::Forge("PEM key body is empty".to_string()));
    }
    Ok(cleaned)
}

fn decode_rsa_key_pair_pem(pem: &str) -> Result<RsaKeyPair> {
    let trimmed = pem.trim();
    let (is_pkcs8, body_b64) = if trimmed.contains("-----BEGIN PRIVATE KEY-----") {
        (
            true,
            extract_pem_body(
                trimmed,
                "-----BEGIN PRIVATE KEY-----",
                "-----END PRIVATE KEY-----",
            )?,
        )
    } else if trimmed.contains("-----BEGIN RSA PRIVATE KEY-----") {
        (
            false,
            extract_pem_body(
                trimmed,
                "-----BEGIN RSA PRIVATE KEY-----",
                "-----END RSA PRIVATE KEY-----",
            )?,
        )
    } else {
        return Err(DepotError::Forge(
            "github app private key PEM must be PKCS#1 or PKCS#8 RSA format".to_string(),
        ));
    };

    let der = STANDARD
        .decode(body_b64)
        .map_err(|_| DepotError::Forge("invalid base64 in github app private key".to_string()))?;

    if is_pkcs8 {
        RsaKeyPair::from_pkcs8(&der)
            .map_err(|_| DepotError::Forge("failed to parse PKCS#8 RSA private key".to_string()))
    } else {
        RsaKeyPair::from_der(&der)
            .map_err(|_| DepotError::Forge("failed to parse PKCS#1 RSA private key".to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn verifies_valid_hmac_signature_and_rejects_bad_or_missing() {
        let forge = GitHubForge::new(GitHubAppConfig::default());
        let body = br#"{"zen":"Keep it logically awesome."}"#;
        let secret = "test-webhook-secret";
        let sig = GitHubForge::sign_payload(secret, body).unwrap();

        let valid_headers = headers(&[("X-Hub-Signature-256", &sig)]);
        assert!(forge.verify_webhook(&valid_headers, body, secret).is_ok());

        let wrong_secret_sig = GitHubForge::sign_payload("other-secret", body).unwrap();
        let bad_headers = headers(&[("X-Hub-Signature-256", &wrong_secret_sig)]);
        assert!(forge.verify_webhook(&bad_headers, body, secret).is_err());

        let malformed_headers = headers(&[("X-Hub-Signature-256", "sha1=deadbeef")]);
        assert!(
            forge
                .verify_webhook(&malformed_headers, body, secret)
                .is_err()
        );

        let missing_headers = BTreeMap::new();
        assert!(
            forge
                .verify_webhook(&missing_headers, body, secret)
                .is_err()
        );
    }

    #[test]
    fn parses_ping_push_repository_and_org_events() {
        let forge = GitHubForge::new(GitHubAppConfig::default());

        // Ping
        let ping_event = forge
            .parse_webhook(
                &headers(&[("X-GitHub-Event", "ping"), ("X-GitHub-Delivery", "d-1")]),
                br#"{"zen":"ok"}"#,
            )
            .unwrap();
        assert_eq!(ping_event.delivery_id.as_deref(), Some("d-1"));
        assert_eq!(ping_event.kind, ForgeEventKind::Ping);

        // Push
        let push_body = br#"{
            "ref": "refs/heads/main",
            "after": "0123456789abcdef0123456789abcdef01234567",
            "repository": {"full_name": "ergondev/agent-depot"}
        }"#;
        let push_event = forge
            .parse_webhook(
                &headers(&[("X-GitHub-Event", "push"), ("X-GitHub-Delivery", "d-2")]),
                push_body,
            )
            .unwrap();
        assert_eq!(
            push_event.repo,
            Some(RepoId::new("github", "ergondev", "agent-depot").unwrap())
        );
        assert_eq!(
            push_event.kind,
            ForgeEventKind::Push {
                ref_name: "refs/heads/main".to_string(),
                after_sha: "0123456789abcdef0123456789abcdef01234567".to_string(),
            }
        );

        // Repository created
        let created_event = forge
            .parse_webhook(
                &headers(&[("X-GitHub-Event", "repository")]),
                br#"{"action":"created","repository":{"full_name":"ergondev/new-repo"}}"#,
            )
            .unwrap();
        assert_eq!(created_event.kind, ForgeEventKind::RepositoryCreated);

        // Repository archived
        let archived_event = forge
            .parse_webhook(
                &headers(&[("X-GitHub-Event", "repository")]),
                br#"{"action":"archived","repository":{"full_name":"ergondev/old-repo"}}"#,
            )
            .unwrap();
        assert_eq!(archived_event.kind, ForgeEventKind::RepositoryArchived);

        // Repository renamed
        let renamed_event = forge
            .parse_webhook(
                &headers(&[("X-GitHub-Event", "repository")]),
                br#"{
                    "action": "renamed",
                    "repository": {"full_name": "ergondev/new-name"},
                    "changes": {"repository": {"name": {"from": "old-name"}}}
                }"#,
            )
            .unwrap();
        assert_eq!(
            renamed_event.kind,
            ForgeEventKind::RepositoryRenamed {
                previous_name: Some("old-name".to_string()),
            }
        );

        // Organization metadata updated
        let org_event = forge
            .parse_webhook(
                &headers(&[("X-GitHub-Event", "organization")]),
                br#"{"action":"renamed","organization":{"login":"ergondev"}}"#,
            )
            .unwrap();
        assert_eq!(
            org_event.kind,
            ForgeEventKind::OrgMetadataUpdated {
                organization: "ergondev".to_string(),
            }
        );
    }
}
