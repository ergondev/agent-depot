use std::collections::BTreeMap;

use async_trait::async_trait;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::Sha256;
use subtle::ConstantTimeEq;

use crate::domain::RepoId;
use crate::error::{DepotError, Result};
use crate::forge::{Forge, ForgeEvent, ForgeEventKind, ForgeRepoMetadata, header_value};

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

/// GitHub forge adapter implementing webhook verification, event parsing, and metadata lookup.
#[derive(Debug, Clone)]
pub struct GitHubForge {
    config: GitHubAppConfig,
    http: reqwest::Client,
}

impl GitHubForge {
    /// Create a new [`GitHubForge`] from configuration.
    pub fn new(config: GitHubAppConfig) -> Self {
        Self {
            config,
            http: reqwest::Client::new(),
        }
    }

    /// Borrow the underlying [`GitHubAppConfig`].
    pub fn config(&self) -> &GitHubAppConfig {
        &self.config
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
            .header("User-Agent", format!("agent-depot/{}", crate::VERSION));

        if let Some(env_key) = &self.config.token_env
            && let Ok(token) = std::env::var(env_key)
            && !token.is_empty()
        {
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
            default_branch: String,
            archived: bool,
            private: bool,
        }

        let data: GitHubRepoResponse = resp.json().await?;
        Ok(ForgeRepoMetadata {
            repo: repo.clone(),
            clone_url: data.clone_url,
            default_branch: data.default_branch,
            archived: data.archived,
            private: data.private,
        })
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
