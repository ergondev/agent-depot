use std::collections::BTreeMap;
use std::fmt;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use subtle::ConstantTimeEq;

use crate::domain::RepoId;
use crate::error::{DepotError, Result};
use crate::forge::{
    Forge, ForgeEvent, ForgeEventKind, ForgeRepoMetadata, header_value, inject_url_credentials,
};

/// Configuration for a GitLab forge integration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GitLabConfig {
    /// Logical forge name used in [`RepoId::forge`].
    pub name: String,
    /// Base GitLab API URL (for example `https://gitlab.com/api/v4`).
    pub api_url: String,
    /// Optional environment variable holding a private or project access token.
    pub token_env: Option<String>,
    /// Optional environment variable holding the `X-Gitlab-Token` webhook secret.
    pub webhook_secret_env: Option<String>,
}

impl Default for GitLabConfig {
    fn default() -> Self {
        Self {
            name: "gitlab".to_string(),
            api_url: "https://gitlab.com/api/v4".to_string(),
            token_env: None,
            webhook_secret_env: None,
        }
    }
}

/// GitLab forge adapter implementing `X-Gitlab-Token` verification, event parsing,
/// metadata lookup, and group repository discovery.
#[derive(Clone)]
pub struct GitLabForge {
    config: GitLabConfig,
    http: reqwest::Client,
    token_override: Option<String>,
}

impl fmt::Debug for GitLabForge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GitLabForge")
            .field("config", &self.config)
            .field("has_token_override", &self.token_override.is_some())
            .finish()
    }
}

impl GitLabForge {
    /// Create a new [`GitLabForge`] from configuration.
    pub fn new(config: GitLabConfig) -> Self {
        Self {
            config,
            http: reqwest::Client::new(),
            token_override: None,
        }
    }

    /// Supply an explicit private or project access token instead of reading `token_env`.
    pub fn with_token(mut self, token: Option<String>) -> Self {
        self.token_override = token.filter(|s| !s.is_empty());
        self
    }

    /// Resolve the configured GitLab API token, if any.
    pub fn resolve_auth_token(&self) -> Option<String> {
        if let Some(token) = &self.token_override {
            return Some(token.clone());
        }
        self.config
            .token_env
            .as_deref()
            .and_then(|key| std::env::var(key).ok())
            .filter(|s| !s.is_empty())
    }

    /// Borrow the underlying [`GitLabConfig`].
    pub fn config(&self) -> &GitLabConfig {
        &self.config
    }

    fn extract_repo(&self, payload: &Value) -> Result<Option<RepoId>> {
        let path_with_namespace = payload
            .get("project")
            .and_then(|p| p.get("path_with_namespace"))
            .and_then(Value::as_str)
            .or_else(|| payload.get("path_with_namespace").and_then(Value::as_str));

        if let Some(full_path) = path_with_namespace
            && let Some((owner, name)) = full_path.rsplit_once('/')
        {
            return RepoId::new(&self.config.name, owner, name).map(Some);
        }

        let owner = payload
            .get("project")
            .and_then(|p| p.get("namespace"))
            .and_then(Value::as_str);
        let name = payload
            .get("project")
            .and_then(|p| p.get("name"))
            .and_then(Value::as_str);

        match (owner, name) {
            (Some(owner), Some(name)) => RepoId::new(&self.config.name, owner, name).map(Some),
            _ => Ok(None),
        }
    }
}

#[async_trait]
impl Forge for GitLabForge {
    fn name(&self) -> &str {
        &self.config.name
    }

    fn verify_webhook(
        &self,
        headers: &BTreeMap<String, String>,
        _body: &[u8],
        secret: &str,
    ) -> Result<()> {
        if secret.is_empty() {
            return Err(DepotError::Forge(
                "gitlab webhook secret is not configured".to_string(),
            ));
        }

        let token = header_value(headers, "x-gitlab-token")
            .ok_or_else(|| DepotError::Forge("missing X-Gitlab-Token header".to_string()))?;

        let provided = token.as_bytes();
        let expected = secret.as_bytes();

        if provided.len() != expected.len() || provided.ct_eq(expected).unwrap_u8() != 1 {
            return Err(DepotError::Forge(
                "gitlab webhook token mismatch".to_string(),
            ));
        }

        Ok(())
    }

    fn parse_webhook(&self, headers: &BTreeMap<String, String>, body: &[u8]) -> Result<ForgeEvent> {
        let event_header = header_value(headers, "x-gitlab-event")
            .ok_or_else(|| DepotError::Forge("missing X-Gitlab-Event header".to_string()))?;
        let delivery_id = header_value(headers, "x-gitlab-event-uuid")
            .or_else(|| header_value(headers, "x-gitlab-webhook-uuid"))
            .map(ToOwned::to_owned);

        let payload: Value = serde_json::from_slice(body)?;
        let repo = self.extract_repo(&payload)?;
        let event_name = payload
            .get("event_name")
            .or_else(|| payload.get("object_kind"))
            .and_then(Value::as_str)
            .unwrap_or(event_header);

        let kind = match (event_header, event_name) {
            ("Ping Hook", _) | (_, "ping") => ForgeEventKind::Ping,
            ("Push Hook" | "Tag Push Hook", _) | (_, "push" | "tag_push") => {
                let ref_name = payload
                    .get("ref")
                    .and_then(Value::as_str)
                    .ok_or_else(|| DepotError::Forge("gitlab push payload missing 'ref'".into()))?
                    .to_string();
                let after_sha = payload
                    .get("after")
                    .or_else(|| payload.get("checkout_sha"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| DepotError::Forge("gitlab push payload missing 'after'".into()))?
                    .to_string();
                ForgeEventKind::Push {
                    ref_name,
                    after_sha,
                }
            }
            ("System Hook", "project_create") | (_, "project_create") => {
                ForgeEventKind::RepositoryCreated
            }
            ("System Hook", "project_destroy") | (_, "project_destroy") => {
                ForgeEventKind::RepositoryDeleted
            }
            ("System Hook", "project_rename" | "project_transfer")
            | (_, "project_rename" | "project_transfer") => {
                let previous_name = payload
                    .get("old_path_with_namespace")
                    .and_then(Value::as_str)
                    .map(|p| p.rsplit_once('/').map_or(p, |(_, name)| name).to_string());
                ForgeEventKind::RepositoryRenamed { previous_name }
            }
            ("System Hook", "project_archive") | (_, "project_archive") => {
                ForgeEventKind::RepositoryArchived
            }
            ("System Hook", "project_update") | (_, "project_update") => {
                ForgeEventKind::RepositoryUpdated
            }
            ("System Hook", "group_create" | "group_rename" | "group_update")
            | (_, "group_create" | "group_rename" | "group_update") => {
                let organization = payload
                    .get("full_path")
                    .or_else(|| payload.get("path"))
                    .or_else(|| payload.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                ForgeEventKind::OrgMetadataUpdated { organization }
            }
            _ => ForgeEventKind::Other(event_name.to_string()),
        };

        Ok(ForgeEvent {
            delivery_id,
            repo,
            kind,
        })
    }

    async fn fetch_repo_metadata(&self, repo: &RepoId) -> Result<ForgeRepoMetadata> {
        let base = self.config.api_url.trim_end_matches('/');
        let encoded_path = format!("{}%2F{}", repo.owner.replace('/', "%2F"), repo.name);
        let url = format!("{base}/projects/{encoded_path}");

        let mut req = self
            .http
            .get(&url)
            .header("User-Agent", format!("agent-depot/{}", crate::VERSION));

        if let Some(token) = self.resolve_auth_token() {
            req = req.header("PRIVATE-TOKEN", token);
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
        struct GitLabProjectResponse {
            http_url_to_repo: String,
            default_branch: Option<String>,
            #[serde(default)]
            archived: bool,
            #[serde(default = "default_visibility")]
            visibility: String,
        }

        let data: GitLabProjectResponse = resp.json().await?;
        Ok(ForgeRepoMetadata {
            repo: repo.clone(),
            clone_url: data.http_url_to_repo,
            default_branch: data.default_branch.unwrap_or_else(|| "main".to_string()),
            archived: data.archived,
            private: data.visibility != "public",
        })
    }

    async fn list_org_repos(&self, org: &str) -> Result<Vec<ForgeRepoMetadata>> {
        let base = self.config.api_url.trim_end_matches('/');
        let encoded_org = org.replace('/', "%2F");
        let token = self.resolve_auth_token();
        let mut repos = Vec::new();
        let mut page = 1u32;

        loop {
            let url = format!(
                "{base}/groups/{encoded_org}/projects?include_subgroups=true&per_page=100&page={page}"
            );
            let mut req = self
                .http
                .get(&url)
                .header("User-Agent", format!("agent-depot/{}", crate::VERSION));

            if let Some(tok) = token.as_deref() {
                req = req.header("PRIVATE-TOKEN", tok);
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
            struct GitLabGroupProject {
                path_with_namespace: String,
                http_url_to_repo: String,
                default_branch: Option<String>,
                #[serde(default)]
                archived: bool,
                #[serde(default = "default_visibility")]
                visibility: String,
            }

            let batch: Vec<GitLabGroupProject> = resp.json().await?;
            let batch_len = batch.len();
            for item in batch {
                let (owner, name) = item
                    .path_with_namespace
                    .rsplit_once('/')
                    .unwrap_or((org, item.path_with_namespace.as_str()));
                let repo_id = RepoId::new(&self.config.name, owner, name)?;
                repos.push(ForgeRepoMetadata {
                    repo: repo_id,
                    clone_url: item.http_url_to_repo,
                    default_branch: item.default_branch.unwrap_or_else(|| "main".to_string()),
                    archived: item.archived,
                    private: item.visibility != "public",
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
        if let Some(token) = self.resolve_auth_token() {
            return Ok(inject_url_credentials(clone_url, "oauth2", &token));
        }
        Ok(clone_url.to_string())
    }
}

fn default_visibility() -> String {
    "private".to_string()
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
    fn verifies_gitlab_token_constant_time() {
        let forge = GitLabForge::new(GitLabConfig::default());
        let secret = "gl-secret-token";

        assert!(
            forge
                .verify_webhook(&headers(&[("X-Gitlab-Token", secret)]), b"{}", secret)
                .is_ok()
        );
        assert!(
            forge
                .verify_webhook(
                    &headers(&[("X-Gitlab-Token", "wrong-token")]),
                    b"{}",
                    secret
                )
                .is_err()
        );
        assert!(
            forge
                .verify_webhook(&BTreeMap::new(), b"{}", secret)
                .is_err()
        );
    }

    #[test]
    fn parses_gitlab_push_and_system_hooks() {
        let forge = GitLabForge::new(GitLabConfig::default());

        let push_body = br#"{
            "object_kind": "push",
            "ref": "refs/heads/main",
            "after": "abcdef0123456789abcdef0123456789abcdef01",
            "project": {"path_with_namespace": "ergondev/agent-depot"}
        }"#;
        let push = forge
            .parse_webhook(
                &headers(&[
                    ("X-Gitlab-Event", "Push Hook"),
                    ("X-Gitlab-Event-UUID", "gl-1"),
                ]),
                push_body,
            )
            .unwrap();
        assert_eq!(push.delivery_id.as_deref(), Some("gl-1"));
        assert_eq!(
            push.repo,
            Some(RepoId::new("gitlab", "ergondev", "agent-depot").unwrap())
        );
        assert_eq!(
            push.kind,
            ForgeEventKind::Push {
                ref_name: "refs/heads/main".to_string(),
                after_sha: "abcdef0123456789abcdef0123456789abcdef01".to_string(),
            }
        );

        let created = forge
            .parse_webhook(
                &headers(&[("X-Gitlab-Event", "System Hook")]),
                br#"{"event_name":"project_create","path_with_namespace":"ergondev/new-proj"}"#,
            )
            .unwrap();
        assert_eq!(created.kind, ForgeEventKind::RepositoryCreated);

        let renamed = forge
            .parse_webhook(
                &headers(&[("X-Gitlab-Event", "System Hook")]),
                br#"{
                    "event_name": "project_rename",
                    "path_with_namespace": "ergondev/new-proj",
                    "old_path_with_namespace": "ergondev/old-proj"
                }"#,
            )
            .unwrap();
        assert_eq!(
            renamed.kind,
            ForgeEventKind::RepositoryRenamed {
                previous_name: Some("old-proj".to_string()),
            }
        );

        let org = forge
            .parse_webhook(
                &headers(&[("X-Gitlab-Event", "System Hook")]),
                br#"{"event_name":"group_rename","full_path":"ergondev"}"#,
            )
            .unwrap();
        assert_eq!(
            org.kind,
            ForgeEventKind::OrgMetadataUpdated {
                organization: "ergondev".to_string(),
            }
        );
    }
}
