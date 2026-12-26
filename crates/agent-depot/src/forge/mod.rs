//! Forge integrations, webhook verification, and event normalization.

pub mod github;
pub mod gitlab;

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::domain::{MirrorStatus, RepoId};
use crate::error::Result;

pub use github::{GitHubAppConfig, GitHubForge, InstallationToken};
pub use gitlab::{GitLabConfig, GitLabForge};

/// Kind of normalized webhook event emitted by a [`Forge`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForgeEventKind {
    Push { ref_name: String, after_sha: String },
    RepositoryCreated,
    RepositoryArchived,
    RepositoryRenamed { previous_name: Option<String> },
    RepositoryUpdated,
    RepositoryDeleted,
    OrgMetadataUpdated { organization: String },
    Ping,
    Other(String),
}

impl ForgeEventKind {
    /// Short stable label for metrics and structured logs.
    pub fn metric_label(&self) -> &'static str {
        match self {
            Self::Push { .. } => "push",
            Self::RepositoryCreated => "repository_created",
            Self::RepositoryArchived => "repository_archived",
            Self::RepositoryRenamed { .. } => "repository_renamed",
            Self::RepositoryUpdated => "repository_updated",
            Self::RepositoryDeleted => "repository_deleted",
            Self::OrgMetadataUpdated { .. } => "org_metadata_updated",
            Self::Ping => "ping",
            Self::Other(_) => "other",
        }
    }

    /// Returns `true` when this event should trigger a repository reconciliation sync.
    pub fn triggers_repo_sync(&self) -> bool {
        matches!(
            self,
            Self::Push { .. }
                | Self::RepositoryCreated
                | Self::RepositoryArchived
                | Self::RepositoryRenamed { .. }
                | Self::RepositoryUpdated
        )
    }
}

/// Normalized webhook event parsed by a [`Forge`] implementation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeEvent {
    pub delivery_id: Option<String>,
    pub repo: Option<RepoId>,
    pub kind: ForgeEventKind,
}

/// Upstream repository metadata retrieved from a [`Forge`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeRepoMetadata {
    pub repo: RepoId,
    pub clone_url: String,
    pub default_branch: String,
    pub archived: bool,
    pub private: bool,
}

/// Contract for Git forge integrations (webhook verification, parsing, and sync hooks).
#[async_trait]
pub trait Forge: Send + Sync {
    /// Logical name of this forge instance.
    fn name(&self) -> &str;

    /// Verify the cryptographic signature or shared token of an incoming webhook payload.
    fn verify_webhook(
        &self,
        headers: &BTreeMap<String, String>,
        body: &[u8],
        secret: &str,
    ) -> Result<()>;

    /// Parse a verified webhook payload into a normalized [`ForgeEvent`].
    fn parse_webhook(&self, headers: &BTreeMap<String, String>, body: &[u8]) -> Result<ForgeEvent>;

    /// Fetch upstream repository metadata used to configure or refresh mirrors.
    async fn fetch_repo_metadata(&self, repo: &RepoId) -> Result<ForgeRepoMetadata>;

    /// Discover all repositories (public and private) belonging to an organization or group.
    async fn list_org_repos(&self, _org: &str) -> Result<Vec<ForgeRepoMetadata>> {
        Ok(Vec::new())
    }

    /// Return an authenticated clone/fetch URL for `clone_url`, if credentials are configured.
    ///
    /// Callers must never log the returned URL directly when it contains credentials.
    async fn authenticated_clone_url(&self, clone_url: &str) -> Result<String> {
        Ok(clone_url.to_string())
    }

    /// Hook invoked after a mirror sync completes (succeeded or failed).
    async fn on_mirror_synced(&self, _status: &MirrorStatus) -> Result<()> {
        Ok(())
    }
}

/// Inject HTTP(S) basic credentials into a clone URL without altering non-HTTP(S) URLs.
///
/// Callers must never log the returned URL verbatim.
pub fn inject_url_credentials(url: &str, username: &str, token: &str) -> String {
    if token.is_empty() {
        return url.to_string();
    }
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    if !scheme.eq_ignore_ascii_case("https") && !scheme.eq_ignore_ascii_case("http") {
        return url.to_string();
    }
    // Strip any existing userinfo before injecting the fresh credential.
    let authority_and_path = match rest.split_once('@') {
        Some((_, after_at)) if !after_at.is_empty() => {
            // Only treat '@' as userinfo if it appears before the first '/'.
            if rest
                .find('@')
                .is_some_and(|at| rest.find('/').is_none_or(|slash| at < slash))
            {
                after_at
            } else {
                rest
            }
        }
        _ => rest,
    };
    format!("{scheme}://{username}:{token}@{authority_and_path}")
}

/// Redact any embedded credentials (`scheme://user:pass@host`) from text before logging or returning errors.
pub fn redact_url_credentials(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut remaining = text;
    while let Some(scheme_pos) = remaining.find("://") {
        let prefix_end = scheme_pos + 3;
        result.push_str(&remaining[..prefix_end]);
        let after_scheme = &remaining[prefix_end..];
        let token_end = after_scheme
            .find(|c: char| c.is_whitespace() || matches!(c, '\'' | '"' | ')' | ']'))
            .unwrap_or(after_scheme.len());
        let url_tail = &after_scheme[..token_end];
        let slash_pos = url_tail.find('/').unwrap_or(url_tail.len());
        let authority = &url_tail[..slash_pos];
        if let Some(at_pos) = authority.rfind('@') {
            let host_and_path = &url_tail[at_pos + 1..];
            result.push_str("***@");
            result.push_str(host_and_path);
        } else {
            result.push_str(url_tail);
        }
        remaining = &after_scheme[token_end..];
    }
    result.push_str(remaining);
    result
}

/// Case-insensitive lookup in a header map.
pub(crate) fn header_value<'a>(
    headers: &'a BTreeMap<String, String>,
    name: &str,
) -> Option<&'a str> {
    if let Some(value) = headers.get(name) {
        return Some(value.as_str());
    }
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}
