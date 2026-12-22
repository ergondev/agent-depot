//! Forge integrations, webhook verification, and event normalization.

pub mod github;
pub mod gitlab;

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::domain::{MirrorStatus, RepoId};
use crate::error::Result;

pub use github::{GitHubAppConfig, GitHubForge};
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

    /// Hook invoked after a mirror sync completes (succeeded or failed).
    async fn on_mirror_synced(&self, _status: &MirrorStatus) -> Result<()> {
        Ok(())
    }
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
