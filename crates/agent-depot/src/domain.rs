use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::DepotError;

/// Canonical identifier for a repository hosted on a forge.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RepoId {
    /// Forge identifier (for example `github`, `gitlab`, `gitea`).
    pub forge: String,
    /// Repository owner or namespace.
    pub owner: String,
    /// Repository name without `.git` suffix.
    pub name: String,
}

impl RepoId {
    /// Construct a new [`RepoId`] after trimming `.git` suffixes.
    pub fn new(
        forge: impl Into<String>,
        owner: impl Into<String>,
        name: impl Into<String>,
    ) -> crate::Result<Self> {
        let forge = forge.into().trim().to_string();
        let owner = owner.into().trim().to_string();
        let raw_name = name.into();
        let name = raw_name
            .trim()
            .strip_suffix(".git")
            .unwrap_or(raw_name.trim())
            .to_string();

        if forge.is_empty() || owner.is_empty() || name.is_empty() {
            return Err(DepotError::InvalidRepoId(format!("{forge}/{owner}/{name}")));
        }

        Ok(Self { forge, owner, name })
    }
}

impl fmt::Display for RepoId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.forge, self.owner, self.name)
    }
}

impl FromStr for RepoId {
    type Err = DepotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut parts = s.splitn(3, '/');
        let forge = parts.next().unwrap_or_default();
        let owner = parts.next().unwrap_or_default();
        let name = parts.next().unwrap_or_default();

        if forge.is_empty() || owner.is_empty() || name.is_empty() || name.contains('/') {
            return Err(DepotError::InvalidRepoId(s.to_string()));
        }

        Self::new(forge, owner, name)
    }
}

/// Lifecycle state of a mirrored repository.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MirrorState {
    #[default]
    Pending,
    Syncing,
    Ready,
    Failed,
}

impl fmt::Display for MirrorState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pending => write!(f, "pending"),
            Self::Syncing => write!(f, "syncing"),
            Self::Ready => write!(f, "ready"),
            Self::Failed => write!(f, "failed"),
        }
    }
}

/// Current status of a repository mirror.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorStatus {
    pub repo: RepoId,
    pub org: String,
    pub repo_name: String,
    pub state: MirrorState,
    pub default_branch: Option<String>,
    pub head_sha: Option<String>,
    pub last_synced_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub size_bytes: u64,
    pub bare_path: PathBuf,
    pub base_path: PathBuf,
}

/// Metadata for a stored icon asset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IconAsset {
    pub id: String,
    pub content_type: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub updated_at: DateTime<Utc>,
}

/// Metadata for a pull-through cache entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheEntry {
    pub namespace: String,
    pub key: String,
    pub digest: String,
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    pub size_bytes: u64,
    pub created_at: DateTime<Utc>,
    pub last_accessed_at: DateTime<Utc>,
}

/// Hydration strategy for mounted parent artefact access.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtefactHydrationMode {
    /// Mount the parent directory directly without restoring blobs.
    MountedParent,
    /// Restore a snapshot manifest into the target directory before use.
    SnapshotRestore,
}

impl fmt::Display for ArtefactHydrationMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MountedParent => write!(f, "mounted_parent"),
            Self::SnapshotRestore => write!(f, "snapshot_restore"),
        }
    }
}

/// Synchronization topology mode for an `agent-depot` node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    /// Single independent node with no cluster replication.
    #[default]
    Standalone,
    /// Central authority hub that distributes mirrors and assets to leaf nodes.
    CentralHub,
    /// Leaf node that replicates from a configured central hub.
    CentralNode,
    /// Decentralized node that synchronizes directly with peers.
    PeerToPeer,
}

impl fmt::Display for SyncMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Standalone => write!(f, "standalone"),
            Self::CentralHub => write!(f, "central_hub"),
            Self::CentralNode => write!(f, "central_node"),
            Self::PeerToPeer => write!(f, "peer_to_peer"),
        }
    }
}

impl FromStr for SyncMode {
    type Err = DepotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "standalone" => Ok(Self::Standalone),
            "central_hub" | "central-hub" => Ok(Self::CentralHub),
            "central_node" | "central-node" => Ok(Self::CentralNode),
            "peer_to_peer" | "peer-to-peer" | "p2p" => Ok(Self::PeerToPeer),
            other => Err(DepotError::Config(format!(
                "invalid sync mode '{other}'; expected standalone, central_hub, central_node, or peer_to_peer"
            ))),
        }
    }
}

/// Runtime status payload returned by `GET /v1/status` and `DepotService::GetStatus`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub node_id: String,
    pub version: String,
    pub sync_mode: SyncMode,
    pub ready: bool,
    pub uptime_seconds: u64,
    pub http_addr: String,
    pub grpc_addr: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repo_id_parse_and_display() {
        let id: RepoId = "github/ergondev/agent-depot.git".parse().unwrap();
        assert_eq!(id.forge, "github");
        assert_eq!(id.owner, "ergondev");
        assert_eq!(id.name, "agent-depot");
        assert_eq!(id.to_string(), "github/ergondev/agent-depot");
    }

    #[test]
    fn repo_id_rejects_invalid() {
        assert!("github/ergondev".parse::<RepoId>().is_err());
        assert!("github//repo".parse::<RepoId>().is_err());
        assert!("github/a/b/c".parse::<RepoId>().is_err());
    }

    #[test]
    fn sync_mode_roundtrip() {
        for mode in [
            SyncMode::Standalone,
            SyncMode::CentralHub,
            SyncMode::CentralNode,
            SyncMode::PeerToPeer,
        ] {
            let parsed: SyncMode = mode.to_string().parse().unwrap();
            assert_eq!(parsed, mode);
        }
    }
}
