use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::bundles::DEFAULT_MAX_CHAIN_LENGTH;
use crate::cache::{
    DEFAULT_CARGO_DOWNLOAD_URL, DEFAULT_CARGO_INDEX_URL, DEFAULT_NPM_REGISTRY_URL,
    DEFAULT_OCI_REGISTRY_URL,
};
use crate::domain::SyncMode;
use crate::error::{DepotError, Result};
use crate::mcp::McpConfig;
use crate::project_access::ProjectAccessPolicy;
use crate::scratch::{
    DEFAULT_SCRATCH_MARKER_FILENAME, DEFAULT_SCRATCH_MOUNT_PATH, DEFAULT_SCRATCH_QUOTA_BYTES,
    DEFAULT_SCRATCH_RECLAIM_THRESHOLD_PCT, DEFAULT_SCRATCH_SOFT_QUOTA_PCT,
    DEFAULT_SCRATCH_TTL_SECONDS, validate_marker_filename, validate_scratch_thresholds,
};
use crate::scratch_reclaim::{
    DEFAULT_SCRATCH_RECLAIM_ENABLED, DEFAULT_SCRATCH_RECLAIM_INTERVAL_SECONDS, threshold_bytes,
    validate_scratch_reclaim_path,
};
use crate::turn_commits::{DEFAULT_MAX_EPOCH_JUMP, DEFAULT_MAX_TURN_COMMIT_BODY_BYTES};

/// Top-level `agent-depot` configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Config {
    pub node: NodeConfig,
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub sync: SyncConfig,
    pub forges: Vec<ForgeConfig>,
    pub observability: ObservabilityConfig,
    pub cache: CacheConfig,
    pub object_store: ObjectStoreConfig,
    pub backup: BackupConfig,
    pub lfs: LfsConfig,
    pub artefacts: ArtefactConfig,
    pub scratch: ScratchConfig,
    pub turn_commits: TurnCommitsConfig,
    pub mcp: McpConfig,
}

/// Node identity settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NodeConfig {
    /// Unique identifier for this node within a cluster.
    pub id: String,
    /// Optional region or availability zone label.
    pub region: Option<String>,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            id: "depot-local".to_string(),
            region: None,
        }
    }
}

/// Network listener settings for HTTP and gRPC endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// Socket address for the HTTP API, health probes, and `/metrics`.
    pub http_bind: SocketAddr,
    /// Socket address for the gRPC `DepotService` listener.
    pub grpc_bind: SocketAddr,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080),
            grpc_bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9090),
        }
    }
}

/// Local filesystem storage paths.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    /// Root data directory for daemon state (for example durable reconciliation queue snapshots).
    pub data_dir: PathBuf,
    /// Directory storing bare Git repository mirrors.
    pub mirrors_dir: PathBuf,
    /// Directory storing managed Git worktrees.
    pub worktrees_dir: PathBuf,
    /// Directory storing cached icon blobs and manifests.
    pub icons_dir: PathBuf,
    /// Optional directory where canonical icons are atomically projected for host tools/UIs.
    pub icons_projection_dir: Option<PathBuf>,
    /// Optional filename template for projected icons (supports `{org}`, `{repo}`, `{key}`, `{ext}`).
    pub icons_projection_template: Option<String>,
    /// Directory storing pull-through package and OCI cache artifacts.
    pub cache_dir: PathBuf,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("/var/lib/agent-depot"),
            mirrors_dir: PathBuf::from("/var/lib/agent-depot/mirrors"),
            worktrees_dir: PathBuf::from("/var/lib/agent-depot/worktrees"),
            icons_dir: PathBuf::from("/var/lib/agent-depot/icons"),
            icons_projection_dir: None,
            icons_projection_template: None,
            cache_dir: PathBuf::from("/var/lib/agent-depot/cache"),
        }
    }
}

impl StorageConfig {
    /// Return the directory used for the durable reconciliation queue under `data_dir`.
    pub fn queue_dir(&self) -> PathBuf {
        self.data_dir.join("queue")
    }
}

/// Replication and cluster synchronization settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SyncConfig {
    /// Active topology mode for this node.
    pub mode: SyncMode,
    /// Upstream hub endpoint (required in [`SyncMode::CentralNode`]).
    #[serde(alias = "central_url")]
    pub hub_endpoint: Option<String>,
    /// Whether a [`SyncMode::CentralNode`] should push newer local icon updates back to the hub.
    pub push_to_hub: bool,
    /// Peer endpoints (used in [`SyncMode::PeerToPeer`]).
    pub peers: Vec<String>,
    /// Periodic reconciliation interval in seconds.
    pub reconcile_interval_seconds: u64,
    /// Maximum random jitter in seconds added to periodic reconciliation intervals.
    pub reconcile_jitter_seconds: u64,
    /// Enable automatic Git `bundle-uri` chain generation after mirror syncs.
    pub bundles_enabled: bool,
    /// Maximum bundle chain length before compacting into a fresh base bundle.
    pub bundle_max_chain_length: usize,
    /// Enable Git partial-clone (`--filter=blob:none`) when hydrating mirrors from a hub.
    pub partial_clone: bool,
    /// Optional explicit base URL rendered into Git `bundle-uri` manifest INI responses.
    pub bundle_uri_base_url: Option<String>,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            mode: SyncMode::Standalone,
            hub_endpoint: None,
            push_to_hub: false,
            peers: Vec::new(),
            reconcile_interval_seconds: 300,
            reconcile_jitter_seconds: 30,
            bundles_enabled: false,
            bundle_max_chain_length: DEFAULT_MAX_CHAIN_LENGTH,
            partial_clone: false,
            bundle_uri_base_url: None,
        }
    }
}

/// Supported Git forge kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ForgeKind {
    #[default]
    GitHub,
    GitLab,
    Gitea,
    Generic,
}

/// Upstream forge configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeConfig {
    /// Logical forge name referenced in [`crate::RepoId::forge`].
    pub name: String,
    /// Forge implementation kind.
    #[serde(default)]
    pub kind: ForgeKind,
    /// Base API URL for the forge.
    pub api_url: String,
    /// Environment variable name holding the API token.
    pub token_env: Option<String>,
    /// Environment variable name holding the webhook verification secret.
    pub webhook_secret_env: Option<String>,
    /// Optional GitHub App ID for RS256 JWT authentication.
    #[serde(default)]
    pub app_id: Option<u64>,
    /// Optional GitHub App installation ID for installation access token exchange.
    #[serde(default)]
    pub installation_id: Option<u64>,
    /// Optional environment variable name holding the GitHub App private key PEM.
    #[serde(default)]
    pub private_key_env: Option<String>,
    /// Organizations or groups to discover repositories from during periodic sweeps.
    #[serde(default)]
    pub orgs: Vec<String>,
}

/// Structured log output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    #[default]
    Pretty,
    Json,
}

/// Logging and metrics settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservabilityConfig {
    /// Tracing filter directive (e.g. `info`, `agent_depot=debug`).
    pub log_level: String,
    /// Log output format.
    pub log_format: LogFormat,
    /// Whether `/metrics` exposition is enabled.
    pub metrics_enabled: bool,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            log_level: "info".to_string(),
            log_format: LogFormat::Pretty,
            metrics_enabled: true,
        }
    }
}

/// Pull-through cache settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct CacheConfig {
    /// Optional global maximum cache size in bytes. `None` means unlimited.
    pub max_bytes: Option<u64>,
    /// Cargo sparse registry pull-through cache configuration.
    pub cargo: CargoCacheConfig,
    /// npm registry pull-through cache configuration.
    pub npm: NpmCacheConfig,
    /// OCI Distribution Spec v2 pull-through cache configuration.
    pub oci: OciCacheConfig,
    /// Cross-node shared build cache settings.
    pub sharing: CacheSharingConfig,
}

/// Cross-node cache sharing mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CacheSharingMode {
    /// Serve and store only on the local node disk cache (L1).
    #[default]
    LocalOnly,
    /// Check L1 locally, then pull through from configured peer endpoints (and optional hub).
    PeerPull,
    /// Check L1 locally, then read/write through the shared L2 object store.
    ObjectStoreL2,
    /// Check L1 locally, then peer pull-through, then L2 object store.
    Hybrid,
}

impl CacheSharingMode {
    /// Return the canonical snake_case string label for this mode.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LocalOnly => "local_only",
            Self::PeerPull => "peer_pull",
            Self::ObjectStoreL2 => "object_store_l2",
            Self::Hybrid => "hybrid",
        }
    }

    /// Whether this mode allows reading from peer endpoints on L1 miss.
    pub fn uses_peers(self) -> bool {
        matches!(self, Self::PeerPull | Self::Hybrid)
    }

    /// Whether this mode uses the L2 object store.
    pub fn uses_object_store(self) -> bool {
        matches!(self, Self::ObjectStoreL2 | Self::Hybrid)
    }
}

impl std::fmt::Display for CacheSharingMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for CacheSharingMode {
    type Err = DepotError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "local_only" | "local-only" | "local" => Ok(Self::LocalOnly),
            "peer_pull" | "peer-pull" | "peer" => Ok(Self::PeerPull),
            "object_store_l2" | "object-store-l2" | "object_store" | "l2" => {
                Ok(Self::ObjectStoreL2)
            }
            "hybrid" => Ok(Self::Hybrid),
            other => Err(DepotError::Config(format!(
                "invalid cache sharing mode '{other}'; expected local_only, peer_pull, object_store_l2, or hybrid"
            ))),
        }
    }
}

/// Configuration for cross-node build cache sharing and trust-domain isolation.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheSharingConfig {
    /// Active cross-node cache sharing mode.
    pub mode: CacheSharingMode,
    /// Trust domain isolating build cache entries (validated `[a-z0-9][a-z0-9._-]{0,63}`).
    pub trust_domain: String,
    /// Other `agent-depot` node base URLs to pull from on L1 miss.
    pub peer_endpoints: Vec<String>,
    /// Optional hub `agent-depot` endpoint consulted after peers.
    pub hub_endpoint: Option<String>,
    /// Key prefix used inside the shared L2 object store.
    pub object_store_prefix: String,
    /// Populate L1 locally on L2 peer or object store hits.
    pub read_through: bool,
    /// Write through to the L2 object store on PUT when L2 mode is active.
    pub write_through: bool,
    /// HTTP timeout in milliseconds for peer pull-through requests.
    pub peer_timeout_ms: u64,
    /// Allow unauthenticated PUT writes to the shared build cache (false = read-only workers).
    pub build_cache_allow_writes: bool,
    /// Bearer tokens authorised to PUT to the shared build cache (e.g. cache warmers).
    pub build_cache_write_tokens: Vec<String>,
}

impl std::fmt::Debug for CacheSharingConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheSharingConfig")
            .field("mode", &self.mode)
            .field("trust_domain", &self.trust_domain)
            .field("peer_endpoints", &self.peer_endpoints)
            .field("hub_endpoint", &self.hub_endpoint)
            .field("object_store_prefix", &self.object_store_prefix)
            .field("read_through", &self.read_through)
            .field("write_through", &self.write_through)
            .field("peer_timeout_ms", &self.peer_timeout_ms)
            .field("build_cache_allow_writes", &self.build_cache_allow_writes)
            .field(
                "build_cache_write_tokens",
                &format!("<{} redacted>", self.build_cache_write_tokens.len()),
            )
            .finish()
    }
}

impl Default for CacheSharingConfig {
    fn default() -> Self {
        Self {
            mode: CacheSharingMode::LocalOnly,
            trust_domain: "default".to_string(),
            peer_endpoints: Vec::new(),
            hub_endpoint: None,
            object_store_prefix: "cache".to_string(),
            read_through: true,
            write_through: true,
            peer_timeout_ms: 2500,
            build_cache_allow_writes: false,
            build_cache_write_tokens: Vec::new(),
        }
    }
}

/// Cargo sparse registry cache configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CargoCacheConfig {
    /// Upstream Cargo sparse index base URL.
    pub upstream_index_url: String,
    /// Upstream Cargo crate download base URL (or URL template with `{crate}` / `{version}`).
    pub upstream_download_url: String,
}

impl Default for CargoCacheConfig {
    fn default() -> Self {
        Self {
            upstream_index_url: DEFAULT_CARGO_INDEX_URL.to_string(),
            upstream_download_url: DEFAULT_CARGO_DOWNLOAD_URL.to_string(),
        }
    }
}

/// npm registry pull-through cache configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NpmCacheConfig {
    /// Upstream npm registry base URL.
    pub upstream_registry_url: String,
}

impl Default for NpmCacheConfig {
    fn default() -> Self {
        Self {
            upstream_registry_url: DEFAULT_NPM_REGISTRY_URL.to_string(),
        }
    }
}

/// OCI Distribution Spec v2 pull-through cache configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct OciCacheConfig {
    /// Default upstream OCI registry base URL.
    pub upstream_registry_url: String,
    /// Optional map from registry hostname prefix (e.g. `ghcr.io`) to upstream base URL.
    pub registry_mappings: HashMap<String, String>,
}

impl Default for OciCacheConfig {
    fn default() -> Self {
        Self {
            upstream_registry_url: DEFAULT_OCI_REGISTRY_URL.to_string(),
            registry_mappings: HashMap::new(),
        }
    }
}

/// S3-compatible object store configuration with optional local filesystem fallback.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObjectStoreConfig {
    /// Custom S3 endpoint URL (e.g. `https://s3.example.com`). When `None`, falls back to local filesystem.
    pub endpoint_url: Option<String>,
    /// AWS region used for SigV4 signing.
    pub region: String,
    /// Target bucket name.
    pub bucket: String,
    /// Optional key prefix prepended to all object keys.
    pub prefix: String,
    /// Use path-style addressing (`/{bucket}/{key}`) instead of virtual-host addressing.
    pub path_style: bool,
    /// Optional access key ID (prefer environment variable injection over config files).
    pub access_key_id: Option<String>,
    /// Optional secret access key (prefer environment variable injection over config files).
    pub secret_access_key: Option<String>,
    /// Optional environment variable name supplying the access key ID.
    pub access_key_id_env: Option<String>,
    /// Optional environment variable name supplying the secret access key.
    pub secret_access_key_env: Option<String>,
    /// Optional root directory for the local filesystem fallback store.
    pub local_dir: Option<PathBuf>,
}

impl std::fmt::Debug for ObjectStoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStoreConfig")
            .field("endpoint_url", &self.endpoint_url)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("path_style", &self.path_style)
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .field("access_key_id_env", &self.access_key_id_env)
            .field("secret_access_key_env", &self.secret_access_key_env)
            .field("local_dir", &self.local_dir)
            .finish()
    }
}

impl Default for ObjectStoreConfig {
    fn default() -> Self {
        Self {
            endpoint_url: None,
            region: "us-east-1".to_string(),
            bucket: "agent-depot".to_string(),
            prefix: String::new(),
            path_style: true,
            access_key_id: None,
            secret_access_key: None,
            access_key_id_env: None,
            secret_access_key_env: None,
            local_dir: None,
        }
    }
}

/// Scheduled and on-demand git archive backup configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BackupConfig {
    /// Enable the background scheduled backup loop.
    pub enabled: bool,
    /// Interval between scheduled backups in seconds (0 disables the background timer).
    pub interval_seconds: u64,
    /// Default git ref to snapshot when none is specified.
    pub default_ref: String,
    /// Optional maximum number of backups to retain per repository (`None` keeps all).
    pub retention_count: Option<usize>,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_seconds: 0,
            default_ref: "HEAD".to_string(),
            retention_count: None,
        }
    }
}

/// Bucket-backed Git LFS Batch API server configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LfsConfig {
    /// Enable the Git LFS endpoints.
    pub enabled: bool,
    /// Optional maximum allowed LFS object size in bytes. `None` means unlimited.
    pub max_object_bytes: Option<u64>,
}

impl Default for LfsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_object_bytes: None,
        }
    }
}

/// Bucket-backed stateful artefacts, snapshot/restore, and mounted parent access configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ArtefactConfig {
    /// Enable the stateful artefact endpoints and manager.
    pub enabled: bool,
    /// Object store key prefix for artefact objects, blobs, and snapshot manifests.
    pub prefix: String,
    /// Default host/container mount root for resolving mounted parent access paths.
    pub default_mount_root: PathBuf,
    /// Maximum allowed single artefact object size in bytes.
    pub max_object_bytes: u64,
    /// Project-scoped automatic read+edit bucket grant and cross-project isolation policy.
    pub project_access: ProjectAccessPolicy,
}

impl Default for ArtefactConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            prefix: "artefacts".to_string(),
            default_mount_root: PathBuf::from("/artefacts"),
            max_object_bytes: 512 * 1024 * 1024,
            project_access: ProjectAccessPolicy::default(),
        }
    }
}

/// Ephemeral `/scratch` mount, quota, and marker configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ScratchConfig {
    /// Default mount path for ephemeral scratch storage.
    pub mount_path: PathBuf,
    /// Marker filename written inside the ephemeral scratch directory.
    pub marker_filename: String,
    /// Default hard quota in bytes allocated to ephemeral scratch.
    pub default_quota_bytes: u64,
    /// Usage percentage at which background reclamation begins.
    pub reclaim_threshold_pct: u8,
    /// Soft quota percentage warning threshold.
    pub soft_quota_pct: u8,
    /// Default TTL in seconds for unreferenced scratch entries.
    pub default_ttl_seconds: u64,
    /// Whether the background scratch TTL & quota reclamation daemon is enabled.
    pub reclaim_enabled: bool,
    /// Interval in seconds between background scratch reclamation sweeps (`0` disables periodic sweeps).
    pub reclaim_interval_seconds: u64,
}

impl Default for ScratchConfig {
    fn default() -> Self {
        Self {
            mount_path: PathBuf::from(DEFAULT_SCRATCH_MOUNT_PATH),
            marker_filename: DEFAULT_SCRATCH_MARKER_FILENAME.to_string(),
            default_quota_bytes: DEFAULT_SCRATCH_QUOTA_BYTES,
            reclaim_threshold_pct: DEFAULT_SCRATCH_RECLAIM_THRESHOLD_PCT,
            soft_quota_pct: DEFAULT_SCRATCH_SOFT_QUOTA_PCT,
            default_ttl_seconds: DEFAULT_SCRATCH_TTL_SECONDS,
            reclaim_enabled: DEFAULT_SCRATCH_RECLAIM_ENABLED,
            reclaim_interval_seconds: DEFAULT_SCRATCH_RECLAIM_INTERVAL_SECONDS,
        }
    }
}

/// Content-addressed turn-end commit handoff and fencing configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TurnCommitsConfig {
    /// Maximum allowed single-commit epoch increment above the current head epoch
    /// (or above 0 for an initial commit). Prevents `u64::MAX` lockout poisoning.
    pub max_epoch_jump: u64,
    /// Maximum HTTP request body size in bytes for turn-commit blob uploads and commit payloads.
    pub max_body_bytes: usize,
    /// Object store key prefix for mirrored blobs, manifests, and heads.
    pub object_prefix: String,
}

impl Default for TurnCommitsConfig {
    fn default() -> Self {
        Self {
            max_epoch_jump: DEFAULT_MAX_EPOCH_JUMP,
            max_body_bytes: DEFAULT_MAX_TURN_COMMIT_BODY_BYTES,
            object_prefix: "turn-commits".to_string(),
        }
    }
}

impl Config {
    /// Parse a configuration from a TOML string.
    pub fn from_toml_str(contents: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(contents)?;
        Ok(cfg)
    }

    /// Load a configuration from a TOML file path.
    pub fn from_file(path: &Path) -> Result<Self> {
        let contents = std::fs::read_to_string(path)?;
        Self::from_toml_str(&contents)
    }

    /// Load configuration from an optional TOML file, apply `AGENT_DEPOT_*`
    /// environment overrides, and validate the resulting config.
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let mut cfg = match path {
            Some(p) => Self::from_file(p)?,
            None => Self::default(),
        };
        cfg.apply_env_overrides()?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Apply `AGENT_DEPOT_*` environment variable overrides.
    pub fn apply_env_overrides(&mut self) -> Result<()> {
        self.apply_env_with(|key| std::env::var(key).ok())
    }

    /// Apply environment overrides using a custom lookup function (useful for tests).
    pub fn apply_env_with<F>(&mut self, get_var: F) -> Result<()>
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(id) = get_var("AGENT_DEPOT_NODE_ID") {
            self.node.id = id;
        }
        if let Some(region) = get_var("AGENT_DEPOT_NODE_REGION") {
            self.node.region = if region.is_empty() {
                None
            } else {
                Some(region)
            };
        }
        if let Some(addr) = get_var("AGENT_DEPOT_HTTP_BIND") {
            self.server.http_bind = addr.parse().map_err(|e| {
                DepotError::Config(format!("invalid AGENT_DEPOT_HTTP_BIND '{addr}': {e}"))
            })?;
        }
        if let Some(addr) = get_var("AGENT_DEPOT_GRPC_BIND") {
            self.server.grpc_bind = addr.parse().map_err(|e| {
                DepotError::Config(format!("invalid AGENT_DEPOT_GRPC_BIND '{addr}': {e}"))
            })?;
        }
        if let Some(dir) = get_var("AGENT_DEPOT_DATA_DIR") {
            self.storage.data_dir = PathBuf::from(dir);
        }
        if let Some(dir) = get_var("AGENT_DEPOT_MIRRORS_DIR") {
            self.storage.mirrors_dir = PathBuf::from(dir);
        }
        if let Some(dir) = get_var("AGENT_DEPOT_WORKTREES_DIR") {
            self.storage.worktrees_dir = PathBuf::from(dir);
        }
        if let Some(dir) = get_var("AGENT_DEPOT_ICONS_DIR") {
            self.storage.icons_dir = PathBuf::from(dir);
        }
        if let Some(dir) = get_var("AGENT_DEPOT_ICONS_PROJECTION_DIR") {
            self.storage.icons_projection_dir = if dir.is_empty() {
                None
            } else {
                Some(PathBuf::from(dir))
            };
        }
        if let Some(template) = get_var("AGENT_DEPOT_ICONS_PROJECTION_TEMPLATE") {
            self.storage.icons_projection_template = if template.is_empty() {
                None
            } else {
                Some(template)
            };
        }
        if let Some(dir) = get_var("AGENT_DEPOT_CACHE_DIR") {
            self.storage.cache_dir = PathBuf::from(dir);
        }
        if let Some(mode) = get_var("AGENT_DEPOT_SYNC_MODE") {
            self.sync.mode = mode.parse()?;
        }
        if let Some(hub) = get_var("AGENT_DEPOT_HUB_ENDPOINT") {
            self.sync.hub_endpoint = if hub.is_empty() { None } else { Some(hub) };
        }
        if let Some(push) = get_var("AGENT_DEPOT_SYNC_PUSH_TO_HUB") {
            self.sync.push_to_hub = push.parse::<bool>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_SYNC_PUSH_TO_HUB '{push}': {e}"
                ))
            })?;
        }
        if let Some(peers) = get_var("AGENT_DEPOT_PEERS") {
            self.sync.peers = peers
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .collect();
        }
        if let Some(enabled) = get_var("AGENT_DEPOT_BUNDLES_ENABLED") {
            self.sync.bundles_enabled = enabled.parse::<bool>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_BUNDLES_ENABLED '{enabled}': {e}"
                ))
            })?;
        }
        if let Some(partial) = get_var("AGENT_DEPOT_PARTIAL_CLONE") {
            self.sync.partial_clone = partial.parse::<bool>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_PARTIAL_CLONE '{partial}': {e}"
                ))
            })?;
        }
        if let Some(max_chain) = get_var("AGENT_DEPOT_BUNDLE_MAX_CHAIN") {
            let parsed = max_chain.parse::<usize>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_BUNDLE_MAX_CHAIN '{max_chain}': {e}"
                ))
            })?;
            if parsed == 0 {
                return Err(DepotError::Config(
                    "AGENT_DEPOT_BUNDLE_MAX_CHAIN must be >= 1".to_string(),
                ));
            }
            self.sync.bundle_max_chain_length = parsed;
        }
        if let Some(base_url) = get_var("AGENT_DEPOT_BUNDLE_URI_BASE_URL") {
            self.sync.bundle_uri_base_url = if base_url.trim().is_empty() {
                None
            } else {
                Some(base_url.trim().trim_end_matches('/').to_string())
            };
        }
        if let Some(level) = get_var("AGENT_DEPOT_LOG_LEVEL") {
            self.observability.log_level = level;
        }
        if let Some(format) = get_var("AGENT_DEPOT_LOG_FORMAT") {
            self.observability.log_format = match format.trim().to_ascii_lowercase().as_str() {
                "pretty" => LogFormat::Pretty,
                "json" => LogFormat::Json,
                other => {
                    return Err(DepotError::Config(format!(
                        "invalid AGENT_DEPOT_LOG_FORMAT '{other}'; expected pretty or json"
                    )));
                }
            };
        }
        if let Some(enabled) = get_var("AGENT_DEPOT_METRICS_ENABLED") {
            self.observability.metrics_enabled = enabled.parse::<bool>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_METRICS_ENABLED '{enabled}': {e}"
                ))
            })?;
        }
        if let Some(url) = get_var("AGENT_DEPOT_CARGO_INDEX_URL") {
            self.cache.cargo.upstream_index_url = url;
        }
        if let Some(url) = get_var("AGENT_DEPOT_CARGO_DOWNLOAD_URL") {
            self.cache.cargo.upstream_download_url = url;
        }
        if let Some(url) = get_var("AGENT_DEPOT_NPM_REGISTRY_URL") {
            self.cache.npm.upstream_registry_url = url;
        }
        if let Some(url) = get_var("AGENT_DEPOT_OCI_REGISTRY_URL") {
            self.cache.oci.upstream_registry_url = url;
        }
        if let Some(max_bytes) = get_var("AGENT_DEPOT_CACHE_MAX_BYTES") {
            self.cache.max_bytes = if max_bytes.trim().is_empty() {
                None
            } else {
                Some(max_bytes.parse::<u64>().map_err(|e| {
                    DepotError::Config(format!(
                        "invalid AGENT_DEPOT_CACHE_MAX_BYTES '{max_bytes}': {e}"
                    ))
                })?)
            };
        }
        if let Some(mode) = get_var("AGENT_DEPOT_CACHE_SHARING_MODE")
            && !mode.trim().is_empty()
        {
            self.cache.sharing.mode = mode.parse()?;
        }
        if let Some(domain) = get_var("AGENT_DEPOT_CACHE_TRUST_DOMAIN")
            && !domain.trim().is_empty()
        {
            self.cache.sharing.trust_domain = domain.trim().to_string();
        }
        if let Some(peers) = get_var("AGENT_DEPOT_CACHE_PEER_ENDPOINTS") {
            self.cache.sharing.peer_endpoints = peers
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.trim_end_matches('/').to_string())
                .collect();
        }
        if let Some(allow_writes) = get_var("AGENT_DEPOT_CACHE_BUILD_ALLOW_WRITES") {
            self.cache.sharing.build_cache_allow_writes =
                allow_writes.parse::<bool>().map_err(|e| {
                    DepotError::Config(format!(
                        "invalid AGENT_DEPOT_CACHE_BUILD_ALLOW_WRITES '{allow_writes}': {e}"
                    ))
                })?;
        }
        if let Some(tokens) = get_var("AGENT_DEPOT_BUILD_CACHE_WRITE_TOKENS") {
            self.cache.sharing.build_cache_write_tokens = tokens
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .collect();
        }
        if let Some(endpoint) = get_var("AGENT_DEPOT_S3_ENDPOINT_URL") {
            self.object_store.endpoint_url = if endpoint.trim().is_empty() {
                None
            } else {
                Some(endpoint)
            };
        }
        if let Some(region) = get_var("AGENT_DEPOT_S3_REGION")
            && !region.trim().is_empty()
        {
            self.object_store.region = region;
        }
        if let Some(bucket) = get_var("AGENT_DEPOT_S3_BUCKET")
            && !bucket.trim().is_empty()
        {
            self.object_store.bucket = bucket;
        }
        if let Some(prefix) = get_var("AGENT_DEPOT_S3_PREFIX") {
            self.object_store.prefix = prefix;
        }
        if let Some(path_style) = get_var("AGENT_DEPOT_S3_PATH_STYLE") {
            self.object_store.path_style = path_style.parse::<bool>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_S3_PATH_STYLE '{path_style}': {e}"
                ))
            })?;
        }
        if let Some(key_id) = get_var("AGENT_DEPOT_S3_ACCESS_KEY_ID") {
            self.object_store.access_key_id = if key_id.is_empty() {
                None
            } else {
                Some(key_id)
            };
        }
        if let Some(secret) = get_var("AGENT_DEPOT_S3_SECRET_ACCESS_KEY") {
            self.object_store.secret_access_key = if secret.is_empty() {
                None
            } else {
                Some(secret)
            };
        }
        if let Some(dir) = get_var("AGENT_DEPOT_OBJECT_STORE_LOCAL_DIR") {
            self.object_store.local_dir = if dir.trim().is_empty() {
                None
            } else {
                Some(PathBuf::from(dir))
            };
        }
        if let Some(enabled) = get_var("AGENT_DEPOT_BACKUP_ENABLED") {
            self.backup.enabled = enabled.parse::<bool>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_BACKUP_ENABLED '{enabled}': {e}"
                ))
            })?;
        }
        if let Some(interval) = get_var("AGENT_DEPOT_BACKUP_INTERVAL_SECONDS") {
            self.backup.interval_seconds = interval.parse::<u64>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_BACKUP_INTERVAL_SECONDS '{interval}': {e}"
                ))
            })?;
        }
        if let Some(default_ref) = get_var("AGENT_DEPOT_BACKUP_DEFAULT_REF")
            && !default_ref.trim().is_empty()
        {
            self.backup.default_ref = default_ref;
        }
        if let Some(retention) = get_var("AGENT_DEPOT_BACKUP_RETENTION_COUNT") {
            self.backup.retention_count = if retention.trim().is_empty() {
                None
            } else {
                Some(retention.parse::<usize>().map_err(|e| {
                    DepotError::Config(format!(
                        "invalid AGENT_DEPOT_BACKUP_RETENTION_COUNT '{retention}': {e}"
                    ))
                })?)
            };
        }
        if let Some(enabled) = get_var("AGENT_DEPOT_MCP_ENABLED") {
            self.mcp.enabled = enabled.parse::<bool>().map_err(|e| {
                DepotError::Config(format!("invalid AGENT_DEPOT_MCP_ENABLED '{enabled}': {e}"))
            })?;
        }
        if let Some(acl_enabled) = get_var("AGENT_DEPOT_MCP_ACL_ENABLED") {
            self.mcp.acl_enabled = acl_enabled.parse::<bool>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_MCP_ACL_ENABLED '{acl_enabled}': {e}"
                ))
            })?;
        }
        if let Some(enabled) = get_var("AGENT_DEPOT_LFS_ENABLED") {
            self.lfs.enabled = enabled.parse::<bool>().map_err(|e| {
                DepotError::Config(format!("invalid AGENT_DEPOT_LFS_ENABLED '{enabled}': {e}"))
            })?;
        }
        if let Some(max_bytes) = get_var("AGENT_DEPOT_LFS_MAX_OBJECT_BYTES") {
            self.lfs.max_object_bytes = if max_bytes.trim().is_empty() {
                None
            } else {
                Some(max_bytes.parse::<u64>().map_err(|e| {
                    DepotError::Config(format!(
                        "invalid AGENT_DEPOT_LFS_MAX_OBJECT_BYTES '{max_bytes}': {e}"
                    ))
                })?)
            };
        }
        if let Some(enabled) = get_var("AGENT_DEPOT_ARTEFACTS_ENABLED") {
            self.artefacts.enabled = enabled.parse::<bool>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_ARTEFACTS_ENABLED '{enabled}': {e}"
                ))
            })?;
        }
        if let Some(prefix) = get_var("AGENT_DEPOT_ARTEFACTS_PREFIX")
            && !prefix.trim().is_empty()
        {
            self.artefacts.prefix = prefix.trim().trim_matches('/').to_string();
        }
        if let Some(mount_root) = get_var("AGENT_DEPOT_ARTEFACTS_MOUNT_ROOT")
            && !mount_root.trim().is_empty()
        {
            self.artefacts.default_mount_root = PathBuf::from(mount_root.trim());
        }
        if let Some(max_bytes) = get_var("AGENT_DEPOT_ARTEFACTS_MAX_OBJECT_BYTES")
            && !max_bytes.trim().is_empty()
        {
            self.artefacts.max_object_bytes = max_bytes.parse::<u64>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_ARTEFACTS_MAX_OBJECT_BYTES '{max_bytes}': {e}"
                ))
            })?;
        }
        if let Some(dir) = get_var("ERGON_SCRATCH_DIR")
            .or_else(|| get_var("AGENT_SCRATCH_DIR"))
            .filter(|s| !s.trim().is_empty())
        {
            self.scratch.mount_path = PathBuf::from(dir.trim());
        }
        if let Some(marker) = get_var("ERGON_SCRATCH_MARKER_FILENAME")
            .or_else(|| get_var("AGENT_SCRATCH_MARKER_FILENAME"))
            .filter(|s| !s.trim().is_empty())
        {
            self.scratch.marker_filename = marker.trim().to_string();
        }
        if let Some(quota) = get_var("ERGON_SCRATCH_QUOTA_BYTES")
            .or_else(|| get_var("AGENT_SCRATCH_QUOTA_BYTES"))
            .filter(|s| !s.trim().is_empty())
        {
            self.scratch.default_quota_bytes = quota.trim().parse::<u64>().map_err(|e| {
                DepotError::Config(format!("invalid ERGON_SCRATCH_QUOTA_BYTES '{quota}': {e}"))
            })?;
        }
        if let Some(reclaim) = get_var("ERGON_SCRATCH_RECLAIM_THRESHOLD_PCT")
            .or_else(|| get_var("AGENT_SCRATCH_RECLAIM_THRESHOLD_PCT"))
            .filter(|s| !s.trim().is_empty())
        {
            self.scratch.reclaim_threshold_pct = reclaim.trim().parse::<u8>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid ERGON_SCRATCH_RECLAIM_THRESHOLD_PCT '{reclaim}': {e}"
                ))
            })?;
        }
        if let Some(soft) = get_var("ERGON_SCRATCH_SOFT_QUOTA_PCT")
            .or_else(|| get_var("AGENT_SCRATCH_SOFT_QUOTA_PCT"))
            .filter(|s| !s.trim().is_empty())
        {
            self.scratch.soft_quota_pct = soft.trim().parse::<u8>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid ERGON_SCRATCH_SOFT_QUOTA_PCT '{soft}': {e}"
                ))
            })?;
        }
        if let Some(ttl) = get_var("ERGON_SCRATCH_TTL_SECONDS")
            .or_else(|| get_var("AGENT_SCRATCH_TTL_SECONDS"))
            .filter(|s| !s.trim().is_empty())
        {
            self.scratch.default_ttl_seconds = ttl.trim().parse::<u64>().map_err(|e| {
                DepotError::Config(format!("invalid ERGON_SCRATCH_TTL_SECONDS '{ttl}': {e}"))
            })?;
        }
        if let Some(enabled) = get_var("ERGON_SCRATCH_RECLAIM_ENABLED")
            .or_else(|| get_var("AGENT_SCRATCH_RECLAIM_ENABLED"))
            .filter(|s| !s.trim().is_empty())
        {
            self.scratch.reclaim_enabled = match enabled.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => true,
                "0" | "false" | "no" | "off" => false,
                other => {
                    return Err(DepotError::Config(format!(
                        "invalid ERGON_SCRATCH_RECLAIM_ENABLED '{other}'; expected bool"
                    )));
                }
            };
        }
        if let Some(interval) = get_var("ERGON_SCRATCH_RECLAIM_INTERVAL_SECONDS")
            .or_else(|| get_var("AGENT_SCRATCH_RECLAIM_INTERVAL_SECONDS"))
            .filter(|s| !s.trim().is_empty())
        {
            self.scratch.reclaim_interval_seconds =
                interval.trim().parse::<u64>().map_err(|e| {
                    DepotError::Config(format!(
                        "invalid ERGON_SCRATCH_RECLAIM_INTERVAL_SECONDS '{interval}': {e}"
                    ))
                })?;
        }
        if let Some(jump) =
            get_var("AGENT_DEPOT_TURN_COMMITS_MAX_EPOCH_JUMP").filter(|s| !s.trim().is_empty())
        {
            self.turn_commits.max_epoch_jump = jump.trim().parse::<u64>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_TURN_COMMITS_MAX_EPOCH_JUMP '{jump}': {e}"
                ))
            })?;
        }
        if let Some(limit) =
            get_var("AGENT_DEPOT_TURN_COMMITS_MAX_BODY_BYTES").filter(|s| !s.trim().is_empty())
        {
            self.turn_commits.max_body_bytes = limit.trim().parse::<usize>().map_err(|e| {
                DepotError::Config(format!(
                    "invalid AGENT_DEPOT_TURN_COMMITS_MAX_BODY_BYTES '{limit}': {e}"
                ))
            })?;
        }
        if let Some(prefix) =
            get_var("AGENT_DEPOT_TURN_COMMITS_OBJECT_PREFIX").filter(|s| !s.trim().is_empty())
        {
            self.turn_commits.object_prefix = prefix.trim().trim_matches('/').to_string();
        }
        Ok(())
    }

    /// Validate configuration invariants.
    pub fn validate(&self) -> Result<()> {
        if self.node.id.trim().is_empty() {
            return Err(DepotError::Config("node.id must not be empty".to_string()));
        }
        if self.sync.mode == SyncMode::CentralNode && self.sync.hub_endpoint.is_none() {
            return Err(DepotError::Config(
                "sync.hub_endpoint is required when sync.mode is central_node".to_string(),
            ));
        }
        if self.sync.bundle_max_chain_length == 0 {
            return Err(DepotError::Config(
                "sync.bundle_max_chain_length must be >= 1".to_string(),
            ));
        }
        if self.artefacts.max_object_bytes == 0 {
            return Err(DepotError::Config(
                "artefacts.max_object_bytes must be >= 1".to_string(),
            ));
        }
        if self.turn_commits.max_epoch_jump == 0 {
            return Err(DepotError::Config(
                "turn_commits.max_epoch_jump must be >= 1".to_string(),
            ));
        }
        if self.turn_commits.max_body_bytes == 0 {
            return Err(DepotError::Config(
                "turn_commits.max_body_bytes must be >= 1".to_string(),
            ));
        }
        crate::cache::sharing::validate_trust_domain(&self.cache.sharing.trust_domain)
            .map_err(|e| DepotError::Config(format!("invalid cache.sharing.trust_domain: {e}")))?;
        validate_scratch_thresholds(
            self.scratch.reclaim_threshold_pct,
            self.scratch.soft_quota_pct,
        )
        .map_err(|e| DepotError::Config(e.to_string()))?;
        validate_marker_filename(&self.scratch.marker_filename)
            .map_err(|e| DepotError::Config(e.to_string()))?;
        if self.scratch.reclaim_enabled {
            validate_scratch_reclaim_path(
                &self.scratch.mount_path,
                &[
                    &self.storage.data_dir,
                    &self.storage.mirrors_dir,
                    &self.storage.worktrees_dir,
                    &self.storage.icons_dir,
                    &self.storage.cache_dir,
                ],
            )?;
            if self.scratch.default_quota_bytes > 0
                && threshold_bytes(
                    self.scratch.default_quota_bytes,
                    self.scratch.reclaim_threshold_pct,
                ) == 0
            {
                return Err(DepotError::Config(
                    "scratch reclaim threshold resolves to 0 bytes; increase default_quota_bytes or reclaim_threshold_pct"
                        .to_string(),
                ));
            }
        }
        for forge in &self.forges {
            if forge.name.trim().is_empty() {
                return Err(DepotError::Config(
                    "forge.name must not be empty".to_string(),
                ));
            }
            if forge.api_url.trim().is_empty() {
                return Err(DepotError::Config(format!(
                    "forge '{}' api_url must not be empty",
                    forge.name
                )));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn default_config_is_valid() {
        let cfg = Config::default();
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.sync.mode, SyncMode::Standalone);
    }

    #[test]
    fn parses_toml_and_applies_env_overrides() {
        let toml_src = r#"
            [node]
            id = "node-alpha"
            region = "eu-central"

            [server]
            http_bind = "0.0.0.0:8081"
            grpc_bind = "0.0.0.0:9091"

            [storage]
            mirrors_dir = "/srv/depot/mirrors"
            worktrees_dir = "/srv/depot/worktrees"
            icons_dir = "/srv/depot/icons"
            cache_dir = "/srv/depot/cache"

            [sync]
            mode = "central_hub"

            [[forges]]
            name = "github"
            kind = "git_hub"
            api_url = "https://api.github.com"
            token_env = "GITHUB_TOKEN"
        "#;

        let mut cfg = Config::from_toml_str(toml_src).unwrap();
        assert_eq!(cfg.node.id, "node-alpha");
        assert_eq!(cfg.sync.mode, SyncMode::CentralHub);
        assert_eq!(cfg.forges.len(), 1);

        let overrides = HashMap::from([
            ("AGENT_DEPOT_NODE_ID", "node-override"),
            ("AGENT_DEPOT_SYNC_MODE", "peer_to_peer"),
            (
                "AGENT_DEPOT_PEERS",
                "http://peer-a:9090, http://peer-b:9090",
            ),
            ("AGENT_DEPOT_LOG_FORMAT", "json"),
        ]);

        cfg.apply_env_with(|k| overrides.get(k).map(|v| (*v).to_string()))
            .unwrap();
        cfg.validate().unwrap();

        assert_eq!(cfg.node.id, "node-override");
        assert_eq!(cfg.sync.mode, SyncMode::PeerToPeer);
        assert_eq!(
            cfg.sync.peers,
            vec!["http://peer-a:9090", "http://peer-b:9090"]
        );
        assert_eq!(cfg.observability.log_format, LogFormat::Json);
    }

    #[test]
    fn central_node_requires_hub_endpoint() {
        let mut cfg = Config::default();
        cfg.sync.mode = SyncMode::CentralNode;
        assert!(cfg.validate().is_err());

        cfg.sync.hub_endpoint = Some("http://hub.example.org:9090".to_string());
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn helm_rendered_phase2_3_config_deserializes_and_validates() {
        let toml_src = r#"
            [node]
            id = "agent-depot"
            region = "eu-central"

            [server]
            http_bind = "0.0.0.0:8080"
            grpc_bind = "0.0.0.0:9090"

            [storage]
            data_dir = "/var/lib/agent-depot"
            mirrors_dir = "/var/lib/agent-depot/mirrors"
            worktrees_dir = "/var/lib/agent-depot/worktrees"
            icons_dir = "/var/lib/agent-depot/icons"
            cache_dir = "/var/lib/agent-depot/cache"

            [sync]
            mode = "central_node"
            hub_endpoint = "http://hub.example.org:9090"
            push_to_hub = true
            peers = ["http://peer-a.example.org:9090"]
            reconcile_interval_seconds = 300
            reconcile_jitter_seconds = 30
            bundles_enabled = true
            bundle_max_chain_length = 7
            partial_clone = true
            bundle_uri_base_url = "https://depot.example.org/bundles"

            [observability]
            log_level = "info"
            log_format = "json"
            metrics_enabled = true

            [cache]
            max_bytes = 21474836480

            [cache.cargo]
            upstream_index_url = "https://index.crates.io/"
            upstream_download_url = "https://static.crates.io/crates/{crate}/{crate}-{version}.crate"

            [cache.npm]
            upstream_registry_url = "https://registry.npmjs.org"

            [cache.oci]
            upstream_registry_url = "https://registry-1.docker.io"

            [cache.oci.registry_mappings]
            "ghcr.io" = "https://ghcr.io"

            [cache.sharing]
            mode = "hybrid"
            trust_domain = "prod-eu"
            peer_endpoints = ["http://peer-a.example.org:8080"]
            hub_endpoint = "http://hub.example.org:8080"
            object_store_prefix = "shared-cache"
            read_through = true
            write_through = true
            peer_timeout_ms = 3000
            build_cache_allow_writes = false

            [object_store]
            endpoint_url = "https://s3.example.org"
            region = "us-east-1"
            bucket = "agent-depot"
            prefix = "depot/"
            path_style = true

            [backup]
            enabled = true
            interval_seconds = 3600
            default_ref = "main"
            retention_count = 14

            [lfs]
            enabled = true
            max_object_bytes = 1073741824

            [artefacts]
            enabled = true
            prefix = "artefacts"
            default_mount_root = "/artefacts"
            max_object_bytes = 536870912

            [[artefacts.project_access.overrides]]
            namespace = "projects/alpha"
            owner_project_id = "alpha"
            scope = "project_owned"
            sensitivity = "high_risk"
            require_approval = true

            [artefacts.project_access.overrides.labels]
            tier = "critical"

            [scratch]
            mount_path = "/scratch"
            marker_filename = ".EPHEMERAL_SCRATCH"
            default_quota_bytes = 10737418240
            reclaim_threshold_pct = 75
            soft_quota_pct = 80
            default_ttl_seconds = 86400

            [mcp]
            enabled = true
            acl_enabled = true

            [mcp.unauthenticated_policy]
            principal = "anonymous"
            role = "read_only"
            allowed_tools = ["depot_list_mirrors"]
            allowed_repos = ["example-org/*"]
        "#;

        let cfg = Config::from_toml_str(toml_src).expect("rendered config.toml must parse");
        cfg.validate().expect("rendered config.toml must validate");

        // Verify round-trip field fidelity for Phase 2/3 sections.
        assert!(cfg.sync.bundles_enabled);
        assert_eq!(cfg.sync.bundle_max_chain_length, 7);
        assert!(cfg.sync.partial_clone);
        assert_eq!(
            cfg.sync.bundle_uri_base_url.as_deref(),
            Some("https://depot.example.org/bundles")
        );

        assert_eq!(cfg.cache.max_bytes, Some(21_474_836_480));
        assert_eq!(cfg.cache.sharing.mode, CacheSharingMode::Hybrid);
        assert_eq!(cfg.cache.sharing.trust_domain, "prod-eu");
        assert_eq!(
            cfg.cache.sharing.peer_endpoints,
            vec!["http://peer-a.example.org:8080"]
        );
        assert_eq!(
            cfg.cache.sharing.hub_endpoint.as_deref(),
            Some("http://hub.example.org:8080")
        );
        assert_eq!(cfg.cache.sharing.object_store_prefix, "shared-cache");
        assert!(cfg.cache.sharing.read_through);
        assert!(cfg.cache.sharing.write_through);
        assert_eq!(cfg.cache.sharing.peer_timeout_ms, 3000);
        assert!(!cfg.cache.sharing.build_cache_allow_writes);

        assert_eq!(cfg.backup.retention_count, Some(14));
        assert_eq!(cfg.lfs.max_object_bytes, Some(1_073_741_824));

        assert!(cfg.artefacts.enabled);
        assert_eq!(cfg.artefacts.prefix, "artefacts");
        assert_eq!(
            cfg.artefacts.default_mount_root,
            PathBuf::from("/artefacts")
        );
        assert_eq!(cfg.artefacts.max_object_bytes, 536_870_912);
        assert_eq!(cfg.artefacts.project_access.overrides.len(), 1);
        let ov = &cfg.artefacts.project_access.overrides[0];
        assert_eq!(ov.namespace, "projects/alpha");
        assert_eq!(ov.owner_project_id.as_deref(), Some("alpha"));
        assert!(ov.require_approval);
        assert_eq!(ov.labels.get("tier").map(String::as_str), Some("critical"));

        assert_eq!(cfg.scratch.mount_path, PathBuf::from("/scratch"));
        assert_eq!(cfg.scratch.marker_filename, ".EPHEMERAL_SCRATCH");
        assert_eq!(cfg.scratch.default_quota_bytes, 10_737_418_240);
        assert_eq!(cfg.scratch.reclaim_threshold_pct, 75);
        assert_eq!(cfg.scratch.soft_quota_pct, 80);
        assert_eq!(cfg.scratch.default_ttl_seconds, 86_400);

        assert!(cfg.mcp.enabled);
        assert!(cfg.mcp.acl_enabled);
        assert_eq!(
            cfg.mcp.unauthenticated_policy.allowed_tools,
            vec!["depot_list_mirrors"]
        );
        assert_eq!(
            cfg.mcp.unauthenticated_policy.allowed_repos,
            vec!["example-org/*"]
        );
    }
}
