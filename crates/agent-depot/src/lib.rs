//! Reusable core library for `agent-depot`.
//!
//! Provides configuration loading, core domain types, forge and cache traits,
//! and typed gRPC and HTTP clients for interacting with `agent-depot` nodes.

pub mod cache;
pub mod client;
pub mod config;
pub mod domain;
pub mod error;
pub mod forge;
pub mod icons;
pub mod mirrors;
pub mod traits;

pub use cache::{
    CACHE_BACKEND_CARGO, CacheFetchResponse, CacheOutcome, CacheStats, CargoSparseCache,
    DEFAULT_CARGO_DOWNLOAD_URL, DEFAULT_CARGO_INDEX_URL, DiskCacheStore, EvictionReport,
};
pub use client::{DepotClient, DepotGrpcClient, DepotHttpClient, ProbeResponse};
pub use config::{
    CacheConfig, CargoCacheConfig, Config, ForgeConfig, ForgeKind, LogFormat, NodeConfig,
    ObservabilityConfig, ServerConfig, StorageConfig, SyncConfig,
};
pub use domain::{CacheEntry, IconAsset, MirrorState, MirrorStatus, NodeStatus, RepoId, SyncMode};
pub use error::{DepotError, Result};
pub use forge::{
    Forge, ForgeEvent, ForgeEventKind, ForgeRepoMetadata, GitHubAppConfig, GitHubForge,
    GitLabConfig, GitLabForge, InstallationToken, inject_url_credentials, redact_url_credentials,
};
pub use icons::{
    CANONICAL_FAVICON_FILENAMES, IconKey, IconManifest, IconMediaType, IconStore, ProjectionConfig,
    compute_sha256,
};
pub use mirrors::{MirrorLayout, MirrorManager};
pub use traits::CacheBackend;

/// Crate version string.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
