//! Reusable core library for `agent-depot`.
//!
//! Provides configuration loading, core domain types, forge and cache traits,
//! and typed gRPC and HTTP clients for interacting with `agent-depot` nodes.

pub mod client;
pub mod config;
pub mod domain;
pub mod error;
pub mod mirrors;
pub mod traits;

pub use client::{DepotClient, DepotGrpcClient, DepotHttpClient, ProbeResponse};
pub use config::{
    Config, ForgeConfig, ForgeKind, LogFormat, NodeConfig, ObservabilityConfig, ServerConfig,
    StorageConfig, SyncConfig,
};
pub use domain::{CacheEntry, IconAsset, MirrorState, MirrorStatus, NodeStatus, RepoId, SyncMode};
pub use error::{DepotError, Result};
pub use mirrors::{MirrorLayout, MirrorManager};
pub use traits::{CacheBackend, Forge, ForgeEvent, ForgeEventKind, ForgeRepoMetadata};

/// Crate version string.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
