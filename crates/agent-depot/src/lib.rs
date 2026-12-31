//! Reusable core library for `agent-depot`.
//!
//! Provides configuration loading, core domain types, forge and cache traits,
//! and typed gRPC and HTTP clients for interacting with `agent-depot` nodes.

pub mod artefacts;
pub mod backup;
pub mod bundles;
pub mod cache;
pub mod catalogue_classes;
pub mod client;
pub mod config;
pub mod domain;
pub mod error;
pub mod external_mounts;
pub mod forge;
pub mod icons;
pub mod lfs;
pub mod mcp;
pub mod mirrors;
pub mod project_access;
pub mod s3;
pub mod scratch;
pub mod scratch_reclaim;
pub mod traits;
pub mod turn_commits;
pub mod worktrees;

pub use artefacts::{
    ARTEFACT_SNAPSHOT_SCHEMA_VERSION, ArtefactManager, ArtefactMountPlan, ArtefactObjectMeta,
    ArtefactSnapshotManifest, CreateSnapshotRequest, ResolveArtefactMountRequest,
    RestoreSnapshotReport, SnapshotEntry, validate_namespace, validate_relative_path,
    validate_segment,
};
pub use backup::{BackupManager, BackupManifest};
pub use bundles::{
    BUNDLE_HEURISTIC_CREATION_TOKEN, BUNDLE_MANIFEST_VERSION, BundleEntry, BundleKind,
    BundleManager, BundleManifest, DEFAULT_MAX_CHAIN_LENGTH,
};
pub use cache::{
    BearerChallenge, CACHE_BACKEND_BUILD, CACHE_BACKEND_CARGO, CACHE_BACKEND_NPM,
    CACHE_BACKEND_OCI, CacheFetchResponse, CacheFetchResult, CacheOutcome, CacheStats, CacheTier,
    CargoSparseCache, DEFAULT_CARGO_DOWNLOAD_URL, DEFAULT_CARGO_INDEX_URL,
    DEFAULT_NPM_REGISTRY_URL, DEFAULT_OCI_REGISTRY_URL, DOCKER_CONTENT_DIGEST_HEADER,
    DOCKER_DISTRIBUTION_API_VERSION_HEADER, DiskCacheStore, EvictionReport, NpmCache, OciCache,
    OciFetchResponse, SharedBuildCache, SharedBuildCacheStats, extract_bearer_token, is_sha256_hex,
    matches_write_token, normalize_package_name, parse_bearer_challenge, parse_sha256_digest,
    rewrite_packument_tarballs, validate_build_digest, validate_build_tool, validate_trust_domain,
};
pub use catalogue_classes::{
    CrossNodeTransferManifest, FileClassDurability, FileClassSpec, FileClassTier,
    FileClassWriterModel, REDACTED_EXPORT_SCHEMA_VERSION, RedactedExportManifest,
    STORAGE_INVENTORY_SCHEMA_VERSION, StorageInventoryEntry, StorageInventorySnapshot,
    TRANSFER_MANIFEST_SCHEMA_VERSION, TransferConflictPolicy, canonical_file_classes,
    find_file_class, validate_inventory_snapshot, validate_transfer_manifest,
};
pub use client::{
    DepotClient, DepotGrpcClient, DepotHttpClient, DepotNodeClient, EmbeddedDepotClient,
    MirrorSyncParams, MirrorSyncResult, ProbeResponse,
};
pub use config::{
    ArtefactConfig, BackupConfig, CacheConfig, CacheSharingConfig, CacheSharingMode,
    CargoCacheConfig, Config, ForgeConfig, ForgeKind, LfsConfig, LogFormat, NodeConfig,
    NpmCacheConfig, ObjectStoreConfig, ObservabilityConfig, OciCacheConfig, ScratchConfig,
    ServerConfig, StorageConfig, SyncConfig, TurnCommitsConfig,
};
pub use domain::{
    ArtefactHydrationMode, CacheEntry, IconAsset, MirrorState, MirrorStatus, NodeStatus, RepoId,
    SyncMode,
};
pub use error::{DepotError, Result};
pub use external_mounts::{
    EXTERNAL_MOUNT_ROOT, EXTERNAL_MOUNTS_SCHEMA_VERSION, EXTERNAL_PROTECTED_MOUNTS,
    ExternalMountAccessMode, ExternalMountDriver, ExternalMountPlan, ExternalMountRegistry,
    ExternalMountSpec, FileDeckClient, MAX_MOUNT_ID_LEN, host_bind_list_dir, host_bind_stat_path,
    resolve_confined_subpath, validate_absolute_no_traversal, validate_external_mount_spec,
    validate_mount_id,
};
pub use forge::{
    Forge, ForgeEvent, ForgeEventKind, ForgeRepoMetadata, GitHubAppConfig, GitHubForge,
    GitLabConfig, GitLabForge, InstallationToken, inject_url_credentials, redact_url_credentials,
};
pub use icons::{
    CANONICAL_FAVICON_FILENAMES, IconKey, IconManifest, IconMediaType, IconStore, ProjectionConfig,
    compute_sha256,
};
pub use lfs::{
    LFS_MEDIA_TYPE, LfsAction, LfsBatchRequest, LfsBatchResponse, LfsBatchResponseObject,
    LfsObjectError, LfsObjectSpec, LfsOperation, LfsPutResult, LfsStore, lfs_object_key,
    validate_lfs_oid,
};
pub use mcp::{
    ALL_MCP_TOOLS, DESTRUCTIVE_MCP_TOOLS, JsonRpcError, JsonRpcRequest, JsonRpcResponse,
    MCP_PROTOCOL_VERSION_LATEST, MCP_PROTOCOL_VERSIONS, MCP_SESSION_ID_HEADER, McpConfig,
    McpDispatchOutcome, McpPrincipal, McpRole, McpTokenPolicy, McpUnauthenticatedPolicy,
    SCOPE_ARTEFACTS_READ, SCOPE_ARTEFACTS_WRITE, SCOPE_CONTRACTS_READ, TOOL_ARTEFACT_LIST,
    TOOL_ARTEFACT_MOUNT_RESOLVE, TOOL_ARTEFACT_SNAPSHOT_CREATE, TOOL_ARTEFACT_SNAPSHOT_RESTORE,
    TOOL_CACHE_EVICT, TOOL_CACHE_STATS, TOOL_CREATE_WORKTREE, TOOL_EXTERNAL_MOUNT_LS,
    TOOL_EXTERNAL_MOUNT_PLAN, TOOL_EXTERNAL_MOUNT_REGISTER, TOOL_EXTERNAL_MOUNT_STAT,
    TOOL_EXTERNAL_MOUNTS_LIST, TOOL_FINISH_WORKTREE, TOOL_GENERATE_BUNDLE,
    TOOL_GET_BUNDLE_MANIFEST, TOOL_LIST_BACKUPS, TOOL_LIST_ICONS, TOOL_LIST_MIRRORS,
    TOOL_LIST_WORKTREES, TOOL_PROJECT_BUCKET_ACCESS_CHECK, TOOL_SCRATCH_CONTRACT_RESOLVE,
    TOOL_STORAGE_CONTRACT_GET, TOOL_STORAGE_FILE_CLASSES_LIST, TOOL_SWEEP_WORKTREES,
    TOOL_SYNC_MIRROR, TOOL_TRIGGER_BACKUP, authenticate_mcp_request, dispatch_mcp_request,
    is_destructive_tool, negotiate_protocol_version, rpc_code, tool_definitions,
};
pub use mirrors::{MirrorLayout, MirrorManager};
pub use project_access::{
    BucketPolicyOverride, MAX_BUCKET_NAME_LEN, MAX_PROJECT_ID_LEN, PROJECT_ACCESS_SCHEMA_VERSION,
    PROJECT_BUCKET_PREFIX, ProjectAccessCaller, ProjectAccessDecision, ProjectAccessKind,
    ProjectAccessOperation, ProjectAccessPolicy, ProjectResourceMeta, ProjectResourceScope,
    ProjectResourceSensitivity, evaluate_project_access, extract_project_id_from_namespace,
    project_bucket_slug, project_namespace, project_subnamespace, validate_project_id,
};
pub use s3::{
    LocalFsObjectStore, ObjectData, ObjectMetadata, ObjectStore, ObjectSummary, PutObjectOutput,
    S3ClientConfig, S3ObjectStore, SigV4Credentials, SigV4Headers, build_object_store,
    normalize_object_key, sign_s3_request,
};
pub use scratch::{
    DEFAULT_SCRATCH_FILESYSTEM, DEFAULT_SCRATCH_MARKER_FILENAME, DEFAULT_SCRATCH_MOUNT_OPTIONS,
    DEFAULT_SCRATCH_MOUNT_PATH, DEFAULT_SCRATCH_QUOTA_BYTES, DEFAULT_SCRATCH_RECLAIM_THRESHOLD_PCT,
    DEFAULT_SCRATCH_SOFT_QUOTA_PCT, DEFAULT_SCRATCH_TTL_SECONDS, DurableTargets,
    EPHEMERAL_SCRATCH_SCHEMA_VERSION, EphemeralScratchContract, FIXED_MOUNTS, MountConflict,
    MountValidationResult, PROTECTED_SYSTEM_MOUNTS, RESERVED_ENV, ResolveScratchRequest,
    SCRATCH_PROTECTED_MOUNTS, STORAGE_CATALOGUE_SCHEMA_VERSION, StorageCatalogueContract,
    StorageTiers, TierA, TierB, TierC, TierD, TierE, ToolsetCachePathPolicy,
    canonical_storage_catalogue, normalize_mount_path, paths_overlap, resolve_scratch_contract,
    validate_marker_filename, validate_mount_overlap, validate_mounts_against_protected,
    validate_scratch_thresholds, verify_scratch_marker, verify_scratch_marker_named,
    write_scratch_marker, write_scratch_marker_named,
};
pub use scratch_reclaim::{
    DEFAULT_MAX_TRACKED_ENTRIES, DEFAULT_SCRATCH_RECLAIM_ENABLED,
    DEFAULT_SCRATCH_RECLAIM_INTERVAL_SECONDS, RECLAIM_CHECKING_PREFIX, RECLAIM_LOCK_FILENAME,
    RECLAIM_LOCK_STALE_SECONDS, RECLAIM_STAGING_PREFIX, ScratchReclaimReport, reclaim_scratch,
    reclaim_scratch_with_limit, reclaim_scratch_with_lock_dir, reclaim_scratch_with_options,
    threshold_bytes, validate_scratch_reclaim_path,
};
pub use traits::CacheBackend;
pub use turn_commits::{
    CommitTurnRequest, CommitTurnResult, ContentDigest, DEFAULT_MAX_EPOCH_JUMP,
    DEFAULT_MAX_TURN_COMMIT_BODY_BYTES, HeadIntegrityIssue, MAX_SCOPE_ID_LEN, PutBlobResult,
    QuarantineEntry, RecoveryReport, SHA256_DIGEST_PREFIX, TURN_COMMIT_SCHEMA_VERSION,
    TurnBlobInput, TurnBlobRef, TurnCommitKind, TurnCommitManifest, TurnCommitStore, TurnHead,
    validate_blob_path, validate_scope_id,
};
pub use worktrees::{
    CreateWorktreeParams, FinishWorktreeResult, SkippedWorktree, SweepReport, SweptWorktree,
    WorktreeInfo, WorktreeManager,
};

/// Crate version string.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
