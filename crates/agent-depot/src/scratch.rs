//! Canonical 5-tier storage catalogue and ephemeral `/scratch` contract,
//! marker file helpers, and mount-overlap validation.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::config::{Config, ScratchConfig};
use crate::error::{DepotError, Result};

/// Schema version for the canonical 5-tier storage catalogue contract.
pub const STORAGE_CATALOGUE_SCHEMA_VERSION: &str = "agent-depot.storage-catalogue.v1";

/// Schema version for the ephemeral `/scratch` contract and marker file.
pub const EPHEMERAL_SCRATCH_SCHEMA_VERSION: &str = "agent-depot.ephemeral-scratch.v1";

/// Default ephemeral scratch mount path.
pub const DEFAULT_SCRATCH_MOUNT_PATH: &str = "/scratch";

/// Default marker filename written inside the ephemeral scratch directory.
pub const DEFAULT_SCRATCH_MARKER_FILENAME: &str = ".EPHEMERAL_SCRATCH";

/// Default hard quota bytes for ephemeral scratch (10 GiB).
pub const DEFAULT_SCRATCH_QUOTA_BYTES: u64 = 10 * 1024 * 1024 * 1024;

/// Default usage percentage at which background reclamation begins.
pub const DEFAULT_SCRATCH_RECLAIM_THRESHOLD_PCT: u8 = 75;

/// Default soft quota percentage.
pub const DEFAULT_SCRATCH_SOFT_QUOTA_PCT: u8 = 80;

/// Default TTL in seconds for unreferenced scratch entries (24 hours).
pub const DEFAULT_SCRATCH_TTL_SECONDS: u64 = 86_400;

/// Default filesystem type for ephemeral scratch.
pub const DEFAULT_SCRATCH_FILESYSTEM: &str = "xfs";

/// Default mount options for ephemeral scratch.
pub const DEFAULT_SCRATCH_MOUNT_OPTIONS: &[&str] = &["reflink=1", "noatime", "pquota"];

/// Canonical fixed mounts reserved by the storage catalogue contract.
pub const FIXED_MOUNTS: &[&str] = &[
    "/workspace",
    "/scratch",
    "/cache",
    "/artefacts",
    "/external",
    "/run/ergon/cache",
];

/// Built-in operating system mount paths that scratch/user mounts must never overlap.
pub const PROTECTED_SYSTEM_MOUNTS: &[&str] = &["/proc", "/sys", "/dev", "/etc"];

/// Canonical protected mounts checked when resolving scratch mount paths.
pub const SCRATCH_PROTECTED_MOUNTS: &[&str] = &[
    "/proc",
    "/sys",
    "/dev",
    "/etc",
    "/workspace",
    "/cache",
    "/artefacts",
];

/// Reserved environment variables governed by `storage-catalogue-v1`.
pub const RESERVED_ENV: &[&str] = &[
    "CARGO_HOME",
    "CARGO_REGISTRIES_CRATES_IO_PROTOCOL",
    "NPM_CONFIG_CACHE",
    "GOMODCACHE",
    "GOCACHE",
    "PIP_CACHE_DIR",
    "UV_CACHE_DIR",
    "HF_HOME",
    "SCCACHE_DIR",
    "AGENT_DEPOT_URL",
    "AGENT_DEPOT_CACHE_URL",
    "AGENT_DEPOT_BUILD_CACHE_URL",
    "AGENT_DEPOT_ARTEFACTS_DIR",
    "AGENT_DEPOT_ARTEFACTS_URL",
    "AGENT_SCRATCH_DIR",
    "AGENT_SCRATCH_EPHEMERAL",
    "ERGON_SCRATCH_DIR",
    "ERGON_SCRATCH_EPHEMERAL",
    "ERGON_SCRATCH_QUOTA_BYTES",
    "ERGON_SCRATCH_RECLAIM_THRESHOLD_PCT",
    "ERGON_SCRATCH_SOFT_QUOTA_PCT",
    "ERGON_SCRATCH_TTL_SECONDS",
    "FILEDECK_URL",
    "FILEDECK_TOKEN",
    "FILEDECK_TOKEN_FILE",
    "AGENT_DEPOT_EXTERNAL_MOUNTS",
    "AGENT_DEPOT_FILEDECK_URL",
];

/// Canonical `storage-catalogue-v1` document matching `schemas/storage-catalogue-v1.schema.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageCatalogueContract {
    pub schema_version: String,
    pub tiers: StorageTiers,
    pub fixed_mounts: Vec<String>,
    pub reserved_env: Vec<String>,
    pub toolset_cache_path_policy: ToolsetCachePathPolicy,
}

/// The five zero-overlap storage tiers defined in `storage-catalogue-v1`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageTiers {
    pub tier_a: TierA,
    pub tier_b: TierB,
    pub tier_c: TierC,
    pub tier_d: TierD,
    pub tier_e: TierE,
}

/// Tier A: read-only OCI toolsets managed by `agent-toolset`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TierA {
    pub name: String,
    pub read_only: bool,
    pub paths: Vec<String>,
    pub cache_path: Option<String>,
}

/// Tier B: Git source and 3-layer task worktrees.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TierB {
    pub name: String,
    pub mount_path: String,
    pub layers: Vec<String>,
    pub bundle_uri: bool,
    pub partial_clone: bool,
}

/// Tier C: rebuildable shared caches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TierC {
    pub name: String,
    pub mount_path: String,
    pub subpaths: Vec<String>,
    pub socket_dir: String,
    pub trust_domain_isolation: bool,
    pub env: BTreeMap<String, String>,
}

/// Tier D: bucket-backed stateful artefacts and builds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TierD {
    pub name: String,
    pub mount_path: String,
    pub access_modes: Vec<String>,
    pub env: BTreeMap<String, String>,
}

/// Tier E: ephemeral per-task scratch mount.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TierE {
    pub name: String,
    pub mount_path: String,
    pub marker_file: String,
    pub ephemeral: bool,
    pub filesystem: String,
    pub mount_options: Vec<String>,
    pub reclaim_threshold_pct: u8,
    pub soft_quota_pct: u8,
}

/// Policy guidance for `ToolsetSpec.CachePath`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolsetCachePathPolicy {
    pub single_toolset_scoped_string: bool,
    pub shared_caches_tier: String,
}

/// Request payload for resolving an ephemeral scratch contract.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ResolveScratchRequest {
    pub session_id: Option<String>,
    pub mount_path: Option<String>,
    pub quota_bytes: Option<u64>,
    pub ttl_seconds: Option<u64>,
    pub durable_artefacts_dir: Option<String>,
    pub durable_workspace_dir: Option<String>,
}

/// Durable target directories agents should use instead of ephemeral scratch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableTargets {
    pub artefacts_dir: String,
    pub workspace_dir: String,
}

/// Resolved ephemeral scratch contract (`agent-depot.ephemeral-scratch.v1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EphemeralScratchContract {
    pub schema_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub mount_path: String,
    pub marker_path: String,
    pub ephemeral: bool,
    pub may_disappear_at_any_time: bool,
    pub filesystem: String,
    pub mount_options: Vec<String>,
    pub quota_bytes: u64,
    pub reclaim_threshold_pct: u8,
    pub soft_quota_pct: u8,
    pub ttl_seconds: u64,
    pub durable_targets: DurableTargets,
    pub env: BTreeMap<String, String>,
}

/// A single mount path overlap conflict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MountConflict {
    pub path: String,
    pub conflicts_with: String,
    pub reason: String,
}

/// Result of validating a set of mount paths for overlaps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MountValidationResult {
    pub valid: bool,
    pub conflicts: Vec<MountConflict>,
}

/// Build the canonical `storage-catalogue-v1` document from `config`.
pub fn canonical_storage_catalogue(config: &Config) -> StorageCatalogueContract {
    let mut tier_c_env = BTreeMap::new();
    tier_c_env.insert("CARGO_HOME".to_string(), "/cache/cargo".to_string());
    tier_c_env.insert(
        "CARGO_REGISTRIES_CRATES_IO_PROTOCOL".to_string(),
        "sparse".to_string(),
    );
    tier_c_env.insert("NPM_CONFIG_CACHE".to_string(), "/cache/npm".to_string());
    tier_c_env.insert("GOMODCACHE".to_string(), "/cache/go/mod".to_string());
    tier_c_env.insert("GOCACHE".to_string(), "/cache/go/build".to_string());
    tier_c_env.insert("PIP_CACHE_DIR".to_string(), "/cache/pip".to_string());
    tier_c_env.insert("UV_CACHE_DIR".to_string(), "/cache/uv".to_string());
    tier_c_env.insert("HF_HOME".to_string(), "/cache/hf".to_string());
    tier_c_env.insert(
        "SCCACHE_DIR".to_string(),
        "/cache/build/sccache".to_string(),
    );

    let mut tier_d_env = BTreeMap::new();
    tier_d_env.insert(
        "AGENT_DEPOT_ARTEFACTS_DIR".to_string(),
        "/artefacts".to_string(),
    );

    let marker_file = format!(
        "{DEFAULT_SCRATCH_MOUNT_PATH}/{}",
        config.scratch.marker_filename.trim()
    );

    StorageCatalogueContract {
        schema_version: STORAGE_CATALOGUE_SCHEMA_VERSION.to_string(),
        tiers: StorageTiers {
            tier_a: TierA {
                name: "Read-only OCI toolsets".to_string(),
                read_only: true,
                paths: vec!["/opt/<tool>".to_string(), "/usr/lib/jvm".to_string()],
                cache_path: Some("/var/cache/<toolset>".to_string()),
            },
            tier_b: TierB {
                name: "Git source and 3-layer task worktrees".to_string(),
                mount_path: "/workspace".to_string(),
                layers: vec![
                    "bare-mirror".to_string(),
                    "base".to_string(),
                    "worktree".to_string(),
                ],
                bundle_uri: config.sync.bundles_enabled,
                partial_clone: config.sync.partial_clone,
            },
            tier_c: TierC {
                name: "Rebuildable shared caches".to_string(),
                mount_path: "/cache".to_string(),
                subpaths: vec![
                    "/cache/cargo".to_string(),
                    "/cache/npm".to_string(),
                    "/cache/oci".to_string(),
                    "/cache/go/mod".to_string(),
                    "/cache/go/build".to_string(),
                    "/cache/pip".to_string(),
                    "/cache/uv".to_string(),
                    "/cache/hf".to_string(),
                    "/cache/build/sccache".to_string(),
                ],
                socket_dir: "/run/ergon/cache".to_string(),
                trust_domain_isolation: true,
                env: tier_c_env,
            },
            tier_d: TierD {
                name: "Bucket-backed stateful artefacts and builds".to_string(),
                mount_path: "/artefacts".to_string(),
                access_modes: vec![
                    "snapshot-migrate".to_string(),
                    "direct-parent-mount".to_string(),
                ],
                env: tier_d_env,
            },
            tier_e: TierE {
                name: "Ephemeral per-task scratch".to_string(),
                mount_path: DEFAULT_SCRATCH_MOUNT_PATH.to_string(),
                marker_file,
                ephemeral: true,
                filesystem: DEFAULT_SCRATCH_FILESYSTEM.to_string(),
                mount_options: DEFAULT_SCRATCH_MOUNT_OPTIONS
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
                reclaim_threshold_pct: config.scratch.reclaim_threshold_pct,
                soft_quota_pct: config.scratch.soft_quota_pct,
            },
        },
        fixed_mounts: FIXED_MOUNTS.iter().map(|s| (*s).to_string()).collect(),
        reserved_env: RESERVED_ENV.iter().map(|s| (*s).to_string()).collect(),
        toolset_cache_path_policy: ToolsetCachePathPolicy {
            single_toolset_scoped_string: true,
            shared_caches_tier: "tierC".to_string(),
        },
    }
}

/// Validate threshold invariants for [`ScratchConfig`].
pub fn validate_scratch_thresholds(reclaim_threshold_pct: u8, soft_quota_pct: u8) -> Result<()> {
    if reclaim_threshold_pct == 0 {
        return Err(DepotError::Scratch(
            "reclaim_threshold_pct must be between 1 and 99".to_string(),
        ));
    }
    if soft_quota_pct > 100 {
        return Err(DepotError::Scratch(
            "soft_quota_pct must be <= 100".to_string(),
        ));
    }
    if reclaim_threshold_pct >= soft_quota_pct {
        return Err(DepotError::Scratch(format!(
            "reclaim_threshold_pct ({reclaim_threshold_pct}) must be strictly less than soft_quota_pct ({soft_quota_pct})"
        )));
    }
    Ok(())
}

/// Validate and normalize an absolute POSIX mount path.
///
/// Rejects empty strings, relative paths, null bytes, and parent (`..`) traversal components.
pub fn normalize_mount_path(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DepotError::Scratch("mount path must not be empty".into()));
    }
    if trimmed.contains('\0') {
        return Err(DepotError::Scratch(format!(
            "mount path '{trimmed}' must not contain null bytes"
        )));
    }
    if !trimmed.starts_with('/') {
        return Err(DepotError::Scratch(format!(
            "mount path '{trimmed}' must be absolute"
        )));
    }

    let mut segments: Vec<&str> = Vec::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::RootDir | Component::CurDir => {}
            Component::ParentDir => {
                return Err(DepotError::Scratch(format!(
                    "mount path '{trimmed}' must not contain '..' components"
                )));
            }
            Component::Normal(part) => {
                let s = part.to_str().ok_or_else(|| {
                    DepotError::Scratch(format!("mount path '{trimmed}' is not valid UTF-8"))
                })?;
                if !s.is_empty() {
                    segments.push(s);
                }
            }
            Component::Prefix(_) => {
                return Err(DepotError::Scratch(format!(
                    "mount path '{trimmed}' contains unsupported prefix"
                )));
            }
        }
    }

    if segments.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", segments.join("/")))
    }
}

/// Return `true` if two normalized absolute paths overlap (exact, ancestor, or descendant).
///
/// Sibling prefixes such as `/opt/foo` and `/opt/foobar` do NOT overlap.
pub fn paths_overlap(a: &str, b: &str) -> bool {
    let a = a.trim_end_matches('/');
    let b = b.trim_end_matches('/');
    let a = if a.is_empty() { "/" } else { a };
    let b = if b.is_empty() { "/" } else { b };

    if a == b || a == "/" || b == "/" {
        return true;
    }

    a.strip_prefix(b).is_some_and(|rest| rest.starts_with('/'))
        || b.strip_prefix(a).is_some_and(|rest| rest.starts_with('/'))
}

/// Validate a slice of mount paths for pairwise exact or ancestor/descendant overlaps.
pub fn validate_mount_overlap(paths: &[String]) -> MountValidationResult {
    let mut normalized: Vec<String> = Vec::with_capacity(paths.len());
    let mut conflicts: Vec<MountConflict> = Vec::new();

    for raw in paths {
        match normalize_mount_path(raw) {
            Ok(p) => normalized.push(p),
            Err(err) => {
                conflicts.push(MountConflict {
                    path: raw.clone(),
                    conflicts_with: String::new(),
                    reason: err.to_string(),
                });
            }
        }
    }

    for i in 0..normalized.len() {
        for j in (i + 1)..normalized.len() {
            if paths_overlap(&normalized[i], &normalized[j]) {
                let reason = if normalized[i] == normalized[j] {
                    "exact mount path overlap".to_string()
                } else {
                    "ancestor/descendant mount path overlap".to_string()
                };
                conflicts.push(MountConflict {
                    path: normalized[j].clone(),
                    conflicts_with: normalized[i].clone(),
                    reason,
                });
            }
        }
    }

    MountValidationResult {
        valid: conflicts.is_empty(),
        conflicts,
    }
}

/// Validate a slice of mount paths against canonical `FIXED_MOUNTS`,
/// `PROTECTED_SYSTEM_MOUNTS`, and pairwise overlaps.
pub fn validate_mounts_against_protected(paths: &[String]) -> MountValidationResult {
    let mut result = validate_mount_overlap(paths);

    let mut protected: Vec<&str> =
        Vec::with_capacity(FIXED_MOUNTS.len() + PROTECTED_SYSTEM_MOUNTS.len());
    protected.extend_from_slice(FIXED_MOUNTS);
    protected.extend_from_slice(PROTECTED_SYSTEM_MOUNTS);

    for raw in paths {
        let Ok(norm) = normalize_mount_path(raw) else {
            continue;
        };
        for &reserved in &protected {
            if paths_overlap(&norm, reserved) {
                let reason = if norm == reserved {
                    format!("overlaps protected mount '{reserved}'")
                } else {
                    format!("ancestor/descendant overlap with protected mount '{reserved}'")
                };
                result.conflicts.push(MountConflict {
                    path: norm.clone(),
                    conflicts_with: reserved.to_string(),
                    reason,
                });
            }
        }
    }

    result.valid = result.conflicts.is_empty();
    result
}

/// Resolve and validate an [`EphemeralScratchContract`] from `config` and `req`.
pub fn resolve_scratch_contract(
    config: &ScratchConfig,
    req: ResolveScratchRequest,
) -> Result<EphemeralScratchContract> {
    validate_scratch_thresholds(config.reclaim_threshold_pct, config.soft_quota_pct)?;
    validate_marker_filename(&config.marker_filename)?;

    let raw_mount = req
        .mount_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| config.mount_path.to_string_lossy().into_owned());
    let mount_path = normalize_mount_path(&raw_mount)?;

    if mount_path == "/" {
        return Err(DepotError::Scratch(
            "scratch mount path must not be '/'".to_string(),
        ));
    }

    for &protected in SCRATCH_PROTECTED_MOUNTS {
        if paths_overlap(&mount_path, protected) {
            return Err(DepotError::Scratch(format!(
                "scratch mount path '{mount_path}' overlaps protected mount '{protected}'"
            )));
        }
    }

    let artefacts_dir_raw = req
        .durable_artefacts_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("/artefacts");
    let workspace_dir_raw = req
        .durable_workspace_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("/workspace");

    let artefacts_dir = normalize_mount_path(artefacts_dir_raw)?;
    let workspace_dir = normalize_mount_path(workspace_dir_raw)?;

    let quota_bytes = req.quota_bytes.unwrap_or(config.default_quota_bytes);
    let ttl_seconds = req.ttl_seconds.unwrap_or(config.default_ttl_seconds);
    let marker_path = format!("{mount_path}/{}", config.marker_filename.trim());

    let session_id = req
        .session_id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let mut env = BTreeMap::new();
    env.insert("AGENT_SCRATCH_DIR".to_string(), mount_path.clone());
    env.insert("AGENT_SCRATCH_EPHEMERAL".to_string(), "1".to_string());
    env.insert("ERGON_SCRATCH_DIR".to_string(), mount_path.clone());
    env.insert("ERGON_SCRATCH_EPHEMERAL".to_string(), "1".to_string());
    env.insert(
        "ERGON_SCRATCH_QUOTA_BYTES".to_string(),
        quota_bytes.to_string(),
    );
    env.insert(
        "ERGON_SCRATCH_RECLAIM_THRESHOLD_PCT".to_string(),
        config.reclaim_threshold_pct.to_string(),
    );
    env.insert(
        "ERGON_SCRATCH_SOFT_QUOTA_PCT".to_string(),
        config.soft_quota_pct.to_string(),
    );
    env.insert(
        "ERGON_SCRATCH_TTL_SECONDS".to_string(),
        ttl_seconds.to_string(),
    );

    Ok(EphemeralScratchContract {
        schema_version: EPHEMERAL_SCRATCH_SCHEMA_VERSION.to_string(),
        session_id,
        mount_path,
        marker_path,
        ephemeral: true,
        may_disappear_at_any_time: true,
        filesystem: DEFAULT_SCRATCH_FILESYSTEM.to_string(),
        mount_options: DEFAULT_SCRATCH_MOUNT_OPTIONS
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
        quota_bytes,
        reclaim_threshold_pct: config.reclaim_threshold_pct,
        soft_quota_pct: config.soft_quota_pct,
        ttl_seconds,
        durable_targets: DurableTargets {
            artefacts_dir,
            workspace_dir,
        },
        env,
    })
}

/// Validate a scratch marker filename (single non-empty path segment).
pub fn validate_marker_filename(name: &str) -> Result<()> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains('\0')
    {
        return Err(DepotError::Scratch(format!(
            "invalid marker filename '{name}'"
        )));
    }
    Ok(())
}

/// Atomically write the ephemeral scratch marker file inside `dir` (temp file + rename).
pub fn write_scratch_marker(dir: &Path, contract: &EphemeralScratchContract) -> Result<PathBuf> {
    write_scratch_marker_named(dir, DEFAULT_SCRATCH_MARKER_FILENAME, contract)
}

/// Atomically write the ephemeral scratch marker file with a custom filename inside `dir`.
pub fn write_scratch_marker_named(
    dir: &Path,
    marker_filename: &str,
    contract: &EphemeralScratchContract,
) -> Result<PathBuf> {
    validate_marker_filename(marker_filename)?;
    if !contract.ephemeral {
        return Err(DepotError::Scratch(
            "cannot write marker with ephemeral=false".to_string(),
        ));
    }
    if !contract.may_disappear_at_any_time {
        return Err(DepotError::Scratch(
            "cannot write marker with mayDisappearAtAnyTime=false".to_string(),
        ));
    }

    std::fs::create_dir_all(dir)?;
    let target = dir.join(marker_filename.trim());
    let temp = dir.join(format!(
        ".{}.tmp-{}",
        marker_filename.trim(),
        std::process::id()
    ));

    let payload = serde_json::to_vec_pretty(contract)?;
    let mut file = std::fs::File::create(&temp)?;
    file.write_all(&payload)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    drop(file);

    std::fs::rename(&temp, &target)?;
    Ok(target)
}

/// Read and validate `{dir}/.EPHEMERAL_SCRATCH`.
pub fn verify_scratch_marker(dir: &Path) -> Result<EphemeralScratchContract> {
    verify_scratch_marker_named(dir, DEFAULT_SCRATCH_MARKER_FILENAME)
}

/// Read and validate `{dir}/{marker_filename}`.
pub fn verify_scratch_marker_named(
    dir: &Path,
    marker_filename: &str,
) -> Result<EphemeralScratchContract> {
    validate_marker_filename(marker_filename)?;
    let path = dir.join(marker_filename.trim());
    if !path.is_file() {
        return Err(DepotError::Scratch(format!(
            "missing ephemeral scratch marker '{}'",
            path.display()
        )));
    }

    let raw = std::fs::read_to_string(&path)?;
    let contract: EphemeralScratchContract = serde_json::from_str(&raw).map_err(|err| {
        DepotError::Scratch(format!(
            "invalid ephemeral scratch marker '{}': {err}",
            path.display()
        ))
    })?;

    if contract.schema_version != EPHEMERAL_SCRATCH_SCHEMA_VERSION {
        return Err(DepotError::Scratch(format!(
            "unexpected marker schemaVersion '{}', expected '{EPHEMERAL_SCRATCH_SCHEMA_VERSION}'",
            contract.schema_version
        )));
    }
    if !contract.ephemeral {
        return Err(DepotError::Scratch(
            "scratch marker rejected: ephemeral must be true".to_string(),
        ));
    }
    if !contract.may_disappear_at_any_time {
        return Err(DepotError::Scratch(
            "scratch marker rejected: mayDisappearAtAnyTime must be true".to_string(),
        ));
    }
    validate_scratch_thresholds(contract.reclaim_threshold_pct, contract.soft_quota_pct)?;
    Ok(contract)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "agent-depot-scratch-test-{label}-{}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn mount_overlap_checks_exact_ancestor_descendant_and_sibling() {
        assert!(paths_overlap("/opt/foo", "/opt/foo"));
        assert!(paths_overlap("/opt/foo", "/opt/foo/bar"));
        assert!(paths_overlap("/opt/foo/bar", "/opt/foo"));
        assert!(paths_overlap("/scratch", "/scratch/session-1"));
        assert!(paths_overlap("/", "/scratch"));
        assert!(!paths_overlap("/opt/foo", "/opt/foobar"));
        assert!(!paths_overlap("/scratch", "/scratch2"));
        assert!(!paths_overlap("/cache", "/workspace"));

        let res_ok = validate_mount_overlap(&[
            "/opt/foo".to_string(),
            "/opt/foobar".to_string(),
            "/scratch/task-1".to_string(),
        ]);
        assert!(res_ok.valid);
        assert!(res_ok.conflicts.is_empty());

        let res_bad = validate_mount_overlap(&[
            "/opt/foo".to_string(),
            "/opt/foo/bar".to_string(),
            "/opt/foo".to_string(),
        ]);
        assert!(!res_bad.valid);
        assert!(res_bad.conflicts.len() >= 2);
    }

    #[test]
    fn validate_mounts_against_protected_catches_fixed_and_system_mounts() {
        let ok = validate_mounts_against_protected(&["/opt/toolset".to_string()]);
        assert!(ok.valid);

        let bad_fixed = validate_mounts_against_protected(&["/workspace/sub".to_string()]);
        assert!(!bad_fixed.valid);
        assert!(
            bad_fixed
                .conflicts
                .iter()
                .any(|c| c.conflicts_with == "/workspace")
        );

        let bad_sys = validate_mounts_against_protected(&["/etc".to_string()]);
        assert!(!bad_sys.valid);
        assert!(bad_sys.conflicts.iter().any(|c| c.conflicts_with == "/etc"));
    }

    #[test]
    fn resolve_scratch_contract_validates_paths_and_thresholds() {
        let cfg = ScratchConfig::default();
        let contract = resolve_scratch_contract(
            &cfg,
            ResolveScratchRequest {
                session_id: Some("sess-1".to_string()),
                mount_path: Some("/scratch".to_string()),
                quota_bytes: Some(2 * 1024 * 1024 * 1024),
                ttl_seconds: Some(3600),
                durable_artefacts_dir: None,
                durable_workspace_dir: None,
            },
        )
        .unwrap();

        assert_eq!(contract.schema_version, EPHEMERAL_SCRATCH_SCHEMA_VERSION);
        assert_eq!(contract.mount_path, "/scratch");
        assert_eq!(contract.marker_path, "/scratch/.EPHEMERAL_SCRATCH");
        assert!(contract.ephemeral);
        assert!(contract.may_disappear_at_any_time);
        assert_eq!(contract.quota_bytes, 2 * 1024 * 1024 * 1024);
        assert_eq!(contract.ttl_seconds, 3600);
        assert_eq!(contract.reclaim_threshold_pct, 75);
        assert_eq!(contract.soft_quota_pct, 80);
        assert_eq!(
            contract.env.get("AGENT_SCRATCH_DIR"),
            Some(&"/scratch".to_string())
        );
        assert_eq!(
            contract.env.get("AGENT_SCRATCH_EPHEMERAL"),
            Some(&"1".to_string())
        );
        assert_eq!(
            contract.env.get("ERGON_SCRATCH_DIR"),
            Some(&"/scratch".to_string())
        );
        assert_eq!(
            contract.env.get("ERGON_SCRATCH_EPHEMERAL"),
            Some(&"1".to_string())
        );
        assert_eq!(
            contract.env.get("ERGON_SCRATCH_QUOTA_BYTES"),
            Some(&(2u64 * 1024 * 1024 * 1024).to_string())
        );

        // Reject traversal, relative paths, protected mounts.
        assert!(
            resolve_scratch_contract(
                &cfg,
                ResolveScratchRequest {
                    mount_path: Some("relative/scratch".to_string()),
                    ..Default::default()
                },
            )
            .is_err()
        );
        assert!(
            resolve_scratch_contract(
                &cfg,
                ResolveScratchRequest {
                    mount_path: Some("/scratch/../etc".to_string()),
                    ..Default::default()
                },
            )
            .is_err()
        );
        for protected in [
            "/proc",
            "/sys",
            "/dev",
            "/etc",
            "/workspace",
            "/cache",
            "/artefacts",
        ] {
            assert!(
                resolve_scratch_contract(
                    &cfg,
                    ResolveScratchRequest {
                        mount_path: Some(protected.to_string()),
                        ..Default::default()
                    },
                )
                .is_err(),
                "expected protected mount {protected} to be rejected"
            );
        }

        // Reject invalid thresholds.
        assert!(validate_scratch_thresholds(0, 80).is_err());
        assert!(validate_scratch_thresholds(80, 80).is_err());
        assert!(validate_scratch_thresholds(85, 80).is_err());
        assert!(validate_scratch_thresholds(75, 101).is_err());
    }

    #[test]
    fn canonical_storage_catalogue_matches_schema_constants() {
        let cfg = Config::default();
        let cat = canonical_storage_catalogue(&cfg);
        assert_eq!(cat.schema_version, STORAGE_CATALOGUE_SCHEMA_VERSION);
        assert_eq!(cat.fixed_mounts.len(), 6);
        assert!(cat.fixed_mounts.contains(&"/workspace".to_string()));
        assert!(cat.fixed_mounts.contains(&"/scratch".to_string()));
        assert!(cat.fixed_mounts.contains(&"/cache".to_string()));
        assert!(cat.fixed_mounts.contains(&"/artefacts".to_string()));
        assert!(cat.fixed_mounts.contains(&"/external".to_string()));
        assert!(cat.fixed_mounts.contains(&"/run/ergon/cache".to_string()));
        assert!(cat.tiers.tier_a.read_only);
        assert_eq!(cat.tiers.tier_b.mount_path, "/workspace");
        assert_eq!(cat.tiers.tier_c.mount_path, "/cache");
        assert_eq!(cat.tiers.tier_c.socket_dir, "/run/ergon/cache");
        assert_eq!(cat.tiers.tier_d.mount_path, "/artefacts");
        assert_eq!(cat.tiers.tier_e.mount_path, "/scratch");
        assert!(cat.tiers.tier_e.ephemeral);
        assert!(cat.toolset_cache_path_policy.single_toolset_scoped_string);
        assert_eq!(cat.toolset_cache_path_policy.shared_caches_tier, "tierC");
        assert_eq!(cat.reserved_env.len(), RESERVED_ENV.len());
    }

    #[test]
    fn atomic_marker_write_verify_round_trip_and_tamper_rejection() {
        let dir = temp_dir("marker");
        let cfg = ScratchConfig::default();
        let contract = resolve_scratch_contract(&cfg, ResolveScratchRequest::default()).unwrap();

        // Missing marker fails.
        assert!(verify_scratch_marker(&dir).is_err());

        // Atomic write & verify round-trip succeeds.
        let path = write_scratch_marker(&dir, &contract).unwrap();
        assert_eq!(path, dir.join(DEFAULT_SCRATCH_MARKER_FILENAME));
        let verified = verify_scratch_marker(&dir).unwrap();
        assert_eq!(verified, contract);

        // Tampered ephemeral=false is rejected.
        let mut tampered_ephemeral: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        tampered_ephemeral["ephemeral"] = serde_json::json!(false);
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&tampered_ephemeral).unwrap(),
        )
        .unwrap();
        assert!(verify_scratch_marker(&dir).is_err());

        // Tampered mayDisappearAtAnyTime=false is rejected.
        let mut tampered_disappear: serde_json::Value =
            serde_json::from_value(serde_json::to_value(&contract).unwrap()).unwrap();
        tampered_disappear["mayDisappearAtAnyTime"] = serde_json::json!(false);
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&tampered_disappear).unwrap(),
        )
        .unwrap();
        assert!(verify_scratch_marker(&dir).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
