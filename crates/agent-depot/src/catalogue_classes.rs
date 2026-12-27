//! Canonical storage file-class registry, machine-readable storage inventory,
//! cross-node transfer manifest, and redacted transcript export manifest.
//!
//! Reconciles storage audit lifecycle definitions into typed, validated
//! contracts shared across HTTP, MCP, and CLI surfaces.

use serde::{Deserialize, Serialize};

use crate::cache::is_sha256_hex;
use crate::error::{DepotError, Result};

/// Canonical schema version for storage inventory snapshots.
pub const STORAGE_INVENTORY_SCHEMA_VERSION: &str = "agent-depot.storage-inventory.v1";

/// Canonical schema version for cross-node transfer manifests.
pub const TRANSFER_MANIFEST_SCHEMA_VERSION: &str = "agent-depot.transfer-manifest.v1";

/// Canonical schema version for redacted transcript export manifests.
pub const REDACTED_EXPORT_SCHEMA_VERSION: &str = "agent-depot.redacted-export.v1";

/// Storage tier assigned to a canonical file class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FileClassTier {
    /// Read-only OCI toolset layers.
    #[serde(rename = "A")]
    A,
    /// Git source, bare mirrors, and 3-layer worktrees.
    #[serde(rename = "B")]
    B,
    /// Rebuildable shared caches.
    #[serde(rename = "C")]
    C,
    /// Durable bucket-backed artefacts, archives, and exports.
    #[serde(rename = "D")]
    D,
    /// Ephemeral per-task scratch and reclaimable trash.
    #[serde(rename = "E")]
    E,
    /// Durable host-infrastructure state outside container task mounts.
    #[serde(rename = "HostInfra")]
    HostInfra,
}

/// Durability classification for a canonical file class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileClassDurability {
    /// Content is immutable once published or pinned by digest.
    Immutable,
    /// Durable data that must survive node loss or replacement.
    Durable,
    /// Rebuildable from upstream sources or source inputs.
    Rebuildable,
    /// Ephemeral or reclaimable data that may disappear at any time.
    Volatile,
    /// Explicitly unsupported by default until an approved gateway is enabled.
    Unsupported,
}

/// Concurrency and writer model for a canonical file class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileClassWriterModel {
    /// Mounted or exposed read-only to consumers.
    ReadOnly,
    /// Single writer holding a revision or advisory lock.
    SingleWriterLocked,
    /// Content-addressed append-only writes verified by digest.
    ContentAddressedAppend,
    /// Concurrent readers with a single coordinated warmer/writer.
    MultiReaderSingleWarmer,
    /// Unmanaged ephemeral writes with no durability guarantees.
    EphemeralUnmanaged,
    /// Managed externally via FileDeck or host bind mount with explicit allowlists.
    ExternalManaged,
    /// Explicitly unsupported by default.
    Unsupported,
}

/// Machine-readable lifecycle specification for a storage file class.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileClassSpec {
    /// Stable canonical identifier for the file class.
    pub id: String,
    /// Primary storage tier.
    pub tier: FileClassTier,
    /// Durability guarantee for objects in this class.
    pub durability: FileClassDurability,
    /// Canonical mount path or object-store prefix.
    pub default_mount_or_prefix: String,
    /// Required writer/concurrency model.
    pub writer_model: FileClassWriterModel,
    /// Human-readable retention policy identifier or summary.
    pub retention_policy: String,
    /// Whether scheduled/off-node backups are required.
    pub backup_required: bool,
    /// Whether encryption at rest is required.
    pub encryption_required: bool,
    /// Additional operational and lifecycle guidance.
    pub notes: String,
}

/// Return the canonical 14-class storage file lifecycle registry.
pub fn canonical_file_classes() -> Vec<FileClassSpec> {
    vec![
        FileClassSpec {
            id: "reports".to_string(),
            tier: FileClassTier::D,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "/artefacts/reports".to_string(),
            writer_model: FileClassWriterModel::ContentAddressedAppend,
            retention_policy: "long_term_versioned".to_string(),
            backup_required: true,
            encryption_required: false,
            notes: "Published HTML/MD/PDF artefacts; SHA-256 deduplicated with backup required."
                .to_string(),
        },
        FileClassSpec {
            id: "editable_docs".to_string(),
            tier: FileClassTier::D,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "/artefacts/docs".to_string(),
            writer_model: FileClassWriterModel::SingleWriterLocked,
            retention_policy: "long_term_revisioned".to_string(),
            backup_required: true,
            encryption_required: false,
            notes: "Shared/editable documents, plans, configs, and notes (Tier B/D); single-writer revision/lock semantics, never stored in scratch."
                .to_string(),
        },
        FileClassSpec {
            id: "media_generated".to_string(),
            tier: FileClassTier::D,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "/artefacts/media".to_string(),
            writer_model: FileClassWriterModel::ContentAddressedAppend,
            retention_policy: "long_term_outputs_cached_intermediates".to_string(),
            backup_required: true,
            encryption_required: false,
            notes: "Generated images, video, audio, and 3D outputs in Tier D; intermediate render caches belong in Tier C."
                .to_string(),
        },
        FileClassSpec {
            id: "model_weights".to_string(),
            tier: FileClassTier::C,
            durability: FileClassDurability::Rebuildable,
            default_mount_or_prefix: "/cache/hf".to_string(),
            writer_model: FileClassWriterModel::MultiReaderSingleWarmer,
            retention_policy: "pinned_digest_lru".to_string(),
            backup_required: false,
            encryption_required: false,
            notes: "Model weights and checkpoints with provenance/digest pinning; optional Tier D mirror for non-public weights."
                .to_string(),
        },
        FileClassSpec {
            id: "downloads".to_string(),
            tier: FileClassTier::E,
            durability: FileClassDurability::Volatile,
            default_mount_or_prefix: "/scratch/downloads".to_string(),
            writer_model: FileClassWriterModel::EphemeralUnmanaged,
            retention_policy: "transient_ttl_promote_to_tier_c_or_d".to_string(),
            backup_required: false,
            encryption_required: false,
            notes: "Browser downloads, installers, and transient datasets in Tier E scratch; promote retained assets to Tier C or Tier D."
                .to_string(),
        },
        FileClassSpec {
            id: "exports".to_string(),
            tier: FileClassTier::D,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "/artefacts/exports".to_string(),
            writer_model: FileClassWriterModel::ContentAddressedAppend,
            retention_policy: "explicit_manifest_retention".to_string(),
            backup_required: true,
            encryption_required: false,
            notes: "Builds, APKs/IPAs, binaries, archives, DB dumps, and releases with SHA-256 manifest and explicit retention."
                .to_string(),
        },
        FileClassSpec {
            id: "provider_identities".to_string(),
            tier: FileClassTier::HostInfra,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "host-infra://provider-identities".to_string(),
            writer_model: FileClassWriterModel::SingleWriterLocked,
            retention_policy: "quota_archive_policy".to_string(),
            backup_required: true,
            encryption_required: true,
            notes: "Local provider identity roots; active-session files remain immutable while shipping, governed by quota and archive policy."
                .to_string(),
        },
        FileClassSpec {
            id: "transcript_archive".to_string(),
            tier: FileClassTier::D,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "/artefacts/transcripts".to_string(),
            writer_model: FileClassWriterModel::ContentAddressedAppend,
            retention_policy: "encrypted_archive_reconciled".to_string(),
            backup_required: true,
            encryption_required: true,
            notes: "Encrypted agent transcripts (age-encrypted) with oldest/newest age, row/object reconciliation, and audit-safe redacted export manifests."
                .to_string(),
        },
        FileClassSpec {
            id: "session_restore".to_string(),
            tier: FileClassTier::D,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "/artefacts/session-restore/objects/v1".to_string(),
            writer_model: FileClassWriterModel::ContentAddressedAppend,
            retention_policy: "explicit_ttl_orphan_cleanup".to_string(),
            backup_required: true,
            encryption_required: true,
            notes: "Session object store (e.g. objects/v1/) kept separate from transcript archives with explicit TTL and orphan cleanup."
                .to_string(),
        },
        FileClassSpec {
            id: "control_plane_state".to_string(),
            tier: FileClassTier::HostInfra,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "host-infra://control-plane-state".to_string(),
            writer_model: FileClassWriterModel::SingleWriterLocked,
            retention_policy: "wal_backup_and_restore_drills".to_string(),
            backup_required: true,
            encryption_required: true,
            notes: "SQLite/WAL/spool/drain-replay and gateway DB logical classes; requires WAL-aware backups and periodic restore drills."
                .to_string(),
        },
        FileClassSpec {
            id: "mirror_lfs_quarantine".to_string(),
            tier: FileClassTier::B,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "/workspace".to_string(),
            writer_model: FileClassWriterModel::SingleWriterLocked,
            retention_policy: "fsck_no_autodelete_reachable".to_string(),
            backup_required: true,
            encryption_required: false,
            notes: "Bare Git mirrors, LFS objects, quarantine staging, and deleted-repo retention; requires fsck and forbids auto-deleting reachable objects."
                .to_string(),
        },
        FileClassSpec {
            id: "oci_layers".to_string(),
            tier: FileClassTier::A,
            durability: FileClassDurability::Immutable,
            default_mount_or_prefix: "/opt".to_string(),
            writer_model: FileClassWriterModel::ReadOnly,
            retention_policy: "gc_with_emergency_headroom".to_string(),
            backup_required: false,
            encryption_required: false,
            notes: "Digest-pinned OCI toolset/container layers and registry storage (Tier A/HostInfra) with GC and emergency headroom policy."
                .to_string(),
        },
        FileClassSpec {
            id: "filedeck_trash".to_string(),
            tier: FileClassTier::E,
            durability: FileClassDurability::Volatile,
            default_mount_or_prefix: "/scratch/trash".to_string(),
            writer_model: FileClassWriterModel::EphemeralUnmanaged,
            retention_policy: "age_bytes_owner_dry_run_sweep".to_string(),
            backup_required: false,
            encryption_required: false,
            notes: "Reclaimable trash with age, byte-size, and owner tracking cleaned by a safe dry-run-first sweeper."
                .to_string(),
        },
        FileClassSpec {
            id: "external_drives".to_string(),
            tier: FileClassTier::HostInfra,
            durability: FileClassDurability::Durable,
            default_mount_or_prefix: "/external/{mount_id}".to_string(),
            writer_model: FileClassWriterModel::ExternalManaged,
            retention_policy: "external_owner_managed".to_string(),
            backup_required: false,
            encryption_required: false,
            notes: "External partitions and drives outside the agent filesystem (host media drives, Plex libraries, downloads, NAS/SMB/SFTP/WebDAV/SSH-mounted partitions) are first-class supported via embedded FileDeck (DynacomSolutions/filedeck) or host bind mounts with explicit mount allowlists and project-access-v1 write gating."
                .to_string(),
        },
    ]
}

/// Look up a canonical [`FileClassSpec`] by its identifier.
pub fn find_file_class(id: &str) -> Option<FileClassSpec> {
    canonical_file_classes().into_iter().find(|c| c.id == id)
}

/// Machine-readable storage inventory snapshot (`agent-depot.storage-inventory.v1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageInventorySnapshot {
    /// Must equal [`STORAGE_INVENTORY_SCHEMA_VERSION`].
    pub schema_version: String,
    /// RFC 3339 timestamp when the snapshot was captured.
    pub captured_at: String,
    /// Identifier of the node reporting this snapshot.
    pub node_id: String,
    /// Whether this snapshot is known to be stale or incomplete.
    pub stale: bool,
    /// Inventory entries grouped by storage file class.
    pub entries: Vec<StorageInventoryEntry>,
}

/// Single class entry in a [`StorageInventorySnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageInventoryEntry {
    /// Canonical file-class identifier.
    pub class_id: String,
    /// Storage tier hosting this entry.
    pub tier: FileClassTier,
    /// Owning service, team, or project.
    pub owner: String,
    /// Node hosting this backing store.
    pub node: String,
    /// Backing store descriptor (e.g. XFS volume, S3 bucket, SQLite path).
    pub backing_store: String,
    /// Bytes currently consumed.
    pub used_bytes: u64,
    /// Optional total capacity in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_bytes: Option<u64>,
    /// Optional object/file/row count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_count: Option<u64>,
    /// Applied retention policy identifier.
    pub retention_policy: String,
    /// Recovery point objective in seconds, if applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpo_seconds: Option<u64>,
    /// Recovery time objective in seconds, if applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rto_seconds: Option<u64>,
    /// Whether data at rest is encrypted.
    pub encrypted: bool,
    /// RFC 3339 timestamp of the underlying measurement evidence.
    pub evidence_timestamp: String,
}

/// Validate a [`StorageInventorySnapshot`] against canonical file-class and consistency rules.
pub fn validate_inventory_snapshot(snapshot: &StorageInventorySnapshot) -> Result<()> {
    if snapshot.schema_version != STORAGE_INVENTORY_SCHEMA_VERSION {
        return Err(DepotError::Config(format!(
            "invalid inventory schema_version '{}': expected '{}'",
            snapshot.schema_version, STORAGE_INVENTORY_SCHEMA_VERSION
        )));
    }
    if snapshot.captured_at.trim().is_empty() {
        return Err(DepotError::Config(
            "inventory captured_at must not be empty".to_string(),
        ));
    }
    if snapshot.node_id.trim().is_empty() {
        return Err(DepotError::Config(
            "inventory node_id must not be empty".to_string(),
        ));
    }

    for (idx, entry) in snapshot.entries.iter().enumerate() {
        if find_file_class(&entry.class_id).is_none() {
            return Err(DepotError::Config(format!(
                "inventory entry[{idx}] references unknown class_id '{}'",
                entry.class_id
            )));
        }
        if entry.owner.trim().is_empty() {
            return Err(DepotError::Config(format!(
                "inventory entry[{idx}] owner must not be empty"
            )));
        }
        if entry.node.trim().is_empty() {
            return Err(DepotError::Config(format!(
                "inventory entry[{idx}] node must not be empty"
            )));
        }
        if entry.backing_store.trim().is_empty() {
            return Err(DepotError::Config(format!(
                "inventory entry[{idx}] backing_store must not be empty"
            )));
        }
        if entry.retention_policy.trim().is_empty() {
            return Err(DepotError::Config(format!(
                "inventory entry[{idx}] retention_policy must not be empty"
            )));
        }
        if entry.evidence_timestamp.trim().is_empty() {
            return Err(DepotError::Config(format!(
                "inventory entry[{idx}] evidence_timestamp must not be empty"
            )));
        }
        if let Some(capacity) = entry.capacity_bytes
            && entry.used_bytes > capacity
        {
            return Err(DepotError::Config(format!(
                "inventory entry[{idx}] used_bytes ({}) exceeds capacity_bytes ({capacity})",
                entry.used_bytes
            )));
        }
    }

    Ok(())
}

/// Conflict resolution policy for cross-node transfers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferConflictPolicy {
    /// Abort if the destination already exists.
    Fail,
    /// Overwrite only when the source timestamp is strictly newer.
    OverwriteIfNewer,
    /// Deduplicate by matching SHA-256 content digest.
    ContentAddressedDedup,
    /// Enforce single-writer optimistic revision checking before committing.
    SingleWriterRevisionCheck,
}

/// Cross-node transfer manifest (`agent-depot.transfer-manifest.v1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrossNodeTransferManifest {
    /// Must equal [`TRANSFER_MANIFEST_SCHEMA_VERSION`].
    pub schema_version: String,
    /// Unique identifier for this transfer.
    pub transfer_id: String,
    /// Source node identifier.
    pub source_node: String,
    /// Destination node identifier.
    pub destination_node: String,
    /// Canonical file class at the source.
    pub source_class_id: String,
    /// Canonical file class at the destination.
    pub destination_class_id: String,
    /// Source path or object key.
    pub source_path: String,
    /// Destination path or object key.
    pub destination_path: String,
    /// Lowercase 64-character SHA-256 hex digest of the payload.
    pub sha256: String,
    /// Payload size in bytes.
    pub size_bytes: u64,
    /// Optional resumable transfer token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_token: Option<String>,
    /// Policy applied when the destination already exists.
    pub conflict_policy: TransferConflictPolicy,
    /// RFC 3339 creation timestamp.
    pub created_at: String,
    /// Actor or service principal initiating the transfer.
    pub audit_actor: String,
}

/// Validate a [`CrossNodeTransferManifest`] against canonical lifecycle and integrity rules.
pub fn validate_transfer_manifest(manifest: &CrossNodeTransferManifest) -> Result<()> {
    if manifest.schema_version != TRANSFER_MANIFEST_SCHEMA_VERSION {
        return Err(DepotError::Config(format!(
            "invalid transfer manifest schema_version '{}': expected '{}'",
            manifest.schema_version, TRANSFER_MANIFEST_SCHEMA_VERSION
        )));
    }
    for (field, value) in [
        ("transfer_id", manifest.transfer_id.as_str()),
        ("source_node", manifest.source_node.as_str()),
        ("destination_node", manifest.destination_node.as_str()),
        ("source_path", manifest.source_path.as_str()),
        ("destination_path", manifest.destination_path.as_str()),
        ("created_at", manifest.created_at.as_str()),
        ("audit_actor", manifest.audit_actor.as_str()),
    ] {
        if value.trim().is_empty() {
            return Err(DepotError::Config(format!(
                "transfer manifest {field} must not be empty"
            )));
        }
    }

    if !is_sha256_hex(&manifest.sha256) {
        return Err(DepotError::Config(format!(
            "transfer manifest sha256 '{}' must be a 64-character lowercase hex string",
            manifest.sha256
        )));
    }

    let source_class = find_file_class(&manifest.source_class_id).ok_or_else(|| {
        DepotError::Config(format!(
            "transfer manifest references unknown source_class_id '{}'",
            manifest.source_class_id
        ))
    })?;
    let dest_class = find_file_class(&manifest.destination_class_id).ok_or_else(|| {
        DepotError::Config(format!(
            "transfer manifest references unknown destination_class_id '{}'",
            manifest.destination_class_id
        ))
    })?;

    let source_is_durable = matches!(
        source_class.durability,
        FileClassDurability::Durable | FileClassDurability::Immutable
    );
    let dest_is_volatile_path = manifest.destination_path == "/scratch"
        || manifest.destination_path.starts_with("/scratch/");
    if source_is_durable && (dest_class.id == "filedeck_trash" || dest_is_volatile_path) {
        return Err(DepotError::Config(format!(
            "durable source class '{}' cannot target volatile destination class '{}' path '{}'",
            source_class.id, dest_class.id, manifest.destination_path
        )));
    }

    Ok(())
}

/// Redacted transcript export manifest (`agent-depot.redacted-export.v1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedactedExportManifest {
    /// Must equal [`REDACTED_EXPORT_SCHEMA_VERSION`].
    pub schema_version: String,
    /// Unique identifier for this export bundle.
    pub export_id: String,
    /// Inclusive start of the exported time window (RFC 3339).
    pub window_start: String,
    /// Exclusive end of the exported time window (RFC 3339).
    pub window_end: String,
    /// IANA timezone used when interpreting window boundaries.
    pub timezone: String,
    /// Number of redacted records contained in the export.
    pub record_count: u64,
    /// Lowercase 64-character SHA-256 hex digest of the exported archive.
    pub sha256: String,
    /// Redaction profile applied during export.
    pub redaction_profile: String,
    /// Actor or service principal generating the export.
    pub audit_actor: String,
    /// RFC 3339 timestamp when the manifest was generated.
    pub generated_at: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    fn valid_inventory_snapshot() -> StorageInventorySnapshot {
        StorageInventorySnapshot {
            schema_version: STORAGE_INVENTORY_SCHEMA_VERSION.to_string(),
            captured_at: "2026-12-28T00:00:00Z".to_string(),
            node_id: "node-a".to_string(),
            stale: false,
            entries: vec![StorageInventoryEntry {
                class_id: "reports".to_string(),
                tier: FileClassTier::D,
                owner: "platform".to_string(),
                node: "node-a".to_string(),
                backing_store: "s3://example-artefacts/reports".to_string(),
                used_bytes: 1024,
                capacity_bytes: Some(4096),
                object_count: Some(12),
                retention_policy: "long_term_versioned".to_string(),
                rpo_seconds: Some(3600),
                rto_seconds: Some(900),
                encrypted: true,
                evidence_timestamp: "2026-12-28T00:00:00Z".to_string(),
            }],
        }
    }

    fn valid_transfer_manifest() -> CrossNodeTransferManifest {
        CrossNodeTransferManifest {
            schema_version: TRANSFER_MANIFEST_SCHEMA_VERSION.to_string(),
            transfer_id: "tx-001".to_string(),
            source_node: "node-a".to_string(),
            destination_node: "node-b".to_string(),
            source_class_id: "exports".to_string(),
            destination_class_id: "exports".to_string(),
            source_path: "/artefacts/exports/build.tar.zst".to_string(),
            destination_path: "/artefacts/exports/build.tar.zst".to_string(),
            sha256: SAMPLE_SHA256.to_string(),
            size_bytes: 2048,
            resume_token: Some("tok-abc".to_string()),
            conflict_policy: TransferConflictPolicy::ContentAddressedDedup,
            created_at: "2026-12-28T00:00:00Z".to_string(),
            audit_actor: "agent-depot-sync".to_string(),
        }
    }

    #[test]
    fn canonical_file_classes_contains_all_14_unique_entries() {
        let classes = canonical_file_classes();
        assert_eq!(classes.len(), 14);

        let expected = [
            "reports",
            "editable_docs",
            "media_generated",
            "model_weights",
            "downloads",
            "exports",
            "provider_identities",
            "transcript_archive",
            "session_restore",
            "control_plane_state",
            "mirror_lfs_quarantine",
            "oci_layers",
            "filedeck_trash",
            "external_drives",
        ];
        for id in expected {
            assert!(
                classes.iter().any(|c| c.id == id),
                "missing canonical file class '{id}'"
            );
        }

        let ext = find_file_class("external_drives").unwrap();
        assert_eq!(ext.tier, FileClassTier::HostInfra);
        assert_eq!(ext.durability, FileClassDurability::Durable);
        assert_eq!(ext.default_mount_or_prefix, "/external/{mount_id}");
        assert_eq!(ext.writer_model, FileClassWriterModel::ExternalManaged);
        assert_eq!(ext.retention_policy, "external_owner_managed");
        assert!(!ext.backup_required);
        assert!(!ext.encryption_required);
    }

    #[test]
    fn inventory_validation_accepts_valid_and_rejects_invalid() {
        let valid = valid_inventory_snapshot();
        assert!(validate_inventory_snapshot(&valid).is_ok());

        let mut unknown_class = valid.clone();
        unknown_class.entries[0].class_id = "nonexistent_class".to_string();
        assert!(validate_inventory_snapshot(&unknown_class).is_err());

        let mut over_capacity = valid.clone();
        over_capacity.entries[0].used_bytes = 5000;
        over_capacity.entries[0].capacity_bytes = Some(4096);
        assert!(validate_inventory_snapshot(&over_capacity).is_err());

        let mut bad_schema = valid;
        bad_schema.schema_version = "wrong.v0".to_string();
        assert!(validate_inventory_snapshot(&bad_schema).is_err());
    }

    #[test]
    fn transfer_manifest_validation_enforces_integrity_and_policy() {
        let valid = valid_transfer_manifest();
        assert!(validate_transfer_manifest(&valid).is_ok());

        let mut bad_sha = valid.clone();
        bad_sha.sha256 = "not-a-sha256".to_string();
        assert!(validate_transfer_manifest(&bad_sha).is_err());

        let mut ext_source = valid.clone();
        ext_source.source_class_id = "external_drives".to_string();
        ext_source.source_path = "/external/media/movie.mkv".to_string();
        assert!(validate_transfer_manifest(&ext_source).is_ok());

        let mut ext_dest = valid.clone();
        ext_dest.destination_class_id = "external_drives".to_string();
        ext_dest.destination_path = "/external/media/export.tar.zst".to_string();
        assert!(validate_transfer_manifest(&ext_dest).is_ok());

        let mut ext_to_trash = valid.clone();
        ext_to_trash.source_class_id = "external_drives".to_string();
        ext_to_trash.destination_class_id = "filedeck_trash".to_string();
        assert!(validate_transfer_manifest(&ext_to_trash).is_err());

        let mut durable_to_trash = valid.clone();
        durable_to_trash.destination_class_id = "filedeck_trash".to_string();
        assert!(validate_transfer_manifest(&durable_to_trash).is_err());

        let mut durable_to_scratch_path = valid.clone();
        durable_to_scratch_path.destination_class_id = "downloads".to_string();
        durable_to_scratch_path.destination_path = "/scratch/exports/build.tar.zst".to_string();
        assert!(validate_transfer_manifest(&durable_to_scratch_path).is_err());

        let mut empty_node = valid;
        empty_node.destination_node = "  ".to_string();
        assert!(validate_transfer_manifest(&empty_node).is_err());
    }
}
