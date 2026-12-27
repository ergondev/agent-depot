# Canonical Storage & Artefact-Registry Catalogue

`schemaVersion`: `agent-depot.storage-catalogue.v1`
`schema`: [`schemas/storage-catalogue-v1.schema.json`](../schemas/storage-catalogue-v1.schema.json)

This document defines the canonical 5-tier, zero-overlap container mount layout shared across `agent-depot`, `agent-toolset`, `agent-resource`, and `ergon`. It also specifies `fixedMounts`, `reservedEnv`, the `ToolsetSpec.CachePath` decision, and the `compatibility.json` cross-repository contract.

## 5-Tier Zero-Overlap Mount Layout

Every mount root serves a single storage class. Tiers do not overlap, nest under one another, or share lifecycle policies.

| Tier | Mount Path(s) | Lifecycle | Backing Store | Owner Contract |
| --- | --- | --- | --- | --- |
| Tier A | `/opt/<tool>`, `/usr/lib/jvm/...`, `/var/cache/<toolset>` | Immutable image layer (plus single optional toolset-scoped cache path) | Read-only OCI toolset layers | `agent-toolset` `catalogue-v1` |
| Tier B | `/workspace` | Managed task worktree | Bare mirror -> `.base` -> worktree with `bundle-uri` & partial-clone promisor | `agent-depot` / `agent-resource` `storage-mount-v1` |
| Tier C | `/cache/{cargo,npm,oci,go,pip,uv,hf,build}`, `/run/ergon/cache/*.sock` | Rebuildable shared cache | Tier 1 node NVMe XFS + Tier 2 cross-node peer/hub + S3-compatible L2 | `agent-depot` `shared-cache-v1` |
| Tier D | `/artefacts/{namespace}` | Durable stateful artefacts & builds | S3-compatible bucket-backed store (Snapshot+Migrate or Direct Start-Up Mounted Parent Access) | `agent-depot` `artefact-store-v1` |
| Tier E | `/scratch` | Ephemeral per-task scratch | Node-local XFS (`reflink=1,noatime,pquota`) with marker & quotas | `agent-depot` `ephemeral-scratch-v1` |

### Tier A: Read-Only OCI Toolsets

- Managed by `agent-toolset` (`catalogue-v1`).
- Tool binaries and runtimes mount read-only at tool-specific paths such as `/opt/<tool>` and `/usr/lib/jvm/...`.
- Each toolset may declare a single optional toolset-scoped `cachePath` (for example `/var/cache/<toolset>`).
- **Decision on `ToolsetSpec.CachePath`**: `ToolsetSpec.CachePath` remains a single toolset-scoped string. Multi-ecosystem shared caches (Cargo, npm, OCI, Go, pip, uv, Hugging Face, compiler caches) belong in Tier C (`/cache/...`), not in toolset specs.

### Tier B: Git Source & 3-Layer Worktrees

- Mounted at `/workspace` for the active task worktree.
- Uses the 3-layer worktree hierarchy:
  1. **Bare mirror** (`<mirrors_dir>/<org>/<repo>`): read-only canonical mirror managed by `agent-depot`.
  2. **Base checkout** (`.base/<repo>`): shared read-only reference layer refreshed from the bare mirror.
  3. **Task worktree** (`/workspace`): isolated writable checkout on a single task branch.
- Supports `bundle-uri` chains and partial-clone promisor remotes (`filter=blob:none`) to minimise clone traffic and disk use across nodes.

### Tier C: Shared Caches

- Mounted under `/cache`:
  - `/cache/cargo`: Cargo registry index and crates
  - `/cache/npm`: npm registry metadata and tarballs
  - `/cache/oci`: OCI Distribution v2 pull-through cache
  - `/cache/go/mod`, `/cache/go/build`: Go module and build caches
  - `/cache/pip`: pip wheel and HTTP cache
  - `/cache/uv`: uv package cache
  - `/cache/hf`: Hugging Face hub cache
  - `/cache/build/sccache`: shared compiler cache (sccache)
- Local Unix domain sockets for cache proxies/daemons live under `/run/ergon/cache/*.sock`.
- Tiering topology:
  - **Tier 1 (L1 local)**: node-local NVMe XFS volume for low-latency reads and writes.
  - **Tier 2 (cross-node peer/hub)**: peer-to-peer or central hub replication across cluster nodes via `agent-depot`.
  - **L2 object store**: S3-compatible bucket storage with strict **trust-domain isolation** (separate prefixes/buckets and credentials per trust domain; no cross-domain cache sharing).
- Canonical environment variables:

| Environment Variable | Canonical Value / Format |
| --- | --- |
| `CARGO_HOME` | `/cache/cargo` |
| `CARGO_REGISTRIES_CRATES_IO_PROTOCOL` | `sparse` |
| `NPM_CONFIG_CACHE` | `/cache/npm` |
| `GOMODCACHE` | `/cache/go/mod` |
| `GOCACHE` | `/cache/go/build` |
| `PIP_CACHE_DIR` | `/cache/pip` |
| `UV_CACHE_DIR` | `/cache/uv` |
| `HF_HOME` | `/cache/hf` |
| `SCCACHE_DIR` | `/cache/build/sccache` |
| `AGENT_DEPOT_URL` | Base URL of the `agent-depot` daemon |
| `AGENT_DEPOT_CACHE_URL` | Base URL for pull-through cache endpoints |
| `AGENT_DEPOT_BUILD_CACHE_URL` | Base URL for remote build-cache endpoints |

### Tier D: Bucket-Backed Stateful Artefacts & Builds

- Mounted at `/artefacts/{namespace}` for durable, versioned build outputs, evaluation artefacts, and snapshots.
- Backed by an S3-compatible object store with snapshot manifests validated against [`schemas/artefact-snapshot.schema.json`](../schemas/artefact-snapshot.schema.json).
- Canonical environment variables:

| Environment Variable | Canonical Value / Format |
| --- | --- |
| `AGENT_DEPOT_ARTEFACTS_DIR` | `/artefacts` |
| `AGENT_DEPOT_ARTEFACTS_URL` | Base URL of the artefact registry API |

- Supported access modes:
  1. **Snapshot + Migrate**: materialise an immutable snapshot (optionally chained via `parent_snapshot_id`) into a namespace directory before execution, and publish a new snapshot manifest on completion or checkpoint.
  2. **Direct Start-Up Mounted Parent Access**: mount a parent snapshot read-only at start-up so large artefact trees can be referenced without copying before writing outputs to the target namespace.

### Project-Scoped Bucket Access (`project-access-v1`)

`schemaVersion`: `agent-depot.project-access.v1`
`schema`: [`schemas/project-access-v1.schema.json`](../schemas/project-access-v1.schema.json)

Project-owned artefact namespaces use the `projects/{project_id}` prefix (and sub-namespaces `projects/{project_id}/{subpath}`). The corresponding S3 DNS-safe bucket name follows `ergon-project-{slug}` (lowercase `[a-z0-9-]`, max 63 characters, with a deterministic short SHA-256 hex suffix when normalisation or truncation is required).

Access evaluation fails closed:

- **Automatic grant (`auto_granted`)**: verified callers with a server-bound `project_id` receive automatic `read` and `edit` access to `project_owned`, `standard` namespaces matching their exact `project_id` where `require_approval` is `false`.
- **Approval gate (`requires_approval`)**: cross-project access (`projects/{other}`), non-project scopes (`shared_org`, `global_root`), `high_risk` sensitivity, `require_approval: true`, and `delete_resource` / `admin` operations always require explicit approval.
- **Hard denial (`denied`)**: unverified callers or callers without a bound `project_id` are denied by default.

HTTP evaluation is exposed at `POST /v1/contracts/project-access/evaluate`. MCP callers can inspect decisions with `project_bucket_access_check`, and project-bound Bearer tokens are enforced on `/v1/artefacts/...` and artefact MCP tools.

### Tier E: Ephemeral Scratch

- Mounted at `/scratch` on node-local XFS formatted with `reflink=1,noatime,pquota`.
- Contains the marker file `/scratch/.EPHEMERAL_SCRATCH` identifying the mount as ephemeral and reclaimable.
- Governed by [`docs/ephemeral-scratch-contract.md`](ephemeral-scratch-contract.md) and [`schemas/ephemeral-scratch-v1.schema.json`](../schemas/ephemeral-scratch-v1.schema.json).
- Reclaim runs at 75% usage (`ERGON_SCRATCH_RECLAIM_THRESHOLD_PCT=75`); XFS project soft quota is enforced at 80% (`ERGON_SCRATCH_SOFT_QUOTA_PCT=80`).

## `fixedMounts`

Container runtimes and admission policies reserve the following fixed mount paths. Toolsets, user workloads, and ad-hoc volumes must not override or shadow them:

- `/workspace`
- `/scratch`
- `/cache`
- `/artefacts`
- `/external`
- `/run/ergon/cache`

## `reservedEnv`

The following environment variable names are reserved by the storage catalogue contract. Toolsets and arbitrary user manifests must not redefine them to conflicting paths:

- `CARGO_HOME`
- `CARGO_REGISTRIES_CRATES_IO_PROTOCOL`
- `NPM_CONFIG_CACHE`
- `GOMODCACHE`
- `GOCACHE`
- `PIP_CACHE_DIR`
- `UV_CACHE_DIR`
- `HF_HOME`
- `SCCACHE_DIR`
- `AGENT_DEPOT_URL`
- `AGENT_DEPOT_CACHE_URL`
- `AGENT_DEPOT_BUILD_CACHE_URL`
- `AGENT_DEPOT_ARTEFACTS_DIR`
- `AGENT_DEPOT_ARTEFACTS_URL`
- `AGENT_SCRATCH_DIR`
- `AGENT_SCRATCH_EPHEMERAL`
- `ERGON_SCRATCH_DIR`
- `ERGON_SCRATCH_EPHEMERAL`
- `ERGON_SCRATCH_QUOTA_BYTES`
- `ERGON_SCRATCH_RECLAIM_THRESHOLD_PCT`
- `ERGON_SCRATCH_SOFT_QUOTA_PCT`
- `ERGON_SCRATCH_TTL_SECONDS`
- `FILEDECK_URL`
- `FILEDECK_TOKEN`
- `FILEDECK_TOKEN_FILE`
- `AGENT_DEPOT_EXTERNAL_MOUNTS`
- `AGENT_DEPOT_FILEDECK_URL`

## Canonical 14-Class File Lifecycle Matrix

`agent-depot` publishes a machine-readable registry of 14 storage file classes via `GET /v1/contracts/file-classes`, the `storage_file_classes_list` MCP tool (`contracts:read`), and `agent-depot contracts file-classes`.

| Class ID | Tier | Durability | Default Mount / Prefix | Writer Model | Retention Policy | Backup | Encrypted |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `reports` | `D` | `durable` | `/artefacts/reports` | `content_addressed_append` | `long_term_versioned` | Yes | No |
| `editable_docs` | `D` | `durable` | `/artefacts/docs` | `single_writer_locked` | `long_term_revisioned` | Yes | No |
| `media_generated` | `D` | `durable` | `/artefacts/media` | `content_addressed_append` | `long_term_outputs_cached_intermediates` | Yes | No |
| `model_weights` | `C` | `rebuildable` | `/cache/hf` | `multi_reader_single_warmer` | `pinned_digest_lru` | No | No |
| `downloads` | `E` | `volatile` | `/scratch/downloads` | `ephemeral_unmanaged` | `transient_ttl_promote_to_tier_c_or_d` | No | No |
| `exports` | `D` | `durable` | `/artefacts/exports` | `content_addressed_append` | `explicit_manifest_retention` | Yes | No |
| `provider_identities` | `HostInfra` | `durable` | `host-infra://provider-identities` | `single_writer_locked` | `quota_archive_policy` | Yes | Yes |
| `transcript_archive` | `D` | `durable` | `/artefacts/transcripts` | `content_addressed_append` | `encrypted_archive_reconciled` | Yes | Yes |
| `session_restore` | `D` | `durable` | `/artefacts/session-restore/objects/v1` | `content_addressed_append` | `explicit_ttl_orphan_cleanup` | Yes | Yes |
| `control_plane_state` | `HostInfra` | `durable` | `host-infra://control-plane-state` | `single_writer_locked` | `wal_backup_and_restore_drills` | Yes | Yes |
| `mirror_lfs_quarantine` | `B` | `durable` | `/workspace` | `single_writer_locked` | `fsck_no_autodelete_reachable` | Yes | No |
| `oci_layers` | `A` | `immutable` | `/opt` | `read_only` | `gc_with_emergency_headroom` | No | No |
| `filedeck_trash` | `E` | `volatile` | `/scratch/trash` | `ephemeral_unmanaged` | `age_bytes_owner_dry_run_sweep` | No | No |
| `external_drives` | `HostInfra` | `durable` | `/external/{mount_id}` | `external_managed` | `external_owner_managed` | No | No |

### External Partitions & Drives + Embedded FileDeck (`external-mounts-v1`)

`schemaVersion`: `agent-depot.external-mounts.v1`
`schema`: [`schemas/external-mounts-v1.schema.json`](../schemas/external-mounts-v1.schema.json)

External partitions and drives outside the agent filesystem (host media drives, Plex libraries, downloads, NAS/SMB/SFTP/WebDAV/SSH-mounted partitions) are first-class supported through explicit mount allowlists under `/external/{mount_id}` and `project-access-v1` write gating:

- **Supported drivers**: `filedeck_embedded` (embedded FileDeck hub or `filedeckd` REST API via `DynacomSolutions/filedeck`), `host_bind` (direct local directory/partition bind mount with canonical path confinement), `sshfs_sftp`, and `network_source`.
- **Path confinement**: `source_path` and `container_mount_path` reject relative paths, NUL bytes, and `..` traversal segments. `container_mount_path` must equal `/external/{mount_id}` or sit underneath `/external/{mount_id}/`, and must never overlap `/workspace`, `/scratch`, `/cache`, `/artefacts`, `/opt`, `/proc`, `/sys`, `/dev`, `/etc`, or `/run`.
- **Access gating**: `plan_for_caller` evaluates `project-access-v1` (`read` for `read_only` mounts, `edit` for `read_write` mounts) and returns the container environment (`AGENT_DEPOT_EXTERNAL_MOUNTS` and `FILEDECK_URL` when applicable).
- **Surfaces**:
  - HTTP: `GET /v1/external-mounts`, `POST /v1/external-mounts`, `DELETE /v1/external-mounts/{mount_id}`, `POST /v1/external-mounts/{mount_id}/plan`, `GET /v1/external-mounts/{mount_id}/ls?path=...`, `GET /v1/external-mounts/{mount_id}/stat?path=...`, and `GET /v1/external-mounts/{mount_id}/mounts`.
  - MCP: `external_mounts_list`, `external_mount_register`, `external_mount_plan`, `external_mount_ls`, and `external_mount_stat`.
  - CLI: `agent-depot external-mounts {list,register,plan,ls}`.

### Storage Inventory (`storage-inventory-v1`)

`schemaVersion`: `agent-depot.storage-inventory.v1`
`schema`: [`schemas/storage-inventory-v1.schema.json`](../schemas/storage-inventory-v1.schema.json)

`StorageInventorySnapshot` records per-node storage usage by canonical file class (`class_id`, `tier`, `owner`, `node`, `backing_store`, `used_bytes`, optional `capacity_bytes` and `object_count`, `retention_policy`, optional `rpo_seconds` and `rto_seconds`, `encrypted`, and `evidence_timestamp`). Validate snapshots via `POST /v1/contracts/inventory/validate`, which rejects unknown `class_id` values, empty required fields, and inconsistent byte counts (`used_bytes > capacity_bytes`).

### Cross-Node Transfer Manifest (`transfer-manifest-v1`)

`schemaVersion`: `agent-depot.transfer-manifest.v1`
`schema`: [`schemas/transfer-manifest-v1.schema.json`](../schemas/transfer-manifest-v1.schema.json)

`CrossNodeTransferManifest` defines integrity-verified cross-node transfers with lowercase 64-character hex `sha256`, `size_bytes`, optional `resume_token`, `conflict_policy` (`fail`, `overwrite_if_newer`, `content_addressed_dedup`, `single_writer_revision_check`), `created_at`, and `audit_actor`. Validation rejects bad digests, unknown file classes, empty node/path fields, and durable or immutable sources targeting `filedeck_trash` or `/scratch/...` paths. `external_drives` is permitted as a source or destination subject to those same integrity and lifecycle rules. Validate manifests via `POST /v1/contracts/transfer-manifest/validate` or `agent-depot contracts validate-transfer-manifest --file <path>`.

## Compatibility Contracts

The repository root [`compatibility.json`](../compatibility.json) declares published contracts and peer compatibility ranges following `agent-foundry.compatibility.v1` ([`schemas/compatibility-v1.schema.json`](../schemas/compatibility-v1.schema.json)).

| Contract | Version | Schema | Spec |
| --- | --- | --- | --- |
| `storage-catalogue-v1` | `1.0.0` | `schemas/storage-catalogue-v1.schema.json` | `docs/storage-catalogue.md` |
| `ephemeral-scratch-v1` | `1.0.0` | `schemas/ephemeral-scratch-v1.schema.json` | `docs/ephemeral-scratch-contract.md` |
| `artefact-store-v1` | `1.0.0` | `schemas/artefact-snapshot.schema.json` | `docs/storage-catalogue.md` |
| `project-access-v1` | `1.0.0` | `schemas/project-access-v1.schema.json` | `docs/storage-catalogue.md` |
| `shared-cache-v1` | `1.0.0` | `schemas/cache-stats.schema.json` | `docs/storage-catalogue.md` |
| `compatibility-v1` | `1.0.0` | `schemas/compatibility-v1.schema.json` | `docs/storage-catalogue.md` |
| `storage-inventory-v1` | `1.0.0` | `schemas/storage-inventory-v1.schema.json` | `docs/storage-catalogue.md` |
| `transfer-manifest-v1` | `1.0.0` | `schemas/transfer-manifest-v1.schema.json` | `docs/storage-catalogue.md` |
| `external-mounts-v1` | `1.0.0` | `schemas/external-mounts-v1.schema.json` | `docs/storage-catalogue.md` |

Peer repositories aligned with this manifest:

- `agent-foundry`: `compatibility-v1` (`>=0.1.0, <1.0.0`)
- `agent-toolset`: `catalogue-v1`, `compatibility-v1` (`>=0.1.0, <1.0.0`)
- `agent-resource`: `storage-mount-v1`, `project-access-v1`, `compatibility-v1` (`>=0.1.0, <1.0.0`)
- `ergon`: `storage-catalogue-v1`, `ephemeral-scratch-v1`, `project-access-v1`, `compatibility-v1` (`>=0.1.0, <1.0.0`)
