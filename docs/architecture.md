# Architecture

`agent-depot` is a Cargo workspace of four crates designed for both embedded library use and standalone multi-node daemon deployment.

## Workspace Layout

| Crate | Purpose |
| --- | --- |
| `crates/agent-depot-proto` | Protobuf definitions and `tonic-build` gRPC stubs (`DepotService`). |
| `crates/agent-depot` | Core library: config loading, domain types, forge adapters, mirror/worktree/bundle/icon/cache/artefact/scratch/external-mount/backup/LFS managers, storage catalogue and project-access evaluators, S3 client, stateless MCP core, and typed HTTP/gRPC clients. |
| `crates/agent-depot-server` | Standalone `axum` HTTP and `tonic` gRPC daemon with durable reconciler, peer sync loop, backup scheduler, and Prometheus registry. |
| `crates/agent-depot-cli` | `agent-depot` binary exposing `serve`, `status`, and `version` subcommands. |

## Core Subsystems

### 1. Forge Webhooks and Durable Reconciler

- HTTP endpoints: `POST /webhooks/github`, `POST /webhooks/gitlab`.
- Supports webhook signature verification using secret environment variables (`webhook_secret_env`) and GitHub App RS256 JWT authentication (`app_id`, `installation_id`, `private_key_env`).
- Verified events enqueue tasks onto a persistent reconciliation queue under `<data_dir>/queue`.
- The background reconciler processes queued events and executes periodic org/group discovery sweeps controlled by `sync.reconcile_interval_seconds` and `sync.reconcile_jitter_seconds`.

### 2. Bare Mirrors, 3-Layer Worktree Isolation, and Git `bundle-uri` Chains

- Mirrors API: `GET /v1/mirrors`, `POST /v1/mirrors/{org}/{repo}/sync`, `GET /v1/mirrors/{org}/{repo}/archive`.
- Worktrees API: `/v1/worktrees/...` and `POST /v1/worktrees/sweep`.
- Mirrors follow a `git-base`-compatible bare mirror layout under `storage.mirrors_dir` with 3-layer worktree isolation under `storage.worktrees_dir` using `objects/info/alternates`, relative worktree paths, and mirror GC guards.
- Bundle-URI API: `POST /v1/bundles/{org}/{repo}`, `GET /v1/bundles/{org}/{repo}/manifest`, `GET /v1/bundles/{org}/{repo}/{bundle_id}`.
- Controlled by `sync.bundles_enabled`, `sync.bundle_max_chain_length`, `sync.partial_clone` (`--filter=blob:none` promisor hydration), and `sync.bundle_uri_base_url`.

### 3. Canonical Icon Hub and Sync Topologies

- Icons API: `GET /v1/icons/manifest`, `GET`/`PUT /v1/icons/{org}`, `GET`/`PUT /v1/icons/{org}/{repo}`, `POST /v1/sync/icons`.
- Atomic local projection to `storage.icons_projection_dir` using `storage.icons_projection_template` (supports `{org}`, `{repo}`, `{key}`, `{ext}`).
- Supported `sync.mode` topologies:
  - `standalone`: local storage only, no background peer sync loop.
  - `central_hub`: authoritative hub serving manifests/blobs and refreshing local projections.
  - `central_node`: connects to `sync.hub_endpoint`; optionally pushes newer local updates when `sync.push_to_hub = true`.
  - `peer_to_peer`: reconciles icons across `sync.peers`.

### 4. Pull-Through and Cross-Node Shared Build Caches

- Cargo sparse registry: `GET /cache/cargo/index/{*path}` and crate download route.
- npm registry: `GET /cache/npm/{package}`, `GET /cache/npm/tarballs/{*path}`, and scoped packages.
- OCI Distribution Spec v2: `GET /cache/oci/v2/`, `GET /cache/oci/v2`, `GET /cache/oci/v2/{*path}` with per-registry mapping via `cache.oci.registry_mappings`.
- Cross-node shared build cache: `GET`/`HEAD`/`PUT /cache/build/{trust_domain}/{tool}/{digest}` supporting `local_only`, `peer_pull`, `object_store_l2`, and `hybrid` sharing modes under `[cache.sharing]` with strict trust-domain isolation, read-through/write-through controls, and optional Bearer token write protection (`AGENT_DEPOT_BUILD_CACHE_WRITE_TOKENS`).
- Management: `GET /v1/cache/stats`, `POST /v1/cache/evict` with optional global `cache.max_bytes` cap.

### 5. Storage Catalogue, Stateful Artefacts, Project Access, Scratch, and External Mounts

- **Storage catalogue & contracts**: `GET /v1/contracts/storage`, `GET /v1/contracts/file-classes` (14 canonical file classes), `POST /v1/contracts/inventory/validate` (`storage-inventory-v1`), `POST /v1/contracts/transfer-manifest/validate` (`transfer-manifest-v1`), and `POST /v1/contracts/validate-mounts`. See [storage-catalogue.md](storage-catalogue.md).
- **Stateful artefacts**: `GET /v1/artefacts/{namespace}`, `POST /v1/artefacts/snapshots`, `POST /v1/artefacts/mounts/resolve`, and snapshot/restore endpoints backed by the configured object store (`[artefacts]`). Supports Snapshot+Migrate and Direct Start-Up Mounted Parent Access.
- **Project-scoped bucket access (`project-access-v1`)**: `POST /v1/contracts/project-access/evaluate`. Verified callers with a server-bound `project_id` receive automatic `read` and `edit` grants to their own `projects/{project_id}` namespaces (`ergon-project-{slug}` buckets); cross-project access, `shared_org`/`global_root` scopes, `high_risk` resources, and destructive operations fail closed and require approval.
- **Ephemeral scratch contract (`ephemeral-scratch-v1`)**: `POST /v1/scratch/contract/resolve` configured via `[scratch]` and `ERGON_SCRATCH_*` / `AGENT_SCRATCH_*` environment variables. See [ephemeral-scratch-contract.md](ephemeral-scratch-contract.md).
- **External mounts & embedded FileDeck (`external-mounts-v1`)**: `GET`/`POST /v1/external-mounts`, `DELETE /v1/external-mounts/{mount_id}`, `POST /v1/external-mounts/{mount_id}/plan`, `GET /v1/external-mounts/{mount_id}/ls`, `GET /v1/external-mounts/{mount_id}/stat`, and `GET /v1/external-mounts/{mount_id}/mounts` projecting read-only external partitions/drives at `/external/{mount_id}`.

### 6. S3-Compatible Backups and Git LFS

- Backups API: `GET /v1/backups` and per-repository snapshot routes.
- Scheduled backups run when `backup.enabled = true` and `backup.interval_seconds > 0` with optional per-repo `backup.retention_count`.
- Object store supports S3-compatible endpoints with SigV4 signing (`object_store.endpoint_url`, `region`, `bucket`, `prefix`, `path_style`) and falls back to `object_store.local_dir` when no S3 endpoint is configured.
- Git LFS Batch API: `POST /lfs/{org}/{repo}/objects/batch`, `POST /lfs/{org}/{repo}/objects/verify`, and object transfer routes.

### 7. Stateless Streamable HTTP MCP

- Endpoints: `POST /mcp`, `GET /mcp/healthz`, `GET /mcp/readyz` (never issues, stores, or requires `mcp-session-id`).
- Enforces multi-layer default-deny Bearer token authentication, role checks (`read_only`, `write`, `admin`), tool allowlists, repo scope allowlists, and `project-access-v1` token-bound project isolation.
- Controlled by `[mcp]` (`enabled`, `acl_enabled`, `unauthenticated_policy`) with Bearer tokens supplied externally.

### 8. Observability and Health Probes

- `GET /healthz`: liveness and startup probe.
- `GET /readyz`: returns `200 OK` while serving and flips immediately to `503 Service Unavailable` when `SIGTERM`/`SIGINT` arrives so upstream load balancers drain connections cleanly.
- `GET /metrics`: Prometheus text exposition format (`text/plain; version=0.0.4`).
- Key metrics:
  - `agent_depot_ready`, `agent_depot_build_info`
  - `agent_depot_http_requests_total`, `agent_depot_grpc_requests_total`
  - `agent_depot_webhooks_total`, `agent_depot_webhook_verification_failures_total`
  - `agent_depot_reconcile_runs_total`
  - `agent_depot_mirrors_managed`, `agent_depot_mirror_sync_total`, `agent_depot_mirror_sync_duration_seconds`
  - `agent_depot_worktrees_active`, `agent_depot_worktree_ops_total`
  - `agent_depot_icons_stored`, `agent_depot_icon_requests_total`, `agent_depot_icon_sync_total`
  - `agent_depot_cache_requests_total`, `agent_depot_cache_stored_bytes`, `agent_depot_cache_upstream_duration_seconds`
  - `agent_depot_backups_total`
  - `agent_depot_lfs_requests_total`, `agent_depot_lfs_bytes_total`

## Ergon Client Integration

Applications in Rust can depend on the `agent-depot` crate directly:

- `DepotHttpClient`: async HTTP client for querying status and depot endpoints over HTTP.
- `DepotGrpcClient`: typed `tonic` gRPC client for `DepotService`.
- `DepotClient`: trait/abstraction for uniform client usage.

For MCP integrations, `agent-depot` exposes a stateless Streamable HTTP MCP endpoint (`POST /mcp`) guarded by default-deny ACL tokens injected via Kubernetes `Secret` / environment variables.
