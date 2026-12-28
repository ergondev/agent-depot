# Changelog

All notable changes to `agent-depot` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and `agent-depot` adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-28

First tagged release of `agent-depot`, consolidating Phases 1 through 3: event-driven Git mirroring, 3-layer worktree isolation, hub-to-node Git `bundle-uri` sync, pull-through package/OCI/build caches, S3-compatible backups and Git LFS, canonical storage catalogue, bucket-backed stateful artefacts, ephemeral scratch contract, project-scoped bucket access, and external partitions with embedded FileDeck integration.

### Added

- **Core daemon, SDK, gRPC, and CLI**: `agent-depot`, `agent-depot-proto`, `agent-depot-server`, and `agent-depot-cli` crates with zero-downtime `/readyz` drain, `/healthz`, and Prometheus `/metrics`.
- **Event-driven forge webhooks and reconciliation**: GitHub App RS256 JWT auth, GitHub/GitLab webhook signature verification, durable on-disk reconciliation queue, and periodic discovery sweeps.
- **3-layer Git worktree isolation (#14)**: Normal `.base` repository backed by `objects/info/alternates` pointing to the read-only bare mirror, task worktrees attached strictly to `.base`, `worktree.useRelativePaths = true`, and bare-mirror GC guards.
- **Hub-to-node Git `bundle-uri` chains and partial-clone promisor sync (#15)**: Base + incremental Git bundle chains, `bundle-uri` manifest endpoints, and `--filter=blob:none` partial-clone support.
- **Canonical icon hub**: Content-addressed org/repo icons, atomic local projection, and `central_hub` / `central_node` / `peer_to_peer` sync topologies.
- **Pull-through package, OCI, and cross-node build caches (#20)**: Cargo sparse registry, npm registry, OCI Distribution Spec v2 pull-through caches, plus cross-node shared build cache with peer pull and S3/HoardDB L2 object store.
- **S3-compatible archive backups and Git LFS (#10)**: Scheduled/on-demand Git archive snapshots with SigV4 S3 or local fallback, and bucket-backed Git LFS Batch API.
- **Stateless Streamable HTTP MCP server (#12)**: Optional `POST /mcp` endpoint with default-deny ACLs, typed Rust client parity, and CLI subcommands.
- **Canonical storage catalogue and compatibility manifest (#16, #22, #24)**: 14-class file lifecycle registry, `storage-catalogue-v1`, `storage-inventory-v1`, `transfer-manifest-v1`, and `agent-foundry.compatibility.v1`-aligned `compatibility.json`.
- **Bucket-backed stateful artefacts and snapshot migration (#17)**: Durable artefact namespaces, snapshot/restore migration workflows, and mounted parent access plans (`artefact-store-v1`).
- **Ephemeral scratch contract (#19)**: `ephemeral-scratch-v1` validator, mount/env/marker checks, `fixedMounts` / `reservedEnv` export, HTTP/MCP/CLI surfaces.
- **Project-scoped automatic bucket access (#21)**: `project-access-v1` granting project-scoped agents autonomous read + edit access to their own project buckets with strict cross-project isolation.
- **External partitions and embedded FileDeck integration (#23)**: `external-mounts-v1` promoting `external_drives` (`/external/{mount_id}`) with `project-access-v1` gating, path-confined `HostBind`, and embedded `FileDeckClient` REST integration.
- **Deployment and documentation (#11, #25)**: Multi-arch BuildKit `Dockerfile`, Helm chart (`deploy/charts/agent-depot/`) with Phase 2/3 config parity, public OSS hygiene gate (`./scripts/check-hygiene.sh`), and full architecture/deployment/storage documentation.
