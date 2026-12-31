<p align="center">
  <img src="./favicon.svg" alt="agent-depot icon" width="96" height="96" />
</p>

# agent-depot

Rust event-driven mirror, pull-through cache, archive backup, Git LFS, worktree, and canonical icon hub for Git repositories, packages, and OCI images.

## Capabilities

- **Event-driven forge integration**: GitHub and GitLab webhook ingestion (`/webhooks/github`, `/webhooks/gitlab`) with signature verification, GitHub App RS256 JWT installation tokens, org/group discovery, and a durable reconciliation queue with periodic sweeps and jitter.
- **3-layer Git worktree isolation and bare mirrors**: `git-base`-compatible bare mirror management (`/v1/mirrors`) and safe task worktrees (`/v1/worktrees`) using `objects/info/alternates`, relative worktree paths, and mirror GC guards over HTTP and gRPC.
- **Hub-to-node Git `bundle-uri` chains and partial-clone promisor sync**: Automatic bundle chain generation, compaction, and partial-clone (`--filter=blob:none`) mirror hydration (`/v1/bundles/{org}/{repo}...`).
- **Canonical 14-class storage catalogue, inventory, and transfer manifests**: 5-tier zero-overlap mount layout, 14-class file lifecycle registry, inventory validation (`storage-inventory-v1`), and transfer manifest validation (`transfer-manifest-v1`) under `/v1/contracts/...`.
- **Canonical icon hub**: Content-addressed org/repo icon storage (`/v1/icons`), atomic local projection for host UIs/tools, and cross-node sync in `central_hub`, `central_node`, or `peer_to_peer` topologies (`/v1/sync/icons`).
- **Pull-through package, OCI, and cross-node shared build caches**: Pluggable disk cache store with eviction (`/v1/cache/stats`, `/v1/cache/evict`), Cargo sparse registry cache (`/cache/cargo/...`), npm registry cache (`/cache/npm/...`), OCI Distribution Spec v2 pull-through cache (`/cache/oci/v2/...`), and cross-node shared build cache (`/cache/build/{trust_domain}/{tool}/{digest}`) supporting peer pull-through and S3-compatible L2 object storage with trust-domain isolation.
- **Bucket-backed stateful artefacts and project-scoped access**: Versioned artefact storage, snapshot/restore migration, and mounted parent access (`/v1/artefacts/...`), plus fail-closed project-scoped automatic read+edit bucket grants and cross-project isolation (`project-access-v1`, `/v1/contracts/project-access/evaluate`).
- **Ephemeral scratch contract**: Tier E `/scratch` contract resolution, marker file validation, and soft/hard quota thresholds (`ephemeral-scratch-v1`, `/v1/scratch/contract/resolve`).
- **External partitions, drives, and embedded FileDeck integration**: Registered external mount management and read-only directory/stat inspection (`external-mounts-v1`, `/external/{mount_id}`, `/v1/external-mounts/...`).
- **S3-compatible archive backups and Git LFS**: Scheduled and on-demand git archive snapshots backed by S3-compatible object storage (SigV4) or local filesystem fallback (`/v1/backups`), plus a bucket-backed Git LFS Batch API server (`/lfs/{org}/{repo}/objects/...`).
- **Observability and zero-downtime lifecycle**: Readiness (`/readyz`), liveness (`/healthz`), and Prometheus metrics (`/metrics`) with immediate readiness flip and graceful drain on `SIGTERM`/`SIGINT`.
- **Stateless Streamable HTTP MCP**: Exposes depot, artefact, storage contract, scratch, project-access, and external-mount operations on `POST /mcp` (`/mcp/healthz`, `/mcp/readyz`) with multi-layer default-deny Bearer token ACLs.
- **Multi-surface API**: Typed Rust library (`agent-depot` crate with `DepotHttpClient` and `DepotGrpcClient`), standalone daemon (`agent-depot-server`), gRPC (`DepotService`), and CLI (`agent-depot`).

## Quick Start

```bash
# Build and run tests
cargo test --workspace

# Start the daemon with default standalone configuration
cargo run --bin agent-depot -- serve

# Query status via HTTP or gRPC
cargo run --bin agent-depot -- status --endpoint http://127.0.0.1:8080
cargo run --bin agent-depot -- status --endpoint http://127.0.0.1:9090 --grpc
```

## Configuration

`agent-depot` loads an optional TOML configuration file (`--config <path>` or `AGENT_DEPOT_CONFIG`) and applies `AGENT_DEPOT_*` environment variable overrides.

Key environment variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `AGENT_DEPOT_NODE_ID` | `depot-local` | Node identifier within a cluster |
| `AGENT_DEPOT_HTTP_BIND` | `127.0.0.1:8080` | HTTP listener bind address |
| `AGENT_DEPOT_GRPC_BIND` | `127.0.0.1:9090` | gRPC listener bind address |
| `AGENT_DEPOT_DATA_DIR` | `/var/lib/agent-depot` | Root directory for durable state |
| `AGENT_DEPOT_SYNC_MODE` | `standalone` | `standalone`, `central_hub`, `central_node`, or `peer_to_peer` |
| `AGENT_DEPOT_HUB_ENDPOINT` | unset | Upstream hub URL (required for `central_node`) |
| `AGENT_DEPOT_PEERS` | unset | Comma-separated peer endpoints (`peer_to_peer`) |
| `AGENT_DEPOT_LOG_LEVEL` | `info` | Tracing filter directive |
| `AGENT_DEPOT_LOG_FORMAT` | `pretty` | `pretty` or `json` |
| `AGENT_DEPOT_METRICS_ENABLED` | `true` | Enable Prometheus `/metrics` endpoint |

See [docs/deployment.md](docs/deployment.md) for the complete Kubernetes Helm deployment, S3/LFS configuration, and secret injection guide.

## Container Image and Helm Chart

A multi-arch BuildKit `Dockerfile` (`linux/amd64` and `linux/arm64`) lives at the repository root, and the public Helm chart lives at `deploy/charts/agent-depot/`.

```bash
# Lint and render the Helm chart
helm lint deploy/charts/agent-depot
helm template agent-depot deploy/charts/agent-depot
```

## Repository Hygiene

Run the public OSS hygiene gate locally before opening a pull request:

```bash
./scripts/check-hygiene.sh
```

## Documentation

- [Architecture](docs/architecture.md): Crate layout, HTTP/gRPC surfaces, sync topologies, metrics, MCP, and Ergon integration.
- [Deployment](docs/deployment.md): BuildKit container builds, Helm values, zero-downtime defaults, secrets, and migration notes.
- [Storage Catalogue](docs/storage-catalogue.md): Canonical 5-tier mount layout, 14-class file lifecycle registry, inventory, transfer manifests, and `project-access-v1`.
- [Ephemeral Scratch Contract](docs/ephemeral-scratch-contract.md): Tier E `/scratch` mount options, marker file schema, quota thresholds, and reclamation rules.

## License

Dual-licensed under `Apache-2.0 OR MIT`.
