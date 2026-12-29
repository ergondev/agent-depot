# Deployment Guide

This guide covers building the multi-arch container image, deploying `agent-depot` with Helm on Kubernetes, injecting secrets safely, and migrating from standalone setups.

## Multi-Arch BuildKit Container Build

The root `Dockerfile` uses BuildKit cache mounts and supports `linux/amd64` and `linux/arm64`.

```bash
docker buildx build \
  --platform linux/amd64,linux/arm64 \
  -t ghcr.io/ergondev/agent-depot:0.1.0 \
  .
```

Container runtime guarantees:

- Non-root user (`10001:10001`) with `/sbin/nologin`.
- `tini` as PID 1 forwarding `SIGTERM`/`SIGINT` for graceful request drain.
- Includes `ca-certificates` and `git` on `debian:bookworm-slim`.
- Exposes HTTP `8080` and gRPC `9090` (with optional dedicated MCP port configured at runtime).
- Default environment uses JSON structured logs (`AGENT_DEPOT_LOG_FORMAT=json`) and enables `/metrics`.

## Kubernetes Helm Chart

Chart path: `deploy/charts/agent-depot/`

### Default Install

```bash
helm upgrade --install agent-depot deploy/charts/agent-depot \
  --namespace agent-depot \
  --create-namespace
```

### Zero-Downtime Defaults

The chart ships with production-safe lifecycle settings out of the box:

- `strategy.rollingUpdate`: `maxUnavailable: 0`, `maxSurge: 1`.
- `startupProbe`: `GET /healthz`.
- `livenessProbe`: `GET /healthz`.
- `readinessProbe`: `GET /readyz`.
- `terminationGracePeriodSeconds: 30` paired with a `preStop` `sleep 5` hook so Kubernetes removes the pod from Endpoints before the daemon starts draining.
- Hardened security context: `runAsNonRoot: true`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`.
- Writable mounts for `/var/lib/agent-depot` (PVC or `emptyDir`) and `/tmp` (`emptyDir`).

### Persistence

Enable a PersistentVolumeClaim for mirrors, worktrees, icons, cache artifacts, and the durable reconciliation queue:

```yaml
persistence:
  enabled: true
  storageClass: ""
  size: 100Gi
```

### Immutable Image Pinning and Optional `/scratch` Mount

Pin an immutable image digest (overrides `image.tag`) and optionally mount `/scratch` for the background TTL & quota reclamation daemon:

```yaml
image:
  repository: ghcr.io/ergondev/agent-depot
  digest: sha256:<published-digest>

scratchMount:
  enabled: true
  mountPath: /scratch
  # Leave existingClaim empty to use hostPath (if set) or emptyDir.
  existingClaim: ""
  hostPath: ""
  sizeLimit: 10Gi
```

### Secrets Injection

Never place credentials in `values.yaml` or ConfigMaps. Create a Kubernetes `Secret` externally and reference it via `secrets.existingSecret`:

```yaml
secrets:
  existingSecret: agent-depot-secrets
  env:
    GITHUB_TOKEN: github-token
    GITHUB_WEBHOOK_SECRET: github-webhook-secret
    GITHUB_APP_PRIVATE_KEY: github-app-private-key
    GITLAB_WEBHOOK_SECRET: gitlab-webhook-secret
    AGENT_DEPOT_S3_ACCESS_KEY_ID: s3-access-key-id
    AGENT_DEPOT_S3_SECRET_ACCESS_KEY: s3-secret-access-key
    AGENT_DEPOT_MCP_TOKENS: mcp-tokens
```

### Observability

Pod annotations enable standard Prometheus scraping on `/metrics` (port `8080`). To create a Prometheus Operator `ServiceMonitor`:

```yaml
serviceMonitor:
  enabled: true
  interval: 30s
  scrapeTimeout: 10s
  path: /metrics
```

### Optional Hardening Resources

```yaml
networkPolicy:
  enabled: true
  ingress: []
  egress: []

podDisruptionBudget:
  enabled: true
  minAvailable: 1
```

### Phase 2/3 Storage, Cache, and Sync Values

The Helm chart renders the full Phase 2/3 `config.toml` surface into the release `ConfigMap`:

```yaml
config:
  sync:
    mode: central_node
    hubEndpoint: http://depot-hub:9090
    bundlesEnabled: true
    bundleMaxChainLength: 5
    partialClone: true
    bundleUriBaseUrl: ""
  cache:
    sharing:
      mode: hybrid # local_only | peer_pull | object_store_l2 | hybrid
      trustDomain: default
      peerEndpoints: []
      hubEndpoint: ""
      objectStorePrefix: cache
      readThrough: true
      writeThrough: true
      peerTimeoutMs: 2500
      buildCacheAllowWrites: false
  backup:
    enabled: false
    intervalSeconds: 0
    defaultRef: HEAD
    retentionCount: null
  artefacts:
    enabled: true
    prefix: artefacts
    defaultMountRoot: /artefacts
    maxObjectBytes: 536870912
    projectAccess:
      overrides: []
  scratch:
    mountPath: /scratch
    markerFilename: .EPHEMERAL_SCRATCH
    defaultQuotaBytes: 10737418240
    reclaimThresholdPct: 75
    softQuotaPct: 80
    defaultTtlSeconds: 86400
    reclaimEnabled: false
    reclaimIntervalSeconds: 60
  mcp:
    enabled: true
    aclEnabled: true
    unauthenticatedPolicy:
      principal: anonymous
      role: read_only
      allowedTools: []
      allowedRepos: []
```

Keep all credentials and tokens out of `values.yaml`. Supply build-cache write tokens (`AGENT_DEPOT_BUILD_CACHE_WRITE_TOKENS`), S3 credentials (`AGENT_DEPOT_S3_ACCESS_KEY_ID`, `AGENT_DEPOT_S3_SECRET_ACCESS_KEY`), and MCP tokens (`AGENT_DEPOT_MCP_TOKENS`) via `secrets.existingSecret`.

### Optional MCP Configuration

```yaml
mcp:
  enabled: true
  path: /mcp
  # Set > 0 to bind MCP on a dedicated listener and Service port.
  separatePort: 8081
```

## Migration Notes

When migrating an existing standalone mirror directory to `agent-depot`:

1. Mount or copy the existing bare mirrors into `storage.mirrors_dir` (`/var/lib/agent-depot/mirrors` by default) and ensure ownership matches UID/GID `10001:10001`.
2. Start `agent-depot` in `standalone` mode first to verify `/readyz` and `/v1/mirrors`.
3. Configure `forges` entries and webhook secrets to switch from polling scripts to event-driven reconciliation.
4. For multi-node setups, promote one node to `central_hub` and configure worker nodes as `central_node` with `sync.hub_endpoint`, or use `peer_to_peer` with `sync.peers`.
5. Validate the repository remains free of private defaults before publishing changes by running `./scripts/check-hygiene.sh`.
