# Ephemeral Scratch Contract

`schemaVersion`: `agent-depot.ephemeral-scratch.v1`
`schema`: [`schemas/ephemeral-scratch-v1.schema.json`](../schemas/ephemeral-scratch-v1.schema.json)

`/scratch` is Tier E of the canonical storage catalogue. It provides fast, node-local, disposable workspace storage for intermediate build artefacts, unpacking, and temporary test data.

## Filesystem & Mount

- Mount path: `/scratch`
- Filesystem: XFS mounted with `reflink=1,noatime,pquota`
- Isolation: per-task directory or XFS project quota ID
- Durability: none (contents may be reclaimed at any time when thresholds or TTLs trigger, or deleted immediately when the workload exits)

## Environment Variables

| Variable | Default / Value | Meaning |
| --- | --- | --- |
| `AGENT_SCRATCH_DIR` | `/scratch` | Canonical scratch directory path (agent-generic alias) |
| `AGENT_SCRATCH_EPHEMERAL` | `1` | Signals that scratch storage is ephemeral and non-durable |
| `ERGON_SCRATCH_DIR` | `/scratch` | Canonical scratch directory path (Ergon alias) |
| `ERGON_SCRATCH_EPHEMERAL` | `1` | Signals that scratch storage is ephemeral and non-durable |
| `ERGON_SCRATCH_QUOTA_BYTES` | integer (bytes) | Hard project quota cap allocated to this scratch mount |
| `ERGON_SCRATCH_RECLAIM_THRESHOLD_PCT` | `75` | Usage percentage at which background reclamation starts |
| `ERGON_SCRATCH_SOFT_QUOTA_PCT` | `80` | XFS project soft quota percentage |
| `ERGON_SCRATCH_TTL_SECONDS` | integer (seconds) | Maximum age of unreferenced scratch entries before expiry |

## Marker File: `/scratch/.EPHEMERAL_SCRATCH`

The runtime writes a JSON marker file at `/scratch/.EPHEMERAL_SCRATCH` conforming to [`schemas/ephemeral-scratch-v1.schema.json`](../schemas/ephemeral-scratch-v1.schema.json):

```json
{
  "schemaVersion": "agent-depot.ephemeral-scratch.v1",
  "mountPath": "/scratch",
  "ephemeral": true,
  "filesystem": "xfs",
  "mountOptions": ["reflink=1", "noatime", "pquota"],
  "reclaimThresholdPct": 75,
  "softQuotaPct": 80,
  "quotaBytes": 107374182400,
  "ttlSeconds": 86400
}
```

Tools and agents must treat `/scratch/.EPHEMERAL_SCRATCH` as read-only runtime metadata and must not delete or modify it.

## Quota & Reclaim Behaviour

1. **Below 75% usage**: normal read/write operation; no proactive quota reclaim (entries older than `ttlSeconds` are still expired).
2. **At or above 75% usage (`reclaimThresholdPct`)**: the background reclaimer evicts expired entries (older than `ttlSeconds`) first, then evicts remaining entries oldest-first until usage drops below `reclaimThresholdPct`, while always preserving `.EPHEMERAL_SCRATCH`.
3. **At or above 80% usage (`softQuotaPct`)**: soft quota warnings are logged and `agent_depot_scratch_soft_quota_exceeded` is set to `1`. Workloads should release temporary files promptly to avoid hitting the hard quota.
4. **At 100% (`quotaBytes`)**: writes fail with `EDQUOT` / `ENOSPC`.

### Daemon Control & Metrics

The background reclaim daemon is disabled by default (`reclaim_enabled = false`) and requires a regular (non-symlink) marker file (`.EPHEMERAL_SCRATCH` by default) in `mount_path` before deleting any entry.

- `GET /v1/scratch/reclaim/status`: returns active thresholds, interval, and the latest reclaim report.
- `POST /v1/scratch/reclaim`: triggers an immediate reclaim pass and returns its report. Requires `reclaim_enabled = true` and a configured Bearer token with `admin` role or the `depot_scratch_reclaim` tool permission. Returns `409 Conflict` if another sweep is already running.
- Prometheus/VictoriaMetrics telemetry on `/metrics`:
  - `agent_depot_scratch_used_bytes`
  - `agent_depot_scratch_quota_bytes`
  - `agent_depot_scratch_usage_ratio`
  - `agent_depot_scratch_soft_quota_exceeded`
  - `agent_depot_scratch_reclaim_runs_total{trigger,result}`
  - `agent_depot_scratch_evicted_entries_total{reason}`
  - `agent_depot_scratch_evicted_bytes_total{reason}`

## Agent Obligations

- Never store durable state, secrets, source-of-truth repositories, or final build artefacts in `/scratch`.
- Persist durable outputs to Tier D (`/artefacts/{namespace}`), committed code to Tier B (`/workspace`), and rebuildable tool caches to Tier C (`/cache/...`).
- Assume any file in `/scratch` can disappear across pod restarts, node rescheduling, TTL expiry, or quota reclamation.
- Clean up large intermediate directories under `/scratch` when a task finishes where practical.
