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

1. **Below 75% usage**: normal read/write operation; no proactive reclaim.
2. **At or above 75% usage (`reclaimThresholdPct`)**: the node reclaimer evicts expired entries (older than `ttlSeconds`) and unreferenced temporary directories, oldest first.
3. **At or above 80% usage (`softQuotaPct`)**: XFS project soft quota warnings trigger and the grace timer begins. Workloads should release temporary files promptly to avoid hitting the hard quota.
4. **At 100% (`quotaBytes`)**: writes fail with `EDQUOT` / `ENOSPC`.

## Agent Obligations

- Never store durable state, secrets, source-of-truth repositories, or final build artefacts in `/scratch`.
- Persist durable outputs to Tier D (`/artefacts/{namespace}`), committed code to Tier B (`/workspace`), and rebuildable tool caches to Tier C (`/cache/...`).
- Assume any file in `/scratch` can disappear across pod restarts, node rescheduling, TTL expiry, or quota reclamation.
- Clean up large intermediate directories under `/scratch` when a task finishes where practical.
