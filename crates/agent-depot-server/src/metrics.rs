use prometheus::{
    Encoder, Gauge, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec,
    Opts, Registry, TextEncoder,
};

/// Prometheus / VictoriaMetrics metrics registry for an `agent-depot` node.
#[derive(Clone)]
pub struct Metrics {
    registry: Registry,
    http_requests_total: IntCounterVec,
    grpc_requests_total: IntCounterVec,
    webhooks_total: IntCounterVec,
    webhook_verification_failures_total: IntCounterVec,
    reconcile_runs_total: IntCounterVec,
    icons_stored: IntGauge,
    icon_requests_total: IntCounterVec,
    icon_sync_total: IntCounterVec,
    ready: IntGauge,
    #[allow(dead_code)]
    build_info: IntGaugeVec,
    mirror_sync_total: IntCounterVec,
    mirror_sync_duration_seconds: HistogramVec,
    mirrors_managed: IntGauge,
    cache_requests_total: IntCounterVec,
    cache_stored_bytes: IntGauge,
    cache_upstream_duration_seconds: HistogramVec,
    cache_tier_hits_total: IntCounterVec,
    cache_cross_node_bytes_total: IntCounterVec,
    backups_total: IntCounterVec,
    lfs_requests_total: IntCounterVec,
    lfs_bytes_total: IntCounterVec,
    worktrees_active: IntGauge,
    worktree_ops_total: IntCounterVec,
    mcp_requests_total: IntCounterVec,
    bundles_generated_total: IntCounterVec,
    bundle_bytes_total: IntCounter,
    artefact_ops_total: IntCounterVec,
    artefact_bytes_total: IntCounterVec,
    artefact_snapshots_total: IntCounterVec,
    scratch_used_bytes: IntGauge,
    scratch_quota_bytes: IntGauge,
    scratch_usage_ratio: Gauge,
    scratch_soft_quota_exceeded: IntGauge,
    scratch_reclaim_runs_total: IntCounterVec,
    scratch_evicted_entries_total: IntCounterVec,
    scratch_evicted_bytes_total: IntCounterVec,
}

impl Metrics {
    /// Construct and register all core daemon metrics.
    pub fn new(node_id: &str, version: &str, sync_mode: &str) -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        let http_requests_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_http_requests_total",
                "Total number of HTTP requests handled by agent-depot",
            ),
            &["method", "path", "status"],
        )?;
        registry.register(Box::new(http_requests_total.clone()))?;

        let grpc_requests_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_grpc_requests_total",
                "Total number of gRPC requests handled by agent-depot",
            ),
            &["method", "code"],
        )?;
        registry.register(Box::new(grpc_requests_total.clone()))?;

        let webhooks_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_webhooks_total",
                "Total number of verified webhooks received by agent-depot",
            ),
            &["forge", "event"],
        )?;
        registry.register(Box::new(webhooks_total.clone()))?;

        let webhook_verification_failures_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_webhook_verification_failures_total",
                "Total number of webhook verification failures",
            ),
            &["forge", "reason"],
        )?;
        registry.register(Box::new(webhook_verification_failures_total.clone()))?;

        let reconcile_runs_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_reconcile_runs_total",
                "Total number of reconciliation runs executed by agent-depot",
            ),
            &["trigger", "result"],
        )?;
        registry.register(Box::new(reconcile_runs_total.clone()))?;

        let icons_stored = IntGauge::new(
            "agent_depot_icons_stored",
            "Number of canonical icons currently stored on this agent-depot node",
        )?;
        registry.register(Box::new(icons_stored.clone()))?;

        let icon_requests_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_icon_requests_total",
                "Total number of icon requests handled by agent-depot",
            ),
            &["operation", "result"],
        )?;
        registry.register(Box::new(icon_requests_total.clone()))?;

        let icon_sync_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_icon_sync_total",
                "Total number of cross-node icon sync operations",
            ),
            &["mode", "direction", "result"],
        )?;
        registry.register(Box::new(icon_sync_total.clone()))?;

        let ready = IntGauge::new(
            "agent_depot_ready",
            "Readiness state of the agent-depot node (1 = ready, 0 = not ready or draining)",
        )?;
        registry.register(Box::new(ready.clone()))?;

        let build_info = IntGaugeVec::new(
            Opts::new(
                "agent_depot_build_info",
                "Build and node identity information for agent-depot",
            ),
            &["node_id", "version", "sync_mode"],
        )?;
        registry.register(Box::new(build_info.clone()))?;
        build_info
            .with_label_values(&[node_id, version, sync_mode])
            .set(1);

        let mirror_sync_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_mirror_sync_total",
                "Total number of git mirror sync operations by org, repo, and result",
            ),
            &["org", "repo", "result"],
        )?;
        registry.register(Box::new(mirror_sync_total.clone()))?;

        let mirror_sync_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "agent_depot_mirror_sync_duration_seconds",
                "Duration of git mirror sync operations in seconds",
            ),
            &["org", "repo"],
        )?;
        registry.register(Box::new(mirror_sync_duration_seconds.clone()))?;

        let mirrors_managed = IntGauge::new(
            "agent_depot_mirrors_managed",
            "Current number of git mirrors managed by this agent-depot node",
        )?;
        registry.register(Box::new(mirrors_managed.clone()))?;

        let cache_requests_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_cache_requests_total",
                "Total number of pull-through cache requests by ecosystem and result",
            ),
            &["ecosystem", "result"],
        )?;
        registry.register(Box::new(cache_requests_total.clone()))?;

        let cache_stored_bytes = IntGauge::new(
            "agent_depot_cache_stored_bytes",
            "Total unique bytes currently stored in the pull-through disk cache",
        )?;
        registry.register(Box::new(cache_stored_bytes.clone()))?;

        let cache_upstream_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "agent_depot_cache_upstream_duration_seconds",
                "Duration of upstream pull-through cache fetches in seconds",
            ),
            &["ecosystem"],
        )?;
        registry.register(Box::new(cache_upstream_duration_seconds.clone()))?;

        let cache_tier_hits_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_cache_tier_hits_total",
                "Total number of cache hits by ecosystem and serving tier",
            ),
            &["ecosystem", "tier"],
        )?;
        registry.register(Box::new(cache_tier_hits_total.clone()))?;

        let cache_cross_node_bytes_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_cache_cross_node_bytes_total",
                "Total bytes transferred across nodes for shared build cache by direction",
            ),
            &["direction"],
        )?;
        registry.register(Box::new(cache_cross_node_bytes_total.clone()))?;

        let backups_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_backups_total",
                "Total number of git archive backup operations by trigger and result",
            ),
            &["trigger", "result"],
        )?;
        registry.register(Box::new(backups_total.clone()))?;

        let lfs_requests_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_lfs_requests_total",
                "Total number of Git LFS requests by operation and result",
            ),
            &["operation", "result"],
        )?;
        registry.register(Box::new(lfs_requests_total.clone()))?;

        let lfs_bytes_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_lfs_bytes_total",
                "Total number of Git LFS object bytes transferred by direction",
            ),
            &["direction"],
        )?;
        registry.register(Box::new(lfs_bytes_total.clone()))?;

        let worktrees_active = IntGauge::new(
            "agent_depot_worktrees_active",
            "Current number of active task worktrees managed by this agent-depot node",
        )?;
        registry.register(Box::new(worktrees_active.clone()))?;

        let worktree_ops_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_worktree_ops_total",
                "Total number of task worktree lifecycle operations by operation and result",
            ),
            &["operation", "result"],
        )?;
        registry.register(Box::new(worktree_ops_total.clone()))?;

        let mcp_requests_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_mcp_requests_total",
                "Total number of stateless MCP requests handled by agent-depot",
            ),
            &["method", "tool", "result"],
        )?;
        registry.register(Box::new(mcp_requests_total.clone()))?;

        let bundles_generated_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_bundles_generated_total",
                "Total number of Git bundles generated by kind and result",
            ),
            &["kind", "result"],
        )?;
        registry.register(Box::new(bundles_generated_total.clone()))?;

        let bundle_bytes_total = IntCounter::new(
            "agent_depot_bundle_bytes_total",
            "Total bytes of Git bundles generated and uploaded",
        )?;
        registry.register(Box::new(bundle_bytes_total.clone()))?;

        let artefact_ops_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_artefact_ops_total",
                "Total number of stateful artefact operations by op and result",
            ),
            &["op", "result"],
        )?;
        registry.register(Box::new(artefact_ops_total.clone()))?;

        let artefact_bytes_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_artefact_bytes_total",
                "Total number of artefact bytes transferred by op",
            ),
            &["op"],
        )?;
        registry.register(Box::new(artefact_bytes_total.clone()))?;

        let artefact_snapshots_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_artefact_snapshots_total",
                "Total number of artefact snapshot operations by op",
            ),
            &["op"],
        )?;
        registry.register(Box::new(artefact_snapshots_total.clone()))?;

        let scratch_used_bytes = IntGauge::new(
            "agent_depot_scratch_used_bytes",
            "Current total bytes stored under the ephemeral scratch mount path",
        )?;
        registry.register(Box::new(scratch_used_bytes.clone()))?;

        let scratch_quota_bytes = IntGauge::new(
            "agent_depot_scratch_quota_bytes",
            "Configured hard quota in bytes for the ephemeral scratch mount path",
        )?;
        registry.register(Box::new(scratch_quota_bytes.clone()))?;

        let scratch_usage_ratio = Gauge::new(
            "agent_depot_scratch_usage_ratio",
            "Current scratch usage ratio (used_bytes / quota_bytes)",
        )?;
        registry.register(Box::new(scratch_usage_ratio.clone()))?;

        let scratch_soft_quota_exceeded = IntGauge::new(
            "agent_depot_scratch_soft_quota_exceeded",
            "Whether scratch usage is at or above the soft quota percentage (1 = exceeded, 0 = ok)",
        )?;
        registry.register(Box::new(scratch_soft_quota_exceeded.clone()))?;

        let scratch_reclaim_runs_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_scratch_reclaim_runs_total",
                "Total number of scratch reclamation passes by trigger and result",
            ),
            &["trigger", "result"],
        )?;
        registry.register(Box::new(scratch_reclaim_runs_total.clone()))?;

        let scratch_evicted_entries_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_scratch_evicted_entries_total",
                "Total number of scratch entries evicted by reason (ttl or quota)",
            ),
            &["reason"],
        )?;
        registry.register(Box::new(scratch_evicted_entries_total.clone()))?;

        let scratch_evicted_bytes_total = IntCounterVec::new(
            Opts::new(
                "agent_depot_scratch_evicted_bytes_total",
                "Total bytes reclaimed from scratch by reason (ttl or quota)",
            ),
            &["reason"],
        )?;
        registry.register(Box::new(scratch_evicted_bytes_total.clone()))?;

        Ok(Self {
            registry,
            http_requests_total,
            grpc_requests_total,
            webhooks_total,
            webhook_verification_failures_total,
            reconcile_runs_total,
            icons_stored,
            icon_requests_total,
            icon_sync_total,
            ready,
            build_info,
            mirror_sync_total,
            mirror_sync_duration_seconds,
            mirrors_managed,
            cache_requests_total,
            cache_stored_bytes,
            cache_upstream_duration_seconds,
            cache_tier_hits_total,
            cache_cross_node_bytes_total,
            backups_total,
            lfs_requests_total,
            lfs_bytes_total,
            worktrees_active,
            worktree_ops_total,
            mcp_requests_total,
            bundles_generated_total,
            bundle_bytes_total,
            artefact_ops_total,
            artefact_bytes_total,
            artefact_snapshots_total,
            scratch_used_bytes,
            scratch_quota_bytes,
            scratch_usage_ratio,
            scratch_soft_quota_exceeded,
            scratch_reclaim_runs_total,
            scratch_evicted_entries_total,
            scratch_evicted_bytes_total,
        })
    }

    /// Update the readiness gauge.
    pub fn set_ready(&self, is_ready: bool) {
        self.ready.set(i64::from(is_ready));
    }

    /// Increment the HTTP request counter.
    pub fn record_http_request(&self, method: &str, path: &str, status: u16) {
        let status_str = status.to_string();
        self.http_requests_total
            .with_label_values(&[method, path, &status_str])
            .inc();
    }

    /// Increment the gRPC request counter.
    pub fn record_grpc_request(&self, method: &str, code: &str) {
        self.grpc_requests_total
            .with_label_values(&[method, code])
            .inc();
    }

    /// Record a mirror sync completion (success or error) and its elapsed duration.
    pub fn record_mirror_sync(&self, org: &str, repo: &str, success: bool, duration_seconds: f64) {
        let result = if success { "success" } else { "error" };
        self.mirror_sync_total
            .with_label_values(&[org, repo, result])
            .inc();
        self.mirror_sync_duration_seconds
            .with_label_values(&[org, repo])
            .observe(duration_seconds);
    }

    /// Update the count of managed git mirrors.
    pub fn set_mirrors_managed(&self, count: usize) {
        self.mirrors_managed.set(count as i64);
    }

    /// Increment the verified webhook counter.
    pub fn record_webhook(&self, forge: &str, event: &str) {
        self.webhooks_total.with_label_values(&[forge, event]).inc();
    }

    /// Increment the webhook verification failure counter.
    pub fn record_webhook_verification_failure(&self, forge: &str, reason: &str) {
        self.webhook_verification_failures_total
            .with_label_values(&[forge, reason])
            .inc();
    }

    /// Increment the reconciliation run counter.
    pub fn record_reconcile_run(&self, trigger: &str, result: &str) {
        self.reconcile_runs_total
            .with_label_values(&[trigger, result])
            .inc();
    }

    /// Update the gauge of canonical icons currently stored.
    pub fn set_icons_stored(&self, count: usize) {
        self.icons_stored.set(count as i64);
    }

    /// Increment the icon request counter.
    pub fn record_icon_request(&self, operation: &str, result: &str) {
        self.icon_requests_total
            .with_label_values(&[operation, result])
            .inc();
    }

    /// Increment the cross-node icon sync counter.
    pub fn record_icon_sync(&self, mode: &str, direction: &str, result: &str) {
        self.icon_sync_total
            .with_label_values(&[mode, direction, result])
            .inc();
    }

    /// Increment the pull-through cache request counter.
    pub fn record_cache_request(&self, ecosystem: &str, result: &str) {
        self.cache_requests_total
            .with_label_values(&[ecosystem, result])
            .inc();
    }

    /// Update the gauge tracking unique bytes stored in the pull-through cache.
    pub fn set_cache_stored_bytes(&self, bytes: u64) {
        self.cache_stored_bytes
            .set(i64::try_from(bytes).unwrap_or(i64::MAX));
    }

    /// Observe an upstream pull-through cache fetch duration in seconds.
    pub fn observe_cache_upstream_duration(&self, ecosystem: &str, duration_seconds: f64) {
        self.cache_upstream_duration_seconds
            .with_label_values(&[ecosystem])
            .observe(duration_seconds);
    }

    /// Increment the tiered cache hit counter for `ecosystem` and `tier`.
    pub fn record_cache_tier_hit(&self, ecosystem: &str, tier: &str) {
        self.cache_tier_hits_total
            .with_label_values(&[ecosystem, tier])
            .inc();
    }

    /// Add cross-node shared cache bytes transferred for `direction` (`rx` or `tx`).
    pub fn record_cache_cross_node_bytes(&self, direction: &str, bytes: u64) {
        if bytes > 0 {
            self.cache_cross_node_bytes_total
                .with_label_values(&[direction])
                .inc_by(bytes);
        }
    }

    /// Increment the git archive backup counter.
    pub fn record_backup(&self, trigger: &str, result: &str) {
        self.backups_total
            .with_label_values(&[trigger, result])
            .inc();
    }

    /// Increment the Git LFS request counter.
    pub fn record_lfs_request(&self, operation: &str, result: &str) {
        self.lfs_requests_total
            .with_label_values(&[operation, result])
            .inc();
    }

    /// Add transferred Git LFS object bytes for `direction` (`upload` or `download`).
    pub fn record_lfs_bytes(&self, direction: &str, bytes: u64) {
        self.lfs_bytes_total
            .with_label_values(&[direction])
            .inc_by(bytes);
    }

    /// Update the gauge tracking active task worktrees.
    pub fn set_worktrees_active(&self, count: usize) {
        self.worktrees_active.set(count as i64);
    }

    /// Increment the worktree lifecycle operation counter.
    pub fn record_worktree_op(&self, operation: &str, result: &str) {
        self.worktree_ops_total
            .with_label_values(&[operation, result])
            .inc();
    }

    /// Increment the stateless MCP request counter.
    pub fn record_mcp_request(&self, method: &str, tool: &str, result: &str) {
        self.mcp_requests_total
            .with_label_values(&[method, tool, result])
            .inc();
    }

    /// Record a Git bundle generation event and its byte size.
    pub fn record_bundle_generated(&self, kind: &str, result: &str, bytes: u64) {
        self.bundles_generated_total
            .with_label_values(&[kind, result])
            .inc();
        if bytes > 0 {
            self.bundle_bytes_total.inc_by(bytes);
        }
    }

    /// Increment the artefact operation counter.
    pub fn record_artefact_op(&self, op: &str, result: &str) {
        self.artefact_ops_total
            .with_label_values(&[op, result])
            .inc();
    }

    /// Add transferred artefact bytes for `op`.
    pub fn record_artefact_bytes(&self, op: &str, bytes: u64) {
        if bytes > 0 {
            self.artefact_bytes_total
                .with_label_values(&[op])
                .inc_by(bytes);
        }
    }

    /// Increment the artefact snapshot operation counter.
    pub fn record_artefact_snapshot(&self, op: &str) {
        self.artefact_snapshots_total.with_label_values(&[op]).inc();
    }

    /// Update scratch usage, quota, ratio, and soft-quota warning gauges.
    pub fn set_scratch_usage(
        &self,
        used_bytes: u64,
        quota_bytes: u64,
        usage_ratio: f64,
        soft_quota_exceeded: bool,
    ) {
        self.scratch_used_bytes
            .set(i64::try_from(used_bytes).unwrap_or(i64::MAX));
        self.scratch_quota_bytes
            .set(i64::try_from(quota_bytes).unwrap_or(i64::MAX));
        self.scratch_usage_ratio.set(usage_ratio);
        self.scratch_soft_quota_exceeded
            .set(i64::from(soft_quota_exceeded));
    }

    /// Increment the scratch reclamation pass counter.
    pub fn record_scratch_reclaim_run(&self, trigger: &str, result: &str) {
        self.scratch_reclaim_runs_total
            .with_label_values(&[trigger, result])
            .inc();
    }

    /// Record scratch entries and bytes evicted for `reason` (`ttl` or `quota`).
    pub fn record_scratch_eviction(&self, reason: &str, entries: u64, bytes: u64) {
        if entries > 0 {
            self.scratch_evicted_entries_total
                .with_label_values(&[reason])
                .inc_by(entries);
        }
        if bytes > 0 {
            self.scratch_evicted_bytes_total
                .with_label_values(&[reason])
                .inc_by(bytes);
        }
    }
    /// Encode all registered metrics in Prometheus text exposition format.
    pub fn render_text(&self) -> Result<String, prometheus::Error> {
        let encoder = TextEncoder::new();
        let metric_families = self.registry.gather();
        let mut buffer = Vec::new();
        encoder.encode(&metric_families, &mut buffer)?;
        Ok(String::from_utf8_lossy(&buffer).into_owned())
    }
}
