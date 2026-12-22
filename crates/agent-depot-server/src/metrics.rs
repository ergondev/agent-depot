use prometheus::{Encoder, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry, TextEncoder};

/// Prometheus / VictoriaMetrics metrics registry for an `agent-depot` node.
#[derive(Clone)]
pub struct Metrics {
    registry: Registry,
    http_requests_total: IntCounterVec,
    grpc_requests_total: IntCounterVec,
    ready: IntGauge,
    #[allow(dead_code)]
    build_info: IntGaugeVec,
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

        Ok(Self {
            registry,
            http_requests_total,
            grpc_requests_total,
            ready,
            build_info,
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

    /// Encode all registered metrics in Prometheus text exposition format.
    pub fn render_text(&self) -> Result<String, prometheus::Error> {
        let encoder = TextEncoder::new();
        let metric_families = self.registry.gather();
        let mut buffer = Vec::new();
        encoder.encode(&metric_families, &mut buffer)?;
        Ok(String::from_utf8_lossy(&buffer).into_owned())
    }
}
