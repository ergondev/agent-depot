//! Background Tokio TTL & quota high-watermark reclamation daemon and HTTP
//! status/manual-trigger endpoints for `/scratch`.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use agent_depot::{ScratchConfig, ScratchReclaimReport, reclaim_scratch};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, watch};
use tracing::{debug, info, warn};

use crate::metrics::Metrics;
use crate::state::AppState;

/// Response envelope for `GET /v1/scratch/reclaim/status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScratchReclaimStatusResponse {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub mount_path: String,
    pub quota_bytes: u64,
    pub reclaim_threshold_pct: u8,
    pub soft_quota_pct: u8,
    pub default_ttl_seconds: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_report: Option<ScratchReclaimReport>,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// Build the HTTP sub-router for scratch reclamation status and manual trigger endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/v1/scratch/reclaim/status",
            get(get_scratch_reclaim_status_http),
        )
        .route("/v1/scratch/reclaim", post(trigger_scratch_reclaim_http))
}

async fn get_scratch_reclaim_status_http(State(state): State<AppState>) -> impl IntoResponse {
    let cfg = &state.config().scratch;
    let last_report = state.last_scratch_reclaim_report().await;
    (
        StatusCode::OK,
        Json(ScratchReclaimStatusResponse {
            enabled: cfg.reclaim_enabled && cfg.reclaim_interval_seconds > 0,
            interval_seconds: cfg.reclaim_interval_seconds,
            mount_path: cfg.mount_path.display().to_string(),
            quota_bytes: cfg.default_quota_bytes,
            reclaim_threshold_pct: cfg.reclaim_threshold_pct,
            soft_quota_pct: cfg.soft_quota_pct,
            default_ttl_seconds: cfg.default_ttl_seconds,
            last_report,
        }),
    )
}

async fn trigger_scratch_reclaim_http(State(state): State<AppState>) -> Response {
    let cfg = state.config().scratch.clone();
    let metrics = state.metrics().clone();
    match run_reclaim_blocking(cfg, metrics, "manual").await {
        Ok(report) => {
            state.set_last_scratch_reclaim_report(report.clone()).await;
            (StatusCode::OK, Json(report)).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorBody {
                error: err.to_string(),
            }),
        )
            .into_response(),
    }
}

/// Background worker that runs periodic TTL + quota high-watermark reclamation
/// sweeps on `config.mount_path` until `shutdown_rx` becomes `true`.
pub struct ScratchReclaimScheduler {
    config: ScratchConfig,
    metrics: Metrics,
    last_report: Arc<RwLock<Option<ScratchReclaimReport>>>,
}

impl ScratchReclaimScheduler {
    /// Construct a new [`ScratchReclaimScheduler`].
    pub fn new(
        config: ScratchConfig,
        metrics: Metrics,
        last_report: Arc<RwLock<Option<ScratchReclaimReport>>>,
    ) -> Self {
        Self {
            config,
            metrics,
            last_report,
        }
    }

    /// Run scheduled scratch reclamation sweeps until `shutdown_rx` fires.
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) {
        if !self.config.reclaim_enabled || self.config.reclaim_interval_seconds == 0 {
            debug!("background scratch reclaim daemon disabled");
            let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
            return;
        }

        let interval = Duration::from_secs(self.config.reclaim_interval_seconds.max(1));
        info!(
            mount_path = %self.config.mount_path.display(),
            interval_secs = interval.as_secs(),
            quota_bytes = self.config.default_quota_bytes,
            reclaim_threshold_pct = self.config.reclaim_threshold_pct,
            soft_quota_pct = self.config.soft_quota_pct,
            ttl_seconds = self.config.default_ttl_seconds,
            "background scratch reclaim daemon started"
        );

        // Perform an initial sweep at startup so stale entries are cleared promptly.
        self.run_once().await;

        let timer = tokio::time::sleep(interval);
        tokio::pin!(timer);

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            tokio::select! {
                biased;

                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                () = &mut timer => {
                    self.run_once().await;
                    timer.as_mut().reset(tokio::time::Instant::now() + interval);
                }
            }
        }

        info!("background scratch reclaim daemon stopped cleanly");
    }

    async fn run_once(&self) {
        if let Ok(report) =
            run_reclaim_blocking(self.config.clone(), self.metrics.clone(), "scheduled").await
        {
            *self.last_report.write().await = Some(report);
        }
    }
}

async fn run_reclaim_blocking(
    config: ScratchConfig,
    metrics: Metrics,
    trigger: &'static str,
) -> agent_depot::Result<ScratchReclaimReport> {
    let mount_path = config.mount_path.display().to_string();
    let res = tokio::task::spawn_blocking(move || reclaim_scratch(&config, SystemTime::now()))
        .await
        .map_err(|e| {
            agent_depot::DepotError::Internal(format!("scratch reclaim task failed: {e}"))
        })?;

    match res {
        Ok(report) => {
            if report.skipped {
                metrics.record_scratch_reclaim_run(trigger, "skipped");
                debug!(
                    mount_path = %mount_path,
                    reason = report.skip_reason.as_deref().unwrap_or("unknown"),
                    "scratch reclaim pass skipped"
                );
            } else {
                metrics.record_scratch_reclaim_run(trigger, "ok");
                metrics.set_scratch_usage(
                    report.used_bytes_after,
                    report.quota_bytes,
                    report.usage_ratio(),
                    report.soft_quota_exceeded,
                );
                if report.evicted_ttl_entries > 0 {
                    metrics.record_scratch_eviction(
                        "ttl",
                        report.evicted_ttl_entries,
                        report.evicted_ttl_bytes,
                    );
                }
                if report.evicted_quota_entries > 0 {
                    metrics.record_scratch_eviction(
                        "quota",
                        report.evicted_quota_entries,
                        report.evicted_quota_bytes,
                    );
                }
                if report.soft_quota_exceeded {
                    warn!(
                        mount_path = %mount_path,
                        used_bytes = report.used_bytes_after,
                        soft_quota_bytes = report.soft_quota_bytes,
                        quota_bytes = report.quota_bytes,
                        "scratch usage exceeds soft quota threshold"
                    );
                }
                if report.total_evicted_entries() > 0 || report.cleaned_staging_entries > 0 {
                    info!(
                        mount_path = %mount_path,
                        trigger,
                        used_bytes_before = report.used_bytes_before,
                        used_bytes_after = report.used_bytes_after,
                        evicted_ttl_entries = report.evicted_ttl_entries,
                        evicted_ttl_bytes = report.evicted_ttl_bytes,
                        evicted_quota_entries = report.evicted_quota_entries,
                        evicted_quota_bytes = report.evicted_quota_bytes,
                        cleaned_staging_entries = report.cleaned_staging_entries,
                        errors = report.errors,
                        "scratch reclaim pass completed"
                    );
                }
            }
            Ok(report)
        }
        Err(err) => {
            metrics.record_scratch_reclaim_run(trigger, "error");
            warn!(mount_path = %mount_path, trigger, error = %err, "scratch reclaim pass failed");
            Err(err)
        }
    }
}
