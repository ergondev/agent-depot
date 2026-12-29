//! Background Tokio TTL & quota high-watermark reclamation daemon and HTTP
//! status/manual-trigger endpoints for `/scratch`.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use agent_depot::{
    McpRole, ScratchConfig, ScratchReclaimReport, extract_bearer_token,
    reclaim_scratch_with_lock_dir,
};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex, RwLock, watch};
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

fn is_authorized_for_reclaim(state: &AppState, headers: &HeaderMap) -> bool {
    let auth_header = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let Some(token) = extract_bearer_token(auth_header) else {
        return false;
    };
    let token_bytes = token.as_bytes();
    state.config().mcp.tokens.iter().any(|policy| {
        let matched = bool::from(policy.token.as_bytes().ct_eq(token_bytes));
        let permitted = match policy.role {
            McpRole::Admin => true,
            McpRole::Write => policy
                .allowed_tools
                .iter()
                .any(|t| t == "*" || t == "depot_scratch_reclaim"),
            McpRole::ReadOnly => false,
        };
        matched && permitted
    })
}

async fn trigger_scratch_reclaim_http(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Response {
    if !state.config().scratch.reclaim_enabled {
        return (
            StatusCode::FORBIDDEN,
            Json(ErrorBody {
                error: "scratch reclamation is disabled (scratch.reclaim_enabled = false)"
                    .to_string(),
            }),
        )
            .into_response();
    }

    if state.config().mcp.tokens.is_empty() {
        return (
            StatusCode::FORBIDDEN,
            Json(ErrorBody {
                error: "manual scratch reclamation requires configured bearer token policies"
                    .to_string(),
            }),
        )
            .into_response();
    }

    if !is_authorized_for_reclaim(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ErrorBody {
                error: "unauthorized: valid admin or depot_scratch_reclaim bearer token required"
                    .to_string(),
            }),
        )
            .into_response();
    }

    let lock = state.scratch_reclaim_lock();
    let Ok(_guard) = lock.try_lock() else {
        return (
            StatusCode::CONFLICT,
            Json(ErrorBody {
                error: "a scratch reclamation sweep is already in progress".to_string(),
            }),
        )
            .into_response();
    };

    let cfg = state.config().scratch.clone();
    let lock_dir = state.config().storage.data_dir.join("locks");
    let metrics = state.metrics().clone();
    match run_reclaim_blocking(cfg, Some(lock_dir), metrics, "manual", None).await {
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
    lock_dir: Option<PathBuf>,
    metrics: Metrics,
    last_report: Arc<RwLock<Option<ScratchReclaimReport>>>,
    single_flight: Arc<Mutex<()>>,
}

impl ScratchReclaimScheduler {
    /// Construct a new [`ScratchReclaimScheduler`].
    pub fn new(
        config: ScratchConfig,
        lock_dir: Option<PathBuf>,
        metrics: Metrics,
        last_report: Arc<RwLock<Option<ScratchReclaimReport>>>,
        single_flight: Arc<Mutex<()>>,
    ) -> Self {
        Self {
            config,
            lock_dir,
            metrics,
            last_report,
            single_flight,
        }
    }

    /// Run scheduled scratch reclamation sweeps until `shutdown_rx` fires.
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) {
        if !self.config.reclaim_enabled || self.config.reclaim_interval_seconds == 0 {
            debug!("background scratch reclaim daemon disabled");
            let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
            return;
        }

        let cancel = Arc::new(AtomicBool::new(false));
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
        if self
            .run_once_cancellable(cancel.clone(), &mut shutdown_rx)
            .await
        {
            info!("background scratch reclaim daemon stopped cleanly");
            return;
        }

        let timer = tokio::time::sleep(interval);
        tokio::pin!(timer);

        loop {
            if *shutdown_rx.borrow() {
                cancel.store(true, Ordering::Relaxed);
                break;
            }

            tokio::select! {
                biased;

                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        cancel.store(true, Ordering::Relaxed);
                        break;
                    }
                }
                () = &mut timer => {
                    if self.run_once_cancellable(cancel.clone(), &mut shutdown_rx).await {
                        break;
                    }
                    timer.as_mut().reset(tokio::time::Instant::now() + interval);
                }
            }
        }

        info!("background scratch reclaim daemon stopped cleanly");
    }

    /// Execute one sweep while watching `shutdown_rx` so cancellation is set immediately
    /// when shutdown arrives during an in-flight blocking sweep.
    /// Returns `true` if shutdown was observed.
    async fn run_once_cancellable(
        &self,
        cancel: Arc<AtomicBool>,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        let Ok(_guard) = self.single_flight.try_lock() else {
            debug!("skipping scheduled scratch reclaim pass because another sweep is running");
            self.metrics.record_scratch_reclaim_run("scheduled", "busy");
            return *shutdown_rx.borrow();
        };

        let sweep_fut = run_reclaim_blocking(
            self.config.clone(),
            self.lock_dir.clone(),
            self.metrics.clone(),
            "scheduled",
            Some(cancel.clone()),
        );
        tokio::pin!(sweep_fut);

        tokio::select! {
            biased;

            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    cancel.store(true, Ordering::Relaxed);
                    // Wait briefly for the blocking sweep to observe the cancel flag and unwind.
                    let _ = sweep_fut.await;
                    return true;
                }
                if let Ok(report) = sweep_fut.await {
                    *self.last_report.write().await = Some(report);
                }
                false
            }
            res = &mut sweep_fut => {
                if let Ok(report) = res {
                    *self.last_report.write().await = Some(report);
                }
                false
            }
        }
    }
}

async fn run_reclaim_blocking(
    config: ScratchConfig,
    lock_dir: Option<PathBuf>,
    metrics: Metrics,
    trigger: &'static str,
    cancel: Option<Arc<AtomicBool>>,
) -> agent_depot::Result<ScratchReclaimReport> {
    let mount_path = config.mount_path.display().to_string();
    let res = tokio::task::spawn_blocking(move || {
        reclaim_scratch_with_lock_dir(
            &config,
            SystemTime::now(),
            agent_depot::DEFAULT_MAX_TRACKED_ENTRIES,
            cancel.as_deref(),
            lock_dir.as_deref(),
        )
    })
    .await
    .map_err(|e| agent_depot::DepotError::Internal(format!("scratch reclaim task failed: {e}")))?;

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
