use std::time::Duration;

use agent_depot::{BackupManager, BackupManifest, DepotError, RepoId};
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::metrics::Metrics;
use crate::state::AppState;

/// Optional JSON body for `POST /v1/backups/{org}/{repo}`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CreateBackupRequest {
    /// Git ref to snapshot (defaults to configured `backup.default_ref`).
    #[serde(rename = "ref")]
    pub git_ref: Option<String>,
    /// Logical forge name (defaults to `"git"`).
    pub forge: Option<String>,
}

/// Response envelope for `GET /v1/backups` and `GET /v1/backups/{org}/{repo}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListBackupsResponse {
    pub backups: Vec<BackupManifest>,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// Build the HTTP sub-router for git archive backup endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/backups", get(list_all_backups_http))
        .route(
            "/v1/backups/{org}/{repo}",
            post(create_backup_http).get(list_repo_backups_http),
        )
}

async fn create_backup_http(
    State(state): State<AppState>,
    Path((org, repo)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    let payload: CreateBackupRequest = if body.is_empty() {
        CreateBackupRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(parsed) => parsed,
            Err(err) => {
                state.metrics().record_backup("manual", "error");
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ErrorBody {
                        error: format!("invalid JSON request body: {err}"),
                    }),
                )
                    .into_response();
            }
        }
    };

    let forge = payload.forge.unwrap_or_else(|| "git".to_string());
    let repo_id = match RepoId::new(forge, &org, &repo) {
        Ok(id) => id,
        Err(err) => {
            state.metrics().record_backup("manual", "error");
            return depot_error_to_http(err);
        }
    };

    match state
        .backups()
        .backup_repo(&repo_id, payload.git_ref.as_deref())
        .await
    {
        Ok(manifest) => {
            state.metrics().record_backup("manual", "ok");
            (StatusCode::CREATED, Json(manifest)).into_response()
        }
        Err(err) => {
            state.metrics().record_backup("manual", "error");
            depot_error_to_http(err)
        }
    }
}

async fn list_all_backups_http(State(state): State<AppState>) -> Response {
    match state.backups().list_backups(None, None).await {
        Ok(backups) => (StatusCode::OK, Json(ListBackupsResponse { backups })).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

async fn list_repo_backups_http(
    State(state): State<AppState>,
    Path((org, repo)): Path<(String, String)>,
) -> Response {
    match state.backups().list_backups(Some(&org), Some(&repo)).await {
        Ok(backups) => (StatusCode::OK, Json(ListBackupsResponse { backups })).into_response(),
        Err(err) => depot_error_to_http(err),
    }
}

/// Background worker that periodically snapshots all managed mirrors until `shutdown_rx` fires.
pub struct BackupScheduler {
    manager: BackupManager,
    metrics: Metrics,
    interval: Duration,
    enabled: bool,
}

impl BackupScheduler {
    /// Construct a new [`BackupScheduler`].
    pub fn new(
        manager: BackupManager,
        metrics: Metrics,
        enabled: bool,
        interval: Duration,
    ) -> Self {
        Self {
            manager,
            metrics,
            interval,
            enabled,
        }
    }

    /// Run scheduled backups until `shutdown_rx` becomes `true`.
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) {
        if !self.enabled || self.interval.is_zero() {
            debug!("scheduled backup loop disabled");
            let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
            return;
        }

        info!(
            interval_secs = self.interval.as_secs(),
            "scheduled backup loop started"
        );
        let timer = tokio::time::sleep(self.interval);
        tokio::pin!(timer);

        loop {
            tokio::select! {
                biased;

                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                () = &mut timer => {
                    self.run_once().await;
                    timer.as_mut().reset(tokio::time::Instant::now() + self.interval);
                }
            }
        }

        info!("scheduled backup loop stopped cleanly");
    }

    async fn run_once(&self) {
        match self.manager.backup_all().await {
            Ok(outcomes) => {
                for (repo, res) in outcomes {
                    match res {
                        Ok(manifest) => {
                            info!(
                                repo = %repo,
                                archive_key = %manifest.archive_key,
                                size_bytes = manifest.size_bytes,
                                "scheduled backup uploaded"
                            );
                            self.metrics.record_backup("scheduled", "ok");
                        }
                        Err(err) => {
                            warn!(repo = %repo, error = %err, "scheduled backup failed");
                            self.metrics.record_backup("scheduled", "error");
                        }
                    }
                }
            }
            Err(err) => {
                warn!(error = %err, "failed to enumerate mirrors for scheduled backup");
                self.metrics.record_backup("scheduled", "error");
            }
        }
    }
}

fn depot_error_to_http(err: DepotError) -> Response {
    let status = match &err {
        DepotError::InvalidRepoId(_) | DepotError::Backup(_) => StatusCode::BAD_REQUEST,
        DepotError::NotFound(_) => StatusCode::NOT_FOUND,
        DepotError::Mirror(msg) if msg.starts_with("invalid ") => StatusCode::BAD_REQUEST,
        DepotError::HttpStatus { .. } | DepotError::Http(_) => StatusCode::BAD_GATEWAY,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(ErrorBody {
            error: err.to_string(),
        }),
    )
        .into_response()
}
