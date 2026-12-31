//! Standalone HTTP and gRPC daemon runtime for `agent-depot`.

pub mod artefacts_service;
pub mod backup_service;
pub mod bundles_service;
pub mod cache_service;
pub mod contracts_service;
pub mod external_mounts_service;
pub mod grpc;
pub mod http;
pub mod icons_service;
pub mod lfs_service;
pub mod mcp_service;
pub mod metrics;
pub mod mirrors_service;
pub mod reconciler;
pub mod scratch_reclaim_service;
pub mod state;
pub mod turn_commits_service;
pub mod webhooks;
pub mod worktrees_service;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use agent_depot::{Config, DepotError, Result, SyncMode};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_stream::wrappers::TcpListenerStream;
use tracing::{debug, info, warn};

use crate::backup_service::BackupScheduler;
use crate::grpc::DepotGrpcService;
use crate::icons_service::sync_icons;
use crate::reconciler::{
    DepotReconcileHandler, ReconcileHandler, ReconcileQueue, Reconciler, ReconcilerConfig,
};
use crate::scratch_reclaim_service::ScratchReclaimScheduler;
use crate::state::AppState;
use crate::webhooks::WebhookRegistry;

/// Bound HTTP and gRPC daemon ready to serve traffic.
pub struct DepotServer {
    state: AppState,
    reconcile_handler: Arc<dyn ReconcileHandler>,
    http_listener: TcpListener,
    grpc_listener: TcpListener,
    http_addr: SocketAddr,
    grpc_addr: SocketAddr,
}

impl DepotServer {
    /// Bind HTTP and gRPC listeners according to `config` with the live
    /// [`DepotReconcileHandler`] and durable reconciliation queue.
    ///
    /// Readiness starts as `false` until [`Self::serve_with_shutdown`] begins
    /// accepting traffic.
    pub async fn bind(config: Config) -> Result<Self> {
        let webhooks = WebhookRegistry::from_config(&config);
        let queue_dir = config.storage.queue_dir();
        let reconcile_queue = match ReconcileQueue::open_persistent(&queue_dir) {
            Ok(q) => q,
            Err(err) => {
                warn!(
                    queue_dir = %queue_dir.display(),
                    error = %err,
                    "failed to open persistent reconciliation queue; falling back to in-memory queue"
                );
                ReconcileQueue::new()
            }
        };
        Self::bind_with_live_reconciler(config, webhooks, reconcile_queue).await
    }

    /// Bind HTTP and gRPC listeners with a live [`DepotReconcileHandler`] wired to
    /// the provided webhook registry and reconciliation queue.
    pub async fn bind_with_live_reconciler(
        config: Config,
        webhooks: WebhookRegistry,
        reconcile_queue: ReconcileQueue,
    ) -> Result<Self> {
        config.validate()?;

        let http_listener = TcpListener::bind(config.server.http_bind).await?;
        let http_addr = http_listener.local_addr()?;

        let grpc_listener = TcpListener::bind(config.server.grpc_bind).await?;
        let grpc_addr = grpc_listener.local_addr()?;

        let state = AppState::with_components(
            config,
            http_addr,
            grpc_addr,
            webhooks.clone(),
            reconcile_queue,
        )
        .map_err(|e| DepotError::Internal(format!("failed to initialize metrics: {e}")))?;

        let handler = Arc::new(
            DepotReconcileHandler::new(
                state.mirrors().clone(),
                state.icon_store().clone(),
                state.metrics().clone(),
                webhooks,
                state.peer_sync_notify(),
            )
            .with_bundles(state.bundles().clone(), state.config().sync.bundles_enabled),
        );

        Ok(Self {
            state,
            reconcile_handler: handler,
            http_listener,
            grpc_listener,
            http_addr,
            grpc_addr,
        })
    }

    /// Bind HTTP and gRPC listeners with explicit webhook registry, reconciliation queue,
    /// and reconciliation handler.
    pub async fn bind_with_components(
        config: Config,
        webhooks: WebhookRegistry,
        reconcile_queue: ReconcileQueue,
        reconcile_handler: Arc<dyn ReconcileHandler>,
    ) -> Result<Self> {
        config.validate()?;

        let http_listener = TcpListener::bind(config.server.http_bind).await?;
        let http_addr = http_listener.local_addr()?;

        let grpc_listener = TcpListener::bind(config.server.grpc_bind).await?;
        let grpc_addr = grpc_listener.local_addr()?;

        let state =
            AppState::with_components(config, http_addr, grpc_addr, webhooks, reconcile_queue)
                .map_err(|e| DepotError::Internal(format!("failed to initialize metrics: {e}")))?;

        Ok(Self {
            state,
            reconcile_handler,
            http_listener,
            grpc_listener,
            http_addr,
            grpc_addr,
        })
    }

    /// Return the bound HTTP listener address.
    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    /// Return the bound gRPC listener address.
    pub fn grpc_addr(&self) -> SocketAddr {
        self.grpc_addr
    }

    /// Borrow the shared [`AppState`].
    pub fn state(&self) -> &AppState {
        &self.state
    }

    /// Serve HTTP and gRPC traffic until `SIGTERM` or `SIGINT` is received.
    pub async fn serve(self) -> Result<()> {
        self.serve_with_shutdown(shutdown_signal()).await
    }

    /// Serve HTTP and gRPC traffic until `shutdown` resolves, then flip
    /// readiness to `false` immediately and drain in-flight requests cleanly.
    pub async fn serve_with_shutdown<F>(self, shutdown: F) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let state = self.state;

        let coordinator_state = state.clone();
        let coordinator = tokio::spawn(async move {
            shutdown.await;
            info!("shutdown signal received; flipping readiness to false and draining requests");
            coordinator_state.set_ready(false);
            let _ = shutdown_tx.send(true);
        });

        let http_router = http::router(state.clone());
        let grpc_service = DepotGrpcService::into_server(state.clone());
        let grpc_incoming = TcpListenerStream::new(self.grpc_listener);

        let mut http_shutdown_rx = shutdown_rx.clone();
        let http_shutdown = async move {
            let _ = http_shutdown_rx.wait_for(|&stopped| stopped).await;
        };

        let mut grpc_shutdown_rx = shutdown_rx.clone();
        let grpc_shutdown = async move {
            let _ = grpc_shutdown_rx.wait_for(|&stopped| stopped).await;
        };

        let reconciler_cfg = ReconcilerConfig::from_seconds(
            state.config().sync.reconcile_interval_seconds,
            state.config().sync.reconcile_jitter_seconds,
        );
        let reconciler = Reconciler::new(
            reconciler_cfg,
            state.reconcile_queue().clone(),
            state.metrics().clone(),
            self.reconcile_handler,
        );
        let reconciler_fut = reconciler.run(shutdown_rx.clone());
        let peer_sync_fut = run_peer_sync_loop(state.clone(), shutdown_rx.clone());

        let backup_scheduler = BackupScheduler::new(
            state.backups().clone(),
            state.metrics().clone(),
            state.config().backup.enabled,
            std::time::Duration::from_secs(state.config().backup.interval_seconds),
        );
        let backup_fut = backup_scheduler.run(shutdown_rx.clone());

        let scratch_reclaimer = ScratchReclaimScheduler::new(
            state.config().scratch.clone(),
            Some(state.config().storage.data_dir.join("locks")),
            state.metrics().clone(),
            state.last_scratch_reclaim_handle(),
            state.scratch_reclaim_lock(),
        );
        let scratch_reclaim_fut = scratch_reclaimer.run(shutdown_rx);

        let report = match state.turn_commits().recover_torn_commits().await {
            Ok(report) => report,
            Err(err) => {
                warn!(
                    error = %err,
                    "startup turn-commit recovery failed; aborting startup (fail closed)"
                );
                state.set_ready(false);
                coordinator.abort();
                return Err(err);
            }
        };
        if !report.quarantined.is_empty() || !report.integrity_issues.is_empty() {
            warn!(
                quarantined = report.quarantined.len(),
                verified_heads = report.verified_heads,
                integrity_issues = report.integrity_issues.len(),
                "startup turn-commit recovery quarantined torn staging entries or flagged anomalies"
            );
        } else {
            debug!(
                verified_heads = report.verified_heads,
                "startup turn-commit recovery complete"
            );
        }

        state.set_ready(true);
        info!(
            node_id = %state.config().node.id,
            http_addr = %self.http_addr,
            grpc_addr = %self.grpc_addr,
            sync_mode = %state.config().sync.mode,
            "agent-depot server ready"
        );

        let http_fut = async {
            axum::serve(self.http_listener, http_router)
                .with_graceful_shutdown(http_shutdown)
                .await
                .map_err(DepotError::from)
        };

        let grpc_fut = async {
            tonic::transport::Server::builder()
                .add_service(grpc_service)
                .serve_with_incoming_shutdown(grpc_incoming, grpc_shutdown)
                .await
                .map_err(DepotError::from)
        };

        let (http_res, grpc_res, (), (), (), ()) = tokio::join!(
            http_fut,
            grpc_fut,
            reconciler_fut,
            peer_sync_fut,
            backup_fut,
            scratch_reclaim_fut
        );
        coordinator.abort();

        http_res?;
        grpc_res?;
        info!("agent-depot server drained and stopped cleanly");
        Ok(())
    }
}

async fn run_peer_sync_loop(state: AppState, mut shutdown_rx: watch::Receiver<bool>) {
    let mode = state.config().sync.mode;
    if mode == SyncMode::Standalone {
        let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
        return;
    }

    let interval_secs = state.config().sync.reconcile_interval_seconds;
    let periodic_enabled = interval_secs > 0;
    let interval = Duration::from_secs(interval_secs.max(1));
    let notify = state.peer_sync_notify();

    info!(
        sync_mode = %mode,
        interval_secs,
        "background peer/hub sync loop started"
    );

    // Perform an initial startup sync cycle before waiting for events/ticks.
    run_peer_sync_once(&state, mode).await;

    let next_tick = tokio::time::sleep(if periodic_enabled {
        interval
    } else {
        Duration::from_secs(3600)
    });
    tokio::pin!(next_tick);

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
            () = notify.notified() => {
                run_peer_sync_once(&state, mode).await;
            }
            () = &mut next_tick, if periodic_enabled => {
                run_peer_sync_once(&state, mode).await;
                next_tick.as_mut().reset(tokio::time::Instant::now() + interval);
            }
        }
    }

    info!(sync_mode = %mode, "background peer/hub sync loop stopped cleanly");
}

async fn run_peer_sync_once(state: &AppState, mode: SyncMode) {
    match mode {
        SyncMode::Standalone => {}
        SyncMode::CentralHub => {
            if let Err(err) = state.icon_store().sync_projections() {
                warn!(error = %err, "central hub failed to refresh icon projections");
                state
                    .metrics()
                    .record_icon_sync("central_hub", "projection", "error");
            } else {
                if let Ok(count) = state.icon_store().count() {
                    state.metrics().set_icons_stored(count);
                }
                debug!("central hub refreshed local icon projections");
            }
        }
        SyncMode::CentralNode | SyncMode::PeerToPeer => {
            if let Err(err) = sync_icons(state, &[], false).await {
                warn!(sync_mode = %mode, error = %err, "background icon sync cycle failed");
            }
        }
    }
}

/// Resolve when `SIGINT` (`Ctrl+C`) or `SIGTERM` is received.
pub async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}
