use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use tokio::sync::{Mutex, Notify, RwLock};

use agent_depot::{
    ArtefactManager, BackupManager, BundleManager, CargoSparseCache, Config, ExternalMountRegistry,
    FileDeckClient, IconStore, LfsStore, MirrorManager, NodeStatus, NpmCache, ObjectStore,
    OciCache, ProjectionConfig, ScratchReclaimReport, SharedBuildCache, TurnCommitStore, VERSION,
    WorktreeManager, build_object_store,
};

use crate::metrics::Metrics;
use crate::reconciler::ReconcileQueue;
use crate::webhooks::WebhookRegistry;

/// Shared runtime state across HTTP and gRPC servers.
#[derive(Clone)]
pub struct AppState {
    inner: Arc<AppStateInner>,
}

struct AppStateInner {
    config: Config,
    started_at: Instant,
    ready: AtomicBool,
    http_addr: SocketAddr,
    grpc_addr: SocketAddr,
    metrics: Metrics,
    mirrors: MirrorManager,
    worktrees: WorktreeManager,
    cargo_cache: CargoSparseCache,
    npm_cache: NpmCache,
    oci_cache: OciCache,
    build_cache: SharedBuildCache,
    webhooks: WebhookRegistry,
    reconcile_queue: ReconcileQueue,
    icon_store: IconStore,
    peer_sync_notify: Arc<Notify>,
    object_store: Arc<dyn ObjectStore>,
    backups: BackupManager,
    bundles: BundleManager,
    lfs: LfsStore,
    artefacts: ArtefactManager,
    turn_commits: TurnCommitStore,
    external_mounts: ExternalMountRegistry,
    filedeck_client: Option<FileDeckClient>,
    last_scratch_reclaim_report: Arc<RwLock<Option<ScratchReclaimReport>>>,
    scratch_reclaim_lock: Arc<Mutex<()>>,
}

impl AppState {
    /// Create a new [`AppState`] starting in the non-ready (`ready = false`) state.
    pub fn new(
        config: Config,
        http_addr: SocketAddr,
        grpc_addr: SocketAddr,
    ) -> Result<Self, prometheus::Error> {
        let webhooks = WebhookRegistry::from_config(&config);
        Self::with_components(
            config,
            http_addr,
            grpc_addr,
            webhooks,
            ReconcileQueue::new(),
        )
    }

    /// Create a new [`AppState`] with explicit webhook registry and reconciliation queue.
    pub fn with_components(
        config: Config,
        http_addr: SocketAddr,
        grpc_addr: SocketAddr,
        webhooks: WebhookRegistry,
        reconcile_queue: ReconcileQueue,
    ) -> Result<Self, prometheus::Error> {
        let sync_mode = config.sync.mode.to_string();
        let metrics = Metrics::new(&config.node.id, VERSION, &sync_mode)?;
        metrics.set_ready(false);
        let mirrors = MirrorManager::from_storage_config(&config.storage);
        let worktrees = WorktreeManager::from_storage_config(&config.storage);
        let cargo_cache = CargoSparseCache::new(
            &config.storage.cache_dir,
            config.cache.cargo.upstream_index_url.clone(),
            config.cache.cargo.upstream_download_url.clone(),
            config.cache.max_bytes,
        );
        let npm_cache = NpmCache::new(
            &config.storage.cache_dir,
            config.cache.npm.upstream_registry_url.clone(),
            config.cache.max_bytes,
        );
        let oci_cache = OciCache::new(
            &config.storage.cache_dir,
            config.cache.oci.upstream_registry_url.clone(),
            config.cache.oci.registry_mappings.clone(),
            config.cache.max_bytes,
        );

        let projection = config.storage.icons_projection_dir.clone().map(|dir| {
            ProjectionConfig::new(dir)
                .with_template(config.storage.icons_projection_template.clone())
        });
        let icon_store =
            IconStore::new(config.storage.icons_dir.clone()).with_projection(projection);
        if let Ok(count) = icon_store.count() {
            metrics.set_icons_stored(count);
        }

        let fallback_store_dir = config.storage.mirrors_dir.join(".object-store");
        let object_store = build_object_store(&config.object_store, &fallback_store_dir)
            .map_err(|e| prometheus::Error::Msg(e.to_string()))?;
        let backups = BackupManager::new(
            mirrors.clone(),
            object_store.clone(),
            config.backup.default_ref.clone(),
        )
        .with_retention_count(config.backup.retention_count);
        let bundles = BundleManager::new(mirrors.clone(), object_store.clone())
            .with_max_chain_length(config.sync.bundle_max_chain_length)
            .with_bundle_uri_base_url(config.sync.bundle_uri_base_url.clone());
        let lfs = LfsStore::new(object_store.clone(), config.lfs.max_object_bytes);
        let artefacts = ArtefactManager::new(object_store.clone(), config.artefacts.clone());
        let turn_commits = TurnCommitStore::new(config.storage.data_dir.join("turn-commits"))
            .with_object_store(
                object_store.clone(),
                config.turn_commits.object_prefix.clone(),
            )
            .with_max_epoch_jump(config.turn_commits.max_epoch_jump);
        let build_cache = SharedBuildCache::new(
            &config.storage.cache_dir,
            config.cache.sharing.clone(),
            Some(object_store.clone()),
            config.cache.max_bytes,
        );
        let mounts_path = config.storage.data_dir.join("external-mounts.json");
        let external_mounts = ExternalMountRegistry::with_persistence(&mounts_path)
            .unwrap_or_else(|_| ExternalMountRegistry::new());
        let filedeck_client = FileDeckClient::from_env();

        Ok(Self {
            inner: Arc::new(AppStateInner {
                config,
                started_at: Instant::now(),
                ready: AtomicBool::new(false),
                http_addr,
                grpc_addr,
                metrics,
                mirrors,
                worktrees,
                cargo_cache,
                npm_cache,
                oci_cache,
                build_cache,
                webhooks,
                reconcile_queue,
                icon_store,
                peer_sync_notify: Arc::new(Notify::new()),
                object_store,
                backups,
                bundles,
                lfs,
                artefacts,
                turn_commits,
                external_mounts,
                filedeck_client,
                last_scratch_reclaim_report: Arc::new(RwLock::new(None)),
                scratch_reclaim_lock: Arc::new(Mutex::new(())),
            }),
        })
    }

    /// Update the node readiness state and mirror it to the readiness gauge.
    pub fn set_ready(&self, ready: bool) {
        self.inner.ready.store(ready, Ordering::SeqCst);
        self.inner.metrics.set_ready(ready);
    }

    /// Return whether the node is currently ready to accept traffic.
    pub fn is_ready(&self) -> bool {
        self.inner.ready.load(Ordering::SeqCst)
    }

    /// Borrow the node configuration.
    pub fn config(&self) -> &Config {
        &self.inner.config
    }

    /// Borrow the Prometheus metrics registry.
    pub fn metrics(&self) -> &Metrics {
        &self.inner.metrics
    }

    /// Borrow the bare git mirror and `.base` manager.
    pub fn mirrors(&self) -> &MirrorManager {
        &self.inner.mirrors
    }

    /// Borrow the task worktree lifecycle manager.
    pub fn worktrees(&self) -> &WorktreeManager {
        &self.inner.worktrees
    }

    /// Borrow the Cargo sparse registry pull-through cache.
    pub fn cargo_cache(&self) -> &CargoSparseCache {
        &self.inner.cargo_cache
    }

    /// Borrow the npm registry pull-through cache.
    pub fn npm_cache(&self) -> &NpmCache {
        &self.inner.npm_cache
    }

    /// Borrow the OCI Distribution Spec v2 pull-through cache.
    pub fn oci_cache(&self) -> &OciCache {
        &self.inner.oci_cache
    }

    /// Borrow the cross-node tiered shared build cache.
    pub fn build_cache(&self) -> &SharedBuildCache {
        &self.inner.build_cache
    }

    /// Borrow the configured webhook registry.
    pub fn webhooks(&self) -> &WebhookRegistry {
        &self.inner.webhooks
    }

    /// Borrow the deduplicated reconciliation work queue.
    pub fn reconcile_queue(&self) -> &ReconcileQueue {
        &self.inner.reconcile_queue
    }

    /// Borrow the content-addressed canonical icon store.
    pub fn icon_store(&self) -> &IconStore {
        &self.inner.icon_store
    }

    /// Trigger an immediate background peer/hub sync cycle.
    pub fn notify_peer_sync(&self) {
        self.inner.peer_sync_notify.notify_one();
    }

    /// Clone the notification handle used by background peer/hub sync loops.
    pub fn peer_sync_notify(&self) -> Arc<Notify> {
        self.inner.peer_sync_notify.clone()
    }

    /// Borrow the configured S3-compatible or local filesystem [`ObjectStore`].
    pub fn object_store(&self) -> &Arc<dyn ObjectStore> {
        &self.inner.object_store
    }

    /// Borrow the git archive [`BackupManager`].
    pub fn backups(&self) -> &BackupManager {
        &self.inner.backups
    }

    /// Borrow the Git `bundle-uri` [`BundleManager`].
    pub fn bundles(&self) -> &BundleManager {
        &self.inner.bundles
    }

    /// Borrow the bucket-backed Git LFS [`LfsStore`].
    pub fn lfs(&self) -> &LfsStore {
        &self.inner.lfs
    }

    /// Borrow the bucket-backed stateful [`ArtefactManager`].
    pub fn artefacts(&self) -> &ArtefactManager {
        &self.inner.artefacts
    }

    /// Borrow the content-addressed [`TurnCommitStore`].
    pub fn turn_commits(&self) -> &TurnCommitStore {
        &self.inner.turn_commits
    }

    /// Borrow the registered external partition and drive [`ExternalMountRegistry`].
    pub fn external_mounts(&self) -> &ExternalMountRegistry {
        &self.inner.external_mounts
    }

    /// Borrow the optional embedded [`FileDeckClient`].
    pub fn filedeck_client(&self) -> Option<&FileDeckClient> {
        self.inner.filedeck_client.as_ref()
    }

    /// Clone the shared handle storing the latest scratch reclaim report.
    pub fn last_scratch_reclaim_handle(&self) -> Arc<RwLock<Option<ScratchReclaimReport>>> {
        self.inner.last_scratch_reclaim_report.clone()
    }

    /// Return the most recent scratch reclamation pass report, if any.
    pub async fn last_scratch_reclaim_report(&self) -> Option<ScratchReclaimReport> {
        self.inner.last_scratch_reclaim_report.read().await.clone()
    }

    /// Record the latest scratch reclamation pass report.
    pub async fn set_last_scratch_reclaim_report(&self, report: ScratchReclaimReport) {
        *self.inner.last_scratch_reclaim_report.write().await = Some(report);
    }

    /// Clone the single-flight lock coordinating scheduled and manual scratch sweeps.
    pub fn scratch_reclaim_lock(&self) -> Arc<Mutex<()>> {
        self.inner.scratch_reclaim_lock.clone()
    }

    /// Build a point-in-time [`NodeStatus`] snapshot.
    pub fn status(&self) -> NodeStatus {
        NodeStatus {
            node_id: self.inner.config.node.id.clone(),
            version: VERSION.to_string(),
            sync_mode: self.inner.config.sync.mode,
            ready: self.is_ready(),
            uptime_seconds: self.inner.started_at.elapsed().as_secs(),
            http_addr: self.inner.http_addr.to_string(),
            grpc_addr: self.inner.grpc_addr.to_string(),
        }
    }
}
