use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agent_depot::{
    BundleManager, DepotError, ForgeEvent, IconStore, MirrorManager, RepoId, Result,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, watch};
use tracing::{debug, info, warn};

use crate::metrics::Metrics;
use crate::webhooks::WebhookRegistry;

static SNAPSHOT_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

const QUEUE_SNAPSHOT_FILE: &str = "queue.json";
const QUEUE_JOURNAL_FILE: &str = "queue.jsonl";

/// Reason a repository reconciliation run was triggered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileTrigger {
    Webhook {
        event: String,
        delivery_id: Option<String>,
    },
    Periodic,
    Manual,
}

impl ReconcileTrigger {
    /// Short stable label for Prometheus metrics.
    pub fn metric_label(&self) -> &'static str {
        match self {
            Self::Webhook { .. } => "webhook",
            Self::Periodic => "periodic",
            Self::Manual => "manual",
        }
    }
}

/// Deduplicated reconciliation task for a repository or periodic sweep.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileTask {
    Repo {
        repo: RepoId,
        trigger: ReconcileTrigger,
    },
    PeriodicSweep,
}

/// Async handler invoked by [`Reconciler`] for each dequeued [`ReconcileTask`].
pub trait ReconcileHandler: Send + Sync {
    fn handle<'a>(
        &'a self,
        task: ReconcileTask,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}

/// Default no-op handler kept for isolated tests that do not attach a mirror backend.
#[derive(Debug, Default)]
pub struct LoggingReconcileHandler;

impl ReconcileHandler for LoggingReconcileHandler {
    fn handle<'a>(
        &'a self,
        task: ReconcileTask,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            debug!(?task, "processed reconciliation task");
            Ok(())
        })
    }
}

/// Live reconciliation handler that drives [`MirrorManager`] syncs, extracts canonical
/// repository favicons into [`IconStore`], discovers organization repositories during
/// periodic sweeps, and signals peer/hub icon replication.
pub struct DepotReconcileHandler {
    mirrors: MirrorManager,
    icon_store: IconStore,
    metrics: Metrics,
    webhooks: WebhookRegistry,
    peer_sync_notify: Arc<Notify>,
    bundles: Option<BundleManager>,
    bundles_enabled: bool,
}

impl DepotReconcileHandler {
    /// Construct a new [`DepotReconcileHandler`].
    pub fn new(
        mirrors: MirrorManager,
        icon_store: IconStore,
        metrics: Metrics,
        webhooks: WebhookRegistry,
        peer_sync_notify: Arc<Notify>,
    ) -> Self {
        Self {
            mirrors,
            icon_store,
            metrics,
            webhooks,
            peer_sync_notify,
            bundles: None,
            bundles_enabled: false,
        }
    }

    /// Attach a [`BundleManager`] so hub mirror syncs refresh the Git `bundle-uri` chain
    /// when `bundles_enabled` is `true`.
    pub fn with_bundles(mut self, bundles: BundleManager, bundles_enabled: bool) -> Self {
        self.bundles = Some(bundles);
        self.bundles_enabled = bundles_enabled;
        self
    }

    async fn sync_single_repo(&self, repo: &RepoId, known_clone_url: Option<&str>) -> Result<bool> {
        let forge = self.webhooks.forge_by_name(&repo.forge);
        let started = Instant::now();

        let status_res = if let Some(raw_url) = known_clone_url {
            let fetch_url = match forge.as_ref() {
                Some(f) => f
                    .authenticated_clone_url(raw_url)
                    .await
                    .unwrap_or_else(|err| {
                        warn!(repo = %repo, error = %err, "failed to resolve forge auth URL; using unauthenticated URL");
                        raw_url.to_string()
                    }),
                None => raw_url.to_string(),
            };
            self.mirrors.sync_repo(repo, &fetch_url).await
        } else {
            // Try forge metadata lookup first so newly created repos from webhooks can be cloned.
            let discovered_url = if let Some(f) = forge.as_ref() {
                match f.fetch_repo_metadata(repo).await {
                    Ok(meta) => {
                        let url = f
                            .authenticated_clone_url(&meta.clone_url)
                            .await
                            .unwrap_or(meta.clone_url);
                        Some(url)
                    }
                    Err(err) => {
                        debug!(
                            repo = %repo,
                            error = %err,
                            "forge metadata lookup unavailable; falling back to existing mirror remote"
                        );
                        None
                    }
                }
            } else {
                None
            };

            match discovered_url {
                Some(url) => self.mirrors.sync_repo(repo, &url).await,
                None => self.mirrors.sync_existing_repo(repo).await,
            }
        };

        let elapsed = started.elapsed().as_secs_f64();

        match status_res {
            Ok(status) => {
                self.metrics
                    .record_mirror_sync(&repo.owner, &repo.name, true, elapsed);

                let icon_updated = match self.icon_store.ingest_from_repo_dir(
                    &repo.owner,
                    &repo.name,
                    &status.base_path,
                ) {
                    Ok(Some(_)) => {
                        if let Ok(count) = self.icon_store.count() {
                            self.metrics.set_icons_stored(count);
                        }
                        self.peer_sync_notify.notify_one();
                        true
                    }
                    Ok(None) => false,
                    Err(err) => {
                        warn!(repo = %repo, error = %err, "failed to ingest repository favicon");
                        false
                    }
                };

                if let Some(f) = forge.as_ref()
                    && let Err(err) = f.on_mirror_synced(&status).await
                {
                    warn!(repo = %repo, error = %err, "forge on_mirror_synced hook failed");
                }

                if self.bundles_enabled
                    && let Some(bundles) = self.bundles.as_ref()
                {
                    match bundles
                        .generate_bundle(&repo.owner, &repo.name, false)
                        .await
                    {
                        Ok(manifest) => {
                            if let Some(latest) = manifest.bundles.last() {
                                self.metrics.record_bundle_generated(
                                    latest.kind.as_str(),
                                    "ok",
                                    latest.size_bytes,
                                );
                            }
                        }
                        Err(err) => {
                            warn!(repo = %repo, error = %err, "failed to refresh git bundle chain after mirror sync");
                            self.metrics
                                .record_bundle_generated("incremental", "error", 0);
                        }
                    }
                }

                Ok(icon_updated)
            }
            Err(err) => {
                self.metrics
                    .record_mirror_sync(&repo.owner, &repo.name, false, elapsed);
                Err(err)
            }
        }
    }

    async fn run_periodic_sweep(&self) -> Result<()> {
        let mut seen: HashSet<(String, String)> = HashSet::new();
        let mut first_err: Option<DepotError> = None;

        // 1. Discover repositories across configured forge organizations/groups.
        for (forge, orgs) in self.webhooks.discovery_targets() {
            for org in orgs {
                match forge.list_org_repos(&org).await {
                    Ok(repos) => {
                        for meta in repos {
                            let key = (meta.repo.owner.clone(), meta.repo.name.clone());
                            seen.insert(key);
                            if let Err(err) = self
                                .sync_single_repo(&meta.repo, Some(&meta.clone_url))
                                .await
                            {
                                warn!(
                                    repo = %meta.repo,
                                    error = %err,
                                    "periodic sweep failed to sync discovered repository"
                                );
                                if first_err.is_none() {
                                    first_err = Some(err);
                                }
                            }
                        }
                    }
                    Err(err) => {
                        warn!(
                            forge = forge.name(),
                            org = %org,
                            error = %err,
                            "periodic sweep failed to discover organization repositories"
                        );
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
            }
        }

        // 2. Re-sync existing mirrors on disk that were not already synced via discovery.
        let existing = self.mirrors.list_mirrors().await?;
        for status in existing {
            let key = (status.org.clone(), status.repo_name.clone());
            if !seen.insert(key) {
                continue;
            }
            if let Err(err) = self.sync_single_repo(&status.repo, None).await {
                warn!(
                    repo = %status.repo,
                    error = %err,
                    "periodic sweep failed to sync existing mirror"
                );
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }

        if let Ok(all) = self.mirrors.list_mirrors().await {
            self.metrics.set_mirrors_managed(all.len());
        }
        if let Ok(count) = self.icon_store.count() {
            self.metrics.set_icons_stored(count);
        }

        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

impl ReconcileHandler for DepotReconcileHandler {
    fn handle<'a>(
        &'a self,
        task: ReconcileTask,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            match task {
                ReconcileTask::Repo { repo, .. } => {
                    let _ = self.sync_single_repo(&repo, None).await?;
                    if let Ok(all) = self.mirrors.list_mirrors().await {
                        self.metrics.set_mirrors_managed(all.len());
                    }
                    Ok(())
                }
                ReconcileTask::PeriodicSweep => self.run_periodic_sweep().await,
            }
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedTask {
    repo: RepoId,
    trigger: ReconcileTrigger,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct QueueSnapshot {
    pending: Vec<PersistedTask>,
    in_flight: Vec<PersistedTask>,
}

#[derive(Debug, Serialize)]
struct JournalRecord<'a> {
    ts: String,
    action: &'a str,
    repo: &'a RepoId,
    trigger: &'a ReconcileTrigger,
}

#[derive(Default)]
struct QueueState {
    pending_repos: HashSet<RepoId>,
    queue: VecDeque<ReconcileTask>,
    in_flight: HashMap<RepoId, PersistedTask>,
}

impl QueueState {
    fn to_snapshot(&self) -> QueueSnapshot {
        let pending = self
            .queue
            .iter()
            .filter_map(|task| match task {
                ReconcileTask::Repo { repo, trigger } => Some(PersistedTask {
                    repo: repo.clone(),
                    trigger: trigger.clone(),
                }),
                ReconcileTask::PeriodicSweep => None,
            })
            .collect();

        let mut in_flight: Vec<PersistedTask> = self.in_flight.values().cloned().collect();
        in_flight.sort_by(|a, b| a.repo.cmp(&b.repo));

        QueueSnapshot { pending, in_flight }
    }
}

/// Deduplicated work queue for repository reconciliation events, optionally backed
/// by an atomic JSON snapshot and JSONL journal on disk for crash recovery.
#[derive(Clone, Default)]
pub struct ReconcileQueue {
    inner: Arc<Mutex<QueueState>>,
    notify: Arc<Notify>,
    persist_dir: Option<PathBuf>,
}

impl ReconcileQueue {
    /// Create a new empty in-memory deduplicated queue.
    pub fn new() -> Self {
        Self::default()
    }

    /// Open a disk-persisted deduplicated queue rooted at `queue_dir`.
    ///
    /// Any `pending` or `in_flight` repository sync tasks found in the on-disk
    /// snapshot are replayed into the pending queue so daemon restarts do not
    /// lose unfinished work.
    pub fn open_persistent(queue_dir: impl Into<PathBuf>) -> Result<Self> {
        let dir = queue_dir.into();
        fs::create_dir_all(&dir)?;

        let mut state = QueueState::default();
        let snapshot_path = dir.join(QUEUE_SNAPSHOT_FILE);

        if snapshot_path.is_file() {
            let raw = fs::read(&snapshot_path)?;
            if !raw.is_empty() {
                let snapshot: QueueSnapshot = serde_json::from_slice(&raw)?;
                let mut recovered = 0usize;
                for item in snapshot.in_flight.into_iter().chain(snapshot.pending) {
                    if state.pending_repos.insert(item.repo.clone()) {
                        state.queue.push_back(ReconcileTask::Repo {
                            repo: item.repo,
                            trigger: item.trigger,
                        });
                        recovered += 1;
                    }
                }
                if recovered > 0 {
                    info!(
                        queue_dir = %dir.display(),
                        recovered,
                        "replayed pending/in-flight reconciliation tasks from disk"
                    );
                }
            }
        }

        let snapshot = state.to_snapshot();
        write_snapshot_atomic(&snapshot_path, &snapshot)?;

        let has_recovered = !state.queue.is_empty();
        let queue = Self {
            inner: Arc::new(Mutex::new(state)),
            notify: Arc::new(Notify::new()),
            persist_dir: Some(dir),
        };
        if has_recovered {
            queue.notify.notify_one();
        }
        Ok(queue)
    }

    /// Enqueue a repository reconciliation task if the repo is not already queued.
    ///
    /// Returns `true` if the repository was newly enqueued, or `false` if deduplicated.
    pub fn enqueue_repo(&self, repo: RepoId, trigger: ReconcileTrigger) -> bool {
        let inserted = {
            let mut state = self.inner.lock().expect("reconcile queue lock poisoned");
            if state.pending_repos.insert(repo.clone()) {
                state.queue.push_back(ReconcileTask::Repo {
                    repo: repo.clone(),
                    trigger: trigger.clone(),
                });
                self.persist_transition(&state, "enqueued", &repo, &trigger);
                true
            } else {
                false
            }
        };
        if inserted {
            self.notify.notify_one();
        }
        inserted
    }

    /// Enqueue a reconciliation task from a parsed [`ForgeEvent`] when applicable.
    ///
    /// Returns `true` if a new repository sync task was enqueued.
    pub fn enqueue_forge_event(&self, event: &ForgeEvent) -> bool {
        if !event.kind.triggers_repo_sync() {
            return false;
        }
        let Some(repo) = event.repo.clone() else {
            return false;
        };
        self.enqueue_repo(
            repo,
            ReconcileTrigger::Webhook {
                event: event.kind.metric_label().to_string(),
                delivery_id: event.delivery_id.clone(),
            },
        )
    }

    /// Pop the next queued task, releasing its deduplication slot and marking
    /// repository tasks as in-flight in the durable snapshot.
    pub fn pop(&self) -> Option<ReconcileTask> {
        let mut state = self.inner.lock().expect("reconcile queue lock poisoned");
        let task = state.queue.pop_front()?;
        if let ReconcileTask::Repo {
            ref repo,
            ref trigger,
        } = task
        {
            state.pending_repos.remove(repo);
            state.in_flight.insert(
                repo.clone(),
                PersistedTask {
                    repo: repo.clone(),
                    trigger: trigger.clone(),
                },
            );
            self.persist_transition(&state, "started", repo, trigger);
        }
        Some(task)
    }

    /// Mark a previously popped [`ReconcileTask`] as finished and remove it from the
    /// durable in-flight set.
    pub fn complete_task(&self, task: &ReconcileTask, succeeded: bool) {
        if let ReconcileTask::Repo { repo, trigger } = task {
            let mut state = self.inner.lock().expect("reconcile queue lock poisoned");
            state.in_flight.remove(repo);
            let action = if succeeded { "completed" } else { "failed" };
            self.persist_transition(&state, action, repo, trigger);
        }
    }

    /// Return the current number of queued tasks.
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .expect("reconcile queue lock poisoned")
            .queue
            .len()
    }

    /// Return the current number of in-flight repository tasks.
    pub fn in_flight_len(&self) -> usize {
        self.inner
            .lock()
            .expect("reconcile queue lock poisoned")
            .in_flight
            .len()
    }

    /// Return `true` when no tasks are queued.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Wait until a new item is enqueued.
    pub async fn notified(&self) {
        self.notify.notified().await;
    }

    fn persist_transition(
        &self,
        state: &QueueState,
        action: &str,
        repo: &RepoId,
        trigger: &ReconcileTrigger,
    ) {
        let Some(dir) = &self.persist_dir else {
            return;
        };

        let snapshot = state.to_snapshot();
        if let Err(err) = write_snapshot_atomic(&dir.join(QUEUE_SNAPSHOT_FILE), &snapshot) {
            warn!(
                queue_dir = %dir.display(),
                error = %err,
                "failed to persist reconciliation queue snapshot"
            );
        }

        let record = JournalRecord {
            ts: Utc::now().to_rfc3339(),
            action,
            repo,
            trigger,
        };
        if let Err(err) = append_journal_line(&dir.join(QUEUE_JOURNAL_FILE), &record) {
            warn!(
                queue_dir = %dir.display(),
                error = %err,
                "failed to append reconciliation queue journal entry"
            );
        }
    }
}

fn write_snapshot_atomic(path: &Path, snapshot: &QueueSnapshot) -> Result<()> {
    let parent = path.parent().ok_or_else(|| {
        DepotError::Internal(format!(
            "queue snapshot path '{}' has no parent",
            path.display()
        ))
    })?;
    fs::create_dir_all(parent)?;

    let bytes = serde_json::to_vec_pretty(snapshot)?;
    let seq = SNAPSHOT_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".tmp-queue-{}-{seq}", std::process::id()));

    let write_res = (|| -> std::io::Result<()> {
        let mut file = fs::File::create(&tmp_path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(DepotError::Io(err));
    }

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(DepotError::Io(err));
    }
    Ok(())
}

fn append_journal_line(path: &Path, record: &JournalRecord<'_>) -> Result<()> {
    let mut line = serde_json::to_vec(record)?;
    line.push(b'\n');
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(&line)?;
    Ok(())
}

/// Configuration for the periodic reconciliation worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconcilerConfig {
    /// Base interval between periodic reconciliation sweeps.
    /// A zero duration disables periodic sweeps while still processing queued webhook tasks.
    pub interval: Duration,
    /// Maximum jitter added to each periodic interval.
    pub max_jitter: Duration,
}

impl ReconcilerConfig {
    /// Build a [`ReconcilerConfig`] from seconds.
    pub fn from_seconds(interval_seconds: u64, jitter_seconds: u64) -> Self {
        Self {
            interval: Duration::from_secs(interval_seconds),
            max_jitter: Duration::from_secs(jitter_seconds),
        }
    }
}

/// Background worker that drains deduplicated webhook sync requests and runs
/// periodic jittered reconciliation sweeps until the shutdown token triggers.
pub struct Reconciler {
    config: ReconcilerConfig,
    queue: ReconcileQueue,
    metrics: Metrics,
    handler: Arc<dyn ReconcileHandler>,
    rng_state: AtomicU64,
}

impl Reconciler {
    /// Construct a new [`Reconciler`].
    pub fn new(
        config: ReconcilerConfig,
        queue: ReconcileQueue,
        metrics: Metrics,
        handler: Arc<dyn ReconcileHandler>,
    ) -> Self {
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9e37_79b9_7f4a_7c15);
        Self {
            config,
            queue,
            metrics,
            handler,
            rng_state: AtomicU64::new(seed ^ 0xa076_1d64_78bd_642f),
        }
    }

    /// Compute the next periodic sleep duration with deterministic pseudo-random jitter
    /// in `[interval, interval + max_jitter]`.
    pub fn next_interval(&self) -> Duration {
        let max_millis = self.config.max_jitter.as_millis();
        if max_millis == 0 {
            return self.config.interval;
        }
        // SplitMix64 step for lightweight jitter without extra crate dependencies.
        let mut z = self
            .rng_state
            .fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed)
            .wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;

        let jitter_millis = u128::from(z) % (max_millis + 1);
        self.config.interval + Duration::from_millis(jitter_millis as u64)
    }

    async fn execute_task(&self, task: ReconcileTask) {
        let trigger_label = match &task {
            ReconcileTask::Repo { trigger, .. } => trigger.metric_label(),
            ReconcileTask::PeriodicSweep => "periodic",
        };

        let succeeded = match self.handler.handle(task.clone()).await {
            Ok(()) => {
                self.metrics.record_reconcile_run(trigger_label, "ok");
                true
            }
            Err(err) => {
                warn!(trigger = trigger_label, error = %err, "reconciliation run failed");
                self.metrics.record_reconcile_run(trigger_label, "error");
                false
            }
        };

        self.queue.complete_task(&task, succeeded);
    }

    /// Run the reconciliation loop until `shutdown_rx` becomes `true`.
    ///
    /// Shutdown wakes the loop immediately via `tokio::select!` without waiting
    /// for any sleep timer to expire.
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) {
        info!(
            interval_secs = self.config.interval.as_secs(),
            max_jitter_secs = self.config.max_jitter.as_secs(),
            "reconciler worker started"
        );

        let periodic_enabled = !self.config.interval.is_zero();
        let next_tick = tokio::time::sleep(if periodic_enabled {
            self.next_interval()
        } else {
            Duration::from_secs(3600)
        });
        tokio::pin!(next_tick);

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            while let Some(task) = self.queue.pop() {
                if *shutdown_rx.borrow() {
                    info!("reconciler worker stopping on shutdown");
                    return;
                }
                self.execute_task(task).await;
            }

            tokio::select! {
                biased;

                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                () = self.queue.notified() => {
                    // Loop back to drain newly queued work.
                }
                () = &mut next_tick, if periodic_enabled => {
                    self.execute_task(ReconcileTask::PeriodicSweep).await;
                    let delay = self.next_interval();
                    next_tick.as_mut().reset(tokio::time::Instant::now() + delay);
                }
            }
        }

        info!("reconciler worker stopped cleanly");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use agent_depot::{ForgeEventKind, VERSION};

    struct RecordingHandler {
        tasks: Arc<Mutex<Vec<ReconcileTask>>>,
        count: Arc<AtomicUsize>,
    }

    impl ReconcileHandler for RecordingHandler {
        fn handle<'a>(
            &'a self,
            task: ReconcileTask,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
            let tasks = self.tasks.clone();
            let count = self.count.clone();
            Box::pin(async move {
                tasks.lock().unwrap().push(task);
                count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    #[test]
    fn queue_deduplicates_pending_repositories() {
        let queue = ReconcileQueue::new();
        let repo = RepoId::new("github", "ergondev", "agent-depot").unwrap();

        let event = ForgeEvent {
            delivery_id: Some("d-1".to_string()),
            repo: Some(repo.clone()),
            kind: ForgeEventKind::Push {
                ref_name: "refs/heads/main".to_string(),
                after_sha: "abc123".to_string(),
            },
        };

        assert!(queue.enqueue_forge_event(&event));
        assert!(!queue.enqueue_forge_event(&event));
        assert_eq!(queue.len(), 1);

        // Ping events do not enqueue a repo sync.
        let ping = ForgeEvent {
            delivery_id: Some("d-2".to_string()),
            repo: Some(repo.clone()),
            kind: ForgeEventKind::Ping,
        };
        assert!(!queue.enqueue_forge_event(&ping));

        let popped = queue.pop().expect("queued task");
        assert!(matches!(popped, ReconcileTask::Repo { repo: ref r, .. } if r == &repo));
        assert!(queue.is_empty());
        queue.complete_task(&popped, true);

        // After popping, the same repo can be enqueued again.
        assert!(queue.enqueue_forge_event(&event));
        assert_eq!(queue.len(), 1);
    }

    #[test]
    fn persistent_queue_replays_pending_and_in_flight_after_restart() {
        let seq = SNAPSHOT_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "agent-depot-queue-test-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);

        let repo_a = RepoId::new("github", "ergondev", "repo-a").unwrap();
        let repo_b = RepoId::new("github", "ergondev", "repo-b").unwrap();

        {
            let q = ReconcileQueue::open_persistent(&dir).expect("open queue");
            assert!(q.enqueue_repo(repo_a.clone(), ReconcileTrigger::Manual));
            assert!(q.enqueue_repo(repo_b.clone(), ReconcileTrigger::Periodic));

            // Pop repo_a without calling complete_task to simulate a crash mid-sync.
            let popped = q.pop().expect("pop repo_a");
            assert!(matches!(popped, ReconcileTask::Repo { ref repo, .. } if repo == &repo_a));
            assert_eq!(q.in_flight_len(), 1);
            assert_eq!(q.len(), 1);
        }

        // Re-open from disk: both in-flight repo_a and pending repo_b must be replayed.
        let recovered = ReconcileQueue::open_persistent(&dir).expect("reopen queue");
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered.in_flight_len(), 0);

        let first = recovered.pop().expect("first replayed");
        let second = recovered.pop().expect("second replayed");
        recovered.complete_task(&first, true);
        recovered.complete_task(&second, true);

        assert!(recovered.is_empty());
        assert!(dir.join(QUEUE_JOURNAL_FILE).is_file());

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn reconciler_runs_tasks_periodic_sweeps_and_shuts_down_immediately() {
        let metrics = Metrics::new("test-node", VERSION, "standalone").unwrap();
        let queue = ReconcileQueue::new();
        let tasks = Arc::new(Mutex::new(Vec::new()));
        let count = Arc::new(AtomicUsize::new(0));
        let handler = Arc::new(RecordingHandler {
            tasks: tasks.clone(),
            count: count.clone(),
        });

        let reconciler = Reconciler::new(
            ReconcilerConfig {
                interval: Duration::from_secs(3600),
                max_jitter: Duration::from_secs(60),
            },
            queue.clone(),
            metrics.clone(),
            handler,
        );

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let worker = tokio::spawn(reconciler.run(shutdown_rx));

        let repo = RepoId::new("github", "ergondev", "agent-depot").unwrap();
        queue.enqueue_repo(repo.clone(), ReconcileTrigger::Manual);

        tokio::time::timeout(Duration::from_secs(2), async {
            while count.load(Ordering::SeqCst) < 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("reconciler processed queued task");

        // Trigger shutdown while a 1-hour periodic timer is pending; must return promptly.
        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_millis(500), worker)
            .await
            .expect("reconciler did not block on periodic sleep timer")
            .expect("reconciler task panicked");

        let rendered = metrics.render_text().unwrap();
        assert!(
            rendered
                .contains("agent_depot_reconcile_runs_total{result=\"ok\",trigger=\"manual\"} 1")
        );
    }
}
