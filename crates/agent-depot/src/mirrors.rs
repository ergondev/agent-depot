use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use chrono::{DateTime, Utc};
use tokio::process::Command;
use tokio::sync::{Mutex, OwnedMutexGuard, RwLock};
use tracing::{debug, info, warn};

use crate::config::StorageConfig;
use crate::domain::{MirrorState, MirrorStatus, RepoId};
use crate::error::{DepotError, Result};
use crate::forge::redact_url_credentials;

const LOCK_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);
const LOCK_RETRY_INTERVAL: Duration = Duration::from_millis(25);

/// Filesystem layout helper compatible with `git-base`.
///
/// Layout invariants:
/// - Bare mirrors live at `<mirrors_dir>/<org>/<repo>`.
/// - Read-only reference `.base` checkouts live at `<worktrees_dir>/<org>/.base/<repo>`.
/// - Lockfiles live at `<mirrors_dir>/.locks/<org>/<repo>.lock`.
/// - User task worktrees under `<worktrees_dir>/<org>/<task>/<repo>` are never touched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirrorLayout {
    mirrors_dir: PathBuf,
    worktrees_dir: PathBuf,
}

impl MirrorLayout {
    /// Create a new [`MirrorLayout`] from explicit mirrors and worktrees roots.
    pub fn new(mirrors_dir: impl Into<PathBuf>, worktrees_dir: impl Into<PathBuf>) -> Self {
        Self {
            mirrors_dir: mirrors_dir.into(),
            worktrees_dir: worktrees_dir.into(),
        }
    }

    /// Create a [`MirrorLayout`] from [`StorageConfig`].
    pub fn from_storage_config(storage: &StorageConfig) -> Self {
        Self::new(storage.mirrors_dir.clone(), storage.worktrees_dir.clone())
    }

    /// Return the root directory for bare mirrors.
    pub fn mirrors_dir(&self) -> &Path {
        &self.mirrors_dir
    }

    /// Return the root directory for managed worktrees (including `.base`).
    pub fn worktrees_dir(&self) -> &Path {
        &self.worktrees_dir
    }

    /// Validate an `org` or `repo` path segment to prevent path traversal and reserved names.
    pub fn validate_segment(label: &str, segment: &str) -> Result<()> {
        if segment.is_empty() {
            return Err(DepotError::InvalidRepoId(format!(
                "{label} must not be empty"
            )));
        }
        if segment == "."
            || segment == ".."
            || segment.starts_with('.')
            || segment.contains("..")
            || segment.contains('/')
            || segment.contains('\\')
            || segment.contains('\0')
        {
            return Err(DepotError::InvalidRepoId(format!(
                "invalid {label} segment '{segment}': path traversal or hidden name is not allowed"
            )));
        }
        if !segment
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        {
            return Err(DepotError::InvalidRepoId(format!(
                "invalid {label} segment '{segment}': contains disallowed characters"
            )));
        }
        Ok(())
    }

    /// Compute the canonical bare mirror path `<mirrors_dir>/<org>/<repo>`.
    pub fn bare_path(&self, org: &str, repo: &str) -> Result<PathBuf> {
        Self::validate_segment("org", org)?;
        Self::validate_segment("repo", repo)?;
        Ok(self.mirrors_dir.join(org).join(repo))
    }

    /// Compute the canonical `.base` checkout path `<worktrees_dir>/<org>/.base/<repo>`.
    pub fn base_path(&self, org: &str, repo: &str) -> Result<PathBuf> {
        Self::validate_segment("org", org)?;
        Self::validate_segment("repo", repo)?;
        Ok(self.worktrees_dir.join(org).join(".base").join(repo))
    }

    /// Compute the canonical task directory path `<worktrees_dir>/<org>/<task>`.
    pub fn task_dir(&self, org: &str, task: &str) -> Result<PathBuf> {
        Self::validate_segment("org", org)?;
        Self::validate_segment("task", task)?;
        Ok(self.worktrees_dir.join(org).join(task))
    }

    /// Compute the canonical task worktree path `<worktrees_dir>/<org>/<task>/<repo>`.
    pub fn task_path(&self, org: &str, task: &str, repo: &str) -> Result<PathBuf> {
        Self::validate_segment("org", org)?;
        Self::validate_segment("task", task)?;
        Self::validate_segment("repo", repo)?;
        Ok(self.worktrees_dir.join(org).join(task).join(repo))
    }

    /// Compute the per-repository lockfile path `<mirrors_dir>/.locks/<org>/<repo>.lock`.
    pub fn lock_path(&self, org: &str, repo: &str) -> Result<PathBuf> {
        Self::validate_segment("org", org)?;
        Self::validate_segment("repo", repo)?;
        Ok(self
            .mirrors_dir
            .join(".locks")
            .join(org)
            .join(format!("{repo}.lock")))
    }

    /// Compute the canonical bare mirror path for a [`RepoId`].
    pub fn bare_path_for(&self, repo: &RepoId) -> Result<PathBuf> {
        self.bare_path(&repo.owner, &repo.name)
    }

    /// Compute the canonical `.base` checkout path for a [`RepoId`].
    pub fn base_path_for(&self, repo: &RepoId) -> Result<PathBuf> {
        self.base_path(&repo.owner, &repo.name)
    }

    /// Compute the per-repository lockfile path for a [`RepoId`].
    pub fn lock_path_for(&self, repo: &RepoId) -> Result<PathBuf> {
        self.lock_path(&repo.owner, &repo.name)
    }
}

struct RepoLockGuard {
    _async_guard: OwnedMutexGuard<()>,
    lock_file: PathBuf,
}

impl Drop for RepoLockGuard {
    fn drop(&mut self) {
        if let Err(err) = std::fs::remove_file(&self.lock_file)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            warn!(
                lock_file = %self.lock_file.display(),
                error = %err,
                "failed to remove mirror lockfile"
            );
        }
    }
}

type RepoKey = (String, String);
type RepoLockMap = HashMap<RepoKey, Arc<Mutex<()>>>;

/// Manages bare git mirrors and read-only `.base` checkouts in `git-base` layout.
#[derive(Clone)]
pub struct MirrorManager {
    layout: MirrorLayout,
    locks: Arc<Mutex<RepoLockMap>>,
    states: Arc<RwLock<HashMap<RepoKey, MirrorStatus>>>,
}

impl MirrorManager {
    /// Create a new [`MirrorManager`] for the given [`MirrorLayout`].
    pub fn new(layout: MirrorLayout) -> Self {
        Self {
            layout,
            locks: Arc::new(Mutex::new(HashMap::new())),
            states: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Create a [`MirrorManager`] directly from [`StorageConfig`].
    pub fn from_storage_config(storage: &StorageConfig) -> Self {
        Self::new(MirrorLayout::from_storage_config(storage))
    }

    /// Borrow the underlying [`MirrorLayout`].
    pub fn layout(&self) -> &MirrorLayout {
        &self.layout
    }

    /// Synchronize a repository mirror from `upstream_url` and fast-forward its `.base` checkout.
    ///
    /// Performs an initial `git clone --mirror` if the bare mirror does not exist yet,
    /// or `git remote update --prune` if it already exists, followed by updating
    /// `<worktrees_dir>/<org>/.base/<repo>` to the default branch HEAD.
    pub async fn sync_repo(&self, repo: &RepoId, upstream_url: &str) -> Result<MirrorStatus> {
        self.sync_repo_with_options(repo, upstream_url, None, false)
            .await
    }

    /// Synchronize a repository mirror from `upstream_url` with optional Git `bundle-uri`
    /// priming and partial-clone promisor filtering (`--filter=blob:none`).
    pub async fn sync_repo_with_options(
        &self,
        repo: &RepoId,
        upstream_url: &str,
        bundle_uri: Option<&str>,
        partial_clone: bool,
    ) -> Result<MirrorStatus> {
        validate_upstream_url(upstream_url)?;
        let bare_path = self.layout.bare_path_for(repo)?;
        let base_path = self.layout.base_path_for(repo)?;
        let lock_path = self.layout.lock_path_for(repo)?;

        let _lock = self.acquire_repo_lock(repo, lock_path).await?;
        let key = (repo.owner.clone(), repo.name.clone());

        {
            let mut states = self.states.write().await;
            states
                .entry(key.clone())
                .and_modify(|s| {
                    s.state = MirrorState::Syncing;
                    s.last_error = None;
                })
                .or_insert_with(|| MirrorStatus {
                    repo: repo.clone(),
                    org: repo.owner.clone(),
                    repo_name: repo.name.clone(),
                    state: MirrorState::Syncing,
                    default_branch: None,
                    head_sha: None,
                    last_synced_at: None,
                    last_error: None,
                    size_bytes: 0,
                    bare_path: bare_path.clone(),
                    base_path: base_path.clone(),
                });
        }

        match self
            .sync_repo_locked(
                repo,
                upstream_url,
                &bare_path,
                &base_path,
                bundle_uri,
                partial_clone,
            )
            .await
        {
            Ok(status) => {
                let mut states = self.states.write().await;
                states.insert(key, status.clone());
                Ok(status)
            }
            Err(err) => {
                let mut states = self.states.write().await;
                let failed = MirrorStatus {
                    repo: repo.clone(),
                    org: repo.owner.clone(),
                    repo_name: repo.name.clone(),
                    state: MirrorState::Failed,
                    default_branch: None,
                    head_sha: None,
                    last_synced_at: states.get(&key).and_then(|s| s.last_synced_at),
                    last_error: Some(err.to_string()),
                    size_bytes: dir_size_bytes(&bare_path),
                    bare_path,
                    base_path,
                };
                states.insert(key, failed);
                Err(err)
            }
        }
    }

    /// Re-synchronize an already-initialized mirror using its configured `origin` remote URL.
    pub async fn sync_existing_repo(&self, repo: &RepoId) -> Result<MirrorStatus> {
        let bare_path = self.layout.bare_path_for(repo)?;
        if !is_bare_git_repo(&bare_path) {
            return Err(DepotError::NotFound(format!(
                "mirror for '{repo}' does not exist at {}",
                bare_path.display()
            )));
        }

        let origin_url = run_git(&bare_path, &["config", "--get", "remote.origin.url"]).await?;
        let origin_url = origin_url.trim();
        if origin_url.is_empty() {
            return Err(DepotError::Mirror(format!(
                "mirror '{}' has no remote.origin.url configured",
                repo
            )));
        }

        self.sync_repo(repo, origin_url).await
    }

    /// List all managed mirrors on disk merged with in-memory runtime state.
    pub async fn list_mirrors(&self) -> Result<Vec<MirrorStatus>> {
        let cached = self.states.read().await.clone();
        let mut by_key: HashMap<(String, String), MirrorStatus> = HashMap::new();

        let mirrors_root = self.layout.mirrors_dir();
        if mirrors_root.exists() {
            let mut org_entries = tokio::fs::read_dir(mirrors_root).await?;
            while let Some(org_entry) = org_entries.next_entry().await? {
                let org_name = org_entry.file_name().to_string_lossy().into_owned();
                if org_name.starts_with('.') {
                    continue;
                }
                let org_ft = org_entry.file_type().await?;
                if !org_ft.is_dir() {
                    continue;
                }
                if MirrorLayout::validate_segment("org", &org_name).is_err() {
                    continue;
                }

                let mut repo_entries = tokio::fs::read_dir(org_entry.path()).await?;
                while let Some(repo_entry) = repo_entries.next_entry().await? {
                    let repo_name = repo_entry.file_name().to_string_lossy().into_owned();
                    if repo_name.starts_with('.') {
                        continue;
                    }
                    let repo_ft = repo_entry.file_type().await?;
                    if !repo_ft.is_dir() {
                        continue;
                    }
                    if MirrorLayout::validate_segment("repo", &repo_name).is_err() {
                        continue;
                    }

                    let bare_path = repo_entry.path();
                    if !is_bare_git_repo(&bare_path) {
                        continue;
                    }

                    let key = (org_name.clone(), repo_name.clone());
                    let base_path = self.layout.base_path(&org_name, &repo_name)?;
                    let cached_entry = cached.get(&key);

                    let forge = cached_entry
                        .map(|s| s.repo.forge.clone())
                        .unwrap_or_else(|| "git".to_string());
                    let repo_id = RepoId::new(forge, &org_name, &repo_name)?;

                    let (default_branch, head_sha) = inspect_bare_head(&bare_path).await;
                    let last_synced_at = cached_entry
                        .and_then(|s| s.last_synced_at)
                        .or_else(|| infer_last_synced_at(&bare_path));
                    let state = cached_entry.map(|s| s.state).unwrap_or(MirrorState::Ready);
                    let last_error = cached_entry.and_then(|s| s.last_error.clone());
                    let size_bytes = dir_size_bytes(&bare_path);

                    by_key.insert(
                        key,
                        MirrorStatus {
                            repo: repo_id,
                            org: org_name.clone(),
                            repo_name: repo_name.clone(),
                            state,
                            default_branch,
                            head_sha,
                            last_synced_at,
                            last_error,
                            size_bytes,
                            bare_path,
                            base_path,
                        },
                    );
                }
            }
        }

        for (key, status) in cached {
            by_key.entry(key).or_insert(status);
        }

        let mut list: Vec<MirrorStatus> = by_key.into_values().collect();
        list.sort_by(|a, b| {
            a.org
                .cmp(&b.org)
                .then_with(|| a.repo_name.cmp(&b.repo_name))
        });
        Ok(list)
    }

    /// Export a deterministic `.tar.gz` archive snapshot for `git_ref` to `output_path`.
    ///
    /// Returns the size of the written archive in bytes.
    pub async fn export_archive(
        &self,
        repo: &RepoId,
        git_ref: &str,
        output_path: &Path,
    ) -> Result<u64> {
        validate_git_ref(git_ref)?;
        let bare_path = self.layout.bare_path_for(repo)?;
        let lock_path = self.layout.lock_path_for(repo)?;

        let _lock = self.acquire_repo_lock(repo, lock_path).await?;

        if !is_bare_git_repo(&bare_path) {
            return Err(DepotError::NotFound(format!(
                "mirror for '{repo}' does not exist"
            )));
        }

        let rev_spec = format!("{git_ref}^{{commit}}");
        let resolved_sha = run_git(&bare_path, &["rev-parse", "--verify", &rev_spec])
            .await
            .map_err(|_| {
                DepotError::NotFound(format!("git ref '{git_ref}' not found in mirror '{repo}'"))
            })?;
        let resolved_sha = resolved_sha.trim();

        if let Some(parent) = output_path.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent).await?;
        }

        let prefix = format!("{}/", repo.name);
        let output_str = output_path.to_str().ok_or_else(|| {
            DepotError::Mirror("archive output path is not valid UTF-8".to_string())
        })?;

        run_git(
            &bare_path,
            &[
                "archive",
                "--format=tar.gz",
                "--prefix",
                &prefix,
                "-o",
                output_str,
                resolved_sha,
            ],
        )
        .await?;

        let meta = tokio::fs::metadata(output_path).await?;
        Ok(meta.len())
    }

    async fn acquire_repo_lock(&self, repo: &RepoId, lock_path: PathBuf) -> Result<RepoLockGuard> {
        let key = (repo.owner.clone(), repo.name.clone());
        let repo_mutex = {
            let mut map = self.locks.lock().await;
            map.entry(key)
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };

        let async_guard = repo_mutex.lock_owned().await;

        if let Some(parent) = lock_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        let deadline = tokio::time::Instant::now() + LOCK_ACQUIRE_TIMEOUT;
        loop {
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&lock_path)
            {
                Ok(mut file) => {
                    let _ = writeln!(
                        file,
                        "pid={} at={}",
                        std::process::id(),
                        Utc::now().to_rfc3339()
                    );
                    return Ok(RepoLockGuard {
                        _async_guard: async_guard,
                        lock_file: lock_path,
                    });
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(DepotError::Mirror(format!(
                            "timed out waiting for lockfile {}",
                            lock_path.display()
                        )));
                    }
                    tokio::time::sleep(LOCK_RETRY_INTERVAL).await;
                }
                Err(err) => return Err(DepotError::Io(err)),
            }
        }
    }

    async fn sync_repo_locked(
        &self,
        repo: &RepoId,
        upstream_url: &str,
        bare_path: &Path,
        base_path: &Path,
        bundle_uri: Option<&str>,
        partial_clone: bool,
    ) -> Result<MirrorStatus> {
        if let Some(parent) = bare_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        if is_bare_git_repo(bare_path) {
            debug!(repo = %repo, bare_path = %bare_path.display(), "updating existing bare mirror");
            let current_origin = run_git(bare_path, &["config", "--get", "remote.origin.url"])
                .await
                .ok()
                .map(|s| s.trim().to_string());
            if current_origin.as_deref() != Some(upstream_url) {
                run_git(bare_path, &["remote", "set-url", "origin", upstream_url]).await?;
            }
            configure_bare_mirror_gc_guards(bare_path).await?;
            run_git(bare_path, &["remote", "update", "--prune"]).await?;
        } else {
            info!(repo = %repo, bare_path = %bare_path.display(), "cloning new bare mirror");
            let parent = bare_path.parent().ok_or_else(|| {
                DepotError::Mirror("bare mirror path has no parent directory".to_string())
            })?;
            let tmp_name = format!(
                ".tmp-{}-{}-{}",
                repo.name,
                std::process::id(),
                Utc::now().timestamp_nanos_opt().unwrap_or_default()
            );
            let tmp_path = parent.join(tmp_name);
            let tmp_str = tmp_path.to_str().ok_or_else(|| {
                DepotError::Mirror("temporary bare mirror path is not valid UTF-8".to_string())
            })?;

            let mut clone_args: Vec<String> = Vec::new();
            let normalized_bundle_uri = bundle_uri.map(str::trim).filter(|s| !s.is_empty());
            if normalized_bundle_uri.is_some() {
                clone_args.push("-c".to_string());
                clone_args.push("transfer.bundleURI=true".to_string());
            }
            clone_args.push("clone".to_string());
            clone_args.push("--mirror".to_string());
            if partial_clone {
                clone_args.push("--filter=blob:none".to_string());
            }
            if let Some(uri) = normalized_bundle_uri {
                clone_args.push(format!("--bundle-uri={uri}"));
            }
            clone_args.push("--".to_string());
            clone_args.push(upstream_url.to_string());
            clone_args.push(tmp_str.to_string());

            let clone_arg_refs: Vec<&str> = clone_args.iter().map(String::as_str).collect();
            let clone_res = run_git(parent, &clone_arg_refs).await;
            if let Err(err) = clone_res {
                let _ = tokio::fs::remove_dir_all(&tmp_path).await;
                return Err(err);
            }

            if bare_path.exists() {
                tokio::fs::remove_dir_all(bare_path).await?;
            }
            tokio::fs::rename(&tmp_path, bare_path).await?;
            configure_bare_mirror_gc_guards(bare_path).await?;
        }

        let (default_branch, head_sha) = inspect_bare_head(bare_path).await;

        if let Some(sha) = head_sha.as_deref() {
            sync_base_checkout(bare_path, base_path, default_branch.as_deref(), sha).await?;
        }

        let now = Utc::now();
        let size_bytes = dir_size_bytes(bare_path);

        Ok(MirrorStatus {
            repo: repo.clone(),
            org: repo.owner.clone(),
            repo_name: repo.name.clone(),
            state: MirrorState::Ready,
            default_branch,
            head_sha,
            last_synced_at: Some(now),
            last_error: None,
            size_bytes,
            bare_path: bare_path.to_path_buf(),
            base_path: base_path.to_path_buf(),
        })
    }
}

/// Configure safe garbage-collection guards and partial-clone promisor flags on a bare mirror
/// so objects referenced by `.base` or active task worktrees are never pruned mid-task and
/// downstream pods/nodes can clone with `--filter=blob:none`.
async fn configure_bare_mirror_gc_guards(bare_path: &Path) -> Result<()> {
    for (key, value) in [
        ("gc.pruneExpire", "never"),
        ("gc.auto", "0"),
        ("gc.worktreePruneExpire", "never"),
        ("repack.writeBitmaps", "false"),
        ("gc.cruftPacks", "true"),
        ("uploadpack.allowFilter", "true"),
        ("uploadpack.allowAnySHA1InWant", "true"),
    ] {
        run_git(bare_path, &["config", key, value]).await?;
    }
    Ok(())
}

/// Synchronize `<worktrees_dir>/<org>/.base/<repo>` as a standalone normal Git repository
/// sharing objects with the bare mirror via `objects/info/alternates` and using relative
/// worktree paths for portability across container bind mounts.
async fn sync_base_checkout(
    bare_path: &Path,
    base_path: &Path,
    default_branch: Option<&str>,
    head_sha: &str,
) -> Result<()> {
    if let Some(parent) = base_path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    let git_dir = base_path.join(".git");
    if git_dir.is_file() {
        // Migrate legacy worktree-attached `.base` checkout (where `.git` is a gitfile
        // pointing into the bare mirror) to a standalone normal Git repository.
        info!(
            base_path = %base_path.display(),
            "migrating legacy linked-worktree .base to standalone normal git repository"
        );
        tokio::fs::remove_dir_all(base_path).await?;
    }

    if !git_dir.is_dir() {
        if base_path.exists() {
            tokio::fs::remove_dir_all(base_path).await?;
        }
        tokio::fs::create_dir_all(base_path).await?;
        run_git(base_path, &["init"]).await?;
    }

    let bare_str = bare_path
        .to_str()
        .ok_or_else(|| DepotError::Mirror("bare mirror path is not valid UTF-8".to_string()))?;

    // Ensure `origin` points at the bare mirror with standard fetch refspec.
    let current_origin = run_git(base_path, &["config", "--get", "remote.origin.url"])
        .await
        .ok()
        .map(|s| s.trim().to_string());
    if current_origin.is_none() {
        run_git(base_path, &["remote", "add", "origin", bare_str]).await?;
    } else if current_origin.as_deref() != Some(bare_str) {
        run_git(base_path, &["remote", "set-url", "origin", bare_str]).await?;
    }
    run_git(
        base_path,
        &[
            "config",
            "remote.origin.fetch",
            "+refs/heads/*:refs/remotes/origin/*",
        ],
    )
    .await?;

    // Ensure objects/info/alternates points to the bare mirror's object store.
    write_alternates(bare_path, &git_dir).await?;

    // Enable relative worktree paths so attached task worktrees survive bind-mount changes.
    run_git(base_path, &["config", "worktree.useRelativePaths", "true"]).await?;

    // Fetch mirror refs into refs/remotes/origin/* without touching local task branches.
    run_git(base_path, &["fetch", "origin", "--prune"]).await?;

    let target_ref = default_branch
        .map(|branch| format!("refs/remotes/origin/{branch}"))
        .unwrap_or_else(|| head_sha.to_string());

    let checkout_target = if run_git(base_path, &["rev-parse", "--verify", &target_ref])
        .await
        .is_ok()
    {
        target_ref
    } else {
        head_sha.to_string()
    };

    run_git(
        base_path,
        &["checkout", "--detach", "--force", &checkout_target],
    )
    .await?;
    run_git(base_path, &["reset", "--hard", &checkout_target]).await?;
    run_git(base_path, &["clean", "-fdx"]).await?;
    Ok(())
}

async fn write_alternates(bare_path: &Path, base_git_dir: &Path) -> Result<()> {
    let bare_objects = bare_path.join("objects");
    let canonical_objects =
        std::fs::canonicalize(&bare_objects).unwrap_or_else(|_| bare_objects.clone());
    let objects_str = canonical_objects.to_str().ok_or_else(|| {
        DepotError::Mirror("bare mirror objects path is not valid UTF-8".to_string())
    })?;

    let info_dir = base_git_dir.join("objects").join("info");
    tokio::fs::create_dir_all(&info_dir).await?;
    let alternates_path = info_dir.join("alternates");

    let existing = tokio::fs::read_to_string(&alternates_path)
        .await
        .unwrap_or_default();
    let mut lines: Vec<String> = existing
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(ToOwned::to_owned)
        .collect();

    if !lines.iter().any(|l| l == objects_str) {
        lines.push(objects_str.to_string());
        let mut content = lines.join("\n");
        content.push('\n');
        tokio::fs::write(&alternates_path, content).await?;
    }

    Ok(())
}

async fn inspect_bare_head(bare_path: &Path) -> (Option<String>, Option<String>) {
    if let Ok(branch_out) = run_git(bare_path, &["symbolic-ref", "--short", "HEAD"]).await {
        let branch = branch_out.trim().to_string();
        if !branch.is_empty() {
            let ref_spec = format!("refs/heads/{branch}^{{commit}}");
            if let Ok(sha) = run_git(bare_path, &["rev-parse", "--verify", &ref_spec]).await {
                return (Some(branch), Some(sha.trim().to_string()));
            }
        }
    }

    for candidate in ["main", "master"] {
        let ref_spec = format!("refs/heads/{candidate}^{{commit}}");
        if let Ok(sha) = run_git(bare_path, &["rev-parse", "--verify", &ref_spec]).await {
            return (Some(candidate.to_string()), Some(sha.trim().to_string()));
        }
    }

    if let Ok(heads) = run_git(
        bare_path,
        &[
            "for-each-ref",
            "--format=%(refname:short) %(objectname)",
            "--count=1",
            "refs/heads",
        ],
    )
    .await
    {
        let line = heads.trim();
        if let Some((branch, sha)) = line.split_once(' ') {
            return (Some(branch.to_string()), Some(sha.to_string()));
        }
    }

    (None, None)
}

fn is_bare_git_repo(path: &Path) -> bool {
    path.is_dir() && path.join("HEAD").is_file() && path.join("objects").is_dir()
}

fn infer_last_synced_at(bare_path: &Path) -> Option<DateTime<Utc>> {
    let candidate = bare_path.join("FETCH_HEAD");
    let meta = std::fs::metadata(&candidate)
        .or_else(|_| std::fs::metadata(bare_path.join("HEAD")))
        .ok()?;
    let modified: SystemTime = meta.modified().ok()?;
    Some(DateTime::<Utc>::from(modified))
}

fn dir_size_bytes(path: &Path) -> u64 {
    if !path.exists() {
        return 0;
    }
    let mut total = 0u64;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            } else if meta.is_dir() {
                stack.push(entry.path());
            }
        }
    }
    total
}

fn validate_upstream_url(url: &str) -> Result<()> {
    let trimmed = url.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') || trimmed.contains('\0') {
        return Err(DepotError::Mirror(format!(
            "invalid upstream URL '{}'",
            redact_url_credentials(url)
        )));
    }
    Ok(())
}

fn validate_git_ref(git_ref: &str) -> Result<()> {
    if git_ref.is_empty()
        || git_ref.starts_with('-')
        || git_ref.contains("..")
        || git_ref.contains('\0')
        || git_ref.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(DepotError::Mirror(format!("invalid git ref '{git_ref}'")));
    }
    Ok(())
}

async fn run_git(cwd: &Path, args: &[&str]) -> Result<String> {
    let output = Command::new("git")
        .arg("-c")
        .arg("safe.directory=*")
        .args(args)
        .current_dir(cwd)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .await?;

    if !output.status.success() {
        let stderr = redact_url_credentials(&String::from_utf8_lossy(&output.stderr))
            .trim()
            .to_string();
        let stdout = redact_url_credentials(&String::from_utf8_lossy(&output.stdout))
            .trim()
            .to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        let safe_args = redact_url_credentials(&args.join(" "));
        return Err(DepotError::Mirror(format!(
            "git {safe_args} failed (status {}): {detail}",
            output.status
        )));
    }

    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_computes_git_base_compatible_paths() {
        let layout = MirrorLayout::new("/srv/depot/mirrors", "/srv/depot/worktrees");
        assert_eq!(
            layout.bare_path("ergondev", "agent-depot").unwrap(),
            PathBuf::from("/srv/depot/mirrors/ergondev/agent-depot")
        );
        assert_eq!(
            layout.base_path("ergondev", "agent-depot").unwrap(),
            PathBuf::from("/srv/depot/worktrees/ergondev/.base/agent-depot")
        );
        assert_eq!(
            layout.lock_path("ergondev", "agent-depot").unwrap(),
            PathBuf::from("/srv/depot/mirrors/.locks/ergondev/agent-depot.lock")
        );
    }

    #[test]
    fn layout_rejects_path_traversal_and_invalid_names() {
        let layout = MirrorLayout::new("/srv/depot/mirrors", "/srv/depot/worktrees");
        for bad in [
            "",
            ".",
            "..",
            ".base",
            ".locks",
            "a/b",
            "a\\b",
            "foo..bar",
            "../escape",
            "repo name",
            "bad\0name",
        ] {
            assert!(
                layout.bare_path(bad, "repo").is_err(),
                "expected org '{bad}' to be rejected"
            );
            assert!(
                layout.bare_path("org", bad).is_err(),
                "expected repo '{bad}' to be rejected"
            );
            assert!(
                layout.base_path(bad, "repo").is_err(),
                "expected base org '{bad}' to be rejected"
            );
            assert!(
                layout.lock_path("org", bad).is_err(),
                "expected lock repo '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn validates_git_ref_safety() {
        assert!(validate_git_ref("HEAD").is_ok());
        assert!(validate_git_ref("main").is_ok());
        assert!(validate_git_ref("refs/tags/v1.0.0").is_ok());

        assert!(validate_git_ref("").is_err());
        assert!(validate_git_ref("--upload-pack=evil").is_err());
        assert!(validate_git_ref("main..other").is_err());
        assert!(validate_git_ref("main branch").is_err());
    }
}
