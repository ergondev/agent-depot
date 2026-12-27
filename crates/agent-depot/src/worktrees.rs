use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use chrono::Utc;
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tokio::sync::{Mutex, OwnedMutexGuard};
use tracing::{info, warn};

use crate::config::StorageConfig;
use crate::error::{DepotError, Result};
use crate::mirrors::MirrorLayout;

const LOCK_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);
const LOCK_RETRY_INTERVAL: Duration = Duration::from_millis(25);

/// Metadata describing an active task worktree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeInfo {
    pub org: String,
    pub repo: String,
    pub task: String,
    pub path: PathBuf,
    pub branch: String,
    pub head_sha: String,
    pub dirty: bool,
    pub age_secs: u64,
}

/// Entry describing a worktree selected for sweeping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweptWorktree {
    pub org: String,
    pub repo: String,
    pub task: String,
    pub path: PathBuf,
    pub reason: String,
}

/// Entry describing a worktree skipped during sweeping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkippedWorktree {
    pub org: String,
    pub repo: String,
    pub task: String,
    pub path: PathBuf,
    pub reason: String,
}

/// Structured result of a worktree sweep operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepReport {
    pub dry_run: bool,
    pub swept: Vec<SweptWorktree>,
    pub skipped: Vec<SkippedWorktree>,
}

/// Request payload for creating a task worktree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateWorktreeParams {
    pub org: String,
    pub repo: String,
    pub task: String,
    pub branch: String,
    pub base_ref: String,
}

/// Result payload returned by finishing a task worktree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinishWorktreeResult {
    pub removed: bool,
    pub message: String,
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
                "failed to remove worktree lockfile"
            );
        }
    }
}

type RepoKey = (String, String);
type RepoLockMap = HashMap<RepoKey, Arc<Mutex<()>>>;

/// Manages isolated task worktrees over a `git-base` compatible [`MirrorLayout`].
///
/// Safety invariants (3-layer isolation):
/// - Layer 1: Bare mirrors live at `<mirrors_dir>/<org>/<repo>` and are never mutated or attached to worktrees.
/// - Layer 2: Standalone normal Git `.base` repositories live at `<worktrees_dir>/<org>/.base/<repo>`
///   with `objects/info/alternates` pointing at the bare mirror and `worktree.useRelativePaths = true`.
/// - Layer 3: Task worktrees live strictly at `<worktrees_dir>/<org>/<task>/<repo>` and attach to `.base`.
#[derive(Clone)]
pub struct WorktreeManager {
    layout: MirrorLayout,
    locks: Arc<Mutex<RepoLockMap>>,
}

impl WorktreeManager {
    /// Create a new [`WorktreeManager`] for the given [`MirrorLayout`].
    pub fn new(layout: MirrorLayout) -> Self {
        Self {
            layout,
            locks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Create a [`WorktreeManager`] directly from [`StorageConfig`].
    pub fn from_storage_config(storage: &StorageConfig) -> Self {
        Self::new(MirrorLayout::from_storage_config(storage))
    }

    /// Borrow the underlying [`MirrorLayout`].
    pub fn layout(&self) -> &MirrorLayout {
        &self.layout
    }

    /// Create an isolated task worktree at `<worktrees_dir>/<org>/<task>/<repo>`.
    pub async fn create_worktree(
        &self,
        org: &str,
        repo: &str,
        task: &str,
        branch: &str,
        base_ref: &str,
    ) -> Result<WorktreeInfo> {
        MirrorLayout::validate_segment("org", org)?;
        MirrorLayout::validate_segment("repo", repo)?;
        validate_task_segment(task)?;
        validate_branch_name(branch)?;
        validate_git_ref(base_ref)?;

        let base_path = self.layout.base_path(org, repo)?;
        let task_path = self.layout.task_path(org, task, repo)?;
        let lock_path = self.layout.lock_path(org, repo)?;

        let _lock = self.acquire_repo_lock(org, repo, lock_path).await?;

        if !is_base_git_repo(&base_path) {
            return Err(DepotError::NotFound(format!(
                ".base repository for '{org}/{repo}' does not exist or is not a standalone git repository at {}; sync the mirror first",
                base_path.display()
            )));
        }

        if task_path.exists() {
            return Err(DepotError::Conflict(format!(
                "task worktree already exists at {}",
                task_path.display()
            )));
        }

        let resolved_base = resolve_base_ref(&base_path, base_ref).await.map_err(|_| {
            DepotError::NotFound(format!(
                "base_ref '{base_ref}' not found in .base repository '{org}/{repo}'"
            ))
        })?;

        let branch_ref = format!("refs/heads/{branch}");
        if run_git(
            &base_path,
            &["show-ref", "--verify", "--quiet", &branch_ref],
        )
        .await
        .is_ok()
        {
            return Err(DepotError::Conflict(format!(
                "branch '{branch}' already exists in .base repository '{org}/{repo}'"
            )));
        }

        // Ensure relative worktree paths are enabled on `.base` before attaching a task worktree.
        run_git(&base_path, &["config", "worktree.useRelativePaths", "true"]).await?;

        if let Some(parent) = task_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        let task_str = task_path
            .to_str()
            .ok_or_else(|| DepotError::Worktree("task worktree path is not valid UTF-8".into()))?;

        info!(
            org,
            repo,
            task,
            branch,
            base_ref,
            path = %task_path.display(),
            "creating task worktree from .base"
        );

        let add_res = run_git(
            &base_path,
            &["worktree", "add", "-b", branch, task_str, &resolved_base],
        )
        .await;
        if let Err(err) = add_res {
            // Best-effort cleanup of an empty task dir if git failed before creating the worktree.
            if let Some(parent) = task_path.parent() {
                let _ = std::fs::remove_dir(parent);
            }
            return Err(err);
        }

        inspect_worktree(org, repo, task, &task_path).await
    }

    /// List active task worktrees under `<worktrees_dir>/<org>/<task>/<repo>`.
    ///
    /// Hidden directories (including `.base`) are always excluded.
    pub async fn list_worktrees(
        &self,
        org_filter: Option<&str>,
        repo_filter: Option<&str>,
    ) -> Result<Vec<WorktreeInfo>> {
        if let Some(org) = org_filter.filter(|s| !s.is_empty()) {
            MirrorLayout::validate_segment("org", org)?;
        }
        if let Some(repo) = repo_filter.filter(|s| !s.is_empty()) {
            MirrorLayout::validate_segment("repo", repo)?;
        }

        let mut results = Vec::new();
        let root = self.layout.worktrees_dir();
        if !root.exists() {
            return Ok(results);
        }

        let mut org_entries = tokio::fs::read_dir(root).await?;
        while let Some(org_entry) = org_entries.next_entry().await? {
            let org_name = org_entry.file_name().to_string_lossy().into_owned();
            if org_name.starts_with('.') {
                continue;
            }
            if let Some(filter) = org_filter.filter(|s| !s.is_empty())
                && org_name != filter
            {
                continue;
            }
            if !org_entry.file_type().await?.is_dir() {
                continue;
            }
            if MirrorLayout::validate_segment("org", &org_name).is_err() {
                continue;
            }

            let mut task_entries = tokio::fs::read_dir(org_entry.path()).await?;
            while let Some(task_entry) = task_entries.next_entry().await? {
                let task_name = task_entry.file_name().to_string_lossy().into_owned();
                if task_name.starts_with('.') || task_name == ".base" {
                    continue;
                }
                if !task_entry.file_type().await?.is_dir() {
                    continue;
                }
                if MirrorLayout::validate_segment("task", &task_name).is_err() {
                    continue;
                }

                let mut repo_entries = tokio::fs::read_dir(task_entry.path()).await?;
                while let Some(repo_entry) = repo_entries.next_entry().await? {
                    let repo_name = repo_entry.file_name().to_string_lossy().into_owned();
                    if repo_name.starts_with('.') {
                        continue;
                    }
                    if let Some(filter) = repo_filter.filter(|s| !s.is_empty())
                        && repo_name != filter
                    {
                        continue;
                    }
                    if !repo_entry.file_type().await?.is_dir() {
                        continue;
                    }
                    if MirrorLayout::validate_segment("repo", &repo_name).is_err() {
                        continue;
                    }

                    let wt_path = repo_entry.path();
                    if !wt_path.join(".git").exists() {
                        continue;
                    }

                    match inspect_worktree(&org_name, &repo_name, &task_name, &wt_path).await {
                        Ok(info) => results.push(info),
                        Err(err) => {
                            warn!(
                                path = %wt_path.display(),
                                error = %err,
                                "skipping unreadable task worktree"
                            );
                        }
                    }
                }
            }
        }

        results.sort_by(|a, b| {
            a.org
                .cmp(&b.org)
                .then_with(|| a.task.cmp(&b.task))
                .then_with(|| a.repo.cmp(&b.repo))
        });
        Ok(results)
    }

    /// Remove a task worktree safely after verifying it is not dirty (unless `force` is true).
    ///
    /// Never removes `.base` checkouts or bare mirrors.
    pub async fn finish_worktree(
        &self,
        org: &str,
        repo: &str,
        task: &str,
        force: bool,
    ) -> Result<()> {
        MirrorLayout::validate_segment("org", org)?;
        MirrorLayout::validate_segment("repo", repo)?;
        validate_task_segment(task)?;

        let bare_path = self.layout.bare_path(org, repo)?;
        let task_path = self.layout.task_path(org, task, repo)?;
        let base_path = self.layout.base_path(org, repo)?;
        let task_dir = self.layout.task_dir(org, task)?;
        let lock_path = self.layout.lock_path(org, repo)?;

        if task_path == base_path || task_path == bare_path {
            return Err(DepotError::InvalidRepoId(
                "refusing to remove protected .base or bare mirror path".to_string(),
            ));
        }

        let _lock = self.acquire_repo_lock(org, repo, lock_path).await?;

        if !task_path.exists() {
            return Err(DepotError::NotFound(format!(
                "task worktree '{org}/{task}/{repo}' does not exist"
            )));
        }

        let dirty = is_worktree_dirty(&task_path).await?;
        if dirty && !force {
            return Err(DepotError::Conflict(format!(
                "task worktree '{org}/{task}/{repo}' has uncommitted changes; pass force=true to remove"
            )));
        }

        let task_str = task_path
            .to_str()
            .ok_or_else(|| DepotError::Worktree("task worktree path is not valid UTF-8".into()))?;

        if is_base_git_repo(&base_path) {
            if force {
                run_git(&base_path, &["worktree", "remove", "--force", task_str]).await?;
            } else {
                run_git(&base_path, &["worktree", "remove", task_str]).await?;
            }
            run_git(&base_path, &["worktree", "prune"]).await?;
        } else {
            return Err(DepotError::NotFound(format!(
                ".base repository for '{org}/{repo}' does not exist at {}",
                base_path.display()
            )));
        }

        if task_path.exists() {
            return Err(DepotError::Worktree(format!(
                "task worktree path {} still exists after git worktree remove",
                task_path.display()
            )));
        }

        // Only remove the parent task directory if it is completely empty.
        let _ = std::fs::remove_dir(&task_dir);

        info!(org, repo, task, force, "finished task worktree");
        Ok(())
    }

    /// Safely sweep stale/merged clean task worktrees, skipping `.base` and dirty worktrees.
    pub async fn sweep_worktrees(&self, max_age_secs: u64, dry_run: bool) -> Result<SweepReport> {
        let worktrees = self.list_worktrees(None, None).await?;
        let mut swept = Vec::new();
        let mut skipped = Vec::new();

        for wt in worktrees {
            if wt.dirty {
                skipped.push(SkippedWorktree {
                    org: wt.org,
                    repo: wt.repo,
                    task: wt.task,
                    path: wt.path,
                    reason: "dirty".to_string(),
                });
                continue;
            }

            if wt.age_secs < max_age_secs {
                skipped.push(SkippedWorktree {
                    org: wt.org,
                    repo: wt.repo,
                    task: wt.task,
                    path: wt.path,
                    reason: "not_stale".to_string(),
                });
                continue;
            }

            let base_path = self.layout.base_path(&wt.org, &wt.repo)?;
            let merged = is_commit_merged_into_default(&base_path, &wt.head_sha).await;
            let reason = if merged { "stale_merged" } else { "stale" }.to_string();

            if dry_run {
                swept.push(SweptWorktree {
                    org: wt.org,
                    repo: wt.repo,
                    task: wt.task,
                    path: wt.path,
                    reason,
                });
                continue;
            }

            match self
                .finish_worktree(&wt.org, &wt.repo, &wt.task, false)
                .await
            {
                Ok(()) => swept.push(SweptWorktree {
                    org: wt.org,
                    repo: wt.repo,
                    task: wt.task,
                    path: wt.path,
                    reason,
                }),
                Err(err) => skipped.push(SkippedWorktree {
                    org: wt.org,
                    repo: wt.repo,
                    task: wt.task,
                    path: wt.path,
                    reason: format!("skipped: {err}"),
                }),
            }
        }

        Ok(SweepReport {
            dry_run,
            swept,
            skipped,
        })
    }

    async fn acquire_repo_lock(
        &self,
        org: &str,
        repo: &str,
        lock_path: PathBuf,
    ) -> Result<RepoLockGuard> {
        let key = (org.to_string(), repo.to_string());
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
                        return Err(DepotError::Worktree(format!(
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
}

fn validate_task_segment(task: &str) -> Result<()> {
    if task == ".base" {
        return Err(DepotError::InvalidRepoId(
            "task name '.base' is reserved".to_string(),
        ));
    }
    MirrorLayout::validate_segment("task", task)
}

fn validate_branch_name(branch: &str) -> Result<()> {
    if branch.is_empty()
        || branch.starts_with('-')
        || branch.starts_with('/')
        || branch.ends_with('/')
        || branch.ends_with(".lock")
        || branch.contains("..")
        || branch.contains("//")
        || branch.contains("@{")
        || branch.contains('\\')
        || branch.contains('\0')
        || branch.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(DepotError::Worktree(format!(
            "invalid branch name '{branch}'"
        )));
    }
    Ok(())
}

fn validate_git_ref(git_ref: &str) -> Result<()> {
    if git_ref.is_empty()
        || git_ref.starts_with('-')
        || git_ref.contains("..")
        || git_ref.contains('\\')
        || git_ref.contains('\0')
        || git_ref.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(DepotError::Worktree(format!("invalid git ref '{git_ref}'")));
    }
    Ok(())
}

fn is_base_git_repo(path: &Path) -> bool {
    path.is_dir() && path.join(".git").is_dir()
}

/// Resolve `base_ref` cleanly against `.base`.
///
/// Prefers `refs/remotes/origin/<ref>` when given a plain branch name (like `main`),
/// then falls back to verifying `<base_ref>^{commit}` directly (supporting `origin/main`,
/// `HEAD`, full refs, tags, and commit SHAs).
async fn resolve_base_ref(base_path: &Path, base_ref: &str) -> Result<String> {
    if !base_ref.starts_with("refs/") && !base_ref.starts_with("origin/") && base_ref != "HEAD" {
        let remote_spec = format!("refs/remotes/origin/{base_ref}^{{commit}}");
        if let Ok(sha) = run_git(base_path, &["rev-parse", "--verify", &remote_spec]).await {
            return Ok(sha.trim().to_string());
        }
    }

    let rev_spec = format!("{base_ref}^{{commit}}");
    let sha = run_git(base_path, &["rev-parse", "--verify", &rev_spec]).await?;
    Ok(sha.trim().to_string())
}

async fn inspect_worktree(org: &str, repo: &str, task: &str, path: &Path) -> Result<WorktreeInfo> {
    let branch = run_git(path, &["rev-parse", "--abbrev-ref", "HEAD"])
        .await?
        .trim()
        .to_string();
    let head_sha = run_git(path, &["rev-parse", "HEAD"])
        .await?
        .trim()
        .to_string();
    let dirty = is_worktree_dirty(path).await?;
    let age_secs = worktree_age_secs(path);

    Ok(WorktreeInfo {
        org: org.to_string(),
        repo: repo.to_string(),
        task: task.to_string(),
        path: path.to_path_buf(),
        branch,
        head_sha,
        dirty,
        age_secs,
    })
}

async fn is_worktree_dirty(path: &Path) -> Result<bool> {
    let out = run_git(path, &["status", "--porcelain"]).await?;
    Ok(!out.trim().is_empty())
}

async fn is_commit_merged_into_default(base_path: &Path, head_sha: &str) -> bool {
    if !is_base_git_repo(base_path) {
        return false;
    }
    let default_target = if let Ok(sym) = run_git(
        base_path,
        &["symbolic-ref", "--quiet", "refs/remotes/origin/HEAD"],
    )
    .await
    {
        sym.trim().to_string()
    } else if run_git(
        base_path,
        &["rev-parse", "--verify", "refs/remotes/origin/main"],
    )
    .await
    .is_ok()
    {
        "refs/remotes/origin/main".to_string()
    } else if run_git(
        base_path,
        &["rev-parse", "--verify", "refs/remotes/origin/master"],
    )
    .await
    .is_ok()
    {
        "refs/remotes/origin/master".to_string()
    } else {
        "HEAD".to_string()
    };

    run_git(
        base_path,
        &["merge-base", "--is-ancestor", head_sha, &default_target],
    )
    .await
    .is_ok()
}

fn worktree_age_secs(path: &Path) -> u64 {
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(_) => return 0,
    };
    let ts = meta
        .modified()
        .or_else(|_| meta.created())
        .unwrap_or_else(|_| SystemTime::now());
    SystemTime::now()
        .duration_since(ts)
        .map(|d| d.as_secs())
        .unwrap_or(0)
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
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        return Err(DepotError::Worktree(format!(
            "git {} failed (status {}): {detail}",
            args.join(" "),
            output.status
        )));
    }

    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_task_and_branch_names() {
        for bad_task in ["", ".", "..", ".base", ".hidden", "a/b", "a\\b", "a\0b"] {
            assert!(
                validate_task_segment(bad_task).is_err(),
                "expected task '{bad_task}' to be rejected"
            );
        }
        assert!(validate_task_segment("mo-frrz0d").is_ok());

        for bad_branch in [
            "",
            "-bad",
            "/leading",
            "trailing/",
            "double//slash",
            "foo..bar",
            "branch.lock",
            "has space",
            "bad@{0}",
            "bad\0name",
        ] {
            assert!(
                validate_branch_name(bad_branch).is_err(),
                "expected branch '{bad_branch}' to be rejected"
            );
        }
        assert!(validate_branch_name("thomas/feat/mo-frrz0d-worktree-lifecycle").is_ok());
    }
}
