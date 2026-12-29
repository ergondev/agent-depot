//! Ephemeral `/scratch` background TTL expiration and quota high-watermark
//! reclamation engine.
//!
//! Safety invariants:
//! - Disabled by default (`DEFAULT_SCRATCH_RECLAIM_ENABLED = false`).
//! - Requires a valid regular marker file (default `.EPHEMERAL_SCRATCH`, not a
//!   symlink) inside `config.mount_path` before deleting any entry.
//! - Rejects root, empty, relative, and protected system/storage paths.
//! - Never deletes the configured marker file or the reclaim lock file.
//! - Never follows symlinks when computing sizes, ages, or removing entries.
//! - Uses iterative `O(1)`-FD traversal (`openat(O_DIRECTORY | O_NOFOLLOW)`,
//!   `fstatat(AT_SYMLINK_NOFOLLOW)`, `unlinkat`, and verified `openat("..")`)
//!   on Unix so wide/deep trees cannot cause stack overflow, `PATH_MAX` misses,
//!   or `EMFILE` descriptor exhaustion.
//! - Fails closed on incomplete measurement: entries whose scan encountered an
//!   error or cancellation are never evicted.
//! - Acquires a non-blocking advisory `flock` on a private `0600` lock file in
//!   the depot's `data_dir` (keyed by root `(dev, ino)`) when configured so
//!   scratch users cannot block reclamation.
//! - Uses actual disk block usage (`st_blocks * 512`) and `(dev, ino)`
//!   deduplication on Unix so sparse files and hard links cannot skew quotas.
//! - Rechecks `(dev, ino)` and timestamps before and after moving directories
//!   through a two-phase staging rename (`.agent-depot-checking-*` -> re-measure
//!   descendant `ctime` and root `mtime` -> `.agent-depot-reclaim-*`). Leftover
//!   checking entries are treated as normal entries (never blindly wiped), so a
//!   concurrent pod during rolling update or a failed rollback cannot delete live
//!   data. A small window remains for writers that already hold an open file
//!   descriptor to a file inside a directory being removed.

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(unix)]
use std::ffi::{CStr, CString, OsStr};
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

use crate::config::ScratchConfig;
use crate::error::{DepotError, Result};
use crate::scratch::{SCRATCH_PROTECTED_MOUNTS, paths_overlap};

/// Default whether background scratch reclamation is enabled.
/// Defaults to `false` (opt-in) because enabling it activates automatic deletion.
pub const DEFAULT_SCRATCH_RECLAIM_ENABLED: bool = false;

/// Default interval in seconds between background scratch reclaim sweeps.
pub const DEFAULT_SCRATCH_RECLAIM_INTERVAL_SECONDS: u64 = 60;

/// Hidden prefix used for phase-1 verification renames. Leftover entries with
/// this prefix are subject to normal TTL/quota rules (never blindly wiped).
pub const RECLAIM_CHECKING_PREFIX: &str = ".agent-depot-checking-";

/// Hidden prefix used for phase-2 deletion staging renames (only applied after
/// the directory tree passes the post-rename activity recheck).
pub const RECLAIM_STAGING_PREFIX: &str = ".agent-depot-reclaim-";

/// Hidden lock file placed inside the scratch root during a sweep.
pub const RECLAIM_LOCK_FILENAME: &str = ".agent-depot-reclaim.lock";

/// Legacy stale lock timeout constant (retained for public API compatibility;
/// Unix locking uses kernel-released `flock` on a private `0600` file).
pub const RECLAIM_LOCK_STALE_SECONDS: u64 = 600;

/// Maximum number of top-level scratch entries tracked in memory per pass.
/// Keeps daemon memory bounded even on directories with millions of files.
pub const DEFAULT_MAX_TRACKED_ENTRIES: usize = 100_000;

static STAGING_SEQ: AtomicU64 = AtomicU64::new(0);

/// Structured outcome of a single scratch reclamation pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScratchReclaimReport {
    /// Whether the pass was skipped (e.g. mount path missing, marker missing, locked).
    pub skipped: bool,
    /// Optional reason when `skipped` is `true`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skip_reason: Option<String>,
    /// Configured hard quota in bytes.
    pub quota_bytes: u64,
    /// Reclaim high-watermark threshold in bytes (`reclaim_threshold_pct` of quota).
    pub reclaim_threshold_bytes: u64,
    /// Soft quota warning threshold in bytes (`soft_quota_pct` of quota).
    pub soft_quota_bytes: u64,
    /// Total bytes measured before eviction.
    pub used_bytes_before: u64,
    /// Total bytes remaining after eviction.
    pub used_bytes_after: u64,
    /// Total top-level entries inspected (excluding marker and lock files).
    pub entries_scanned: usize,
    /// Number of entries evicted because they exceeded `default_ttl_seconds`.
    pub evicted_ttl_entries: u64,
    /// Bytes reclaimed by TTL expiration.
    pub evicted_ttl_bytes: u64,
    /// Number of entries evicted to bring usage below `reclaim_threshold_pct`.
    pub evicted_quota_entries: u64,
    /// Bytes reclaimed by quota high-watermark eviction.
    pub evicted_quota_bytes: u64,
    /// Number of stale staging entries cleaned up from prior interrupted passes.
    pub cleaned_staging_entries: u64,
    /// Number of entries that failed to remove (errors are logged and do not abort the pass).
    pub errors: u64,
    /// Whether usage after eviction is at or above `soft_quota_pct`.
    pub soft_quota_exceeded: bool,
    /// True if `entries_scanned` hit the in-memory tracking cap.
    pub truncated: bool,
}

impl ScratchReclaimReport {
    /// Total entries evicted across both TTL and quota phases.
    pub fn total_evicted_entries(&self) -> u64 {
        self.evicted_ttl_entries + self.evicted_quota_entries
    }

    /// Total bytes reclaimed across both TTL and quota phases.
    pub fn total_evicted_bytes(&self) -> u64 {
        self.evicted_ttl_bytes + self.evicted_quota_bytes
    }

    /// Usage ratio (`used_bytes_after / quota_bytes`), or `0.0` if `quota_bytes == 0`.
    pub fn usage_ratio(&self) -> f64 {
        if self.quota_bytes == 0 {
            0.0
        } else {
            self.used_bytes_after as f64 / self.quota_bytes as f64
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

impl FileIdentity {
    fn from_metadata(_meta: &fs::Metadata) -> Self {
        Self {
            #[cfg(unix)]
            dev: _meta.dev(),
            #[cfg(unix)]
            ino: _meta.ino(),
        }
    }
}

#[derive(Debug)]
struct ScratchEntry {
    name: OsString,
    path: PathBuf,
    size_bytes: u64,
    last_activity: SystemTime,
    is_dir: bool,
    is_symlink: bool,
    id: FileIdentity,
    /// Unclamped root `mtime` captured during scan (untouched by `rename()`).
    scanned_root_mtime: SystemTime,
    /// Unclamped max descendant `ctime` captured during scan (kernel-controlled).
    scanned_max_descendant_ctime: SystemTime,
    /// `false` if measurement encountered an error or cancellation; never evict when `false`.
    complete: bool,
}

#[derive(Debug, Clone, Copy)]
struct MeasureResult {
    size_bytes: u64,
    last_activity: SystemTime,
    max_descendant_ctime: SystemTime,
    complete: bool,
}

fn staging_nonce() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let seq = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    let stack_salt = (&seq as *const u64) as usize as u64;
    nanos ^ (pid.rotate_left(17)) ^ (seq.rotate_left(31)) ^ stack_salt
}

enum LockOutcome {
    Acquired(#[allow(dead_code)] RootLockGuard),
    Busy,
    Error(std::io::Error),
}

/// RAII guard for an advisory non-blocking `flock(LOCK_EX | LOCK_NB)`.
///
/// When `lock_dir` is supplied (the daemon always passes `storage.data_dir/locks`),
/// the lock is taken on a private `0600` file keyed by the root's `(dev, ino)`, so:
/// - Unprivileged scratch users cannot block reclaim by opening/locking the scratch root.
/// - A full scratch quota (`EDQUOT`/`ENOSPC`) cannot prevent acquiring the lock.
/// - The kernel releases `flock` automatically on process exit or crash.
#[cfg(unix)]
struct RootLockGuard {
    _fd: OwnedFd,
}

#[cfg(unix)]
impl RootLockGuard {
    fn try_acquire(root_fd: &OwnedFd, lock_dir: Option<&Path>) -> LockOutcome {
        let lock_fd = match lock_dir {
            Some(dir) => match open_private_lock_file(dir, root_fd) {
                Ok(fd) => fd,
                Err(err) => return LockOutcome::Error(err),
            },
            None => match open_dir_nofollow_at(root_fd, c".") {
                Ok(fd) => fd,
                Err(err) => return LockOutcome::Error(err),
            },
        };
        let rc = unsafe { libc::flock(lock_fd.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            LockOutcome::Acquired(Self { _fd: lock_fd })
        } else {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::WouldBlock {
                LockOutcome::Busy
            } else {
                LockOutcome::Error(err)
            }
        }
    }
}

#[cfg(unix)]
fn open_private_lock_file(lock_dir: &Path, root_fd: &OwnedFd) -> std::io::Result<OwnedFd> {
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(lock_dir)?;
    let st = fstat_fd(root_fd)?;
    let lock_path = lock_dir.join(format!("scratch-reclaim-{}-{}.lock", st.st_dev, st.st_ino));
    let cpath = path_to_cstring(&lock_path)?;
    let raw = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_CREAT | libc::O_RDWR | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            0o600,
        )
    };
    if raw < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(unsafe { OwnedFd::from_raw_fd(raw) })
    }
}

#[cfg(not(unix))]
struct RootLockGuard {
    path: PathBuf,
}

#[cfg(not(unix))]
impl RootLockGuard {
    fn try_acquire(root: &Path, _lock_dir: Option<&Path>) -> LockOutcome {
        use std::io::Write;
        let lock_path = root.join(RECLAIM_LOCK_FILENAME);
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&lock_path)
        {
            Ok(mut file) => {
                let _ = writeln!(file, "pid={}", std::process::id());
                LockOutcome::Acquired(Self { path: lock_path })
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => LockOutcome::Busy,
            Err(err) => LockOutcome::Error(err),
        }
    }
}

#[cfg(not(unix))]
impl Drop for RootLockGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Compute a percentage of `quota_bytes` without `u64` overflow.
pub fn threshold_bytes(quota_bytes: u64, pct: u8) -> u64 {
    ((quota_bytes as u128).saturating_mul(pct as u128) / 100) as u64
}

/// Validate that a scratch mount path is safe to use as an automatic deletion root.
pub fn validate_scratch_reclaim_path(
    mount_path: &Path,
    protected_storage_dirs: &[&Path],
) -> Result<()> {
    let raw = mount_path.to_string_lossy();
    if raw.trim().is_empty() {
        return Err(DepotError::Config(
            "scratch.mount_path must not be empty when reclaim_enabled is true".to_string(),
        ));
    }
    if !mount_path.is_absolute() {
        return Err(DepotError::Config(format!(
            "scratch.mount_path '{raw}' must be an absolute path"
        )));
    }
    if mount_path == Path::new("/") {
        return Err(DepotError::Config(
            "scratch.mount_path must not be '/'".to_string(),
        ));
    }
    let normalized = crate::scratch::normalize_mount_path(&raw)?;
    if normalized == "/" {
        return Err(DepotError::Config(
            "scratch.mount_path must not resolve to '/'".to_string(),
        ));
    }
    for protected in SCRATCH_PROTECTED_MOUNTS {
        if paths_overlap(&normalized, protected) {
            return Err(DepotError::Config(format!(
                "scratch.mount_path '{normalized}' overlaps protected mount '{protected}'"
            )));
        }
    }
    for storage_dir in protected_storage_dirs {
        let dir_str = storage_dir.to_string_lossy();
        if let Ok(norm_dir) = crate::scratch::normalize_mount_path(&dir_str)
            && paths_overlap(&normalized, &norm_dir)
        {
            return Err(DepotError::Config(format!(
                "scratch.mount_path '{normalized}' overlaps configured storage directory '{norm_dir}'"
            )));
        }
    }
    Ok(())
}

/// Execute a single TTL + quota high-watermark reclamation pass on `config.mount_path`.
pub fn reclaim_scratch(config: &ScratchConfig, now: SystemTime) -> Result<ScratchReclaimReport> {
    reclaim_scratch_with_options(config, now, DEFAULT_MAX_TRACKED_ENTRIES, None)
}

/// Execute a single reclamation pass with an explicit cap on tracked top-level entries.
pub fn reclaim_scratch_with_limit(
    config: &ScratchConfig,
    now: SystemTime,
    max_tracked_entries: usize,
) -> Result<ScratchReclaimReport> {
    reclaim_scratch_with_options(config, now, max_tracked_entries, None)
}

/// Execute a single reclamation pass with bounded tracking and optional cancellation flag.
pub fn reclaim_scratch_with_options(
    config: &ScratchConfig,
    now: SystemTime,
    max_tracked_entries: usize,
    cancel: Option<&AtomicBool>,
) -> Result<ScratchReclaimReport> {
    reclaim_scratch_with_lock_dir(config, now, max_tracked_entries, cancel, None)
}

/// Execute a single reclamation pass using an explicit private `lock_dir` outside `/scratch`.
pub fn reclaim_scratch_with_lock_dir(
    config: &ScratchConfig,
    now: SystemTime,
    max_tracked_entries: usize,
    cancel: Option<&AtomicBool>,
    lock_dir: Option<&Path>,
) -> Result<ScratchReclaimReport> {
    let quota_bytes = config.default_quota_bytes;
    let reclaim_threshold_bytes = threshold_bytes(quota_bytes, config.reclaim_threshold_pct);
    let soft_quota_bytes = threshold_bytes(quota_bytes, config.soft_quota_pct);

    let mut report = ScratchReclaimReport {
        quota_bytes,
        reclaim_threshold_bytes,
        soft_quota_bytes,
        ..Default::default()
    };

    let root = &config.mount_path;
    let root_meta = match fs::symlink_metadata(root) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            report.skipped = true;
            report.skip_reason = Some("mount_path_missing".to_string());
            return Ok(report);
        }
        Err(err) => return Err(err.into()),
    };

    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        report.skipped = true;
        report.skip_reason = Some("mount_path_not_directory".to_string());
        return Ok(report);
    }

    // Require a valid regular marker file (never a symlink) before deleting anything.
    let marker_name = config.marker_filename.as_str();
    let marker_path = root.join(marker_name);
    match fs::symlink_metadata(&marker_path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
            report.skipped = true;
            report.skip_reason = Some("marker_not_regular_file".to_string());
            return Ok(report);
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            report.skipped = true;
            report.skip_reason = Some("marker_missing".to_string());
            return Ok(report);
        }
        Err(err) => return Err(err.into()),
    }

    // Open the scratch root directory without following symlinks and acquire an advisory flock.
    #[cfg(unix)]
    let root_fd = match open_dir_nofollow_path(root) {
        Ok(fd) => fd,
        Err(err) => {
            report.skipped = true;
            report.skip_reason = Some(format!("open_root_failed: {err}"));
            return Ok(report);
        }
    };

    #[cfg(unix)]
    let _lock_guard = match RootLockGuard::try_acquire(&root_fd, lock_dir) {
        LockOutcome::Acquired(g) => g,
        LockOutcome::Busy => {
            report.skipped = true;
            report.skip_reason = Some("locked".to_string());
            return Ok(report);
        }
        LockOutcome::Error(err) => {
            return Err(DepotError::Internal(format!(
                "failed to acquire scratch reclaim lock: {err}"
            )));
        }
    };

    #[cfg(not(unix))]
    let _lock_guard = match RootLockGuard::try_acquire(root, lock_dir) {
        LockOutcome::Acquired(g) => g,
        LockOutcome::Busy => {
            report.skipped = true;
            report.skip_reason = Some("locked".to_string());
            return Ok(report);
        }
        LockOutcome::Error(err) => {
            return Err(DepotError::Internal(format!(
                "failed to acquire scratch reclaim lock: {err}"
            )));
        }
    };

    let mut entries = Vec::new();
    let mut seen_inodes: HashSet<(u64, u64)> = HashSet::new();
    let mut used_bytes: u64 = 0;

    for item in fs::read_dir(root)? {
        if is_cancelled(cancel) {
            report.skipped = true;
            report.skip_reason = Some("cancelled".to_string());
            report.used_bytes_after = used_bytes;
            return Ok(report);
        }

        let dir_entry = match item {
            Ok(e) => e,
            Err(err) => {
                warn!(path = %root.display(), error = %err, "failed to read scratch directory entry");
                report.errors += 1;
                continue;
            }
        };

        let name = dir_entry.file_name();
        if !is_safe_child_name(&name) {
            continue;
        }

        let name_lossy = name.to_string_lossy();

        // Never delete the marker file or our own lock file.
        if name_lossy == marker_name || name_lossy == RECLAIM_LOCK_FILENAME {
            continue;
        }

        let path = root.join(&name);

        // Clean up leftover staging entries; if removal fails, count their bytes as used.
        if name_lossy.starts_with(RECLAIM_STAGING_PREFIX) {
            let meta = match fs::symlink_metadata(&path) {
                Ok(m) => m,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    warn!(path = %path.display(), error = %err, "failed to stat staging entry");
                    report.errors += 1;
                    continue;
                }
            };
            let is_symlink = meta.file_type().is_symlink();
            let is_dir = meta.file_type().is_dir() && !is_symlink;
            let staging_bytes = if is_dir {
                measure_dir_no_follow(
                    &path,
                    UNIX_EPOCH,
                    now,
                    &mut seen_inodes,
                    max_tracked_entries,
                    cancel,
                )
                .size_bytes
            } else {
                entry_disk_bytes(&meta, &mut seen_inodes, max_tracked_entries)
            };
            match remove_staged_path_iterative(&path, cancel) {
                Ok(()) => {
                    report.cleaned_staging_entries += 1;
                }
                Err(err) => {
                    warn!(path = %path.display(), error = %err, "failed to clean staging scratch entry");
                    report.errors += 1;
                    used_bytes = used_bytes.saturating_add(staging_bytes);
                }
            }
            continue;
        }

        let meta = match fs::symlink_metadata(&path) {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => {
                warn!(path = %path.display(), error = %err, "failed to stat scratch entry");
                report.errors += 1;
                continue;
            }
        };

        let ft = meta.file_type();
        let is_symlink = ft.is_symlink();
        let is_dir = ft.is_dir() && !is_symlink;
        let base_activity = entry_activity_time(&meta, now);
        let root_mtime = meta.modified().unwrap_or(UNIX_EPOCH);
        let id = FileIdentity::from_metadata(&meta);

        let measured = if is_dir {
            measure_dir_no_follow(
                &path,
                base_activity,
                now,
                &mut seen_inodes,
                max_tracked_entries,
                cancel,
            )
        } else {
            MeasureResult {
                size_bytes: entry_disk_bytes(&meta, &mut seen_inodes, max_tracked_entries),
                last_activity: base_activity,
                max_descendant_ctime: UNIX_EPOCH,
                complete: true,
            }
        };

        if !measured.complete {
            report.errors += 1;
        }

        used_bytes = used_bytes.saturating_add(measured.size_bytes);
        report.entries_scanned += 1;

        if entries.len() < max_tracked_entries {
            entries.push(ScratchEntry {
                name,
                path,
                size_bytes: measured.size_bytes,
                last_activity: measured.last_activity,
                is_dir,
                is_symlink,
                id,
                scanned_root_mtime: root_mtime,
                scanned_max_descendant_ctime: measured.max_descendant_ctime,
                complete: measured.complete,
            });
        } else {
            report.truncated = true;
        }
    }

    report.used_bytes_before = used_bytes;

    // Sort oldest-first, tie-breaking deterministically by entry name.
    entries.sort_by(|a, b| {
        a.last_activity
            .cmp(&b.last_activity)
            .then_with(|| a.name.cmp(&b.name))
    });

    let ttl_cutoff = if config.default_ttl_seconds > 0 {
        now.checked_sub(Duration::from_secs(config.default_ttl_seconds))
    } else {
        None
    };

    // Phase 1: TTL expiration (evict entries older than default_ttl_seconds).
    let mut remaining = Vec::with_capacity(entries.len());
    for entry in entries {
        if is_cancelled(cancel) {
            break;
        }
        // Fail closed: never evict an entry whose measurement was incomplete.
        if !entry.complete {
            debug!(
                entry = %entry.name.to_string_lossy(),
                "skipping scratch entry with incomplete measurement"
            );
            continue;
        }
        let expired = ttl_cutoff
            .map(|cutoff| entry.last_activity < cutoff)
            .unwrap_or(false);
        if expired {
            match remove_entry_atomically(root, &entry, now, cancel) {
                Ok(RemoveOutcome::Removed) | Ok(RemoveOutcome::AlreadyGone) => {
                    used_bytes = used_bytes.saturating_sub(entry.size_bytes);
                    report.evicted_ttl_entries += 1;
                    report.evicted_ttl_bytes =
                        report.evicted_ttl_bytes.saturating_add(entry.size_bytes);
                    debug!(
                        entry = %entry.name.to_string_lossy(),
                        size_bytes = entry.size_bytes,
                        "evicted expired scratch entry"
                    );
                }
                Ok(RemoveOutcome::Replaced) => {
                    debug!(
                        entry = %entry.name.to_string_lossy(),
                        "skipped expired scratch entry because it changed during scan"
                    );
                    remaining.push(entry);
                }
                Err(err) => {
                    warn!(
                        entry = %entry.path.display(),
                        error = %err,
                        "failed to evict expired scratch entry"
                    );
                    report.errors += 1;
                    remaining.push(entry);
                }
            }
        } else {
            remaining.push(entry);
        }
    }

    // Phase 2: Quota high-watermark eviction (evict oldest-first until below reclaim_threshold_pct).
    if quota_bytes > 0 && reclaim_threshold_bytes > 0 && used_bytes >= reclaim_threshold_bytes {
        for entry in remaining {
            if is_cancelled(cancel) || used_bytes < reclaim_threshold_bytes {
                break;
            }
            match remove_entry_atomically(root, &entry, now, cancel) {
                Ok(RemoveOutcome::Removed) | Ok(RemoveOutcome::AlreadyGone) => {
                    used_bytes = used_bytes.saturating_sub(entry.size_bytes);
                    report.evicted_quota_entries += 1;
                    report.evicted_quota_bytes =
                        report.evicted_quota_bytes.saturating_add(entry.size_bytes);
                    debug!(
                        entry = %entry.name.to_string_lossy(),
                        size_bytes = entry.size_bytes,
                        remaining_bytes = used_bytes,
                        threshold_bytes = reclaim_threshold_bytes,
                        "evicted scratch entry under quota pressure"
                    );
                }
                Ok(RemoveOutcome::Replaced) => {
                    debug!(
                        entry = %entry.name.to_string_lossy(),
                        "skipped scratch entry under quota pressure because it changed during scan"
                    );
                }
                Err(err) => {
                    warn!(
                        entry = %entry.path.display(),
                        error = %err,
                        "failed to evict scratch entry under quota pressure"
                    );
                    report.errors += 1;
                }
            }
        }
    }

    report.used_bytes_after = used_bytes;
    report.soft_quota_exceeded = quota_bytes > 0 && used_bytes >= soft_quota_bytes;

    Ok(report)
}

enum RemoveOutcome {
    Removed,
    AlreadyGone,
    Replaced,
}

fn is_cancelled(cancel: Option<&AtomicBool>) -> bool {
    cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false)
}

fn is_safe_child_name(name: &OsString) -> bool {
    let mut comps = Path::new(name).components();
    matches!(comps.next(), Some(Component::Normal(_))) && comps.next().is_none()
}

/// Compute disk bytes allocated to `meta`, deduplicating hard links by `(dev, ino)` on Unix.
/// Uses `st_blocks * 512` on Unix so sparse files cannot inflate usage counts.
fn entry_disk_bytes(
    meta: &fs::Metadata,
    seen_inodes: &mut HashSet<(u64, u64)>,
    max_inodes: usize,
) -> u64 {
    #[cfg(unix)]
    {
        if meta.nlink() > 1 {
            let key = (meta.dev(), meta.ino());
            if seen_inodes.len() < max_inodes && !seen_inodes.insert(key) {
                return 0;
            }
        }
        meta.blocks().saturating_mul(512)
    }
    #[cfg(not(unix))]
    {
        let _ = (seen_inodes, max_inodes);
        meta.len()
    }
}

/// Compute last activity timestamp for `meta`, using `max(mtime, ctime)` clamped to `now`
/// so neither backdated `tar -x` mtimes nor future mtimes can defeat TTL/eviction ordering.
fn entry_activity_time(meta: &fs::Metadata, now: SystemTime) -> SystemTime {
    let mtime = meta.modified().unwrap_or(UNIX_EPOCH);
    #[cfg(unix)]
    let ts = {
        let ctime_secs = meta.ctime();
        let ctime = if ctime_secs >= 0 {
            UNIX_EPOCH
                .checked_add(Duration::new(
                    ctime_secs as u64,
                    meta.ctime_nsec().max(0) as u32,
                ))
                .unwrap_or(UNIX_EPOCH)
        } else {
            UNIX_EPOCH
        };
        std::cmp::max(mtime, ctime)
    };
    #[cfg(not(unix))]
    let ts = mtime;

    std::cmp::min(ts, now)
}

#[cfg(unix)]
fn path_to_cstring(path: &Path) -> std::io::Result<CString> {
    CString::new(path.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "interior NUL in path"))
}

#[cfg(unix)]
fn open_dir_nofollow_path(path: &Path) -> std::io::Result<OwnedFd> {
    let cpath = path_to_cstring(path)?;
    let raw = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(unsafe { OwnedFd::from_raw_fd(raw) })
    }
}

#[cfg(unix)]
fn open_dir_nofollow_at(parent: &OwnedFd, name: &CStr) -> std::io::Result<OwnedFd> {
    let raw = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(unsafe { OwnedFd::from_raw_fd(raw) })
    }
}

#[cfg(unix)]
fn fstat_fd(fd: &OwnedFd) -> std::io::Result<libc::stat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut st) };
    if rc < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(st)
    }
}

#[cfg(unix)]
fn fstatat_nofollow(parent: &OwnedFd, name: &CStr) -> std::io::Result<libc::stat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::fstatat(
            parent.as_raw_fd(),
            name.as_ptr(),
            &mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(st)
    }
}

#[cfg(unix)]
fn unlinkat_entry(parent: &OwnedFd, name: &CStr, is_dir: bool) -> std::io::Result<()> {
    let flags = if is_dir { libc::AT_REMOVEDIR } else { 0 };
    let rc = unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), flags) };
    if rc < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Read all child entry names (excluding `.` and `..`) from `dir_fd` using a fresh
/// open file description at offset 0 so parent handles are never invalidated or shared.
#[cfg(unix)]
fn read_dir_names_at(dir_fd: &OwnedFd) -> std::io::Result<Vec<CString>> {
    let dot = c".";
    let iter_fd = open_dir_nofollow_at(dir_fd, dot)?;
    let raw_fd = iter_fd.as_raw_fd();
    let dirp = unsafe { libc::fdopendir(raw_fd) };
    if dirp.is_null() {
        return Err(std::io::Error::last_os_error());
    }
    // `fdopendir` now owns `raw_fd`; `closedir` will close it.
    std::mem::forget(iter_fd);

    struct DirGuard(*mut libc::DIR);
    impl Drop for DirGuard {
        fn drop(&mut self) {
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
    let _guard = DirGuard(dirp);

    let mut names = Vec::new();
    loop {
        // Clear errno before readdir to distinguish EOF from error.
        let errno_ptr = unsafe { libc::__errno_location() };
        unsafe { *errno_ptr = 0 };
        let dent = unsafe { libc::readdir(dirp) };
        if dent.is_null() {
            let err = unsafe { *errno_ptr };
            if err != 0 {
                return Err(std::io::Error::from_raw_os_error(err));
            }
            break;
        }
        let name_cstr = unsafe { CStr::from_ptr((*dent).d_name.as_ptr()) };
        let bytes = name_cstr.to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        names.push(name_cstr.to_owned());
    }
    Ok(names)
}

#[cfg(unix)]
fn stat_disk_bytes(
    st: &libc::stat,
    seen_inodes: &mut HashSet<(u64, u64)>,
    max_inodes: usize,
) -> u64 {
    if st.st_nlink > 1 {
        let key = (st.st_dev, st.st_ino);
        if seen_inodes.len() < max_inodes && !seen_inodes.insert(key) {
            return 0;
        }
    }
    (st.st_blocks.max(0) as u64).saturating_mul(512)
}

#[cfg(unix)]
fn stat_ctime(st: &libc::stat) -> SystemTime {
    if st.st_ctime >= 0 {
        UNIX_EPOCH
            .checked_add(Duration::new(
                st.st_ctime as u64,
                st.st_ctime_nsec.max(0) as u32,
            ))
            .unwrap_or(UNIX_EPOCH)
    } else {
        UNIX_EPOCH
    }
}

#[cfg(unix)]
fn stat_activity_time(st: &libc::stat, now: SystemTime) -> SystemTime {
    let to_sys = |secs: i64, nsec: i64| -> SystemTime {
        if secs >= 0 {
            UNIX_EPOCH
                .checked_add(Duration::new(secs as u64, nsec.max(0) as u32))
                .unwrap_or(UNIX_EPOCH)
        } else {
            UNIX_EPOCH
        }
    };
    let mtime = to_sys(st.st_mtime, st.st_mtime_nsec);
    let ctime = stat_ctime(st);
    std::cmp::min(std::cmp::max(mtime, ctime), now)
}

/// Measure allocated bytes and latest activity without following symlinks.
/// On Unix, uses iterative `O(1)`-FD traversal (`openat(O_DIRECTORY | O_NOFOLLOW)`,
/// `fstatat(AT_SYMLINK_NOFOLLOW)`, and verified `openat("..")`) so wide or deep
/// trees cannot exhaust file descriptors, overflow the stack, or hit `PATH_MAX`.
/// Any non-`NotFound` error or cancellation sets `complete = false` so callers fail closed.
#[cfg(unix)]
fn measure_dir_no_follow(
    dir: &Path,
    initial_activity: SystemTime,
    now: SystemTime,
    seen_inodes: &mut HashSet<(u64, u64)>,
    max_inodes: usize,
    cancel: Option<&AtomicBool>,
) -> MeasureResult {
    let mut cur_fd = match open_dir_nofollow_path(dir) {
        Ok(fd) => fd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return MeasureResult {
                size_bytes: 0,
                last_activity: initial_activity,
                max_descendant_ctime: UNIX_EPOCH,
                complete: true,
            };
        }
        Err(_) => {
            return MeasureResult {
                size_bytes: 0,
                last_activity: initial_activity,
                max_descendant_ctime: UNIX_EPOCH,
                complete: false,
            };
        }
    };
    let Ok(root_st) = fstat_fd(&cur_fd) else {
        return MeasureResult {
            size_bytes: 0,
            last_activity: initial_activity,
            max_descendant_ctime: UNIX_EPOCH,
            complete: false,
        };
    };
    let mut cur_dev = root_st.st_dev;
    let mut cur_ino = root_st.st_ino;

    struct MeasureFrame {
        dev: u64,
        ino: u64,
        pending: Vec<CString>,
    }

    let mut total_bytes: u64 = 0;
    let mut newest_activity = initial_activity;
    let mut max_descendant_ctime = UNIX_EPOCH;
    let mut complete = true;
    let mut stack: Vec<MeasureFrame> = Vec::new();
    let mut cur_pending: Vec<CString> = Vec::new();
    let mut cur_scanned = false;

    loop {
        if is_cancelled(cancel) {
            return MeasureResult {
                size_bytes: total_bytes,
                last_activity: newest_activity,
                max_descendant_ctime,
                complete: false,
            };
        }

        if !cur_scanned {
            cur_scanned = true;
            match read_dir_names_at(&cur_fd) {
                Ok(names) => {
                    for name in names {
                        if is_cancelled(cancel) {
                            return MeasureResult {
                                size_bytes: total_bytes,
                                last_activity: newest_activity,
                                max_descendant_ctime,
                                complete: false,
                            };
                        }
                        let st = match fstatat_nofollow(&cur_fd, &name) {
                            Ok(s) => s,
                            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(_) => {
                                complete = false;
                                continue;
                            }
                        };
                        let activity = stat_activity_time(&st, now);
                        if activity > newest_activity {
                            newest_activity = activity;
                        }
                        let ctime = stat_ctime(&st);
                        if ctime > max_descendant_ctime {
                            max_descendant_ctime = ctime;
                        }
                        let file_type = st.st_mode & libc::S_IFMT;
                        if file_type == libc::S_IFDIR {
                            cur_pending.push(name);
                        } else {
                            total_bytes = total_bytes.saturating_add(stat_disk_bytes(
                                &st,
                                seen_inodes,
                                max_inodes,
                            ));
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {
                    complete = false;
                }
            }
        }

        let mut descended = false;
        while let Some(child_name) = cur_pending.pop() {
            if is_cancelled(cancel) {
                return MeasureResult {
                    size_bytes: total_bytes,
                    last_activity: newest_activity,
                    max_descendant_ctime,
                    complete: false,
                };
            }
            match open_dir_nofollow_at(&cur_fd, &child_name) {
                Ok(child_fd) => match fstat_fd(&child_fd) {
                    Ok(child_st) => {
                        stack.push(MeasureFrame {
                            dev: cur_dev,
                            ino: cur_ino,
                            pending: std::mem::take(&mut cur_pending),
                        });
                        cur_fd = child_fd;
                        cur_dev = child_st.st_dev;
                        cur_ino = child_st.st_ino;
                        cur_scanned = false;
                        descended = true;
                        break;
                    }
                    Err(_) => {
                        complete = false;
                    }
                },
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err)
                    if err.raw_os_error() == Some(libc::ELOOP)
                        || err.raw_os_error() == Some(libc::ENOTDIR) =>
                {
                    match fstatat_nofollow(&cur_fd, &child_name) {
                        Ok(st) if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR => {
                            let activity = stat_activity_time(&st, now);
                            if activity > newest_activity {
                                newest_activity = activity;
                            }
                            let ctime = stat_ctime(&st);
                            if ctime > max_descendant_ctime {
                                max_descendant_ctime = ctime;
                            }
                            total_bytes = total_bytes.saturating_add(stat_disk_bytes(
                                &st,
                                seen_inodes,
                                max_inodes,
                            ));
                        }
                        Err(serr) if serr.kind() == std::io::ErrorKind::NotFound => {}
                        _ => complete = false,
                    }
                }
                Err(_) => {
                    complete = false;
                }
            }
        }

        if descended {
            continue;
        }

        let Some(parent_frame) = stack.pop() else {
            break;
        };
        let parent_fd = match open_dir_nofollow_at(&cur_fd, c"..") {
            Ok(fd) => fd,
            Err(_) => {
                complete = false;
                break;
            }
        };
        let parent_st = match fstat_fd(&parent_fd) {
            Ok(st) => st,
            Err(_) => {
                complete = false;
                break;
            }
        };
        if parent_st.st_dev != parent_frame.dev || parent_st.st_ino != parent_frame.ino {
            // Directory was moved concurrently while traversing; fail closed.
            complete = false;
            break;
        }
        cur_fd = parent_fd;
        cur_dev = parent_frame.dev;
        cur_ino = parent_frame.ino;
        cur_pending = parent_frame.pending;
        cur_scanned = true;
    }

    MeasureResult {
        size_bytes: total_bytes,
        last_activity: newest_activity,
        max_descendant_ctime,
        complete,
    }
}

#[cfg(not(unix))]
fn measure_dir_no_follow(
    dir: &Path,
    initial_activity: SystemTime,
    now: SystemTime,
    seen_inodes: &mut HashSet<(u64, u64)>,
    max_inodes: usize,
    cancel: Option<&AtomicBool>,
) -> MeasureResult {
    let mut total_bytes: u64 = 0;
    let mut newest_activity = initial_activity;
    let mut max_descendant_ctime = UNIX_EPOCH;
    let mut complete = true;
    let mut stack = vec![dir.to_path_buf()];

    while let Some(current) = stack.pop() {
        if is_cancelled(cancel) {
            return MeasureResult {
                size_bytes: total_bytes,
                last_activity: newest_activity,
                max_descendant_ctime,
                complete: false,
            };
        }
        let read_dir = match fs::read_dir(&current) {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => {
                complete = false;
                continue;
            }
        };
        for item in read_dir {
            if is_cancelled(cancel) {
                return MeasureResult {
                    size_bytes: total_bytes,
                    last_activity: newest_activity,
                    max_descendant_ctime,
                    complete: false,
                };
            }
            let Ok(entry) = item else {
                complete = false;
                continue;
            };
            let path = entry.path();
            let meta = match fs::symlink_metadata(&path) {
                Ok(m) => m,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => {
                    complete = false;
                    continue;
                }
            };
            let activity = entry_activity_time(&meta, now);
            if activity > newest_activity {
                newest_activity = activity;
            }
            if activity > max_descendant_ctime {
                max_descendant_ctime = activity;
            }
            let ft = meta.file_type();
            if ft.is_dir() && !ft.is_symlink() {
                stack.push(path);
            } else {
                total_bytes =
                    total_bytes.saturating_add(entry_disk_bytes(&meta, seen_inodes, max_inodes));
            }
        }
    }

    MeasureResult {
        size_bytes: total_bytes,
        last_activity: newest_activity,
        max_descendant_ctime,
        complete,
    }
}

/// Recheck `(dev, ino)` and timestamps before removal (preventing TOCTOU deletion of
/// replaced or freshly touched data), then use a two-phase staging rename for directories:
/// 1. Rename to `.agent-depot-checking-<pid>-<nonce>-<seq>` (not blindly wiped on next sweep).
/// 2. Re-measure descendant `ctime` (unclamped, kernel-controlled) and root `mtime`.
/// 3. Promote to `.agent-depot-reclaim-<pid>-<nonce>-<seq>` only after the recheck passes,
///    then delete via `O(1)`-FD `openat`/`unlinkat` traversal.
fn remove_entry_atomically(
    root: &Path,
    entry: &ScratchEntry,
    now: SystemTime,
    cancel: Option<&AtomicBool>,
) -> std::io::Result<RemoveOutcome> {
    let current_meta = match fs::symlink_metadata(&entry.path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(RemoveOutcome::AlreadyGone);
        }
        Err(err) => return Err(err),
    };

    if FileIdentity::from_metadata(&current_meta) != entry.id {
        return Ok(RemoveOutcome::Replaced);
    }

    if entry.is_symlink || !entry.is_dir {
        if entry_activity_time(&current_meta, now) > entry.last_activity {
            return Ok(RemoveOutcome::Replaced);
        }
        return match fs::remove_file(&entry.path) {
            Ok(()) => Ok(RemoveOutcome::Removed),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                Ok(RemoveOutcome::AlreadyGone)
            }
            Err(err) => Err(err),
        };
    }

    // M2: pre-check before renaming so active directories never flicker out of place.
    let current_root_mtime = current_meta.modified().unwrap_or(UNIX_EPOCH);
    if current_root_mtime != entry.scanned_root_mtime {
        return Ok(RemoveOutcome::Replaced);
    }
    let mut precheck_inodes = HashSet::new();
    let precheck = measure_dir_no_follow(
        &entry.path,
        UNIX_EPOCH,
        now,
        &mut precheck_inodes,
        DEFAULT_MAX_TRACKED_ENTRIES,
        cancel,
    );
    if !precheck.complete || precheck.max_descendant_ctime > entry.scanned_max_descendant_ctime {
        return Ok(RemoveOutcome::Replaced);
    }

    let nonce = staging_nonce();
    let pid = std::process::id();
    let seq = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
    let checking_path = root.join(format!("{RECLAIM_CHECKING_PREFIX}{pid}-{nonce}-{seq}"));
    let staging_path = root.join(format!("{RECLAIM_STAGING_PREFIX}{pid}-{nonce}-{seq}"));

    // Phase 1: move to checking prefix (treated as normal entry if process crashes or overlaps).
    match fs::rename(&entry.path, &checking_path) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(RemoveOutcome::AlreadyGone);
        }
        Err(err) => return Err(err),
    }

    // M2/M3: verify root `mtime` is unchanged and no descendant `ctime` advanced.
    // Users cannot forge `ctime`, and a pre-existing future `mtime` matches exactly.
    let checking_meta = match fs::symlink_metadata(&checking_path) {
        Ok(m) => m,
        Err(err) => {
            let _ = rollback_staged_entry(&checking_path, &entry.path);
            return Err(err);
        }
    };
    let checking_root_mtime = checking_meta.modified().unwrap_or(UNIX_EPOCH);
    let mut recheck_inodes = HashSet::new();
    let recheck = measure_dir_no_follow(
        &checking_path,
        UNIX_EPOCH,
        now,
        &mut recheck_inodes,
        DEFAULT_MAX_TRACKED_ENTRIES,
        cancel,
    );
    if checking_root_mtime != entry.scanned_root_mtime
        || !recheck.complete
        || recheck.max_descendant_ctime > entry.scanned_max_descendant_ctime
    {
        rollback_staged_entry(&checking_path, &entry.path)?;
        return Ok(RemoveOutcome::Replaced);
    }

    // Phase 2: promote to reclaim staging prefix only after verification passed.
    if let Err(err) = fs::rename(&checking_path, &staging_path) {
        let _ = rollback_staged_entry(&checking_path, &entry.path);
        return Err(err);
    }

    if let Err(err) = remove_dir_iterative_no_follow(&staging_path, cancel) {
        if let Err(rerr) = rollback_staged_entry(&staging_path, &entry.path) {
            warn!(
                staging = %staging_path.display(),
                original = %entry.path.display(),
                error = %rerr,
                "failed to roll back partially deleted directory"
            );
        }
        return Err(err);
    }

    Ok(RemoveOutcome::Removed)
}

fn rollback_staged_entry(staged_path: &Path, original_path: &Path) -> std::io::Result<()> {
    if fs::symlink_metadata(original_path).is_ok() {
        warn!(
            staged = %staged_path.display(),
            original = %original_path.display(),
            "cannot roll back live scratch directory because original path was recreated; leaving under checking prefix"
        );
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "original path recreated before rollback",
        ));
    }
    if let Err(err) = fs::rename(staged_path, original_path) {
        warn!(
            staged = %staged_path.display(),
            original = %original_path.display(),
            error = %err,
            "failed to roll back live scratch directory; leaving under checking prefix"
        );
        return Err(err);
    }
    Ok(())
}

fn remove_staged_path_iterative(path: &Path, cancel: Option<&AtomicBool>) -> std::io::Result<()> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        fs::remove_file(path)
    } else {
        remove_dir_iterative_no_follow(path, cancel)
    }
}

/// Iteratively remove a directory tree using `O(1)` open directory file descriptors
/// on Unix (`openat` with `O_DIRECTORY | O_NOFOLLOW`, `fstatat` with `AT_SYMLINK_NOFOLLOW`,
/// verified `openat("..")`, and `unlinkat`). Immune to symlink-swap TOCTOU races,
/// stack overflow, `PATH_MAX`, and `EMFILE` descriptor exhaustion.
#[cfg(unix)]
fn remove_dir_iterative_no_follow(root: &Path, cancel: Option<&AtomicBool>) -> std::io::Result<()> {
    let parent_path = root.parent().unwrap_or_else(|| Path::new("/"));
    let root_name_os = root
        .file_name()
        .unwrap_or_else(|| OsStr::new("."))
        .as_bytes();
    let root_name = CString::new(root_name_os)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "interior NUL"))?;

    let parent_fd = open_dir_nofollow_path(parent_path)?;
    let parent_st = fstat_fd(&parent_fd)?;
    let root_parent_dev = parent_st.st_dev;
    let root_parent_ino = parent_st.st_ino;

    let mut cur_fd = match open_dir_nofollow_at(&parent_fd, &root_name) {
        Ok(fd) => fd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    drop(parent_fd);

    let root_st = fstat_fd(&cur_fd)?;
    let mut cur_dev = root_st.st_dev;
    let mut cur_ino = root_st.st_ino;
    let mut cur_name = root_name;
    let mut cur_pending: Vec<CString> = Vec::new();
    let mut cur_scanned = false;

    struct RemoveFrame {
        dev: u64,
        ino: u64,
        name_in_parent: CString,
        pending: Vec<CString>,
    }

    let mut stack: Vec<RemoveFrame> = Vec::new();
    let mut first_err: Option<std::io::Error> = None;

    loop {
        if is_cancelled(cancel) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "scratch reclaim cancelled",
            ));
        }

        if !cur_scanned {
            cur_scanned = true;
            match read_dir_names_at(&cur_fd) {
                Ok(names) => {
                    for name in names {
                        if is_cancelled(cancel) {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::Interrupted,
                                "scratch reclaim cancelled",
                            ));
                        }
                        let st = match fstatat_nofollow(&cur_fd, &name) {
                            Ok(s) => s,
                            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(err) => {
                                if first_err.is_none() {
                                    first_err = Some(err);
                                }
                                continue;
                            }
                        };
                        let file_type = st.st_mode & libc::S_IFMT;
                        if file_type == libc::S_IFDIR {
                            cur_pending.push(name);
                        } else if let Err(err) = unlinkat_entry(&cur_fd, &name, false)
                            && err.kind() != std::io::ErrorKind::NotFound
                            && first_err.is_none()
                        {
                            first_err = Some(err);
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }

        let mut descended = false;
        while let Some(child_name) = cur_pending.pop() {
            if is_cancelled(cancel) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "scratch reclaim cancelled",
                ));
            }
            match open_dir_nofollow_at(&cur_fd, &child_name) {
                Ok(child_fd) => match fstat_fd(&child_fd) {
                    Ok(child_st) => {
                        stack.push(RemoveFrame {
                            dev: cur_dev,
                            ino: cur_ino,
                            name_in_parent: std::mem::replace(&mut cur_name, child_name),
                            pending: std::mem::take(&mut cur_pending),
                        });
                        cur_fd = child_fd;
                        cur_dev = child_st.st_dev;
                        cur_ino = child_st.st_ino;
                        cur_scanned = false;
                        descended = true;
                        break;
                    }
                    Err(err) => {
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                },
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                // On Linux, `O_DIRECTORY | O_NOFOLLOW` returns `ENOTDIR` (or `ELOOP`) when
                // swapped to a symlink or non-directory between `fstatat` and `openat`.
                Err(err)
                    if err.raw_os_error() == Some(libc::ELOOP)
                        || err.raw_os_error() == Some(libc::ENOTDIR) =>
                {
                    match fstatat_nofollow(&cur_fd, &child_name) {
                        Ok(st) if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR => {
                            if let Err(uerr) = unlinkat_entry(&cur_fd, &child_name, false)
                                && uerr.kind() != std::io::ErrorKind::NotFound
                                && first_err.is_none()
                            {
                                first_err = Some(uerr);
                            }
                        }
                        Err(serr) if serr.kind() == std::io::ErrorKind::NotFound => {}
                        Err(serr) => {
                            if first_err.is_none() {
                                first_err = Some(serr);
                            }
                        }
                        Ok(_) => {
                            if first_err.is_none() {
                                first_err = Some(err);
                            }
                        }
                    }
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }

        if descended {
            continue;
        }

        let parent_fd = match open_dir_nofollow_at(&cur_fd, c"..") {
            Ok(fd) => fd,
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
                break;
            }
        };
        let parent_st = match fstat_fd(&parent_fd) {
            Ok(st) => st,
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
                break;
            }
        };

        let (expected_dev, expected_ino) = stack
            .last()
            .map(|f| (f.dev, f.ino))
            .unwrap_or((root_parent_dev, root_parent_ino));
        if parent_st.st_dev != expected_dev || parent_st.st_ino != expected_ino {
            if first_err.is_none() {
                first_err = Some(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "directory parent changed during scratch removal",
                ));
            }
            break;
        }

        let finished_name = cur_name;
        drop(cur_fd);
        if let Err(err) = unlinkat_entry(&parent_fd, &finished_name, true)
            && err.kind() != std::io::ErrorKind::NotFound
            && first_err.is_none()
        {
            first_err = Some(err);
        }

        match stack.pop() {
            Some(frame) => {
                cur_fd = parent_fd;
                cur_dev = frame.dev;
                cur_ino = frame.ino;
                cur_name = frame.name_in_parent;
                cur_pending = frame.pending;
                cur_scanned = true;
            }
            None => break,
        }
    }

    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

#[cfg(not(unix))]
fn remove_dir_iterative_no_follow(root: &Path, cancel: Option<&AtomicBool>) -> std::io::Result<()> {
    let mut stack: Vec<(PathBuf, bool)> = vec![(root.to_path_buf(), false)];
    let mut first_err: Option<std::io::Error> = None;

    while let Some((dir, visited)) = stack.pop() {
        if is_cancelled(cancel) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "scratch reclaim cancelled",
            ));
        }

        if visited {
            if let Err(err) = fs::remove_dir(&dir)
                && err.kind() != std::io::ErrorKind::NotFound
                && first_err.is_none()
            {
                first_err = Some(err);
            }
            continue;
        }

        let read_dir = match fs::read_dir(&dir) {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
                continue;
            }
        };

        stack.push((dir.clone(), true));

        for item in read_dir.flatten() {
            let path = item.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            let ft = meta.file_type();
            if ft.is_symlink() || !ft.is_dir() {
                let _ = fs::remove_file(&path);
            } else {
                stack.push((path, false));
            }
        }
    }

    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(label: &str) -> Self {
            let seq = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!(
                "agent-depot-scratch-reclaim-ut-{label}-{}-{seq}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("create test dir");
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_marker(dir: &Path) -> PathBuf {
        let p = dir.join(".EPHEMERAL_SCRATCH");
        let mut f = File::create(&p).expect("create marker");
        f.write_all(b"{}").expect("write marker");
        p
    }

    fn write_sized_file(path: &Path, size: usize) -> u64 {
        let mut f = File::create(path).expect("create file");
        f.write_all(&vec![b'x'; size]).expect("write file");
        f.sync_all().expect("sync file");
        let meta = fs::symlink_metadata(path).expect("stat file");
        let mut dummy = HashSet::new();
        entry_disk_bytes(&meta, &mut dummy, 10)
    }

    fn base_config(dir: &Path, quota: u64, ttl: u64) -> ScratchConfig {
        ScratchConfig {
            mount_path: dir.to_path_buf(),
            marker_filename: ".EPHEMERAL_SCRATCH".to_string(),
            default_quota_bytes: quota,
            reclaim_threshold_pct: 75,
            soft_quota_pct: 80,
            default_ttl_seconds: ttl,
            reclaim_enabled: true,
            reclaim_interval_seconds: 60,
        }
    }

    #[test]
    fn skips_when_mount_path_missing() {
        let tmp = TestDir::new("missing");
        let missing = tmp.path().join("does-not-exist");
        let cfg = base_config(&missing, 1000, 60);
        let report = reclaim_scratch(&cfg, SystemTime::now()).expect("reclaim");
        assert!(report.skipped);
        assert_eq!(report.skip_reason.as_deref(), Some("mount_path_missing"));
        assert_eq!(report.total_evicted_entries(), 0);
    }

    #[test]
    fn skips_when_marker_missing_or_symlink() {
        let tmp = TestDir::new("no-marker");
        let f = tmp.path().join("keep.bin");
        write_sized_file(&f, 4096);
        let cfg = base_config(tmp.path(), 4096, 1);
        let now = SystemTime::now() + Duration::from_secs(100);

        let report = reclaim_scratch(&cfg, now).expect("reclaim");
        assert!(report.skipped);
        assert_eq!(report.skip_reason.as_deref(), Some("marker_missing"));
        assert!(f.exists());

        #[cfg(unix)]
        {
            let target = tmp.path().join("target");
            File::create(&target).expect("create target");
            std::os::unix::fs::symlink(&target, tmp.path().join(".EPHEMERAL_SCRATCH"))
                .expect("symlink marker");
            let report = reclaim_scratch(&cfg, now).expect("reclaim");
            assert!(report.skipped);
            assert_eq!(
                report.skip_reason.as_deref(),
                Some("marker_not_regular_file")
            );
            assert!(f.exists());
        }
    }

    #[test]
    fn validate_scratch_reclaim_path_rejects_unsafe_paths() {
        let data = Path::new("/var/lib/agent-depot");
        assert!(validate_scratch_reclaim_path(Path::new("/"), &[data]).is_err());
        assert!(validate_scratch_reclaim_path(Path::new(""), &[data]).is_err());
        assert!(validate_scratch_reclaim_path(Path::new("scratch"), &[data]).is_err());
        assert!(validate_scratch_reclaim_path(Path::new("/etc"), &[data]).is_err());
        assert!(validate_scratch_reclaim_path(Path::new("/workspace/sub"), &[data]).is_err());
        assert!(
            validate_scratch_reclaim_path(Path::new("/var/lib/agent-depot/sub"), &[data]).is_err()
        );
        assert!(validate_scratch_reclaim_path(Path::new("/scratch"), &[data]).is_ok());
    }

    #[test]
    fn below_threshold_and_not_expired_evicts_nothing() {
        let tmp = TestDir::new("below");
        let marker = write_marker(tmp.path());
        let f = tmp.path().join("fresh.bin");
        let used = write_sized_file(&f, 4096);

        let quota = used * 2; // 50% < 75%
        let cfg = base_config(tmp.path(), quota, 3600);
        let report = reclaim_scratch(&cfg, SystemTime::now()).expect("reclaim");
        assert!(!report.skipped);
        assert_eq!(report.used_bytes_before, used);
        assert_eq!(report.used_bytes_after, used);
        assert_eq!(report.total_evicted_entries(), 0);
        assert!(!report.soft_quota_exceeded);
        assert!(marker.exists());
        assert!(f.exists());
    }

    #[test]
    fn evicts_expired_ttl_entries_and_preserves_marker() {
        let tmp = TestDir::new("ttl");
        let marker = write_marker(tmp.path());
        let old = tmp.path().join("old.bin");
        let bytes = write_sized_file(&old, 4096);

        let now = SystemTime::now() + Duration::from_secs(90_000);
        let cfg = base_config(tmp.path(), bytes * 100, 86_400);
        let report = reclaim_scratch(&cfg, now).expect("reclaim");
        assert_eq!(report.evicted_ttl_entries, 1);
        assert_eq!(report.evicted_ttl_bytes, bytes);
        assert_eq!(report.evicted_quota_entries, 0);
        assert!(!old.exists());
        assert!(marker.exists());
    }

    #[test]
    fn evicts_oldest_entries_at_75_pct_quota_watermark() {
        let tmp = TestDir::new("quota");
        let marker = write_marker(tmp.path());

        let mut per_file = 0;
        for name in ["a", "b", "c", "d"] {
            let p = tmp.path().join(name);
            per_file = write_sized_file(&p, 4096);
            std::thread::sleep(Duration::from_millis(15));
        }

        // Quota = 4 * per_file -> 75% threshold = 3 * per_file.
        // Evicting 2 oldest leaves 2 * per_file (50% < 75%).
        let quota = per_file * 4;
        let cfg = base_config(tmp.path(), quota, 86_400);
        let report = reclaim_scratch(&cfg, SystemTime::now()).expect("reclaim");
        assert_eq!(report.used_bytes_before, per_file * 4);
        assert_eq!(report.evicted_ttl_entries, 0);
        assert_eq!(report.evicted_quota_entries, 2);
        assert_eq!(report.used_bytes_after, per_file * 2);
        assert!(!report.soft_quota_exceeded);

        assert!(!tmp.path().join("a").exists());
        assert!(!tmp.path().join("b").exists());
        assert!(tmp.path().join("c").exists());
        assert!(tmp.path().join("d").exists());
        assert!(marker.exists());
    }

    #[cfg(unix)]
    #[test]
    fn does_not_follow_symlinks_when_evicting() {
        let tmp = TestDir::new("symlink");
        write_marker(tmp.path());
        let outside = TestDir::new("symlink-outside");
        let secret = outside.path().join("keep.txt");
        write_sized_file(&secret, 64);

        let link = tmp.path().join("link-to-outside");
        std::os::unix::fs::symlink(outside.path(), &link).expect("symlink");

        let now = SystemTime::now() + Duration::from_secs(10);
        let cfg = base_config(tmp.path(), 4096 * 10, 1);
        let report = reclaim_scratch(&cfg, now).expect("reclaim");

        assert_eq!(report.evicted_ttl_entries, 1);
        assert!(!link.exists() && fs::symlink_metadata(&link).is_err());
        assert!(secret.exists());
    }

    #[test]
    fn removes_deeply_nested_directory_without_stack_overflow() {
        let tmp = TestDir::new("deep");
        write_marker(tmp.path());
        let root_dir = tmp.path().join("deep-tree");
        let mut cur = root_dir.clone();
        // Depth 512 stays under Linux PATH_MAX (4096) while exercising iterative removal.
        for _ in 0..512 {
            cur.push("a");
        }
        fs::create_dir_all(&cur).expect("create deep tree");
        let res = remove_dir_iterative_no_follow(&root_dir, None);
        assert!(res.is_ok(), "iterative delete failed: {res:?}");
        assert!(!root_dir.exists());
    }

    #[test]
    fn cleans_stale_staging_entries_and_evicts_directories() {
        let tmp = TestDir::new("staging");
        write_marker(tmp.path());

        let stale_staging = tmp.path().join(format!("{RECLAIM_STAGING_PREFIX}999-0"));
        fs::create_dir_all(&stale_staging).expect("mkdir staging");
        write_sized_file(&stale_staging.join("leftover"), 64);

        let task_dir = tmp.path().join("task-old");
        fs::create_dir_all(&task_dir).expect("mkdir task");
        let bytes = write_sized_file(&task_dir.join("artifact.bin"), 4096);

        let now = SystemTime::now() + Duration::from_secs(90_000);
        let cfg = base_config(tmp.path(), bytes * 100, 86_400);
        let report = reclaim_scratch(&cfg, now).expect("reclaim");

        assert_eq!(report.cleaned_staging_entries, 1);
        assert!(!stale_staging.exists());
        assert_eq!(report.evicted_ttl_entries, 1);
        assert_eq!(report.evicted_ttl_bytes, bytes);
        assert!(!task_dir.exists());
    }

    #[test]
    fn threshold_bytes_handles_large_values_without_overflow() {
        assert_eq!(
            threshold_bytes(10 * 1024 * 1024 * 1024, 75),
            75 * 1024 * 1024 * 1024 / 10
        );
        assert_eq!(threshold_bytes(u64::MAX, 100), u64::MAX);
    }

    #[cfg(unix)]
    #[test]
    fn flock_uses_private_lock_file_and_rejects_concurrent_holder() {
        let tmp = TestDir::new("flock");
        let lock_dir = TestDir::new("flock-private");
        write_marker(tmp.path());
        let root_fd = open_dir_nofollow_path(tmp.path()).expect("open root");

        let outcome1 = RootLockGuard::try_acquire(&root_fd, Some(lock_dir.path()));
        let guard1 = match outcome1 {
            LockOutcome::Acquired(g) => g,
            _ => panic!("first private flock should succeed"),
        };
        assert!(
            !tmp.path().join(RECLAIM_LOCK_FILENAME).exists(),
            "flock must not create a lock file inside scratch"
        );
        let st = fstat_fd(&root_fd).expect("stat root");
        let expected_lock = lock_dir
            .path()
            .join(format!("scratch-reclaim-{}-{}.lock", st.st_dev, st.st_ino));
        let lock_meta = fs::symlink_metadata(&expected_lock).expect("lock file exists");
        assert_eq!(
            lock_meta.mode() & 0o777,
            0o600,
            "private lock file must have mode 0600"
        );

        let outcome2 = RootLockGuard::try_acquire(&root_fd, Some(lock_dir.path()));
        assert!(
            matches!(outcome2, LockOutcome::Busy),
            "second concurrent flock must report Busy"
        );

        drop(guard1);
        let outcome3 = RootLockGuard::try_acquire(&root_fd, Some(lock_dir.path()));
        assert!(
            matches!(outcome3, LockOutcome::Acquired(_)),
            "flock must succeed after release"
        );
    }

    #[cfg(unix)]
    #[test]
    fn fd_relative_removal_does_not_follow_inner_symlink_outside_root() {
        let tmp = TestDir::new("fd-symlink");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(&outside).expect("mkdir outside");
        let secret = outside.join("keep.txt");
        fs::write(&secret, b"do-not-delete").expect("write secret");

        let target = tmp.path().join("victim");
        let nested = target.join("sub");
        fs::create_dir_all(&nested).expect("mkdir nested");
        let link = nested.join("escape");
        std::os::unix::fs::symlink(&outside, &link).expect("symlink outside");

        remove_dir_iterative_no_follow(&target, None).expect("remove tree");
        assert!(!target.exists());
        assert!(secret.exists(), "outside file must never be deleted");
    }

    #[cfg(unix)]
    #[test]
    fn measures_and_removes_tree_exceeding_path_max() {
        let tmp = TestDir::new("path-max");
        let root_dir = tmp.path().join("ultra-deep");
        fs::create_dir_all(&root_dir).expect("mkdir ultra-deep");

        // Build > 4500 bytes of path depth using openat + mkdirat (exceeds Linux PATH_MAX 4096).
        let mut cur_fd = open_dir_nofollow_path(&root_dir).expect("open root");
        let seg = c"abcd";
        for _ in 0..950 {
            let rc = unsafe { libc::mkdirat(cur_fd.as_raw_fd(), seg.as_ptr(), 0o755) };
            assert_eq!(rc, 0, "mkdirat failed: {}", std::io::Error::last_os_error());
            cur_fd = open_dir_nofollow_at(&cur_fd, seg).expect("open child");
        }
        let leaf = c"leaf.bin";
        let raw_file = unsafe {
            libc::openat(
                cur_fd.as_raw_fd(),
                leaf.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
                0o644,
            )
        };
        assert!(raw_file >= 0);
        let mut f = unsafe { File::from_raw_fd(raw_file) };
        f.write_all(&vec![b'z'; 4096]).expect("write leaf");
        f.sync_all().expect("sync leaf");
        drop(f);
        drop(cur_fd);

        let mut seen = HashSet::new();
        let measured = measure_dir_no_follow(
            &root_dir,
            UNIX_EPOCH,
            SystemTime::now(),
            &mut seen,
            100_000,
            None,
        );
        assert!(
            measured.complete,
            "ultra-deep measurement must complete cleanly"
        );
        assert!(
            measured.size_bytes >= 4096,
            "expected >= 4096 bytes beyond PATH_MAX, got {}",
            measured.size_bytes
        );

        remove_dir_iterative_no_follow(&root_dir, None).expect("remove ultra-deep tree");
        assert!(!root_dir.exists());
    }

    #[cfg(unix)]
    #[test]
    fn measures_and_removes_wide_and_deep_trees_with_bounded_fds() {
        let tmp = TestDir::new("wide-tree");
        let wide = tmp.path().join("wide");
        fs::create_dir_all(&wide).expect("mkdir wide");
        for i in 0..1_200 {
            let d = wide.join(format!("d-{i}"));
            fs::create_dir(&d).expect("mkdir sibling");
        }
        write_sized_file(&wide.join("d-1199").join("payload.bin"), 4096);

        let mut seen = HashSet::new();
        let measured = measure_dir_no_follow(
            &wide,
            UNIX_EPOCH,
            SystemTime::now(),
            &mut seen,
            100_000,
            None,
        );
        assert!(measured.complete, "wide tree measurement must be complete");
        assert!(
            measured.size_bytes >= 4096,
            "expected >= 4096 bytes, got {}",
            measured.size_bytes
        );

        remove_dir_iterative_no_follow(&wide, None).expect("remove wide tree");
        assert!(!wide.exists());
    }

    #[test]
    fn remove_entry_atomically_skips_entry_touched_after_scan() {
        let tmp = TestDir::new("n7-touched");
        let p = tmp.path().join("active.bin");
        write_sized_file(&p, 4096);
        let meta = fs::symlink_metadata(&p).expect("stat");
        let now = SystemTime::now() + Duration::from_secs(10);
        let entry = ScratchEntry {
            name: OsString::from("active.bin"),
            path: p.clone(),
            size_bytes: 4096,
            last_activity: SystemTime::now() - Duration::from_secs(10),
            is_dir: false,
            is_symlink: false,
            id: FileIdentity::from_metadata(&meta),
            scanned_root_mtime: meta.modified().unwrap_or(UNIX_EPOCH),
            scanned_max_descendant_ctime: UNIX_EPOCH,
            complete: true,
        };
        let outcome = remove_entry_atomically(tmp.path(), &entry, now, None).expect("remove");
        assert!(matches!(outcome, RemoveOutcome::Replaced));
        assert!(p.exists(), "entry touched after scan must not be deleted");
    }

    #[test]
    fn remove_entry_atomically_rolls_back_on_nested_write_after_scan() {
        let tmp = TestDir::new("n7-nested");
        let dir = tmp.path().join("task-dir");
        let nested = dir.join("sub");
        fs::create_dir_all(&nested).expect("mkdir nested");
        let file = nested.join("active.bin");
        write_sized_file(&file, 4096);

        let dir_meta = fs::symlink_metadata(&dir).expect("stat dir");
        // Pretend the initial scan observed an older descendant ctime before the write.
        let scan_activity = SystemTime::now() - Duration::from_secs(10);
        let now = SystemTime::now() + Duration::from_secs(10);
        let entry = ScratchEntry {
            name: OsString::from("task-dir"),
            path: dir.clone(),
            size_bytes: 4096,
            last_activity: scan_activity,
            is_dir: true,
            is_symlink: false,
            id: FileIdentity::from_metadata(&dir_meta),
            scanned_root_mtime: dir_meta.modified().unwrap_or(UNIX_EPOCH),
            scanned_max_descendant_ctime: scan_activity,
            complete: true,
        };

        let outcome = remove_entry_atomically(tmp.path(), &entry, now, None).expect("remove");
        assert!(
            matches!(outcome, RemoveOutcome::Replaced),
            "nested write after scan must abort removal and preserve dir"
        );
        assert!(dir.exists(), "directory must exist");
        assert!(file.exists(), "nested file must be preserved");
    }

    #[test]
    fn checking_prefix_entry_is_not_blindly_wiped_as_staging() {
        let tmp = TestDir::new("m1-checking");
        write_marker(tmp.path());
        let checking_dir = tmp.path().join(format!("{RECLAIM_CHECKING_PREFIX}1-abc-0"));
        fs::create_dir_all(&checking_dir).expect("mkdir checking");
        let bytes = write_sized_file(&checking_dir.join("live.bin"), 4096);

        // Fresh checking entry below quota and TTL must NOT be deleted as stale staging.
        let cfg = base_config(tmp.path(), bytes * 10, 3600);
        let report = reclaim_scratch(&cfg, SystemTime::now()).expect("reclaim");
        assert_eq!(report.cleaned_staging_entries, 0);
        assert_eq!(report.total_evicted_entries(), 0);
        assert!(checking_dir.join("live.bin").exists());
    }

    #[cfg(unix)]
    #[test]
    fn future_mtime_does_not_exempt_directory_from_quota_eviction() {
        let tmp = TestDir::new("m3-future-mtime");
        write_marker(tmp.path());
        let big = tmp.path().join("big-future");
        fs::create_dir_all(&big).expect("mkdir big");
        let big_file = big.join("data.bin");
        let big_bytes = write_sized_file(&big_file, 16 * 1024);

        // Set a far-future mtime (2099) on the nested file using libc::utimensat.
        let cpath = path_to_cstring(&big_file).expect("cpath");
        let times = [
            libc::timespec {
                tv_sec: 4_070_908_800,
                tv_nsec: 0,
            },
            libc::timespec {
                tv_sec: 4_070_908_800,
                tv_nsec: 0,
            },
        ];
        let rc = unsafe { libc::utimensat(libc::AT_FDCWD, cpath.as_ptr(), times.as_ptr(), 0) };
        assert_eq!(
            rc,
            0,
            "utimensat failed: {}",
            std::io::Error::last_os_error()
        );

        // Quota equals big_bytes so 75% threshold forces eviction of `big-future`.
        let cfg = base_config(tmp.path(), big_bytes, 86_400);
        let report = reclaim_scratch(&cfg, SystemTime::now()).expect("reclaim");
        assert_eq!(report.evicted_quota_entries, 1);
        assert!(
            !big.exists(),
            "future mtime must not exempt directory from quota eviction"
        );
    }

    #[test]
    fn measure_dir_no_follow_marks_cancelled_scan_incomplete() {
        let tmp = TestDir::new("cancel-measure");
        let dir = tmp.path().join("tree");
        fs::create_dir_all(&dir).expect("mkdir tree");
        write_sized_file(&dir.join("file.bin"), 4096);
        let cancel = AtomicBool::new(true);
        let mut seen = HashSet::new();
        let measured = measure_dir_no_follow(
            &dir,
            UNIX_EPOCH,
            SystemTime::now(),
            &mut seen,
            100_000,
            Some(&cancel),
        );
        assert!(
            !measured.complete,
            "cancelled measurement must return complete=false"
        );
    }
}
