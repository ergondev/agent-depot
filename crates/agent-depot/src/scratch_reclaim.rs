//! Ephemeral `/scratch` background TTL expiration and quota high-watermark
//! reclamation engine.
//!
//! Safety invariants:
//! - Never deletes the configured marker file (default `.EPHEMERAL_SCRATCH`).
//! - Never follows symlinks when computing sizes, mtimes, or removing entries.
//! - Only enumerates and removes direct children of `config.mount_path`.
//! - Uses atomic same-directory rename before recursive removal to avoid
//!   exposing half-deleted directory trees to concurrent readers.
//! - Bounds in-memory tracking via `max_tracked_entries`.

use std::ffi::OsString;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

use crate::config::ScratchConfig;
use crate::error::Result;

/// Default whether background scratch reclamation is enabled.
pub const DEFAULT_SCRATCH_RECLAIM_ENABLED: bool = true;

/// Default interval in seconds between background scratch reclaim sweeps.
pub const DEFAULT_SCRATCH_RECLAIM_INTERVAL_SECONDS: u64 = 60;

/// Hidden prefix used for atomic staging renames before deletion.
pub const RECLAIM_STAGING_PREFIX: &str = ".agent-depot-reclaim-";

/// Maximum number of top-level scratch entries tracked in memory per pass.
/// Keeps daemon memory bounded even on directories with millions of files.
pub const DEFAULT_MAX_TRACKED_ENTRIES: usize = 100_000;

static STAGING_SEQ: AtomicU64 = AtomicU64::new(0);

/// Structured outcome of a single scratch reclamation pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScratchReclaimReport {
    /// Whether the pass was skipped (e.g. mount path does not exist).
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
    /// Total top-level entries inspected (excluding marker file).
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

#[derive(Debug)]
struct ScratchEntry {
    name: OsString,
    path: PathBuf,
    size_bytes: u64,
    last_modified: SystemTime,
    is_dir: bool,
    is_symlink: bool,
}

/// Compute a percentage of `quota_bytes` without `u64` overflow.
pub fn threshold_bytes(quota_bytes: u64, pct: u8) -> u64 {
    ((quota_bytes as u128).saturating_mul(pct as u128) / 100) as u64
}

/// Execute a single TTL + quota high-watermark reclamation pass on `config.mount_path`.
pub fn reclaim_scratch(config: &ScratchConfig, now: SystemTime) -> Result<ScratchReclaimReport> {
    reclaim_scratch_with_limit(config, now, DEFAULT_MAX_TRACKED_ENTRIES)
}

/// Execute a single reclamation pass with an explicit cap on tracked top-level entries.
pub fn reclaim_scratch_with_limit(
    config: &ScratchConfig,
    now: SystemTime,
    max_tracked_entries: usize,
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

    let marker_name = config.marker_filename.as_str();
    let mut entries = Vec::new();
    let mut used_bytes: u64 = 0;

    for item in fs::read_dir(root)? {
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

        // Never delete the ephemeral scratch marker file (or symlink with its name).
        if name_lossy == marker_name {
            continue;
        }

        let path = root.join(&name);

        // Clean up any leftover staging entries from a previously interrupted pass.
        if name_lossy.starts_with(RECLAIM_STAGING_PREFIX) {
            match remove_staged_path(&path) {
                Ok(()) => {
                    report.cleaned_staging_entries += 1;
                }
                Err(err) => {
                    warn!(path = %path.display(), error = %err, "failed to clean staging scratch entry");
                    report.errors += 1;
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
        let base_mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);

        let (size_bytes, last_modified) = if is_dir {
            measure_dir_no_follow(&path, base_mtime)
        } else {
            (meta.len(), base_mtime)
        };

        used_bytes = used_bytes.saturating_add(size_bytes);
        report.entries_scanned += 1;

        if entries.len() < max_tracked_entries {
            entries.push(ScratchEntry {
                name,
                path,
                size_bytes,
                last_modified,
                is_dir,
                is_symlink,
            });
        } else {
            report.truncated = true;
        }
    }

    report.used_bytes_before = used_bytes;

    // Sort oldest-first, tie-breaking deterministically by entry name.
    entries.sort_by(|a, b| {
        a.last_modified
            .cmp(&b.last_modified)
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
        let expired = ttl_cutoff
            .map(|cutoff| entry.last_modified < cutoff)
            .unwrap_or(false);
        if expired {
            match remove_entry_atomically(root, &entry) {
                Ok(()) => {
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
    if quota_bytes > 0 && used_bytes >= reclaim_threshold_bytes {
        for entry in remaining {
            if used_bytes < reclaim_threshold_bytes {
                break;
            }
            match remove_entry_atomically(root, &entry) {
                Ok(()) => {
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

fn is_safe_child_name(name: &OsString) -> bool {
    let mut comps = Path::new(name).components();
    matches!(comps.next(), Some(Component::Normal(_))) && comps.next().is_none()
}

/// Recursively measure regular/symlink byte size and latest mtime without following symlinks.
/// Uses an explicit stack so deeply nested directories cannot overflow the call stack.
fn measure_dir_no_follow(dir: &Path, initial_mtime: SystemTime) -> (u64, SystemTime) {
    let mut total_bytes: u64 = 0;
    let mut newest_mtime = initial_mtime;
    let mut stack = vec![dir.to_path_buf()];

    while let Some(current) = stack.pop() {
        let Ok(read_dir) = fs::read_dir(&current) else {
            continue;
        };
        for item in read_dir.flatten() {
            let path = item.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if let Ok(mtime) = meta.modified()
                && mtime > newest_mtime
            {
                newest_mtime = mtime;
            }
            let ft = meta.file_type();
            if ft.is_symlink() {
                total_bytes = total_bytes.saturating_add(meta.len());
            } else if ft.is_dir() {
                stack.push(path);
            } else {
                total_bytes = total_bytes.saturating_add(meta.len());
            }
        }
    }

    (total_bytes, newest_mtime)
}

/// Rename `entry` to a hidden same-directory staging path before removing it,
/// so concurrent readers never observe a half-deleted directory tree.
fn remove_entry_atomically(root: &Path, entry: &ScratchEntry) -> std::io::Result<()> {
    if entry.is_symlink || !entry.is_dir {
        return fs::remove_file(&entry.path);
    }

    let seq = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
    let staging_name = format!("{RECLAIM_STAGING_PREFIX}{}-{seq}", std::process::id());
    let staging_path = root.join(staging_name);

    fs::rename(&entry.path, &staging_path)?;
    fs::remove_dir_all(&staging_path)
}

fn remove_staged_path(path: &Path) -> std::io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        fs::remove_file(path)
    } else {
        fs::remove_dir_all(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;
    use std::time::UNIX_EPOCH;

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

    fn write_sized_file(path: &Path, size: usize) {
        let mut f = File::create(path).expect("create file");
        f.write_all(&vec![b'x'; size]).expect("write file");
    }

    fn set_mtime(path: &Path, mtime: SystemTime) {
        // Use filetime via std::fs::File::set_modified (stable since Rust 1.75).
        let f = fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open for set_modified");
        f.set_modified(mtime).expect("set_modified");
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
    fn below_threshold_and_not_expired_evicts_nothing() {
        let tmp = TestDir::new("below");
        let now = UNIX_EPOCH + Duration::from_secs(10_000);
        write_sized_file(&tmp.path().join(".EPHEMERAL_SCRATCH"), 100);
        let f = tmp.path().join("fresh.bin");
        write_sized_file(&f, 500);
        set_mtime(&f, now - Duration::from_secs(10));

        let cfg = base_config(tmp.path(), 1000, 3600);
        let report = reclaim_scratch(&cfg, now).expect("reclaim");
        assert!(!report.skipped);
        assert_eq!(report.used_bytes_before, 500);
        assert_eq!(report.used_bytes_after, 500);
        assert_eq!(report.total_evicted_entries(), 0);
        assert!(!report.soft_quota_exceeded);
        assert!(tmp.path().join(".EPHEMERAL_SCRATCH").exists());
        assert!(f.exists());
    }

    #[test]
    fn evicts_expired_ttl_entries_and_preserves_marker() {
        let tmp = TestDir::new("ttl");
        let now = UNIX_EPOCH + Duration::from_secs(100_000);

        let marker = tmp.path().join(".EPHEMERAL_SCRATCH");
        write_sized_file(&marker, 200);
        set_mtime(&marker, now - Duration::from_secs(90_000));

        let old = tmp.path().join("old.bin");
        write_sized_file(&old, 100);
        set_mtime(&old, now - Duration::from_secs(90_000));

        let fresh = tmp.path().join("fresh.bin");
        write_sized_file(&fresh, 100);
        set_mtime(&fresh, now - Duration::from_secs(100));

        let cfg = base_config(tmp.path(), 10_000, 86_400);
        let report = reclaim_scratch(&cfg, now).expect("reclaim");
        assert_eq!(report.evicted_ttl_entries, 1);
        assert_eq!(report.evicted_ttl_bytes, 100);
        assert_eq!(report.evicted_quota_entries, 0);
        assert!(!old.exists());
        assert!(fresh.exists());
        assert!(marker.exists());
    }

    #[test]
    fn evicts_oldest_entries_at_75_pct_quota_watermark() {
        let tmp = TestDir::new("quota");
        let now = UNIX_EPOCH + Duration::from_secs(10_000);

        // Quota = 1000, threshold = 750. 4 files x 250 = 1000 (100%).
        // Expect 2 oldest evicted so remaining = 500 (< 750).
        for (idx, name) in ["a", "b", "c", "d"].iter().enumerate() {
            let p = tmp.path().join(name);
            write_sized_file(&p, 250);
            set_mtime(&p, now - Duration::from_secs((4 - idx as u64) * 10));
        }
        let marker = tmp.path().join(".EPHEMERAL_SCRATCH");
        write_sized_file(&marker, 50);

        let cfg = base_config(tmp.path(), 1000, 86_400);
        let report = reclaim_scratch(&cfg, now).expect("reclaim");
        assert_eq!(report.used_bytes_before, 1000);
        assert_eq!(report.evicted_ttl_entries, 0);
        assert_eq!(report.evicted_quota_entries, 2);
        assert_eq!(report.evicted_quota_bytes, 500);
        assert_eq!(report.used_bytes_after, 500);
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
        let outside = TestDir::new("symlink-outside");
        let secret = outside.path().join("keep.txt");
        write_sized_file(&secret, 50);

        let link = tmp.path().join("link-to-outside");
        std::os::unix::fs::symlink(outside.path(), &link).expect("symlink");

        // Trigger TTL=1s expiration against future `now`.
        let now = SystemTime::now() + Duration::from_secs(10);
        let cfg = base_config(tmp.path(), 1000, 1);
        let report = reclaim_scratch(&cfg, now).expect("reclaim");

        assert_eq!(report.evicted_ttl_entries, 1);
        assert!(!link.exists() && fs::symlink_metadata(&link).is_err());
        assert!(secret.exists());
    }

    #[test]
    fn cleans_stale_staging_entries_and_evicts_directories() {
        let tmp = TestDir::new("staging");

        let stale_staging = tmp.path().join(format!("{RECLAIM_STAGING_PREFIX}999-0"));
        fs::create_dir_all(&stale_staging).expect("mkdir staging");
        write_sized_file(&stale_staging.join("leftover"), 10);

        let task_dir = tmp.path().join("task-old");
        fs::create_dir_all(&task_dir).expect("mkdir task");
        let inner = task_dir.join("artifact.bin");
        write_sized_file(&inner, 300);

        // Advance `now` past the TTL so both the directory and its inner file are expired.
        let now = SystemTime::now() + Duration::from_secs(90_000);
        let cfg = base_config(tmp.path(), 10_000, 86_400);
        let report = reclaim_scratch(&cfg, now).expect("reclaim");

        assert_eq!(report.cleaned_staging_entries, 1);
        assert!(!stale_staging.exists());
        assert_eq!(report.evicted_ttl_entries, 1);
        assert_eq!(report.evicted_ttl_bytes, 300);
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
}
