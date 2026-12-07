//! JSON lines record of every Claude session and Codex thread compaction
//! request
//!
//! Each line says what asked for the compaction, the session's size and idle
//! time then, and what T3 answered. The size after compaction is in the session
//! transcript's `compact_boundary` line, or the Codex rollout's `token_count`
//! after its `compacted` line, so analysis joins the two by session

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use chrono::{DateTime, Utc};
use nix::fcntl::{Flock, FlockArg};
use serde::Serialize;
use tracing::warn;

use crate::callback::stale_context::ContextUse;
use crate::domain::ThreadId;
use crate::t3::{ProviderThread, WakeOutcome};

/// Maximum size of an append-only log file before rotating it to `<file>.1`
pub(crate) const MAX_LOG_BYTES: u64 = 10 * 1024 * 1024;

/// Path of the single rotated backup kept beside `path` (`<name>.1`)
#[must_use]
pub(crate) fn rotated_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".1");
    PathBuf::from(name)
}

/// Rotate `path` to `<path>.1` when it is a regular file of at least `max_bytes`
///
/// Takes an advisory exclusive `flock` on the file inode and re-checks the path's
/// `(dev, ino)` before renaming, so concurrent writers or CLI `gc` passes never
/// double-rotate a newly created log. POSIX rename is atomic, so an `O_APPEND`
/// writer that already opened `path` finishes writing into the rotated file and
/// the next open starts fresh
pub(crate) fn rotate_if_oversized(path: &Path, max_bytes: u64) -> io::Result<bool> {
    let initial = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if !initial.is_file() || initial.len() < max_bytes {
        return Ok(false);
    }
    let file = match OpenOptions::new().read(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let opened = file.metadata()?;
    if !opened.is_file() || opened.dev() != initial.dev() || opened.ino() != initial.ino() {
        return Ok(false);
    }
    let locked = Flock::lock(file, FlockArg::LockExclusive)
        .map_err(|(_, errno)| io::Error::from_raw_os_error(errno as i32))?;
    let current = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if !current.is_file()
        || current.dev() != opened.dev()
        || current.ino() != opened.ino()
        || current.len() < max_bytes
    {
        return Ok(false);
    }
    fs::rename(path, rotated_path(path))?;
    drop(locked);
    Ok(true)
}

/// What asked for a compaction
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Trigger {
    /// The daemon's scan of idle threads that wait on a task
    Idle,
    /// The dashboard's Compact button, or `homebased thread compact`; it
    /// waits behind a running turn instead of being refused
    Manual,
    /// A `homebased thread watch --action compact` that fired
    Watch,
    /// A callback that arrived after the prompt cache lapsed
    Callback,
}

/// Log the daemon writes callback compactions to
///
/// Callback delivery runs deep in transport code that has no homebased home,
/// so the daemon sets the path once at startup instead of threading it through
static DEFAULT_PATH: OnceLock<PathBuf> = OnceLock::new();

/// Set the log [`record_default`] writes to, once per process
pub fn set_default(path: PathBuf) {
    let _ = DEFAULT_PATH.set(path);
}

/// [`record`] to the log set by [`set_default`], if any
pub fn record_default(
    trigger: Trigger,
    session: ProviderThread,
    usage: &ContextUse,
    outcome: &WakeOutcome,
    now: DateTime<Utc>,
) {
    if let Some(path) = DEFAULT_PATH.get() {
        record(path, trigger, session, usage, outcome, None, now);
    }
}

/// One compaction request
#[derive(Debug, Serialize)]
struct Record<'a> {
    at: DateTime<Utc>,
    trigger: Trigger,
    /// `claude` or `codex`; lines from before Codex compaction have none
    provider: &'static str,
    session: ThreadId,
    t3_thread: Option<&'a str>,
    tokens: u64,
    last_active: DateTime<Utc>,
    idle_secs: i64,
    cache_warm: bool,
    outcome: &'static str,
    detail: Option<&'a str>,
    /// T3 run a queued compaction waits behind
    #[serde(skip_serializing_if = "Option::is_none")]
    behind_run: Option<&'a str>,
}

/// Append one request and T3's answer to the log at `path`
///
/// `behind_run` is the T3 run that a queued compaction waits behind. The log
/// is for analysis, so a write failure is only reported
pub fn record(
    path: &Path,
    trigger: Trigger,
    session: ProviderThread,
    usage: &ContextUse,
    outcome: &WakeOutcome,
    behind_run: Option<&str>,
    now: DateTime<Utc>,
) {
    let (label, t3_thread, detail) = match outcome {
        WakeOutcome::Woken { t3_thread } if behind_run.is_some() => {
            ("queued", Some(t3_thread.as_str()), None)
        }
        WakeOutcome::Woken { t3_thread } => ("started", Some(t3_thread.as_str()), None),
        WakeOutcome::NotT3Thread => ("not_t3_thread", None, None),
        WakeOutcome::Unavailable(detail) => ("unavailable", None, Some(detail.as_str())),
        WakeOutcome::Refused(detail) => ("refused", None, Some(detail.as_str())),
        WakeOutcome::Uncertain(detail) => ("uncertain", None, Some(detail.as_str())),
        WakeOutcome::ApiChanged(detail) => ("api_changed", None, Some(detail.as_str())),
    };
    let line = Record {
        at: now,
        trigger,
        provider: session.provider(),
        session: session.id(),
        t3_thread,
        tokens: usage.tokens(),
        last_active: usage.last_active(),
        idle_secs: (now - usage.last_active()).num_seconds(),
        cache_warm: usage.cache_warm(now),
        outcome: label,
        detail,
        behind_run,
    };

    append_record(path, &line, MAX_LOG_BYTES);
}

fn append_record(path: &Path, line: &Record<'_>, max_bytes: u64) {
    let written = serde_json::to_string(line)
        .map_err(io::Error::other)
        .and_then(|mut json| {
            json.push('\n');
            let _ = rotate_if_oversized(path, max_bytes);
            // one append-mode write per line, so the scan and the dashboard never interleave
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)?
                .write_all(json.as_bytes())
        });
    if let Err(error) = written {
        warn!("compaction log {}: {error}", path.display());
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use tempfile::tempdir;
    use uuid::Uuid;

    use super::{Record, Trigger, append_record, rotated_path};
    use crate::domain::ThreadId;

    #[test]
    fn compaction_log_rotates_on_write_and_bounds_total_size() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("compactions.jsonl");
        let backup = rotated_path(&path);
        let now = Utc::now();
        let line = Record {
            at: now,
            trigger: Trigger::Idle,
            provider: "claude",
            session: ThreadId(Uuid::now_v7()),
            t3_thread: None,
            tokens: 100_000,
            last_active: now,
            idle_secs: 0,
            cache_warm: true,
            outcome: "not_t3_thread",
            detail: None,
            behind_run: None,
        };

        // cap small enough that a few lines trigger multiple rotations
        let limit = 400;
        for _ in 0..10 {
            append_record(&path, &line, limit);
        }

        assert!(path.exists());
        assert!(backup.exists());
        let active_text = std::fs::read_to_string(&path).unwrap();
        let backup_text = std::fs::read_to_string(&backup).unwrap();
        assert!(!active_text.is_empty());
        assert!(!backup_text.is_empty());
        // every line in both active and rotated files must be valid JSON
        for raw in active_text.lines().chain(backup_text.lines()) {
            let parsed: serde_json::Value = serde_json::from_str(raw).unwrap();
            assert_eq!(parsed["trigger"], "idle");
        }
        // bounded to at most 2 * limit (plus at most one line written right before crossing)
        assert!(active_text.len() as u64 <= limit + 300);
        assert!(backup_text.len() as u64 <= limit + 300);
    }
}
