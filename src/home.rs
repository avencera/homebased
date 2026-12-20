//! State directory resolution and task directory layout.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

use crate::domain::TaskId;
use crate::error::AppError;
use crate::message::MessageId;
use crate::service::ServiceId;

/// Unix socket file name under `$HOMEBASED_HOME`.
pub const SOCK_NAME: &str = "homebased.sock";
/// SQLite database file name under `$HOMEBASED_HOME`.
pub const DB_NAME: &str = "homebased_v1.sqlite";
/// Daemon singleton lock file name under `$HOMEBASED_HOME`.
pub const DAEMON_LOCK: &str = "daemon.lock";
/// Log that records callbacks `codex queue` could not deliver.
pub const FALLBACK_LOG: &str = "callback-fallback.log";
/// JSON lines log of Claude session compaction requests, kept for analysis.
pub const COMPACTION_LOG: &str = "compactions.jsonl";
/// Flock a task's or service's worker holds for as long as it runs.
pub const RUNNER_LOCK_FILE: &str = "runner.lock";
/// Per-task process-shared lock that serializes callback delivery.
pub const DELIVERY_LOCK: &str = "delivery.lock";
/// Stable machine UUID for this installation.
pub const MACHINE_ID: &str = "machine-id";
/// Durable fleet peer directory: explicit additions and last-known machines.
pub const FLEET_PEERS: &str = "fleet-peers.json";
/// Directory for direct-message queue evidence.
pub const MESSAGES_DIR: &str = "messages";
/// Log written by one direct-message queue attempt.
pub const MESSAGE_QUEUE_LOG: &str = "queue.log";
/// Process-shared lock inherited by one direct-message queue child.
pub const MESSAGE_DELIVERY_LOCK: &str = "delivery.lock";
/// Directory for long-lived services.
pub const SERVICES_DIR: &str = "services";

/// Resolved state root plus helpers for the on-disk layout.
#[derive(Debug, Clone)]
pub struct Home {
    root: PathBuf,
}

impl Home {
    /// Resolve `--home` / `HOMEBASED_HOME` / `$XDG_STATE_HOME/homebased` / `~/.local/state/homebased`.
    pub fn resolve(cli_home: Option<PathBuf>) -> Result<Self, AppError> {
        if let Some(path) = cli_home {
            return Ok(Self { root: path });
        }
        if let Ok(path) = std::env::var("HOMEBASED_HOME")
            && !path.is_empty()
        {
            return Ok(Self {
                root: PathBuf::from(path),
            });
        }
        if let Ok(path) = std::env::var("XDG_STATE_HOME")
            && !path.is_empty()
        {
            return Ok(Self {
                root: PathBuf::from(path).join("homebased"),
            });
        }
        let home = std::env::var("HOME").map_err(|_| AppError::Internal {
            message: "HOME is unset".into(),
        })?;
        Ok(Self {
            root: PathBuf::from(home).join(".local/state/homebased"),
        })
    }

    /// Create the root directory if needed.
    pub fn ensure(&self) -> Result<(), AppError> {
        fs::create_dir_all(self.tasks_dir())?;
        // job state directories are 0777 so container users can write, so the
        // root must keep other host users out
        fs::set_permissions(&self.root, fs::Permissions::from_mode(0o700))?;
        Ok(())
    }

    /// State root.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Unix socket path.
    #[must_use]
    pub fn sock_path(&self) -> PathBuf {
        self.root.join(SOCK_NAME)
    }

    /// SQLite path.
    #[must_use]
    pub fn db_path(&self) -> PathBuf {
        self.root.join(DB_NAME)
    }

    /// Daemon lock path.
    #[must_use]
    pub fn daemon_lock_path(&self) -> PathBuf {
        self.root.join(DAEMON_LOCK)
    }

    /// Fallback log for failed `codex queue` attempts.
    #[must_use]
    pub fn fallback_log_path(&self) -> PathBuf {
        self.root.join(FALLBACK_LOG)
    }

    /// Compaction request log path.
    #[must_use]
    pub fn compaction_log_path(&self) -> PathBuf {
        self.root.join(COMPACTION_LOG)
    }

    /// Stable machine UUID file.
    #[must_use]
    pub fn machine_id_path(&self) -> PathBuf {
        self.root.join(MACHINE_ID)
    }

    /// Durable fleet peer directory file.
    #[must_use]
    pub fn fleet_peers_path(&self) -> PathBuf {
        self.root.join(FLEET_PEERS)
    }

    /// Synced iroh membership and permanent removal records
    pub fn fleet_roster_path(&self) -> PathBuf {
        self.root.join("fleet-roster.json")
    }

    /// `tasks/` directory.
    #[must_use]
    pub fn tasks_dir(&self) -> PathBuf {
        self.root.join("tasks")
    }

    /// Variables a temporary machine's coordinator handed it at join, which
    /// every task and job run on the machine gets; absent on other machines
    #[must_use]
    pub fn pool_env_path(&self) -> PathBuf {
        self.root.join("temporary").join("env")
    }

    /// `iroh/secret.key`: this daemon's iroh key for the Fleet link, made on
    /// first use and kept so its endpoint id survives restarts
    #[must_use]
    pub fn iroh_key_path(&self) -> PathBuf {
        self.root.join("iroh").join("secret.key")
    }

    /// `jobs/` directory: each queue job's shared state and callback delivery.
    #[must_use]
    pub fn jobs_dir(&self) -> PathBuf {
        self.root.join("jobs")
    }

    /// Directory for one task.
    #[must_use]
    pub fn task_dir(&self, id: TaskId) -> PathBuf {
        self.tasks_dir().join(id.to_string())
    }

    /// Create the task directory and return its layout.
    pub fn prepare_task(&self, id: TaskId) -> Result<TaskPaths, AppError> {
        let paths = TaskPaths::new(self.task_dir(id));
        fs::create_dir_all(&paths.dir)?;
        Ok(paths)
    }

    /// Layout for an existing task.
    #[must_use]
    pub fn task_paths(&self, id: TaskId) -> TaskPaths {
        TaskPaths::new(self.task_dir(id))
    }

    /// Directory holding one subdirectory per service run.
    #[must_use]
    pub fn services_dir(&self) -> PathBuf {
        self.root.join(SERVICES_DIR)
    }

    /// Where retention moves a service run's directory while it deletes the
    /// run's row; a dot name keeps it out of the run listing.
    #[must_use]
    pub fn retired_services_dir(&self) -> PathBuf {
        self.services_dir().join(".homebased-gc")
    }

    /// Layout for one service.
    #[must_use]
    pub fn service_paths(&self, id: ServiceId) -> ServicePaths {
        let dir = self.services_dir().join(id.to_string());
        ServicePaths {
            output: dir.join("output.log"),
            retired_output: self
                .retired_services_dir()
                .join(id.to_string())
                .join("output.log"),
            runner_lock: dir.join(RUNNER_LOCK_FILE),
            worker_log: dir.join("worker.log"),
            delivery: dir.join("delivery"),
            dir,
        }
    }

    /// Directory holding one subdirectory per direct message delivery attempt
    #[must_use]
    pub fn messages_dir(&self) -> PathBuf {
        self.root.join(MESSAGES_DIR)
    }

    /// Create the directory for one direct message and return its queue evidence paths.
    pub fn prepare_message(&self, id: MessageId) -> Result<MessagePaths, AppError> {
        let paths = MessagePaths::new(self.messages_dir().join(id.to_string()));
        fs::create_dir_all(&paths.dir)?;
        Ok(paths)
    }
}

/// Upper bound on `tail`, so one request cannot pull an unbounded log into
/// memory or into a JSON body.
pub const MAX_TAIL_LINES: usize = 5000;

/// Minimum byte limit for a paged log chunk so every chunk can hold at least
/// one complete 4-byte UTF-8 scalar without splitting characters
pub const MIN_LOG_CHUNK_BYTES: usize = 4;

/// Maximum bytes read per cursor-paged log chunk, keeping daemon and CLI memory
/// O(chunk_size) and ensuring every JSON-escaped chunk fits comfortably within
/// cluster HTTP body limits.
pub const MAX_LOG_CHUNK_BYTES: usize = 128 * 1024;

/// Text of `output.log`, whole or tailed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputTail {
    /// Log text. Tailed text is the kept lines joined with `\n` and carries no
    /// trailing newline.
    pub text: String,
    /// Whether earlier or later lines or bytes were dropped
    pub truncated: bool,
}

/// One bounded byte-range slice of `output.log` for cursor-paged reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputChunk {
    /// Decoded text for this byte range (invalid UTF-8 replaced).
    pub text: String,
    /// Starting byte offset of this chunk.
    pub offset: u64,
    /// Byte offset to pass for the next chunk.
    pub next_offset: u64,
    /// Total file size in bytes observed during this read.
    pub total_bytes: u64,
    /// Whether additional bytes exist at or after `next_offset`.
    pub has_more: bool,
}

/// Check whether a paged log response's cursor, total size, and decoded text length
/// are consistent with the requested `(expected_offset, effective_limit)` window
pub(crate) fn log_chunk_cursor_valid(
    expected_offset: u64,
    effective_limit: usize,
    offset: u64,
    next_offset: u64,
    total_bytes: u64,
    has_more: bool,
    text_len: usize,
) -> bool {
    if offset != expected_offset || next_offset < expected_offset {
        return false;
    }
    let advanced = next_offset - expected_offset;
    if advanced > effective_limit as u64 {
        return false;
    }
    if has_more && advanced == 0 {
        return false;
    }
    if (advanced > 0 || has_more) && total_bytes < next_offset {
        return false;
    }
    // every byte in the read slice becomes either itself or part of a 3-byte U+FFFD
    // replacement for a 1..=3-byte ill-formed UTF-8 sequence
    let text_len = text_len as u64;
    text_len >= advanced && text_len <= advanced.saturating_mul(3)
}

/// Files inside `tasks/<id>/`.
#[derive(Debug, Clone)]
pub struct TaskPaths {
    /// Task directory.
    pub dir: PathBuf,
    /// Caller's prompt bytes, unchanged.
    pub prompt: PathBuf,
    /// Fixed reporting trailer.
    pub trailer: PathBuf,
    /// Concatenation fed to the child (prompt + optional trailer).
    pub feed: PathBuf,
    /// Combined stdout/stderr of the child.
    pub output: PathBuf,
    /// Exclusive flock held by `task-run`.
    pub runner_lock: PathBuf,
    /// Stderr of `task-run` itself, which explains a worker that stops before `exit.json`
    pub worker_log: PathBuf,
    /// Worker evidence of exit.
    pub exit_json: PathBuf,
    /// `codex queue` stdout/stderr.
    pub callback_log: PathBuf,
    /// Process-shared callback delivery lock.
    pub delivery_lock: PathBuf,
    /// Container ID that Docker writes when it creates a container task's container.
    pub container_cid: PathBuf,
}

/// Files inside `services/<id>/`.
#[derive(Debug, Clone)]
pub struct ServicePaths {
    /// Service directory.
    pub dir: PathBuf,
    /// Combined stdout/stderr of the service.
    pub output: PathBuf,
    /// `output` while retention is retiring the run, before its row goes.
    pub retired_output: PathBuf,
    /// Exclusive flock held by `service-run` while the service is supervised.
    pub runner_lock: PathBuf,
    /// Stderr of `service-run` itself.
    pub worker_log: PathBuf,
    /// Callback delivery evidence of its `SERVICE_EXITED` event.
    pub delivery: PathBuf,
}

impl ServicePaths {
    /// Read `output.log` like [`TaskPaths::read_output`], or its retired
    /// copy when retention moved it away but has not deleted the row yet.
    pub fn read_output(&self, tail: Option<usize>) -> Result<Option<OutputTail>, AppError> {
        match read_output_file(&self.output, tail)? {
            Some(output) => Ok(Some(output)),
            None => read_output_file(&self.retired_output, tail),
        }
    }
}

/// Files inside `messages/<id>/`.
#[derive(Debug, Clone)]
pub struct MessagePaths {
    /// Message directory.
    pub dir: PathBuf,
    /// Combined stdout and stderr from the queue child.
    pub queue_log: PathBuf,
    /// Process-shared delivery lock for the queue child.
    pub delivery_lock: PathBuf,
}

impl MessagePaths {
    fn new(dir: PathBuf) -> Self {
        Self {
            queue_log: dir.join(MESSAGE_QUEUE_LOG),
            delivery_lock: dir.join(MESSAGE_DELIVERY_LOCK),
            dir,
        }
    }
}

impl TaskPaths {
    fn new(dir: PathBuf) -> Self {
        Self {
            prompt: dir.join("prompt.txt"),
            trailer: dir.join("prompt.trailer.txt"),
            feed: dir.join("prompt.feed.txt"),
            output: dir.join("output.log"),
            runner_lock: dir.join(RUNNER_LOCK_FILE),
            worker_log: dir.join("worker.log"),
            exit_json: dir.join("exit.json"),
            callback_log: dir.join("callback.log"),
            delivery_lock: dir.join(DELIVERY_LOCK),
            container_cid: dir.join("container.cid"),
            dir,
        }
    }

    /// Write agent prompt evidence. Task workloads skip this helper.
    /// `prompt.txt` is byte-identical to `prompt`.
    pub fn write_prompt(&self, prompt: &str, trailer: Option<&str>) -> Result<(), AppError> {
        fs::write(&self.prompt, prompt.as_bytes())?;
        let feed = match trailer {
            Some(text) => {
                fs::write(&self.trailer, text.as_bytes())?;
                let mut bytes = prompt.as_bytes().to_vec();
                if !bytes.ends_with(b"\n") {
                    bytes.push(b'\n');
                }
                bytes.extend_from_slice(text.as_bytes());
                if !text.ends_with('\n') {
                    bytes.push(b'\n');
                }
                bytes
            }
            None => prompt.as_bytes().to_vec(),
        };
        fs::write(&self.feed, feed)?;
        Ok(())
    }

    /// Read `output.log`, keeping only the last `tail` lines when asked, or a
    /// bounded prefix up to [`MAX_TAIL_BYTES`] when `tail` is `None`. `tail` is
    /// capped at [`MAX_TAIL_LINES`] and reads at most [`MAX_TAIL_BYTES`].
    /// `Ok(None)` means the file does not exist: either the child has written
    /// nothing yet, or the task id has no directory.
    ///
    /// Child output is arbitrary bytes, so invalid UTF-8 is replaced rather
    /// than rejected.
    pub fn read_output(&self, tail: Option<usize>) -> Result<Option<OutputTail>, AppError> {
        read_output_file(&self.output, tail)
    }

    /// Read one bounded byte-range chunk of `output.log` starting at `offset`.
    /// `max_bytes` is capped at [`MAX_LOG_CHUNK_BYTES`]. Returns `Ok(None)`
    /// when the file does not exist.
    pub fn read_output_chunk(
        &self,
        offset: u64,
        max_bytes: usize,
    ) -> Result<Option<OutputChunk>, AppError> {
        read_output_chunk_file(&self.output, offset, max_bytes)
    }
}

/// Read a child's output log, bounded prefix or its last `tail` lines;
/// `Ok(None)` when the file does not exist
fn read_output_file(path: &Path, tail: Option<usize>) -> Result<Option<OutputTail>, AppError> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let Some(tail) = tail else {
        let chunk = read_chunk_unclamped(&mut file, 0, MAX_TAIL_BYTES)?;
        return Ok(Some(OutputTail {
            text: chunk.text,
            truncated: chunk.has_more,
        }));
    };
    Ok(Some(read_tail(&mut file, tail.min(MAX_TAIL_LINES))?))
}

fn read_output_chunk_file(
    path: &Path,
    offset: u64,
    max_bytes: usize,
) -> Result<Option<OutputChunk>, AppError> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let limit = if max_bytes == 0 {
        0
    } else {
        max_bytes.clamp(MIN_LOG_CHUNK_BYTES, MAX_LOG_CHUNK_BYTES)
    };
    Ok(Some(read_chunk_unclamped(&mut file, offset, limit)?))
}

fn read_chunk_unclamped(
    file: &mut File,
    offset: u64,
    limit: usize,
) -> std::io::Result<OutputChunk> {
    let metadata_len = file.metadata()?.len();
    if limit == 0 {
        return Ok(OutputChunk {
            text: String::new(),
            offset,
            next_offset: offset,
            total_bytes: metadata_len,
            has_more: offset < metadata_len,
        });
    }
    if offset >= metadata_len {
        return Ok(OutputChunk {
            text: String::new(),
            offset,
            next_offset: offset,
            total_bytes: metadata_len,
            has_more: false,
        });
    }
    file.seek(SeekFrom::Start(offset))?;
    // probe one byte past `limit` so `has_more` stays accurate even while the log grows
    let probe_limit = limit.saturating_add(1);
    let mut bytes = Vec::with_capacity(probe_limit.min(8192));
    file.take(probe_limit as u64).read_to_end(&mut bytes)?;
    let has_more = bytes.len() > limit;
    if has_more {
        bytes.truncate(limit);
        trim_incomplete_utf8_suffix(&mut bytes);
    }
    let next_offset = offset.saturating_add(bytes.len() as u64);
    let total_bytes = metadata_len.max(next_offset);
    Ok(OutputChunk {
        text: String::from_utf8_lossy(&bytes).into_owned(),
        offset,
        next_offset,
        total_bytes,
        has_more,
    })
}

/// Hold back a trailing partial multi-byte UTF-8 sequence so consecutive chunks
/// do not split a valid character into replacement characters
fn trim_incomplete_utf8_suffix(buf: &mut Vec<u8>) {
    let len = buf.len();
    if len == 0 {
        return;
    }
    let start = len.saturating_sub(3);
    let Some(lead_idx) = (start..len).rev().find(|&idx| (buf[idx] & 0xc0) != 0x80) else {
        return;
    };
    if lead_idx == 0 {
        // never trim the entire buffer so callers always make forward progress
        return;
    }
    if let Err(err) = std::str::from_utf8(&buf[lead_idx..])
        && err.error_len().is_none()
    {
        buf.truncate(lead_idx);
    }
}

/// Maximum bytes read for a tail, including a log with no line breaks
pub const MAX_TAIL_BYTES: usize = 1024 * 1024;

fn read_tail(file: &mut File, tail: usize) -> std::io::Result<OutputTail> {
    let mut position = file.metadata()?.len();
    if tail == 0 {
        return Ok(OutputTail {
            text: String::new(),
            truncated: position > 0,
        });
    }
    let mut chunks = Vec::new();
    let mut bytes_read = 0;
    let mut newlines = 0;
    while position > 0 && bytes_read < MAX_TAIL_BYTES && newlines <= tail {
        let length = position.min(8192).min((MAX_TAIL_BYTES - bytes_read) as u64) as usize;
        position -= length as u64;
        file.seek(SeekFrom::Start(position))?;
        let mut chunk = vec![0; length];
        file.read_exact(&mut chunk)?;
        newlines += chunk.iter().filter(|byte| **byte == b'\n').count();
        bytes_read += length;
        chunks.push(chunk);
    }
    let bytes: Vec<u8> = chunks.into_iter().rev().flatten().collect();
    let text = String::from_utf8_lossy(&bytes);
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.len().saturating_sub(tail);
    Ok(OutputTail {
        text: lines[start..].join("\n"),
        truncated: position > 0 || start > 0,
    })
}

/// Whether `flock_exclusive` waits for a held lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
    /// Wait until the lock is free.
    Blocking,
    /// Fail with `AppError::LockHeld` when another process holds the lock.
    NonBlocking,
}

/// Open (or create) a file and take an exclusive `flock`. The caller keeps the
/// returned `File`; the lock lives as long as any descriptor on the same open
/// file description, so a spawned child keeps it after the parent closes.
pub fn flock_exclusive(path: &Path, mode: LockMode) -> Result<File, AppError> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    let arg = match mode {
        LockMode::Blocking => nix::fcntl::FlockArg::LockExclusive,
        LockMode::NonBlocking => nix::fcntl::FlockArg::LockExclusiveNonblock,
    };
    match flock_raw(&file, arg) {
        Ok(()) => Ok(file),
        Err(nix::errno::Errno::EAGAIN | nix::errno::Errno::EWOULDBLOCK)
            if mode == LockMode::NonBlocking =>
        {
            Err(AppError::LockHeld {
                path: path.to_path_buf(),
            })
        }
        Err(err) => Err(AppError::Internal {
            message: format!("flock {}: {err}", path.display()),
        }),
    }
}

// `nix::fcntl::Flock` releases the lock in `Drop`, which would drop the lock the
// spawned worker inherits when the daemon closes its own descriptor. The
// deprecated free function keeps close-on-drop semantics
#[allow(deprecated)]
fn flock_raw(file: &File, arg: nix::fcntl::FlockArg) -> nix::Result<()> {
    nix::fcntl::flock(file.as_raw_fd(), arg)
}

/// Set a path to mode 0600.
pub fn chmod_600(path: &Path) -> Result<(), AppError> {
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn bugfix_tail_bounds_a_log_with_a_very_long_line() {
        use std::io::{Seek, SeekFrom, Write};
        let dir = tempfile::tempdir().unwrap();
        let home = super::Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        let paths = home.task_paths(crate::domain::TaskId::new());
        std::fs::create_dir_all(&paths.dir).unwrap();
        let mut file = std::fs::File::create(&paths.output).unwrap();
        file.set_len(32 * 1024 * 1024).unwrap();
        file.seek(SeekFrom::End(-4)).unwrap();
        file.write_all(b"end\n").unwrap();
        let output = paths.read_output(Some(1)).unwrap().unwrap();
        assert!(output.text.len() <= 1024 * 1024);
        assert!(output.text.ends_with("end"));
        assert!(output.truncated);
        let empty = paths.read_output(Some(0)).unwrap().unwrap();
        assert!(empty.text.is_empty());
        assert!(empty.truncated);

        // omitting tail is also bounded so huge logs cannot OOM the daemon
        let bounded = paths.read_output(None).unwrap().unwrap();
        assert_eq!(bounded.text.len(), super::MAX_TAIL_BYTES);
        assert!(bounded.truncated);
    }

    #[test]
    fn chunked_log_reads_preserve_utf8_boundaries_and_page_to_eof() {
        let dir = tempfile::tempdir().unwrap();
        let home = super::Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        let paths = home.task_paths(crate::domain::TaskId::new());
        std::fs::create_dir_all(&paths.dir).unwrap();

        // place a 4-byte emoji right across a 10-byte chunk boundary
        let content = "12345678🦀trailing-data\n";
        std::fs::write(&paths.output, content).unwrap();

        let mut reassembled = String::new();
        let mut offset = 0_u64;
        let mut pages = 0;
        loop {
            let chunk = paths.read_output_chunk(offset, 10).unwrap().unwrap();
            assert!(!chunk.text.contains('\u{FFFD}'), "{chunk:?}");
            reassembled.push_str(&chunk.text);
            pages += 1;
            if !chunk.has_more {
                assert_eq!(chunk.next_offset, content.len() as u64);
                break;
            }
            assert!(chunk.next_offset > offset, "{chunk:?}");
            offset = chunk.next_offset;
        }
        assert!(pages >= 3, "expected multiple pages, got {pages}");
        assert_eq!(reassembled, content);
        // reassembling at the minimum 4-byte chunk limit must also preserve 4-byte scalars
        let emoji_stream = "🦀a🦀🦀b\n";
        std::fs::write(&paths.output, emoji_stream).unwrap();
        let mut reassembled_min = String::new();
        let mut offset = 0_u64;
        loop {
            let chunk = paths
                .read_output_chunk(offset, super::MIN_LOG_CHUNK_BYTES)
                .unwrap()
                .unwrap();
            assert!(!chunk.text.contains('\u{FFFD}'), "{chunk:?}");
            reassembled_min.push_str(&chunk.text);
            if !chunk.has_more {
                assert_eq!(chunk.next_offset, emoji_stream.len() as u64);
                break;
            }
            assert!(chunk.next_offset > offset, "{chunk:?}");
            offset = chunk.next_offset;
        }
        assert_eq!(reassembled_min, emoji_stream);
    }

    #[test]
    fn bugfix_tail_preserves_line_semantics() {
        let dir = tempfile::tempdir().unwrap();
        let home = super::Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        let paths = home.task_paths(crate::domain::TaskId::new());
        std::fs::create_dir_all(&paths.dir).unwrap();
        for body in [
            "",
            "one",
            "one\n",
            "one\r\ntwo\r\n",
            "\n\n",
            "one\ntwo\nthree",
        ] {
            std::fs::write(&paths.output, body).unwrap();
            for tail in 0..4 {
                let lines: Vec<_> = body.lines().collect();
                let start = lines.len().saturating_sub(tail);
                let output = paths.read_output(Some(tail)).unwrap().unwrap();
                assert_eq!(output.text, lines[start..].join("\n"), "{body:?}, {tail}");
                assert_eq!(output.truncated, start > 0, "{body:?}, {tail}");
            }
        }
    }

    use super::*;
    use std::ffi::OsString;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn with_env(pairs: &[(&str, Option<&str>)], f: impl FnOnce()) {
        let _guard = ENV_LOCK.lock().unwrap();
        let mut old: Vec<(&str, Option<OsString>)> = Vec::new();
        for (key, value) in pairs {
            old.push((*key, std::env::var_os(key)));
            set_env(key, value.map(OsString::from).as_deref());
        }
        f();
        for (key, value) in old {
            set_env(key, value.as_deref());
        }
    }

    fn set_env(key: &str, value: Option<&std::ffi::OsStr>) {
        // SAFETY: every caller holds ENV_LOCK, so no other test thread reads or
        // writes the process environment while it is mutated here
        unsafe {
            match value {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
    }

    #[test]
    fn cli_home_wins() {
        let home = Home::resolve(Some(PathBuf::from("/tmp/hb"))).unwrap();
        assert_eq!(home.root(), Path::new("/tmp/hb"));
    }

    #[test]
    fn env_homebased_home() {
        with_env(
            &[
                ("HOMEBASED_HOME", Some("/tmp/from-env")),
                ("XDG_STATE_HOME", Some("/tmp/xdg")),
            ],
            || {
                let home = Home::resolve(None).unwrap();
                assert_eq!(home.root(), Path::new("/tmp/from-env"));
            },
        );
    }

    #[test]
    fn xdg_state_home() {
        with_env(
            &[
                ("HOMEBASED_HOME", None),
                ("XDG_STATE_HOME", Some("/tmp/xdg")),
            ],
            || {
                let home = Home::resolve(None).unwrap();
                assert_eq!(home.root(), Path::new("/tmp/xdg/homebased"));
            },
        );
    }

    #[test]
    fn default_under_local_state() {
        with_env(
            &[
                ("HOMEBASED_HOME", None),
                ("XDG_STATE_HOME", None),
                ("HOME", Some("/tmp/user")),
            ],
            || {
                let home = Home::resolve(None).unwrap();
                assert_eq!(home.root(), Path::new("/tmp/user/.local/state/homebased"));
            },
        );
    }

    #[test]
    fn task_layout_names() {
        let home = Home::resolve(Some(PathBuf::from("/tmp/hb"))).unwrap();
        let id: TaskId = "01234567-89ab-7cde-8f01-23456789abcd".parse().unwrap();
        let paths = home.task_paths(id);
        assert!(paths.prompt.ends_with("prompt.txt"));
        assert!(paths.trailer.ends_with("prompt.trailer.txt"));
        assert!(paths.output.ends_with("output.log"));
        assert!(paths.runner_lock.ends_with("runner.lock"));
        assert!(paths.exit_json.ends_with("exit.json"));
        assert!(paths.callback_log.ends_with("callback.log"));
        assert!(paths.delivery_lock.ends_with("delivery.lock"));
    }

    #[test]
    fn flock_nonblock_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let held = flock_exclusive(&path, LockMode::Blocking).unwrap();
        let err = flock_exclusive(&path, LockMode::NonBlocking).unwrap_err();
        assert!(matches!(err, AppError::LockHeld { path: p } if p == path));
        drop(held);
        let _second = flock_exclusive(&path, LockMode::NonBlocking).unwrap();
    }
}
