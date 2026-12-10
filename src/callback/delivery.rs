//! Origin inbox delivery: find the saved origin, then send through T3, the
//! Claude session socket, or `codex queue`
//!
//! Every send takes a [`SendGate`]. A gate with a check rechecks a numbered
//! notice under the delivery lock just before the write; a gate without one
//! sends unconditionally

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tracing::warn;

use super::claude_inbox::{ClaudeInbox, ClaudeSession};
use super::send_check::{SendFailure, SendGate};
use super::session_files::Missing;
use super::stale_context::{CodexRollouts, ContextUse, Resumption};
use crate::cleanup::subprocess::{
    SubprocessError, SubprocessOptions, run_on_runtime, wait_bounded,
};
use crate::daemon::compaction_log::{self, Trigger};
use crate::domain::{ActiveTurn, TaskEnv, ThreadId};
use crate::error::AppError;
use crate::submission::CallbackContext;
use crate::t3::{
    NextSession, ProviderThread, T3Env, TurnStart, WakeOutcome, compact_thread, compaction_running,
    has_recorded_session, next_session, owner, wake_thread_checked,
};

/// Per-attempt bound for one `codex queue` child, including cleanup.
pub const QUEUE_ATTEMPT_TIMEOUT_SECS: u64 = 20;
/// [`QUEUE_ATTEMPT_TIMEOUT_SECS`] as a [`Duration`].
pub const QUEUE_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(QUEUE_ATTEMPT_TIMEOUT_SECS);

/// Longest an inbox event waits for a T3 compaction before it is sent anyway
///
/// T3 gives a compaction 10 minutes. A compaction lost to a T3 restart never
/// writes its boundary, so the event must not wait for it forever
const COMPACTION_HOLD_LIMIT: TimeDelta = TimeDelta::minutes(12);

/// Extra time to reap a child after its process group receives SIGKILL.
const QUEUE_REAP_TIMEOUT_SECS: u64 = 2;

/// Maximum drain wait for stdout and stderr after direct-child exit
const QUEUE_PIPE_DRAIN_TIMEOUT_SECS: u64 = 2;

/// Maximum bytes retained per stream from one `codex queue` attempt
const QUEUE_OUTPUT_LIMIT: usize = 1024 * 1024;

/// Check immutable origin context before reserving a command attempt
pub(crate) fn check_saved_callback(context: &CallbackContext) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    if !context.cwd.is_absolute() || !context.cwd.is_dir() {
        return Err(format!(
            "saved callback directory is unavailable: {}",
            context.cwd.display()
        ));
    }
    let binary = context.codex.path().ok_or_else(|| {
        context
            .codex
            .unavailable_reason()
            .unwrap_or("saved Codex executable is unavailable")
            .to_owned()
    })?;
    if !binary.is_absolute() {
        return Err("saved Codex executable path is not absolute".into());
    }
    let metadata = std::fs::metadata(binary)
        .map_err(|error| format!("saved Codex executable is unavailable: {error}"))?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        return Err(format!(
            "saved Codex executable is not executable: {}",
            binary.display()
        ));
    }
    Ok(())
}

/// Saved origin for one task thread
pub(crate) enum OriginSession {
    /// A live Claude session can take the event now
    Reachable(ReachableOrigin),
    /// A live Claude session that a T3 thread owns
    ///
    /// T3 keeps the Claude process between turns, but shows a turn that a
    /// socket message starts as "Background task completed.", so T3 takes the
    /// event and the socket is the fallback
    T3Claude(ReachableOrigin),
    /// A Claude session with a transcript but no live process
    Stopped,
    /// An Antigravity conversation owned by a T3 thread, delivered only through T3
    T3Antigravity,
    /// A Cursor session owned by a T3 thread, delivered only through T3
    T3Cursor,
    /// A Codex thread that may belong to T3 will be tried there first
    T3Codex,
    /// A Codex thread without a T3 owner uses `codex queue`
    Codex,
}

/// Saved origin that accepts an event without a wake
pub(crate) struct ReachableOrigin(ClaudeInbox);

impl ReachableOrigin {
    /// Make one bounded send through the Claude session socket
    pub(crate) fn send(
        self,
        thread: ThreadId,
        line: &str,
        log_path: &Path,
        gate: SendGate<'_>,
    ) -> Result<(), SendFailure> {
        self.0.send(thread, line, log_path, gate)
    }
}

/// Find which saved origin owns `thread` for a direct message
///
/// A known Claude session with no live process is [`OriginSession::Stopped`]
pub(super) fn find_saved_origin(
    context: &CallbackContext,
    thread: ThreadId,
) -> Result<OriginSession, String> {
    match ClaudeInbox::find(Path::new(&context.env.home), thread)? {
        ClaudeSession::Live(inbox) => {
            let origin = ReachableOrigin(inbox);
            match owner(&t3_env(context), ProviderThread::Claude(thread)) {
                Ok(true) => Ok(OriginSession::T3Claude(origin)),
                Ok(false) => Ok(OriginSession::Reachable(origin)),
                Err(error) => {
                    warn!(%thread, "T3 ownership unknown, using the Claude session socket: {error}");
                    Ok(OriginSession::Reachable(origin))
                }
            }
        }
        ClaudeSession::Stopped => Ok(OriginSession::Stopped),
        ClaudeSession::Unknown => Ok(OriginSession::Codex),
    }
}

fn t3_env(context: &CallbackContext) -> T3Env {
    T3Env::new(
        PathBuf::from(&context.env.home),
        context.env.path.clone().into(),
    )
}

/// Find which saved origin owns `thread` for an inbox callback
pub(crate) fn find_saved_inbox_origin(
    context: &CallbackContext,
    thread: ThreadId,
) -> Result<OriginSession, String> {
    match find_saved_origin(context, thread)? {
        OriginSession::Codex => {
            let env = t3_env(context);
            // check T3's on-disk provider rows first (including deleted threads)
            // so Antigravity and Cursor sessions never fall back to `codex queue`.
            // when T3 state is unreadable, still deliver to a Codex thread whose
            // rollout is on disk while refusing to guess `codex queue` otherwise
            for (provider_thread, session) in [
                (
                    ProviderThread::Antigravity(thread),
                    OriginSession::T3Antigravity,
                ),
                (ProviderThread::Cursor(thread), OriginSession::T3Cursor),
            ] {
                match has_recorded_session(&env, provider_thread) {
                    Ok(true) => return Ok(session),
                    Ok(false) => {}
                    Err(error) => {
                        if has_codex_rollout(Path::new(&context.env.home), thread) {
                            return Ok(OriginSession::T3Codex);
                        }
                        return Err(error);
                    }
                }
            }
            match owner(&env, ProviderThread::Codex(thread)) {
                Ok(false) => Ok(OriginSession::Codex),
                // try T3 when its state database could not confirm ownership
                Ok(true) | Err(_) => Ok(OriginSession::T3Codex),
            }
        }
        origin => Ok(origin),
    }
}

fn has_codex_rollout(home: &Path, thread: ThreadId) -> bool {
    let sessions = match std::env::var_os("CODEX_HOME") {
        Some(path) if !path.is_empty() => PathBuf::from(path).join("sessions"),
        _ => home.join(".codex/sessions"),
    };
    CodexRollouts::in_sessions(&sessions).contains(thread)
}

/// Durable record that T3 may already have taken one event
///
/// T3 drops a repeated command, so once a send's reply is lost every later
/// attempt goes through T3 alone. A socket or `codex queue` fallback could
/// deliver a second copy. The record survives a daemon restart
pub(crate) struct PendingT3Send<I = IntentFs>(PathBuf, I);

/// File operations for saving a T3 intent before a request
pub(crate) trait IntentIo {
    /// Create the staging file
    fn create(&self, path: &Path) -> io::Result<fs::File> {
        fs::File::create(path)
    }

    /// Write the complete provider record
    fn write(&self, file: &mut fs::File, bytes: &[u8]) -> io::Result<()> {
        file.write_all(bytes)
    }

    /// Make the record data durable
    fn sync_file(&self, file: &fs::File) -> io::Result<()> {
        file.sync_all()
    }

    /// Make the final record name durable
    fn sync_directory(&self, path: &Path) -> io::Result<()> {
        fs::File::open(path)?.sync_all()
    }
}

/// Filesystem operations used by production delivery
pub(crate) struct IntentFs;

impl IntentIo for IntentFs {}

impl PendingT3Send {
    /// Use the filesystem to keep the intent at `path`
    pub(crate) fn new(path: PathBuf) -> Self {
        Self(path, IntentFs)
    }
}

impl<I: IntentIo> PendingT3Send<I> {
    fn temporary_path(&self) -> PathBuf {
        let mut path = self.0.as_os_str().to_os_string();
        path.push(".tmp");
        PathBuf::from(path)
    }

    fn parent(&self) -> &Path {
        self.0
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
    }

    fn get(&self, thread: ThreadId) -> Result<Option<ProviderThread>, SendFailure> {
        // staging files cannot represent a send; discard remnants of an interrupted save
        let _ = fs::remove_file(self.temporary_path());
        let content = match fs::read_to_string(&self.0) {
            Ok(content) => content,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("read pending T3 send: {error}").into()),
        };
        ProviderThread::from_provider(content.trim(), thread)
            .map(Some)
            .ok_or_else(|| {
                "invalid pending T3 send record; fallback is blocked"
                    .to_string()
                    .into()
            })
    }

    fn record(&self, provider_thread: ProviderThread) -> Result<(), SendFailure> {
        let provider = provider_thread.provider();
        let temporary = self.temporary_path();
        let save = || -> io::Result<()> {
            let mut file = self.1.create(&temporary)?;
            self.1.write(&mut file, provider.as_bytes())?;
            self.1.sync_file(&file)?;
            fs::rename(&temporary, &self.0)?;
            self.1.sync_directory(self.parent())
        };

        let result = save();
        let _ = fs::remove_file(&temporary);
        result
            .map_err(|error| format!("record pending T3 send {}: {error}", self.0.display()).into())
    }

    fn sync(&self) -> Result<(), SendFailure> {
        let sync = || -> io::Result<()> {
            self.1.sync_file(&fs::File::open(&self.0)?)?;
            self.1.sync_directory(self.parent())
        };
        sync().map_err(|error| format!("sync pending T3 send {}: {error}", self.0.display()).into())
    }

    fn clear(&self) {
        let _ = fs::remove_file(&self.0);
        let _ = fs::remove_file(self.hold_path());
    }

    /// Marker holding when this event began waiting for a T3 compaction
    fn hold_path(&self) -> PathBuf {
        let mut path = self.0.as_os_str().to_os_string();
        path.push(".hold");
        PathBuf::from(path)
    }

    fn hold_since(&self) -> Option<DateTime<Utc>> {
        let since = fs::read_to_string(self.hold_path()).ok()?;
        DateTime::parse_from_rfc3339(since.trim())
            .ok()
            .map(|since| since.with_timezone(&Utc))
    }

    // a lost marker only restarts the wait limit, so it needs no fsync
    fn start_hold(&self, now: DateTime<Utc>) {
        let _ = fs::write(self.hold_path(), now.to_rfc3339());
    }

    fn end_hold(&self) {
        let _ = fs::remove_file(self.hold_path());
    }
}

/// Result of a retry that may go only through T3
pub(crate) enum PendingRetry {
    /// T3 took the event, or already had it
    Delivered,
    /// T3 again may or may not have taken it
    Uncertain(String),
    /// T3 cannot take it now and nothing was sent
    Blocked(String),
}

/// Retry through T3 alone when an earlier send may have reached it
///
/// `None` when no earlier T3 send is pending, so any route may deliver
pub(crate) fn retry_pending_t3(
    context: &CallbackContext,
    thread: ThreadId,
    line: &str,
    log_path: &Path,
    pending: &PendingT3Send<impl IntentIo>,
    gate: SendGate<'_>,
) -> Result<Option<PendingRetry>, SendFailure> {
    let Some(provider_thread) = pending.get(thread)? else {
        return Ok(None);
    };
    let retry = match wake_provider_thread(context, provider_thread, line, log_path, pending, gate)?
    {
        WakeOutcome::Woken { .. } => PendingRetry::Delivered,
        WakeOutcome::Uncertain(detail) => PendingRetry::Uncertain(detail),
        WakeOutcome::NotT3Thread => {
            PendingRetry::Blocked("T3 may already have this event; no T3 thread owns it now".into())
        }
        WakeOutcome::Unavailable(detail)
        | WakeOutcome::Refused(detail)
        | WakeOutcome::ApiChanged(detail) => PendingRetry::Blocked(format!(
            "T3 may already have this event, so it waits for T3: {detail}"
        )),
    };
    Ok(Some(retry))
}

/// Make exactly one bounded direct-message delivery attempt
///
/// A live Claude session takes the line through its socket inbox, or through
/// T3 when a T3 thread owns it. A stopped Claude session gets a new turn from
/// the T3 thread that owns it. A Codex thread takes it as a turn in the T3
/// thread that owns it, else through `codex queue`, so only that path needs the
/// Codex executable. After a T3 send whose reply was lost, only T3 is tried
pub(crate) fn send_saved_queue_attempt(
    context: &CallbackContext,
    thread: ThreadId,
    line: &str,
    log_path: &Path,
    delivery_lock: &Path,
    pending: &PendingT3Send,
    active_turn: ActiveTurn,
) -> Result<(), String> {
    // a direct message's sender waits for the answer, so only the 175K limit
    // may hold it behind a compaction, whether or not the recipient sleeps
    let gate = SendGate {
        path: delivery_lock,
        check: None,
        hold: false,
        resumption: Resumption::Likely,
        active_turn,
    };
    send_direct_message(context, thread, line, log_path, pending, gate)
        .map_err(|error| error.to_string())
}

fn send_direct_message(
    context: &CallbackContext,
    thread: ThreadId,
    line: &str,
    log_path: &Path,
    pending: &PendingT3Send,
    gate: SendGate<'_>,
) -> Result<(), SendFailure> {
    match retry_pending_t3(context, thread, line, log_path, pending, gate)? {
        Some(PendingRetry::Delivered) => return Ok(()),
        Some(PendingRetry::Uncertain(detail) | PendingRetry::Blocked(detail)) => {
            return Err(format!(
                "T3 may already have this message; retry with the same message id: {detail}"
            )
            .into());
        }
        None => {}
    }

    match find_saved_inbox_origin(context, thread)? {
        OriginSession::Reachable(origin) => origin.send(thread, line, log_path, gate),
        OriginSession::T3Claude(origin) => {
            send_t3_claude(context, thread, origin, line, log_path, gate, pending)
        }
        OriginSession::Stopped => {
            wake_stopped_session(context, thread, line, log_path, pending, gate)
        }
        OriginSession::T3Antigravity => {
            wake_antigravity_thread(context, thread, line, log_path, pending, gate)
        }
        OriginSession::T3Cursor => {
            wake_cursor_thread(context, thread, line, log_path, pending, gate)
        }
        // T3 runs a `codex queue` message without showing it in the thread,
        // so a thread that T3 owns takes the message as a T3 turn
        OriginSession::T3Codex => {
            match wake_codex_thread(context, thread, line, log_path, pending, gate)? {
                Ok(()) => Ok(()),
                Err(CodexWakeError::Uncertain(detail)) => Err(format!(
                    "T3 may have taken the message for Codex thread {thread}; retry with the same message id: {detail}"
                )
                .into()),
                Err(CodexWakeError::NotStarted(_)) => {
                    check_saved_callback(context)?;
                    send_codex_queue_attempt(context, thread, line, log_path, gate)
                }
            }
        }
        OriginSession::Codex => {
            check_saved_callback(context)?;
            send_codex_queue_attempt(context, thread, line, log_path, gate)
        }
    }
}

/// Make one bounded `codex queue` attempt with the saved origin context
pub(crate) fn send_codex_queue_attempt(
    context: &CallbackContext,
    thread: ThreadId,
    line: &str,
    log_path: &Path,
    gate: SendGate<'_>,
) -> Result<(), SendFailure> {
    let binary = context.codex.path().ok_or_else(|| {
        context
            .codex
            .unavailable_reason()
            .unwrap_or("saved Codex executable is unavailable")
            .to_owned()
    })?;
    queue_command_once(
        binary,
        thread,
        &context.env,
        &context.cwd,
        line,
        log_path,
        gate,
    )
}

/// Start a turn in the T3 thread that owns a stopped Claude session
///
/// An error explains why T3 could not take the event
pub(crate) fn wake_stopped_session(
    context: &CallbackContext,
    thread: ThreadId,
    line: &str,
    log_path: &Path,
    pending: &PendingT3Send,
    gate: SendGate<'_>,
) -> Result<(), SendFailure> {
    let provider_thread = ProviderThread::Claude(thread);
    let message =
        match wake_provider_thread(context, provider_thread, line, log_path, pending, gate)? {
            WakeOutcome::Woken { .. } => return Ok(()),
            WakeOutcome::NotT3Thread => {
                format!("Claude session {thread} is not running; no T3 thread owns it")
            }
            WakeOutcome::Unavailable(detail) => {
                format!("T3 unavailable for Claude session {thread}: {detail}")
            }
            WakeOutcome::Refused(detail) => format!("T3 refused Claude session {thread}: {detail}"),
            WakeOutcome::Uncertain(detail) => {
                format!("T3 may have started a turn for Claude session {thread}: {detail}")
            }
            WakeOutcome::ApiChanged(detail) => {
                format!("T3 API changed for Claude session {thread}: {detail}")
            }
        };
    Err(SendFailure::Failed(message))
}

/// Start a turn in the T3 thread that owns an Antigravity conversation
///
/// An error explains why T3 could not take the event; there is no fallback
/// outside T3
pub(crate) fn wake_antigravity_thread(
    context: &CallbackContext,
    thread: ThreadId,
    line: &str,
    log_path: &Path,
    pending: &PendingT3Send,
    gate: SendGate<'_>,
) -> Result<(), SendFailure> {
    wake_t3_only_thread(
        context,
        ProviderThread::Antigravity(thread),
        "Antigravity session",
        line,
        log_path,
        pending,
        gate,
    )
}

/// Start a turn in the T3 thread that owns a Cursor session
///
/// An error explains why T3 could not take the event; there is no fallback
/// outside T3
pub(crate) fn wake_cursor_thread(
    context: &CallbackContext,
    thread: ThreadId,
    line: &str,
    log_path: &Path,
    pending: &PendingT3Send,
    gate: SendGate<'_>,
) -> Result<(), SendFailure> {
    wake_t3_only_thread(
        context,
        ProviderThread::Cursor(thread),
        "Cursor session",
        line,
        log_path,
        pending,
        gate,
    )
}

fn wake_t3_only_thread(
    context: &CallbackContext,
    provider_thread: ProviderThread,
    label: &str,
    line: &str,
    log_path: &Path,
    pending: &PendingT3Send,
    gate: SendGate<'_>,
) -> Result<(), SendFailure> {
    let thread = provider_thread.id();
    let message =
        match wake_provider_thread(context, provider_thread, line, log_path, pending, gate)? {
            WakeOutcome::Woken { .. } => return Ok(()),
            WakeOutcome::NotT3Thread => format!("{label} {thread} has no owning T3 thread"),
            WakeOutcome::Unavailable(detail) => {
                format!("T3 unavailable for {label} {thread}: {detail}")
            }
            WakeOutcome::Refused(detail) => format!("T3 refused {label} {thread}: {detail}"),
            WakeOutcome::Uncertain(detail) => {
                format!("T3 may have started a turn for {label} {thread}: {detail}")
            }
            WakeOutcome::ApiChanged(detail) => {
                format!("T3 API changed for {label} {thread}: {detail}")
            }
        };
    Err(SendFailure::Failed(message))
}

/// Send to a live Claude session through the T3 thread that owns it
///
/// Falls back to the session socket whenever T3 did not take the event, so the
/// agent always gets it even if T3 shows it poorly. A send whose reply was lost
/// returns an error instead, and later attempts go only through T3
pub(crate) fn send_t3_claude(
    context: &CallbackContext,
    thread: ThreadId,
    origin: ReachableOrigin,
    line: &str,
    log_path: &Path,
    gate: SendGate<'_>,
    pending: &PendingT3Send,
) -> Result<(), SendFailure> {
    let provider_thread = ProviderThread::Claude(thread);
    let reason = match wake_provider_thread(
        context,
        provider_thread,
        line,
        log_path,
        pending,
        gate,
    )? {
        WakeOutcome::Woken { .. } => return Ok(()),
        WakeOutcome::Uncertain(detail) => {
            return Err(format!(
                "T3 may have taken the event for Claude session {thread}; retrying through T3: {detail}"
            )
            .into());
        }
        WakeOutcome::NotT3Thread => "no T3 thread owns the session".to_string(),
        WakeOutcome::Unavailable(detail)
        | WakeOutcome::Refused(detail)
        | WakeOutcome::ApiChanged(detail) => detail,
    };

    if let Ok(mut log) = OpenOptions::new().create(true).append(true).open(log_path) {
        let _ = writeln!(log, "t3 send failed, using the session socket: {reason}");
    }
    origin.send(thread, line, log_path, gate)
}

/// Why a T3 Codex wake did not deliver
pub(crate) enum CodexWakeError {
    /// T3 may have started the turn, so only a retry through T3 is safe
    Uncertain(String),
    /// T3 did not start the turn, so `codex queue` may deliver instead
    NotStarted(String),
}

/// Start a T3 turn for a mapped Codex thread
///
/// The outer error stops the attempt; the inner one says whether `codex queue`
/// may deliver instead
pub(crate) fn wake_codex_thread(
    context: &CallbackContext,
    thread: ThreadId,
    line: &str,
    log_path: &Path,
    pending: &PendingT3Send,
    gate: SendGate<'_>,
) -> Result<Result<(), CodexWakeError>, SendFailure> {
    let provider_thread = ProviderThread::Codex(thread);
    let woken = match wake_provider_thread(context, provider_thread, line, log_path, pending, gate)?
    {
        WakeOutcome::Woken { .. } => Ok(()),
        WakeOutcome::NotT3Thread => Err(CodexWakeError::NotStarted(
            "no T3 thread owns this Codex thread".into(),
        )),
        WakeOutcome::Uncertain(detail) => Err(CodexWakeError::Uncertain(detail)),
        WakeOutcome::Unavailable(detail)
        | WakeOutcome::Refused(detail)
        | WakeOutcome::ApiChanged(detail) => Err(CodexWakeError::NotStarted(detail)),
    };
    Ok(woken)
}

/// Ask T3 to start the turn, keeping `pending` in step with the outcome
fn wake_provider_thread(
    context: &CallbackContext,
    provider_thread: ProviderThread,
    line: &str,
    log_path: &Path,
    pending: &PendingT3Send<impl IntentIo>,
    gate: SendGate<'_>,
) -> Result<WakeOutcome, SendFailure> {
    let _lock = gate.lock()?;
    let was_pending = pending.get(provider_thread.id())?.is_some();
    // persist before the request: a lost reply must never enable another route
    if was_pending {
        // a prior save may have reached rename but failed its durability step
        pending.sync()?;
    } else {
        pending.record(provider_thread)?;
    }

    // a held line keeps its pending record, so later attempts go only through T3
    let start = turn_start(context, provider_thread, log_path, pending, gate)?;
    // a queued line waits for any active run, not only a compaction
    let start = match gate.active_turn {
        ActiveTurn::Queue => TurnStart::AfterActive,
        ActiveTurn::Steer => start,
    };
    let outcome =
        match wake_thread_checked(&t3_env(context), provider_thread, line, gate.check, start) {
            Ok(outcome) => outcome,
            // with no notice to recheck, a failed dispatch only leaves T3 unavailable
            Err(failure) if gate.check.is_none() => WakeOutcome::Unavailable(failure.to_string()),
            Err(failure) => {
                if !was_pending {
                    pending.clear();
                }
                return Err(failure);
            }
        };
    if !was_pending
        && !matches!(
            outcome,
            WakeOutcome::Woken { .. } | WakeOutcome::Uncertain(_)
        )
    {
        pending.clear();
    }
    record_wake(&outcome, log_path, pending);
    Ok(outcome)
}

/// How the T3 thread takes the line, from the Claude session's transcript or
/// the Codex thread's rollout
///
/// A large context whose cache lapsed is compacted first. A Claude turn would
/// write the whole context to the one-hour cache, while Claude Code's
/// compaction request writes it at the cheaper five-minute rate. A Codex turn
/// pays the same cold read as its compaction. Either way every later request
/// reads the summary instead of the whole context.
///
/// With [`SendGate::hold`], the line then waits in the inbox, which survives a
/// T3 restart, and [`SendFailure::Held`] asks for a later attempt. Each attempt
/// repeats the compaction under the idle period's key, which T3 drops, until
/// the record shows it finished or [`COMPACTION_HOLD_LIMIT`] passed.
/// Otherwise the line goes now and T3 holds it in memory behind the compaction
fn turn_start(
    context: &CallbackContext,
    provider_thread: ProviderThread,
    log_path: &Path,
    pending: &PendingT3Send<impl IntentIo>,
    gate: SendGate<'_>,
) -> Result<TurnStart, SendFailure> {
    let env = t3_env(context);
    // T3 may run the next turn in a newer session than the route names, as it
    // does for an imported thread
    let provider_thread = match next_session(&env, provider_thread) {
        NextSession::Unowned => provider_thread,
        NextSession::Resumes(next) => next,
        NextSession::Other => return Ok(TurnStart::Auto),
    };
    // T3's run records show a compaction while it runs, whoever started it,
    // and the transcript's idle time covers one T3 has not recorded yet
    let running = || compaction_running(&env, provider_thread);
    if !provider_thread.auto_compacts() {
        return Ok(if running() {
            TurnStart::AfterActive
        } else {
            TurnStart::Auto
        });
    }
    let Some(usage) = ContextUse::read(
        Path::new(&context.env.home),
        provider_thread,
        Missing::Recent,
    ) else {
        return Ok(if running() {
            TurnStart::AfterActive
        } else {
            TurnStart::Auto
        });
    };
    let now = Utc::now();
    let resumption = gate.resumption;
    let start = || {
        if running() {
            TurnStart::AfterActive
        } else {
            usage.turn_start(now, resumption)
        }
    };
    if !usage.cold_compaction_due(now, resumption) {
        pending.end_hold();
        return Ok(start());
    }
    // a line that may no longer be sent must not start a compaction either
    if gate.check().is_err() {
        return Ok(start());
    }
    let held_since = pending.hold_since();
    if held_since.is_some_and(|since| now - since >= COMPACTION_HOLD_LIMIT) {
        callback_log(
            log_path,
            "t3 compaction did not finish in time; sending the event behind it",
        );
        return Ok(start());
    }

    let outcome = compact_thread(&env, provider_thread, &usage.compaction_key());
    if held_since.is_none() {
        compaction_log::record_default(Trigger::Callback, provider_thread, &usage, &outcome, now);
        callback_log(
            log_path,
            &format!(
                "t3 compact first: {} context tokens past the prompt cache: {outcome:?}",
                usage.tokens()
            ),
        );
    }
    let compacting = match outcome {
        WakeOutcome::Woken { .. } => true,
        // once T3 took the compaction, a failed repeat must not send the line
        // into it; T3 may refuse the repeat because the compaction still runs
        WakeOutcome::Unavailable(_) | WakeOutcome::Uncertain(_) | WakeOutcome::Refused(_) => {
            held_since.is_some()
        }
        WakeOutcome::NotT3Thread | WakeOutcome::ApiChanged(_) => false,
    };
    if !(compacting && gate.hold) {
        return Ok(start());
    }
    if held_since.is_none() {
        pending.start_hold(now);
    }
    let session = match provider_thread {
        ProviderThread::Claude(thread) => format!("Claude session {thread}"),
        ProviderThread::Codex(thread) => format!("Codex thread {thread}"),
        ProviderThread::Antigravity(thread) => format!("Antigravity session {thread}"),
        ProviderThread::Cursor(thread) => format!("Cursor session {thread}"),
    };
    Err(SendFailure::Held(format!(
        "waiting for T3 to compact {session} ({} context tokens)",
        usage.tokens()
    )))
}

/// Append one line to the callback log, which is evidence only
fn callback_log(path: &Path, line: &str) {
    if let Ok(mut log) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(log, "{line}");
    }
}

fn record_wake(outcome: &WakeOutcome, log_path: &Path, pending: &PendingT3Send<impl IntentIo>) {
    if let WakeOutcome::Woken { t3_thread } = outcome {
        pending.clear();
        if let Ok(mut log) = OpenOptions::new().create(true).append(true).open(log_path) {
            let _ = writeln!(log, "t3 wake thread={t3_thread}");
        }
    }
}

fn queue_command_once(
    binary: &Path,
    thread: ThreadId,
    env: &TaskEnv,
    cwd: &Path,
    line: &str,
    log_path: &Path,
    gate: SendGate<'_>,
) -> Result<(), SendFailure> {
    let mut cmd = Command::new(binary);
    cmd.args(["queue", "--thread", &thread.to_string(), "--message", line])
        .env("PATH", &env.path)
        .env("HOME", &env.home)
        .current_dir(cwd);
    match run_command_deadline(&mut cmd, QUEUE_ATTEMPT_TIMEOUT, gate) {
        Ok(Some(out)) => {
            let _ = std::fs::write(log_path, transcript(&out));
            if out.status.success() {
                Ok(())
            } else {
                Err(SendFailure::Failed(format!(
                    "codex queue exit={} stderr={}",
                    out.status.code().unwrap_or(-1),
                    String::from_utf8_lossy(&out.stderr)
                )))
            }
        }
        Ok(None) => Err(SendFailure::Suppressed),
        Err(error) => Err(SendFailure::Failed(error)),
    }
}

/// Drive one child to completion or deadline. Drains stdout/stderr
/// asynchronously on Tokio's reactor so a chatty child cannot deadlock a filled
/// pipe, and kills the process group when the deadline elapses
pub(super) fn run_command_deadline(
    cmd: &mut Command,
    timeout: Duration,
    gate: SendGate<'_>,
) -> Result<Option<std::process::Output>, String> {
    let held = gate.lock().map_err(|error| error.to_string())?;
    let lock = match held {
        Some(lock) => lock,
        None => OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(gate.path)
            .map_err(|err| format!("open delivery lock {}: {err}", gate.path.display()))?,
    };
    let lock_fd = lock.as_raw_fd();
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    unsafe {
        cmd.pre_exec(move || lock_delivery_in_child(lock_fd));
    }
    match gate.check() {
        Ok(()) => {}
        Err(SendFailure::Suppressed) => return Ok(None),
        Err(SendFailure::Failed(message) | SendFailure::Held(message)) => return Err(message),
    }
    clear_close_on_exec(lock_fd).map_err(|err| format!("prepare delivery lock: {err}"))?;
    let owned = std::mem::replace(cmd, Command::new(""));
    let options = SubprocessOptions {
        timeout,
        output_limit: QUEUE_OUTPUT_LIMIT,
        drain_timeout: Duration::from_secs(QUEUE_PIPE_DRAIN_TIMEOUT_SECS),
        reap_timeout: Duration::from_secs(QUEUE_REAP_TIMEOUT_SECS),
    };
    let output = run_on_runtime(async move {
        let mut command = tokio::process::Command::from(owned);
        command.kill_on_drop(true);
        let child = command.spawn().map_err(SubprocessError::Spawn)?;
        // the queue process and any descendants now own the locked open-file
        // description; the daemon must not keep its inherited copy alive
        drop(lock);
        wait_bounded(child, options).await
    })
    .map_err(|error| match error {
        SubprocessError::Spawn(err)
        | SubprocessError::Wait(err)
        | SubprocessError::Runtime(err) => err.to_string(),
        SubprocessError::TimedOut {
            timeout,
            exit: Some(status),
        } => {
            let timeout_secs = timeout.as_secs();
            let exit = status
                .code()
                .unwrap_or_else(|| status.signal().unwrap_or(-1));
            format!("codex queue timed out after {timeout_secs}s (exit={exit})")
        }
        SubprocessError::TimedOut {
            timeout,
            exit: None,
        } => {
            let timeout_secs = timeout.as_secs();
            format!("codex queue timed out after {timeout_secs}s and child did not reap")
        }
    })?;
    Ok(Some(std::process::Output {
        status: output.status,
        stdout: output.stdout,
        stderr: output.stderr,
    }))
}

fn clear_close_on_exec(fd: i32) -> io::Result<()> {
    let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
    let flags =
        nix::fcntl::fcntl(borrowed, nix::fcntl::FcntlArg::F_GETFD).map_err(io::Error::from)?;
    let mut flags = nix::fcntl::FdFlag::from_bits_truncate(flags);
    flags.remove(nix::fcntl::FdFlag::FD_CLOEXEC);
    nix::fcntl::fcntl(borrowed, nix::fcntl::FcntlArg::F_SETFD(flags)).map_err(io::Error::from)?;
    Ok(())
}

/// Take the flock in the queue child, not the daemon. Descendants inherit the
/// same open-file description, so no part of an old delivery can overlap a
/// replacement sender. The alarm starts before the blocking lock call and
/// bounds both lock contention and the queue process itself.
fn lock_delivery_in_child(fd: i32) -> io::Result<()> {
    unsafe {
        nix::libc::alarm(QUEUE_ATTEMPT_TIMEOUT_SECS as u32);
    }
    if unsafe { nix::libc::flock(fd, nix::libc::LOCK_EX) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn transcript(out: &std::process::Output) -> Vec<u8> {
    let mut body = out.stdout.clone();
    body.extend_from_slice(&out.stderr);
    body
}

/// Append the event line and last stderr to the fallback log.
pub(crate) fn append_fallback(path: &Path, line: &str, stderr: &str) -> Result<(), AppError> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    writeln!(file, "{line}")?;
    writeln!(file, "{stderr}")?;
    Ok(())
}

#[cfg(test)]
mod tests;
