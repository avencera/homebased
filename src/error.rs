//! CLI and HTTP error codes

use crate::message::MessageId;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;

use serde_json::{Value, json};
use uuid::Uuid;

use crate::callback::destination::{ThreadDestination, ThreadSuggestion};
use crate::child_thread::{LinkId, OpenWork, ReportConflict, ReportStageKind};
use crate::dependency::{Dependency, DependencyId, DependencyOutcome};
use crate::domain::{AgentKind, ProcessStatus, TaskId, ThreadId};
use crate::fleet::protocol::ProtocolRange;
use crate::machine::{MachineId, MachineName};
use crate::queue::{JobId, QueueError};
use crate::service::ServiceId;
use crate::spec::CwdProblem;
use crate::submission::RequestId;
use crate::thread_ref::ThreadHost;
use crate::thread_watch::WatchId;
use crate::waiting::WaitingRejection;

/// Hint for a `cwd` that names a path inside the container instead of a host path
fn cwd_suggestion(path: &std::path::Path, suggested: Option<&std::path::Path>) -> String {
    suggested.map_or_else(String::new, |source| {
        format!(
            "; cwd is a host path, and {} is inside a container mount target, so use the \
             mount source path {}",
            path.display(),
            source.display()
        )
    })
}

/// Application error with a stable machine-readable code
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    /// Daemon socket is missing or not accepting connections
    #[error("{message}")]
    DaemonUnavailable {
        /// Why the socket could not be reached
        message: String,
    },
    /// No task row for this id
    #[error("task not found: {id}")]
    TaskNotFound {
        /// Id that had no row
        id: TaskId,
    },
    /// Retention removed the task's directory; its row, events, and reports remain
    #[error(
        "the output of task {id} was pruned by retention at {pruned_at}; its status, events, and reports are kept, and `retention` in config.toml sets how long output stays"
    )]
    OutputPruned {
        /// Task whose output is gone
        id: TaskId,
        /// When the pass removed it
        pruned_at: chrono::DateTime<chrono::Utc>,
    },
    /// Known peers could not all be checked for this task
    #[error("cluster lookup incomplete for {task}")]
    ClusterLookupIncomplete {
        /// Task being inspected
        task: TaskId,
        /// Machine UUIDs without a definitive local-record answer
        unchecked: Vec<MachineId>,
    },
    /// Task evidence is not available from its execution owner
    #[error("task {task} detail or log unavailable on {machine}")]
    TaskUnavailable {
        /// Task being inspected
        task: TaskId,
        /// Execution owner
        machine: MachineId,
    },
    /// This task UUID was rejected before a child started
    #[error("task not started: {task}")]
    TaskNotStarted {
        /// Task that did not start
        task: TaskId,
    },
    /// A task cannot be resumed as a Codex worker
    #[error("task {task} cannot be followed up: {reason}")]
    FollowupUnavailable {
        /// Source task
        task: TaskId,
        /// Why this task cannot be resumed
        reason: FollowupBlocker,
    },
    /// A task's events cannot be streamed to this waiter
    #[error("cannot wait on task {task}: {reason}")]
    WaitUnavailable {
        /// Task named by `wait`
        task: TaskId,
        /// Why this waiter cannot take its events
        reason: WaitBlocker,
    },
    /// A job's events cannot be streamed to this waiter
    #[error("cannot wait on job {job}: {reason}")]
    JobWaitUnavailable {
        /// Job named by `wait`
        job: JobId,
        /// Why this waiter cannot take its events
        reason: JobWaitBlocker,
    },
    /// `wait` named an id that is neither a task nor a GPU queue job known here
    // its own code because `task_not_found` callers expect a task id in `input.id`
    // and a message about tasks only
    #[error("{id} is not a task or GPU queue job submitted from this machine")]
    WaitTargetNotFound {
        /// Id that matched neither
        id: Uuid,
    },
    /// `wait` named an id that is both a task and a GPU queue job
    #[error("{id} is both a task and a GPU queue job, so wait cannot tell which one to follow")]
    WaitTargetAmbiguous {
        /// Id that matched both
        id: Uuid,
    },
    /// A watch's events cannot be streamed to this waiter
    #[error("cannot wait on watch {watch}: {reason}")]
    WatchWaitUnavailable {
        /// Watch named by `wait`
        watch: WatchId,
        /// Why this waiter cannot take its events
        reason: WatchWaitBlocker,
    },
    /// A thread reference names more than one thread
    #[error("{reference} names {} threads; pass one of their exact references: {}", matches.len(), describe_matches(matches))]
    ThreadRefAmbiguous {
        /// Reference as the caller passed it
        reference: String,
        /// Every thread it names
        matches: Vec<ThreadMatch>,
    },
    /// A thread reference names no thread
    #[error("no thread matches {reference}{detail}")]
    ThreadNotFound {
        /// Reference as the caller passed it
        reference: String,
        /// Where the lookup looked, or why it could not, starting with `; `
        detail: String,
    },
    /// Fleet machines that may run some of the threads asked for did not answer
    #[error("thread lookup incomplete: no answer from {}", unanswered.join(", "))]
    ThreadLookupIncomplete {
        /// Each machine that did not answer, with why
        unanswered: Vec<String>,
    },
    /// The thread runs outside T3, which is the only host homebased can compact
    #[error("{reference} runs as a {} session, and only T3 Code threads can be compacted by homebased", host.as_str())]
    CompactUnsupportedHost {
        /// Reference as the caller passed it
        reference: String,
        /// What hosts the thread
        host: ThreadHost,
    },
    /// The thread runs outside T3, which is the only host whose messages
    /// homebased can read
    #[error("{reference} runs as a {} session, and only T3 Code threads can be read by homebased", host.as_str())]
    ReadUnsupportedHost {
        /// Reference as the caller passed it
        reference: String,
        /// What hosts the thread
        host: ThreadHost,
    },
    /// No watch has this id on this machine
    #[error("no thread watch {watch} on this machine")]
    WatchNotFound {
        /// Watch id
        watch: WatchId,
    },
    /// No service has this id on this machine
    #[error("no service {service} on this machine")]
    ServiceNotFound {
        /// Service id
        service: ServiceId,
    },
    /// `service start` stopped a service that did not become ready
    #[error("service {service} did not become ready: {reason}")]
    ServiceNotReady {
        /// Service id
        service: ServiceId,
        /// What went wrong
        reason: String,
        /// Last lines of its output
        output_tail: Vec<String>,
    },
    /// A task's worker cannot take a direct message
    #[error("the worker for task {task} cannot take a message: {reason}")]
    WorkerMessageUnavailable {
        /// Task named by `message send --worker`
        task: TaskId,
        /// Why its worker cannot be addressed
        reason: WorkerMessageBlocker,
    },
    /// A Codex thread already has an active resume task
    #[error("thread {thread} is already being resumed by task {task}; wait for its event")]
    ResumeThreadBusy {
        /// Codex thread requested by the new task
        thread: ThreadId,
        /// Active task already resuming the thread
        task: TaskId,
    },
    /// Follow-up was requested on a machine that does not own the task
    #[error(
        "task {task} must be followed up on its origin machine {origin_machine} or execution machine {execution_machine}; run `homebased task followup` on either machine"
    )]
    FollowupWrongMachine {
        /// Source task
        task: TaskId,
        /// Machine that owns callbacks for the source task
        origin_machine: MachineId,
        /// Machine that ran the source task
        execution_machine: MachineId,
    },
    /// An `after` entry names no task or job that this daemon is the origin for
    #[error(
        "dependency {dependency} is not a task or job submitted through this machine; after may name only tasks and jobs this daemon is the origin for"
    )]
    UnknownDependency {
        /// Dependency without a task or job route here
        dependency: DependencyId,
    },
    /// An `after` entry already ended without success, so the work could never start
    #[error(
        "dependency {dependency} already ended without success (outcome {outcome}); the work would never start"
    )]
    DependencyFailed {
        /// Dependency that ended
        dependency: Dependency,
        /// How it ended, `unknown` when no record says
        outcome: DependencyOutcome,
    },
    /// `cwd` is not an existing, accessible host directory on the machine that runs the task
    #[error(
        "invalid cwd {}: it {} on the machine that runs the task{}",
        path.display(),
        problem.describe(),
        cwd_suggestion(path, suggested_cwd.as_deref())
    )]
    InvalidCwd {
        /// Directory the spec asked for
        path: PathBuf,
        /// Why the directory cannot be used
        problem: CwdProblem,
        /// Host path of the container mount whose target contains `path`
        suggested_cwd: Option<PathBuf>,
    },
    /// Requested program is missing, not a file, or not executable
    #[error("executable missing: {program}")]
    ExecutableMissing {
        /// Program name or path the caller requested
        program: String,
    },
    /// Report summary exceeds 4 KiB
    #[error("summary too long: {len} bytes")]
    SummaryTooLong {
        /// Summary length in bytes
        len: usize,
    },
    /// Task already has 20 reports
    #[error("too many reports: {count}")]
    TooManyReports {
        /// Reports already stored for the task
        count: usize,
    },
    /// Report or mutate attempted on a terminal task
    #[error("task {id} is terminal ({status})")]
    TaskTerminal {
        /// Task that is already finished
        id: TaskId,
        /// Terminal status the task holds
        status: ProcessStatus,
    },
    /// Submit spec failed validation
    #[error("{message}")]
    InvalidSpec {
        /// JSON pointer to the offending key
        pointer: String,
        /// Value found at `pointer`
        value: Value,
        /// Why the value was rejected
        message: String,
    },
    /// Spec `thread` names no session that can receive events on this machine
    #[error("{message}")]
    UnknownThread {
        /// Thread the spec named
        thread: ThreadId,
        /// Known threads that differ from `thread` by a likely typo, best first
        suggestions: Vec<ThreadSuggestion>,
        /// Why the thread was rejected and what was likely intended
        message: String,
    },
    /// A worker's spec names a thread other than its parent task's thread
    #[error(
        "spec field thread {thread} differs from thread {parent_thread} of parent task {parent_task}; use {parent_thread}, or pass --allow-other-thread when the events must go to another session"
    )]
    ThreadMismatch {
        /// Thread the spec named
        thread: ThreadId,
        /// Worker task from `HOMEBASED_TASK_ID`
        parent_task: TaskId,
        /// Thread that receives the parent task's events
        parent_thread: ThreadId,
    },
    /// A Codex, Antigravity, or Cursor T3 subagent submitted work that reports later
    #[error(
        "thread {thread} is a {} that T3 runs as a subagent: T3 reports a subagent to its parent once a turn ends with no wait running, which this provider cannot keep, so homebased events would arrive after that report. Run short local commands in the turn, or finish and ask the caller to run the work in a child thread (`homebased t3 launch --child`)",
        destination.label()
    )]
    SubagentCannotWait {
        /// The subagent's own provider session
        thread: ThreadId,
        /// Session kind of `thread`
        destination: ThreadDestination,
    },
    /// Agent-specific child configuration could not be built safely
    #[error("{agent} child configuration: {message}")]
    AgentConfiguration {
        /// Agent whose child environment or command was invalid
        agent: AgentKind,
        /// Safe configuration failure detail
        message: String,
    },
    /// Another serve process holds `daemon.lock`
    #[error("daemon already running")]
    DaemonAlreadyRunning,
    /// A non-blocking `flock` found the file locked by another process
    #[error("lock held: {}", path.display())]
    LockHeld {
        /// Lock file another process holds
        path: PathBuf,
    },
    /// Stop or uninstall without `--yes` while tasks are queued or running
    #[error("{count} task(s) in flight")]
    TasksInFlight {
        /// Queued or running tasks that block the operation
        count: usize,
    },
    /// Generated host unit failed `systemd-analyze` or `plutil`
    #[error("unit invalid: {message}")]
    UnitInvalid {
        /// Validator output
        message: String,
    },
    /// Uninstall refused because the host unit belongs to another home
    #[error(
        "host unit belongs to another home (selected {}, configured {})",
        selected.display(),
        configured.display()
    )]
    HostUnitHomeMismatch {
        /// Home selected by this command
        selected: PathBuf,
        /// Home recorded in the installed unit
        configured: PathBuf,
    },
    /// Usage error (conflicting flags, bad UUID)
    #[error("{message}")]
    Usage {
        /// What the caller got wrong
        message: String,
    },
    /// Permission denied
    #[error("{message}")]
    Permission {
        /// Operation that was denied
        message: String,
    },
    /// Filesystem path is missing
    #[error("{message}")]
    FileNotFound {
        /// Human-readable failure
        message: String,
    },
    /// Path exists but is not a directory when one was required
    #[error("{message}")]
    NotDirectory {
        /// Human-readable failure
        message: String,
    },
    /// Directory or file changed while it was being read
    #[error("{message}")]
    ChangedDuringRead {
        /// Human-readable failure
        message: String,
    },
    /// Special file (device, socket, FIFO) is not browsable
    #[error("{message}")]
    UnsupportedFile {
        /// Human-readable failure
        message: String,
    },
    /// Too many concurrent content streams
    #[error("{message}")]
    StreamLimit {
        /// Human-readable failure
        message: String,
    },
    /// `config.toml` is missing, unreadable, or fails validation
    #[error("invalid config {}: {message}", path.display())]
    ConfigInvalid {
        /// Config file path
        path: PathBuf,
        /// Why the file was rejected
        message: String,
    },
    /// Push notification support is not configured
    #[error("ntfy is not configured; add a [notify.ntfy] section to config.toml")]
    NotifyNotConfigured,
    /// An ntfy push could not be sent
    #[error("ntfy notification failed: {message}")]
    NotifyFailed {
        /// Safe summary of the send failure
        message: String,
    },
    /// No known machine matches this name or UUID
    #[error("machine not found: {machine}")]
    MachineNotFound {
        /// Name or UUID the caller gave
        machine: String,
    },
    /// An address answered for another installation than the request named
    #[error("machine identity mismatch: expected {expected}")]
    MachineIdentityMismatch {
        /// Destination machine UUID the request carried
        expected: MachineId,
        /// Machine UUID that answered, when known; never echoed in wire errors
        found: Option<MachineId>,
    },
    /// Distinct live daemons claim one machine UUID
    #[error("duplicate machine identity: {machine}")]
    DuplicateMachineIdentity {
        /// Conflicting machine UUID
        machine: MachineId,
    },
    /// More than one machine uses one name
    #[error("duplicate machine name: {name}")]
    DuplicateMachineName {
        /// Conflicting name
        name: MachineName,
        /// Machines that claim it
        machines: Vec<MachineId>,
    },
    /// Known machine that did not answer
    #[error("machine {machine} unavailable: {message}")]
    MachineUnavailable {
        /// Machine that did not answer
        machine: MachineId,
        /// Last failure
        message: String,
    },
    /// Remote execution cannot start until its event route is available
    #[error("remote submission is unavailable: {message}")]
    RemoteSubmissionUnavailable {
        /// Why this daemon cannot start the task now
        message: String,
    },
    /// The executor may have accepted this task; retry the same request UUID
    #[error("submission outcome unknown for request {} task {task}: {message}", request.0)]
    SubmissionOutcomeUnknown {
        /// Caller retry identity
        request: RequestId,
        /// Allocated global task identity
        task: TaskId,
        /// Why a definitive identity could not be obtained
        message: String,
    },
    /// The executor durably refused this identity
    #[error("submission rejected for request {} task {task}: {reason}", request.0)]
    SubmissionRejected {
        /// Caller retry identity
        request: RequestId,
        /// Allocated global task identity
        task: TaskId,
        /// Retained tombstone reason
        reason: String,
    },
    /// A caller reused one request UUID for changed content or ownership
    #[error("submission conflict for request {} task {task}: {message}", request.0)]
    SubmissionConflict {
        /// Caller retry identity
        request: RequestId,
        /// Original global task identity
        task: TaskId,
        /// Conflict detail
        message: String,
    },
    /// A verified origin machine has no saved route for this task
    #[error("origin route not found: {task}")]
    RouteNotFound {
        /// Task with no origin route
        task: TaskId,
    },
    /// An event names the wrong task owner
    #[error("cluster task conflict: {task}")]
    ClusterTaskConflict {
        /// Task with conflicting ownership
        task: TaskId,
    },
    /// A previously accepted event sequence has different content
    #[error("event content conflict: {task} sequence {seq}")]
    EventContentConflict {
        /// Task with conflicting event content
        task: TaskId,
        /// Conflicting sequence
        seq: u64,
    },
    /// Direct-message request failed input validation
    #[error("invalid message request: {message}")]
    MessageInvalid {
        /// Why the message request is invalid
        message: String,
    },
    /// A message destination is the sender's own thread
    #[error(
        "destination thread {thread} is the sender's own thread; --task targets the task's origin thread, not its worker; use --worker for a running worker or `homebased task followup` for a finished worker"
    )]
    MessageToSelf {
        /// Thread that is both sender and destination
        thread: ThreadId,
    },
    /// No local Codex session matches the requested destination
    #[error("agent thread not found for {selector}")]
    AgentThreadNotFound {
        /// Exact thread UUID or resolved cwd that was requested
        selector: String,
    },
    /// No scheduled message has this UUID on this daemon
    #[error("scheduled message not found: {id}")]
    ScheduledMessageNotFound {
        /// Message UUID that was looked up
        id: MessageId,
    },
    /// A scheduled message can no longer be cancelled
    #[error("scheduled message {id} is {state} and can no longer be cancelled")]
    ScheduledMessageClosed {
        /// Message UUID
        id: MessageId,
        /// State it is in: `sending`, `delivered`, or `failed`
        state: String,
    },
    /// A message UUID was reused for different request content
    #[error("message conflict: {id}")]
    MessageConflict {
        /// Message UUID that already has a different saved request
        id: MessageId,
    },
    /// The receiver could not complete one explicit queue attempt
    #[error("message delivery failed: {id}: {message}")]
    MessageDeliveryFailed {
        /// Message UUID that remains available for an explicit retry
        id: MessageId,
        /// Why the attempt failed and how to retry it
        message: String,
    },
    /// The receiver may have queued the message but did not return a valid acknowledgement
    #[error("message outcome unknown for {id} on machine {machine}: {message}")]
    MessageOutcomeUnknown {
        /// Message UUID to reuse for an explicit retry
        id: MessageId,
        /// Fixed receiver identity for the retry
        machine: MachineId,
        /// Why the acknowledgement is unknown
        message: String,
    },
    /// The receiver could not inspect local Codex session metadata
    #[error("message receiver unavailable: {message}")]
    MessageUnavailable {
        /// Safe failure summary
        message: String,
    },
    /// T3 Code on the launching machine has no project that matches
    #[error(
        "T3 project not found: {selector}; known projects: {}{}",
        projects.join(", "),
        if *repository { "; it names a repository, so --clone-if-missing can clone it there" } else { "" }
    )]
    T3ProjectNotFound {
        /// Project id, path, title, or repository the caller gave
        selector: String,
        /// Title and root of the projects T3 has, up to 50
        projects: Vec<String>,
        /// Whether the selector names a repository, which a launch can clone
        repository: bool,
    },
    /// The worktree base of a launch resolves to no commit on the launching machine
    #[error("{}", base_missing_message(base_ref, workspace_root, *fetched, local.as_ref()))]
    T3WorktreeBaseMissing {
        /// Branch or commit the worktree was to start from
        base_ref: String,
        /// Project checkout on the launching machine
        workspace_root: String,
        /// Whether that machine fetched the branch from the remote first
        fetched: bool,
        /// The project's repository there, `host/owner/repo` from its origin
        repository: Option<String>,
        /// What the calling machine's checkout of that repository has of the
        /// base, which the CLI adds
        local: Option<LocalBase>,
    },
    /// T3 would not interrupt, stop, or take an answer for the thread
    #[error("{reference}: {message}")]
    ThreadControlRefused {
        /// The thread, as a reference
        reference: String,
        /// Why
        message: String,
    },
    /// `thread report` or `thread detach` named a thread that `t3 launch
    /// --child` did not start, or one already detached
    #[error(
        "{thread} is not a child thread; only a thread that `homebased t3 launch --child` started, and that was not detached, has a parent to report to or detach from"
    )]
    NotChildThread {
        /// The calling thread, as a reference
        thread: String,
    },
    /// The child thread still has open work, so it cannot report yet
    #[error("thread report refused: {}", open.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    ThreadReportRefused {
        /// Each piece of open work, as the refusal names it
        open: Vec<OpenWork>,
        /// Children `--stop-children` stopped before the refusal, which
        /// stay stopped
        stopped: Vec<crate::child_thread::LinkEnd>,
    },
    /// The child thread's latest report has another body, and other text
    /// cannot be a follow-up yet
    #[error(
        "this thread already saved a different report (link {link}, now {}): {}",
        stage.as_str(),
        reason.advice()
    )]
    ThreadReportConflict {
        /// The child's link
        link: LinkId,
        /// How far the latest saved report has got
        stage: ReportStageKind,
        /// Why other text cannot be a follow-up yet
        reason: ReportConflict,
    },
    /// The thread cannot launch as requested, or T3 Code refused it
    #[error("T3 thread launch refused: {message}")]
    T3LaunchRefused {
        /// Why the launch did not happen
        message: String,
    },
    /// The project cannot be added as requested, or T3 Code refused it
    #[error("T3 project add refused: {message}")]
    T3ProjectRefused {
        /// Why the project was not added
        message: String,
    },
    /// T3 Code is not installed, not running, or speaks another API
    #[error("T3 unavailable: {message}")]
    T3Unavailable {
        /// Safe failure summary
        message: String,
    },
    /// T3 Code or the launching machine's homebased speaks another API, so
    /// retrying cannot help until one of them is updated
    #[error("T3 incompatible: {message}")]
    T3Incompatible {
        /// What does not match and what to update
        message: String,
    },
    /// The launch request may have reached T3 Code, but its result did not come back
    #[error(
        "T3 launch outcome unknown for request {request}{}: {message}; retry with --request-id {request}",
        machine.map_or_else(String::new, |machine| format!(" on machine {machine}"))
    )]
    T3LaunchOutcomeUnknown {
        /// Request UUID to reuse; T3 launches once per request
        request: uuid::Uuid,
        /// Launching machine, when the request got that far
        machine: Option<MachineId>,
        /// Why the result is unknown
        message: String,
    },
    /// Machines share no cluster protocol version
    #[error("machine {machine} speaks cluster protocol {remote}, this daemon accepts {local}")]
    ClusterProtocolIncompatible {
        /// Remote machine
        machine: MachineId,
        /// Local accepted range
        local: ProtocolRange,
        /// Remote accepted range
        remote: ProtocolRange,
    },
    /// A daemon actor did not answer within the call timeout. The operation may
    /// still complete after the caller stops waiting
    #[error("daemon busy: an internal call timed out; the operation may still complete")]
    DaemonBusy,
    /// The GPU priority queue refused a request
    #[error(transparent)]
    Queue(#[from] QueueError),
    /// A pool request was refused
    #[error(transparent)]
    Pool(#[from] crate::pool::PoolError),
    /// A `waiting` report was refused
    #[error(transparent)]
    Waiting(#[from] WaitingRejection),
    /// The database was written by a newer build that this binary cannot read
    #[error(
        "database schema version {found} is newer than this build supports ({supported}); \
         update homebased"
    )]
    SchemaTooNew {
        /// `user_version` found in the database file
        found: i64,
        /// Newest schema version this binary reads
        supported: i64,
    },
    /// Unexpected internal failure
    #[error("{message}")]
    Internal {
        /// Underlying failure text
        message: String,
    },
}

/// Why a finished task's worker cannot be resumed
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[serde(rename_all = "snake_case")]
pub enum FollowupBlocker {
    /// The task workload is not a Codex or Claude agent
    #[error("the workload is not a Codex or Claude agent")]
    UnsupportedAgent,
    /// The Claude worker ran without `persist_session`, so its session was discarded
    #[error(
        "the Claude worker did not save its session; submit with persist_session: true to follow it up later"
    )]
    SessionNotSaved,
    /// The task has no known terminal status
    #[error("the task is not terminal")]
    NotTerminal,
    /// The task has no recorded worker thread
    #[error("the task has no recorded worker thread")]
    NoWorkerThread,
}

/// Why `homebased wait` cannot take a task's events
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[serde(rename_all = "snake_case")]
pub enum WaitBlocker {
    /// The task reports to another thread
    #[error("the task reports to another thread")]
    NotOwner,
    /// The task was submitted without a thread, so no session gets its events
    #[error(
        "the task was submitted without a thread, so no session can wait on it; cancel it and submit it again from this session, which records this session as its thread"
    )]
    Detached,
    /// The task reports to another machine
    #[error(
        "the task reports to another machine, and only tasks that report here can be waited on"
    )]
    Remote,
    /// The task has no callback route, as a GPU queue run has none
    #[error(
        "the task has no callback route; a GPU queue run reports through the events of its job"
    )]
    NoCallbackRoute,
}

/// Why `homebased wait` cannot take a job's events
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[serde(rename_all = "snake_case")]
pub enum JobWaitBlocker {
    /// The job reports to another thread
    #[error("the job reports to another thread")]
    NotOwner,
    /// The job was submitted without a thread, so no session gets its events
    #[error("the job was submitted without a thread, so no session can wait on it")]
    Detached,
    /// The queue refused the submission, so the job never produces events
    #[error("the queue refused the job when it was submitted, so it has no events")]
    Rejected,
    /// The submission's outcome is unknown, so the job may never exist
    // a later retry can still be refused, and a refused job sends no event that
    // would end the wait
    #[error(
        "the queue has not confirmed the submission; retry `resource job submit` with the same --job-id until it succeeds, then wait"
    )]
    Unconfirmed,
}

/// Why `homebased wait` cannot take a watch's events
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[serde(rename_all = "snake_case")]
pub enum WatchWaitBlocker {
    /// The watch reports to another thread
    #[error("the watch reports to another thread")]
    NotOwner,
}

/// One thread an ambiguous reference names
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ThreadMatch {
    /// Machine that runs the thread
    pub machine: MachineId,
    /// Name of that machine
    pub machine_name: String,
    /// Exact reference to pass instead
    pub reference: String,
    /// T3 thread title, if any
    pub title: Option<String>,
}

fn describe_matches(matches: &[ThreadMatch]) -> String {
    matches
        .iter()
        .map(|found| {
            let title = found.title.as_deref().unwrap_or("untitled");
            format!("{} ({title} on {})", found.reference, found.machine_name)
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// What the calling machine's checkout has of a worktree base the launching
/// machine lacks
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LocalBase {
    /// A branch here that origin has no branch of that name for
    UnpushedBranch,
    /// A commit here that no `origin` remote-tracking branch contains yet
    UnpushedCommit {
        /// Full commit id
        commit: String,
    },
    /// A branch that origin also has, as this checkout last fetched it
    Pushed,
}

/// Why a launch's worktree base is missing, and what to do about it
fn base_missing_message(
    base_ref: &str,
    workspace_root: &str,
    fetched: bool,
    local: Option<&LocalBase>,
) -> String {
    let after = if fetched {
        ", even after fetching it from origin"
    } else {
        ""
    };
    let advice = match (local, fetched) {
        (Some(LocalBase::UnpushedBranch), _) => format!(
            "it is a branch only on this machine, so push it (`git push -u origin {base_ref}`) and launch again with --from-origin"
        ),
        (Some(LocalBase::UnpushedCommit { commit }), _) => format!(
            "commit {commit} exists only on this machine, so push a branch that contains it and launch from that branch with --from-origin"
        ),
        (Some(LocalBase::Pushed), false) => {
            "origin has this branch, so launch again with --from-origin".into()
        }
        (Some(LocalBase::Pushed), true) => "origin had this branch when this checkout last fetched; check that it still does and that both checkouts name the same origin".into(),
        (None, false) => "pass --from-origin to fetch its branch from origin first (it fetches branches, not commits), or name a branch or commit that exists there".into(),
        (None, true) => "check the name, or push it from the machine that has it".into(),
    };
    format!(
        "worktree base {base_ref} resolves to no commit in {workspace_root} on the launching machine{after}; {advice}"
    )
}

/// Why a task's worker cannot take a direct message
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[serde(rename_all = "snake_case")]
pub enum WorkerMessageBlocker {
    /// The task is queued, or its agent records a worker thread only at exit
    #[error(
        "the task has no recorded worker thread yet; a Claude worker records one when it starts running, a Codex worker only when it finishes"
    )]
    NoWorkerThread,
    /// The worker has exited and reads no further messages
    #[error(
        "the task is terminal; use `homebased task followup` to resume a finished Codex worker or a Claude worker that saved its session"
    )]
    Terminal,
}

impl AppError {
    /// Machine-readable code from `plan §CLI`
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::DaemonUnavailable { .. } => "daemon_unavailable",
            Self::TaskNotFound { .. } => "task_not_found",
            Self::OutputPruned { .. } => "output_pruned",
            Self::ClusterLookupIncomplete { .. } => "cluster_lookup_incomplete",
            Self::TaskUnavailable { .. } => "task_unavailable",
            Self::TaskNotStarted { .. } => "task_not_started",
            Self::FollowupUnavailable { .. } => "followup_unavailable",
            // one code for both target kinds; `input` names a task or a job
            Self::WaitUnavailable { .. } | Self::JobWaitUnavailable { .. } => "wait_unavailable",
            Self::WaitTargetNotFound { .. } => "wait_target_not_found",
            Self::WaitTargetAmbiguous { .. } => "wait_target_ambiguous",
            Self::WatchWaitUnavailable { .. } => "wait_unavailable",
            Self::ThreadRefAmbiguous { .. } => "thread_ref_ambiguous",
            Self::ThreadNotFound { .. } => "thread_not_found",
            Self::CompactUnsupportedHost { .. } => "compact_unsupported_host",
            Self::ReadUnsupportedHost { .. } => "read_unsupported_host",
            Self::WatchNotFound { .. } => "watch_not_found",
            Self::ServiceNotFound { .. } => "service_not_found",
            Self::ServiceNotReady { .. } => "service_not_ready",
            Self::ThreadLookupIncomplete { .. } => "thread_lookup_incomplete",
            Self::WorkerMessageUnavailable { .. } => "worker_message_unavailable",
            Self::ResumeThreadBusy { .. } => "resume_thread_busy",
            Self::FollowupWrongMachine { .. } => "followup_wrong_machine",
            Self::InvalidCwd { .. } => "invalid_cwd",
            Self::UnknownDependency { .. } => "unknown_dependency",
            Self::DependencyFailed { .. } => "dependency_failed",
            Self::ExecutableMissing { .. } => "executable_missing",
            Self::SummaryTooLong { .. } => "summary_too_long",
            Self::TooManyReports { .. } => "too_many_reports",
            Self::TaskTerminal { .. } => "task_terminal",
            Self::InvalidSpec { .. } => "invalid_spec",
            Self::UnknownThread { .. } => "unknown_thread",
            Self::ThreadMismatch { .. } => "thread_mismatch",
            Self::SubagentCannotWait { .. } => "subagent_cannot_wait",
            Self::AgentConfiguration { .. } => "agent_configuration",
            Self::DaemonAlreadyRunning => "daemon_already_running",
            Self::LockHeld { .. } => "lock_held",
            Self::TasksInFlight { .. } => "tasks_in_flight",
            Self::UnitInvalid { .. } => "unit_invalid",
            Self::HostUnitHomeMismatch { .. } => "host_unit_home_mismatch",
            Self::Usage { .. } => "usage",
            Self::Permission { .. } => "permission",
            Self::FileNotFound { .. } => "file_not_found",
            Self::NotDirectory { .. } => "not_directory",
            Self::ChangedDuringRead { .. } => "changed_during_read",
            Self::UnsupportedFile { .. } => "unsupported_file",
            Self::StreamLimit { .. } => "stream_limit",
            Self::ConfigInvalid { .. } => "config_invalid",
            Self::NotifyNotConfigured => "notify_not_configured",
            Self::NotifyFailed { .. } => "notify_failed",
            Self::MachineNotFound { .. } => "machine_not_found",
            Self::MachineIdentityMismatch { .. } => "machine_identity_mismatch",
            Self::DuplicateMachineIdentity { .. } => "duplicate_machine_identity",
            Self::DuplicateMachineName { .. } => "duplicate_machine_name",
            Self::MachineUnavailable { .. } => "machine_unavailable",
            Self::RemoteSubmissionUnavailable { .. } => "remote_submission_unavailable",
            Self::SubmissionOutcomeUnknown { .. } => "submission_outcome_unknown",
            Self::SubmissionRejected { .. } => "submission_rejected",
            Self::SubmissionConflict { .. } => "submission_conflict",
            Self::RouteNotFound { .. } => "route_not_found",
            Self::ClusterTaskConflict { .. } => "cluster_task_conflict",
            Self::EventContentConflict { .. } => "event_content_conflict",
            Self::MessageInvalid { .. } => "message_invalid",
            Self::MessageToSelf { .. } => "message_to_self",
            Self::AgentThreadNotFound { .. } => "agent_thread_not_found",
            Self::MessageConflict { .. } => "message_conflict",
            Self::ScheduledMessageNotFound { .. } => "scheduled_message_not_found",
            Self::ScheduledMessageClosed { .. } => "scheduled_message_closed",
            Self::MessageDeliveryFailed { .. } => "message_delivery_failed",
            Self::MessageOutcomeUnknown { .. } => "message_outcome_unknown",
            Self::MessageUnavailable { .. } => "message_receiver_unavailable",
            Self::T3ProjectNotFound { .. } => "t3_project_not_found",
            Self::T3WorktreeBaseMissing { .. } => "t3_worktree_base_missing",
            Self::T3LaunchRefused { .. } => "t3_launch_refused",
            Self::ThreadControlRefused { .. } => "thread_control_refused",
            Self::NotChildThread { .. } => "not_child_thread",
            Self::ThreadReportRefused { .. } => "thread_report_refused",
            Self::ThreadReportConflict { .. } => "thread_report_conflict",
            Self::T3ProjectRefused { .. } => "t3_project_refused",
            Self::T3Unavailable { .. } => "t3_unavailable",
            Self::T3LaunchOutcomeUnknown { .. } => "t3_launch_outcome_unknown",
            Self::T3Incompatible { .. } => "t3_incompatible",
            Self::ClusterProtocolIncompatible { .. } => "cluster_protocol_incompatible",
            Self::DaemonBusy => "daemon_busy",
            Self::Queue(error) => error.code(),
            Self::Pool(error) => error.code.as_str(),
            Self::Waiting(rejection) => rejection.code(),
            Self::SchemaTooNew { .. } => "schema_too_new",
            Self::Internal { .. } => "internal",
        }
    }

    /// Process exit code
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::DaemonUnavailable { .. }
            | Self::UnitInvalid { .. }
            | Self::LockHeld { .. }
            | Self::MachineUnavailable { .. }
            | Self::RemoteSubmissionUnavailable { .. }
            | Self::SubmissionOutcomeUnknown { .. }
            | Self::ClusterLookupIncomplete { .. }
            | Self::ThreadLookupIncomplete { .. }
            | Self::TaskUnavailable { .. }
            | Self::NotifyFailed { .. }
            | Self::DaemonBusy
            | Self::SchemaTooNew { .. }
            | Self::Internal { .. } => 1,
            Self::InvalidSpec { .. }
            | Self::InvalidCwd { .. }
            | Self::UnknownThread { .. }
            | Self::ThreadMismatch { .. }
            | Self::SubagentCannotWait { .. }
            | Self::SummaryTooLong { .. }
            | Self::MessageInvalid { .. }
            | Self::Usage { .. }
            | Self::MessageToSelf { .. }
            | Self::FollowupWrongMachine { .. }
            | Self::ConfigInvalid { .. }
            | Self::NotifyNotConfigured => 2,
            Self::AgentConfiguration { .. } => 1,
            Self::TaskNotFound { .. }
            | Self::OutputPruned { .. }
            | Self::WaitTargetNotFound { .. }
            | Self::TaskNotStarted { .. }
            | Self::RouteNotFound { .. }
            | Self::UnknownDependency { .. }
            | Self::ExecutableMissing { .. }
            | Self::FileNotFound { .. }
            | Self::NotDirectory { .. }
            | Self::UnsupportedFile { .. }
            | Self::MachineNotFound { .. }
            | Self::ScheduledMessageNotFound { .. } => 3,
            Self::AgentThreadNotFound { .. }
            | Self::ThreadNotFound { .. }
            | Self::WatchNotFound { .. }
            | Self::ServiceNotFound { .. } => 3,
            Self::ServiceNotReady { .. } => 1,
            Self::ThreadRefAmbiguous { .. }
            | Self::CompactUnsupportedHost { .. }
            | Self::ReadUnsupportedHost { .. }
            | Self::WatchWaitUnavailable { .. } => 5,
            Self::Permission { .. } => 4,
            Self::TooManyReports { .. }
            | Self::TaskTerminal { .. }
            | Self::DependencyFailed { .. }
            | Self::FollowupUnavailable { .. }
            | Self::WaitUnavailable { .. }
            | Self::JobWaitUnavailable { .. }
            | Self::WorkerMessageUnavailable { .. }
            | Self::ResumeThreadBusy { .. }
            | Self::DaemonAlreadyRunning
            | Self::TasksInFlight { .. }
            | Self::HostUnitHomeMismatch { .. }
            | Self::ChangedDuringRead { .. }
            | Self::StreamLimit { .. }
            | Self::MachineIdentityMismatch { .. }
            | Self::ClusterTaskConflict { .. }
            | Self::EventContentConflict { .. }
            | Self::DuplicateMachineIdentity { .. }
            | Self::DuplicateMachineName { .. }
            | Self::ClusterProtocolIncompatible { .. }
            | Self::WaitTargetAmbiguous { .. } => 5,
            Self::SubmissionRejected { .. }
            | Self::SubmissionConflict { .. }
            | Self::MessageConflict { .. }
            | Self::ScheduledMessageClosed { .. } => 5,
            Self::MessageDeliveryFailed { .. }
            | Self::MessageOutcomeUnknown { .. }
            | Self::MessageUnavailable { .. } => 1,
            Self::T3Unavailable { .. } | Self::T3LaunchOutcomeUnknown { .. } => 1,
            Self::T3ProjectNotFound { .. } | Self::T3WorktreeBaseMissing { .. } => 3,
            Self::T3LaunchRefused { .. }
            | Self::T3ProjectRefused { .. }
            | Self::T3Incompatible { .. } => 5,
            Self::NotChildThread { .. }
            | Self::ThreadControlRefused { .. }
            | Self::ThreadReportRefused { .. }
            | Self::ThreadReportConflict { .. } => 5,
            Self::Queue(error) => error.exit_code(),
            Self::Pool(error) => error.code.exit_code(),
            Self::Waiting(WaitingRejection::UnknownTarget { .. }) => 3,
            Self::Waiting(_) => 5,
        }
    }

    /// HTTP status for the Unix-socket API
    #[must_use]
    pub fn http_status(&self) -> http::StatusCode {
        match self {
            Self::InvalidSpec { .. }
            | Self::InvalidCwd { .. }
            | Self::UnknownThread { .. }
            | Self::ThreadMismatch { .. }
            | Self::SubagentCannotWait { .. }
            | Self::SummaryTooLong { .. }
            | Self::MessageInvalid { .. }
            | Self::Usage { .. }
            | Self::NotDirectory { .. }
            | Self::UnsupportedFile { .. } => http::StatusCode::BAD_REQUEST,
            Self::MessageToSelf { .. } => http::StatusCode::BAD_REQUEST,
            Self::FollowupWrongMachine { .. } => http::StatusCode::BAD_REQUEST,
            Self::NotifyNotConfigured => http::StatusCode::BAD_REQUEST,
            Self::AgentConfiguration { .. } => http::StatusCode::INTERNAL_SERVER_ERROR,
            Self::OutputPruned { .. } => http::StatusCode::GONE,
            Self::TaskNotFound { .. }
            | Self::WaitTargetNotFound { .. }
            | Self::TaskNotStarted { .. }
            | Self::RouteNotFound { .. }
            | Self::UnknownDependency { .. }
            | Self::ExecutableMissing { .. }
            | Self::FileNotFound { .. }
            | Self::MachineNotFound { .. } => http::StatusCode::NOT_FOUND,
            Self::AgentThreadNotFound { .. }
            | Self::T3ProjectNotFound { .. }
            | Self::T3WorktreeBaseMissing { .. }
            | Self::ThreadNotFound { .. }
            | Self::WatchNotFound { .. }
            | Self::ServiceNotFound { .. }
            | Self::ScheduledMessageNotFound { .. } => http::StatusCode::NOT_FOUND,
            Self::ServiceNotReady { .. } => http::StatusCode::CONFLICT,
            Self::T3LaunchRefused { .. }
            | Self::T3ProjectRefused { .. }
            | Self::T3Incompatible { .. } => http::StatusCode::CONFLICT,
            Self::NotChildThread { .. }
            | Self::ThreadControlRefused { .. }
            | Self::ThreadReportRefused { .. }
            | Self::ThreadReportConflict { .. } => http::StatusCode::CONFLICT,
            Self::T3Unavailable { .. } | Self::T3LaunchOutcomeUnknown { .. } => {
                http::StatusCode::SERVICE_UNAVAILABLE
            }
            Self::Permission { .. } => http::StatusCode::FORBIDDEN,
            Self::TooManyReports { .. }
            | Self::TaskTerminal { .. }
            | Self::DependencyFailed { .. }
            | Self::FollowupUnavailable { .. }
            | Self::WaitUnavailable { .. }
            | Self::JobWaitUnavailable { .. }
            | Self::WorkerMessageUnavailable { .. }
            | Self::ResumeThreadBusy { .. }
            | Self::DaemonAlreadyRunning
            | Self::TasksInFlight { .. }
            | Self::HostUnitHomeMismatch { .. }
            | Self::ChangedDuringRead { .. }
            | Self::StreamLimit { .. }
            | Self::MachineIdentityMismatch { .. }
            | Self::ClusterTaskConflict { .. }
            | Self::EventContentConflict { .. }
            | Self::DuplicateMachineIdentity { .. }
            | Self::DuplicateMachineName { .. }
            | Self::ClusterProtocolIncompatible { .. }
            | Self::WaitTargetAmbiguous { .. }
            | Self::WatchWaitUnavailable { .. }
            | Self::ThreadRefAmbiguous { .. }
            | Self::CompactUnsupportedHost { .. }
            | Self::ReadUnsupportedHost { .. } => http::StatusCode::CONFLICT,
            Self::SubmissionRejected { .. }
            | Self::SubmissionConflict { .. }
            | Self::MessageConflict { .. }
            | Self::ScheduledMessageClosed { .. } => http::StatusCode::CONFLICT,
            Self::MachineUnavailable { .. }
            | Self::RemoteSubmissionUnavailable { .. }
            | Self::ClusterLookupIncomplete { .. }
            | Self::ThreadLookupIncomplete { .. }
            | Self::TaskUnavailable { .. }
            | Self::MessageDeliveryFailed { .. }
            | Self::MessageOutcomeUnknown { .. }
            | Self::MessageUnavailable { .. }
            | Self::SubmissionOutcomeUnknown { .. }
            | Self::DaemonBusy => http::StatusCode::SERVICE_UNAVAILABLE,
            Self::DaemonUnavailable { .. }
            | Self::ConfigInvalid { .. }
            | Self::UnitInvalid { .. }
            | Self::LockHeld { .. }
            | Self::NotifyFailed { .. }
            | Self::SchemaTooNew { .. }
            | Self::Internal { .. } => http::StatusCode::INTERNAL_SERVER_ERROR,
            Self::Queue(error) => error.http_status(),
            Self::Pool(error) => error.http_status(),
            Self::Waiting(WaitingRejection::UnknownTarget { .. }) => http::StatusCode::NOT_FOUND,
            Self::Waiting(_) => http::StatusCode::CONFLICT,
        }
    }

    /// Whether a caller should retry the same request
    #[must_use]
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::DaemonUnavailable { .. }
                | Self::MachineUnavailable { .. }
                | Self::RemoteSubmissionUnavailable { .. }
                | Self::SubmissionOutcomeUnknown { .. }
                | Self::ClusterLookupIncomplete { .. }
                | Self::ThreadLookupIncomplete { .. }
                | Self::TaskUnavailable { .. }
                | Self::MessageDeliveryFailed { .. }
                | Self::MessageOutcomeUnknown { .. }
                | Self::MessageUnavailable { .. }
                | Self::T3Unavailable { .. }
                | Self::T3LaunchOutcomeUnknown { .. }
        )
    }

    /// Structured `input` object for the error envelope
    #[must_use]
    pub fn input(&self) -> Value {
        match self {
            Self::TaskNotFound { id } => json!({ "id": id }),
            Self::OutputPruned { id, pruned_at } => json!({ "id": id, "pruned_at": pruned_at }),
            Self::FollowupUnavailable { task, reason } => {
                json!({ "task": task, "reason": reason })
            }
            Self::WaitUnavailable { task, reason } => {
                json!({ "task": task, "reason": reason })
            }
            Self::JobWaitUnavailable { job, reason } => json!({ "job": job, "reason": reason }),
            Self::WaitTargetNotFound { id } | Self::WaitTargetAmbiguous { id } => {
                json!({ "id": id })
            }
            Self::WatchWaitUnavailable { watch, reason } => {
                json!({ "watch": watch, "reason": reason })
            }
            Self::ThreadRefAmbiguous { reference, matches } => {
                json!({ "reference": reference, "matches": matches })
            }
            Self::ThreadNotFound { reference, detail } => {
                json!({ "reference": reference, "detail": detail })
            }
            Self::CompactUnsupportedHost { reference, host }
            | Self::ReadUnsupportedHost { reference, host } => {
                json!({ "reference": reference, "host": host })
            }
            Self::WatchNotFound { watch } => json!({ "watch": watch }),
            Self::ServiceNotFound { service } => json!({ "service": service }),
            Self::ServiceNotReady {
                service,
                reason,
                output_tail,
            } => json!({ "service": service, "reason": reason, "output_tail": output_tail }),
            Self::ThreadLookupIncomplete { unanswered } => json!({ "unanswered": unanswered }),
            Self::WorkerMessageUnavailable { task, reason } => {
                json!({ "task": task, "reason": reason })
            }
            Self::ClusterLookupIncomplete { task, unchecked } => {
                json!({ "task": task, "unchecked": unchecked })
            }
            Self::TaskUnavailable { task, machine } => {
                json!({ "task": task, "machine": machine })
            }
            Self::ResumeThreadBusy { thread, task } => json!({ "thread": thread, "task": task }),
            Self::FollowupWrongMachine {
                task,
                origin_machine,
                execution_machine,
            } => json!({
                "task": task,
                "origin_machine": origin_machine,
                "execution_machine": execution_machine
            }),
            Self::TaskNotStarted { task } => json!({ "task": task }),
            // `task` names the entry, a task or job UUID, as it did before
            // `after` took jobs, so clients of either release decode it
            Self::UnknownDependency { dependency } => {
                json!({ "pointer": "/after", "task": dependency })
            }
            Self::DependencyFailed {
                dependency,
                outcome,
            } => json!({
                "pointer": "/after",
                "task": dependency.id(),
                "dependency": dependency,
                "outcome": outcome,
            }),
            Self::RouteNotFound { task } | Self::ClusterTaskConflict { task } => {
                json!({ "task": task })
            }
            Self::EventContentConflict { task, seq } => json!({ "task": task, "seq": seq }),
            Self::MessageInvalid { message } => json!({ "message": message }),
            Self::MessageToSelf { thread } => json!({ "thread": thread }),
            Self::AgentThreadNotFound { selector } => json!({ "selector": selector }),
            Self::MessageConflict { id } | Self::ScheduledMessageNotFound { id } => {
                json!({ "message_id": id })
            }
            Self::ScheduledMessageClosed { id, state } => {
                json!({ "message_id": id, "state": state })
            }
            Self::MessageDeliveryFailed { id, message } => {
                json!({ "message_id": id, "message": message })
            }
            Self::MessageOutcomeUnknown {
                id,
                machine,
                message,
            } => {
                json!({ "message_id": id, "machine": machine, "message": message })
            }
            Self::MessageUnavailable { message } => json!({ "message": message }),
            Self::T3ProjectNotFound {
                selector,
                projects,
                repository,
            } => {
                json!({ "selector": selector, "projects": projects, "repository": repository })
            }
            Self::T3WorktreeBaseMissing {
                base_ref,
                workspace_root,
                fetched,
                repository,
                local,
            } => json!({
                "base_ref": base_ref,
                "workspace_root": workspace_root,
                "fetched": fetched,
                "repository": repository,
                "local": local,
            }),
            Self::T3LaunchRefused { message }
            | Self::T3ProjectRefused { message }
            | Self::T3Unavailable { message }
            | Self::T3Incompatible { message } => json!({ "message": message }),
            Self::T3LaunchOutcomeUnknown {
                request,
                machine,
                message,
            } => json!({ "request_id": request, "machine": machine, "message": message }),
            Self::NotChildThread { thread } => json!({ "thread": thread }),
            Self::ThreadControlRefused { reference, message } => {
                json!({ "reference": reference, "message": message })
            }
            Self::ThreadReportRefused { open, stopped } => {
                json!({ "open": open, "stopped": stopped })
            }
            Self::ThreadReportConflict {
                link,
                stage,
                reason,
            } => json!({ "link": link, "stage": stage, "reason": reason }),
            Self::InvalidCwd {
                path,
                problem,
                suggested_cwd,
            } => json!({
                "pointer": "/cwd",
                "value": path,
                "problem": problem,
                "suggested_cwd": suggested_cwd,
            }),
            Self::ExecutableMissing { program } => json!({ "program": program }),
            Self::SummaryTooLong { len } => json!({ "len": len }),
            Self::TooManyReports { count } => json!({ "count": count }),
            Self::TaskTerminal { id, status } => json!({ "id": id, "status": status }),
            Self::InvalidSpec { pointer, value, .. } => {
                json!({ "pointer": pointer, "value": value })
            }
            Self::UnknownThread {
                thread,
                suggestions,
                ..
            } => json!({ "pointer": "/thread", "value": thread, "suggestions": suggestions }),
            Self::ThreadMismatch {
                thread,
                parent_task,
                parent_thread,
            } => json!({
                "pointer": "/thread",
                "value": thread,
                "parent_task": parent_task,
                "parent_thread": parent_thread,
            }),
            Self::SubagentCannotWait {
                thread,
                destination,
            } => json!({ "pointer": "/thread", "value": thread, "destination": destination }),
            Self::AgentConfiguration { agent, message } => {
                json!({ "agent": agent, "message": message })
            }
            Self::TasksInFlight { count } => json!({ "count": count }),
            Self::Usage { message } => json!({ "message": message }),
            Self::Permission { message } => json!({ "message": message }),
            Self::FileNotFound { message }
            | Self::NotDirectory { message }
            | Self::ChangedDuringRead { message }
            | Self::UnsupportedFile { message }
            | Self::StreamLimit { message } => json!({ "message": message }),
            Self::UnitInvalid { message } => json!({ "message": message }),
            Self::HostUnitHomeMismatch {
                selected,
                configured,
            } => json!({ "selected": selected, "configured": configured }),
            Self::NotifyNotConfigured => json!({}),
            Self::NotifyFailed { message } => json!({ "message": message }),
            Self::DaemonBusy => json!({}),
            Self::SchemaTooNew { found, supported } => {
                json!({ "found": found, "supported": supported })
            }
            Self::Internal { message } => json!({ "message": message }),
            Self::ConfigInvalid { path, .. } => json!({ "path": path }),
            Self::MachineNotFound { machine } => json!({ "machine": machine }),
            Self::MachineIdentityMismatch { expected, .. } => {
                // never echo the local machine UUID to an unauthenticated caller
                json!({ "expected": expected })
            }
            Self::DuplicateMachineIdentity { machine } => json!({ "machine": machine }),
            Self::DuplicateMachineName { name, machines } => {
                json!({ "name": name, "machines": machines })
            }
            Self::MachineUnavailable { machine, message } => {
                json!({ "machine": machine, "message": message })
            }
            Self::RemoteSubmissionUnavailable { message } => json!({ "message": message }),
            Self::SubmissionOutcomeUnknown {
                request,
                task,
                message,
            } => json!({ "request_id": request, "task_id": task, "message": message }),
            Self::SubmissionRejected {
                request,
                task,
                reason,
            } => json!({ "request_id": request, "task_id": task, "reason": reason }),
            Self::SubmissionConflict {
                request,
                task,
                message,
            } => json!({ "request_id": request, "task_id": task, "message": message }),
            Self::ClusterProtocolIncompatible {
                machine,
                local,
                remote,
            } => json!({ "machine": machine, "local": local, "remote": remote }),
            Self::DaemonUnavailable { message } => json!({ "message": message }),
            Self::DaemonAlreadyRunning => json!({}),
            Self::LockHeld { path } => json!({ "path": path }),
            Self::Queue(error) => error.input(),
            Self::Pool(_) => json!({}),
            Self::Waiting(rejection) => rejection.input(),
        }
    }

    /// JSON envelope for `--json` and HTTP errors
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "api_version": crate::API_VERSION,
            "error": {
                "code": self.code(),
                "message": self.to_string(),
                "retryable": self.retryable(),
                "input": self.input(),
            }
        })
    }

    /// Convert to a process exit code
    pub fn to_exit_code(&self) -> ExitCode {
        ExitCode::from(self.exit_code())
    }
}

impl From<io::Error> for AppError {
    fn from(err: io::Error) -> Self {
        if err.kind() == io::ErrorKind::PermissionDenied {
            Self::Permission {
                message: err.to_string(),
            }
        } else {
            Self::Internal {
                message: err.to_string(),
            }
        }
    }
}

impl From<rusqlite::Error> for AppError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Internal {
            message: err.to_string(),
        }
    }
}

impl From<serde_json::Error> for AppError {
    fn from(err: serde_json::Error) -> Self {
        Self::Internal {
            message: err.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::AppError;
    use crate::machine::MachineId;

    #[test]
    fn machine_identity_mismatch_never_echoes_found_uuid() {
        let expected = MachineId::new();
        let found = MachineId::new();
        let err = AppError::MachineIdentityMismatch {
            expected,
            found: Some(found),
        };
        let wire = err.to_json();
        let text = wire.to_string();
        assert!(text.contains(&expected.to_string()), "{wire}");
        assert!(
            !text.contains(&found.to_string()),
            "local machine UUID must not leak in wire error: {wire}"
        );
        assert!(wire["error"]["input"].get("found").is_none(), "{wire}");
        assert_eq!(wire["error"]["input"]["expected"], expected.to_string());
    }
}
