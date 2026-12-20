//! `CallbackActor` owns ordered origin inbox delivery

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::warn;

use crate::callback::send_check::{SendCheck, SendFailure, SendGate};
use crate::callback::stale_context::Resumption;
use crate::callback::{
    CodexWakeError, HomebasedEvent, OriginSession, PendingRetry, PendingT3Send, ReachableOrigin,
    append_fallback, check_saved_callback, find_saved_inbox_origin, retry_pending_t3,
    send_codex_queue_attempt, send_t3_claude, wake_antigravity_thread, wake_codex_thread,
    wake_cursor_thread, wake_stopped_session,
};
use crate::daemon::actors::{StoreMsg, WaiterRegistry, call, send_reply};
use crate::daemon::keyed_locks::KeyedLocks;
use crate::domain::{ActiveTurn, TaskId, ThreadId};
use crate::error::AppError;
use crate::events::{DeliveryOutcome, DeliveryState, EventPayload, InboxEvent, TaskEvent};
use crate::home::Home;
use crate::notify::{Notice, NoticePriority, Notifier};
use crate::submission::CallbackContext;
use crate::task_wait::{EventClass, HeldEvent, HoldTarget, SleepHold};
use crate::thread_title::TitleSources;

// a store call can time out on a loaded machine; the scan also restarts a
// worker that failed to start, so no unsettled event is stranded
const INBOX_RETRY_INTERVAL: Duration = Duration::from_secs(30);
const T3_WAKE_INTERVAL: Duration = Duration::from_secs(5 * 60);

// a host such as T3 Code can run one short Claude Code process per turn, so a
// waiting event needs a live registry entry noticed well inside one turn
const CLAUDE_REGISTRY_POLL: Duration = Duration::from_secs(2);

// the registry file can appear before its peer key file or socket; an early
// send spends the three-attempt budget, so let the new process settle first
const CLAUDE_REGISTRY_SETTLE: Duration = Duration::from_secs(1);

// matches `THREAD_WAIT_LIMIT`, after which waiting events fail permanently
const ALERT_TTL: Duration = Duration::from_secs(3 * 24 * 60 * 60);

// hard upper bound on tracked alerted threads so dead threads cannot leak RAM
const ALERTED_THREADS_CAP: usize = 4096;

// bounded retries for local store timeouts when settling a reserved delivery attempt
const SETTLE_BUSY_RETRIES: usize = 5;
const SETTLE_BUSY_BASE_DELAY: Duration = Duration::from_millis(200);

/// Delivery messages; workers run concurrently across tasks
pub enum CallbackMsg {
    /// Start or join the one ordered origin inbox worker for this task
    DispatchInbox { id: TaskId },
    /// Start a worker for each task with an unsettled event
    RetryInbox,
    /// One inbox worker ended; check for a receive that raced with its exit
    InboxFinished { id: TaskId, completed: bool },
    /// Claim one T3 wake before a worker starts the blocking wake
    ClaimWake {
        /// Origin thread to wake
        thread: ThreadId,
        /// Whether the wake is allowed now
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// A settled callback had a failed T3 wake and needs a push notice
    WakeFailed {
        /// Origin thread that could not be woken
        thread: ThreadId,
        /// Callback event for this origin thread
        event: TaskEvent,
        /// Whether delivery waits for Claude or Codex queue accepted the event
        failure: WakeFailure,
    },
    /// Clear the alert after the event reaches its origin thread
    Delivered {
        /// Origin thread that received an event
        thread: ThreadId,
    },
    #[cfg(test)]
    /// Read the actor-owned alert state in tests
    InspectAlert {
        /// Origin thread to inspect
        thread: ThreadId,
        /// Whether the thread is alerted
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    #[cfg(test)]
    /// Panic in the handler, as a bug would
    Crash,
}

/// Wake failure that needs a user notice
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeFailure {
    /// The Claude event still waits for its session
    Waiting {
        /// Why T3 did not wake the session
        reason: String,
    },
    /// Codex queue accepted the event after T3 could not wake its thread
    CodexQueued {
        /// Why T3 did not wake the thread
        reason: String,
    },
    /// Delivery gave up and the event went only to the fallback log
    Undelivered {
        /// Final delivery error
        reason: String,
    },
}

/// Startup args
pub struct CallbackArgs {
    /// Store actor
    pub(crate) store: ActorRef<StoreMsg>,
    /// State dir for fallback log
    pub home: Home,
    /// Optional push sender
    pub notifier: Option<Arc<Notifier>>,
    /// Name shown in waiting-thread notices
    pub machine_name: String,
    /// Claude Code session registry to watch, usually `~/.claude/sessions`
    ///
    /// A new or changed entry retries waiting events at once instead of at the
    /// next periodic scan
    pub claude_sessions: Option<PathBuf>,
    /// Connected `homebased wait` streams that take events in place of normal delivery
    pub waiters: WaiterRegistry,
    /// Where inbox events reach their threads
    pub(crate) door: ThreadDoor,
}

/// Where an origin inbox attempt reaches its thread
///
/// The daemon always uses [`ThreadDoor::Agents`]. A simulation stands a
/// seeded thread in its place, so the inbox's ordering, budget, and
/// settlement run against faults no real agent produces on demand
#[derive(Clone)]
pub(crate) enum ThreadDoor {
    /// The thread's own agent, through Claude, Codex, or T3
    Agents,
    /// A simulated thread
    #[cfg(test)]
    Simulated(Arc<dyn sim::SimulatedThread>),
}

impl ThreadDoor {
    /// Make one reserved attempt at the thread, also returning the Claude
    /// registry baseline when it targeted a Claude session
    async fn attempt(
        &self,
        attempt: OriginAttempt,
        callback: &ActorRef<CallbackMsg>,
        claude_sessions: Option<PathBuf>,
    ) -> Result<(AttemptOutcome, Option<Option<RegistrySnapshot>>), AppError> {
        match self {
            Self::Agents => attempt.run_with_claude(callback, claude_sessions).await,
            #[cfg(test)]
            Self::Simulated(thread) => thread
                .knock(attempt.thread, attempt.line)
                .await
                .map(|outcome| (outcome, None)),
        }
    }
}

/// Bounded in-memory wake throttle and alert-deduplication tables
#[derive(Default)]
struct WakeMemory {
    wake_times: HashMap<ThreadId, Instant>,
    alerted_threads: HashMap<ThreadId, Instant>,
}

impl WakeMemory {
    fn prune_at(&mut self, now: Instant) {
        self.wake_times
            .retain(|_, last| now.saturating_duration_since(*last) < T3_WAKE_INTERVAL);
        self.alerted_threads
            .retain(|_, alerted| now.saturating_duration_since(*alerted) < ALERT_TTL);
    }

    fn claim_wake_at(&mut self, thread: ThreadId, now: Instant) -> bool {
        self.prune_at(now);
        if self.wake_times.contains_key(&thread) {
            return false;
        }
        self.wake_times.insert(thread, now);
        true
    }

    fn record_alert_at(&mut self, thread: ThreadId, failure: &WakeFailure, now: Instant) -> bool {
        self.prune_at(now);
        let already_alerted = self.alerted_threads.contains_key(&thread);
        // a final failure always alerts, even after an earlier waiting alert
        if already_alerted && !matches!(failure, WakeFailure::Undelivered { .. }) {
            return false;
        }
        if !already_alerted
            && self.alerted_threads.len() >= ALERTED_THREADS_CAP
            && let Some(oldest) = self
                .alerted_threads
                .iter()
                .min_by_key(|(_, at)| **at)
                .map(|(id, _)| *id)
        {
            self.alerted_threads.remove(&oldest);
        }
        self.alerted_threads.insert(thread, now);
        true
    }

    fn clear_alert(&mut self, thread: &ThreadId) {
        self.alerted_threads.remove(thread);
    }

    #[cfg(test)]
    fn is_alerted_at(&self, thread: &ThreadId, now: Instant) -> bool {
        self.alerted_threads
            .get(thread)
            .is_some_and(|at| now.saturating_duration_since(*at) < ALERT_TTL)
    }
}

/// Shared state of the Claude session registry watcher
#[derive(Default)]
struct ClaudeWatchState {
    waiting: HashSet<TaskId>,
    /// Incremented whenever a waiting task publishes a pre-lookup baseline
    generation: u64,
    /// Intersected pre-lookup baselines not yet consumed by `watch_claude_sessions`
    pending_baseline: Option<RegistrySnapshot>,
}

/// Shared gate enabling `watch_claude_sessions` only while Claude inbox items wait
#[derive(Clone)]
struct ClaudeWatchControl {
    sessions: PathBuf,
    // a watch rather than a lock, matching the rest of the daemon
    state: watch::Sender<ClaudeWatchState>,
}

impl ClaudeWatchControl {
    fn new(sessions: PathBuf) -> (Self, watch::Receiver<ClaudeWatchState>) {
        let (state, rx) = watch::channel(ClaudeWatchState::default());
        (Self { sessions, state }, rx)
    }

    fn sessions_path(&self) -> &Path {
        &self.sessions
    }

    fn mark_waiting(&self, id: TaskId, baseline: Option<RegistrySnapshot>) {
        self.state.send_modify(|state| {
            state.waiting.insert(id);
            state.generation = state.generation.wrapping_add(1);
            // intersect concurrent baselines published before the watcher wakes so
            // a later worker's newer snapshot cannot hide an earlier worker's restart
            match (&mut state.pending_baseline, baseline) {
                (Some(existing), Some(next)) => {
                    existing.retain(|name, modified| next.get(name) == Some(modified));
                }
                (slot, Some(next)) => *slot = Some(next),
                (_, None) => {}
            }
        });
    }

    fn take_baseline(&self) -> Option<RegistrySnapshot> {
        let mut taken = None;
        self.state.send_if_modified(|state| {
            taken = state.pending_baseline.take();
            // consuming the baseline does not need to notify subscribers again
            false
        });
        taken
    }

    fn clear(&self, id: TaskId) {
        self.state.send_if_modified(|state| {
            if !state.waiting.remove(&id) {
                return false;
            }
            if state.waiting.is_empty() {
                state.pending_baseline = None;
                return true;
            }
            false
        });
    }

    fn retain(&self, pending: &HashSet<TaskId>) {
        self.state.send_if_modified(|state| {
            let was_active = !state.waiting.is_empty();
            state.waiting.retain(|id| pending.contains(id));
            let active = !state.waiting.is_empty();
            if !active {
                state.pending_baseline = None;
            }
            was_active != active
        });
    }
}

/// Holds store ref, home, and retry state
pub struct CallbackState {
    store: ActorRef<StoreMsg>,
    home: Home,
    notifier: Option<Arc<Notifier>>,
    machine_name: String,
    memory: WakeMemory,
    /// Each task's running inbox worker, which dies with this actor
    active_inbox: InboxWorkers,
    waiters: WaiterRegistry,
    door: ThreadDoor,
    claude_watch: Option<ClaudeWatchControl>,
    registry_watch: Option<tokio::task::JoinHandle<()>>,
}

impl CallbackState {
    fn claim_wake(&mut self, thread: ThreadId) -> bool {
        self.memory.claim_wake_at(thread, Instant::now())
    }

    fn alert_after_failed_wake(
        &mut self,
        thread: ThreadId,
        event: TaskEvent,
        failure: WakeFailure,
    ) {
        if !self
            .memory
            .record_alert_at(thread, &failure, Instant::now())
        {
            return;
        }
        let Some(notifier) = self.notifier.clone() else {
            return;
        };
        let EventPayload::Callback { event, .. } = event.payload else {
            return;
        };
        let machine_name = self.machine_name.clone();
        // thread titles read transcripts and ntfy runs curl; both block
        tokio::task::spawn_blocking(move || {
            let title = TitleSources::from_env()
                .and_then(|sources| sources.titles(&[thread]).into_iter().next().flatten())
                .unwrap_or_else(|| thread.to_string());
            let notice = wake_failure_notice(&title, &event, &machine_name, &failure);
            if let Err(error) = notifier.send(&notice) {
                warn!(%thread, "origin-thread push failed: {error}");
            }
        });
    }
}

fn wake_failure_notice(
    title: &str,
    event: &HomebasedEvent,
    machine_name: &str,
    failure: &WakeFailure,
) -> Notice {
    let event_kind = event.event;
    let event_name = serde_json::to_value(event_kind)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{event_kind:?}"));
    let display_name = &event.name;
    let message = match failure {
        WakeFailure::Waiting { reason } => format!(
            "{display_name} ({event_name}) is waiting on {machine_name}: {reason}. Open the thread to receive it."
        ),
        WakeFailure::CodexQueued { reason } => format!(
            "{display_name} ({event_name}) is queued in Codex on {machine_name}: T3 could not wake the thread ({reason}). Open it to run the event."
        ),
        WakeFailure::Undelivered { reason } => format!(
            "{display_name} ({event_name}) was not delivered on {machine_name}: {reason}. It is in callback-fallback.log."
        ),
    };
    let title = match failure {
        WakeFailure::Undelivered { .. } => format!("Event not delivered: {title}"),
        WakeFailure::Waiting { .. } | WakeFailure::CodexQueued { .. } => {
            format!("Thread needs you: {title}")
        }
    };
    Notice {
        title,
        message,
        tags: vec!["hourglass".into()],
        priority: NoticePriority::High,
    }
}

/// Owns callback transport for the daemon
pub struct CallbackActor;

impl Actor for CallbackActor {
    type Msg = CallbackMsg;
    type State = CallbackState;
    type Arguments = CallbackArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        args: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        // the timer task ends on its own once this actor stops
        myself.send_interval(INBOX_RETRY_INTERVAL, || CallbackMsg::RetryInbox);
        let (claude_watch, registry_watch) = match args.claude_sessions {
            Some(sessions) => {
                let (control, rx) = ClaudeWatchControl::new(sessions.clone());
                let handle = tokio::spawn(watch_claude_sessions(
                    sessions,
                    myself.clone(),
                    control.clone(),
                    rx,
                    CLAUDE_REGISTRY_POLL,
                    CLAUDE_REGISTRY_SETTLE,
                ));
                (Some(control), Some(handle))
            }
            None => (None, None),
        };
        Ok(CallbackState {
            store: args.store,
            home: args.home,
            notifier: args.notifier,
            machine_name: args.machine_name,
            memory: WakeMemory::default(),
            active_inbox: InboxWorkers::default(),
            waiters: args.waiters,
            door: args.door,
            claude_watch,
            registry_watch,
        })
    }

    async fn post_stop(
        &self,
        _myself: ActorRef<Self::Msg>,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        if let Some(watch) = state.registry_watch.take() {
            watch.abort();
        }
        // a send under way settles before the actor ends, or the next daemon
        // would send the same event again
        state.active_inbox.stop().await;
        Ok(())
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        message: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match message {
            CallbackMsg::DispatchInbox { id } => start_inbox_worker(&myself, state, id).await,
            CallbackMsg::RetryInbox => {
                state.memory.prune_at(Instant::now());
                // a store timeout must not stop this actor; the next tick retries
                match call(&state.store, |reply| StoreMsg::PendingInboxTasks { reply }).await {
                    Ok(ids) => {
                        if let Some(watch) = &state.claude_watch {
                            let pending: HashSet<TaskId> = ids.iter().copied().collect();
                            watch.retain(&pending);
                        }
                        for id in ids {
                            start_inbox_worker(&myself, state, id).await;
                        }
                    }
                    Err(error) => warn!("origin inbox retry scan: {error}"),
                }
            }
            CallbackMsg::InboxFinished { id, completed } => {
                state.active_inbox.remove(id);
                if completed {
                    start_inbox_worker(&myself, state, id).await;
                }
            }
            CallbackMsg::ClaimWake { thread, reply } => {
                // skip claiming the 5-minute wake allowance if the caller already timed out
                if !reply.is_closed() {
                    send_reply(reply, Ok(state.claim_wake(thread)));
                }
            }
            CallbackMsg::WakeFailed {
                thread,
                event,
                failure,
            } => state.alert_after_failed_wake(thread, event, failure),
            CallbackMsg::Delivered { thread } => {
                state.memory.clear_alert(&thread);
            }
            #[cfg(test)]
            CallbackMsg::InspectAlert { thread, reply } => {
                send_reply(
                    reply,
                    Ok(state.memory.is_alerted_at(&thread, Instant::now())),
                );
            }
            #[cfg(test)]
            CallbackMsg::Crash => panic!("simulated callback actor crash"),
        }
        Ok(())
    }
}

/// Snapshot of `*.json` registry entries by file name and modification time
type RegistrySnapshot = HashMap<OsString, Option<SystemTime>>;

fn registry_snapshot(sessions: &Path) -> RegistrySnapshot {
    let Ok(entries) = std::fs::read_dir(sessions) else {
        return RegistrySnapshot::new();
    };
    entries
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "json")
        })
        .map(|entry| {
            let modified = entry.metadata().and_then(|meta| meta.modified()).ok();
            (entry.file_name(), modified)
        })
        .collect()
}

/// Retry waiting events when a Claude Code session registry entry appears or changes
///
/// Parks without polling while no unsettled Claude inbox items wait. The retry
/// only starts workers; each worker still resolves the live entry for its exact
/// session id and live PID
async fn watch_claude_sessions(
    sessions: PathBuf,
    callback: ActorRef<CallbackMsg>,
    control: ClaudeWatchControl,
    mut signal: watch::Receiver<ClaudeWatchState>,
    poll_interval: Duration,
    settle: Duration,
) {
    loop {
        let mut generation = match signal.wait_for(|state| !state.waiting.is_empty()).await {
            Ok(state) => state.generation,
            Err(_) => return,
        };
        let mut last = match control.take_baseline() {
            Some(snapshot) => snapshot,
            None => {
                let dir = sessions.clone();
                match tokio::task::spawn_blocking(move || registry_snapshot(&dir)).await {
                    Ok(snapshot) => snapshot,
                    Err(_) => continue,
                }
            }
        };
        let mut interval = tokio::time::interval(poll_interval);
        // consume the immediate first tick so we wait one poll interval
        interval.tick().await;
        loop {
            tokio::select! {
                changed = signal.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    let (active, next_generation) = {
                        let state = signal.borrow_and_update();
                        (!state.waiting.is_empty(), state.generation)
                    };
                    if !active {
                        break;
                    }
                    if next_generation != generation {
                        generation = next_generation;
                        if let Some(baseline) = control.take_baseline() {
                            // keep only entries identical in both views so neither an earlier
                            // waiting task's new session nor the new task's concurrent session
                            // can be hidden on the next poll
                            last.retain(|name, modified| baseline.get(name) == Some(modified));
                        }
                    }
                }
                _ = interval.tick() => {
                    let dir = sessions.clone();
                    let Ok(snapshot) =
                        tokio::task::spawn_blocking(move || registry_snapshot(&dir)).await
                    else {
                        continue;
                    };
                    let changed = snapshot
                        .iter()
                        .any(|(name, modified)| last.get(name) != Some(modified));
                    last = snapshot;
                    if !changed {
                        continue;
                    }
                    // let the new session settle unless all Claude items drained meanwhile
                    let settled = tokio::select! {
                        res = signal.wait_for(|state| state.waiting.is_empty()) => match res {
                            Ok(_) => false,
                            Err(_) => return,
                        },
                        () = tokio::time::sleep(settle) => true,
                    };
                    if !settled || signal.borrow().waiting.is_empty() {
                        break;
                    }
                    if callback.cast(CallbackMsg::RetryInbox).is_err() {
                        return;
                    }
                }
            }
        }
    }
}

/// Ensures `CallbackMsg::InboxFinished` always clears `active_inbox`, even if
/// the spawned inbox worker panics or is cancelled
struct InboxWorkerGuard {
    id: TaskId,
    myself: ActorRef<CallbackMsg>,
    completed: bool,
}

impl Drop for InboxWorkerGuard {
    fn drop(&mut self) {
        let _ = self.myself.cast(CallbackMsg::InboxFinished {
            id: self.id,
            completed: self.completed,
        });
    }
}

/// Start the task's inbox worker unless one runs or nothing is unsettled
///
/// A failed store read is logged; the periodic retry scan tries again
async fn start_inbox_worker(myself: &ActorRef<CallbackMsg>, state: &mut CallbackState, id: TaskId) {
    if state.active_inbox.contains(id) {
        return;
    }
    let first = match call(&state.store, |reply| StoreMsg::EarliestInbox { id, reply }).await {
        Ok(first) => first,
        Err(error) => {
            warn!(%id, "origin inbox read: {error}");
            return;
        }
    };
    if !first.is_some_and(|entry| entry.delivery.is_unsettled()) {
        if let Some(watch) = &state.claude_watch {
            watch.clear(id);
        }
        return;
    }
    let store = state.store.clone();
    let home = state.home.clone();
    let waiters = state.waiters.clone();
    let claude_watch = state.claude_watch.clone();
    let door = state.door.clone();
    let myself = myself.clone();
    let stop = state.active_inbox.stop_signal();
    let threads = state.active_inbox.threads.clone();
    let worker = tokio::spawn(async move {
        let mut guard = InboxWorkerGuard {
            id,
            myself: myself.clone(),
            completed: false,
        };
        let dispatched = dispatch_inbox_with_watch(InboxDrain {
            store,
            home,
            id,
            callback: myself,
            waiters,
            door,
            threads,
            claude_watch,
            stop,
        })
        .await;
        guard.completed = match dispatched {
            Ok(completed) => completed,
            Err(error) => {
                warn!(%id, "origin inbox dispatch: {error}");
                false
            }
        };
    });
    // the worker's finish is handled after this, so it is tracked first
    state.active_inbox.insert(id, worker);
}

/// The running inbox workers, at most one per task
///
/// A worker must not deliver for an actor that no longer tracks it, or a new
/// actor could start a second one for the same task. A graceful stop asks
/// each worker to stop before its next attempt and waits for it, so a send
/// under way still saves its result. A panic or kill skips `post_stop` and
/// drops the state at once, which aborts the workers wherever they are, as a
/// crash would; an event whose send was cut off goes out again
struct InboxWorkers {
    running: HashMap<TaskId, JoinHandle<()>>,
    threads: KeyedLocks<ThreadId>,
    stopping: watch::Sender<bool>,
}

impl Default for InboxWorkers {
    fn default() -> Self {
        Self {
            running: HashMap::new(),
            threads: KeyedLocks::default(),
            stopping: watch::Sender::new(false),
        }
    }
}

impl InboxWorkers {
    fn contains(&self, id: TaskId) -> bool {
        self.running.contains_key(&id)
    }

    fn insert(&mut self, id: TaskId, worker: JoinHandle<()>) {
        self.running.insert(id, worker);
    }

    /// Forget a finished worker
    fn remove(&mut self, id: TaskId) {
        self.running.remove(&id);
    }

    /// The signal a new worker stops on
    fn stop_signal(&self) -> InboxStop {
        InboxStop(self.stopping.subscribe())
    }

    /// Ask every worker to stop before its next attempt and wait until each has
    async fn stop(&mut self) {
        self.stopping.send_replace(true);
        // the handles stay tracked while awaited, so a kill that cancels this
        // wait still aborts the workers when the state drops
        for worker in self.running.values_mut() {
            // a worker that panicked has nothing left to settle
            let _ = worker.await;
        }
        self.running.clear();
    }
}

impl Drop for InboxWorkers {
    fn drop(&mut self) {
        for worker in self.running.values() {
            worker.abort();
        }
    }
}

/// Tells an inbox worker its actor is stopping
///
/// A worker checks it only where no attempt is under way: before reserving
/// one and while it waits to retry
struct InboxStop(watch::Receiver<bool>);

impl InboxStop {
    /// A signal that never fires, for a worker no actor owns
    #[cfg(test)]
    fn never() -> Self {
        Self(watch::channel(false).1)
    }

    fn requested(&self) -> bool {
        *self.0.borrow()
    }

    /// Wait until a stop is requested
    async fn wait(&mut self) {
        if self.0.wait_for(|stopping| *stopping).await.is_err() {
            // the actor's state is gone, so it can never ask
            std::future::pending::<()>().await;
        }
    }
}

/// Result of one reserved attempt, before settlement
pub(crate) enum AttemptOutcome {
    /// Settle the event with this outcome
    Settle(DeliveryOutcome),
    /// The blocked episode ended before any callback bytes were written
    Suppressed,
    /// A claimed T3 wake failed, so the event waits and the thread may need a push
    WakeFailed(String),
    /// The T3 wake failed, but `codex queue` accepted the event
    DeliveredWakeFailed(String),
}

impl AttemptOutcome {
    fn into_settlement(self) -> Option<(DeliveryOutcome, Option<WakeFailure>)> {
        Some(match self {
            Self::Suppressed => return None,
            Self::Settle(outcome) => (outcome, None),
            Self::WakeFailed(reason) => (
                DeliveryOutcome::Deferred(reason.clone()),
                Some(WakeFailure::Waiting { reason }),
            ),
            Self::DeliveredWakeFailed(reason) => (
                DeliveryOutcome::Delivered,
                Some(WakeFailure::CodexQueued { reason }),
            ),
        })
    }

    fn from_send(sent: Result<(), SendFailure>) -> Self {
        match sent {
            Ok(()) => Self::Settle(DeliveryOutcome::Delivered),
            Err(SendFailure::Suppressed) => Self::Suppressed,
            Err(SendFailure::Failed(message)) => Self::Settle(DeliveryOutcome::Retryable(message)),
            // a hold is expected, so it waits without a push alert
            Err(SendFailure::Held(reason)) => Self::Settle(DeliveryOutcome::Deferred(reason)),
        }
    }
}

/// How an attempt's result should update the Claude session registry watcher
enum ClaudeWatchUpdate {
    /// Attempt ended before checking the origin session; keep any existing watch
    Keep,
    /// Attempt targeted a Claude session; watch with this pre-lookup baseline
    Watch(Option<RegistrySnapshot>),
    /// Attempt targeted a non-Claude route (or pending T3 send); stop watching
    Clear,
}

/// Drain one task's inbox in sequence using only its saved origin route
///
/// Returns `false` when the worker stops before the inbox is drained, for
/// example because the earliest event waits for its origin thread
#[cfg(test)]
pub(crate) async fn dispatch_inbox(
    store: ActorRef<StoreMsg>,
    home: Home,
    id: TaskId,
    callback: ActorRef<CallbackMsg>,
    waiters: WaiterRegistry,
) -> Result<bool, AppError> {
    dispatch_inbox_with_watch(InboxDrain {
        store,
        home,
        id,
        callback,
        waiters,
        door: ThreadDoor::Agents,
        threads: KeyedLocks::default(),
        claude_watch: None,
        stop: InboxStop::never(),
    })
    .await
}

/// What one task's inbox worker drains the inbox with
struct InboxDrain {
    store: ActorRef<StoreMsg>,
    home: Home,
    id: TaskId,
    callback: ActorRef<CallbackMsg>,
    waiters: WaiterRegistry,
    door: ThreadDoor,
    threads: KeyedLocks<ThreadId>,
    claude_watch: Option<ClaudeWatchControl>,
    stop: InboxStop,
}

async fn dispatch_inbox_with_watch(drain: InboxDrain) -> Result<bool, AppError> {
    let InboxDrain {
        store,
        home,
        id,
        callback,
        waiters,
        door,
        threads,
        claude_watch,
        mut stop,
    } = drain;
    loop {
        let Some(entry) = call(&store, |reply| StoreMsg::EarliestInbox { id, reply }).await? else {
            if let Some(watch) = &claude_watch {
                watch.clear(id);
            }
            return Ok(true);
        };
        let (attempts, last_error) = match &entry.delivery {
            DeliveryState::PendingDelivery {
                attempts,
                last_error,
            } => (*attempts, last_error.clone()),
            DeliveryState::AwaitingThread {
                attempts, reason, ..
            } => (*attempts, Some(reason.clone())),
            _ => {
                if let Some(watch) = &claude_watch {
                    watch.clear(id);
                }
                return Ok(true);
            }
        };
        let seq = entry.event.seq;
        let route = call(&store, |reply| StoreMsg::OriginRoute { id, reply })
            .await?
            .ok_or(AppError::RouteNotFound { task: id })?;
        let callback_error = if attempts < 3 && !route.thread.is_detached() {
            match check_saved_callback(&route.callback) {
                Ok(()) => None,
                Err(error) => {
                    // only a plain Codex route needs the saved Codex binary
                    let context = route.callback.clone();
                    let thread = route.thread;
                    let needs_codex = run_blocking("origin callback check", move || {
                        matches!(
                            find_saved_inbox_origin(&context, thread),
                            Ok(OriginSession::Codex)
                        )
                    })
                    .await?;
                    needs_codex.then_some(error)
                }
            }
        } else {
            None
        };
        let mut claude_watch_update = ClaudeWatchUpdate::Keep;
        let mut reserved_delivery: Option<DeliveryState> = None;
        let outcome = if attempts >= 3 {
            AttemptOutcome::Settle(DeliveryOutcome::Permanent(last_error.unwrap_or_else(
                || "queue attempt budget exhausted after daemon restart".into(),
            )))
        } else if let Some(error) = callback_error {
            AttemptOutcome::Settle(DeliveryOutcome::Permanent(error))
        } else if let Err(error) = home.prepare_task(id) {
            AttemptOutcome::Settle(DeliveryOutcome::Permanent(format!(
                "prepare callback delivery lock: {error}"
            )))
        } else {
            let EventPayload::Callback { event, .. } = &entry.event.payload else {
                return Err(AppError::Internal {
                    message: "pending inbox event has no callback payload".into(),
                });
            };
            let class = EventClass::task(event.event);
            let base_line = entry
                .event
                .callback_message_line()?
                .ok_or(AppError::Internal {
                    message: "pending inbox event has no callback payload".into(),
                })?;
            // tasks can share a thread. Wait before spending an attempt so a
            // stop can still cancel the wait without charging the inbox
            let _turn = if route.thread.is_detached() {
                None
            } else {
                tokio::select! {
                    () = stop.wait() => return Ok(false),
                    turn = threads.lock(route.thread) => Some(turn),
                }
            };
            // once reserved, the attempt runs through settlement even if the
            // actor stops, so a send that reached the thread is never left pending
            if stop.requested() {
                return Ok(false);
            }
            let Some(reserved) = call(&store, |reply| StoreMsg::ReserveInboxAttempt {
                id,
                seq,
                reply,
            })
            .await?
            else {
                return Ok(false);
            };
            reserved_delivery = Some(reserved.delivery.clone());
            // read sleep_hold after reserving so a HoldTask committed before the
            // reservation is always observed; any store read error before delivery
            // settles as Deferred via the shared settlement path below (refunding
            // the attempt and writing fallback/notice if the wait limit expired)
            match sleep_hold(&store, route.thread, HoldTarget::Task(id)).await {
                Err(error) => AttemptOutcome::Settle(DeliveryOutcome::Deferred(format!(
                    "store error reading sleep hold before callback delivery: {error}"
                ))),
                Ok(hold) => {
                    let mut line = base_line;
                    if let Some(held) = hold.as_ref().and_then(|hold| hold.listed_on_final())
                        && class.is_final()
                    {
                        line = with_held_events(&line, held)?;
                    }
                    let holds_event = hold.as_ref().is_some_and(|hold| hold.holds(class));
                    // a connected `homebased wait` stream prints the line for the agent that
                    // armed it; waking the thread as well would wake the agent twice
                    if waiters.hand_off(route.thread, &entry.event, &line).await {
                        AttemptOutcome::Settle(DeliveryOutcome::Delivered)
                    } else if route.thread.is_detached() {
                        // no session can receive it; the inbox keeps the event for inspection
                        AttemptOutcome::Settle(DeliveryOutcome::Delivered)
                    } else if holds_event {
                        // the sleeping thread reads it on the final event instead
                        hold_inbox_with_busy_retry(&store, id, seq, &reserved.delivery).await?;
                        continue;
                    } else {
                        match resumption(&store, route.thread).await {
                            Err(error) => {
                                AttemptOutcome::Settle(DeliveryOutcome::Deferred(format!(
                                    "store error reading thread resumption before callback delivery: {error}"
                                )))
                            }
                            Ok(resumption) => {
                                let paths = home.task_paths(id);
                                let pending = PendingT3Send::new(
                                    paths.dir.join(format!("t3-pending-{}", seq.get())),
                                );
                                let attempt = OriginAttempt {
                                    context: route.callback.clone(),
                                    thread: route.thread,
                                    line,
                                    paths: CallbackPaths {
                                        callback_log: paths.callback_log,
                                        delivery_lock: paths.delivery_lock,
                                    },
                                    pending,
                                    before_send: None,
                                    resumption,
                                    active_turn: EventClass::task_active_turn(event.event),
                                };
                                let sessions = claude_watch
                                    .as_ref()
                                    .map(|watch| watch.sessions_path().to_path_buf());
                                match door.attempt(attempt, &callback, sessions).await {
                                    Ok((outcome, wait_baseline)) => {
                                        claude_watch_update = match wait_baseline {
                                            Some(baseline) => ClaudeWatchUpdate::Watch(baseline),
                                            None => ClaudeWatchUpdate::Clear,
                                        };
                                        outcome
                                    }
                                    // refund the reserved attempt when local daemon actors timed
                                    // out rather than letting the attempt leak out of the budget
                                    Err(AppError::DaemonBusy) => {
                                        AttemptOutcome::Settle(DeliveryOutcome::Deferred(
                                            "daemon busy during callback delivery; retrying".into(),
                                        ))
                                    }
                                    Err(error) => return Err(error),
                                }
                            }
                        }
                    }
                }
            }
        };
        let (outcome, failed_wake) =
            outcome
                .into_settlement()
                .ok_or_else(|| AppError::Internal {
                    message: "an ordinary task callback cannot be suppressed".into(),
                })?;
        let settled =
            settle_inbox_with_busy_retry(&store, id, seq, outcome, reserved_delivery.as_ref())
                .await?;
        match &settled.delivery {
            DeliveryState::DeliveryFailed { last_error, .. } => {
                let line = settled
                    .event
                    .callback_message_line()?
                    .ok_or(AppError::Internal {
                        message: "failed inbox event has no callback payload".into(),
                    })?;
                if let Err(error) = append_fallback(&home.fallback_log_path(), &line, last_error) {
                    warn!(%id, seq = seq.get(), "origin callback fallback log: {error}");
                }
                warn!(%id, seq = seq.get(), "origin callback not delivered: {last_error}");
                let _ = callback.cast(CallbackMsg::WakeFailed {
                    thread: route.thread,
                    event: settled.event.clone(),
                    failure: WakeFailure::Undelivered {
                        reason: last_error.clone(),
                    },
                });
            }
            DeliveryState::Delivered { .. } => {
                if let Some(failure @ WakeFailure::CodexQueued { .. }) = failed_wake {
                    let _ = callback.cast(CallbackMsg::WakeFailed {
                        thread: route.thread,
                        event: settled.event,
                        failure,
                    });
                } else {
                    let _ = callback.cast(CallbackMsg::Delivered {
                        thread: route.thread,
                    });
                }
            }
            DeliveryState::AwaitingThread { .. } => {
                if let Some(watch) = &claude_watch {
                    match claude_watch_update {
                        ClaudeWatchUpdate::Keep => {}
                        ClaudeWatchUpdate::Watch(baseline) => watch.mark_waiting(id, baseline),
                        ClaudeWatchUpdate::Clear => watch.clear(id),
                    }
                }
                if let Some(failure @ WakeFailure::Waiting { .. }) = failed_wake {
                    let _ = callback.cast(CallbackMsg::WakeFailed {
                        thread: route.thread,
                        event: settled.event,
                        failure,
                    });
                }
                // the retry timer picks this task up again
                return Ok(false);
            }
            DeliveryState::PendingDelivery { .. } => {
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_millis(200 * u64::from(attempts + 1))) => {}
                    () = stop.wait() => return Ok(false),
                }
            }
            // only a hold settles an event as held, and it never sends one
            DeliveryState::NotRequired | DeliveryState::Held { .. } => {}
        }
    }
}

/// Retry `SettleInboxAttempt` across transient `DaemonBusy` store timeouts so a
/// completed delivery attempt does not abandon its reservation or double-apply
/// a settlement that already committed after the call timed out
async fn settle_inbox_with_busy_retry(
    store: &ActorRef<StoreMsg>,
    id: TaskId,
    seq: std::num::NonZeroU64,
    outcome: DeliveryOutcome,
    reserved_delivery: Option<&DeliveryState>,
) -> Result<InboxEvent, AppError> {
    settle_inbox_with_busy_retry_delay(
        store,
        id,
        seq,
        outcome,
        reserved_delivery,
        SETTLE_BUSY_RETRIES,
        SETTLE_BUSY_BASE_DELAY,
    )
    .await
}

fn clone_delivery_outcome(outcome: &DeliveryOutcome) -> DeliveryOutcome {
    match outcome {
        DeliveryOutcome::Delivered => DeliveryOutcome::Delivered,
        DeliveryOutcome::Deferred(reason) => DeliveryOutcome::Deferred(reason.clone()),
        DeliveryOutcome::Retryable(error) => DeliveryOutcome::Retryable(error.clone()),
        DeliveryOutcome::Permanent(error) => DeliveryOutcome::Permanent(error.clone()),
    }
}

async fn settle_inbox_with_busy_retry_delay(
    store: &ActorRef<StoreMsg>,
    id: TaskId,
    seq: std::num::NonZeroU64,
    outcome: DeliveryOutcome,
    reserved_delivery: Option<&DeliveryState>,
    max_retries: usize,
    base_delay: Duration,
) -> Result<InboxEvent, AppError> {
    let mut attempt = 0;
    loop {
        match call(store, |reply| StoreMsg::SettleInboxAttempt {
            id,
            seq,
            outcome: clone_delivery_outcome(&outcome),
            reply,
        })
        .await
        {
            Ok(settled) => return Ok(settled),
            Err(AppError::DaemonBusy) if attempt < max_retries => {
                // never send a second settlement write until a store read confirms
                // the first timed-out write did not commit (avoids double-refunding
                // Deferred or failing on an already-settled terminal event)
                if let Some(committed) = wait_until_settlement_state_known(
                    store,
                    id,
                    seq,
                    reserved_delivery,
                    &mut attempt,
                    max_retries,
                    base_delay,
                )
                .await?
                {
                    return Ok(committed);
                }
            }
            // if a prior timed-out write committed right between our read and retry,
            // recover the committed row so fallback logs and notices still run
            Err(error @ AppError::Usage { .. }) => {
                if let Ok(Some(committed)) =
                    find_committed_settlement(store, id, seq, reserved_delivery).await
                {
                    return Ok(committed);
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    }
}

/// Retry `HoldInboxEvent` across transient `DaemonBusy` timeouts without
/// leaking the reserved attempt
async fn hold_inbox_with_busy_retry(
    store: &ActorRef<StoreMsg>,
    id: TaskId,
    seq: std::num::NonZeroU64,
    reserved_delivery: &DeliveryState,
) -> Result<(), AppError> {
    let mut attempt = 0;
    loop {
        match call(store, |reply| StoreMsg::HoldInboxEvent { id, seq, reply }).await {
            Ok(_) => return Ok(()),
            Err(AppError::DaemonBusy) if attempt < SETTLE_BUSY_RETRIES => {
                if wait_until_settlement_state_known(
                    store,
                    id,
                    seq,
                    Some(reserved_delivery),
                    &mut attempt,
                    SETTLE_BUSY_RETRIES,
                    SETTLE_BUSY_BASE_DELAY,
                )
                .await?
                .is_some()
                {
                    return Ok(());
                }
            }
            Err(error @ AppError::Usage { .. }) => {
                if let Ok(Some(_)) =
                    find_committed_settlement(store, id, seq, Some(reserved_delivery)).await
                {
                    return Ok(());
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    }
}

/// Poll `InboundEvents` after a `DaemonBusy` settlement until we either observe
/// that the write committed (`Ok(Some(entry))`) or affirmatively confirm the
/// row is still in `reserved_delivery` (`Ok(None)`), never retrying the write
/// blindly across repeated read timeouts
async fn wait_until_settlement_state_known(
    store: &ActorRef<StoreMsg>,
    id: TaskId,
    seq: std::num::NonZeroU64,
    reserved_delivery: Option<&DeliveryState>,
    attempt: &mut usize,
    max_retries: usize,
    base_delay: Duration,
) -> Result<Option<InboxEvent>, AppError> {
    while *attempt < max_retries {
        *attempt += 1;
        let delay = base_delay.saturating_mul(u32::try_from(*attempt).unwrap_or(u32::MAX));
        warn!(
            %id,
            seq = seq.get(),
            attempt = *attempt,
            "store busy while settling callback delivery; checking state before retry"
        );
        tokio::time::sleep(delay).await;
        match find_committed_settlement(store, id, seq, reserved_delivery).await {
            Ok(Some(committed)) => return Ok(Some(committed)),
            Ok(None) => return Ok(None),
            Err(AppError::DaemonBusy) => continue,
            Err(error) => return Err(error),
        }
    }
    Err(AppError::DaemonBusy)
}

/// Return the stored inbox entry if a timed-out settlement already committed
/// on the store thread (distinguished by `delivery` moving off `reserved`), or
/// `Ok(None)` only when the store affirmatively confirms the row is unchanged
async fn find_committed_settlement(
    store: &ActorRef<StoreMsg>,
    id: TaskId,
    seq: std::num::NonZeroU64,
    reserved_delivery: Option<&DeliveryState>,
) -> Result<Option<InboxEvent>, AppError> {
    let events = call(store, |reply| StoreMsg::InboundEvents { id, reply }).await?;
    let Some(entry) = events.into_iter().find(|entry| entry.event.seq == seq) else {
        return Ok(None);
    };
    let changed = match reserved_delivery {
        Some(reserved) => &entry.delivery != reserved,
        None => !entry.delivery.is_unsettled(),
    };
    Ok(changed.then_some(entry))
}

/// The hold on `target`, unless its thread is detached and cannot sleep
pub(crate) async fn sleep_hold(
    store: &ActorRef<StoreMsg>,
    thread: ThreadId,
    target: HoldTarget,
) -> Result<Option<SleepHold>, AppError> {
    if thread.is_detached() {
        return Ok(None);
    }
    call(store, |reply| StoreMsg::SleepHold { target, reply }).await
}

/// How sure it is that `thread` runs again: certain while a sleep holds
/// work for it
pub(crate) async fn resumption(
    store: &ActorRef<StoreMsg>,
    thread: ThreadId,
) -> Result<Resumption, AppError> {
    if thread.is_detached() {
        return Ok(Resumption::Likely);
    }
    let sleeps = call(store, |reply| StoreMsg::ThreadSleeps { thread, reply }).await?;
    Ok(Resumption::of(sleeps))
}

/// `line` with the progress events a sleep held, so the final event says
/// what happened while the thread slept
pub(crate) fn with_held_events(line: &str, held: &[HeldEvent]) -> Result<String, AppError> {
    let json = line
        .strip_prefix("HOMEBASED_EVENT ")
        .ok_or_else(|| AppError::Internal {
            message: "callback line is not a HOMEBASED_EVENT".into(),
        })?;
    let mut payload: serde_json::Value = serde_json::from_str(json)?;
    payload["held_events"] = serde_json::to_value(held)?;
    Ok(format!("HOMEBASED_EVENT {payload}"))
}

/// Callback evidence independent of task or job identity
struct CallbackPaths {
    callback_log: PathBuf,
    delivery_lock: PathBuf,
}

/// The `HOMEBASED_EVENT` line of one job event, as its origin thread receives it
///
/// Normal delivery and a `homebased wait` stream both send this line, so an
/// agent reads the same event whichever path carried it
pub(crate) fn job_event_line(
    route: &crate::queue::delivery::JobRoute,
    event: &crate::queue::JobEvent,
) -> Result<String, AppError> {
    let mut payload = serde_json::to_value(event)?;
    payload["api_version"] = serde_json::json!(crate::domain::API_VERSION);
    payload["thread"] = serde_json::json!(route.thread);
    payload["name"] = serde_json::json!(route.spec.name);
    payload["machine"] = serde_json::json!(route.authority);
    // blocked and never-started jobs have no run; explicit nulls keep the envelope stable
    payload["resource"] = serde_json::json!(event.run.map(|run| run.resource));
    payload["resource_name"] = serde_json::json!(event.resource_name);
    payload["resource_label"] = serde_json::json!(event.resource_label);
    payload["task"] = serde_json::json!(event.run.map(|run| run.task));
    payload["run_number"] = serde_json::json!(event.run.map(|run| run.run_number));
    payload["step"] = serde_json::json!(event.run.map(|run| run.step));
    // one readable line per attempt, derived from the stored summary, so a
    // repeated delivery renders the same text
    if let Some(summaries) = payload
        .get_mut("gpu_summaries")
        .and_then(serde_json::Value::as_array_mut)
    {
        for (value, summary) in summaries.iter_mut().zip(&event.gpu_summaries) {
            value["brief"] = serde_json::json!(summary.brief());
        }
    }
    // the guard's reason, with what to do instead, in words the thread can act on
    if let (Some(trip), Some(value)) = (&event.lease_idle, payload.get_mut("lease_idle")) {
        value["reason"] = serde_json::json!(trip.reason());
    }
    Ok(format!(
        "HOMEBASED_EVENT {}",
        serde_json::to_string(&payload)?
    ))
}

/// Deliver one job event through the same Claude, Codex, and T3 routing as task events
///
/// Returns `None` only when a blocked or GPU idle notice ended before the callback write
pub(crate) async fn deliver_job_event(
    home: &Home,
    route: &crate::queue::delivery::JobRoute,
    line: String,
    event: &crate::queue::JobEvent,
    callback: &ActorRef<CallbackMsg>,
    send: JobSend,
) -> Result<Option<DeliveryOutcome>, AppError> {
    let dir = home.jobs_dir().join(route.job.to_string()).join("delivery");
    std::fs::create_dir_all(&dir)?;
    let attempt = OriginAttempt {
        context: route.callback.clone(),
        thread: route.thread,
        line,
        paths: CallbackPaths {
            callback_log: dir.join("callback.log"),
            delivery_lock: dir.join("delivery.lock"),
        },
        pending: PendingT3Send::new(dir.join(format!("t3-pending-{}", event.seq))),
        before_send: send
            .before_send
            .filter(|_| event.event.is_suppressible_notice()),
        resumption: send.resumption,
        active_turn: EventClass::job(event.event, event.gpu_idle.as_ref()).active_turn(),
    };
    let Some((outcome, _)) = attempt.run(callback).await?.into_settlement() else {
        return Ok(None);
    };
    if matches!(outcome, DeliveryOutcome::Delivered) {
        let _ = callback.cast(CallbackMsg::Delivered {
            thread: route.thread,
        });
    }
    Ok(Some(outcome))
}

/// Send one thread watch event to the watch's caller
///
/// `None` means a send check suppressed it, which a watch event never has
pub(crate) async fn deliver_watch_event(
    home: &Home,
    watch: &crate::thread_watch::ThreadWatch,
    event: &crate::thread_watch::WatchEvent,
    callback: &ActorRef<CallbackMsg>,
    resumption: Resumption,
) -> Result<Option<DeliveryOutcome>, AppError> {
    let dir = home
        .root()
        .join("watches")
        .join(watch.id.to_string())
        .join("delivery");
    std::fs::create_dir_all(&dir)?;
    let attempt = OriginAttempt {
        context: watch.callback.clone(),
        thread: watch.caller,
        line: event.line(),
        paths: CallbackPaths {
            callback_log: dir.join("callback.log"),
            delivery_lock: dir.join("delivery.lock"),
        },
        pending: PendingT3Send::new(dir.join(format!("t3-pending-{}", event.seq))),
        before_send: None,
        resumption,
        active_turn: event.active_turn(),
    };
    let Some((outcome, _)) = attempt.run(callback).await?.into_settlement() else {
        return Ok(None);
    };
    if matches!(outcome, DeliveryOutcome::Delivered) {
        let _ = callback.cast(CallbackMsg::Delivered {
            thread: watch.caller,
        });
    }
    Ok(Some(outcome))
}

/// Send a service's `SERVICE_EXITED` line to its owner
///
/// `None` means a send check suppressed it, which a service event never has
pub(crate) async fn deliver_service_event(
    home: &Home,
    service: crate::service::ServiceId,
    owned: &crate::service::Owned,
    line: String,
    callback: &ActorRef<CallbackMsg>,
    resumption: Resumption,
) -> Result<Option<DeliveryOutcome>, AppError> {
    let dir = home.service_paths(service).delivery;
    std::fs::create_dir_all(&dir)?;
    let attempt = OriginAttempt {
        context: owned.callback.clone(),
        thread: owned.owner,
        line,
        paths: CallbackPaths {
            callback_log: dir.join("callback.log"),
            delivery_lock: dir.join("delivery.lock"),
        },
        // a service sends one event, so one pending file covers it
        pending: PendingT3Send::new(dir.join("t3-pending")),
        before_send: None,
        resumption,
        // the owner may be using the service in the turn it runs now
        active_turn: ActiveTurn::Steer,
    };
    let Some((outcome, _)) = attempt.run(callback).await?.into_settlement() else {
        return Ok(None);
    };
    if matches!(outcome, DeliveryOutcome::Delivered) {
        let _ = callback.cast(CallbackMsg::Delivered {
            thread: owned.owner,
        });
    }
    Ok(Some(outcome))
}

/// How one job event is sent, besides its line
pub(crate) struct JobSend {
    /// Recheck of a blocked or GPU idle notice under the delivery lock
    pub(crate) before_send: Option<SendCheck>,
    /// How sure it is that the job's thread runs again
    pub(crate) resumption: Resumption,
}

/// One reserved attempt on a saved origin route
struct OriginAttempt {
    context: CallbackContext,
    thread: ThreadId,
    line: String,
    paths: CallbackPaths,
    pending: PendingT3Send,
    before_send: Option<SendCheck>,
    resumption: Resumption,
    active_turn: ActiveTurn,
}

impl OriginAttempt {
    fn gate(&self) -> SendGate<'_> {
        SendGate {
            path: &self.paths.delivery_lock,
            check: self.before_send.as_ref(),
            hold: true,
            resumption: self.resumption,
            active_turn: self.active_turn,
        }
    }

    async fn run(self, callback: &ActorRef<CallbackMsg>) -> Result<AttemptOutcome, AppError> {
        let (outcome, _) = self.run_with_claude(callback, None).await?;
        Ok(outcome)
    }

    /// Run one delivery attempt, also returning a Claude registry baseline when
    /// the attempt targeted a Claude session (or hit a blocked pending T3 send)
    async fn run_with_claude(
        self,
        callback: &ActorRef<CallbackMsg>,
        claude_sessions: Option<PathBuf>,
    ) -> Result<(AttemptOutcome, Option<Option<RegistrySnapshot>>), AppError> {
        let (attempt, retry) = run_blocking("pending T3 retry", move || {
            let retry = retry_pending_t3(
                &self.context,
                self.thread,
                &self.line,
                &self.paths.callback_log,
                &self.pending,
                self.gate(),
            );
            (self, retry)
        })
        .await?;
        let retry = match retry {
            Ok(retry) => retry,
            Err(error) => return Ok((AttemptOutcome::from_send(Err(error)), None)),
        };
        match retry {
            Some(PendingRetry::Delivered) => {
                Ok((AttemptOutcome::Settle(DeliveryOutcome::Delivered), None))
            }
            Some(PendingRetry::Uncertain(reason)) => Ok((
                AttemptOutcome::Settle(DeliveryOutcome::Retryable(reason)),
                None,
            )),
            Some(PendingRetry::Blocked(reason)) => {
                // a pending T3 send retries only through T3, never `~/.claude/sessions`
                Ok((AttemptOutcome::WakeFailed(reason), None))
            }
            None => attempt.route(callback, claude_sessions).await,
        }
    }

    async fn route(
        self,
        callback: &ActorRef<CallbackMsg>,
        claude_sessions: Option<PathBuf>,
    ) -> Result<(AttemptOutcome, Option<Option<RegistrySnapshot>>), AppError> {
        let lookup = self.context.clone();
        let thread = self.thread;
        let (before_lookup, origin) = run_blocking("origin callback lookup", move || {
            // snapshot before lookup so a Claude session written concurrently
            // with or right after lookup is still detected on the first poll
            let before = claude_sessions.as_deref().map(registry_snapshot);
            let origin = find_saved_inbox_origin(&lookup, thread);
            (before, origin)
        })
        .await?;
        let claude_wait = matches!(
            origin,
            Ok(OriginSession::Reachable(_) | OriginSession::T3Claude(_) | OriginSession::Stopped)
        )
        .then_some(before_lookup);
        let outcome = match origin {
            Ok(OriginSession::Reachable(origin)) => self.send(origin).await?,
            Ok(OriginSession::T3Claude(origin)) => self.send_t3_claude(origin).await?,
            Ok(OriginSession::Stopped) => self.wake(callback).await?,
            Ok(OriginSession::T3Antigravity) => self.wake_antigravity().await?,
            Ok(OriginSession::T3Cursor) => self.wake_cursor().await?,
            Ok(OriginSession::T3Codex) => self.wake_codex().await?,
            Ok(OriginSession::Codex) => self.send_codex(None).await?,
            Err(error) => AttemptOutcome::Settle(DeliveryOutcome::Retryable(error)),
        };
        Ok((outcome, claude_wait))
    }

    async fn send(self, origin: ReachableOrigin) -> Result<AttemptOutcome, AppError> {
        let sent = run_blocking("origin callback", move || {
            origin.send(
                self.thread,
                &self.line,
                &self.paths.callback_log,
                self.gate(),
            )
        })
        .await?;
        Ok(AttemptOutcome::from_send(sent))
    }

    async fn send_t3_claude(self, origin: ReachableOrigin) -> Result<AttemptOutcome, AppError> {
        let sent = run_blocking("T3 Claude send", move || {
            send_t3_claude(
                &self.context,
                self.thread,
                origin,
                &self.line,
                &self.paths.callback_log,
                self.gate(),
                &self.pending,
            )
        })
        .await?;
        Ok(AttemptOutcome::from_send(sent))
    }

    async fn send_codex(self, wake_failure: Option<String>) -> Result<AttemptOutcome, AppError> {
        // a gone cwd or Codex binary never comes back by retrying, unless T3,
        // which needs neither, failed only for now
        if let Err(error) = check_saved_callback(&self.context) {
            return Ok(AttemptOutcome::Settle(match wake_failure {
                Some(reason) => DeliveryOutcome::Retryable(format!("{reason}; {error}")),
                None => DeliveryOutcome::Permanent(error),
            }));
        }
        let sent = run_blocking("origin callback", move || {
            send_codex_queue_attempt(
                &self.context,
                self.thread,
                &self.line,
                &self.paths.callback_log,
                self.gate(),
            )
        })
        .await?;
        Ok(match sent {
            Ok(()) => match wake_failure {
                Some(reason) => AttemptOutcome::DeliveredWakeFailed(reason),
                None => AttemptOutcome::Settle(DeliveryOutcome::Delivered),
            },
            Err(error) => AttemptOutcome::from_send(Err(error)),
        })
    }

    async fn wake_codex(self) -> Result<AttemptOutcome, AppError> {
        let (attempt, woken) = run_blocking("T3 Codex wake", move || {
            let woken = wake_codex_thread(
                &self.context,
                self.thread,
                &self.line,
                &self.paths.callback_log,
                &self.pending,
                self.gate(),
            );
            (self, woken)
        })
        .await?;
        let woken = match woken {
            Ok(woken) => woken,
            Err(error) => return Ok(AttemptOutcome::from_send(Err(error))),
        };
        match woken {
            Ok(()) => Ok(AttemptOutcome::Settle(DeliveryOutcome::Delivered)),
            // `codex queue` could deliver a second copy of a turn T3 already started
            Err(CodexWakeError::Uncertain(reason)) => {
                Ok(AttemptOutcome::Settle(DeliveryOutcome::Retryable(reason)))
            }
            Err(CodexWakeError::NotStarted(reason)) => attempt.send_codex(Some(reason)).await,
        }
    }

    /// Send to a T3-owned Antigravity conversation through T3
    async fn wake_antigravity(self) -> Result<AttemptOutcome, AppError> {
        let thread = self.thread;
        let woken = run_blocking("T3 Antigravity wake", move || {
            wake_antigravity_thread(
                &self.context,
                thread,
                &self.line,
                &self.paths.callback_log,
                &self.pending,
                self.gate(),
            )
        })
        .await?;
        Ok(match woken {
            Ok(()) => AttemptOutcome::Settle(DeliveryOutcome::Delivered),
            Err(SendFailure::Suppressed) => AttemptOutcome::Suppressed,
            Err(SendFailure::Failed(reason)) => AttemptOutcome::WakeFailed(reason),
            Err(SendFailure::Held(reason)) => {
                AttemptOutcome::Settle(DeliveryOutcome::Deferred(reason))
            }
        })
    }

    /// Send to a T3-owned Cursor session through T3
    async fn wake_cursor(self) -> Result<AttemptOutcome, AppError> {
        let thread = self.thread;
        let woken = run_blocking("T3 Cursor wake", move || {
            wake_cursor_thread(
                &self.context,
                thread,
                &self.line,
                &self.paths.callback_log,
                &self.pending,
                self.gate(),
            )
        })
        .await?;
        Ok(match woken {
            Ok(()) => AttemptOutcome::Settle(DeliveryOutcome::Delivered),
            Err(SendFailure::Suppressed) => AttemptOutcome::Suppressed,
            Err(SendFailure::Failed(reason)) => AttemptOutcome::WakeFailed(reason),
            Err(SendFailure::Held(reason)) => {
                AttemptOutcome::Settle(DeliveryOutcome::Deferred(reason))
            }
        })
    }

    /// Wake a stopped Claude session through T3 unless another attempt woke it recently
    async fn wake(self, callback: &ActorRef<CallbackMsg>) -> Result<AttemptOutcome, AppError> {
        let thread = self.thread;
        let claimed = match call(callback, |reply| CallbackMsg::ClaimWake { thread, reply }).await {
            Ok(claimed) => claimed,
            Err(AppError::DaemonBusy) => false,
            Err(error) => return Err(error),
        };
        if !claimed {
            return Ok(AttemptOutcome::Settle(DeliveryOutcome::Deferred(format!(
                "Claude session {thread} is not running; T3 wake retried later"
            ))));
        }
        let woken = run_blocking("T3 wake", move || {
            wake_stopped_session(
                &self.context,
                thread,
                &self.line,
                &self.paths.callback_log,
                &self.pending,
                self.gate(),
            )
        })
        .await?;
        Ok(match woken {
            Ok(()) => AttemptOutcome::Settle(DeliveryOutcome::Delivered),
            Err(SendFailure::Suppressed) => AttemptOutcome::Suppressed,
            Err(SendFailure::Failed(reason)) => AttemptOutcome::WakeFailed(reason),
            Err(SendFailure::Held(reason)) => {
                AttemptOutcome::Settle(DeliveryOutcome::Deferred(reason))
            }
        })
    }
}

async fn run_blocking<T: Send + 'static>(
    label: &str,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, AppError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| AppError::Internal {
            message: format!("{label} join: {error}"),
        })
}

#[cfg(test)]
mod sim;

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use ractor::{Actor, ActorProcessingErr, ActorRef};
    use tempfile::tempdir;

    use super::{
        ALERT_TTL, ALERTED_THREADS_CAP, AttemptOutcome, CallbackMsg, ClaudeWatchControl,
        T3_WAKE_INTERVAL, WakeFailure, WakeMemory, registry_snapshot, watch_claude_sessions,
    };
    use crate::domain::{TaskId, ThreadId};
    use crate::events::DeliveryOutcome;

    struct RetryCounter(Arc<AtomicUsize>);

    impl Actor for RetryCounter {
        type Msg = CallbackMsg;
        type State = ();
        type Arguments = ();

        async fn pre_start(
            &self,
            _myself: ActorRef<Self::Msg>,
            (): (),
        ) -> Result<(), ActorProcessingErr> {
            Ok(())
        }

        async fn handle(
            &self,
            _myself: ActorRef<Self::Msg>,
            message: Self::Msg,
            _state: &mut (),
        ) -> Result<(), ActorProcessingErr> {
            if matches!(message, CallbackMsg::RetryInbox) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }
    }

    #[test]
    fn codex_queue_fallback_settles_as_delivered_with_a_wake_failure() {
        let result = AttemptOutcome::DeliveredWakeFailed("T3 is unavailable".into())
            .into_settlement()
            .unwrap();

        assert!(matches!(result.0, DeliveryOutcome::Delivered));
        assert!(matches!(
            result.1,
            Some(WakeFailure::CodexQueued { reason }) if reason == "T3 is unavailable"
        ));
    }

    #[test]
    fn wake_memory_prunes_expired_entries_and_caps_alerted_threads() {
        let mut memory = WakeMemory::default();
        let t0 = Instant::now();
        let thread_a = ThreadId(uuid::Uuid::now_v7());
        let thread_b = ThreadId(uuid::Uuid::now_v7());

        assert!(memory.claim_wake_at(thread_a, t0));
        assert!(!memory.claim_wake_at(thread_a, t0 + Duration::from_secs(60)));
        assert_eq!(memory.wake_times.len(), 1);

        // claiming another thread once the interval passed prunes the expired entry
        let after_wake = t0 + T3_WAKE_INTERVAL;
        assert!(memory.claim_wake_at(thread_b, after_wake));
        assert_eq!(memory.wake_times.len(), 1);
        assert!(!memory.wake_times.contains_key(&thread_a));
        assert!(memory.claim_wake_at(thread_a, after_wake));

        // alert deduplication holds until TTL expires, while Undelivered always alerts
        let waiting = WakeFailure::Waiting {
            reason: "stopped".into(),
        };
        let undelivered = WakeFailure::Undelivered {
            reason: "gave up".into(),
        };
        assert!(memory.record_alert_at(thread_a, &waiting, t0));
        assert!(!memory.record_alert_at(thread_a, &waiting, t0 + Duration::from_secs(60)));
        assert!(memory.record_alert_at(thread_a, &undelivered, t0 + Duration::from_secs(60)));
        assert!(memory.is_alerted_at(&thread_a, t0 + Duration::from_secs(60)));

        let expired = t0 + Duration::from_secs(60) + ALERT_TTL;
        assert!(!memory.is_alerted_at(&thread_a, expired));
        memory.prune_at(expired);
        assert!(memory.alerted_threads.is_empty());
        assert!(memory.record_alert_at(thread_a, &waiting, expired));

        // cap evicts the oldest alerted thread so dead threads cannot grow RAM forever
        let mut capped = WakeMemory::default();
        let mut first = None;
        for index in 0..ALERTED_THREADS_CAP {
            let thread = ThreadId(uuid::Uuid::now_v7());
            if first.is_none() {
                first = Some(thread);
            }
            assert!(capped.record_alert_at(
                thread,
                &waiting,
                t0 + Duration::from_millis(u64::try_from(index).unwrap())
            ));
        }
        assert_eq!(capped.alerted_threads.len(), ALERTED_THREADS_CAP);
        let newest = ThreadId(uuid::Uuid::now_v7());
        assert!(capped.record_alert_at(
            newest,
            &waiting,
            t0 + Duration::from_millis(u64::try_from(ALERTED_THREADS_CAP).unwrap())
        ));
        assert_eq!(capped.alerted_threads.len(), ALERTED_THREADS_CAP);
        assert!(!capped.alerted_threads.contains_key(&first.unwrap()));
        assert!(capped.alerted_threads.contains_key(&newest));
    }

    #[tokio::test]
    async fn watch_claude_sessions_stays_idle_when_empty_and_wakes_only_while_claude_items_wait() {
        let dir = tempdir().unwrap();
        let sessions = dir.path().join("sessions");
        fs::create_dir(&sessions).unwrap();

        let retries = Arc::new(AtomicUsize::new(0));
        let (actor, actor_handle) = Actor::spawn(None, RetryCounter(Arc::clone(&retries)), ())
            .await
            .unwrap();
        let (control, rx) = ClaudeWatchControl::new(sessions.clone());
        let watcher = tokio::spawn(watch_claude_sessions(
            sessions.clone(),
            actor.clone(),
            control.clone(),
            rx,
            Duration::from_millis(25),
            Duration::from_millis(10),
        ));

        // idle: registry changes must not trigger polling or retries
        fs::write(sessions.join("idle.json"), "{}").unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(retries.load(Ordering::SeqCst), 0);

        // Claude task enters waiting: watcher wakes and detects new session promptly
        let task_a = TaskId::new();
        let baseline = registry_snapshot(&sessions);
        control.mark_waiting(task_a, Some(baseline));
        fs::write(sessions.join("session-a.json"), "{}").unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while retries.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        // a session file written between baseline snapshot and mark_waiting is still caught
        let before = retries.load(Ordering::SeqCst);
        let task_b = TaskId::new();
        let race_baseline = registry_snapshot(&sessions);
        fs::write(sessions.join("session-b.json"), "{}").unwrap();
        control.mark_waiting(task_b, Some(race_baseline));
        tokio::time::timeout(Duration::from_secs(2), async {
            while retries.load(Ordering::SeqCst) <= before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        // a second task marking waiting with a newer snapshot must not hide
        // a session restart that already happened for an earlier waiting task
        let before_merge = retries.load(Ordering::SeqCst);
        fs::write(sessions.join("session-for-a.json"), "{}").unwrap();
        let task_c = TaskId::new();
        let newer_baseline = registry_snapshot(&sessions);
        control.mark_waiting(task_c, Some(newer_baseline));
        tokio::time::timeout(Duration::from_secs(2), async {
            while retries.load(Ordering::SeqCst) <= before_merge {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        // once all Claude tasks drain, the watcher parks again and stops polling
        control.clear(task_a);
        control.clear(task_b);
        control.clear(task_c);
        tokio::time::sleep(Duration::from_millis(60)).await;
        let drained = retries.load(Ordering::SeqCst);
        fs::write(sessions.join("after-drain.json"), "{}").unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(retries.load(Ordering::SeqCst), drained);

        // two workers publishing mark_waiting back-to-back while the watcher is
        // parked intersect their baselines so the earlier worker's session start
        // is not hidden by the later worker's newer snapshot
        let before_concurrent = retries.load(Ordering::SeqCst);
        let task_d = TaskId::new();
        let task_e = TaskId::new();
        let snap_d = registry_snapshot(&sessions);
        fs::write(sessions.join("session-for-d.json"), "{}").unwrap();
        let snap_e = registry_snapshot(&sessions);
        control.mark_waiting(task_d, Some(snap_d));
        control.mark_waiting(task_e, Some(snap_e));
        tokio::time::timeout(Duration::from_secs(2), async {
            while retries.load(Ordering::SeqCst) <= before_concurrent {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        control.clear(task_d);
        control.clear(task_e);

        watcher.abort();
        actor.stop(None);
        actor_handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn settle_busy_retry_recovers_from_transient_daemon_busy_and_commit_after_timeout() {
        use std::num::NonZeroU64;

        use crate::daemon::actors::StoreMsg;
        use crate::events::{DeliveryState, EventPayload, InboxEvent, TaskEvent};
        use crate::machine::MachineId;

        fn sample_inbox_event(id: TaskId, delivery: DeliveryState) -> InboxEvent {
            InboxEvent {
                event: TaskEvent {
                    task: id,
                    origin_machine: MachineId::new(),
                    execution_machine: MachineId::new(),
                    seq: NonZeroU64::new(1).unwrap(),
                    payload: EventPayload::State {
                        status: crate::domain::ProcessStatus::Succeeded,
                    },
                },
                delivery,
            }
        }

        /// Mock store that drops the first `SettleInboxAttempt` reply port to
        /// trigger `DaemonBusy`, optionally simulating a commit-after-timeout
        struct BusySettleStore {
            id: TaskId,
            commit_on_timeout: bool,
            timeout_first_read: bool,
            settle_calls: Arc<AtomicUsize>,
            read_calls: Arc<AtomicUsize>,
        }

        struct BusySettleState {
            delivery: DeliveryState,
        }

        impl Actor for BusySettleStore {
            type Msg = StoreMsg;
            type State = BusySettleState;
            type Arguments = DeliveryState;

            async fn pre_start(
                &self,
                _myself: ActorRef<Self::Msg>,
                initial: Self::Arguments,
            ) -> Result<Self::State, ActorProcessingErr> {
                Ok(BusySettleState { delivery: initial })
            }

            async fn handle(
                &self,
                _myself: ActorRef<Self::Msg>,
                message: Self::Msg,
                state: &mut Self::State,
            ) -> Result<(), ActorProcessingErr> {
                match message {
                    StoreMsg::SettleInboxAttempt { reply, .. } => {
                        let call_num = self.settle_calls.fetch_add(1, Ordering::SeqCst);
                        if call_num == 0 {
                            if self.commit_on_timeout {
                                state.delivery = DeliveryState::Delivered {
                                    attempts: 1,
                                    last_error: None,
                                };
                            }
                            // forget reply without sending until after CALL_TIMEOUT
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_secs(60)).await;
                                drop(reply);
                            });
                        } else {
                            state.delivery = DeliveryState::Delivered {
                                attempts: 1,
                                last_error: None,
                            };
                            let _ =
                                reply.send(Ok(sample_inbox_event(self.id, state.delivery.clone())));
                        }
                    }
                    StoreMsg::InboundEvents { reply, .. } => {
                        let read_num = self.read_calls.fetch_add(1, Ordering::SeqCst);
                        if self.timeout_first_read && read_num == 0 {
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_secs(60)).await;
                                drop(reply);
                            });
                        } else {
                            let _ = reply.send(Ok(vec![sample_inbox_event(
                                self.id,
                                state.delivery.clone(),
                            )]));
                        }
                    }
                    _ => {}
                }
                Ok(())
            }
        }

        // case 1: first settle times out without committing -> retry succeeds
        let id_a = TaskId::new();
        let reserved = DeliveryState::PendingDelivery {
            attempts: 1,
            last_error: None,
        };
        let calls_a = Arc::new(AtomicUsize::new(0));
        let (store_a, handle_a) = Actor::spawn(
            None,
            BusySettleStore {
                id: id_a,
                commit_on_timeout: false,
                timeout_first_read: false,
                settle_calls: Arc::clone(&calls_a),
                read_calls: Arc::new(AtomicUsize::new(0)),
            },
            reserved.clone(),
        )
        .await
        .unwrap();
        let settled_a = super::settle_inbox_with_busy_retry_delay(
            &store_a,
            id_a,
            NonZeroU64::new(1).unwrap(),
            DeliveryOutcome::Delivered,
            Some(&reserved),
            3,
            Duration::from_millis(10),
        )
        .await
        .unwrap();
        assert!(matches!(
            settled_a.delivery,
            DeliveryState::Delivered { attempts: 1, .. }
        ));
        assert_eq!(calls_a.load(Ordering::SeqCst), 2);
        store_a.stop(None);
        handle_a.await.unwrap();

        // case 2: first settle AND first InboundEvents read both time out after
        // the write committed -> never double-writes, recovers on next read
        let id_b = TaskId::new();
        let calls_b = Arc::new(AtomicUsize::new(0));
        let reads_b = Arc::new(AtomicUsize::new(0));
        let (store_b, handle_b) = Actor::spawn(
            None,
            BusySettleStore {
                id: id_b,
                commit_on_timeout: true,
                timeout_first_read: true,
                settle_calls: Arc::clone(&calls_b),
                read_calls: Arc::clone(&reads_b),
            },
            reserved.clone(),
        )
        .await
        .unwrap();
        let settled_b = super::settle_inbox_with_busy_retry_delay(
            &store_b,
            id_b,
            NonZeroU64::new(1).unwrap(),
            DeliveryOutcome::Delivered,
            Some(&reserved),
            3,
            Duration::from_millis(10),
        )
        .await
        .unwrap();
        assert!(matches!(
            settled_b.delivery,
            DeliveryState::Delivered { attempts: 1, .. }
        ));
        assert_eq!(calls_b.load(Ordering::SeqCst), 1);
        assert_eq!(reads_b.load(Ordering::SeqCst), 2);
        store_b.stop(None);
        handle_b.await.unwrap();
    }

    #[tokio::test]
    async fn dropped_claim_wake_does_not_consume_wake_allowance() {
        use ractor::RpcReplyPort;

        use super::{CallbackActor, CallbackArgs};
        use crate::daemon::actors::{StoreActor, WaiterRegistry, call};
        use crate::home::Home;

        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
        home.ensure().unwrap();
        let (store, store_handle) = Actor::spawn(None, StoreActor, home.db_path().into())
            .await
            .unwrap();
        let waiters = WaiterRegistry::spawn(None).await.unwrap();
        let (callback, cb_handle) = Actor::spawn(
            None,
            CallbackActor,
            CallbackArgs {
                store: store.clone(),
                home,
                notifier: None,
                machine_name: "test".into(),
                claude_sessions: None,
                waiters,
                door: super::ThreadDoor::Agents,
            },
        )
        .await
        .unwrap();

        let thread = ThreadId(uuid::Uuid::now_v7());
        let (tx, rx) = tokio::sync::oneshot::channel();
        drop(rx);
        callback
            .cast(CallbackMsg::ClaimWake {
                thread,
                reply: RpcReplyPort::from(tx),
            })
            .unwrap();

        // a subsequent live ClaimWake must still succeed because the dropped one was skipped
        let claimed = call(&callback, |reply| CallbackMsg::ClaimWake { thread, reply })
            .await
            .unwrap();
        assert!(claimed);

        callback.stop(None);
        cb_handle.await.unwrap();
        store.stop(None);
        store_handle.await.unwrap();
    }
}
