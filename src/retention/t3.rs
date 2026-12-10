//! Retention of old, idle T3 Code threads
//!
//! T3 keeps every thread's tool output, node tree, and messages in
//! `~/.t3/userdata/statev2.sqlite` until the thread is deleted, so the file
//! only grows. A pass reads that database read-only, plans which live threads
//! have been idle longer than [`T3Rule::max_age`] with nothing that still
//! needs them, and soft-deletes up to [`T3Rule::batch_limit`] of them with T3's
//! own `thread.delete` command. homebased never writes T3's database: T3's
//! `thread.delete` marks the thread deleted and queues a `thread-content.purge`
//! that removes its turn items, nodes, messages, runs, subagent records, and
//! events, and T3's six-hourly maintenance sweeps whatever that purge left
//!
//! # T3 Code `0.1.14` contracts this depends on
//!
//! - `orchestration.dispatchCommand` takes `{"type": "thread.delete",
//!   "commandId", "threadId"}`. Deleting a thread also deletes its live side
//!   chats and the subagent threads under it, found by `lineage`, and cancels
//!   its active runs and pending requests, so the plan keeps a thread whose
//!   dependents it keeps, deletes dependents first, and rechecks each thread
//!   right before its delete
//! - The purge skips a deleted thread that a live run fork still inherits
//!   from, or whose open delegated task a live parent still reads, or that a
//!   `merge_back` context transfer into a live thread still reads, so a pass
//!   keeps both ends of a merge-back not yet consumed
//! - Freed pages go to SQLite's freelist. T3 returns them to the filesystem
//!   only when the file has `auto_vacuum = INCREMENTAL`; an older file needs
//!   one `t3 doctor --fix` with T3 stopped, which the report points out
//! - `orchestration_v2_projection_threads` has `updated_at`, `archived_at`,
//!   `deleted_at`, and `payload_json` with `pinnedAt`, `snoozedUntil`,
//!   `lineage.parentThreadId`, `lineage.relationshipToParent`,
//!   `lineage.sideChat`, `forkedFrom.threadId`, and `pullRequests[].watch`.
//!   Run, request, subagent, turn item, and effect statuses outside the
//!   terminal sets below count as busy, so a status a later T3 adds keeps its
//!   thread
//! - A finished subagent's result reaches its parent later:
//!   `orchestration_v2_projection_subagents.completion_delivery_state` stays
//!   `pending` or `claimed` until then. A provider-native subagent has none,
//!   and a database without that column keeps it only at
//!   `$.completionDelivery.state` of the row's `payload_json`
//! - A thread with `delegatedFrom` runs a task another machine delegated; that
//!   machine reads its result from here later and leaves no receipt here
//! - Background work outlives the run that started it: a command, monitor,
//!   tool, or subagent turn item that has not ended or gone idle and whose
//!   run, if any, T3 still has and did not roll back, a provider thread's
//!   `pendingBackgroundTasks`, and a watched pull request link
//! - T3 keeps a receipt per `commandId` and answers a repeated id with it, so
//!   a refusal would come back for every later delete under the same id

mod session;

#[cfg(test)]
mod tests;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};

use self::session::{DeleteError, Session};
use super::{DAY, LiveReason, PassMode, age};
use crate::domain::TaskId;
use crate::queue::JobId;
use crate::queue::delivery::JobSubmission;
use crate::store::{RetentionFacts, ServiceState, Standing, Store};
use crate::submission::SubmissionState;
use crate::t3::T3Env;
use crate::thread_watch::WatchTarget;

/// Settings of T3 thread retention, from `[retention.t3]` in `config.toml`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct T3Rule {
    /// Whether passes delete T3 threads at all
    pub enabled: bool,
    /// A thread idle at least this long may be deleted; at least
    /// [`super::RetentionConfig::min_age`]
    #[serde(with = "humantime_serde")]
    pub max_age: Duration,
    /// The newest top-level threads of each T3 project that are always kept,
    /// whatever their age
    pub keep_last: u32,
    /// Most threads one pass deletes, so a backlog drains over several passes
    /// instead of all at once
    pub batch_limit: u32,
}

impl Default for T3Rule {
    fn default() -> Self {
        Self {
            enabled: true,
            max_age: 7 * DAY,
            keep_last: 0,
            batch_limit: 100,
        }
    }
}

/// What the T3 part of a pass did
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum T3Report {
    /// `[retention.t3] enabled = false`
    Disabled,
    /// T3 Code is not installed here: there is no `statev2.sqlite`
    Absent,
    /// T3's state could not be read, so nothing was planned or deleted
    Skipped {
        /// Why
        reason: String,
    },
    /// The pass planned, and unless it was a dry run, deleted
    Planned(T3Pass),
}

impl T3Report {
    /// Whether the T3 part did everything it set out to: it is off, T3 Code is
    /// not installed, or every planned delete was sent and succeeded
    ///
    /// An unreadable `statev2.sqlite` or an unreachable server with threads to
    /// delete is not, so `homebased gc` says so in its exit status
    #[must_use]
    pub fn completed(&self) -> bool {
        match self {
            Self::Disabled | Self::Absent => true,
            Self::Skipped { .. } => false,
            Self::Planned(pass) => pass.unavailable.is_none() && pass.failures.is_empty(),
        }
    }

    /// Deletes that failed
    #[must_use]
    pub fn failures(&self) -> &[T3Failure] {
        match self {
            Self::Planned(pass) => &pass.failures,
            Self::Disabled | Self::Absent | Self::Skipped { .. } => &[],
        }
    }
}

/// What one planned T3 pass found and deleted
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct T3Pass {
    /// Live threads, which are not deleted yet
    pub threads: usize,
    /// Threads the plan may delete
    pub eligible: usize,
    /// Threads deleted, or that a dry run would delete, in delete order
    pub deleted: Vec<T3Deleted>,
    /// Eligible threads left for a later pass: past `batch_limit`, busy again
    /// at their recheck, or after a failure
    pub deferred: usize,
    /// Threads kept, by the first reason that keeps each
    pub kept: BTreeMap<T3KeepReason, usize>,
    /// Why no delete was sent, when T3's server could not be reached
    pub unavailable: Option<String>,
    /// Deletes that failed
    pub failures: Vec<T3Failure>,
    /// Size of `statev2.sqlite`
    pub storage: T3Storage,
}

/// One deleted thread
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct T3Deleted {
    /// T3 thread id
    pub thread: String,
    /// Title
    pub title: String,
    /// Where it sits under its parent
    pub kind: T3ThreadKind,
    /// Its last activity, which its age counts from
    pub last_activity: DateTime<Utc>,
}

/// A delete that failed
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct T3Failure {
    /// T3 thread id
    pub thread: String,
    /// What went wrong
    pub error: String,
}

/// Size of T3's state database
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct T3Storage {
    /// Pages in use plus free pages, in bytes
    pub bytes: u64,
    /// Free pages SQLite reuses before it grows the file, in bytes
    pub free_bytes: u64,
    /// Whether the file has `auto_vacuum = INCREMENTAL`, which T3 needs to
    /// return free pages to the filesystem; `t3 doctor --fix` with T3 stopped
    /// turns it on
    pub incremental_vacuum: bool,
}

/// Where a thread sits under its parent
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum T3ThreadKind {
    /// A thread with no parent
    TopLevel,
    /// A subagent thread under its parent
    Subagent,
    /// A side chat forked from its parent
    SideChat,
    /// A child of another kind
    Child,
}

/// Why a pass keeps a live T3 thread
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum T3KeepReason {
    /// Its row could not be read, such as a time that does not parse
    Unreadable,
    /// It is pinned
    Pinned,
    /// It is snoozed until a time still to come
    Snoozed,
    /// A T3 schedule runs in it, and T3 removes a thread's schedules with it
    Scheduled,
    /// A run of it has not ended
    ActiveRun,
    /// It waits on a question, an approval, or a request to link a machine
    PendingRequest,
    /// A delegated task has not settled: it is the task's child and its live
    /// parent has not settled it, or the task's result has not reached it, or
    /// it runs a task another machine delegated, which reads its result later
    OpenDelegatedTask,
    /// T3 still has effects to run for it
    PendingEffects,
    /// T3 still runs background work for it after its run ended: a command,
    /// monitor, tool, or subagent, a provider background task, or a pull
    /// request watch
    BackgroundWork,
    /// A merge-back from it or into it has not been consumed: its target
    /// still reads the source's history
    PendingMergeBack,
    /// homebased still names it: an open child-thread link, a live watch or
    /// one whose last event has not reached its caller, a sleeping thread, a
    /// live service, or a task or job not yet ended and reported
    Homebased,
    /// It was active within `max_age`
    Recent,
    /// One of its project's newest `keep_last` top-level threads
    KeptLast,
    /// A side chat, subagent, or fork of it is kept, which its delete would
    /// take with it or leave without the thread it came from
    Dependent,
}

impl T3KeepReason {
    /// Wire name
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unreadable => "unreadable",
            Self::Pinned => "pinned",
            Self::Snoozed => "snoozed",
            Self::Scheduled => "scheduled",
            Self::ActiveRun => "active_run",
            Self::PendingRequest => "pending_request",
            Self::OpenDelegatedTask => "open_delegated_task",
            Self::PendingEffects => "pending_effects",
            Self::BackgroundWork => "background_work",
            Self::PendingMergeBack => "pending_merge_back",
            Self::Homebased => "homebased",
            Self::Recent => "recent",
            Self::KeptLast => "kept_last",
            Self::Dependent => "dependent",
        }
    }
}

/// Run the T3 part of a pass
///
/// Every T3 problem ends in [`T3Report::Skipped`] or a report entry, never an
/// error, so it cannot stop the rest of the pass; [`T3Report::completed`]
/// tells `gc` whether it did all it set out to
pub(super) fn run(
    env: &T3Env,
    store: &Store,
    checkout_root: &Path,
    rule: &T3Rule,
    mode: PassMode,
    stop: &dyn Fn() -> bool,
) -> T3Report {
    if !rule.enabled {
        return T3Report::Disabled;
    }
    let state = env.userdata().join("statev2.sqlite");
    // only a missing file means T3 is not installed; anything else there
    // that cannot be read, a link to a missing file too, is a problem to report
    match std::fs::metadata(&state) {
        Ok(metadata) if metadata.is_file() => {}
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                && std::fs::symlink_metadata(&state).is_err() =>
        {
            return T3Report::Absent;
        }
        Ok(_) => {
            return T3Report::Skipped {
                reason: "statev2.sqlite is not a file".into(),
            };
        }
        Err(error) => {
            return T3Report::Skipped {
                reason: format!("statev2.sqlite cannot be read: {error}"),
            };
        }
    }
    let snapshot = match read_snapshot(&state) {
        Ok(snapshot) => snapshot,
        Err(reason) => return T3Report::Skipped { reason },
    };
    // work submitted while homebased's own output was scanned can name an
    // old thread, so the facts are read here, after that scan
    let mut homebased = || -> Result<References, String> {
        let facts = store
            .retention_facts(checkout_root)
            .map_err(|error| error.to_string())?;
        References::read(store, &facts)
    };
    let references = match homebased() {
        Ok(references) => references,
        Err(error) => {
            return T3Report::Skipped {
                reason: format!("could not read what homebased still needs: {error}"),
            };
        }
    };
    let now = Utc::now();
    let plan = plan(rule, now, &snapshot, &references);
    let selected: Vec<usize> = plan
        .order
        .iter()
        .copied()
        .take(usize::try_from(rule.batch_limit).unwrap_or(usize::MAX))
        .collect();

    let mut outcome = Applied::default();
    match mode {
        PassMode::DryRun => outcome.deleted = selected,
        PassMode::Apply if selected.is_empty() => {}
        PassMode::Apply => {
            let cutoff = now - chrono::Duration::from_std(rule.max_age).unwrap_or_default();
            let mut deleter = RpcDeleter::new(env);
            let mut guard = Guard {
                state: &state,
                cutoff,
                homebased: &mut homebased,
            };
            outcome = apply(&mut guard, &snapshot, &plan, &selected, &mut deleter, stop);
            deleter.finish();
        }
    }
    T3Report::Planned(report(&snapshot, &plan, outcome))
}

/// What homebased itself still needs, as thread ids and agent session ids
#[derive(Debug, Default)]
pub(super) struct References(HashSet<String>);

impl References {
    fn read(store: &Store, facts: &RetentionFacts) -> Result<Self, String> {
        let mut references = Self::default();
        for fact in facts.tasks.values().chain(facts.jobs.values()) {
            if matches!(fact.standing, Standing::Live(_)) {
                references.add(&fact.thread.to_string());
            }
        }
        // work running on another machine, or held here, has only its route,
        // which owes its thread a callback while an event of it is still to
        // be delivered or the work has not ended
        for (&task, &standing) in &facts.task_routes {
            let Standing::Live(reason) = standing else {
                continue;
            };
            let Some(route) = store
                .origin_route_by_task(TaskId(task))
                .map_err(|error| error.to_string())?
            else {
                continue;
            };
            // a direct refusal went back to the caller, and nothing follows
            // it once its events are delivered
            let refused = matches!(route.submission, SubmissionState::Rejected { .. });
            if reason == LiveReason::UnsettledEvents || !refused {
                references.add(&route.thread.to_string());
            }
        }
        // a job route's standing follows its delivered events, which can all
        // be settled while an accepted job still runs elsewhere; only its
        // final event ends that
        for (&job, &standing) in &facts.job_routes {
            let job = JobId::from_uuid(job);
            let Some(route) = store.job_route(job).map_err(|error| error.to_string())? else {
                continue;
            };
            let owes = match standing {
                Standing::Live(_) => true,
                Standing::Ended(_) => {
                    matches!(route.submission, JobSubmission::Accepted)
                        && store
                            .job_final_event(job)
                            .map_err(|error| error.to_string())?
                            .is_none()
                }
            };
            if owes {
                references.add(&route.thread.to_string());
            }
        }
        for service in facts.services.values() {
            if let (Some(owner), ServiceState::Live(_)) = (service.owner, service.state) {
                references.add(&owner.to_string());
            }
        }
        for thread in store
            .sleeping_threads()
            .map_err(|error| error.to_string())?
        {
            references.add(&thread.to_string());
        }
        for worker in store.worker_threads().map_err(|error| error.to_string())? {
            if worker.running {
                references.add(&worker.thread.to_string());
            }
        }
        for record in store
            .watch_records(None, false)
            .map_err(|error| error.to_string())?
        {
            let watch = record.watch;
            references.add(&watch.caller.to_string());
            if let Some(caller) = &watch.caller_t3 {
                references.add(caller);
            }
            match &watch.target {
                WatchTarget::T3 { t3_thread, .. } => references.add(t3_thread),
                WatchTarget::Session { session, .. } => references.add(&session.to_string()),
            }
        }
        // a `--once` watch ends in the check that queues its last event, which
        // still goes to its caller
        for (watch, _) in store
            .pending_watch_events()
            .map_err(|error| error.to_string())?
        {
            references.add(&watch.caller.to_string());
            if let Some(caller) = &watch.caller_t3 {
                references.add(caller);
            }
        }
        for link in store.thread_links().map_err(|error| error.to_string())? {
            // a child that has reported, or was put away, waits on nothing
            let reported = link.report_received
                || link.closed
                || matches!(
                    link.report,
                    Some(
                        crate::child_thread::ReportStageKind::Sent
                            | crate::child_thread::ReportStageKind::Settled
                    )
                );
            if !reported {
                references.add(&link.lineage.parent.t3_thread);
                references.add(&link.lineage.child.t3_thread);
            }
        }
        Ok(references)
    }

    // ids compare without case, which can only keep more threads
    pub(super) fn add(&mut self, id: &str) {
        self.0.insert(id.to_ascii_lowercase());
    }

    fn names(&self, id: &str) -> bool {
        self.0.contains(&id.to_ascii_lowercase())
    }

    /// Whether homebased names the T3 thread `id` or an agent session of it
    fn names_thread(&self, snapshot: &Snapshot, id: &str) -> bool {
        self.names(id)
            || snapshot
                .sessions
                .get(id)
                .is_some_and(|sessions| sessions.iter().any(|session| self.names(session)))
    }
}

/// One live thread as read from `statev2.sqlite`
#[derive(Debug, Clone)]
struct Thread {
    id: String,
    project: String,
    title: String,
    kind: T3ThreadKind,
    parent: Option<String>,
    forked_from: Option<String>,
    /// `None` when the row could not be read, which keeps the thread
    activity: Option<Activity>,
}

#[derive(Debug, Clone, Copy)]
struct Activity {
    last: DateTime<Utc>,
    pinned: bool,
    snoozed_until: Option<DateTime<Utc>>,
}

/// Everything a plan reads, from short read-only queries
#[derive(Debug)]
struct Snapshot {
    threads: Vec<Thread>,
    /// `(source, target)` of each side-chat fork
    forks: Vec<(String, String)>,
    active_runs: HashSet<String>,
    pending_requests: HashSet<String>,
    scheduled: HashSet<String>,
    open_tasks: HashSet<String>,
    pending_effects: HashSet<String>,
    background_work: HashSet<String>,
    /// Sources and targets of merge-backs not yet consumed
    merging: HashSet<String>,
    /// Agent session ids of each thread's provider threads
    sessions: HashMap<String, Vec<String>>,
    storage: T3Storage,
}

const RUN_DONE: &str = "('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')";
const REQUEST_DONE: &str = "('resolved', 'expired', 'cancelled')";
const TASK_DONE: &str = "('completed', 'failed', 'cancelled', 'interrupted', 'rolled_back')";

/// What a pass reads differently across the T3 versions it supports
#[derive(Debug, Clone, Copy)]
struct Schema {
    /// Whether the database copies a finished task's delivery state into its
    /// own column, which T3's migration `075` adds; without it the state is
    /// only in the payload
    delivery_state: bool,
}

impl Schema {
    fn read(db: &Connection) -> rusqlite::Result<Self> {
        let delivery_state = db.query_row(
            "SELECT EXISTS (SELECT 1 FROM pragma_table_info('orchestration_v2_projection_subagents')
                            WHERE name = 'completion_delivery_state')",
            [],
            |row| row.get(0),
        )?;
        Ok(Self { delivery_state })
    }

    /// SQL true for a subagent row, aliased `row`, whose result T3 still owes
    /// its parent
    ///
    /// T3 settles a task only once its result reached the parent; a
    /// provider-native subagent has no delivery state, and one a later T3 adds
    /// counts as owed. The payload path is the one T3's migration `075` copies
    /// into the column
    fn delivery_owed(self, row: &str) -> String {
        let state = if self.delivery_state {
            format!("{row}.completion_delivery_state")
        } else {
            format!(
                "(CASE WHEN json_valid({row}.payload_json)
                  THEN json_extract({row}.payload_json, '$.completionDelivery.state') END)"
            )
        };
        format!(
            "({state} IS NOT NULL AND {state} NOT IN ('acknowledged', 'delivered', 'disposed'))"
        )
    }
}
// the first two lines match the predicate of T3's
// `turn_items_shell_pending_idx`; a command, monitor, tool, or subagent item
// can outlive the run that started it, and T3 counts an idle one, or one of a
// run it rolled back or no longer has, as no work
const ITEM_BUSY: &str = "(item.type IN ('command_execution', 'dynamic_tool', 'subagent')
     AND item.status NOT IN ('completed', 'interrupted', 'failed', 'cancelled')
     AND item.status <> 'idle'
     AND (item.run_id IS NULL
          OR EXISTS (SELECT 1 FROM orchestration_v2_projection_runs r
                     WHERE r.run_id = item.run_id AND r.status <> 'rolled_back')))";
// matches the predicate of T3's `provider_threads_pending_tasks_idx`
const PROVIDER_TASKS: &str = "CASE WHEN json_valid(payload_json)
     THEN json_array_length(payload_json, '$.pendingBackgroundTasks') > 0 ELSE 0 END";
// the purge itself and title generation need nothing a delete removes
const EFFECT_BUSY: &str = "status NOT IN ('succeeded', 'cancelled', 'failed')
     AND effect_type NOT IN ('thread-content.purge', 'thread-title.generate')";

macro_rules! payload {
    ($path:literal) => {
        concat!(
            "CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '",
            $path,
            "') END"
        )
    };
}

const THREADS_SQL: &str = concat!(
    "SELECT t.thread_id, t.project_id, t.title, t.created_at, t.updated_at,
            json_valid(t.payload_json), ",
    payload!("$.pinnedAt"),
    ", ",
    payload!("$.snoozedUntil"),
    ", ",
    payload!("$.lineage.parentThreadId"),
    ", ",
    payload!("$.lineage.relationshipToParent"),
    ", ",
    payload!("$.lineage.sideChat"),
    ", ",
    payload!("$.forkedFrom.threadId"),
    ",
            (SELECT MAX(m.created_at) FROM orchestration_v2_projection_messages m
             WHERE m.thread_id = t.thread_id)
     FROM orchestration_v2_projection_threads t
     WHERE t.deleted_at IS NULL"
);

// a watched pull request link of the thread's payload; T3 drops the watch of a
// link a stack dismissed
const WATCHES: &str = "json_each(CASE WHEN json_valid(t.payload_json) THEN t.payload_json END,
                          '$.pullRequests') link";
// the first line matches the predicate of T3's `threads_pull_requests_idx`
const WATCHED: &str = "(CASE WHEN json_valid(t.payload_json)
          THEN json_type(t.payload_json, '$.pullRequests[0]') END) IS NOT NULL
     AND json_type(link.value, '$.watch') IS NOT NULL
     AND json_extract(link.value, '$.source') IS NOT 'stack-dismissed'";

// a merge-back still to reach its live target, a transfer aliased `c`, reads
// its source; T3's purge keeps a deleted source only while the transfer is
// `pending`, and a resolved one its target has not consumed, or a status a
// later T3 adds, counts as pending. A deleted target never consumes it
const MERGE_PENDING: &str = "c.type = 'merge_back'
     AND c.status NOT IN ('consumed', 'failed', 'superseded')
     AND EXISTS (SELECT 1 FROM orchestration_v2_projection_threads target
                 WHERE target.thread_id = c.target_thread_id AND target.deleted_at IS NULL)";

fn merging_sql() -> String {
    format!(
        "SELECT c.source_thread_id FROM orchestration_v2_projection_context_transfers c
         WHERE {MERGE_PENDING}
         UNION SELECT c.target_thread_id FROM orchestration_v2_projection_context_transfers c
         WHERE {MERGE_PENDING}"
    )
}

const FORKS_SQL: &str = "SELECT source_thread_id, target_thread_id
     FROM orchestration_v2_projection_context_transfers WHERE type = 'fork'";

// an imported thread names its session only in the copied runtime table, as
// in `crate::t3`; either cursor path is read for every provider, which can
// only keep more threads
const SESSIONS_SQL: &str = "SELECT thread_id,
         CASE WHEN json_valid(payload_json)
                   AND json_type(payload_json, '$.nativeThreadRef.nativeId') = 'text'
              THEN json_extract(payload_json, '$.nativeThreadRef.nativeId') END
     FROM orchestration_v2_projection_provider_threads WHERE thread_id IS NOT NULL
     UNION ALL
     SELECT r.thread_id,
         CASE WHEN json_valid(r.resume_cursor_json)
                   AND json_type(r.resume_cursor_json, c.path) = 'text'
              THEN json_extract(r.resume_cursor_json, c.path) END
     FROM provider_session_runtime r
     JOIN (SELECT '$.resume' AS path UNION ALL SELECT '$.threadId') c
     WHERE r.thread_id IS NOT NULL";

// T3's `thread.delete` removes every schedule bound to the thread, enabled
// or not
const SCHEDULED_SQL: &str =
    "SELECT DISTINCT thread_id FROM scheduled_tasks WHERE thread_id IS NOT NULL";

// a link card waits on the user after its run has ended
const WAITING_LINK: &str = "type = 'link_request' AND status = 'waiting'";

fn active_runs_sql() -> String {
    format!(
        "SELECT DISTINCT thread_id FROM orchestration_v2_projection_runs
         WHERE status NOT IN {RUN_DONE}"
    )
}

fn pending_requests_sql() -> String {
    format!(
        "SELECT thread_id FROM orchestration_v2_projection_runtime_requests
         WHERE status NOT IN {REQUEST_DONE}
         UNION SELECT thread_id FROM orchestration_v2_projection_turn_items
         WHERE {WAITING_LINK}"
    )
}

// T3's purge keeps a child whose open task a live parent still settles, and a
// finished task's result waits in its record until it reaches the parent. A
// task delegated from another machine is recorded only there, and its parent
// reads the result from here whenever it is back, with no receipt here; T3
// sets `delegatedFrom` at launch, so the plan alone sees it
fn open_tasks_sql(schema: Schema) -> String {
    let owed = schema.delivery_owed("s");
    format!(
        "SELECT s.child_thread_id FROM orchestration_v2_projection_subagents s
         JOIN orchestration_v2_projection_threads p ON p.thread_id = s.thread_id
         WHERE s.child_thread_id IS NOT NULL AND p.deleted_at IS NULL
           AND (s.status NOT IN {TASK_DONE} OR {owed})
         UNION SELECT s.thread_id FROM orchestration_v2_projection_subagents s
         WHERE {owed}
         UNION SELECT thread_id FROM orchestration_v2_projection_threads
         WHERE deleted_at IS NULL AND CASE WHEN json_valid(payload_json)
               THEN json_type(payload_json, '$.delegatedFrom') END = 'object'"
    )
}

// T3 keeps monitors, background commands and tasks, and pull request watches
// going after a run ends, and wakes the thread when they report
fn background_work_sql() -> String {
    format!(
        "SELECT item.thread_id FROM orchestration_v2_projection_turn_items item
         INDEXED BY orchestration_v2_projection_turn_items_shell_pending_idx
         WHERE {ITEM_BUSY}
         UNION SELECT thread_id FROM orchestration_v2_projection_provider_threads
         WHERE thread_id IS NOT NULL AND {PROVIDER_TASKS}
         UNION SELECT t.thread_id FROM orchestration_v2_projection_threads t, {WATCHES}
         WHERE t.deleted_at IS NULL AND ({WATCHED})"
    )
}

fn pending_effects_sql() -> String {
    format!("SELECT DISTINCT thread_id FROM orchestration_v2_effect_outbox WHERE {EFFECT_BUSY}")
}

/// Open T3's database read-only; each query runs in its own short
/// autocommit read, so no snapshot stays open while T3 checkpoints
fn connect(path: &Path) -> Result<(Connection, Schema), String> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let connection =
        Connection::open_with_flags(path, flags).map_err(|_| "statev2.sqlite cannot be read")?;
    connection
        .busy_timeout(Duration::from_secs(1))
        .map_err(|_| "statev2.sqlite cannot be read")?;
    let schema = Schema::read(&connection)
        .map_err(|error| format!("statev2.sqlite cannot be read: {error}"))?;
    Ok((connection, schema))
}

fn read_snapshot(path: &Path) -> Result<Snapshot, String> {
    let (db, schema) = connect(path)?;
    let failed = |what: &str, error: rusqlite::Error| match error {
        rusqlite::Error::SqliteFailure(failure, _)
            if matches!(
                failure.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            ) =>
        {
            format!("statev2.sqlite was locked while reading {what}")
        }
        error => format!("statev2.sqlite does not have the {what} this pass reads: {error}"),
    };

    let mut statement = db
        .prepare(THREADS_SQL)
        .map_err(|error| failed("threads", error))?;
    let threads = statement
        .query_map([], read_thread)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|error| failed("threads", error))?;
    drop(statement);

    let pairs = |sql: &str, what: &str| -> Result<Vec<(String, Option<String>)>, String> {
        let mut statement = db.prepare(sql).map_err(|error| failed(what, error))?;
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .and_then(Iterator::collect)
            .map_err(|error| failed(what, error))
    };
    let ids = |sql: &str, what: &str| -> Result<HashSet<String>, String> {
        let mut statement = db.prepare(sql).map_err(|error| failed(what, error))?;
        statement
            .query_map([], |row| row.get::<_, Option<String>>(0))
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map(|ids| ids.into_iter().flatten().collect())
            .map_err(|error| failed(what, error))
    };

    let forks = pairs(FORKS_SQL, "context transfers")?
        .into_iter()
        .filter_map(|(source, target)| Some((source, target?)))
        .collect();
    let mut sessions: HashMap<String, Vec<String>> = HashMap::new();
    for (thread, session) in pairs(SESSIONS_SQL, "provider threads")? {
        if let Some(session) = session {
            let entry = sessions.entry(thread).or_default();
            if let Some(uuid) = session.strip_prefix(crate::t3::CURSOR_NATIVE_PREFIX) {
                entry.push(uuid.to_owned());
            }
            entry.push(session);
        }
    }
    let active_runs = ids(&active_runs_sql(), "runs")?;
    let pending_requests = ids(&pending_requests_sql(), "runtime requests")?;
    let scheduled = ids(SCHEDULED_SQL, "scheduled tasks")?;
    let open_tasks = ids(&open_tasks_sql(schema), "subagents")?;
    let pending_effects = ids(&pending_effects_sql(), "effect outbox")?;
    let background_work = ids(&background_work_sql(), "background work")?;
    let merging = ids(&merging_sql(), "context transfers")?;
    let storage = read_storage(&db).map_err(|error| failed("page counts", error))?;

    Ok(Snapshot {
        threads,
        forks,
        active_runs,
        pending_requests,
        scheduled,
        open_tasks,
        pending_effects,
        background_work,
        merging,
        sessions,
        storage,
    })
}

fn read_storage(db: &Connection) -> rusqlite::Result<T3Storage> {
    let pragma = |name: &str| {
        db.query_row(&format!("PRAGMA {name}"), [], |row| row.get::<_, i64>(0))
            .map(|value| u64::try_from(value).unwrap_or_default())
    };
    let page_size = pragma("page_size")?;
    Ok(T3Storage {
        bytes: pragma("page_count")?.saturating_mul(page_size),
        free_bytes: pragma("freelist_count")?.saturating_mul(page_size),
        incremental_vacuum: pragma("auto_vacuum")? == 2,
    })
}

fn read_thread(row: &rusqlite::Row<'_>) -> rusqlite::Result<Thread> {
    let text = |index: usize| row.get::<_, Option<String>>(index);
    let parent = text(8)?;
    let side_chat = row.get::<_, Option<i64>>(10)? == Some(1);
    let kind = match (parent.is_some(), text(9)?.as_deref(), side_chat) {
        (false, ..) => T3ThreadKind::TopLevel,
        (true, _, true) => T3ThreadKind::SideChat,
        (true, Some("subagent"), false) => T3ThreadKind::Subagent,
        (true, ..) => T3ThreadKind::Child,
    };
    let valid = row.get::<_, Option<i64>>(5)? == Some(1);
    let pinned = row.get::<_, rusqlite::types::Value>(6)? != rusqlite::types::Value::Null;
    let times = [text(3)?, text(4)?, text(12)?];
    let snoozed = text(7)?;
    let activity = if valid {
        activity(&times, pinned, snoozed.as_deref())
    } else {
        None
    };

    Ok(Thread {
        id: row.get(0)?,
        project: row.get(1)?,
        title: row.get(2)?,
        kind,
        parent,
        forked_from: text(11)?,
        activity,
    })
}

/// A thread's activity, unless one of its times does not parse
fn activity(times: &[Option<String>], pinned: bool, snoozed: Option<&str>) -> Option<Activity> {
    let mut last = None;
    for time in times.iter().flatten() {
        let time = parse_time(time)?;
        last = last.max(Some(time));
    }
    let snoozed_until = match snoozed {
        Some(time) => Some(parse_time(time)?),
        None => None,
    };
    Some(Activity {
        last: last?,
        pinned,
        snoozed_until,
    })
}

fn parse_time(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|time| time.with_timezone(&Utc))
}

/// Which threads to keep, and the order to delete the rest in
#[derive(Debug)]
struct Plan {
    /// Per thread, in snapshot order: why it is kept, or `None` when it may
    /// be deleted
    kept: Vec<Option<T3KeepReason>>,
    /// Every thread that may be deleted, each after all its dependents,
    /// oldest first
    order: Vec<usize>,
    /// Per thread, the live threads its delete would take or orphan
    dependents: Vec<Vec<usize>>,
}

fn plan(rule: &T3Rule, now: DateTime<Utc>, snapshot: &Snapshot, references: &References) -> Plan {
    let threads = &snapshot.threads;
    let index: HashMap<&str, usize> = threads
        .iter()
        .enumerate()
        .map(|(position, thread)| (thread.id.as_str(), position))
        .collect();

    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); threads.len()];
    let links = threads
        .iter()
        .enumerate()
        .flat_map(|(child, thread)| {
            [thread.parent.as_deref(), thread.forked_from.as_deref()]
                .into_iter()
                .flatten()
                .map(move |source| (source, child))
        })
        .chain(snapshot.forks.iter().filter_map(|(source, target)| {
            index
                .get(target.as_str())
                .map(|&target| (source.as_str(), target))
        }));
    for (source, child) in links {
        if let Some(&source) = index.get(source)
            && source != child
            && !dependents[source].contains(&child)
        {
            dependents[source].push(child);
        }
    }
    let mut sources: Vec<Vec<usize>> = vec![Vec::new(); threads.len()];
    for (source, children) in dependents.iter().enumerate() {
        for &child in children {
            sources[child].push(source);
        }
    }

    let newest = newest_per_project(threads, rule.keep_last);
    let mut kept: Vec<Option<T3KeepReason>> = threads
        .iter()
        .enumerate()
        .map(|(position, thread)| {
            own_reason(
                rule,
                now,
                snapshot,
                references,
                thread,
                newest.contains(&position),
            )
        })
        .collect();

    // deleting a thread takes or orphans its dependents, so a kept one keeps
    // every thread it came from
    let mut stack: Vec<usize> = (0..threads.len())
        .filter(|&at| kept[at].is_some())
        .collect();
    while let Some(child) = stack.pop() {
        for &source in &sources[child] {
            if kept[source].is_none() {
                kept[source] = Some(T3KeepReason::Dependent);
                stack.push(source);
            }
        }
    }

    // dependents first, then the oldest of whatever is ready
    let mut waiting: Vec<usize> = dependents.iter().map(Vec::len).collect();
    let mut ready: BinaryHeap<Reverse<(DateTime<Utc>, usize)>> = BinaryHeap::new();
    let last = |at: usize| {
        threads[at]
            .activity
            .map_or(DateTime::<Utc>::MAX_UTC, |activity| activity.last)
    };
    for at in 0..threads.len() {
        if kept[at].is_none() && waiting[at] == 0 {
            ready.push(Reverse((last(at), at)));
        }
    }
    let mut order = Vec::new();
    while let Some(Reverse((_, at))) = ready.pop() {
        order.push(at);
        for &source in &sources[at] {
            waiting[source] -= 1;
            if waiting[source] == 0 && kept[source].is_none() {
                ready.push(Reverse((last(source), source)));
            }
        }
    }
    // only a cycle of dependents never becomes ready; keep it whole
    let ordered: HashSet<usize> = order.iter().copied().collect();
    for (at, reason) in kept.iter_mut().enumerate() {
        if reason.is_none() && !ordered.contains(&at) {
            *reason = Some(T3KeepReason::Dependent);
        }
    }

    Plan {
        kept,
        order,
        dependents,
    }
}

fn own_reason(
    rule: &T3Rule,
    now: DateTime<Utc>,
    snapshot: &Snapshot,
    references: &References,
    thread: &Thread,
    newest: bool,
) -> Option<T3KeepReason> {
    let Some(activity) = thread.activity else {
        return Some(T3KeepReason::Unreadable);
    };
    let id = thread.id.as_str();
    let named = references.names_thread(snapshot, id);
    let reason = if activity.pinned {
        T3KeepReason::Pinned
    } else if activity.snoozed_until.is_some_and(|until| until > now) {
        T3KeepReason::Snoozed
    } else if snapshot.scheduled.contains(id) {
        T3KeepReason::Scheduled
    } else if snapshot.active_runs.contains(id) {
        T3KeepReason::ActiveRun
    } else if snapshot.pending_requests.contains(id) {
        T3KeepReason::PendingRequest
    } else if snapshot.open_tasks.contains(id) {
        T3KeepReason::OpenDelegatedTask
    } else if snapshot.pending_effects.contains(id) {
        T3KeepReason::PendingEffects
    } else if snapshot.background_work.contains(id) {
        T3KeepReason::BackgroundWork
    } else if snapshot.merging.contains(id) {
        T3KeepReason::PendingMergeBack
    } else if named {
        T3KeepReason::Homebased
    } else if age(now, activity.last) < rule.max_age {
        T3KeepReason::Recent
    } else if newest {
        T3KeepReason::KeptLast
    } else {
        return None;
    };
    Some(reason)
}

/// Positions of each project's newest `keep_last` top-level threads
fn newest_per_project(threads: &[Thread], keep_last: u32) -> HashSet<usize> {
    if keep_last == 0 {
        return HashSet::new();
    }
    let mut by_project: HashMap<&str, Vec<(DateTime<Utc>, usize)>> = HashMap::new();
    for (position, thread) in threads.iter().enumerate() {
        if let (T3ThreadKind::TopLevel, Some(activity)) = (thread.kind, thread.activity) {
            by_project
                .entry(thread.project.as_str())
                .or_default()
                .push((activity.last, position));
        }
    }
    let keep = usize::try_from(keep_last).unwrap_or(usize::MAX);
    by_project
        .into_values()
        .flat_map(|mut threads| {
            threads.sort_by(|left, right| right.cmp(left));
            threads.into_iter().take(keep).map(|(_, position)| position)
        })
        .collect()
}

/// What an apply did with the selected threads
#[derive(Debug, Default)]
struct Applied {
    /// Snapshot positions deleted, in order
    deleted: Vec<usize>,
    unavailable: Option<String>,
    failures: Vec<T3Failure>,
}

/// Sends deletes; the RPC session in a pass, a recorder in tests
trait Deleter {
    /// Prepare to delete; an error means no delete can be sent
    fn open(&mut self) -> Result<(), String>;
    fn delete(&mut self, thread: &str) -> Result<(), DeleteError>;
}

/// Opens one T3 session on the first delete and reuses it for the pass
struct RpcDeleter<'a> {
    env: &'a T3Env,
    session: Option<Session>,
}

impl<'a> RpcDeleter<'a> {
    fn new(env: &'a T3Env) -> Self {
        Self { env, session: None }
    }

    fn finish(self) {
        if let Some(session) = self.session {
            session.close();
        }
    }
}

impl Deleter for RpcDeleter<'_> {
    fn open(&mut self) -> Result<(), String> {
        if self.session.is_none() {
            self.session = Some(Session::open(self.env)?);
        }
        Ok(())
    }

    fn delete(&mut self, thread: &str) -> Result<(), DeleteError> {
        match &mut self.session {
            Some(session) => session.delete_thread(thread),
            None => Err(DeleteError::Broken("no T3 session is open".into())),
        }
    }
}

/// What each delete is rechecked against right before it is sent
struct Guard<'a> {
    /// T3's `statev2.sqlite`
    state: &'a Path,
    /// A thread active after this is not idle enough to delete
    cutoff: DateTime<Utc>,
    /// Reads what homebased names now
    homebased: &'a mut dyn FnMut() -> Result<References, String>,
}

/// Delete `selected` in order, rechecking each right before its delete
fn apply(
    guard: &mut Guard<'_>,
    snapshot: &Snapshot,
    plan: &Plan,
    selected: &[usize],
    deleter: &mut dyn Deleter,
    stop: &dyn Fn() -> bool,
) -> Applied {
    let mut applied = Applied::default();
    if let Err(reason) = deleter.open() {
        applied.unavailable = Some(reason);
        return applied;
    }
    let (db, schema) = match connect(guard.state) {
        Ok(connected) => connected,
        Err(reason) => {
            applied.unavailable = Some(reason);
            return applied;
        }
    };
    let mut gone: HashSet<&str> = HashSet::new();
    for &at in selected {
        if stop() {
            break;
        }
        let thread = &snapshot.threads[at];
        // a dependent whose delete failed would go with this one
        if plan.dependents[at]
            .iter()
            .any(|&child| !gone.contains(snapshot.threads[child].id.as_str()))
        {
            continue;
        }
        // work submitted to homebased since the plan can name this thread
        let named =
            (guard.homebased)().map(|references| references.names_thread(snapshot, &thread.id));
        let fresh = named.and_then(|named| {
            if named {
                Ok(false)
            } else {
                recheck(&db, schema, &thread.id, guard.cutoff, &gone)
            }
        });
        match fresh {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                applied.failures.push(T3Failure {
                    thread: thread.id.clone(),
                    error,
                });
                break;
            }
        }
        match deleter.delete(&thread.id) {
            Ok(()) => {
                gone.insert(thread.id.as_str());
                applied.deleted.push(at);
            }
            Err(error) => {
                applied.failures.push(T3Failure {
                    thread: thread.id.clone(),
                    error: error.detail().to_owned(),
                });
                // a broken socket fails every later call too
                if matches!(error, DeleteError::Broken(_)) {
                    break;
                }
            }
        }
    }
    applied
}

const RECHECK_SQL: &str = concat!(
    "SELECT t.updated_at, t.created_at, json_valid(t.payload_json), ",
    payload!("$.pinnedAt"),
    ", ",
    payload!("$.snoozedUntil"),
    ",
            (SELECT MAX(m.created_at) FROM orchestration_v2_projection_messages m
             WHERE m.thread_id = t.thread_id)
     FROM orchestration_v2_projection_threads t
     WHERE t.thread_id = ?1 AND t.deleted_at IS NULL"
);

const DEPENDENTS_SQL: &str = concat!(
    "SELECT t.thread_id FROM orchestration_v2_projection_threads t
     WHERE t.deleted_at IS NULL AND (",
    payload!("$.lineage.parentThreadId"),
    " = ?1 OR ",
    payload!("$.forkedFrom.threadId"),
    " = ?1)
     UNION
     SELECT c.target_thread_id FROM orchestration_v2_projection_context_transfers c
     JOIN orchestration_v2_projection_threads t ON t.thread_id = c.target_thread_id
     WHERE c.type = 'fork' AND c.source_thread_id = ?1 AND t.deleted_at IS NULL"
);

fn busy_sql(schema: Schema) -> String {
    let owed = schema.delivery_owed("s");
    format!(
        "SELECT EXISTS (SELECT 1 FROM orchestration_v2_projection_runs
                        WHERE thread_id = ?1 AND status NOT IN {RUN_DONE})
             OR EXISTS (SELECT 1 FROM orchestration_v2_projection_runtime_requests
                        WHERE thread_id = ?1 AND status NOT IN {REQUEST_DONE})
             OR EXISTS (SELECT 1 FROM orchestration_v2_projection_turn_items
                        WHERE thread_id = ?1 AND {WAITING_LINK})
             OR EXISTS (SELECT 1 FROM scheduled_tasks WHERE thread_id = ?1)
             OR EXISTS (SELECT 1 FROM orchestration_v2_projection_subagents s
                        JOIN orchestration_v2_projection_threads p ON p.thread_id = s.thread_id
                        WHERE s.child_thread_id = ?1 AND p.deleted_at IS NULL
                          AND (s.status NOT IN {TASK_DONE} OR {owed}))
             OR EXISTS (SELECT 1 FROM orchestration_v2_projection_subagents s
                        WHERE s.thread_id = ?1 AND {owed})
             OR EXISTS (SELECT 1 FROM orchestration_v2_projection_context_transfers c
                        WHERE {MERGE_PENDING}
                          AND (c.source_thread_id = ?1 OR c.target_thread_id = ?1))
             OR EXISTS (SELECT 1 FROM orchestration_v2_effect_outbox
                        WHERE thread_id = ?1 AND {EFFECT_BUSY})
             OR EXISTS (SELECT 1 FROM orchestration_v2_projection_turn_items item
                        WHERE item.thread_id = ?1 AND {ITEM_BUSY})
             OR EXISTS (SELECT 1 FROM orchestration_v2_projection_provider_threads
                        WHERE thread_id = ?1 AND {PROVIDER_TASKS})
             OR EXISTS (SELECT 1 FROM orchestration_v2_projection_threads t, {WATCHES}
                        WHERE t.thread_id = ?1 AND ({WATCHED}))"
    )
}

/// Whether `thread` may still be deleted: live, unpinned, not snoozed, idle
/// since `cutoff`, not busy, and with no live dependent outside `gone`
///
/// The plan read the database before the first delete, and a thread can
/// wake meanwhile; T3's delete would cancel its new run
fn recheck(
    db: &Connection,
    schema: Schema,
    thread: &str,
    cutoff: DateTime<Utc>,
    gone: &HashSet<&str>,
) -> Result<bool, String> {
    let read = |error: rusqlite::Error| format!("recheck before delete failed: {error}");
    let row = db
        .query_row(RECHECK_SQL, [thread], |row| {
            Ok((
                [
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(5)?,
                ],
                row.get::<_, Option<i64>>(2)? == Some(1),
                row.get::<_, rusqlite::types::Value>(3)? != rusqlite::types::Value::Null,
                row.get::<_, Option<String>>(4)?,
            ))
        })
        .optional()
        .map_err(read)?;
    let Some((times, valid, pinned, snoozed)) = row else {
        // deleted meanwhile
        return Ok(false);
    };
    let idle = times
        .iter()
        .flatten()
        .all(|time| parse_time(time).is_some_and(|time| time <= cutoff));
    let snoozed =
        snoozed.is_some_and(|until| parse_time(&until).is_none_or(|until| until > Utc::now()));
    if !valid || pinned || snoozed || !idle {
        return Ok(false);
    }
    let busy: bool = db
        .query_row(&busy_sql(schema), [thread], |row| row.get(0))
        .map_err(read)?;
    if busy {
        return Ok(false);
    }
    let mut statement = db.prepare_cached(DEPENDENTS_SQL).map_err(read)?;
    let dependents = statement
        .query_map([thread], |row| row.get::<_, String>(0))
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(read)?;
    Ok(dependents
        .iter()
        .all(|dependent| gone.contains(dependent.as_str())))
}

fn report(snapshot: &Snapshot, plan: &Plan, applied: Applied) -> T3Pass {
    let mut kept: BTreeMap<T3KeepReason, usize> = BTreeMap::new();
    for reason in plan.kept.iter().flatten() {
        *kept.entry(*reason).or_default() += 1;
    }
    let deleted: Vec<T3Deleted> = applied
        .deleted
        .iter()
        .filter_map(|&at| {
            let thread = &snapshot.threads[at];
            Some(T3Deleted {
                thread: thread.id.clone(),
                title: thread.title.clone(),
                kind: thread.kind,
                last_activity: thread.activity?.last,
            })
        })
        .collect();
    T3Pass {
        threads: snapshot.threads.len(),
        eligible: plan.order.len(),
        deferred: plan.order.len().saturating_sub(deleted.len()),
        deleted,
        kept,
        unavailable: applied.unavailable,
        failures: applied.failures,
        storage: snapshot.storage,
    }
}
