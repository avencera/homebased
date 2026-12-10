//! One reading of this machine's T3 threads, shared by every lookup until T3
//! writes again
//!
//! [`Tables`] holds the rows of `statev2.sqlite` that homebased reads, as
//! [`super::state`] loads them in full or updates them row by row.
//! [`T3Snapshot`] derives from them every answer the daemon used to get from a
//! query of its own: the thread index, which T3 thread owns a provider
//! session, finished delegated tasks, the parents T3 is due to wake, titles,
//! open threads, and workspaces. Nothing here reads SQLite, so each rule is the
//! rule of the query it replaces, applied to rows in memory
//!
//! The rules match these queries, which `v2` once ran on every lookup:
//!
//! - a provider session belongs to the non-deleted thread whose provider thread
//!   with that driver and native id is newest by `updated_at`, else to the
//!   imported thread whose copied session cursor names it, newest by
//!   `last_seen_at`
//! - a thread's session is its active provider thread, while that is of the
//!   instance the thread selects and has a native id
//! - a child's newest `subagent` node, by start time then node id, decides
//!   whether its delegated task ended
//! - a parent is due a wake while a task it owns, set to wake it always, has a
//!   report pending or claimed, or none yet while its node runs, under a run
//!   whose delegated cohort is still open

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::{OpenThread, ProviderThread, PullRequest, T3ContextUsage, T3Thread, ThreadDetails};
use crate::domain::ThreadId;

/// Node statuses T3 treats as ended, `rolled_back` included
pub(super) const ENDED_STATUSES: [&str; 5] = [
    "completed",
    "failed",
    "cancelled",
    "interrupted",
    "rolled_back",
];

/// One row of `orchestration_v2_projection_threads`
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ThreadRecord {
    /// SQLite rowid, which orders threads created in the same millisecond
    pub(super) rowid: i64,
    pub(super) id: String,
    pub(super) title: String,
    pub(super) archived: bool,
    pub(super) deleted: bool,
    pub(super) created_at: String,
    pub(super) project: Option<String>,
    pub(super) active_provider_thread: Option<String>,
    /// Provider instance the thread runs next: its own, else its default provider
    pub(super) selected_instance: Option<String>,
    /// Settled in T3's sidebar
    pub(super) settled: bool,
    /// `lineage.parentThreadId`
    pub(super) parent: Option<String>,
    /// Whether the lineage names the parent as one that delegated a task
    pub(super) delegate: bool,
    /// Display fields, `None` when the payload is not JSON
    pub(super) display: Option<ThreadDisplay>,
}

/// What a thread's payload says for display only
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct ThreadDisplay {
    pub(super) worktree: Option<String>,
    pub(super) branch: Option<String>,
    pub(super) model: Option<String>,
    pub(super) effort: Option<String>,
    pub(super) pr_number: Option<i64>,
    pub(super) pr_url: Option<String>,
    pub(super) pr_state: Option<String>,
}

/// One row of `orchestration_v2_projection_provider_threads`
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProviderRecord {
    pub(super) rowid: i64,
    pub(super) id: String,
    pub(super) thread: Option<String>,
    /// `driver`, else `provider` for a row from before instances
    pub(super) driver: String,
    /// `provider_instance_id`, else `provider`
    pub(super) instance: String,
    /// Claude session, Codex thread, or Antigravity conversation id, when text
    pub(super) native: Option<String>,
    pub(super) updated_at: String,
    /// `contextUsage.usedTokens`
    pub(super) used_tokens: Option<i64>,
    /// `contextUsage.maxTokens`
    pub(super) max_tokens: Option<i64>,
}

/// One project, for thread details and workspaces
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProjectRecord {
    pub(super) title: String,
    pub(super) workspace_root: String,
}

/// One row of the `provider_session_runtime` table that V2 copied from the
/// previous orchestrator
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LegacyRecord {
    pub(super) rowid: i64,
    pub(super) thread: String,
    pub(super) provider: Option<String>,
    pub(super) last_seen_at: Option<String>,
    /// Claude cursor `$.resume`, when text
    pub(super) resume: Option<String>,
    /// Codex cursor `$.threadId`, when text
    pub(super) thread_cursor: Option<String>,
}

impl LegacyRecord {
    /// The native id this row's cursor names for driver `provider`, by the
    /// cursor path of [`ProviderThread::mapping`]
    fn native_for(&self, provider: &str) -> Option<&str> {
        match provider {
            "claudeAgent" => self.resume.as_deref(),
            "codex" => self.thread_cursor.as_deref(),
            _ => None,
        }
    }
}

/// One delegated task: a subagent row joined to the node of the same id
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SubagentRecord {
    pub(super) id: String,
    /// Thread that delegated the task
    pub(super) parent: String,
    pub(super) child: Option<String>,
    pub(super) run: Option<String>,
    /// Whether the node is of kind `subagent`
    pub(super) task: bool,
    pub(super) node_status: String,
    /// The node's start, else the row's, else its update time
    pub(super) order_key: Option<String>,
    /// Everything that makes the task due to wake its parent except the run:
    /// T3 owns it, it wakes always, and its report is pending, claimed, or not
    /// begun while the node runs
    pub(super) may_wake: bool,
}

impl SubagentRecord {
    /// Whether the node has not ended, so a later read can differ
    pub(super) fn live(&self) -> bool {
        !ENDED_STATUSES.contains(&self.node_status.as_str())
    }
}

/// The rows of T3's state that homebased reads
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Tables {
    /// Every thread, deleted ones included, by id
    pub(super) threads: HashMap<String, ThreadRecord>,
    /// Every provider thread, by id
    pub(super) providers: HashMap<String, ProviderRecord>,
    pub(super) projects: HashMap<String, ProjectRecord>,
    /// Empty when the state has no copied session table
    pub(super) legacy: Vec<LegacyRecord>,
    /// Threads with a run that is queued or has not finished
    pub(super) running: HashSet<String>,
    /// Delegated tasks by subagent id; `None` for a T3 without the task tables
    pub(super) subagents: Option<HashMap<String, SubagentRecord>>,
    /// Whether each run that owns a task that may wake its parent still takes
    /// reports; a run missing from T3 is missing here
    pub(super) open_runs: HashMap<String, bool>,
}

impl Tables {
    /// Runs whose cohort decides a wake, those of tasks that may wake
    pub(super) fn wake_runs(&self) -> HashSet<String> {
        self.subagents
            .iter()
            .flat_map(HashMap::values)
            .filter(|task| task.may_wake)
            .filter_map(|task| task.run.clone())
            .collect()
    }
}

/// One provider row that names a native id, with how T3 ranks it
#[derive(Debug, Clone, PartialEq, Eq)]
struct NativeRow {
    provider: String,
    thread: String,
    driver: String,
    updated_at: String,
    rowid: i64,
}

/// What a lookup needs of a thread beyond [`T3Thread`]
#[derive(Debug, Clone, PartialEq, Eq)]
struct ThreadExtra {
    /// Its worktree, else its project's root, as a session's working
    /// directory reads it
    workspace: Option<String>,
    active_provider: Option<String>,
}

/// This machine's T3 threads at one reading
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct T3Snapshot {
    /// Every thread that is not deleted, newest first
    threads: Vec<T3Thread>,
    /// Per thread in `threads`
    extras: Vec<ThreadExtra>,
    by_id: HashMap<String, usize>,
    /// Provider rows by native id, newest first, of every driver and thread
    natives: HashMap<String, Vec<NativeRow>>,
    providers: HashMap<String, ProviderRecord>,
    /// Imported sessions of non-deleted threads, newest first
    legacy: Vec<LegacyRecord>,
    /// Non-deleted threads T3 is due to wake with a delegated task's report
    wakes_due: HashSet<String>,
    /// Sessions of threads neither archived nor deleted, newest first
    open: Vec<OpenThread>,
}

impl T3Snapshot {
    /// The snapshot of a machine without T3
    pub(crate) fn empty() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Derive every lookup from `tables`
    pub(super) fn derive(tables: &Tables) -> Self {
        let finished = finished_tasks(tables);
        let live = |id: &str| tables.threads.get(id).is_some_and(|thread| !thread.deleted);

        // newest first, and threads created in the same millisecond in row order
        let mut records: Vec<&ThreadRecord> = tables
            .threads
            .values()
            .filter(|thread| !thread.deleted)
            .collect();
        records.sort_by(|a, b| b.created_at.cmp(&a.created_at).then(a.rowid.cmp(&b.rowid)));
        let mut threads = Vec::with_capacity(records.len());
        let mut extras = Vec::with_capacity(records.len());
        for record in records {
            let running = tables.running.contains(&record.id);
            let project = record
                .project
                .as_deref()
                .and_then(|project| tables.projects.get(project));
            extras.push(ThreadExtra {
                workspace: record
                    .display
                    .as_ref()
                    .and_then(|display| display.worktree.clone())
                    .or_else(|| project.map(|project| project.workspace_root.clone())),
                active_provider: record.active_provider_thread.clone(),
            });
            threads.push(T3Thread {
                id: record.id.clone(),
                title: record.title.clone(),
                archived: record.archived,
                settled: record.settled,
                parent: record.parent.clone(),
                delegate: record.delegate,
                running,
                // the node can end while the child's own run still finishes up
                task_finished: !running && finished.contains(&record.id),
                session: session_of(tables, record),
                details: details_of(tables, record),
            });
        }
        let by_id = threads
            .iter()
            .enumerate()
            .map(|(index, thread)| (thread.id.clone(), index))
            .collect();

        let mut natives: HashMap<String, Vec<NativeRow>> = HashMap::new();
        for provider in tables.providers.values() {
            let (Some(native), Some(thread)) = (&provider.native, &provider.thread) else {
                continue;
            };
            let canonical = ProviderThread::canonical_native(&provider.driver, native);
            natives
                .entry(canonical.to_owned())
                .or_default()
                .push(NativeRow {
                    provider: provider.id.clone(),
                    thread: thread.clone(),
                    driver: provider.driver.clone(),
                    updated_at: provider.updated_at.clone(),
                    rowid: provider.rowid,
                });
        }
        for rows in natives.values_mut() {
            rows.sort_by(newest_first);
        }

        let mut legacy: Vec<LegacyRecord> = tables
            .legacy
            .iter()
            .filter(|row| live(&row.thread))
            .cloned()
            .collect();
        legacy.sort_by(|a, b| {
            b.last_seen_at
                .cmp(&a.last_seen_at)
                .then(a.rowid.cmp(&b.rowid))
        });

        let mut snapshot = Self {
            threads,
            extras,
            by_id,
            natives,
            providers: tables.providers.clone(),
            legacy,
            wakes_due: wakes_due(tables)
                .into_iter()
                .filter(|thread| live(thread))
                .collect(),
            open: Vec::new(),
        };
        snapshot.open = snapshot.open_sessions();
        snapshot
    }

    /// Every thread that is not deleted, newest first
    pub(crate) fn threads(&self) -> &[T3Thread] {
        &self.threads
    }

    /// The non-deleted thread `id`
    pub(crate) fn thread(&self, id: &str) -> Option<&T3Thread> {
        self.by_id.get(id).map(|&index| &self.threads[index])
    }

    /// Current active provider session of non-deleted thread `id`, even when
    /// a provider switch is pending for the next turn
    pub(crate) fn active_session(&self, id: &str) -> Option<ProviderThread> {
        let index = *self.by_id.get(id)?;
        let provider_id = self.extras[index].active_provider.as_deref()?;
        let active = self.providers.get(provider_id)?;
        ProviderThread::from_driver_native(&active.driver, active.native.as_deref()?)
    }

    /// Non-deleted threads T3 is due to wake with a delegated task's report
    pub(crate) fn wakes_due(&self) -> &HashSet<String> {
        &self.wakes_due
    }

    /// Claude sessions, Codex threads, and Antigravity conversations whose
    /// thread is neither archived nor deleted, newest first, one per thread
    pub(crate) fn open_threads(&self) -> &[OpenThread] {
        &self.open
    }

    /// Provider rows of `driver`, or of any driver, whose native id is
    /// `native`, owned by a non-deleted thread, newest first
    fn owners<'a>(
        &'a self,
        driver: Option<&'a str>,
        native: &str,
    ) -> impl Iterator<Item = &'a NativeRow> + 'a {
        self.natives
            .get(native)
            .into_iter()
            .flatten()
            .filter(move |row| driver.is_none_or(|driver| row.driver == driver))
            .filter(|row| self.by_id.contains_key(&row.thread))
    }

    /// T3 thread that owns `provider_thread`, if any
    pub(crate) fn find_thread(&self, provider_thread: ProviderThread) -> Option<&str> {
        let (driver, cursor, session) = provider_thread.mapping();
        let native = session.to_string();
        if let Some(row) = self.owners(Some(driver), &native).next() {
            return Some(&row.thread);
        }
        cursor?;
        self.legacy
            .iter()
            .find(|row| {
                row.provider.as_deref() == Some(driver) && row.native_for(driver) == Some(&native)
            })
            .map(|row| row.thread.as_str())
    }

    /// T3 thread that owns `thread`, a session of an unknown provider, trying
    /// Claude, then Codex, then Antigravity, then Cursor
    pub(crate) fn owning_thread(&self, thread: ThreadId) -> Option<&str> {
        [
            ProviderThread::Claude(thread),
            ProviderThread::Codex(thread),
            ProviderThread::Antigravity(thread),
            ProviderThread::Cursor(thread),
        ]
        .into_iter()
        .find_map(|candidate| self.find_thread(candidate))
    }

    /// Whether any provider thread row records `provider_thread`, even one
    /// whose T3 thread was deleted
    pub(crate) fn has_recorded_session(&self, provider_thread: ProviderThread) -> bool {
        let (driver, _, session) = provider_thread.mapping();
        let native = session.to_string();
        self.providers.values().any(|row| {
            row.driver == driver
                && row
                    .native
                    .as_deref()
                    .map(|raw| ProviderThread::canonical_native(&row.driver, raw))
                    == Some(native.as_str())
        })
    }

    /// Title of the non-deleted thread whose newest provider thread of any
    /// driver, else whose newest imported session cursor, is `native`, when
    /// that title is not blank
    pub(crate) fn title_of(&self, native: &str) -> Option<&str> {
        let native = native
            .strip_prefix(super::CURSOR_NATIVE_PREFIX)
            .unwrap_or(native);
        let title = |thread: &str| {
            self.thread(thread)
                .map(|thread| thread.title.trim())
                .filter(|title| !title.is_empty())
        };
        if let Some(row) = self.owners(None, native).next()
            && let Some(found) = title(&row.thread)
        {
            return Some(found);
        }
        let imported = self.legacy.iter().find(|row| {
            row.thread_cursor.as_deref() == Some(native) || row.resume.as_deref() == Some(native)
        })?;
        title(&imported.thread)
    }

    /// Every non-deleted session UUID of `driver`, newest first
    pub(crate) fn driver_sessions(&self, driver: &str) -> Vec<ThreadId> {
        let mut rows: Vec<&NativeRow> = self
            .natives
            .values()
            .flatten()
            .filter(|row| row.driver == driver && self.by_id.contains_key(&row.thread))
            .collect();
        rows.sort_by(|a, b| newest_first(a, b));
        rows.into_iter()
            .filter_map(|row| self.providers.get(&row.provider)?.native.as_ref())
            .filter_map(|native| {
                ProviderThread::canonical_native(driver, native)
                    .parse()
                    .ok()
            })
            .collect()
    }

    /// The provider row of `provider_thread` that T3 picks for its thread:
    /// the thread's active one first, then the newest
    fn preferred(&self, provider_thread: ProviderThread) -> Option<(&NativeRow, usize)> {
        let (driver, _, session) = provider_thread.mapping();
        let native = session.to_string();
        self.owners(Some(driver), &native)
            .filter_map(|row| Some((row, *self.by_id.get(&row.thread)?)))
            .min_by(|(a, a_index), (b, b_index)| {
                // SQLite's `active = row` is NULL for a thread with no active
                // provider thread, which sorts below false
                let active = |row: &NativeRow, index: usize| {
                    self.extras[index]
                        .active_provider
                        .as_deref()
                        .map(|active| active == row.provider)
                };
                active(b, *b_index)
                    .cmp(&active(a, *a_index))
                    .then_with(|| newest_first(a, b))
            })
    }

    /// Workspace of the non-deleted thread that owns `provider_thread`: outer
    /// `None` when none owns it, inner `None` when it records no path
    pub(crate) fn session_workspace(
        &self,
        provider_thread: ProviderThread,
    ) -> Option<Option<String>> {
        let (_, index) = self.preferred(provider_thread)?;
        Some(self.extras[index].workspace.clone())
    }

    /// Context usage T3 records on the provider row of `provider_thread`, with
    /// the T3 thread and provider thread ids its compaction lookup needs
    ///
    /// `None` without a row, a positive token count, or a readable time
    pub(crate) fn context_usage(
        &self,
        provider_thread: ProviderThread,
    ) -> Option<(T3ContextUsage, &str, &str)> {
        let (row, _) = self.preferred(provider_thread)?;
        let record = self.providers.get(&row.provider)?;
        let tokens = record
            .used_tokens
            .and_then(|value| u64::try_from(value).ok())
            .filter(|&n| n > 0)?;
        let window = record
            .max_tokens
            .and_then(|value| u64::try_from(value).ok())
            .filter(|&n| n > 0);
        let last_active = chrono::DateTime::parse_from_rfc3339(&record.updated_at)
            .ok()?
            .to_utc();
        Some((
            T3ContextUsage {
                tokens,
                window,
                last_active,
                compacted_at: None,
            },
            &row.thread,
            &row.provider,
        ))
    }

    /// [`Self::open_threads`], derived once per snapshot
    ///
    /// Provider rows come first, newest first, then imported sessions, newest
    /// first; a thread resumes only its newest session, so an older session of
    /// a listed thread is left out. V2's settled state is unverified, so every
    /// one counts as unsettled
    fn open_sessions(&self) -> Vec<OpenThread> {
        const DRIVERS: [&str; 4] = ["claudeAgent", "codex", "antigravity", "cursor"];
        let open = |thread: &str| self.thread(thread).filter(|thread| !thread.archived);
        let mut providers: Vec<&NativeRow> = self
            .natives
            .values()
            .flatten()
            .filter(|row| DRIVERS.contains(&row.driver.as_str()))
            .collect();
        providers.sort_by(|a, b| newest_first(a, b));
        let provider_rows = providers
            .into_iter()
            .filter_map(|row| Some((row.driver.as_str(), self.providers.get(&row.provider)?)))
            .filter_map(|(driver, record)| {
                Some((driver, record.native.as_deref()?, record.thread.as_deref()?))
            });
        let legacy_rows = self.legacy.iter().filter_map(|row| {
            let driver = row.provider.as_deref()?;
            Some((driver, row.native_for(driver)?, row.thread.as_str()))
        });

        let mut listed: Vec<OpenThread> = Vec::new();
        let mut sessions = HashSet::new();
        let mut threads = HashSet::new();
        for (driver, native, thread) in provider_rows.chain(legacy_rows) {
            let Some(thread) = open(thread) else {
                continue;
            };
            // a native id that is not a UUID (or Cursor `agent-<uuid>`) is no
            // session homebased reads
            let Some(session) = ProviderThread::from_driver_native(driver, native) else {
                continue;
            };
            if sessions.contains(&session.id()) || threads.contains(thread.id.as_str()) {
                continue;
            }
            sessions.insert(session.id());
            threads.insert(thread.id.as_str());
            listed.push(OpenThread {
                session,
                t3_thread: thread.id.clone(),
                title: thread.title.clone(),
                settled: false,
                details: thread.details.clone(),
            });
        }
        listed
    }
}

/// Newest `updated_at` first, then row order, as T3's queries break ties
fn newest_first(a: &NativeRow, b: &NativeRow) -> std::cmp::Ordering {
    b.updated_at.cmp(&a.updated_at).then(a.rowid.cmp(&b.rowid))
}

/// Every task's child whose newest task node ended
fn finished_tasks(tables: &Tables) -> HashSet<String> {
    let Some(subagents) = &tables.subagents else {
        return HashSet::new();
    };
    let mut newest: HashMap<&str, &SubagentRecord> = HashMap::new();
    for task in subagents.values().filter(|task| task.task) {
        let Some(child) = task.child.as_deref() else {
            continue;
        };
        let key = |task: &SubagentRecord| (task.order_key.clone(), task.id.clone());
        newest
            .entry(child)
            .and_modify(|current| {
                if key(task) > key(current) {
                    *current = task;
                }
            })
            .or_insert(task);
    }
    newest
        .into_iter()
        .filter(|(_, task)| !task.live())
        .map(|(child, _)| child.to_owned())
        .collect()
}

/// Parents of tasks that may wake them under a run that still takes reports
fn wakes_due(tables: &Tables) -> HashSet<String> {
    tables
        .subagents
        .iter()
        .flat_map(HashMap::values)
        .filter(|task| task.may_wake)
        .filter(|task| {
            task.run
                .as_ref()
                .is_some_and(|run| tables.open_runs.get(run) == Some(&true))
        })
        .map(|task| task.parent.clone())
        .collect()
}

/// The session T3 runs `record`'s next turn in: its active provider thread
/// while that is of the selected instance and has a native id homebased reads
fn session_of(tables: &Tables, record: &ThreadRecord) -> Option<ProviderThread> {
    let active = tables
        .providers
        .get(record.active_provider_thread.as_deref()?)?;
    if Some(&active.instance) != record.selected_instance.as_ref() {
        return None;
    }
    ProviderThread::from_driver_native(&active.driver, active.native.as_deref()?)
}

/// Display details of `record`, empty when its payload is not JSON
fn details_of(tables: &Tables, record: &ThreadRecord) -> ThreadDetails {
    let Some(display) = &record.display else {
        return ThreadDetails::default();
    };
    let project = record
        .project
        .as_deref()
        .and_then(|project| tables.projects.get(project));
    ThreadDetails {
        project: project.map(|project| project.title.clone()),
        workspace: display
            .worktree
            .clone()
            .or_else(|| project.map(|project| project.workspace_root.clone())),
        branch: display.branch.clone(),
        model: display.model.clone(),
        effort: display.effort.clone(),
        // a deleted parent still names the thread
        parent_title: record
            .parent
            .as_deref()
            .and_then(|parent| tables.threads.get(parent))
            .map(|parent| parent.title.clone()),
        pull_request: display
            .pr_number
            .zip(display.pr_url.clone())
            .map(|(number, url)| PullRequest {
                number,
                url,
                state: display.pr_state.clone(),
            }),
        created_at: Some(record.created_at.clone()),
    }
}
