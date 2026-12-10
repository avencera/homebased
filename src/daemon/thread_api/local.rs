//! Thread lookup on this machine: T3 threads, archived ones included, Claude
//! Code sessions and Codex threads outside T3, and homebased worker sessions
//!
//! Everything here reads files and SQLite, so callers run it off the async
//! runtime. Only the matched threads' transcript or rollout tails are read

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, OnceLock};

use chrono::{DateTime, Utc};

use crate::callback::destination::claude_session_ids;
use crate::callback::session_files::Missing;
use crate::callback::stale_context::{CodexRollouts, ContextUse, Resumption};
use crate::child_thread::{Lineage, LinkView, OpenWork};
use crate::domain::ThreadId;
use crate::machine::MachineId;
use crate::store::{OwedTarget, WorkerThread};
use crate::t3::{
    Freshness, ProviderThread, T3Env, T3Snapshot, T3Thread, environment_id, thread_index,
};
use crate::thread_ref::{
    ACTIVE_WITHOUT_T3, Caller, Provider, ThreadContext, ThreadHost, ThreadRef, ThreadState, t3_link,
};
use crate::thread_title::TitleSources;

/// What the daemon knows about this machine's threads before reading any file
pub(crate) struct LocalSources {
    /// Where this machine's T3, Claude, and Codex state lives
    pub(crate) env: T3Env,
    /// This machine
    pub(crate) machine: MachineId,
    /// Its name
    pub(crate) machine_name: String,
    /// Worker sessions of local tasks
    pub(crate) workers: Vec<WorkerThread>,
    /// Threads that homebased tasks or jobs still owe events
    pub(crate) waiting: HashSet<ThreadId>,
    /// Threads a sleep holds work for, which its final event or an alert wakes
    pub(crate) sleeping: HashSet<ThreadId>,
    /// Stores that title sessions outside T3
    pub(crate) titles: Option<TitleSources>,
    /// Child-thread links this machine holds
    pub(crate) links: Vec<LinkView>,
}

/// One snapshot of this machine's threads
pub(crate) struct LocalIndex {
    sources: LocalSources,
    environment: Option<String>,
    t3: Arc<T3Snapshot>,
    /// T3 threads here whose earlier session homebased work still owes
    /// events, as for a thread imported with a session it no longer runs
    owed_earlier: HashSet<String>,
    /// T3 threads here whose current or earlier session a sleep holds work for
    sleeping: HashSet<String>,
    // walking every Codex session or Claude project is skipped unless a lookup needs it
    rollouts: OnceLock<CodexRollouts>,
    claude: OnceLock<Vec<ThreadId>>,
    antigravity: OnceLock<Vec<ThreadId>>,
    cursor: OnceLock<Vec<ThreadId>>,
    now: DateTime<Utc>,
}

/// A thread found here, before its context is read
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Found {
    T3(usize),
    Session(ProviderThread),
}

impl LocalIndex {
    /// Read T3's thread index once, as fresh as `freshness` asks
    ///
    /// # Errors
    ///
    /// When T3's state exists but cannot be read now. Without its threads a
    /// lookup would report T3 threads as gone, which ends their watches
    pub(crate) fn load(
        sources: LocalSources,
        now: DateTime<Utc>,
        freshness: Freshness,
    ) -> Result<Self, String> {
        let t3 = thread_index(&sources.env, freshness)?;
        // a session a T3 thread runs now is matched directly, so only the
        // few others need a lookup of the thread that owns them
        let current: HashSet<ThreadId> = t3
            .threads()
            .iter()
            .filter_map(|thread| thread.session.map(ProviderThread::id))
            .collect();
        let owed_earlier = sources
            .waiting
            .iter()
            .filter(|session| !current.contains(session))
            .filter_map(|session| t3.owning_thread(*session).map(str::to_owned))
            .collect();
        let sleeping = sources
            .sleeping
            .iter()
            .filter_map(|session| {
                let current = t3
                    .threads()
                    .iter()
                    .find(|thread| thread.session.map(ProviderThread::id) == Some(*session));
                match current {
                    Some(thread) => Some(thread.id.clone()),
                    None => t3.owning_thread(*session).map(str::to_owned),
                }
            })
            .collect();
        Ok(Self {
            environment: environment_id(&sources.env),
            owed_earlier,
            sleeping,
            sources,
            t3,
            rollouts: OnceLock::new(),
            claude: OnceLock::new(),
            antigravity: OnceLock::new(),
            cursor: OnceLock::new(),
            now,
        })
    }

    /// Where this machine's T3, Claude, and Codex state lives
    pub(crate) fn env(&self) -> &T3Env {
        &self.sources.env
    }

    /// When the index was read
    pub(crate) fn now(&self) -> DateTime<Utc> {
        self.now
    }

    fn home(&self) -> &Path {
        &self.sources.env.home
    }

    fn rollouts(&self) -> &CodexRollouts {
        self.rollouts
            .get_or_init(|| CodexRollouts::scan(&self.sources.env.home))
    }

    fn claude_sessions(&self) -> &[ThreadId] {
        self.claude.get_or_init(|| {
            let mut ids: Vec<ThreadId> = claude_session_ids(&self.home().join(".claude"))
                .into_iter()
                .map(ThreadId)
                .collect();
            ids.sort_unstable_by_key(|id| id.0);
            ids.dedup();
            ids
        })
    }

    fn antigravity_sessions(&self) -> &[ThreadId] {
        self.antigravity.get_or_init(|| {
            let mut ids = crate::t3::antigravity_session_ids(&self.home().join(".t3/userdata"));
            ids.sort_unstable_by_key(|id| id.0);
            ids.dedup();
            ids
        })
    }

    fn cursor_sessions(&self) -> &[ThreadId] {
        self.cursor.get_or_init(|| {
            let mut ids = crate::t3::cursor_session_ids(&self.home().join(".t3/userdata"));
            ids.sort_unstable_by_key(|id| id.0);
            ids.dedup();
            ids
        })
    }

    /// Every thread here that `reference` names
    ///
    /// A bare UUID matches a T3 id and a session alike, and both on the same
    /// T3 thread count once. With `prefixes`, UUID-shaped text also matches
    /// the start of T3 ids and session ids
    pub(crate) fn find(&self, reference: &ThreadRef, prefixes: bool) -> Vec<ThreadContext> {
        let mut found: Vec<Found> = Vec::new();
        let mut add = |item: Found| {
            if !found.contains(&item) {
                found.push(item);
            }
        };
        match reference {
            // the resolver maps a chip to its thread before asking any machine
            ThreadRef::Chip { .. } => {}
            ThreadRef::T3 {
                environment,
                thread,
            } => {
                // a link from another machine's T3 names nothing here
                if let (Some(wanted), Some(local)) = (environment, &self.environment)
                    && wanted != local
                {
                    return Vec::new();
                }
                let decoded = percent_decode(thread);
                for (index, t3) in self.t3.threads().iter().enumerate() {
                    if t3.id == *thread || decoded.as_deref() == Some(t3.id.as_str()) {
                        add(Found::T3(index));
                    }
                }
            }
            ThreadRef::Id(id) => {
                for (index, t3) in self.t3.threads().iter().enumerate() {
                    if t3.id == *id {
                        add(Found::T3(index));
                    }
                }
                if let Some(uuid) = reference.uuid() {
                    let session = ThreadId(uuid);
                    let mut owned = false;
                    for (index, t3) in self.t3.threads().iter().enumerate() {
                        if t3.session.map(ProviderThread::id) == Some(session) {
                            owned = true;
                            add(Found::T3(index));
                        }
                    }
                    // a lookup by id probes again, as the session may have
                    // written its transcript since a scan last looked
                    if !owned {
                        if ContextUse::claude_transcript_exists(
                            self.home(),
                            session,
                            Missing::Probe,
                        ) {
                            add(Found::Session(ProviderThread::Claude(session)));
                        } else if self.rollouts().ids().any(|id| id == session) {
                            add(Found::Session(ProviderThread::Codex(session)));
                        } else if self
                            .antigravity_sessions()
                            .binary_search_by_key(&session.0, |id| id.0)
                            .is_ok()
                        {
                            add(Found::Session(ProviderThread::Antigravity(session)));
                        } else if self
                            .cursor_sessions()
                            .binary_search_by_key(&session.0, |id| id.0)
                            .is_ok()
                        {
                            add(Found::Session(ProviderThread::Cursor(session)));
                        } else if let Some(worker) = self.worker(session) {
                            // a Claude worker saves no transcript unless asked,
                            // yet its task knows the session it runs
                            add(Found::Session(match worker.provider {
                                Provider::Claude => ProviderThread::Claude(session),
                                Provider::Codex => ProviderThread::Codex(session),
                                Provider::Antigravity => ProviderThread::Antigravity(session),
                                Provider::Cursor => ProviderThread::Cursor(session),
                            }));
                        }
                    }
                } else if prefixes && let Some(prefix) = reference.uuid_prefix() {
                    // a session id prints in lowercase, while a T3 id is opaque
                    // and keeps its case; `agent-<prefix>` narrows to Cursor
                    let cursor_only = prefix.starts_with(crate::t3::CURSOR_NATIVE_PREFIX);
                    let session_prefix = prefix
                        .strip_prefix(crate::t3::CURSOR_NATIVE_PREFIX)
                        .unwrap_or(prefix)
                        .to_ascii_lowercase();
                    let session_prefix = session_prefix.as_str();
                    let mut owned = HashSet::new();
                    for (index, t3) in self.t3.threads().iter().enumerate() {
                        let session = t3.session.map(ProviderThread::id);
                        owned.extend(session);
                        let session_matches = t3.session.is_some_and(|session| {
                            (!cursor_only || matches!(session, ProviderThread::Cursor(_)))
                                && session.id().to_string().starts_with(session_prefix)
                        });
                        if t3.id.starts_with(prefix) || session_matches {
                            add(Found::T3(index));
                        }
                    }
                    if !cursor_only {
                        for session in self.claude_sessions() {
                            if !owned.contains(session)
                                && session.to_string().starts_with(session_prefix)
                            {
                                add(Found::Session(ProviderThread::Claude(*session)));
                            }
                        }
                        for session in self.rollouts().ids() {
                            if !owned.contains(&session)
                                && session.to_string().starts_with(session_prefix)
                            {
                                add(Found::Session(ProviderThread::Codex(session)));
                            }
                        }
                        for session in self.antigravity_sessions() {
                            if !owned.contains(session)
                                && session.to_string().starts_with(session_prefix)
                            {
                                add(Found::Session(ProviderThread::Antigravity(*session)));
                            }
                        }
                    }
                    for session in self.cursor_sessions() {
                        if !owned.contains(session)
                            && session.to_string().starts_with(session_prefix)
                        {
                            add(Found::Session(ProviderThread::Cursor(*session)));
                        }
                    }
                    if !cursor_only {
                        // a worker with no transcript or rollout yet, as for a whole id
                        for worker in &self.sources.workers {
                            if !owned.contains(&worker.thread)
                                && worker.thread.to_string().starts_with(session_prefix)
                            {
                                add(Found::Session(match worker.provider {
                                    Provider::Claude => ProviderThread::Claude(worker.thread),
                                    Provider::Codex => ProviderThread::Codex(worker.thread),
                                    Provider::Antigravity => {
                                        ProviderThread::Antigravity(worker.thread)
                                    }
                                    Provider::Cursor => ProviderThread::Cursor(worker.thread),
                                }));
                            }
                        }
                    }
                }
            }
        }
        found.into_iter().map(|item| self.context(item)).collect()
    }

    /// The caller's T3 thread here, by its T3 id or by the session T3 runs for it
    pub(crate) fn caller_t3(&self, caller: &Caller) -> Option<String> {
        if let Some(thread) = &caller.t3_thread {
            return Some(thread.clone());
        }
        let session = caller.session?;
        self.t3
            .threads()
            .iter()
            .find(|t3| t3.session.map(ProviderThread::id) == Some(session))
            .map(|t3| t3.id.clone())
    }

    /// T3 threads here that `parent` started as subagents, newest first, then
    /// those it launched with `t3 launch --child`, oldest first; with `live`,
    /// only those not settled, archived, or done with their task
    ///
    /// A fork names its source as its parent too, but it is no delegate, so it
    /// is left out: a `--children` compact watch must never reach it. A
    /// launched child is matched by its parent's T3 id alone, since a peer
    /// asks with nothing else
    pub(crate) fn children(&self, parent: &str, live: bool) -> Vec<ThreadContext> {
        let delegates = self
            .t3
            .threads()
            .iter()
            .enumerate()
            .filter(|(_, t3)| t3.delegate && t3.parent.as_deref() == Some(parent))
            .map(|(index, _)| index);
        let launched = self
            .sources
            .links
            .iter()
            .filter(|link| {
                link.lineage.parent.t3_thread == parent
                    && link.lineage.child.machine == self.sources.machine
            })
            .filter_map(|link| {
                self.t3
                    .threads()
                    .iter()
                    .position(|t3| t3.id == link.lineage.child.t3_thread)
            });
        delegates
            .chain(launched)
            .map(|index| self.context(Found::T3(index)))
            .filter(|child| !live || !child.put_away())
            .collect()
    }

    /// Children the T3 thread `parent` here launched that still owe it a
    /// report, by the rule of [`LinkView::owes_report`]
    ///
    /// A child on another machine counts until its report arrives or this
    /// machine's scan closes its link
    pub(crate) fn open_children(&self, parent: &str) -> Vec<&LinkView> {
        self.sources
            .links
            .iter()
            .filter(|link| {
                link.lineage.parent.machine == self.sources.machine
                    && link.lineage.parent.t3_thread == parent
            })
            .filter(|link| link.owes_report(self.child_put_away(link)))
            .collect()
    }

    /// The T3 thread here that runs as `caller`, if T3 has it
    pub(crate) fn caller_t3_here(&self, caller: &Caller) -> Option<&T3Thread> {
        let id = self.caller_t3(caller)?;
        self.t3.thread(&id)
    }

    /// What keeps the T3 thread `t3` here from reporting to its parent, as
    /// far as this machine can tell, and the links to its children on other
    /// machines, which only their machines can rule out
    ///
    /// `owed` is every task and job that still owes a thread events, and
    /// every sleep hold; those of any session of `t3`, current or earlier,
    /// count
    pub(crate) fn open_work(
        &self,
        t3: &T3Thread,
        owed: &[OwedTarget],
    ) -> (Vec<OpenWork>, Vec<Lineage>) {
        let current = t3.session.map(ProviderThread::id);
        let mut ours: HashMap<ThreadId, bool> = HashMap::new();
        let mut open: Vec<OpenWork> = Vec::new();
        for target in owed {
            let owed_here = *ours.entry(target.thread).or_insert_with(|| {
                current == Some(target.thread)
                    || self.t3.owning_thread(target.thread) == Some(t3.id.as_str())
            });
            if owed_here && !open.contains(&target.work) {
                open.push(target.work.clone());
            }
        }
        if self.t3.wakes_due().contains(&t3.id) {
            open.push(OpenWork::Subagent);
        }

        let mut remote = Vec::new();
        for link in self.open_children(&t3.id) {
            if link.lineage.child.machine == self.sources.machine {
                open.push(OpenWork::Child {
                    child: link.lineage.child.clone(),
                });
            } else {
                remote.push(link.lineage.clone());
            }
        }
        (open, remote)
    }

    /// Whether this machine sees the child of `link` archived, deleted, or
    /// settled; a child on another machine is never seen so
    fn child_put_away(&self, link: &LinkView) -> bool {
        if link.lineage.child.machine != self.sources.machine {
            return false;
        }
        self.t3
            .threads()
            .iter()
            .find(|t3| t3.id == link.lineage.child.t3_thread)
            .is_none_or(|t3| t3.archived || (t3.settled && !t3.running))
    }

    /// The link that names the T3 thread `t3` here as a child
    fn link_of(&self, t3: &str) -> Option<&LinkView> {
        self.sources.links.iter().find(|link| {
            link.lineage.child.machine == self.sources.machine && link.lineage.child.t3_thread == t3
        })
    }

    /// Whether something other than a watch event will wake the caller whose
    /// session is `session` and whose T3 thread here is `t3`: a homebased task
    /// or job that still owes it events, a delegated task T3 is due to report
    /// to it, or a child thread that owes it a report
    ///
    /// A live child alone is no proof: stopping the parent's run disposes of
    /// its tasks' reports, even of those still running
    ///
    /// The session T3 runs the thread in now counts too, since tasks submitted
    /// after a provider switch call back to that one
    pub(crate) fn wake_owed(&self, session: ThreadId, t3: Option<&str>) -> bool {
        let current = t3.and_then(|id| self.t3.thread(id)?.session);
        let owed_events = std::iter::once(session)
            .chain(current.map(ProviderThread::id))
            .any(|session| self.sources.waiting.contains(&session));
        owed_events
            || t3.is_some_and(|t3| {
                self.t3.wakes_due().contains(t3) || !self.open_children(t3).is_empty()
            })
    }

    /// The task worker of `session`; follow-ups share a Codex thread, and the
    /// one that runs is the one whose state counts
    fn worker(&self, session: ThreadId) -> Option<&WorkerThread> {
        self.sources
            .workers
            .iter()
            .filter(|worker| worker.thread == session)
            .max_by_key(|worker| worker.running)
    }

    /// What the T3 thread `t3` here is doing, which T3's records and
    /// homebased work decide without its transcript or rollout
    fn t3_state(&self, t3: &T3Thread) -> ThreadState {
        let session = t3.session.map(ProviderThread::id);
        // a homebased task can resume a T3 thread's session, and runs it
        // while T3 records no run
        let worker_runs = session
            .and_then(|id| self.worker(id))
            .is_some_and(|worker| worker.running);
        // a delegated task T3 will report, or a child thread's report, wakes
        // the thread as surely as a homebased task, so a coordinator waiting
        // on its delegates or children is not idle
        let waiting = session.is_some_and(|id| self.sources.waiting.contains(&id))
            || self.owed_earlier.contains(&t3.id)
            || self.t3.wakes_due().contains(&t3.id)
            || !self.open_children(&t3.id).is_empty();
        if t3.archived {
            ThreadState::Archived
        } else if t3.running || worker_runs {
            ThreadState::Running
        } else if waiting {
            ThreadState::Waiting
        } else if t3.settled {
            ThreadState::Settled
        } else {
            ThreadState::Idle
        }
    }

    /// Sessions of the T3 threads here due a warm idle compaction at the
    /// index's time, each with its context
    ///
    /// A thread qualifies when it runs no turn and will likely run again: a
    /// homebased task or job, or a delegated task T3 will report, owes it a
    /// wake, or it is idle open work, as an interactive thread waiting on the
    /// user is. A settled or archived thread, and a delegate whose task ended,
    /// rarely runs again, so a compaction would cost more than the cache
    /// rewrite it might save. Its transcript or rollout must then show it idle
    /// inside the window [`ContextUse::idle_compaction_due`] allows, at the
    /// lower size of a thread a sleep holds work for
    pub(crate) fn idle_compaction_due(&self) -> Vec<(ProviderThread, ContextUse)> {
        self.t3
            .threads()
            .iter()
            .filter(|t3| match self.t3_state(t3) {
                ThreadState::Waiting => true,
                ThreadState::Idle => !t3.task_finished,
                _ => false,
            })
            .filter_map(|t3| Some((t3.session?, self.resumption(t3))))
            .filter(|(session, _)| session.auto_compacts())
            .filter_map(|(session, resumption)| {
                let usage = match session {
                    ProviderThread::Claude(id) => {
                        ContextUse::read_claude(self.home(), id, Missing::Recent)
                    }
                    ProviderThread::Codex(id) => self.rollouts().context(id),
                    ProviderThread::Antigravity(_) | ProviderThread::Cursor(_) => None,
                }?;
                usage
                    .idle_compaction_due(self.now, resumption)
                    .then_some((session, usage))
            })
            .collect()
    }

    /// How sure it is that T3 thread `t3` runs again
    fn resumption(&self, t3: &T3Thread) -> Resumption {
        Resumption::of(self.sleeping.contains(&t3.id))
    }

    fn context(&self, found: Found) -> ThreadContext {
        let (t3, session) = match found {
            Found::T3(index) => (
                Some(&self.t3.threads()[index]),
                self.t3.threads()[index].session,
            ),
            Found::Session(session) => (None, Some(session)),
        };
        let usage = session.and_then(|session| match session {
            // a lookup someone asked for, unlike a scan, looks again for a
            // transcript a scan just missed
            ProviderThread::Claude(id) => {
                ContextUse::read_claude_with_compaction(self.home(), id, Missing::Probe)
            }
            ProviderThread::Codex(id) => self.rollouts().context_with_compaction(id),
            ProviderThread::Antigravity(id) => {
                ContextUse::read_antigravity_with_compaction(self.home(), id)
            }
            ProviderThread::Cursor(id) => ContextUse::read_cursor_with_compaction(self.home(), id),
        });
        let session_id = session.map(ProviderThread::id);
        let worker = session_id.and_then(|id| self.worker(id));
        // usage needs a request in the tail, so it cannot tell a missing record
        // apart; a running worker's session is live with or without one
        let session_exists = session.map(|session| {
            worker.is_some_and(|worker| worker.running)
                || match session {
                    ProviderThread::Claude(id) => {
                        // the read above just probed, so its finding stands
                        usage.is_some()
                            || ContextUse::claude_transcript_exists(
                                self.home(),
                                id,
                                Missing::Recent,
                            )
                    }
                    ProviderThread::Codex(id) => {
                        usage.is_some() || self.rollouts().ids().any(|known| known == id)
                    }
                    ProviderThread::Antigravity(id) => {
                        t3.is_some()
                            || usage.is_some()
                            || crate::t3::maps_session(self.env(), ProviderThread::Antigravity(id))
                    }
                    ProviderThread::Cursor(id) => {
                        t3.is_some()
                            || usage.is_some()
                            || crate::t3::maps_session(self.env(), ProviderThread::Cursor(id))
                    }
                }
        });
        let host = match (t3, worker) {
            (Some(_), _) => ThreadHost::T3,
            (None, Some(_)) => ThreadHost::Worker,
            (None, None) => ThreadHost::Terminal,
        };
        let waiting = session_id.is_some_and(|id| self.sources.waiting.contains(&id));
        let state = match (t3, &usage) {
            (Some(t3), _) => self.t3_state(t3),
            // a running task's agent can sit in a long tool call without writing
            (None, _) if worker.is_some_and(|worker| worker.running) => ThreadState::Running,
            (None, None) => ThreadState::Unknown,
            (None, Some(usage)) if self.now - usage.last_active() < ACTIVE_WITHOUT_T3 => {
                ThreadState::Running
            }
            (None, Some(_)) if waiting => ThreadState::Waiting,
            (None, Some(_)) => ThreadState::Idle,
        };
        let title = match (t3, session_id, &self.sources.titles) {
            (Some(t3), _, _) => Some(t3.title.clone()),
            (None, Some(id), Some(titles)) => titles.titles(&[id]).into_iter().next().flatten(),
            (None, _, _) => None,
        };
        let tokens = usage.as_ref().map(ContextUse::tokens);
        let context_window = usage.as_ref().and_then(ContextUse::context_window);
        let percent = tokens
            .zip(context_window)
            .filter(|(_, window)| *window > 0)
            // display only, so float rounding is fine
            .map(|(tokens, window)| tokens as f64 * 100.0 / window as f64);
        ThreadContext {
            reference: None,
            machine: self.sources.machine,
            machine_name: self.sources.machine_name.clone(),
            host,
            provider: session.map(Into::into),
            session: session_id,
            session_exists,
            t3_thread: t3.map(|t3| t3.id.clone()),
            t3_link: t3
                .zip(self.environment.as_deref())
                .map(|(t3, environment)| t3_link(environment, &t3.id)),
            title,
            state,
            task_finished: t3.is_some_and(|t3| t3.task_finished),
            settled: t3.is_some_and(|t3| t3.settled),
            tokens,
            tokens_estimated: usage.as_ref().is_some_and(ContextUse::tokens_estimated),
            context_window,
            percent,
            last_active: usage.as_ref().map(ContextUse::last_active),
            cache_warm: session
                .filter(|session| session.auto_compacts())
                .and_then(|_| usage.as_ref().map(|usage| usage.cache_warm(self.now))),
            compacted_at: usage.as_ref().and_then(ContextUse::compacted_at),
            parent_t3_thread: t3.and_then(|t3| t3.parent.clone()),
            child_thread: t3.and_then(|t3| self.link_of(&t3.id)).map(LinkView::info),
            details: t3.map(|t3| t3.details.clone()).unwrap_or_default(),
        }
    }
}

/// `text` with `%XX` escapes decoded, when it has any and they decode to UTF-8
///
/// Chip text and links can carry an id escaped, while T3 stores it raw
fn percent_decode(text: &str) -> Option<String> {
    if !text.contains('%') {
        return None;
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && let Some(hex) = text.get(index + 1..index + 3)
            && let Ok(byte) = u8::from_str_radix(hex, 16)
        {
            out.push(byte);
            index += 3;
            continue;
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::fs;
    use std::path::Path;

    use chrono::{TimeDelta, Utc};
    use serde_json::json;

    use super::{LocalIndex, LocalSources};
    use crate::callback::session_files::Missing;
    use crate::callback::stale_context::ContextUse;
    use crate::callback::stale_context::codex_rollout::{rollout, token_count};
    use crate::domain::{TaskId, ThreadId};
    use crate::machine::MachineId;
    use crate::store::WorkerThread;
    use crate::t3::test_support::V2State;
    use crate::t3::{Freshness, T3Env};
    use crate::thread_ref::{Caller, Provider, ThreadContext, ThreadHost, ThreadRef, ThreadState};

    const A: &str = "0199aaaa-1111-7000-8000-000000000001";
    const SESSION_A: &str = "0199aaaa-2222-7000-8000-000000000002";
    const B: &str = "mcp:launch:8bd44cf5";
    const SESSION_B: &str = "0199bbbb-2222-7000-8000-000000000003";
    const C: &str = "thread:delegated-task:a:b";
    const SESSION_C: &str = "0199cccc-2222-7000-8000-000000000004";
    const D: &str = "mcp:0199dddd-1111-7000-8000-000000000005";
    const F: &str = "mcp:launch:feed";
    // a fork of A, which T3 also records with A as its parent
    const G: &str = "mcp:launch:fork";
    // delegates of A whose tasks ended: one done, one sent a new task since,
    // and one whose run still finishes up after its task ended
    const DONE: &str = "thread:delegated-task:done";
    const RESENT: &str = "thread:delegated-task:resent";
    const WRAPPING: &str = "thread:delegated-task:wrapping";
    const TERMINAL: &str = "0199eeee-2222-7000-8000-000000000006";
    const WORKER: &str = "0199ffff-2222-7000-8000-000000000007";

    /// Claude transcript whose last request carried `tokens` `minutes_ago`
    fn transcript(home: &Path, session: &str, minutes_ago: i64, tokens: u64) {
        let project = home.join(".claude/projects/-work");
        fs::create_dir_all(&project).unwrap();
        let line = json!({
            "type": "assistant",
            "timestamp": (Utc::now() - TimeDelta::minutes(minutes_ago)).to_rfc3339(),
            "message": { "usage": { "input_tokens": 2, "cache_read_input_tokens": tokens } }
        });
        fs::write(project.join(format!("{session}.jsonl")), line.to_string()).unwrap();
    }

    fn index(home: &Path) -> LocalIndex {
        let userdata = home.join(".t3/userdata");
        fs::create_dir_all(&userdata).unwrap();
        fs::write(userdata.join("environment-id"), "env-here\n").unwrap();
        let child_of_a = |settled: bool| {
            let mut payload = json!({ "lineage": {
                "parentThreadId": A, "relationshipToParent": "subagent"
            }});
            if settled {
                payload["settledOverride"] = json!("settled");
            }
            payload
        };
        V2State::create(&state_path(home))
            .thread(A, "uuid thread", false)
            .native("codex", SESSION_A, A)
            .thread(B, "launched", false)
            .native("claudeAgent", SESSION_B, B)
            .run(B, 1, "running", "go")
            .thread(C, "delegated", false)
            .payload(C, &child_of_a(true))
            .native("claudeAgent", SESSION_C, C)
            .thread(D, "archived child", true)
            .payload(D, &child_of_a(false))
            // a T3 id that is also another thread's session, which a bare UUID cannot tell apart
            .thread(SESSION_B, "lookalike", false)
            .thread(F, "fresh child", false)
            .payload(F, &child_of_a(false))
            .thread(G, "fork of A", false)
            .payload(
                G,
                &json!({ "lineage": { "parentThreadId": A, "relationshipToParent": "fork" } }),
            )
            .thread(DONE, "done child", false)
            .payload(DONE, &child_of_a(false))
            .task(A, DONE, "node:done", "completed", "2026-11-08T10:00:00Z")
            .thread(RESENT, "resent child", false)
            .payload(RESENT, &child_of_a(false))
            .task(
                A,
                RESENT,
                "node:resent-1",
                "completed",
                "2026-11-08T10:00:00Z",
            )
            .task(
                A,
                RESENT,
                "node:resent-2",
                "running",
                "2026-11-08T11:00:00Z",
            )
            .thread(WRAPPING, "wrapping child", false)
            .payload(WRAPPING, &child_of_a(false))
            .task(
                A,
                WRAPPING,
                "node:wrapping",
                "failed",
                "2026-11-08T10:00:00Z",
            )
            .run(WRAPPING, 1, "running", "go")
            // a follow-up queued behind that run and cancelled hides nothing
            .run(WRAPPING, 2, "cancelled", "more");
        rollout(home, SESSION_A, &[token_count(Utc::now(), 120_000, 0)]);
        transcript(home, SESSION_B, 1, 90_000);
        transcript(home, SESSION_C, 30, 10_000);
        transcript(home, TERMINAL, 10, 200_000);
        rollout(
            home,
            WORKER,
            &[token_count(Utc::now() - TimeDelta::hours(1), 5_000, 0)],
        );
        LocalIndex::load(sources(home), Utc::now(), Freshness::Latest).unwrap()
    }

    fn sources(home: &Path) -> LocalSources {
        LocalSources {
            env: T3Env::new(home.to_path_buf(), "/bin".into()),
            machine: MachineId::new(),
            machine_name: "here".into(),
            workers: vec![WorkerThread {
                thread: WORKER.parse().unwrap(),
                task: TaskId::new(),
                running: true,
                provider: crate::thread_ref::Provider::Codex,
            }],
            waiting: HashSet::from([SESSION_A.parse::<ThreadId>().unwrap()]),
            sleeping: HashSet::new(),
            titles: None,
            links: Vec::new(),
        }
    }

    fn state_path(home: &Path) -> std::path::PathBuf {
        home.join(".t3/userdata/statev2.sqlite")
    }

    /// What a lookup found, as (T3 id or session, host, state)
    fn found(
        index: &LocalIndex,
        text: &str,
        prefixes: bool,
    ) -> Vec<(String, ThreadHost, ThreadState)> {
        let reference = ThreadRef::parse(text).unwrap();
        // the resolver maps a chip before the index sees it; with no record, by its `thread_` form
        let reference = reference.chip_fallback().unwrap_or(reference);
        index
            .find(&reference, prefixes)
            .into_iter()
            .map(|thread| (key(&thread), thread.host, thread.state))
            .collect()
    }

    fn key(thread: &ThreadContext) -> String {
        thread
            .t3_thread
            .clone()
            .or_else(|| thread.session.map(|session| session.to_string()))
            .unwrap()
    }

    fn t3(id: &str, state: ThreadState) -> Vec<(String, ThreadHost, ThreadState)> {
        vec![(id.to_owned(), ThreadHost::T3, state)]
    }

    #[test]
    fn a_t3_session_a_running_task_resumes_reads_as_running() {
        let home = tempfile::tempdir().unwrap();
        drop(index(home.path()));
        // T3 records no run for a session a homebased task resumed
        let mut sources = sources(home.path());
        sources.workers.push(WorkerThread {
            thread: SESSION_A.parse().unwrap(),
            task: TaskId::new(),
            running: true,
            provider: crate::thread_ref::Provider::Codex,
        });
        let index = LocalIndex::load(sources, Utc::now(), Freshness::Latest).unwrap();
        assert_eq!(found(&index, A, false), t3(A, ThreadState::Running));
    }

    #[test]
    fn every_reference_form_finds_its_thread() {
        let home = tempfile::tempdir().unwrap();
        let index = index(home.path());

        // T3 chip text, `thread_<id>`, both link schemes, and bare T3 ids of every shape
        assert_eq!(
            found(
                &index,
                &format!("[Thread: delegated; ref=thread_{C}]"),
                false
            ),
            t3(C, ThreadState::Settled)
        );
        assert_eq!(
            found(&index, "thread_thread%3Adelegated-task%3Aa%3Ab", false),
            t3(C, ThreadState::Settled)
        );
        assert_eq!(
            found(&index, &format!("thread_{B}"), false),
            t3(B, ThreadState::Running)
        );
        assert_eq!(
            found(&index, &format!("t3-thread://v2/env-here/{A}"), false),
            t3(A, ThreadState::Waiting)
        );
        assert_eq!(
            found(&index, &format!("t3code://threads/env-here/{B}"), false),
            t3(B, ThreadState::Running)
        );
        assert!(found(&index, &format!("t3-thread://v2/env-elsewhere/{A}"), false).is_empty());
        assert_eq!(found(&index, A, false), t3(A, ThreadState::Waiting));
        assert_eq!(found(&index, B, false), t3(B, ThreadState::Running));
        assert_eq!(found(&index, D, false), t3(D, ThreadState::Archived));

        // a provider UUID names the T3 thread that runs it, once
        assert_eq!(found(&index, SESSION_A, false), t3(A, ThreadState::Waiting));
        // and a UUID that is one thread's id and another's session names both
        assert_eq!(found(&index, SESSION_B, false).len(), 2);

        // sessions outside T3: a terminal session, and a running task's worker
        assert_eq!(
            found(&index, TERMINAL, false),
            vec![(TERMINAL.to_owned(), ThreadHost::Terminal, ThreadState::Idle)]
        );
        assert_eq!(
            found(&index, WORKER, false),
            vec![(WORKER.to_owned(), ThreadHost::Worker, ThreadState::Running)]
        );
        assert!(found(&index, "0199aaaa-9999-7000-8000-000000000009", false).is_empty());

        // prefixes match only when asked, and only UUID-shaped text
        assert!(found(&index, &TERMINAL[..8], false).is_empty());
        assert_eq!(
            found(&index, &TERMINAL[..8], true),
            vec![(TERMINAL.to_owned(), ThreadHost::Terminal, ThreadState::Idle)]
        );
        assert_eq!(
            found(&index, "mcp:0199dddd", true),
            t3(D, ThreadState::Archived)
        );
        assert!(found(&index, "mcp:launch:8bd4", true).is_empty());

        let codex = index.find(&ThreadRef::parse(A).unwrap(), false).remove(0);
        assert_eq!(codex.provider, Some(Provider::Codex));
        assert_eq!(codex.tokens, Some(120_000));
        assert_eq!(codex.context_window, Some(258_400));
        assert_eq!(
            codex.t3_link.as_deref(),
            Some(format!("t3-thread://v2/env-here/{A}").as_str())
        );
    }

    #[test]
    fn children_of_a_caller_are_its_delegates_finished_too_unless_live() {
        let home = tempfile::tempdir().unwrap();
        let index = index(home.path());
        let caller = Caller {
            t3_thread: None,
            session: Some(SESSION_A.parse().unwrap()),
        };
        let parent = index.caller_t3(&caller).unwrap();
        assert_eq!(parent, A);

        let all: HashSet<(String, ThreadState, bool)> = index
            .children(&parent, false)
            .iter()
            .map(|child| (key(child), child.state, child.task_finished))
            .collect();
        // the fork G is the user's own thread, never a delegate to watch or
        // compact; the ledger keeps finished children and tells them apart
        assert_eq!(
            all,
            HashSet::from([
                (C.to_owned(), ThreadState::Settled, false),
                (D.to_owned(), ThreadState::Archived, false),
                (F.to_owned(), ThreadState::Idle, false),
                (DONE.to_owned(), ThreadState::Idle, true),
                (RESENT.to_owned(), ThreadState::Idle, false),
                (WRAPPING.to_owned(), ThreadState::Running, false),
            ])
        );
        let mut live = index.children(&parent, true);
        live.sort_by_key(key);
        let live_keys: Vec<String> = live.iter().map(key).collect();
        // F has no task record, so its states alone decide, as before
        assert_eq!(live_keys, [F, RESENT, WRAPPING]);
        assert_eq!(live[0].parent_t3_thread.as_deref(), Some(A));
        // a child T3 has not started yet has no session and no context
        assert_eq!((live[0].session, live[0].tokens), (None, None));
        let done = index.find(&ThreadRef::parse(DONE).unwrap(), false);
        assert!(
            done[0].human_line().contains(", finished]"),
            "{}",
            done[0].human_line()
        );
    }

    #[test]
    fn a_done_child_that_homebased_work_still_owes_events_is_not_live() {
        const FINISHED: &str = "thread:delegated-task:finished-waiting";
        const SESSION_FINISHED: &str = "0199abcd-3333-7000-8000-000000000001";
        const SETTLED: &str = "thread:delegated-task:settled-waiting";
        const SESSION_SETTLED: &str = "0199abcd-3333-7000-8000-000000000002";
        const WORKING: &str = "thread:delegated-task:working-waiting";
        const SESSION_WORKING: &str = "0199abcd-3333-7000-8000-000000000003";
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        fs::create_dir_all(home.join(".t3/userdata")).unwrap();
        let child = |settled: bool| {
            let mut payload = json!({ "lineage": {
                "parentThreadId": A, "relationshipToParent": "subagent"
            }});
            if settled {
                payload["settledOverride"] = json!("settled");
            }
            payload
        };
        V2State::create(&state_path(home))
            .thread(A, "root", false)
            .native("codex", SESSION_A, A)
            .thread(FINISHED, "finished", false)
            .payload(FINISHED, &child(false))
            .native("codex", SESSION_FINISHED, FINISHED)
            .task(
                A,
                FINISHED,
                "node:finished",
                "completed",
                "2026-11-08T10:00:00Z",
            )
            .thread(SETTLED, "settled", false)
            .payload(SETTLED, &child(true))
            .native("codex", SESSION_SETTLED, SETTLED)
            .thread(WORKING, "working", false)
            .payload(WORKING, &child(false))
            .native("codex", SESSION_WORKING, WORKING);
        // a homebased task owes each child events, so each shows as waiting
        let mut sources = sources(home);
        sources.waiting = [SESSION_FINISHED, SESSION_SETTLED, SESSION_WORKING]
            .into_iter()
            .map(|session| session.parse().unwrap())
            .collect();
        let index = LocalIndex::load(sources, Utc::now(), Freshness::Latest).unwrap();

        let all: HashSet<(String, ThreadState, bool)> = index
            .children(A, false)
            .iter()
            .map(|child| (key(child), child.state, child.done()))
            .collect();
        assert_eq!(
            all,
            HashSet::from([
                (FINISHED.to_owned(), ThreadState::Waiting, true),
                (SETTLED.to_owned(), ThreadState::Waiting, true),
                (WORKING.to_owned(), ThreadState::Waiting, false),
            ])
        );
        let live: HashSet<String> = index.children(A, true).iter().map(key).collect();
        assert_eq!(live, HashSet::from([WORKING.to_owned()]));
    }

    #[test]
    fn a_caller_is_owed_a_wake_by_a_task_t3_will_report_or_by_homebased_work() {
        const CHILD: &str = "thread:delegated-task:spike";
        const NODE: &str = "node:spike";
        const SWITCHED: &str = "0199abcd-4444-7000-8000-000000000002";
        const OTHER: &str = "0199abcd-4444-7000-8000-000000000003";
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        fs::create_dir_all(home.join(".t3/userdata")).unwrap();
        let run = format!("run-{A}-2");
        let session: ThreadId = SESSION_A.parse().unwrap();
        let owed = |waiting: &[&str]| {
            let mut sources = sources(home);
            sources.waiting = waiting.iter().map(|id| id.parse().unwrap()).collect();
            let index = LocalIndex::load(sources, Utc::now(), Freshness::Latest).unwrap();
            let owed = index.wake_owed(session, Some(A));
            // the wake shows in the root's own state too, so a stall watch
            // does not take a root waiting on a delegate for a stalled one
            let root = index.find(&ThreadRef::parse(&format!("thread_{A}")).unwrap(), false);
            let shown_waiting = root.first().map(|root| root.state) == Some(ThreadState::Waiting);
            if waiting.is_empty() || waiting == [SESSION_A] {
                assert_eq!(shown_waiting, owed, "{waiting:?}");
            }
            owed
        };
        // a T3 before delivery states counts a running task
        let state = V2State::create(&state_path(home))
            .thread(A, "root", false)
            .native("codex", SESSION_A, A)
            .thread(CHILD, "spike", false)
            .task(A, CHILD, NODE, "running", "2026-11-08T10:00:00Z");
        // T3 reports a task only through the run that owns it
        assert!(!owed(&[]));
        let state = state.run(A, 2, "completed", "go").task_run(NODE, &run);
        assert!(owed(&[]));

        // stopping the root disposed of the report, so its end wakes nobody
        let state = state.delivery(NODE, Some("disposed"), "always");
        assert!(!owed(&[]));
        let state = state.delivery(NODE, Some("pending"), "settled_only");
        assert!(!owed(&[]));
        // a follow-up filed under a stopped run is disposed of when it ends
        let state = state
            .delivery(NODE, Some("pending"), "always")
            .cohort(&run, "stopped");
        assert!(!owed(&[]));
        let state = state.cohort(&run, "open");
        assert!(owed(&[]));
        // a follow-up paused with its stopped child runs only once resumed
        let state = state.task_status(NODE, "idle");
        assert!(!owed(&[]));
        let state = state.task_status(NODE, "running");
        assert!(owed(&[]));
        // finished, with its report still on the way
        let state = state
            .task_status(NODE, "completed")
            .delivery(NODE, Some("claimed"), "always");
        assert!(owed(&[]));
        let state = state.delivery(NODE, Some("delivered"), "always");
        assert!(!owed(&[]));
        let state = state.delivery(NODE, None, "always");
        assert!(!owed(&[]));

        assert!(owed(&[SESSION_A]));
        assert!(!owed(&[SWITCHED]));
        // a task submitted from the session T3 runs the root in after a switch
        let _state = state.instance("claude", "claudeAgent", SWITCHED, A);
        assert!(owed(&[SWITCHED]));
        assert!(!owed(&[OTHER]));
    }

    #[test]
    fn a_t3_without_task_tables_reads_every_child_by_its_states() {
        let home = tempfile::tempdir().unwrap();
        drop(index(home.path()));
        rusqlite::Connection::open(state_path(home.path()))
            .unwrap()
            .execute_batch("DROP TABLE orchestration_v2_projection_subagents")
            .unwrap();
        let index = LocalIndex::load(sources(home.path()), Utc::now(), Freshness::Latest).unwrap();
        let live: HashSet<String> = index.children(A, true).iter().map(key).collect();
        assert!(live.contains(DONE), "{live:?}");
    }

    #[test]
    fn a_task_table_that_cannot_be_read_fails_the_lookup() {
        let home = tempfile::tempdir().unwrap();
        drop(index(home.path()));
        // the tables are there, so this is a failed read, not an older T3; a
        // blob keeps its type in a text column, and reads as no thread id
        rusqlite::Connection::open(state_path(home.path()))
            .unwrap()
            .execute(
                "UPDATE orchestration_v2_projection_subagents SET child_thread_id = X'2a'
                 WHERE child_thread_id = ?1",
                [DONE],
            )
            .unwrap();
        assert!(LocalIndex::load(sources(home.path()), Utc::now(), Freshness::Latest).is_err());
    }

    #[test]
    fn a_t3_state_that_cannot_be_read_fails_the_lookup() {
        let home = tempfile::tempdir().unwrap();
        drop(index(home.path()));
        // the thread query reads the runs table, which the schema check does not
        rusqlite::Connection::open(state_path(home.path()))
            .unwrap()
            .execute_batch("DROP TABLE orchestration_v2_projection_runs")
            .unwrap();
        // an empty index would report every T3 thread as deleted
        assert!(LocalIndex::load(sources(home.path()), Utc::now(), Freshness::Latest).is_err());

        // a schema without the provider-thread table fails the schema check itself
        std::fs::remove_file(state_path(home.path())).unwrap();
        drop(index(home.path()));
        rusqlite::Connection::open(state_path(home.path()))
            .unwrap()
            .execute_batch("DROP TABLE orchestration_v2_projection_provider_threads")
            .unwrap();
        assert!(LocalIndex::load(sources(home.path()), Utc::now(), Freshness::Latest).is_err());

        // without T3 at all, sessions outside it are still found
        std::fs::remove_file(state_path(home.path())).unwrap();
        let index = LocalIndex::load(sources(home.path()), Utc::now(), Freshness::Latest).unwrap();
        assert_eq!(found(&index, TERMINAL, false).len(), 1);
    }

    #[test]
    fn a_t3_thread_reads_the_session_t3_runs_next() {
        const SWITCHED: &str = "mcp:launch:switched";
        const OLD: &str = "0199abab-2222-7000-8000-00000000000a";
        const NEW: &str = "0199abab-2222-7000-8000-00000000000b";
        const PENDING: &str = "mcp:launch:pending";
        const PENDING_OLD: &str = "0199abab-2222-7000-8000-00000000000c";
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        fs::create_dir_all(home.join(".t3/userdata")).unwrap();
        V2State::create(&state_path(home))
            // switched from Claude to Codex, and has run in Codex since
            .thread(SWITCHED, "switched", false)
            .native("claudeAgent", OLD, SWITCHED)
            .instance("codex", "codex", NEW, SWITCHED)
            // switched too, but the next turn has not started its session yet
            .thread(PENDING, "pending", false)
            .native("claudeAgent", PENDING_OLD, PENDING)
            .select("codex", PENDING);
        transcript(home, OLD, 5, 300_000);
        rollout(home, NEW, &[token_count(Utc::now(), 50_000, 0)]);
        transcript(home, PENDING_OLD, 5, 300_000);
        let index = LocalIndex::load(sources(home), Utc::now(), Freshness::Latest).unwrap();

        let switched = index.find(&ThreadRef::parse(SWITCHED).unwrap(), false);
        assert_eq!(switched.len(), 1);
        assert_eq!(switched[0].session, Some(NEW.parse().unwrap()));
        assert_eq!(switched[0].provider, Some(Provider::Codex));
        assert_eq!(switched[0].tokens, Some(50_000));

        // the old session's size says nothing about the next turn, which starts fresh
        let pending = index.find(&ThreadRef::parse(PENDING).unwrap(), false);
        assert_eq!(pending[0].session, None);
        assert_eq!(pending[0].tokens, None);

        // the session T3 left behind is only a transcript now
        assert_eq!(
            found(&index, OLD, false),
            vec![(OLD.to_owned(), ThreadHost::Terminal, ThreadState::Idle)]
        );
    }

    #[test]
    fn antigravity_thread_resolves_session_context_and_skips_idle_compaction() {
        const T3_AG: &str = "44d1e351-3524-4306-bc02-7efed9f59bba";
        const AG_CONV: &str = "28b8c270-056c-470f-a343-dc1f12e453fe";
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        fs::create_dir_all(home.join(".t3/userdata")).unwrap();
        let now = Utc::now();
        let idle_at = (now - TimeDelta::minutes(57)).to_rfc3339();
        V2State::create(&state_path(home))
            .project("homebased", "/work/homebased")
            .thread(T3_AG, "Antigravity Thread", false)
            .native("antigravity", AG_CONV, T3_AG)
            .context_usage(AG_CONV, 262_144, Some(1_048_576), &idle_at);

        let mut src = sources(home);
        src.waiting.insert(AG_CONV.parse().unwrap());
        let index = LocalIndex::load(src, now, Freshness::Latest).unwrap();

        // lookup works by both T3 thread id and Antigravity conversation UUID
        let by_t3 = index.find(&ThreadRef::parse(T3_AG).unwrap(), false);
        let by_session = index.find(&ThreadRef::parse(AG_CONV).unwrap(), false);
        assert_eq!(by_t3.len(), 1);
        assert_eq!(by_session.len(), 1);
        let ctx = &by_t3[0];
        assert_eq!(ctx.t3_thread.as_deref(), Some(T3_AG));
        assert_eq!(ctx.provider, Some(Provider::Antigravity));
        assert_eq!(ctx.session, Some(AG_CONV.parse().unwrap()));
        assert_eq!(ctx.session_exists, Some(true));
        assert_eq!(ctx.state, ThreadState::Waiting);
        assert_eq!(ctx.tokens, Some(262_144));
        assert_eq!(ctx.context_window, Some(1_048_576));
        assert_eq!(ctx.percent, Some(25.0));
        assert_eq!(ctx.cache_warm, None);
        assert_eq!(by_session[0].t3_thread, ctx.t3_thread);

        // Antigravity is excluded from automatic idle compaction
        assert!(index.idle_compaction_due().is_empty());
    }

    #[test]
    fn cursor_thread_resolves_session_context_and_skips_idle_compaction() {
        const T3_CURSOR: &str = "63968f2f-b735-4059-ab03-7326eee006b8";
        const CURSOR_SESSION: &str = "163a796f-56f3-4bf3-bd3e-94953e4317c4";
        let native_id = format!("agent-{CURSOR_SESSION}");
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        fs::create_dir_all(home.join(".t3/userdata")).unwrap();
        let now = Utc::now();
        let idle_at = (now - TimeDelta::minutes(57)).to_rfc3339();
        V2State::create(&state_path(home))
            .project("warpspec", "/work/warpspec")
            .thread(T3_CURSOR, "Cursor Thread", false)
            .native("cursor", &native_id, T3_CURSOR)
            .context_usage(&native_id, 225_000, Some(300_000), &idle_at);

        let mut src = sources(home);
        src.waiting.insert(CURSOR_SESSION.parse().unwrap());
        let index = LocalIndex::load(src, now, Freshness::Latest).unwrap();

        // lookup works by T3 thread id, bare UUID, `agent-<uuid>`, and `agent-<prefix>`
        let by_t3 = index.find(&ThreadRef::parse(T3_CURSOR).unwrap(), false);
        let by_uuid = index.find(&ThreadRef::parse(CURSOR_SESSION).unwrap(), false);
        let by_agent = index.find(&ThreadRef::parse(&native_id).unwrap(), false);
        let by_agent_prefix = index.find(&ThreadRef::parse("agent-163a796f").unwrap(), true);
        assert_eq!(by_t3.len(), 1);
        assert_eq!(by_uuid.len(), 1);
        assert_eq!(by_agent.len(), 1);
        assert_eq!(by_agent_prefix.len(), 1);
        let ctx = &by_t3[0];
        assert_eq!(ctx.t3_thread.as_deref(), Some(T3_CURSOR));
        assert_eq!(ctx.provider, Some(Provider::Cursor));
        assert_eq!(ctx.session, Some(CURSOR_SESSION.parse().unwrap()));
        assert_eq!(ctx.session_exists, Some(true));
        assert_eq!(ctx.state, ThreadState::Waiting);
        assert_eq!(ctx.tokens, Some(225_000));
        assert_eq!(ctx.context_window, Some(300_000));
        assert_eq!(ctx.percent, Some(75.0));
        assert_eq!(ctx.cache_warm, None);
        assert_eq!(by_uuid[0].t3_thread, ctx.t3_thread);
        assert_eq!(by_agent[0].t3_thread, ctx.t3_thread);
        assert_eq!(by_agent_prefix[0].t3_thread, ctx.t3_thread);

        // Cursor is excluded from automatic idle compaction
        assert!(index.idle_compaction_due().is_empty());
    }

    #[test]
    fn earlier_antigravity_session_is_found_by_uuid_and_prefix_and_compaction_stays_scoped() {
        const T3_AG: &str = "44d1e351-3524-4306-bc02-7efed9f59bba";
        const OLD_CONV: &str = "1111aaaa-056c-470f-a343-dc1f12e453fe";
        const NEW_CONV: &str = "2222bbbb-056c-470f-a343-dc1f12e453fe";
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        fs::create_dir_all(home.join(".t3/userdata")).unwrap();
        let now = Utc::now();
        let old_at = (now - TimeDelta::hours(2)).to_rfc3339();
        let new_at = (now - TimeDelta::minutes(5)).to_rfc3339();
        let state = V2State::create(&state_path(home))
            .project("homebased", "/work/homebased")
            .thread(T3_AG, "Rotating Antigravity Thread", false)
            .native("antigravity", OLD_CONV, T3_AG)
            .context_usage(OLD_CONV, 200_000, Some(1_048_576), &old_at)
            .native("antigravity", NEW_CONV, T3_AG)
            .context_usage(NEW_CONV, 120_000, Some(1_048_576), &new_at);
        drop(state);

        // record a completed compaction on the earlier provider thread only
        let db = rusqlite::Connection::open(state_path(home)).unwrap();
        db.execute_batch(
            "CREATE TABLE orchestration_v2_projection_turn_items (
                turn_item_id TEXT PRIMARY KEY,
                thread_id TEXT NOT NULL,
                provider_thread_id TEXT,
                ordinal INTEGER NOT NULL,
                type TEXT NOT NULL,
                status TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                payload_json TEXT NOT NULL
             );",
        )
        .unwrap();
        let compacted_at = "2026-11-28T10:00:00Z";
        db.execute(
            "INSERT INTO orchestration_v2_projection_turn_items
             (turn_item_id, thread_id, provider_thread_id, ordinal, type, status, updated_at, payload_json)
             VALUES ('item-1', ?1, ?2, 1000001, 'compaction', 'completed', ?3, ?4)",
            rusqlite::params![
                T3_AG,
                format!("provider-thread:{OLD_CONV}"),
                compacted_at,
                serde_json::json!({ "completedAt": compacted_at }).to_string(),
            ],
        )
        .unwrap();
        drop(db);

        let index = LocalIndex::load(sources(home), now, Freshness::Latest).unwrap();

        // active session has no compaction of its own
        let active = index.find(&ThreadRef::parse(T3_AG).unwrap(), false);
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].session, Some(NEW_CONV.parse().unwrap()));
        assert_eq!(active[0].compacted_at, None);

        // earlier session is found by exact UUID and prefix, and keeps its own compaction timestamp
        let by_old_uuid = index.find(&ThreadRef::parse(OLD_CONV).unwrap(), false);
        let by_old_prefix = index.find(&ThreadRef::parse("1111aaaa").unwrap(), true);
        assert_eq!(by_old_uuid.len(), 1);
        assert_eq!(by_old_prefix.len(), 1);
        assert_eq!(by_old_uuid[0].provider, Some(Provider::Antigravity));
        assert_eq!(by_old_uuid[0].session, Some(OLD_CONV.parse().unwrap()));
        assert_eq!(by_old_uuid[0].tokens, Some(200_000));
        assert_eq!(
            by_old_uuid[0].compacted_at.map(|at| at.to_rfc3339()),
            Some("2026-11-28T10:00:00+00:00".to_owned())
        );
        assert_eq!(by_old_prefix[0].session, by_old_uuid[0].session);
    }

    #[test]
    fn a_session_whose_record_is_removed_is_marked_gone_while_t3_still_names_it() {
        let home = tempfile::tempdir().unwrap();
        let index = index(home.path());
        let lookup = |index: &LocalIndex| {
            index
                .find(&ThreadRef::parse(SESSION_B).unwrap(), false)
                .into_iter()
                .find(|thread| thread.t3_thread.as_deref() == Some(B))
                .unwrap()
        };
        assert_eq!(lookup(&index).session_exists, Some(true));

        fs::remove_file(
            home.path()
                .join(format!(".claude/projects/-work/{SESSION_B}.jsonl")),
        )
        .unwrap();
        let index = LocalIndex::load(sources(home.path()), Utc::now(), Freshness::Latest).unwrap();
        let gone = lookup(&index);
        assert_eq!(gone.session, Some(SESSION_B.parse().unwrap()));
        assert_eq!(gone.session_exists, Some(false));
    }

    #[test]
    fn a_lookup_finds_a_t3_session_whose_transcript_a_scan_just_missed() {
        let home = tempfile::tempdir().unwrap();
        let transcript_path = home
            .path()
            .join(format!(".claude/projects/-work/{SESSION_B}.jsonl"));
        let session = SESSION_B.parse().unwrap();
        index(home.path());
        fs::remove_file(&transcript_path).unwrap();
        // a periodic scan remembers the missing transcript for a while
        assert!(ContextUse::read_claude(home.path(), session, Missing::Recent).is_none());

        transcript(home.path(), SESSION_B, 1, 90_000);
        let index = LocalIndex::load(sources(home.path()), Utc::now(), Freshness::Latest).unwrap();
        let found = index.find(&ThreadRef::parse(B).unwrap(), false).remove(0);
        assert_eq!(found.t3_thread.as_deref(), Some(B));
        assert_eq!(found.session_exists, Some(true));
        assert_eq!(found.tokens, Some(90_002));
    }
}
