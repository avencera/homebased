//! Tasks held on their origin until their dependencies succeed
//!
//! A dependency is a task or a GPU queue job that this daemon is the origin
//! for. A job's events reach this origin's job inbox wherever it queued, so a
//! job dependency is met at `JOB_SUCCEEDED` and fails at `JOB_FAILED` or
//! `JOB_CANCELLED`; `JOB_PREEMPTED` queues it again and decides nothing
//!
//! A submit with `after` is admitted here. When every dependency already
//! succeeded it launches as usual; when one is still pending the origin saves
//! a held route with the task UUID it returns. One loop then owns held routes:
//! it launches a route through the ordinary local or remote path once every
//! dependency succeeded, and cancels it before launch as soon as one ended any
//! other way. The loop starts with the daemon, so endings that arrived while
//! the daemon was down apply on start
//!
//! The same loop releases the continuation of a parked agent worker. Its held
//! route waits on the worker's targets under [`ReleaseRule::Ended`], so it
//! launches once every target ended, however each one ended
//!
//! It also owns GPU queue jobs submitted with `after`. Such a job is saved
//! on this origin as held, under the job id its submit returned, and sent to
//! its queue once every dependency succeeded. Any other ending cancels it with a
//! terminal job event before it uses its queue, and a send whose reply was
//! lost is resent under the same id
//!
//! It also sends a remote task submitted with `wait_for_machine`. That route
//! has no dependencies, so it is ready at once, and each launch attempt waits
//! for the machine to answer and then to accept the offer: a laptop declines
//! until someone uses it. Its `coalesce` key cancels the older routes it
//! replaces here too

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::Hash;
use std::time::Duration;

use tokio::time::Instant;

use tracing::{debug, warn};

use super::AppState;
use super::actors::memory::{Demand, Grant, MemoryMsg, TaskCandidate};
use super::actors::store::StoreChanges;
use super::actors::{StoreMsg, SupervisorMsg, call};
use super::api::SubmitBody;
use super::api::views::DependencyView;
use super::cancel_delivery::CancelResponse;
use super::event_sender::{Retry, earliest};
use super::queue_api;
use super::{local_submit, origin_submit};
use crate::dependency::{
    Dependencies, Dependency, DependencyOutcome, DependencyState, HeldCancellation, HeldDecision,
    ReleaseRule, decide,
};
use crate::domain::{ProcessStatus, TaskId, TaskStatus};
use crate::error::AppError;
use crate::invocation::resolve_workload_binary;
use crate::machine::MachineId;
use crate::machine_wait::CoalesceKey;
use crate::memory::MemPeak;
use crate::queue::delivery::{HeldJobEnding, JobRoute, JobSubmission};
use crate::queue::{JobId, Priority};
use crate::spec::{self, NormalizedSpec};
use crate::store::HeldCancel;
use crate::submission::{
    CallbackContext, DependentRoute, GateHold, HeldPhase, NewHeldRoute, OriginRoute,
    SubmissionState,
};

/// How often the loop re-reads held routes while one waits on something
/// outside the store: memory room, a launch in flight, or a CI slot elsewhere
const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// When the release loop must pass again if nothing is committed meanwhile
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pace {
    /// Some route waits on memory room, a launch in flight, or placement
    Poll,
    /// Only a commit or a backoff's end moves anything
    Commit,
}

impl Pace {
    fn or(self, other: Self) -> Self {
        if self == Self::Poll || other == Self::Poll {
            Self::Poll
        } else {
            Self::Commit
        }
    }
}

/// Accept a submit, holding it on this daemon when a dependency is still
/// pending or, with `wait_for_machine`, while its machine is unreachable
pub(super) async fn submit(
    state: &AppState,
    body: SubmitBody,
) -> Result<(TaskId, TaskStatus), AppError> {
    let coalesce = body
        .machine_wait
        .as_ref()
        .and_then(|wait| wait.coalesce.clone());
    let submitted = admit_or_hold(state, body).await?;
    // run supersession only after acceptance succeeds so a replacement rejected
    // by a reachable executor never cancels valid waiting work
    if let Some(key) = coalesce {
        supersede(state, &key, submitted.0).await;
    }
    Ok(submitted)
}

/// Refuse a peak on a task for another machine
///
/// This machine's gate can only measure this machine's memory
pub(super) fn refuse_remote_peak(
    mem_peak: Option<MemPeak>,
    spec: &NormalizedSpec,
) -> Result<(), AppError> {
    if mem_peak.is_none() || spec.machine.is_none() {
        return Ok(());
    }
    Err(AppError::Usage {
        message: "mem_peak holds a task until it fits this machine's memory, so it needs a \
                  task that runs here; drop --machine or mem_peak"
            .into(),
    })
}

async fn admit_or_hold(
    state: &AppState,
    body: SubmitBody,
) -> Result<(TaskId, TaskStatus), AppError> {
    refuse_remote_peak(body.mem_peak, &body.spec)?;
    // a retry resolves against its saved route, held or launched, before the
    // memory limits, so a bar changed since the first
    // submit cannot refuse a task that was already accepted
    let request = body.request;
    if call(&state.store, |reply| StoreMsg::OriginRouteByRequest {
        request,
        reply,
    })
    .await?
    .is_some()
    {
        return launch(state, body).await;
    }
    if let Some(peak) = body.mem_peak {
        state.memory_limits.check_peak(peak)?;
    }
    // a local task without a peak would spend memory a waiting GPU job at its
    // level or higher needs, so it waits for the release loop to admit it
    let yields =
        body.spec.machine.is_none() && body.mem_peak.is_none() && body.machine_wait.is_none() && {
            let priority = body.priority;
            call(&state.memory, |reply| MemoryMsg::Yields { priority, reply })
                .await?
                .is_some()
        };
    if !body.terms().may_hold() && !yields {
        return launch(state, body).await;
    }
    let gate = if yields {
        GateHold::YieldsToGpuJob
    } else {
        GateHold::Terms
    };
    if let Some(after) = &body.after
        && let Admission::Pending = admit(state, after).await?
    {
        return hold(state, body, gate, true).await;
    }
    // the release loop admits it in submit order, behind the work ahead of it
    if body.mem_peak.is_some() || yields {
        return hold(state, body, gate, true).await;
    }
    if body.machine_wait.is_none() {
        return launch(state, body).await;
    }
    hold_and_send(state, body).await
}

/// Hold a task that waits for its machine, then try to send it at once
///
/// Holding first means a send that loses its reply, as when the machine
/// sleeps mid-request, leaves a launching route that the release loop resends
/// under the same task UUID, instead of an unknown acceptance nothing retries
async fn hold_and_send(
    state: &AppState,
    body: SubmitBody,
) -> Result<(TaskId, TaskStatus), AppError> {
    let (task, _) = hold(state, body, GateHold::Terms, false).await?;
    let route = call(&state.store, |reply| StoreMsg::OriginRoute {
        id: task,
        reply,
    })
    .await?
    .ok_or(AppError::RouteNotFound { task })?;
    match origin_submit::release(state, route, true).await {
        Ok(()) | Err(AppError::MachineUnavailable { .. }) => {}
        // the release loop retries it
        Err(error) => debug!(%task, "first send of a task that waits for its machine: {error}"),
    }
    let route = call(&state.store, |reply| StoreMsg::OriginRoute {
        id: task,
        reply,
    })
    .await?
    .ok_or(AppError::RouteNotFound { task })?;
    origin_submit::finish_saved(state, route).await
}

/// Cancel the older waiting tasks that an accepted coalesced submit replaces
///
/// Even if a failure or crash interrupts this step, [`Store::begin_held_launch`]
/// re-checks supersession atomically before launching any coalesced route
async fn supersede(state: &AppState, key: &CoalesceKey, by: TaskId) {
    if let Err(error) = try_supersede(state, key, by).await {
        warn!(%by, coalesce = %key, "cancel superseded tasks: {error}");
    }
}

async fn try_supersede(state: &AppState, key: &CoalesceKey, by: TaskId) -> Result<bool, AppError> {
    let route = call(&state.store, |reply| StoreMsg::OriginRoute {
        id: by,
        reply,
    })
    .await?
    .ok_or(AppError::RouteNotFound { task: by })?;
    // do not cancel older waiting work while the replacement's executor reply
    // is still in flight or after the executor rejected it
    if matches!(
        route.submission,
        SubmissionState::Rejected { .. }
            | SubmissionState::Held {
                phase: HeldPhase::Launching
            }
    ) {
        return Ok(false);
    }
    let key = key.clone();
    let older = call(&state.store, |reply| StoreMsg::CoalescedWaitingRoutes {
        key,
        execution_machine: route.execution_machine,
        newer: by,
        reply,
    })
    .await?;
    let mut cancelled = false;
    for older in older {
        let _request_guard = state.locks.origin_submissions.lock(older.request).await;
        // a route whose launch began meanwhile may already run, so it is left alone
        let result = cancel_held(state, older.task, HeldCancellation::Superseded { by }).await?;
        cancelled |= matches!(result, HeldCancel::Cancelled(_));
    }
    Ok(cancelled)
}

/// Whether a job with `after` must wait, after refusing unknown, failed,
/// and run-task entries the way a task submit does
pub(super) async fn must_wait(state: &AppState, after: &Dependencies) -> Result<bool, AppError> {
    Ok(matches!(admit(state, after).await?, Admission::Pending))
}

/// Check the dependencies of a dry run the way a submit would, saving nothing
pub(super) async fn preview(
    state: &AppState,
    after: &Dependencies,
) -> Result<Vec<DependencyView>, AppError> {
    admit(state, after).await?;
    views(state, Some(after)).await
}

/// Dependency states in `after` order, for inspection; none for a route without `after`
pub(super) async fn views(
    state: &AppState,
    after: Option<&Dependencies>,
) -> Result<Vec<DependencyView>, AppError> {
    Ok(known_states(state, after)
        .await?
        .into_iter()
        .map(|(dependency, state)| DependencyView { dependency, state })
        .collect())
}

/// Cancel a held task before launch, or `None` when it is not held here
///
/// Tasks held on this one are cancelled by the release loop, with this task
/// named as the dependency that ended
pub(super) async fn cancel(
    state: &AppState,
    id: TaskId,
) -> Result<Option<CancelResponse>, AppError> {
    let Some(route) = call(&state.store, |reply| StoreMsg::OriginRoute { id, reply }).await? else {
        return Ok(None);
    };
    if !matches!(
        route.submission,
        SubmissionState::Held {
            phase: HeldPhase::Waiting | HeldPhase::Cancelled { .. }
        }
    ) {
        return Ok(None);
    }
    let _request_guard = state.locks.origin_submissions.lock(route.request).await;
    match cancel_held(state, id, HeldCancellation::Requested).await? {
        HeldCancel::Cancelled(_) => Ok(Some(CancelResponse::status(id, ProcessStatus::Cancelled))),
        HeldCancel::NotHeld(_) => Ok(None),
    }
}

/// Watch held routes for as long as the daemon runs
///
/// A pass runs after each store change, since a dependency ends by a commit,
/// at the earliest backoff's end, and every [`POLL_INTERVAL`] while a route
/// waits on something outside the store
pub(super) async fn run(state: AppState) {
    match call(&state.store, |reply| {
        StoreMsg::ReconcileCoalescedWaitingRoutes { reply }
    })
    .await
    {
        Ok(cancelled) if !cancelled.is_empty() => {
            for id in cancelled {
                let _ = state.supervisor.cast(SupervisorMsg::DispatchInbox { id });
            }
        }
        Ok(_) => {}
        Err(error) => warn!("reconcile coalesced waiting routes: {error}"),
    }
    let changes = StoreChanges::subscribe(&state.store).await;
    let mut retries: Backoffs<TaskId> = Backoffs::default();
    let mut job_retries: Backoffs<JobId> = Backoffs::default();
    let mut next = None;
    loop {
        changes.changed_or(next).await;
        let tasks = settle(&state, &mut retries).await.unwrap_or_else(|error| {
            warn!("task dependency release: {error}");
            Pace::Poll
        });
        // tasks settle first, so a job sees the endings this pass applied
        let jobs = settle_jobs(&state, &mut job_retries)
            .await
            .unwrap_or_else(|error| {
                warn!("job dependency release: {error}");
                Pace::Poll
            });
        next = wake_at(
            tasks.or(jobs),
            earliest(retries.take_due(), job_retries.take_due()),
            Instant::now(),
        );
    }
}

/// When the release loop runs its next pass without a commit: when the
/// earliest backoff this pass started or was held back by ends, at once if
/// it ended during the pass, and within [`POLL_INTERVAL`] while a route waits
/// on something outside the store
fn wake_at(pace: Pace, due: Option<Instant>, now: Instant) -> Option<Instant> {
    match pace {
        Pace::Poll => earliest(due, Some(now + POLL_INTERVAL)),
        Pace::Commit => due,
    }
}

/// The backoffs of routes whose last attempt failed
///
/// A backoff that already passed stays while its route makes no new attempt,
/// such as a CI job with no free slot, so only one that a failure just started
/// or that held back an attempt wakes the loop
struct Backoffs<K> {
    retries: HashMap<K, Retry>,
    /// The earliest end of a backoff started or holding back an attempt since
    /// the last [`Backoffs::take_due`]
    due: Option<Instant>,
}

impl<K> Default for Backoffs<K> {
    fn default() -> Self {
        Self {
            retries: HashMap::new(),
            due: None,
        }
    }
}

impl<K: Eq + Hash + Copy + fmt::Display> Backoffs<K> {
    /// Whether `key`'s last attempt failed too recently to try again
    fn holds(&mut self, key: K) -> bool {
        let Some(until) = self
            .retries
            .get(&key)
            .and_then(|retry| retry.waiting_until(Instant::now()))
        else {
            return false;
        };
        self.due = earliest(self.due, Some(until));
        true
    }

    /// Forget a backoff after a successful attempt, or extend it after a failure
    fn record(&mut self, key: K, result: Result<(), AppError>, deferred: &str) {
        let Err(error) = result else {
            self.retries.remove(&key);
            return;
        };
        // a held remote task may wait days for a sleeping machine
        if matches!(error, AppError::MachineUnavailable { .. }) {
            debug!(%key, "{deferred}: {error}");
        } else {
            warn!(%key, "{deferred}: {error}");
        }
        let now = Instant::now();
        let retry = Retry::after_failure(self.retries.get(&key).copied(), now);
        self.due = earliest(self.due, retry.waiting_until(now));
        self.retries.insert(key, retry);
    }

    /// Drop the backoffs of routes that are no longer held
    fn retain(&mut self, mut keep: impl FnMut(&K) -> bool) {
        self.retries.retain(|key, _| keep(key));
    }

    /// The earliest end of a backoff started or holding back an attempt
    /// since the last call
    fn take_due(&mut self) -> Option<Instant> {
        self.due.take()
    }
}

/// Send each held job whose tasks all succeeded, end each one whose task
/// ended any other way, and resend each sent job its authority has not
/// confirmed
async fn settle_jobs(state: &AppState, retries: &mut Backoffs<JobId>) -> Result<Pace, AppError> {
    let routes = call(&state.store, |reply| StoreMsg::HeldJobRoutes { reply }).await?;
    retries.retain(|job| routes.iter().any(|route| route.job == *job));
    let mut placing = Vec::new();
    for route in routes {
        let job = route.job;
        if retries.holds(job) {
            continue;
        }
        let _guard = state.locks.job_submissions.lock(job).await;
        // a submit retry or cancel may have moved it while the lock was taken
        let Some(route) = call(&state.store, |reply| StoreMsg::JobRoute { job, reply }).await?
        else {
            continue;
        };
        let route = match route.submission {
            JobSubmission::Held => {
                match decide(
                    known_states(state, route.after.as_ref()).await?,
                    ReleaseRule::Succeeded,
                ) {
                    HeldDecision::Wait => continue,
                    HeldDecision::Cancel(failure) => {
                        let ending = HeldJobEnding::Dependency {
                            dependency: failure.dependency,
                            outcome: failure.outcome,
                        };
                        call(&state.store, |reply| StoreMsg::EndHeldJob {
                            job,
                            ending,
                            reply,
                        })
                        .await?;
                        continue;
                    }
                    // placement picks a CI job's machine once a slot is free
                    HeldDecision::Release if route.spec.ci.is_some() => {
                        placing.push(route);
                        continue;
                    }
                    HeldDecision::Release => {
                        call(&state.store, |reply| StoreMsg::ReleaseHeldJob {
                            job,
                            reply,
                        })
                        .await?
                    }
                }
            }
            JobSubmission::Unknown => route,
            _ => continue,
        };
        let sent = queue_api::send_job(state, route).await.map(|_| ());
        retries.record(job, sent, "held job send deferred");
    }
    // a CI job waits for a free slot on some machine, which no commit here shows
    let pace = if placing.is_empty() {
        Pace::Commit
    } else {
        Pace::Poll
    };
    for (job, sent) in super::ci_api::place_ready(state, &placing).await? {
        retries.record(job, sent, "CI job send deferred");
    }
    Ok(pace)
}

/// Held CI routes of `class` that may go to any machine, split by whether
/// every `after` entry already succeeded: ready ones need a slot now, the
/// rest only later
pub(super) async fn held_ci_routes(
    state: &AppState,
    class: &crate::queue::ci::JobClass,
) -> Result<HeldCiRoutes, AppError> {
    let routes = call(&state.store, |reply| StoreMsg::HeldJobRoutes { reply }).await?;
    let mut held = HeldCiRoutes::default();
    for route in routes {
        let of_class = route.spec.ci.as_ref().is_some_and(|ci| &ci.class == class);
        if !of_class
            || route.spec.machine.is_some()
            || !matches!(route.submission, JobSubmission::Held)
        {
            continue;
        }
        let decision = decide(
            known_states(state, route.after.as_ref()).await?,
            ReleaseRule::Succeeded,
        );
        match decision {
            HeldDecision::Release => held.ready.push(route),
            HeldDecision::Wait | HeldDecision::Cancel(_) => held.waiting.push(route),
        }
    }
    Ok(held)
}

/// Held CI routes of one class, from [`held_ci_routes`]
#[derive(Debug, Default)]
pub(super) struct HeldCiRoutes {
    /// Every dependency succeeded; the job needs a slot now
    pub(super) ready: Vec<JobRoute>,
    /// Some dependency has not finished
    pub(super) waiting: Vec<JobRoute>,
}

/// Whether a new submission may launch now
enum Admission {
    /// Every dependency succeeded
    Ready,
    /// At least one dependency has not finished
    Pending,
}

/// Refuse unknown and failed dependencies, then report whether the work must wait
async fn admit(state: &AppState, after: &Dependencies) -> Result<Admission, AppError> {
    let ids = after.ids().to_vec();
    let states = call(&state.store, |reply| StoreMsg::DependencyStates {
        ids,
        reply,
    })
    .await?;
    let mut known = Vec::with_capacity(states.len());
    for (dependency, state) in states {
        known.push(state.ok_or(AppError::UnknownDependency { dependency })?);
    }
    match decide(known, ReleaseRule::Succeeded) {
        HeldDecision::Release => Ok(Admission::Ready),
        HeldDecision::Wait => Ok(Admission::Pending),
        HeldDecision::Cancel(failure) => Err(AppError::DependencyFailed {
            dependency: failure.dependency,
            outcome: failure.outcome,
        }),
    }
}

/// Dependency states, with a dependency whose route is gone read as an unknown ending
///
/// Admission accepted each dependency by its route here, and routes are not
/// deleted. If one is gone anyway, it can never be shown to succeed; it reads
/// as a task, the only kind `after` named before jobs
async fn known_states(
    state: &AppState,
    after: Option<&Dependencies>,
) -> Result<Vec<(Dependency, DependencyState)>, AppError> {
    let Some(after) = after else {
        return Ok(Vec::new());
    };
    let ids = after.ids().to_vec();
    let states = call(&state.store, |reply| StoreMsg::DependencyStates {
        ids,
        reply,
    })
    .await?;
    Ok(states
        .into_iter()
        .map(|(id, state)| {
            state.unwrap_or((
                Dependency::Task(id.as_task()),
                DependencyState::Ended(DependencyOutcome::Unknown),
            ))
        })
        .collect())
}

async fn launch(state: &AppState, body: SubmitBody) -> Result<(TaskId, TaskStatus), AppError> {
    if body.spec.machine.is_some() {
        origin_submit::submit(state, body).await
    } else {
        local_submit::submit(state, body).await
    }
}

/// Save a held route after checking what a launch would check now
///
/// The execution machine may be offline while the task waits, so a remote
/// task can wait for a protocol check at launch
async fn hold(
    state: &AppState,
    body: SubmitBody,
    gate: GateHold,
    admitted: bool,
) -> Result<(TaskId, TaskStatus), AppError> {
    let terms = body.terms();
    let SubmitBody {
        spec,
        env,
        request,
        callback_cwd,
        after: _,
        machine_wait: _,
        mem_peak: _,
        priority,
    } = body;
    let (execution_machine, callback) = match &spec.machine {
        Some(name) => {
            let machine = origin_submit::execution_machine(state, name).await?;
            origin_submit::check_held_executor(state, machine, &spec).await?;
            (
                machine,
                origin_submit::callback_context(env, callback_cwd, spec.thread)?,
            )
        }
        None => (
            state.machine.identity.machine,
            local_callback(state, &spec, env).await?,
        ),
    };
    let task = TaskId::new();
    let route = OriginRoute::new_held(NewHeldRoute {
        request,
        task,
        origin_machine: state.machine.identity.machine,
        execution_machine,
        callback,
        spec,
    });
    let saved = if admitted {
        origin_submit::insert_admitted_held_route(state, route, terms, priority, gate).await?
    } else {
        // a route the origin has not admitted yet waits only on its terms
        origin_submit::insert_route(state, route, terms, priority).await?
    };
    let SubmissionState::Held { phase } = &saved.submission else {
        // an identical concurrent request saved a route that already launched
        return Err(origin_submit::conflict(
            &saved,
            "request UUID was launched by a concurrent submit; retry it",
        ));
    };
    Ok((saved.task, phase.status()))
}

/// Callback context of a held local task, as a local launch would save it
async fn local_callback(
    state: &AppState,
    spec: &NormalizedSpec,
    env: crate::domain::TaskEnv,
) -> Result<CallbackContext, AppError> {
    spec::check_spec_host(spec)?;
    resolve_workload_binary(&spec.workload, &env.path, &spec.cwd)?;
    let path = env.path.clone();
    let cwd = spec.cwd.clone();
    let codex = call(&state.supervisor, |reply| SupervisorMsg::CallbackCodex {
        path,
        cwd,
        reply,
    })
    .await?;
    Ok(CallbackContext {
        env,
        cwd: spec.cwd.clone(),
        codex,
    })
}

/// Apply every dependency ending to the held routes, then launch what is ready
///
/// A local release whose row committed but whose worker never started, after
/// a timed-out launch or a daemon stop, is resumed first. A cancelled held
/// task is itself an ending for tasks held on it, so the pass repeats until it
/// cancels nothing
async fn settle(state: &AppState, retries: &mut Backoffs<TaskId>) -> Result<Pace, AppError> {
    let unstarted = call(&state.store, |reply| StoreMsg::UnstartedDependentTasks {
        reply,
    })
    .await?;
    for task in &unstarted {
        retry_resume(state, retries, *task).await;
    }
    loop {
        let routes = call(&state.store, |reply| StoreMsg::HeldRoutes { reply }).await?;
        retries.retain(|task| {
            unstarted.contains(task) || routes.iter().any(|held| held.route.task == *task)
        });
        let mut cancelled = false;
        let mut pace = Pace::Commit;
        // a sleeping machine costs a probe timeout per attempt, so one pass asks it once
        let mut unreachable = HashSet::new();
        // in task UUID order, which is submit order
        let mut memory = Vec::new();
        for DependentRoute {
            route,
            after,
            rule,
            waits_for_machine,
            mem_peak,
            priority,
        } in routes
        {
            match &route.submission {
                SubmissionState::Held {
                    phase: HeldPhase::Waiting,
                } => {}
                // the executor may hold the task, so only a resend can resolve it
                _ => {
                    pace = Pace::Poll;
                    retry_release(state, retries, &mut unreachable, route, waits_for_machine).await;
                    continue;
                }
            }
            match decide(known_states(state, after.as_ref()).await?, rule) {
                HeldDecision::Wait => {}
                HeldDecision::Release
                    if let Some(demand) =
                        gate_demand(state, &route, rule, waits_for_machine, mem_peak) =>
                {
                    memory.push((route, demand, priority));
                }
                HeldDecision::Release => {
                    let outcome =
                        retry_release(state, retries, &mut unreachable, route, waits_for_machine)
                            .await;
                    cancelled |= outcome == Release::Cancelled;
                }
                HeldDecision::Cancel(failure) => {
                    let _request_guard = state.locks.origin_submissions.lock(route.request).await;
                    let result = cancel_held(state, route.task, failure.into()).await?;
                    cancelled |= matches!(result, HeldCancel::Cancelled(_));
                }
            }
        }
        if !cancelled {
            // room frees as other work ends or host memory changes, so a
            // ready task with a peak is offered again on the next poll
            if !memory.is_empty() {
                pace = Pace::Poll;
            }
            release_by_memory(state, retries, &mut unreachable, memory).await?;
            return Ok(pace);
        }
    }
}

/// What a ready held route asks of the memory gate, or `None` when it
/// launches without asking
///
/// A route with a peak waits for room. A local route without one yields to a
/// GPU job that waits for memory, so a stream of undeclared tasks cannot keep
/// that job out. A remote route runs on another machine's memory, a route
/// waiting for its machine is remote, and a parked worker's continuation
/// resumes work its owner already started, so these launch as they are
fn gate_demand(
    state: &AppState,
    route: &OriginRoute,
    rule: ReleaseRule,
    waits_for_machine: bool,
    mem_peak: Option<MemPeak>,
) -> Option<Demand> {
    if let Some(peak) = mem_peak {
        return Some(Demand::Peak(peak));
    }
    let local = state.machine.identity.machine;
    let runs_here = route.origin_machine == local && route.execution_machine == local;
    (runs_here && !waits_for_machine && rule == ReleaseRule::Succeeded)
        .then_some(Demand::Undeclared)
}

/// Launch the ready tasks the memory gate admits, by priority and then
/// submit order
///
/// The memory actor grants each one with a peak that fits after the GPU
/// queue's waiting jobs and the tasks ahead of it, holds each one without a
/// peak while a GPU job at its level or higher waits for memory, and records
/// why the rest wait. A task backing off after a failed launch keeps its
/// place, and a peak keeps its room
async fn release_by_memory(
    state: &AppState,
    retries: &mut Backoffs<TaskId>,
    unreachable: &mut HashSet<MachineId>,
    mut ready: Vec<(OriginRoute, Demand, Priority)>,
) -> Result<(), AppError> {
    // `task priority` and `task peak` can change a level or lower a peak while
    // this pass awaits dependency checks and remote launches, so read both
    // again just before the grant; a task that left the held routes meanwhile
    // keeps what it had. An empty pass still goes to the memory actor, which
    // clears stale grants and waits
    if !ready.is_empty() {
        let current: HashMap<TaskId, (Option<MemPeak>, Priority)> =
            call(&state.store, |reply| StoreMsg::HeldRoutes { reply })
                .await?
                .into_iter()
                .map(|held| (held.route.task, (held.mem_peak, held.priority)))
                .collect();
        for (route, demand, priority) in &mut ready {
            if let Some((saved, level)) = current.get(&route.task) {
                if let (Demand::Peak(peak), Some(saved)) = (demand, saved) {
                    *peak = *saved;
                }
                *priority = *level;
            }
        }
    }
    // stable, so submit order stays within each level
    ready.sort_by_key(|(_, _, priority)| Reverse(*priority));
    let candidates = ready
        .iter()
        .map(|(route, demand, priority)| TaskCandidate {
            task: route.task,
            demand: *demand,
            priority: *priority,
            backing_off: retries.holds(route.task),
        })
        .collect();
    let admitted = call(&state.memory, |reply| MemoryMsg::AdmitTasks {
        ready: candidates,
        reply,
    })
    .await?;
    for (route, _, _) in ready {
        let task = route.task;
        if !admitted.contains(&task) {
            continue;
        }
        // a supervisor that did not answer in time may still launch the task,
        // so its grant holds the room until the next pass sees how it went
        if retry_release(state, retries, unreachable, route, false).await == Release::Pending {
            continue;
        }
        state.memory.cast(MemoryMsg::Settle {
            grant: Grant::Task(task),
        })?;
    }
    Ok(())
}

/// How a release attempt left its task
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Release {
    /// Launched, refused for good, deferred, or not tried this pass
    Settled,
    /// The launch timed out and may still run
    Pending,
    /// Cancelled atomically at release time because a newer coalesced route exists
    Cancelled,
}

/// Launch one ready route unless its last attempt failed too recently
///
/// A route for a machine that did not answer, or declined a waiting task,
/// earlier in this pass waits for the next pass
async fn retry_release(
    state: &AppState,
    retries: &mut Backoffs<TaskId>,
    unreachable: &mut HashSet<MachineId>,
    route: OriginRoute,
    waits_for_machine: bool,
) -> Release {
    let task = route.task;
    let machine = route.execution_machine;
    if retries.holds(task) || unreachable.contains(&machine) {
        return Release::Settled;
    }
    let released = if route.origin_machine == machine {
        local_submit::release(state, route).await
    } else {
        origin_submit::release(state, route, waits_for_machine).await
    };
    if matches!(released, Err(AppError::MachineUnavailable { .. })) {
        unreachable.insert(machine);
    }
    let mut outcome = if matches!(released, Err(AppError::DaemonBusy)) {
        Release::Pending
    } else {
        Release::Settled
    };
    if released.is_ok()
        && waits_for_machine
        && let Ok(Some(current)) = call(&state.store, |reply| StoreMsg::OriginRoute {
            id: task,
            reply,
        })
        .await
        && matches!(
            current.submission,
            SubmissionState::Held {
                phase: HeldPhase::Cancelled { .. }
            }
        )
    {
        outcome = Release::Cancelled;
    }
    retries.record(task, released, "held task launch deferred");
    outcome
}

/// Start the worker of a released local task unless its last attempt failed too recently
///
/// The supervisor leaves a task whose worker already started alone
async fn retry_resume(state: &AppState, retries: &mut Backoffs<TaskId>, task: TaskId) {
    if retries.holds(task) {
        return;
    }
    let resumed = call(&state.supervisor, |reply| SupervisorMsg::ResumeLocal {
        id: task,
        reply,
    })
    .await;
    retries.record(task, resumed.map(|_| ()), "released task launch deferred");
}

pub(super) async fn refuse_held_launch(
    state: &AppState,
    id: TaskId,
    error: AppError,
) -> Result<(), AppError> {
    let route = call(&state.store, |reply| StoreMsg::RefuseHeldLaunch {
        id,
        reason: error.to_string(),
        reply,
    })
    .await?;
    dispatch_held_ending(state, &route)
}

pub(super) fn dispatch_held_ending(state: &AppState, route: &OriginRoute) -> Result<(), AppError> {
    if matches!(
        route.submission,
        SubmissionState::Rejected { .. }
            | SubmissionState::Held {
                phase: HeldPhase::Cancelled { .. }
            }
    ) {
        state
            .supervisor
            .cast(SupervisorMsg::DispatchInbox { id: route.task })?;
    }
    Ok(())
}

/// Cancel a waiting held route and deliver its terminal event
///
/// The caller holds the route's request lock, so a launch cannot start meanwhile
async fn cancel_held(
    state: &AppState,
    id: TaskId,
    cause: HeldCancellation,
) -> Result<HeldCancel, AppError> {
    let result = call(&state.store, |reply| StoreMsg::CancelHeldRoute {
        id,
        cause,
        reply,
    })
    .await?;
    if matches!(result, HeldCancel::Cancelled(_)) {
        state.supervisor.cast(SupervisorMsg::DispatchInbox { id })?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::{Backoffs, POLL_INTERVAL, Pace, Retry, wake_at};
    use crate::domain::TaskId;
    use crate::error::AppError;

    #[test]
    fn a_started_or_holding_backoff_wakes_the_release_loop_and_a_stale_one_never() {
        let start = Instant::now();
        let waiting = TaskId::new();
        let idle = TaskId::new();
        let mut backoffs = Backoffs::default();
        // a route that failed long ago and now waits on something else, such
        // as a CI slot, keeps its passed backoff
        backoffs.retries.insert(
            idle,
            Retry::after_failure(None, start - Duration::from_secs(60)),
        );
        assert!(!backoffs.holds(idle));
        assert_eq!(backoffs.take_due(), None);

        // a failed attempt in a pass that writes nothing wakes the loop when
        // its backoff ends
        backoffs.record(waiting, Err(AppError::DaemonBusy), "test");
        let until = backoffs.retries[&waiting].waiting_until(start).unwrap();
        assert_eq!(backoffs.take_due(), Some(until));
        assert_eq!(backoffs.take_due(), None);

        assert!(backoffs.holds(waiting));
        let due = backoffs.take_due();
        assert_eq!(due, Some(until));

        // a pass that outlasts the backoff it was held back by passes again at once
        let after = until + Duration::from_millis(1);
        assert_eq!(wake_at(Pace::Commit, due, after), Some(until));
        assert!(wake_at(Pace::Commit, due, after).unwrap() < after);
        assert_eq!(wake_at(Pace::Commit, None, after), None);
        assert_eq!(
            wake_at(Pace::Poll, None, after),
            Some(after + POLL_INTERVAL)
        );
        assert_eq!(
            wake_at(Pace::Poll, due, start),
            Some(until.min(start + POLL_INTERVAL))
        );

        // success forgets the backoff and wakes nothing
        backoffs.record(waiting, Ok(()), "test");
        assert!(!backoffs.retries.contains_key(&waiting));
        assert_eq!(backoffs.take_due(), None);
    }
}
