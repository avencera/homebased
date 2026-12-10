//! A temporary machine's side of its pool: join the coordinator, renew the
//! lease while the machine is useful, and release it once idle
//!
//! The daemon reads the lease cloudlease wrote at boot, joins the pool's
//! coordinator with the single-use token from its config, runs the pool's
//! setup script if it has one, stores the variables the coordinator handed
//! over and the setup set, and offers the pool's CI class. The setup runs
//! beside the renewals and counts as running work, and the coordinator hears
//! how it ended; a machine whose setup failed never offers the class.
//! Each round it decides from what runs here whether to renew, withhold, or
//! release; see [`crate::pool::renewal`]. Past its idle limit it keeps
//! renewing, and offering its class, while cloudlease's last renew answer
//! says the provider's paid time runs on. Before an idle release it stops
//! offering the class and checks again, so a job placed in that instant
//! keeps it alive and none can be queued after the check

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use super::AppState;
use super::actors::{StoreMsg, call};
use super::fleet_link::Grant;
use super::pools::{JOIN_PATH, SETUP_PATH};
use super::queue_api::forward;
use crate::config::TemporaryConfig;
use crate::domain::API_VERSION;
use crate::error::AppError;
use crate::fleet::address::MachineAddress;
use crate::fleet::http::{ClusterClient, DEFAULT_MAX_BODY};
use crate::pool::cloudlease::{LeaseCredential, Renewed, SelfRelease};
use crate::pool::renewal::{Activity, IdleClock, IdleHold, Limits, Renewal};
use crate::pool::setup::SetupDir;
use crate::pool::{DEFAULT_STALL_AFTER, JoinAnswer, JoinRequest, SetupOutcome, SetupReport};
use crate::queue::ci::SlotCapacity;
use crate::store::queue::interface::QueueRequest;

/// Wait between attempts to read the lease or join the coordinator
const RETRY: Duration = Duration::from_secs(5);

/// Time limit for one join call
const JOIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Wait between attempts at a renew that failed, within one round
const RENEW_RETRY: Duration = Duration::from_secs(5);

/// Upper bound on renewing a previously joined machine's lease while its
/// coordinator stays unreachable after a daemon restart
const RECONNECT_RENEW_LIMIT: Duration = Duration::from_secs(30 * 60);

/// What other parts of the daemon read about this machine's lease
///
/// A watch channel rather than a lock, since the daemon holds no shared
/// lock; the value is when cloudlease deletes this machine
#[derive(Clone, Default)]
pub struct Member(Option<Arc<watch::Sender<Option<DateTime<Utc>>>>>);

impl Member {
    /// A handle for a daemon with `[temporary]`, or an empty one
    #[must_use]
    pub fn new(temporary: bool) -> Self {
        Self(temporary.then(|| Arc::new(watch::Sender::new(None))))
    }

    /// Whether this daemon is a temporary machine
    #[must_use]
    pub fn is_temporary(&self) -> bool {
        self.0.is_some()
    }

    /// When cloudlease deletes this machine, once its lease is known
    #[must_use]
    pub fn ends_at(&self) -> Option<DateTime<Utc>> {
        *self.0.as_ref()?.borrow()
    }

    fn set_ends_at(&self, at: DateTime<Utc>) {
        if let Some(sender) = &self.0 {
            sender.send_replace(Some(at));
        }
    }
}

/// Join, then renew or release until the lease ends
pub(super) async fn run(state: AppState, config: TemporaryConfig) {
    let lease = read_lease(&config).await;
    state.temporary.set_ends_at(lease.hard_deadline_at);
    let coordinator = start_link(&state, &config).await;
    let (answer, mut hold) = match join_while_renewing(&state, &config, &coordinator, &lease).await
    {
        ReconnectOutcome::Joined { answer, hold } => (answer, hold),
        ReconnectOutcome::LeaseEnded => {
            info!("lease ended while reconnecting; cloudlease deletes this machine");
            return;
        }
    };
    info!(pool = %answer.pool, "temporary machine joined its pool");
    if let Err(error) = save_join_limits(&state.home, answer.stall_after) {
        warn!("save temporary machine join limits: {error}");
    }
    let mut setup = Setup::start(&state, &answer);
    let mut offered = match setup.run_env() {
        Some(env) => apply_join(&state, &coordinator, &answer, env).await,
        None => false,
    };

    let limits = Limits {
        idle_limit: answer.idle_limit,
        stall_after: answer.stall_after,
    };
    let mut clock = IdleClock::started(Utc::now());
    let mut withheld = false;
    let mut held = false;
    let round = lease.renew_interval(config.renew_interval);
    let mut tick = tokio::time::interval(round);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        setup.poll(&config, &coordinator).await;
        let activity = match activity(&state).await {
            Ok(mut activity) => {
                setup.add_run(&mut activity);
                activity
            }
            Err(error) => {
                warn!("temporary machine activity: {error}");
                continue;
            }
        };
        let decision = clock.observe(&activity, Utc::now(), limits, hold);
        // applying the join or a reopen that failed is tried again each round
        // the machine is not releasing; until then, and until its setup
        // succeeded, it takes no CI job
        if !offered
            && !matches!(decision, Renewal::Release { .. })
            && let Some(env) = setup.run_env()
        {
            offered = apply_join(&state, &coordinator, &answer, env).await;
        }
        match decision {
            Renewal::Renew | Renewal::Hold { .. } => {
                if let Renewal::Hold { until } = decision
                    && !held
                {
                    info!(%until, "idle past its limit: staying until its paid time ends");
                }
                held = matches!(decision, Renewal::Hold { .. });
                withheld = false;
                match renew(&lease, round).await {
                    RenewOutcome::Renewed(renewed) => {
                        hold = IdleHold::answered(renewed.idle_hold_until);
                    }
                    RenewOutcome::Failed => {}
                    RenewOutcome::Ended => {
                        close_class(&state, &answer).await;
                        break;
                    }
                }
            }
            Renewal::Withhold { stalled } => {
                if !withheld {
                    warn!(stalled, "every run stalled: not renewing the lease");
                }
                withheld = true;
            }
            Renewal::Release { idle_since } => {
                let end = release_idle(&state, &lease, &answer, idle_since, &mut offered).await;
                if end == LeaseEnd::Ended {
                    break;
                }
            }
        }
    }
    info!("lease ended; cloudlease deletes this machine");
}

async fn read_lease(config: &TemporaryConfig) -> LeaseCredential {
    loop {
        match LeaseCredential::read(&config.lease_file) {
            Ok(lease) => return lease,
            Err(error) => warn!("temporary machine lease: {error}"),
        }
        tokio::time::sleep(RETRY).await;
    }
}

/// Reach the coordinator over the Fleet link; it is at the returned
/// loopback address from then on
async fn start_link(state: &AppState, config: &TemporaryConfig) -> MachineAddress {
    loop {
        match dial_coordinator(state, config).await {
            Ok(address) => return address,
            Err(error) => warn!("fleet link to the coordinator: {error}"),
        }
        tokio::time::sleep(RETRY).await;
    }
}

/// Allow the coordinator on the link as a full Fleet peer, keep a
/// connection to it, and return where this machine's Fleet reaches it
async fn dial_coordinator(
    state: &AppState,
    config: &TemporaryConfig,
) -> Result<MachineAddress, AppError> {
    let link = state.fleet_link.as_ref().ok_or_else(|| AppError::Usage {
        message: "a temporary machine needs [fleet.iroh] to reach its coordinator".into(),
    })?;
    let hub = config.hub.endpoint_addr();
    link.grant(hub.id, Grant::Peer);
    let address = link.forward_to(hub.id, config.link_listen).await?;
    // a machine reconnects promptly so it delivers what it owes while its
    // lease still runs
    link.dial(state, hub, super::fleet_link::RECONNECT);
    Ok(address)
}

/// Outcome of joining (or reconnecting to) the pool coordinator
enum ReconnectOutcome {
    /// Coordinator accepted the join; `hold` carries any paid-time answer from
    /// renewals performed while reconnecting
    Joined { answer: JoinAnswer, hold: IdleHold },
    /// cloudlease ended the lease before the coordinator answered
    LeaseEnded,
}

/// Whether a previously joined machine reconnecting to its coordinator should
/// renew its lease this round
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconnectRenewal {
    Renew,
    Withhold,
}

/// Renewal limits persisted on disk when a temporary machine joins its pool
/// so reconnect renewals after a restart honor the pool's configured `stall_after`
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct SavedJoinLimits {
    stall_after_ms: u64,
}

fn join_limits_path(home: &crate::home::Home) -> std::path::PathBuf {
    home.pool_env_path().with_file_name("pool-join.json")
}

fn save_join_limits(home: &crate::home::Home, stall_after: Duration) -> Result<(), AppError> {
    let path = join_limits_path(home);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let limits = SavedJoinLimits {
        stall_after_ms: u64::try_from(stall_after.as_millis()).unwrap_or(u64::MAX),
    };
    let text = serde_json::to_string(&limits)?;
    write_private(&path, &text)
}

fn reconnect_stall_after(home: &crate::home::Home) -> Duration {
    let path = join_limits_path(home);
    match std::fs::read_to_string(&path) {
        Ok(text) => match serde_json::from_str::<SavedJoinLimits>(&text) {
            Ok(limits) => Duration::from_millis(limits.stall_after_ms),
            Err(error) => {
                warn!(
                    "parse temporary machine join limits {}: {error}",
                    path.display()
                );
                DEFAULT_STALL_AFTER
            }
        },
        Err(_) => DEFAULT_STALL_AFTER,
    }
}

/// Whether this temporary machine completed a prior join before restarting
///
/// `save_join_limits` writes `pool-join.json` right after join and `apply`
/// writes `pool.env` before offering CI slots, so any machine that previously
/// joined or received pool work has at least one of them on disk
fn previously_joined(home: &crate::home::Home) -> bool {
    home.pool_env_path().is_file() || join_limits_path(home).is_file()
}

/// Decide whether a previously joined machine with an unreachable coordinator
/// should renew its cloud lease on this reconnect tick
fn reconnect_renewal_decision(
    activity: &Activity,
    now: DateTime<Utc>,
    reconnect_started: DateTime<Utc>,
    max_reconnect: Duration,
    stall_after: Duration,
) -> ReconnectRenewal {
    if (now - reconnect_started).to_std().unwrap_or_default() >= max_reconnect {
        return ReconnectRenewal::Withhold;
    }
    if activity.undelivered > 0 {
        return ReconnectRenewal::Renew;
    }
    if activity.runs.is_empty() {
        return if activity.queued_jobs > 0 {
            ReconnectRenewal::Renew
        } else {
            ReconnectRenewal::Withhold
        };
    }
    let fresh = activity
        .runs
        .iter()
        .any(|last| (now - *last).to_std().unwrap_or_default() < stall_after);
    if fresh {
        ReconnectRenewal::Renew
    } else {
        ReconnectRenewal::Withhold
    }
}

/// Join the coordinator while keeping a previously joined machine's lease alive
/// if it still has running work, queued jobs, or undelivered events
async fn join_while_renewing(
    state: &AppState,
    config: &TemporaryConfig,
    coordinator: &MachineAddress,
    lease: &LeaseCredential,
) -> ReconnectOutcome {
    if !previously_joined(&state.home) {
        let answer = join_until_accepted(state, config, coordinator, lease).await;
        return ReconnectOutcome::Joined {
            answer,
            hold: IdleHold::Unknown,
        };
    }
    // allow outbox delivery to find the coordinator as soon as the link comes up
    if let Some(fleet) = state.fleet.handle() {
        fleet.add_explicit(coordinator.clone()).await;
    }
    let mut hold = IdleHold::Unknown;
    let round = lease.renew_interval(config.renew_interval);
    let reconnect_started = Utc::now();
    let stall_after = reconnect_stall_after(&state.home);
    let joined = tokio::select! {
        answer = join_until_accepted(state, config, coordinator, lease) => Some(answer),
        () = renew_while_reconnecting(
            state,
            lease,
            round,
            reconnect_started,
            RECONNECT_RENEW_LIMIT,
            stall_after,
            &mut hold,
        ) => None,
    };
    match joined {
        Some(answer) => ReconnectOutcome::Joined { answer, hold },
        None => ReconnectOutcome::LeaseEnded,
    }
}

async fn renew_while_reconnecting(
    state: &AppState,
    lease: &LeaseCredential,
    round: Duration,
    reconnect_started: DateTime<Utc>,
    max_reconnect: Duration,
    stall_after: Duration,
    hold: &mut IdleHold,
) {
    let mut tick = tokio::time::interval(round);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut logged_renew = false;
    let mut logged_limit = false;
    loop {
        // the first tick fires immediately so a restart across a brief
        // coordinator outage renews before the heartbeat deadline lapses
        tick.tick().await;
        let current = match activity(state).await {
            Ok(current) => current,
            Err(error) => {
                warn!("temporary machine reconnect activity: {error}");
                continue;
            }
        };
        let now = Utc::now();
        match reconnect_renewal_decision(
            &current,
            now,
            reconnect_started,
            max_reconnect,
            stall_after,
        ) {
            ReconnectRenewal::Renew => {
                logged_limit = false;
                if !logged_renew {
                    info!(
                        runs = current.runs.len(),
                        queued_jobs = current.queued_jobs,
                        undelivered = current.undelivered,
                        "reconnecting to coordinator with outstanding work; renewing lease"
                    );
                    logged_renew = true;
                }
                match renew(lease, round).await {
                    RenewOutcome::Renewed(renewed) => {
                        *hold = IdleHold::answered(renewed.idle_hold_until);
                    }
                    RenewOutcome::Failed => {}
                    RenewOutcome::Ended => return,
                }
            }
            ReconnectRenewal::Withhold => {
                logged_renew = false;
                if !logged_limit
                    && (now - reconnect_started).to_std().unwrap_or_default() >= max_reconnect
                {
                    warn!(
                        "coordinator unreachable past reconnect renewal limit; stopping lease renewals"
                    );
                    logged_limit = true;
                }
            }
        }
    }
}

async fn join_until_accepted(
    state: &AppState,
    config: &TemporaryConfig,
    coordinator: &MachineAddress,
    lease: &LeaseCredential,
) -> JoinAnswer {
    loop {
        match join(state, config, coordinator, lease).await {
            Ok(answer) => return answer,
            Err(error) => warn!("join pool {}: {error}", config.pool),
        }
        tokio::time::sleep(RETRY).await;
    }
}

async fn join(
    state: &AppState,
    config: &TemporaryConfig,
    coordinator: &MachineAddress,
    lease: &LeaseCredential,
) -> Result<JoinAnswer, AppError> {
    let request = JoinRequest {
        api_version: API_VERSION,
        pool: config.pool.clone(),
        slot: config.slot,
        machine: state.machine.identity.machine,
        lease: lease.lease_id.clone(),
        join_token: config.join_token.clone(),
    };
    // the first call may wait for the link to find a path through a relay
    let response = ClusterClient::new(JOIN_TIMEOUT, DEFAULT_MAX_BODY)
        .post_json(coordinator, JOIN_PATH, &request)
        .await
        .map_err(|error| AppError::MachineUnavailable {
            machine: state.machine.identity.machine,
            message: error.to_string(),
        })?;
    if !response.status.is_success() {
        return Err(crate::client::map_error(response.status, &response.body));
    }
    Ok(serde_json::from_slice(&response.body)?)
}

/// Where the pool's setup script is on this machine
enum Stage {
    /// It runs, and keeps the machine until its own timeout
    Running {
        task: tokio::task::JoinHandle<Result<Vec<(String, String)>, String>>,
    },
    /// It succeeded, or the pool has none: runs get these variables
    Ready { env: Vec<(String, String)> },
    /// It failed: the machine takes no job, and its coordinator releases it
    Failed { message: String },
}

/// The pool's setup script on this machine, and whether its coordinator
/// heard how it ended
struct Setup {
    stage: Stage,
    pool_env: Vec<(String, String)>,
    reported: bool,
}

impl Setup {
    /// Start the join answer's setup script, if it has one
    fn start(state: &AppState, answer: &JoinAnswer) -> Self {
        let Some(script) = answer.setup.clone() else {
            return Self {
                stage: Stage::Ready {
                    env: answer.env.clone(),
                },
                pool_env: answer.env.clone(),
                reported: true,
            };
        };
        info!("running the pool's setup script");
        let dir = SetupDir::new(&state.home);
        let pool_env = answer.env.clone();
        let env = pool_env.clone();
        let task = tokio::spawn(async move { dir.run(&script, &env).await });
        Self {
            stage: Stage::Running { task },
            pool_env,
            reported: false,
        }
    }

    /// Variables for runs, once the machine may offer the class
    fn run_env(&self) -> Option<&[(String, String)]> {
        match &self.stage {
            Stage::Ready { env } => Some(env),
            Stage::Running { .. } | Stage::Failed { .. } => None,
        }
    }

    /// Count a running setup as a run with fresh output, whatever it
    /// printed: the stall rule never ends a silent install, which its own
    /// timeout bounds, so a failed setup always reaches the coordinator
    fn add_run(&self, activity: &mut Activity) {
        if let Stage::Running { .. } = &self.stage {
            activity.runs.push(Utc::now());
        }
    }

    /// Take the script's end once it ended, and tell the coordinator until
    /// it heard
    async fn poll(&mut self, config: &TemporaryConfig, coordinator: &MachineAddress) {
        if let Stage::Running { task, .. } = &mut self.stage
            && task.is_finished()
        {
            let ended = task
                .await
                .unwrap_or_else(|error| Err(format!("setup task: {error}")));
            self.stage = match ended {
                Ok(vars) => {
                    info!("the pool's setup script succeeded");
                    Stage::Ready {
                        env: merge_env(&self.pool_env, vars),
                    }
                }
                Err(message) => {
                    warn!("the pool's setup script failed: {message}");
                    Stage::Failed { message }
                }
            };
        }
        if self.reported {
            return;
        }
        let outcome = match &self.stage {
            Stage::Running { .. } => return,
            Stage::Ready { .. } => SetupOutcome::Succeeded,
            Stage::Failed { message } => SetupOutcome::Failed {
                message: message.clone(),
            },
        };
        let report = SetupReport {
            api_version: API_VERSION,
            slot: config.slot,
            outcome,
        };
        match post(coordinator, SETUP_PATH, &report).await {
            Ok(()) => self.reported = true,
            Err(error) => warn!("report the setup to the coordinator: {error}"),
        }
    }
}

/// The pool's variables with the setup's, which win on a shared name
fn merge_env(pool: &[(String, String)], setup: Vec<(String, String)>) -> Vec<(String, String)> {
    let mut env: Vec<(String, String)> = pool
        .iter()
        .filter(|(name, _)| !setup.iter().any(|(set, _)| set == name))
        .cloned()
        .collect();
    env.extend(setup);
    env
}

/// Send `body` to the coordinator's `path` over the link
async fn post<T: serde::Serialize>(
    coordinator: &MachineAddress,
    path: &str,
    body: &T,
) -> Result<(), AppError> {
    let response = ClusterClient::new(JOIN_TIMEOUT, DEFAULT_MAX_BODY)
        .post_json(coordinator, path, body)
        .await
        .map_err(|error| AppError::Internal {
            message: error.to_string(),
        })?;
    if !response.status.is_success() {
        return Err(crate::client::map_error(response.status, &response.body));
    }
    Ok(())
}

/// Apply the join answer with the variables runs get; whether the machine
/// now offers the pool's class
async fn apply_join(
    state: &AppState,
    coordinator: &MachineAddress,
    answer: &JoinAnswer,
    env: &[(String, String)],
) -> bool {
    match apply(state, coordinator, answer, env).await {
        Ok(()) => true,
        Err(error) => {
            warn!("temporary machine setup: {error}");
            false
        }
    }
}

/// Know the coordinator as a peer, store the variables for runs, and offer
/// the pool's class
async fn apply(
    state: &AppState,
    coordinator: &MachineAddress,
    answer: &JoinAnswer,
    env: &[(String, String)],
) -> Result<(), AppError> {
    // job events go back to the coordinator through this machine's Fleet
    // directory, which discovery alone may not fill on a fresh machine
    if let Some(fleet) = state.fleet.handle() {
        fleet.add_explicit(coordinator.clone()).await;
    }
    let path = state.home.pool_env_path();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let text: String = env
        .iter()
        .map(|(name, value)| format!("{name}={value}\n"))
        .collect();
    write_private(&path, &text)?;
    offer(state, answer, answer.slots).await
}

/// Set how many slots of the pool's class this machine offers
async fn offer(
    state: &AppState,
    answer: &JoinAnswer,
    capacity: SlotCapacity,
) -> Result<(), AppError> {
    let machine = state.machine.identity.machine;
    forward(
        state,
        machine,
        QueueRequest::CiCapacity {
            class: answer.pool.class().clone(),
            capacity,
        },
    )
    .await?;
    Ok(())
}

fn write_private(path: &std::path::Path, text: &str) -> Result<(), AppError> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(text.as_bytes())?;
    Ok(())
}

/// What runs or waits here now, with each run's last output time
async fn activity(state: &AppState) -> Result<Activity, AppError> {
    let stored = call(&state.store, |reply| StoreMsg::TemporaryActivity { reply }).await?;
    let home = state.home.clone();
    let runs = tokio::task::spawn_blocking(move || {
        stored
            .tasks
            .iter()
            .map(|(task, created)| {
                let output = home.task_paths(*task).output;
                super::actors::task::last_output_at(&output)
                    .map_or(*created, |last| last.max(*created))
            })
            .collect()
    })
    .await
    .map_err(|error| AppError::Internal {
        message: format!("activity thread: {error}"),
    })?;
    Ok(Activity {
        runs,
        queued_jobs: stored.queued_jobs,
        undelivered: stored.undelivered,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaseEnd {
    Live,
    Ended,
}

/// How a round's renew went
#[derive(Debug, Clone, PartialEq, Eq)]
enum RenewOutcome {
    Renewed(Renewed),
    /// Every attempt this round failed; the next round tries again
    Failed,
    Ended,
}

/// Renew the lease, trying again within this round when a call fails
///
/// cloudlease's heartbeat window is a few renew rounds long, so a brief
/// outage must not wait out whole rounds before the next attempt
async fn renew(lease: &LeaseCredential, round: Duration) -> RenewOutcome {
    let started = tokio::time::Instant::now();
    loop {
        let error = match lease.renew_async().await {
            Ok(renewed) => return RenewOutcome::Renewed(renewed),
            Err(error) if error.is_gone() => {
                warn!("lease renewal refused: {error}");
                return RenewOutcome::Ended;
            }
            Err(error) => error,
        };

        // the next round tries again
        if started.elapsed() + RENEW_RETRY >= round {
            warn!("lease renewal failed: {error}");
            return RenewOutcome::Failed;
        }
        warn!("lease renewal failed, retrying: {error}");
        tokio::time::sleep(RENEW_RETRY).await;
    }
}

/// Stop offering the pool's class once cloudlease ended the lease, so no
/// job is placed on a machine about to be deleted; running jobs go on
/// until it is
async fn close_class(state: &AppState, answer: &JoinAnswer) {
    // the queue is this daemon's own, so a failure is brief; the machine is
    // deleted soon whatever happens
    while let Err(error) = offer(state, answer, SlotCapacity::default()).await {
        warn!("close the class after the lease ended: {error}");
        tokio::time::sleep(RETRY).await;
    }
}

/// Stop offering the class, make sure nothing arrived, then release the lease
async fn release_idle(
    state: &AppState,
    lease: &LeaseCredential,
    answer: &JoinAnswer,
    idle_since: DateTime<Utc>,
    offered: &mut bool,
) -> LeaseEnd {
    // with no slots of its class the queue refuses a job of it in the same
    // store write that would queue it, so none can land after the check below
    if let Err(error) = offer(state, answer, SlotCapacity::default()).await {
        warn!("close the class before release: {error}");
        return LeaseEnd::Live;
    }
    *offered = false;
    // a job queued just before the class closed is in the queue by now
    let busy = activity(state)
        .await
        .map_or(true, |activity| activity != Activity::default());
    if busy {
        // a failed reopen is tried again next round
        *offered = offer(state, answer, answer.slots)
            .await
            .inspect_err(|error| warn!("reopen after a late job: {error}"))
            .is_ok();
        return LeaseEnd::Live;
    }

    let released = lease.release_async(SelfRelease::Idle).await;
    match released {
        Ok(()) => {
            info!(%idle_since, "idle: released the lease");
            LeaseEnd::Ended
        }
        Err(error) if error.is_gone() => LeaseEnd::Ended,
        Err(error) => {
            // stay drained and idle; the next round releases again
            warn!("lease release failed: {error}");
            LeaseEnd::Live
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use chrono::{DateTime, Utc};
    use ractor::Actor;
    use serde_json::json;
    use tokio::sync::watch;

    use super::{
        Member, ReconnectOutcome, ReconnectRenewal, dial_coordinator, join_while_renewing,
        previously_joined, reconnect_renewal_decision, reconnect_stall_after, save_join_limits,
    };
    use crate::config::{IrohConfig, MemoryConfig, TemporaryConfig};
    use crate::daemon::actors::call;
    use crate::daemon::actors::memory::MemoryLimits;
    use crate::daemon::actors::supervisor::{
        SUPERVISOR_TEST_LOCK, SupervisorActor, SupervisorArgs, SupervisorMsg,
    };
    use crate::daemon::fleet_link::FleetLink;
    use crate::daemon::{AppState, DaemonLocks, message_receiver, retention, standing};
    use crate::domain::TaskEnv;
    use crate::files::StreamSlots;
    use crate::fleet::FleetState;
    use crate::fleet::directory::LocalMachine;
    use crate::fleet::iroh::{LinkAddr, LinkRelays};
    use crate::fleet::protocol::{CLUSTER_PROTOCOL_VERSION, SUPPORTED_PROTOCOLS};
    use crate::home::Home;
    use crate::machine::{LocalIdentity, MachineId, MachineName};
    use crate::pool::cloudlease::LeaseCredential;
    use crate::pool::renewal::Activity;
    use crate::pool::{JoinToken, PoolName, SlotId};
    use crate::power::Presence;
    use crate::queue::JobId;
    use crate::queue::ci::JobClass;
    use crate::queue::spec::JobSpec;
    use crate::retention::RetentionConfig;
    use crate::store::Store;
    use crate::store::queue::NewJob;

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + secs, 0).unwrap_or_default()
    }

    #[test]
    fn reconnect_renewal_decision_renews_for_work_and_stops_at_limit() {
        let limit = Duration::from_secs(600);
        let stall = Duration::from_secs(1800);

        // idle machine with no work or undelivered events does not renew while disconnected
        assert_eq!(
            reconnect_renewal_decision(&Activity::default(), at(10), at(0), limit, stall),
            ReconnectRenewal::Withhold
        );

        // undelivered events renew up to the reconnect bound, then stop
        let undelivered = Activity {
            undelivered: 1,
            ..Activity::default()
        };
        assert_eq!(
            reconnect_renewal_decision(&undelivered, at(599), at(0), limit, stall),
            ReconnectRenewal::Renew
        );
        assert_eq!(
            reconnect_renewal_decision(&undelivered, at(600), at(0), limit, stall),
            ReconnectRenewal::Withhold
        );

        // queued jobs renew within the reconnect bound
        let queued = Activity {
            queued_jobs: 1,
            ..Activity::default()
        };
        assert_eq!(
            reconnect_renewal_decision(&queued, at(100), at(0), limit, stall),
            ReconnectRenewal::Renew
        );

        // fresh run renews; stalled run withholds unless undelivered events exist
        let stalled = Activity {
            runs: vec![at(0)],
            ..Activity::default()
        };
        assert_eq!(
            reconnect_renewal_decision(&stalled, at(100), at(0), limit, stall),
            ReconnectRenewal::Renew
        );
        assert_eq!(
            reconnect_renewal_decision(&stalled, at(1800), at(1700), limit, stall),
            ReconnectRenewal::Withhold
        );
        let stalled_with_events = Activity {
            runs: vec![at(0)],
            undelivered: 1,
            ..Activity::default()
        };
        assert_eq!(
            reconnect_renewal_decision(&stalled_with_events, at(1800), at(1700), limit, stall),
            ReconnectRenewal::Renew
        );
    }

    #[test]
    fn saved_pool_stall_after_is_honored_during_reconnect_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
        home.ensure().unwrap();
        assert!(!previously_joined(&home));
        assert_eq!(
            reconnect_stall_after(&home),
            crate::pool::DEFAULT_STALL_AFTER
        );

        let two_hours = Duration::from_secs(2 * 60 * 60);
        save_join_limits(&home, two_hours).unwrap();
        assert!(previously_joined(&home));
        assert_eq!(reconnect_stall_after(&home), two_hours);

        // a run silent for 35 minutes stays within the saved 2h stall limit
        let silent_35m = Activity {
            runs: vec![at(0)],
            ..Activity::default()
        };
        assert_eq!(
            reconnect_renewal_decision(
                &silent_35m,
                at(35 * 60),
                at(35 * 60),
                Duration::from_secs(30 * 60),
                reconnect_stall_after(&home),
            ),
            ReconnectRenewal::Renew
        );
    }

    #[tokio::test]
    async fn previously_joined_member_renews_lease_while_coordinator_unreachable_without_web_listener()
     {
        let _guard = SUPERVISOR_TEST_LOCK.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
        home.ensure().unwrap();

        // mark as previously joined by creating pool.env as apply() does
        let pool_env = home.pool_env_path();
        if let Some(parent) = pool_env.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&pool_env, "POOL_ENV=1\n").unwrap();

        let limits = MemoryLimits::new(&MemoryConfig::default());
        let (supervisor, sup_handle) = SupervisorActor::spawn(
            None,
            SupervisorActor,
            SupervisorArgs::new(home.clone(), None).with_memory(limits.clone()),
        )
        .await
        .unwrap();
        let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
            .await
            .unwrap();
        let waiters = call(&supervisor, |reply| SupervisorMsg::GetWaiters { reply })
            .await
            .unwrap();
        let memory = call(&supervisor, |reply| SupervisorMsg::GetMemory { reply })
            .await
            .unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (retention_handle, _rx) = retention::Retention::new(RetentionConfig::default());

        let iroh_config = IrohConfig {
            port: 0,
            relays: LinkRelays::Disabled,
            peers: BTreeSet::new(),
        };
        let link = FleetLink::start(&home, &iroh_config, false).await.unwrap();
        let identity = LocalIdentity::start(&home).unwrap();
        let machine = identity.machine;

        // seed an unacknowledged job event so temporary_activity reports undelivered > 0
        let spec = JobSpec::parse_value(&json!({
            "api_version": 1,
            "thread": uuid::Uuid::now_v7(),
            "name": "undelivered-job",
            "cwd": dir.path(),
            "priority": "medium",
            "preempt": { "mode": "wait" },
            "steps": [{ "type": "task", "command": ["true"] }]
        }))
        .unwrap();
        let db = Store::open(&home.db_path()).unwrap();
        db.submit_job(&NewJob {
            id: JobId::new(),
            machine,
            origin: MachineId::new(),
            spec,
            env: TaskEnv {
                path: "/bin:/usr/bin".into(),
                home: dir.path().display().to_string(),
            },
            origin_protocol: CLUSTER_PROTOCOL_VERSION,
            submitted_at: Some(Utc::now()),
            placement: None,
        })
        .unwrap();
        drop(db);

        // `web: None` simulates `--web-listen off`
        let state = AppState {
            home: home.clone(),
            store,
            supervisor: supervisor.clone(),
            web: None,
            content: None,
            content_https_port: None,
            stream_slots: StreamSlots::new(),
            machine: LocalMachine {
                identity,
                name: MachineName::parse("temp-worker").unwrap(),
                protocol: SUPPORTED_PROTOCOLS,
            },
            fleet: FleetState::Disabled,
            presence: Presence::start(Default::default()),
            message_receiver: message_receiver::MessageReceiver::default(),
            locks: DaemonLocks::default(),
            clock: crate::clock::Clock::System,
            thread_titles: None,
            waiters,
            shutdown,
            ci: Default::default(),
            memory,
            memory_limits: limits,
            retention: retention_handle,
            pools: None,
            fleet_link: Some(link.clone()),
            temporary: Member::new(true),
            standing: standing::StandingServices::default(),
            _t3_state: crate::t3::T3State::install(&dir.path().join("t3")),
        };

        // mock cloudlease: accept two renews, then return 410 lease_ended to terminate cleanly
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let cloudlease_addr = listener.local_addr().unwrap();
        let renew_count = Arc::new(AtomicUsize::new(0));
        let server_count = Arc::clone(&renew_count);
        let server = std::thread::spawn(move || {
            for call_idx in 0..3 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf);
                server_count.fetch_add(1, Ordering::SeqCst);
                let (status, body) = if call_idx < 2 {
                    (
                        200,
                        json!({
                            "heartbeat_deadline_at": "2026-12-08T01:03:00Z",
                            "hard_deadline_at": "2026-12-08T02:00:00Z",
                            "idle_hold_until": null,
                        })
                        .to_string(),
                    )
                } else {
                    (
                        410,
                        json!({
                            "error": {
                                "code": "lease_ended",
                                "message": "lease ended for test",
                                "retryable": false
                            }
                        })
                        .to_string(),
                    )
                };
                let resp = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).unwrap();
            }
        });

        let lease: LeaseCredential = serde_json::from_value(json!({
            "lease_id": "run_1-1",
            "token": "cll_secret",
            "api_base": format!("http://{cloudlease_addr}"),
            "hard_deadline_at": "2026-12-08T02:00:00Z",
            "heartbeat_ttl_secs": 180,
        }))
        .unwrap();

        // point at a random unreachable hub key and closed port
        let unreachable_hub_key = iroh::SecretKey::generate();
        let closed_port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let hub = LinkAddr {
            id: unreachable_hub_key.public(),
            relay: None,
            addrs: vec![SocketAddr::from(([127, 0, 0, 1], closed_port))],
        };
        let config = TemporaryConfig {
            pool: PoolName::from_class(JobClass::parse("ci-pool").unwrap()),
            slot: SlotId::new(),
            hub,
            link_listen: SocketAddr::from(([127, 0, 0, 1], 0)),
            join_token: JoinToken::generate().unwrap(),
            lease_file: dir.path().join("lease.json"),
            renew_interval: Duration::from_millis(25),
        };

        // dial_coordinator succeeds even with `--web-listen off` (`state.web == None`)
        let coordinator = dial_coordinator(&state, &config).await.unwrap();

        // while coordinator is unreachable, previously joined member with undelivered
        // work renews its lease immediately and stops cleanly when cloudlease answers 410
        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            join_while_renewing(&state, &config, &coordinator, &lease),
        )
        .await
        .unwrap();
        assert!(matches!(outcome, ReconnectOutcome::LeaseEnded));
        assert!(renew_count.load(Ordering::SeqCst) >= 3);

        server.join().unwrap();
        link.close().await;
        supervisor.stop(None);
        let _ = sup_handle.await;
    }
}
