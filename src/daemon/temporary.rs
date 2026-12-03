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
use crate::pool::cloudlease::{CloudleaseError, LeaseCredential, Renewed, SelfRelease};
use crate::pool::renewal::{Activity, IdleClock, IdleHold, Limits, Renewal};
use crate::pool::setup::SetupDir;
use crate::pool::{JoinAnswer, JoinRequest, SetupOutcome, SetupReport};
use crate::queue::ci::SlotCapacity;
use crate::store::queue::interface::QueueRequest;

/// Wait between attempts to read the lease or join the coordinator
const RETRY: Duration = Duration::from_secs(5);

/// Time limit for one join call
const JOIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Wait between attempts at a renew that failed, within one round
const RENEW_RETRY: Duration = Duration::from_secs(5);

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
    let answer = join_until_accepted(&state, &config, &coordinator, &lease).await;
    info!(pool = %answer.pool, "temporary machine joined its pool");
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
    // from the last renew that answered; an older answer names the same paid
    // hour or one already over, so keeping it after a failed renew is safe
    let mut hold = IdleHold::Unknown;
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
    if state.web.is_none() {
        return Err(AppError::Usage {
            message: "a temporary machine needs its web listener for the coordinator's calls"
                .into(),
        });
    }
    let hub = config.hub.endpoint_addr();
    link.grant(hub.id, Grant::Peer);
    let address = link.forward_to(hub.id, config.link_listen).await?;
    // a machine reconnects promptly so it delivers what it owes while its
    // lease still runs
    link.dial(state, hub, super::fleet_link::RECONNECT);
    Ok(address)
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
        let call = lease.clone();
        let renewed = tokio::task::spawn_blocking(move || call.renew())
            .await
            .unwrap_or_else(|error| {
                Err(CloudleaseError::Unavailable {
                    message: error.to_string(),
                })
            });
        let error = match renewed {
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

    let call = lease.clone();
    let released = tokio::task::spawn_blocking(move || call.release(SelfRelease::Idle))
        .await
        .unwrap_or_else(|error| {
            Err(CloudleaseError::Unavailable {
                message: error.to_string(),
            })
        });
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
