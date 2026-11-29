//! The reconcile loop that keeps config.toml's standing services running
//!
//! At start and on every tick it compares what config.toml declared when the
//! daemon started with the live runs in the store: it starts a declared
//! service with no live run once its backoff has passed, replaces a run whose
//! declaration or program file changed, and stops a run config.toml no longer
//! declares. Runs go through the same store rows and `service-run` workers
//! as thread services, so the worker check in [`super::service_api`] ends a
//! run whose worker vanished, and the next pass starts it again

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::time::MissedTickBehavior;
use tracing::{debug, info, warn};

use super::AppState;
use super::actors::{StoreMsg, call};
use super::service_api::{end_lost, request_stop, worker_alive};
use crate::error::AppError;
use crate::notify::{Notice, NoticePriority, Notifier};
use crate::service::standing::{
    Alert, AlertMemory, Declared, FAILING_RUNS, StandingSpec, StandingView, Streak, Timing,
};
use crate::service::{
    Ending, Readiness, Service, ServiceEnd, ServiceId, ServiceKind, ServiceRecord, Standing,
    StandingName, StopRequest, worker,
};

/// Runs of one standing service read per pass; enough for the longest
/// backoff and the failure count
const HISTORY: usize = 32;

/// Readiness timeout of a run; a standing run counts as up once it has run
/// for a second, so this only bounds a worker that cannot tell
const READY_TIMEOUT: Duration = Duration::from_secs(60);

/// Milliseconds per reconcile tick instead of 10 seconds, with the backoff
/// and the reset scaled to match, so integration tests see restarts without
/// waiting minutes
const TICK_MS_ENV: &str = "HOMEBASED_TEST_STANDING_TICK_MS";

/// Standing services as this daemon runs them, fixed when it starts
#[derive(Debug, Clone, Default)]
pub(crate) struct StandingServices {
    declared: Arc<[Declared]>,
    timing: Timing,
}

impl StandingServices {
    /// Resolve config.toml's declarations against this daemon's home
    /// directory and environment
    pub(crate) fn new(services: &BTreeMap<StandingName, StandingSpec>) -> Self {
        let home = std::env::home_dir().unwrap_or_else(|| PathBuf::from("/"));
        // a variable that is not UTF-8 cannot be set over, so it is left out
        let base: BTreeMap<String, String> = std::env::vars_os()
            .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
            .collect();
        let declared = services
            .iter()
            .map(|(name, spec)| spec.resolve(name, &home, &base))
            .collect();
        let timing = std::env::var(TICK_MS_ENV)
            .ok()
            .and_then(|ms| ms.trim().parse::<u64>().ok())
            .filter(|ms| *ms > 0)
            .map_or_else(Timing::default, |ms| {
                Timing::scaled(Duration::from_millis(ms))
            });
        Self { declared, timing }
    }
}

/// Keep the standing services running for as long as the daemon runs
pub(super) async fn run(state: AppState, notifier: Option<Arc<Notifier>>) {
    let mut alerts = AlertMemory::default();
    let mut tick = tokio::time::interval(state.standing.timing.tick);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        if let Err(error) = pass(&state, &mut alerts, notifier.as_ref()).await {
            warn!("standing service pass: {error}");
        }
    }
}

async fn pass(
    state: &AppState,
    alerts: &mut AlertMemory,
    notifier: Option<&Arc<Notifier>>,
) -> Result<(), AppError> {
    let declared = &state.standing.declared;
    let live = call(&state.store, |reply| StoreMsg::ListServices {
        owner: None,
        ended: false,
        reply,
    })
    .await?;
    for record in &live {
        let Some(standing) = record.service.standing() else {
            continue;
        };
        // this loop records the worker in the pass that saves the row, so a
        // row without one was left by a daemon that died between the two. Its
        // worker may still run: while it holds its lock the row stays live,
        // and a stop still reaches it through the stop request it polls
        if record.worker_pid.is_none() && !worker_alive(state, record.service.id) {
            end_lost(state, record).await;
            continue;
        }
        if record.stop_request.is_none()
            && !declared.iter().any(|service| service.name == standing.name)
        {
            info!(name = %standing.name, id = %record.service.id, "Stopping a standing service config.toml no longer declares");
            request_stop(state, record.service.id, StopRequest::Reconciled).await?;
        }
    }

    alerts.retain(declared);
    for service in declared.iter() {
        if let Err(error) = reconcile(state, service, alerts, notifier).await {
            warn!(name = %service.name, "reconcile standing service: {error}");
        }
    }
    Ok(())
}

async fn reconcile(
    state: &AppState,
    declared: &Declared,
    alerts: &mut AlertMemory,
    notifier: Option<&Arc<Notifier>>,
) -> Result<(), AppError> {
    let timing = &state.standing.timing;
    let runs = runs(state, &declared.name).await?;
    let now = Utc::now();
    let program = declared.program().ok();
    let streak = Streak::of(&runs, timing, |run| declared.matches(run, program.as_ref()));
    let live: Vec<&ServiceRecord> = runs.iter().filter(|run| run.is_live()).collect();
    // a run being stopped says nothing new: it neither recovers the service
    // nor lets an older failure streak under it read as a new one, so alerts
    // wait for its replacement
    let stopping = live.iter().any(|run| run.stop_request.is_some());
    let healthy = live
        .iter()
        .any(|run| run.stop_request.is_none() && run.lasted(now) >= timing.healthy_after);
    if !stopping && let Some(alert) = alerts.observe(&declared.name, streak.failing(), healthy) {
        announce(state, notifier, declared, alert, &runs, &streak);
    }

    if !live.is_empty() {
        for run in live {
            let Some(standing) = run.service.standing() else {
                continue;
            };
            if run.stop_request.is_some() {
                continue;
            }
            if !declared.matches(standing, program.as_ref()) {
                let why = match standing.digest == declared.digest {
                    true => "its program file changed",
                    false => "its declaration changed",
                };
                info!(name = %declared.name, id = %run.service.id, "Replacing a standing service: {why}");
                request_stop(state, run.service.id, StopRequest::Reconciled).await?;
            }
        }
        return Ok(());
    }

    if streak.next_start(timing).is_some_and(|next| next > now) {
        return Ok(());
    }
    start(state, declared).await
}

async fn runs(state: &AppState, name: &StandingName) -> Result<Vec<ServiceRecord>, AppError> {
    call(&state.store, |reply| StoreMsg::StandingRuns {
        name: name.clone(),
        limit: HISTORY,
        reply,
    })
    .await
}

/// Save a run and spawn its worker; a run that cannot start is saved ended,
/// so the backoff spaces out the next try
async fn start(state: &AppState, declared: &Declared) -> Result<(), AppError> {
    let program = declared.program();
    let mut command = declared.command.clone();
    // run exactly the file whose identity is recorded
    if let Ok(program) = &program {
        command[0] = program.path.to_string_lossy().into_owned();
    }
    let service = Service {
        id: ServiceId::new(),
        name: declared.name.to_string(),
        cwd: declared.cwd.clone(),
        command,
        readiness: Readiness::Spawned,
        ready_timeout: READY_TIMEOUT,
        created_at: Utc::now(),
        kind: ServiceKind::Standing(Standing {
            name: declared.name.clone(),
            digest: declared.digest.clone(),
            program: program.as_ref().ok().cloned(),
        }),
    };
    let id = service.id;
    call(&state.store, |reply| StoreMsg::InsertService {
        service: Box::new(service),
        reply,
    })
    .await?;
    if let Err(message) = program {
        return not_started(state, id, message).await;
    }
    match worker::spawn(&state.home, id, &declared.env) {
        Ok(pid) => {
            let pid = i32::try_from(pid).map_err(|_| AppError::Internal {
                message: format!("service worker pid {pid} is out of range"),
            })?;
            call(&state.store, |reply| StoreMsg::SetServiceWorker {
                id,
                pid,
                reply,
            })
            .await?;
            info!(name = %declared.name, %id, "Started a standing service");
            Ok(())
        }
        Err(error) => not_started(state, id, format!("could not start its worker: {error}")).await,
    }
}

async fn not_started(state: &AppState, id: ServiceId, detail: String) -> Result<(), AppError> {
    warn!(%id, "standing service did not start: {detail}");
    let ending = Ending {
        end: ServiceEnd::NotReady,
        exit: None,
        detail: Some(detail),
        at: Utc::now(),
    };
    call(&state.store, |reply| StoreMsg::EndService {
        id,
        ending,
        reply,
    })
    .await?;
    Ok(())
}

/// Send the push notification `alert` calls for; nothing without ntfy
fn announce(
    state: &AppState,
    notifier: Option<&Arc<Notifier>>,
    declared: &Declared,
    alert: Alert,
    runs: &[ServiceRecord],
    streak: &Streak,
) {
    let name = &declared.name;
    let machine = &state.machine.name;
    let healthy = humantime::format_duration(state.standing.timing.healthy_after);
    let latest = runs.first().map_or_else(String::new, |run| {
        format!(" See `homebased service log {}`.", run.service.id)
    });
    let notice = match alert {
        Alert::Failing => {
            let next = streak
                .next_start(&state.standing.timing)
                .map_or_else(String::new, |next| {
                    format!(" Next start at {}.", short_time(next))
                });
            warn!(%name, ends = streak.short, "Standing service keeps failing");
            Notice {
                title: format!("{name} keeps failing on {machine}"),
                message: format!(
                    "Standing service {name} ended {} times in a row without staying up {healthy}.{next}{latest}",
                    streak.short.max(FAILING_RUNS)
                ),
                tags: vec!["warning".into()],
                priority: NoticePriority::High,
            }
        }
        Alert::Recovered => {
            info!(%name, "Standing service recovered");
            Notice {
                title: format!("{name} recovered on {machine}"),
                message: format!("Standing service {name} has stayed up {healthy}.{latest}"),
                tags: vec!["white_check_mark".into()],
                priority: NoticePriority::Default,
            }
        }
    };
    let Some(notifier) = notifier.cloned() else {
        debug!(%name, "no ntfy configured for the standing service alert");
        return;
    };
    tokio::task::spawn_blocking(move || {
        if let Err(error) = notifier.send(&notice) {
            warn!("standing service notice: {error}");
        }
    });
}

fn short_time(at: DateTime<Utc>) -> String {
    at.with_timezone(&chrono::Local)
        .format("%-I:%M:%S %p")
        .to_string()
}

/// Each declared standing service as `status` and `ls` show it
pub(super) async fn views(state: &AppState) -> Result<Vec<StandingView>, AppError> {
    let mut views = Vec::with_capacity(state.standing.declared.len());
    for declared in state.standing.declared.iter() {
        let runs = runs(state, &declared.name).await?;
        views.push(StandingView::of(
            declared,
            &runs,
            &state.standing.timing,
            Utc::now(),
        ));
    }
    Ok(views)
}
