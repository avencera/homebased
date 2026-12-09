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
    Alert, AlertMemory, Declared, FAILING_RUNS, HISTORY, StandingSpec, StandingView, Streak, Timing,
};
use crate::service::{
    Ending, Readiness, Service, ServiceEnd, ServiceId, ServiceKind, ServiceRecord, Standing,
    StandingName, StopRequest, worker,
};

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
///
/// Exits cleanly once no standing services are declared and no leftover
/// standing runs remain in the store
pub(super) async fn run(state: AppState, notifier: Option<Arc<Notifier>>) {
    let mut alerts = AlertMemory::default();
    let mut tick = tokio::time::interval(state.standing.timing.tick);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        match pass(&state, &mut alerts, notifier.as_ref()).await {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => warn!("standing service pass: {error}"),
        }
    }
}

async fn pass(
    state: &AppState,
    alerts: &mut AlertMemory,
    notifier: Option<&Arc<Notifier>>,
) -> Result<bool, AppError> {
    let declared = &state.standing.declared;
    let live = call(&state.store, |reply| StoreMsg::ListServices {
        owner: None,
        ended: false,
        reply,
    })
    .await?;
    let mut had_standing = false;
    for record in &live {
        let Some(standing) = record.service.standing() else {
            continue;
        };
        had_standing = true;
        // a standing run whose worker lock is free has no live worker or
        // in-flight start; clean up its process group and end it before
        // reconcile considers starting a replacement
        if !worker_alive(state, record.service.id) {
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

    if declared.is_empty() && !had_standing {
        return Ok(false);
    }

    alerts.retain(declared);
    for service in declared.iter() {
        if let Err(error) = reconcile(state, service, alerts, notifier).await {
            warn!(name = %service.name, "reconcile standing service: {error}");
        }
    }
    Ok(true)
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
    // hold runner.lock before inserting the row so liveness checks never
    // mistake an in-flight start or pre-spawn failure for a lost worker
    let lock = worker::acquire_lock(&state.home, id)?;
    call(&state.store, |reply| StoreMsg::InsertService {
        service: Box::new(service),
        reply,
    })
    .await?;
    if let Err(message) = program {
        let result = not_started(state, id, message).await;
        drop(lock);
        return result;
    }
    match worker::spawn_with_lock(&state.home, id, &declared.env, &lock) {
        Ok(pid) => {
            drop(lock);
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
        Err(error) => {
            let result =
                not_started(state, id, format!("could not start its worker: {error}")).await;
            drop(lock);
            result
        }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use chrono::Utc;
    use ractor::Actor;
    use tempfile::tempdir;
    use tokio::sync::watch;

    use super::{StandingServices, run};
    use crate::config::MemoryConfig;
    use crate::daemon::actors::memory::MemoryLimits;
    use crate::daemon::actors::{StoreMsg, SupervisorActor, SupervisorArgs, SupervisorMsg, call};
    use crate::daemon::{AppState, DaemonLocks, message_receiver, retention, temporary};
    use crate::domain::ExitReason;
    use crate::files::StreamSlots;
    use crate::fleet::FleetState;
    use crate::fleet::directory::LocalMachine;
    use crate::fleet::protocol::SUPPORTED_PROTOCOLS;
    use crate::home::{Home, LockMode, flock_exclusive};
    use crate::machine::{LocalIdentity, MachineName};
    use crate::power::Presence;
    use crate::retention::RetentionConfig;
    use crate::service::standing::Timing;
    use crate::service::{
        Ending, Readiness, Service, ServiceEnd, ServiceId, ServiceKind, Standing, StandingName,
        StopRequest,
    };

    async fn test_state(
        dir: &std::path::Path,
        standing: StandingServices,
    ) -> (AppState, tokio::task::JoinHandle<()>) {
        let home = Home::resolve(Some(dir.join("state"))).unwrap();
        home.ensure().unwrap();
        let limits = MemoryLimits::new(&MemoryConfig::default());
        let (supervisor, sup_handle) = Actor::spawn(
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
        let (_tx, shutdown) = watch::channel(false);
        let (retention_handle, _rx) = retention::Retention::new(RetentionConfig::default());
        let state = AppState {
            home: home.clone(),
            store,
            supervisor,
            web: None,
            content: None,
            content_https_port: None,
            stream_slots: StreamSlots::new(),
            machine: LocalMachine {
                identity: LocalIdentity::start(&home).unwrap(),
                name: MachineName::parse("standing-test").unwrap(),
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
            fleet_link: None,
            temporary: temporary::Member::new(false),
            standing,
            _t3_state: crate::t3::T3State::install(&dir.join("t3")),
        };
        (state, sup_handle)
    }

    #[tokio::test]
    async fn standing_loop_exits_after_initial_pass_when_none_declared_or_live() {
        let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
            .lock()
            .await;
        let dir = tempdir().unwrap();
        let (state, sup_handle) = test_state(dir.path(), StandingServices::default()).await;
        let supervisor = state.supervisor.clone();

        tokio::time::timeout(Duration::from_secs(2), run(state, None))
            .await
            .expect("standing loop should exit when no standing services exist");

        supervisor.stop(None);
        sup_handle.await.unwrap();
    }

    #[tokio::test]
    async fn standing_loop_stops_leftover_standing_service_then_exits() {
        let _guard = crate::daemon::actors::supervisor::SUPERVISOR_TEST_LOCK
            .lock()
            .await;
        let dir = tempdir().unwrap();
        let standing = StandingServices {
            declared: Arc::from([]),
            timing: Timing::scaled(Duration::from_millis(25)),
        };
        let (state, sup_handle) = test_state(dir.path(), standing).await;
        let supervisor = state.supervisor.clone();

        // insert a leftover standing service whose worker lock is still held
        let id = ServiceId::new();
        let paths = state.home.service_paths(id);
        std::fs::create_dir_all(&paths.dir).unwrap();
        let _lock = flock_exclusive(&paths.runner_lock, LockMode::NonBlocking).unwrap();
        let name = StandingName::parse("legacy").unwrap();
        let service = Service {
            id,
            name: name.to_string(),
            cwd: dir.path().to_path_buf(),
            command: vec!["sleep".into(), "60".into()],
            readiness: Readiness::Spawned,
            ready_timeout: Duration::from_secs(5),
            created_at: Utc::now(),
            kind: ServiceKind::Standing(Standing {
                name,
                digest: "deadbeef".into(),
                program: None,
            }),
        };
        call(&state.store, |reply| StoreMsg::InsertService {
            service: Box::new(service),
            reply,
        })
        .await
        .unwrap();

        let store = state.store.clone();
        let task = tokio::spawn(run(state, None));

        // loop requests Reconciled stop and stays alive while the leftover run is live
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let record = call(&store, |reply| StoreMsg::GetService { id, reply })
                    .await
                    .unwrap()
                    .unwrap();
                if record.stop_request == Some(StopRequest::Reconciled) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            !task.is_finished(),
            "loop exited before leftover standing service ended"
        );

        // once the leftover service ends, the standing loop exits cleanly
        call(&store, |reply| StoreMsg::EndService {
            id,
            ending: Ending {
                end: ServiceEnd::Stopped,
                exit: Some(ExitReason::Exit { code: 0 }),
                detail: None,
                at: Utc::now(),
            },
            reply,
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("standing loop should exit once leftover standing run ended")
            .unwrap();

        supervisor.stop(None);
        sup_handle.await.unwrap();
    }
}
