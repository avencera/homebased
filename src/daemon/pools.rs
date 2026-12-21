//! Pool coordinator: the `pool` routes, temporary machines' joins, and the
//! loop that asks cloudlease for machines and drops the ones it deleted
//!
//! Each pass reads every pool's cloudlease run, moves each machine through
//! requested, booting, joined, releasing, and released from what cloudlease
//! reports, asks for machines while ready jobs of the pool's class find no
//! free slot, and ends the pool at its deadline. Placement of the jobs is the
//! CI queue's; this loop only makes and removes the machines it places on.
//! See `docs/temporary-machines.md`

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use chrono::{DateTime, Utc};
use ractor::ActorRef;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::MissedTickBehavior;
use tracing::{debug, info, warn};

use super::AppState;
use super::actors::{StoreMsg, call};
use super::dependencies::held_ci_routes;
use super::fleet_link::{FleetLink, LinkPeer};
use super::fleet_view::Scope;
use crate::config::PoolsConfig;
use crate::domain::API_VERSION;
use crate::error::AppError;
use crate::fleet::advertisement::MACHINE_PROBE_PATH;
use crate::machine::MachineName;
use crate::pool::boot::{BootPayload, BootPlan};
use crate::pool::cloudlease::{
    CloudleaseClient, CloudleaseError, Lease, LeaseState, Run, RunState,
};
use crate::pool::{
    DEFAULT_IDLE_LIMIT, DEFAULT_JOB_RETRIES, DEFAULT_MIN_FREE_DISK_GIB, DEFAULT_STALL_AFTER,
    JoinAnswer, JoinRequest, JoinToken, JoinedMachine, LeaseId, MAX_JOB_RETRIES, MAX_LIFETIME,
    MAX_MACHINES, MachineClass, MachineLease, MachineReleased, MachineState, Pool, PoolCode,
    PoolCost, PoolEnd, PoolError, PoolMachine, PoolName, PoolReach, PoolSettings, PoolState,
    PoolView, ReleaseReason, Rerun, RerunPolicy, RunEndCause, RunId, SlotId, parse_env_file,
};
use crate::pool::{
    DEFAULT_SETUP_TIMEOUT, MAX_SETUP_FAILURES, MAX_SETUP_TIMEOUT, MachineSetup, PoolSetup,
    SetupOutcome, SetupReport, SetupResult, read_setup_script, setup_failures,
};
use crate::queue::ci::{CiSpec, SlotCapacity};
use crate::queue::delivery::{HeldJobEnding, JobRoute};
use crate::store::PoolInsert;
pub(crate) use sizing::PlacementLocks;
use sizing::{LiveSlots, SizingLimits, SizingReads};

mod sizing;

/// Socket routes that change pools: create and release
pub fn socket_routes() -> Router<AppState> {
    Router::new()
        .route("/v1/pools", post(create))
        .route("/v1/pools/{name}/release", post(release))
}

/// Read routes, safe on the TCP listener
pub fn read_routes() -> Router<AppState> {
    Router::new()
        .route("/v1/pools", get(list))
        .route("/v1/pools/{name}", get(show))
}

/// Route a temporary machine joins through, over the Fleet link
pub const JOIN_PATH: &str = "/v1/cluster/pool/join";

/// Route a joined temporary machine reports how its setup script ended on
pub const SETUP_PATH: &str = "/v1/cluster/pool/setup";

/// How long after its join a machine's slots count as coming even while it
/// cannot yet say what it offers
const JOIN_SETTLE: Duration = Duration::from_secs(120);

/// Reconcile passes a pool waits after a machine the provider could not
/// create before it asks for another, doubled for each failure in a row
const CREATE_BACKOFF_PASSES: u32 = 4;

/// What an endpoint with no grant may call on a coordinator: the join only
pub(super) fn enrollment_routes() -> Router<AppState> {
    super::fleet_api::sync_routes().route(JOIN_PATH, post(join))
}

/// What a joined temporary machine may call on its coordinator: join again,
/// report its setup, the Fleet probe, event delivery for its own work, and
/// the bundles of the jobs placed on it; nothing that starts work, sends
/// messages, or reads other machines' tasks
pub(super) fn member_routes(state: &AppState) -> Router<AppState> {
    let routes = enrollment_routes()
        .route(SETUP_PATH, post(setup_report))
        .route(
            "/v1/cluster/job-events",
            post(super::queue_api::member_job_event),
        )
        .route("/v1/cluster/events", post(super::cluster::member_event))
        .route(super::bundles::MEMBER_ROUTE, super::bundles::member_route())
        .route(
            super::bundles::OWN_BUNDLE_ROUTE,
            super::bundles::own_bundle_route(),
        );
    let Some(fleet) = state.fleet.handle() else {
        return routes;
    };
    let fleet = fleet.clone();
    routes.route(
        MACHINE_PROBE_PATH,
        get(move || super::cluster::machine(fleet.clone())),
    )
}

/// Reserve locally recorded pool identities before opening permanent peer access,
/// even when cloudlease is unavailable or the coordinator is disabled
pub(super) async fn member_endpoints(
    store: &ActorRef<StoreMsg>,
) -> Result<BTreeSet<iroh::EndpointId>, AppError> {
    let mut endpoints = BTreeSet::new();
    for pool in call(store, |reply| StoreMsg::Pools { reply }).await? {
        let machines = call(store, |reply| StoreMsg::PoolMachines {
            pool: pool.name,
            reply,
        })
        .await?;
        endpoints.extend(
            machines
                .iter()
                .filter_map(|machine| machine.state.joined().map(|joined| joined.endpoint)),
        );
    }
    Ok(endpoints)
}

fn configured(state: &AppState) -> Result<&PoolsConfig, AppError> {
    state.pools.as_ref().ok_or_else(|| {
        PoolError::new(
            PoolCode::PoolsNotConfigured,
            "this daemon has no [pools] config, so it cannot reach cloudlease",
        )
        .into()
    })
}

/// Body of `POST /v1/pools`
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateBody {
    api_version: u32,
    name: PoolName,
    machine_class: MachineClass,
    max_machines: u32,
    #[serde(with = "humantime_serde")]
    deadline: Duration,
    #[serde(default)]
    slots: Option<SlotCapacity>,
    #[serde(default, with = "humantime_serde")]
    idle_limit: Option<Duration>,
    #[serde(default, with = "humantime_serde")]
    stall_after: Option<Duration>,
    #[serde(default)]
    env_file: Option<std::path::PathBuf>,
    #[serde(default)]
    spend_cap_cents: Option<std::num::NonZeroU32>,
    #[serde(default)]
    min_free_disk_gib: Option<u64>,
    #[serde(default)]
    job_retries: Option<u32>,
    #[serde(default)]
    setup_script: Option<std::path::PathBuf>,
    #[serde(default, with = "humantime_serde")]
    setup_timeout: Option<Duration>,
}

impl CreateBody {
    fn into_pool(self, now: DateTime<Utc>) -> Result<Pool, AppError> {
        let usage = |message: String| AppError::Usage { message };
        if self.api_version != API_VERSION {
            return Err(usage(format!("api_version must be {API_VERSION}")));
        }
        if !(1..=MAX_MACHINES).contains(&self.max_machines) {
            return Err(usage(format!("--max must be 1 through {MAX_MACHINES}")));
        }
        if self.deadline.is_zero() || self.deadline > MAX_LIFETIME {
            return Err(usage(
                "--deadline must be more than 0 and at most 24h".into(),
            ));
        }
        let slots = self.slots.unwrap_or_else(|| SlotCapacity::default().grow());
        if slots.get() == 0 {
            return Err(usage("--slots must be at least 1".into()));
        }
        if let Some(path) = &self.env_file {
            read_env(path).map_err(usage)?;
        }
        let job_retries = self.job_retries.unwrap_or(DEFAULT_JOB_RETRIES);
        if job_retries > MAX_JOB_RETRIES {
            return Err(usage(format!(
                "--job-retries must be at most {MAX_JOB_RETRIES}"
            )));
        }
        let setup = match (self.setup_script, self.setup_timeout) {
            (None, None) => None,
            (None, Some(_)) => {
                return Err(usage("--setup-timeout needs --setup-script".into()));
            }
            (Some(script), timeout) => {
                read_setup_script(&script).map_err(usage)?;
                let timeout = timeout.unwrap_or(DEFAULT_SETUP_TIMEOUT);
                if timeout.is_zero() || timeout > MAX_SETUP_TIMEOUT {
                    return Err(usage(format!(
                        "--setup-timeout must be more than 0 and at most {}",
                        humantime::format_duration(MAX_SETUP_TIMEOUT)
                    )));
                }
                Some(PoolSetup { script, timeout })
            }
        };
        let min_free_disk_gib = self.min_free_disk_gib.unwrap_or(DEFAULT_MIN_FREE_DISK_GIB);
        // the machine's config takes GiB that fit in bytes, and would not start otherwise
        if min_free_disk_gib.checked_mul(1 << 30).is_none() {
            return Err(usage(format!(
                "--min-free-disk {min_free_disk_gib} GiB is too large"
            )));
        }

        let deadline = chrono::Duration::from_std(self.deadline)
            .map_err(|_| usage("--deadline does not fit the clock".into()))?;
        Ok(Pool {
            name: self.name,
            settings: PoolSettings {
                machine_class: self.machine_class,
                max_machines: self.max_machines,
                deadline_at: now + deadline,
                slots,
                idle_limit: self.idle_limit.unwrap_or(DEFAULT_IDLE_LIMIT),
                stall_after: self.stall_after.unwrap_or(DEFAULT_STALL_AFTER),
                min_free_disk_gib,
                env_file: self.env_file,
                spend_cap_cents: self.spend_cap_cents,
                job_retries,
                setup,
            },
            run_request: uuid::Uuid::now_v7(),
            run: None,
            state: PoolState::Open,
            created_at: now,
            last_error: None,
            create_failures: None,
            cost: None,
        })
    }
}

fn read_env(path: &std::path::Path) -> Result<Vec<(String, String)>, String> {
    if !path.is_absolute() {
        return Err(format!(
            "--env-file must be absolute, got {}",
            path.display()
        ));
    }
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("read {}: {error}", path.display()))?;
    parse_env_file(&text).map_err(|error| format!("{}: {error}", path.display()))
}

async fn create(
    State(state): State<AppState>,
    Json(body): Json<CreateBody>,
) -> Result<Json<Value>, AppError> {
    configured(&state)?;
    if state.fleet.handle().is_none() {
        return Err(AppError::Usage {
            message: "pools need fleet.enabled = true, so machines can join".into(),
        });
    }
    let pool = body.into_pool(state.clock.now())?;
    refuse_fleet_class(&state, &pool.name).await?;
    let inserted = call(&state.store, |reply| StoreMsg::InsertPool {
        pool: Box::new(pool),
        reply,
    })
    .await?;
    let pool = match inserted {
        PoolInsert::Created(pool) => pool,
        PoolInsert::Exists(existing) => {
            return Err(PoolError::new(
                PoolCode::PoolExists,
                format!(
                    "pool {} is {}; release it or pick another name",
                    existing.name,
                    existing.state.as_str()
                ),
            )
            .into());
        }
    };
    info!(pool = %pool.name, "pool created");
    Ok(Json(view_json(PoolView {
        pool,
        machines: Vec::new(),
    })?))
}

/// Refuse a pool whose class a Fleet machine already offers
///
/// An open pool owns its class: it asks for machines for every waiting job
/// of the class and fails those still waiting when it ends, so it must not
/// share the class with a Fleet machine. A Fleet machine that starts
/// offering the class while the pool is open is not refused, since its
/// offer is its own config: the pool keeps the class until it is released
async fn refuse_fleet_class(state: &AppState, name: &PoolName) -> Result<(), AppError> {
    let (_, statuses) = super::ci_api::fleet_status(state, Scope::All).await?;
    let offered = statuses.iter().any(|status| {
        status
            .offer
            .class(name.class())
            .is_some_and(|offer| offer.capacity.get() > 0)
    });
    if !offered {
        return Ok(());
    }
    Err(PoolError::new(
        PoolCode::ClassOffered,
        format!(
            "a Fleet machine already offers CI class {name} (see `ci slots`); name the pool after a class no Fleet machine offers"
        ),
    )
    .into())
}

async fn list(State(state): State<AppState>) -> Result<Json<Value>, AppError> {
    let pools = call(&state.store, |reply| StoreMsg::Pools { reply }).await?;
    let mut views = Vec::with_capacity(pools.len());
    for pool in pools {
        let name = pool.name.clone();
        let machines = call(&state.store, |reply| StoreMsg::PoolMachines {
            pool: name,
            reply,
        })
        .await?;
        views.push(PoolView { pool, machines });
    }
    Ok(Json(json!({ "api_version": API_VERSION, "pools": views })))
}

async fn show(
    State(state): State<AppState>,
    Path(name): Path<PoolName>,
) -> Result<Json<Value>, AppError> {
    let pool = read_pool(&state, &name).await?;
    let machines = call(&state.store, |reply| StoreMsg::PoolMachines {
        pool: name,
        reply,
    })
    .await?;
    Ok(Json(view_json(PoolView { pool, machines })?))
}

fn view_json(view: PoolView) -> Result<Value, AppError> {
    let mut value = serde_json::to_value(view)?;
    value["api_version"] = json!(API_VERSION);
    Ok(value)
}

async fn read_pool(state: &AppState, name: &PoolName) -> Result<Pool, AppError> {
    let name = name.clone();
    let missing = PoolError::new(PoolCode::PoolNotFound, format!("no pool named {name}"));
    call(&state.store, |reply| StoreMsg::Pool { name, reply })
        .await?
        .ok_or_else(|| missing.into())
}

/// Stop asking for machines and release every machine of the pool; the
/// reconciler does the cloudlease calls
async fn release(
    State(state): State<AppState>,
    Path(name): Path<PoolName>,
) -> Result<Json<Value>, AppError> {
    // only the state changes, in the store, so a reconcile pass saving its
    // own copy at the same time loses neither the release nor the run id
    let missing = PoolError::new(PoolCode::PoolNotFound, format!("no pool named {name}"));
    let release = name.clone();
    let pool = call(&state.store, |reply| StoreMsg::ReleasePool {
        name: release,
        end: PoolEnd::Requested,
        reply,
    })
    .await?
    .ok_or(missing)?;
    info!(pool = %pool.name, state = pool.state.as_str(), "pool release requested");
    let machines = call(&state.store, |reply| StoreMsg::PoolMachines {
        pool: name,
        reply,
    })
    .await?;
    Ok(Json(view_json(PoolView { pool, machines })?))
}

/// Whether a CI job may wait for a machine of the pool its class names
///
/// A job of an open pool's class is admitted even with no machine yet, as
/// long as some machine of the pool could run it to its kill limit: one it
/// has, or one it would ask for now (see [`PoolReach`]); a stopped or
/// releasing pool takes no new job. Without a pool of that class the usual
/// offer check runs
pub(super) async fn admit_pool_job(state: &AppState, ci: &CiSpec) -> Result<bool, AppError> {
    let name = PoolName::from_class(ci.class.clone());
    let pool = call(&state.store, |reply| StoreMsg::Pool { name, reply }).await?;
    let Some(pool) = pool else {
        return Ok(false);
    };
    match pool.state {
        PoolState::Released { .. } => Ok(false),
        PoolState::Stopped { end } => Err(PoolError::new(
            PoolCode::PoolEnded,
            format!(
                "pool {} is stopped and takes no new jobs: {}",
                pool.name,
                end.job_message(&pool.name)
            ),
        )
        .into()),
        PoolState::Releasing { .. } => Err(PoolError::new(
            PoolCode::PoolEnded,
            format!("pool {} is releasing and takes no new jobs", pool.name),
        )
        .into()),
        PoolState::Open => {
            let name = pool.name.clone();
            let machines = call(&state.store, |reply| StoreMsg::PoolMachines {
                pool: name,
                reply,
            })
            .await?;
            let reach = PoolReach::new(&pool, &machines, state.clock.now());
            let kill = ci.kill_after.get();
            if !reach.can_run(kill) {
                return Err(out_of_reach(&pool, &reach, kill).into());
            }
            // a machine has no git credentials, so the coordinator fetches the
            // commit now; one it cannot fetch fails the job before any machine
            // is asked for
            super::bundles::prepare(state, ci).await?;
            Ok(true)
        }
    }
}

/// End a just-saved job its pool admitted if the pool stopped taking jobs
/// since
///
/// Admission fetches the job's commit before the route is saved, and the
/// pool can wind down to released meanwhile. A released pool no longer ends
/// its class's held jobs, so the job would wait forever. The caller holds the
/// job's submission lock; the route it gets back is the saved one
pub(super) async fn end_if_closed(state: &AppState, route: JobRoute) -> Result<JobRoute, AppError> {
    let Some(ci) = &route.spec.ci else {
        return Ok(route);
    };
    let name = PoolName::from_class(ci.class.clone());
    let pool = call(&state.store, |reply| StoreMsg::Pool { name, reply }).await?;
    let Some(pool) = pool else {
        return Ok(route);
    };
    let end = match &pool.state {
        PoolState::Open => return Ok(route),
        PoolState::Stopped { end }
        | PoolState::Releasing { end }
        | PoolState::Released { end, .. } => end,
    };
    let job = route.job;
    let ending = HeldJobEnding::Refused {
        code: end.job_code().to_owned(),
        message: end.job_message(&pool.name),
    };
    call(&state.store, |reply| StoreMsg::EndPoolJob {
        job,
        ending,
        reply,
    })
    .await?;
    let saved = call(&state.store, |reply| StoreMsg::JobRoute { job, reply }).await?;
    Ok(saved.unwrap_or(route))
}

/// Make the bundle of a job pinned to `machine` when it is a machine of the
/// pool its class names, so it reaches that machine with its commit; a
/// regular Fleet machine fetches the commit itself
pub(super) async fn prepare_pinned_pool_job(
    state: &AppState,
    ci: &CiSpec,
    machine: crate::machine::MachineId,
) -> Result<(), AppError> {
    let pool = PoolName::from_class(ci.class.clone());
    let machines = call(&state.store, |reply| StoreMsg::PoolMachines { pool, reply }).await?;
    let member = machines.iter().any(|candidate| {
        !matches!(candidate.state, MachineState::Released { .. })
            && candidate
                .state
                .joined()
                .is_some_and(|joined| joined.machine == machine)
    });
    if member {
        super::bundles::prepare(state, ci).await?;
    }
    Ok(())
}

/// Why a job with kill limit `kill` can run on no machine of `pool`
fn out_of_reach(pool: &Pool, reach: &PoolReach, kill: Duration) -> PoolError {
    let kill = humantime::format_duration(kill);
    // whole seconds, so the message stays short
    let longest = Duration::from_secs(reach.longest_kill().as_secs());
    let longest = humantime::format_duration(longest);
    PoolError::new(
        PoolCode::PoolDeadlineTooClose,
        format!(
            "a job with --kill-after {kill} would outlast every machine of pool {}, which \
             cloudlease deletes by its deadline {}; counting a new machine's boot, the \
             longest --kill-after the pool can run now is {longest}",
            pool.name, pool.settings.deadline_at
        ),
    )
}

/// `POST /v1/cluster/pool/join` over the Fleet link: a temporary machine
/// joins its coordinator
///
/// The machine proves it is the one this coordinator asked for with the
/// single-use token from its boot data, which binds the link's endpoint id to
/// its lease, and gets its settings and the pool's variables back. A retry
/// from the same endpoint gets the same answer while its grant is active
pub(super) async fn join(
    State(state): State<AppState>,
    Extension(peer): Extension<LinkPeer>,
    Json(request): Json<JoinRequest>,
) -> Result<Json<JoinAnswer>, AppError> {
    configured(&state)?;
    let Some(link) = state.fleet_link.clone() else {
        return Err(PoolError::new(
            PoolCode::PoolsNotConfigured,
            "this daemon has no [fleet.iroh] link",
        )
        .into());
    };
    let refused =
        |message: String| -> AppError { PoolError::new(PoolCode::JoinRefused, message).into() };
    if request.api_version != API_VERSION {
        return Err(refused(format!("api_version must be {API_VERSION}")));
    }
    let slot = request.slot;
    let _guard = state.locks.pool_joins.lock(slot).await;
    let Some(mut machine) =
        call(&state.store, |reply| StoreMsg::PoolMachine { slot, reply }).await?
    else {
        return Err(refused(format!("no pool machine {slot}")));
    };
    if machine.pool != request.pool || machine.join_token != request.join_token.hash() {
        return Err(refused(format!(
            "pool machine {slot} does not match this join"
        )));
    }
    let pool = read_pool(&state, &machine.pool).await?;
    // read before anything is granted or saved, so a join that cannot get the
    // pool's variables leaves the machine booting, under its boot timeout
    let env = match &pool.settings.env_file {
        Some(path) => read_env(path).map_err(|error| {
            warn!(pool = %pool.name, "pool env file: {error}");
            refused(format!(
                "the coordinator could not read the pool's env file: {error}"
            ))
        })?,
        None => Vec::new(),
    };
    let setup = match &pool.settings.setup {
        Some(setup) => Some(MachineSetup {
            script: read_setup_script(&setup.script).map_err(|error| {
                warn!(pool = %pool.name, "pool setup script: {error}");
                refused(format!(
                    "the coordinator could not read the pool's setup script: {error}"
                ))
            })?,
            timeout: setup.timeout,
        }),
        None => None,
    };

    match &machine.state {
        MachineState::Booting { lease } if lease.lease == request.lease => {
            if !claims_new_machine(&state, slot, request.machine).await? {
                return Err(refused(format!(
                    "machine {} is already known to this coordinator",
                    request.machine
                )));
            }
            let admission = link
                .admit_member(&state, peer.endpoint, request.machine)
                .await?;
            let joined = JoinedMachine {
                machine: request.machine,
                endpoint: peer.endpoint,
                address: admission.address().clone(),
                joined_at: state.clock.now(),
                setup: None,
            };
            machine.state = MachineState::Joined {
                lease: lease.clone(),
                joined,
            };
            let name = machine.name.clone();
            call(&state.store, |reply| StoreMsg::JoinPoolMachine {
                machine: Box::new(machine),
                admission: Box::new(admission),
                reply,
            })
            .await?;
            info!(pool = %pool.name, machine = %name, "temporary machine joined");
        }
        MachineState::Joined { lease, joined }
            if lease.lease == request.lease
                && joined.machine == request.machine
                && joined.endpoint == peer.endpoint =>
        {
            // cleanup can fail after revocation while the stored row still says
            // joined. Only reconciliation can confirm the lease is running
            if !link.allows_member(joined) {
                return Err(refused(format!("pool machine {slot} has no active grant")));
            }
        }
        MachineState::Requested => {
            return Err(refused(format!(
                "pool machine {slot} has no lease recorded yet; retry"
            )));
        }
        other => {
            return Err(refused(format!(
                "pool machine {slot} is {} and cannot join",
                other.as_str()
            )));
        }
    }

    Ok(Json(JoinAnswer {
        api_version: API_VERSION,
        pool: pool.name,
        slots: pool.settings.slots,
        idle_limit: pool.settings.idle_limit,
        stall_after: pool.settings.stall_after,
        env,
        setup,
    }))
}

/// Restore the route after a restart when cloudlease confirms a running lease
async fn restore_member(
    state: &AppState,
    link: &FleetLink,
    joined: &mut JoinedMachine,
) -> Result<(), AppError> {
    let _guard = state.locks.pool_endpoints.lock(joined.endpoint).await;
    let address = link.restore_pool_member(joined).await?;
    if address == joined.address {
        return Ok(());
    }
    if let Some(fleet) = state.fleet.handle() {
        fleet.remove_explicit(&joined.address).await;
        fleet.add_explicit(address.clone()).await;
    }
    joined.address = address;
    Ok(())
}

/// Revoke a member and remove its route after any pending registration
pub(super) async fn retire_member(state: &AppState, joined: &JoinedMachine) {
    let _guard = state.locks.pool_endpoints.lock(joined.endpoint).await;
    if let Some(link) = &state.fleet_link
        && link.allows_member(joined)
    {
        link.revoke(joined.endpoint);
    }
    if let Some(fleet) = state.fleet.handle() {
        fleet.remove_explicit(&joined.address).await;
    }
}

/// `POST /v1/cluster/pool/setup` over the Fleet link: a joined machine says
/// how its pool's setup script ended
///
/// The first report counts; the reconcile pass releases a machine whose
/// setup failed and stops the pool after [`MAX_SETUP_FAILURES`] in a row
pub(super) async fn setup_report(
    State(state): State<AppState>,
    Extension(peer): Extension<LinkPeer>,
    Json(report): Json<SetupReport>,
) -> Result<Json<Value>, AppError> {
    configured(&state)?;
    if report.api_version != API_VERSION {
        return Err(AppError::Usage {
            message: format!("api_version must be {API_VERSION}"),
        });
    }
    let slot = report.slot;
    // a reconcile pass saves machines under the same lock
    let _guard = state.locks.pool_joins.lock(slot).await;
    let Some(mut machine) =
        call(&state.store, |reply| StoreMsg::PoolMachine { slot, reply }).await?
    else {
        return Err(
            PoolError::new(PoolCode::JoinRefused, format!("no pool machine {slot}")).into(),
        );
    };
    let name = machine.name.clone();
    let MachineState::Joined { joined, .. } = &mut machine.state else {
        return Err(PoolError::new(
            PoolCode::JoinRefused,
            format!("pool machine {slot} is {}", machine.state.as_str()),
        )
        .into());
    };
    peer.require_member(joined.machine)?;
    // only the coordinator knows whether it handed the machine a script, so
    // a report for a pool with none never releases a working machine
    if read_pool(&state, &machine.pool)
        .await?
        .settings
        .setup
        .is_none()
    {
        return Err(AppError::Usage {
            message: format!("pool {} has no setup script", machine.pool),
        });
    }
    if joined.endpoint != peer.endpoint || joined.setup.is_some() {
        return Ok(Json(json!({ "api_version": API_VERSION })));
    }
    match &report.outcome {
        SetupOutcome::Succeeded => info!(machine = %name, "pool machine set up"),
        SetupOutcome::Failed { message } => {
            warn!(machine = %name, "pool machine setup failed: {message}");
        }
    }
    joined.setup = Some(SetupResult {
        outcome: report.outcome,
        at: state.clock.now(),
    });
    save_machine(&state, &machine).await?;
    Ok(Json(json!({ "api_version": API_VERSION })))
}

/// Whether a joining machine's id is one this coordinator has never seen
///
/// The machine names its own id, and when its lease ends the coordinator
/// fails the jobs and forgets the Fleet entry of that id, so the id of this
/// daemon, a Fleet peer, or another pool machine must never be bound to a
/// lease. This check gives the refusal; the store's unique machine id holds
/// when two joins race past it
async fn claims_new_machine(
    state: &AppState,
    slot: SlotId,
    machine: crate::machine::MachineId,
) -> Result<bool, AppError> {
    if machine == state.machine.identity.machine {
        return Ok(false);
    }
    if let Some(fleet) = state.fleet.handle()
        && fleet
            .peers()
            .await
            .iter()
            .any(|peer| peer.machine == machine)
    {
        return Ok(false);
    }

    let pools = call(&state.store, |reply| StoreMsg::Pools { reply }).await?;
    for pool in pools {
        let name = pool.name;
        let machines = call(&state.store, |reply| StoreMsg::PoolMachines {
            pool: name,
            reply,
        })
        .await?;
        let taken = machines.iter().any(|other| {
            other.slot != slot
                && other
                    .state
                    .joined()
                    .is_some_and(|joined| joined.machine == machine)
        });
        if taken {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn save_pool(state: &AppState, pool: &Pool) -> Result<(), AppError> {
    let pool = Box::new(pool.clone());
    call(&state.store, |reply| StoreMsg::UpdatePool { pool, reply }).await
}

async fn save_machine(state: &AppState, machine: &PoolMachine) -> Result<(), AppError> {
    let machine = Box::new(machine.clone());
    call(&state.store, |reply| StoreMsg::UpdatePoolMachine {
        machine,
        reply,
    })
    .await
}

/// What the coordinator asks cloudlease
///
/// The daemon's [`CloudleaseClient`] sends each call over HTTP; a simulation
/// answers from a seeded fake that loses answers, refuses, and fails creates
pub(super) trait Cloudlease: Send + Sync {
    /// Create the pool's run; the same `request` returns the same run
    fn create_run(
        &self,
        request: uuid::Uuid,
        pool: &PoolName,
        settings: &PoolSettings,
    ) -> impl Future<Output = Result<Run, CloudleaseError>> + Send;

    /// Read a run with every lease, released ones too
    fn run(&self, run: &RunId) -> impl Future<Output = Result<Run, CloudleaseError>> + Send;

    /// Release a run and every lease of it
    fn release_run(&self, run: &RunId) -> impl Future<Output = Result<(), CloudleaseError>> + Send;

    /// Ask for one machine; the same slot returns the same lease
    fn create_machine(
        &self,
        run: &RunId,
        slot: SlotId,
        name: &MachineName,
        boot: &BootPayload,
    ) -> impl Future<Output = Result<Lease, CloudleaseError>> + Send;

    /// Release one machine's lease
    fn release_lease(
        &self,
        lease: &LeaseId,
    ) -> impl Future<Output = Result<(), CloudleaseError>> + Send;
}

impl Cloudlease for CloudleaseClient {
    async fn create_run(
        &self,
        request: uuid::Uuid,
        pool: &PoolName,
        settings: &PoolSettings,
    ) -> Result<Run, CloudleaseError> {
        let (client, pool, settings) = (self.clone(), pool.clone(), settings.clone());
        blocking(move || client.create_run(request, &pool, &settings)).await
    }

    async fn run(&self, run: &RunId) -> Result<Run, CloudleaseError> {
        let (client, run) = (self.clone(), run.clone());
        blocking(move || client.run(&run)).await
    }

    async fn release_run(&self, run: &RunId) -> Result<(), CloudleaseError> {
        let (client, run) = (self.clone(), run.clone());
        blocking(move || client.release_run(&run)).await
    }

    async fn create_machine(
        &self,
        run: &RunId,
        slot: SlotId,
        name: &MachineName,
        boot: &BootPayload,
    ) -> Result<Lease, CloudleaseError> {
        let (client, run, name, boot) = (self.clone(), run.clone(), name.clone(), boot.clone());
        blocking(move || client.create_machine(&run, slot, &name, &boot)).await
    }

    async fn release_lease(&self, lease: &LeaseId) -> Result<(), CloudleaseError> {
        let (client, lease) = (self.clone(), lease.clone());
        blocking(move || client.release_lease(&lease)).await
    }
}

/// Run blocking cloudlease calls off the async runtime
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, CloudleaseError> + Send + 'static,
) -> Result<T, CloudleaseError> {
    tokio::task::spawn_blocking(work)
        .await
        .unwrap_or_else(|error| {
            Err(CloudleaseError::Unavailable {
                message: format!("cloudlease call thread: {error}"),
            })
        })
}

/// Reconcile every pool that is not released, forever
pub(super) async fn run(state: AppState) {
    let Some(config) = state.pools.clone() else {
        return;
    };
    let client =
        CloudleaseClient::new(&config.cloudlease_url, config.cloudlease_token_file.clone());
    reconcile_forever(&state, &config, &client).await;
}

/// Reconcile every pool that is not released against `cloudlease`, once per
/// `reconcile_interval`, forever
async fn reconcile_forever<C: Cloudlease>(state: &AppState, config: &PoolsConfig, cloudlease: &C) {
    let mut tick = tokio::time::interval(config.reconcile_interval);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let pools = match call(&state.store, |reply| StoreMsg::Pools { reply }).await {
            Ok(pools) => pools,
            Err(error) => {
                warn!("pool reconcile: {error}");
                continue;
            }
        };
        for pool in pools {
            let name = pool.name.clone();
            let pass = Pass {
                state,
                cloudlease,
                config,
            };
            // a released pool ended its held jobs as it wound down; a job of
            // its class submitted since waits for a Fleet machine that
            // offers the class, so it is not the pool's to end
            if let PoolState::Released { .. } = &pool.state {
                if let Err(error) = super::bundles::remove_if_released(state, &name).await {
                    warn!(pool = %name, "removing a released pool's bundles: {error}");
                }
                if let Err(error) = pass.settle_cost(pool).await {
                    warn!(pool = %name, "reading a released pool's final cost: {error}");
                }
                continue;
            }
            if let Err(error) = pass.reconcile(pool).await {
                warn!(pool = %name, "pool reconcile: {error}");
            }
        }
    }
}

/// One reconcile pass over one pool
struct Pass<'a, C> {
    state: &'a AppState,
    cloudlease: &'a C,
    config: &'a PoolsConfig,
}

impl<C: Cloudlease> Pass<'_, C> {
    async fn reconcile(&self, mut pool: Pool) -> Result<(), AppError> {
        if matches!(pool.state, PoolState::Open | PoolState::Stopped { .. })
            && self.state.clock.now() >= pool.settings.deadline_at
        {
            pool.state = PoolState::Releasing {
                end: PoolEnd::Deadline,
            };
        }

        let run = match self.read_run(&mut pool).await {
            Ok(run) => run,
            Err(error) => {
                pool.last_error = Some(error.to_string());
                // ending waiting jobs needs only this daemon, so a cloudlease
                // outage does not hold them
                if let PoolState::Stopped { end } | PoolState::Releasing { end } = &pool.state {
                    self.end_held_jobs(&pool, end).await?;
                }
                save_pool(self.state, &pool).await?;
                return Ok(());
            }
        };

        let name = pool.name.clone();
        let machines = call(&self.state.store, |reply| StoreMsg::PoolMachines {
            pool: name,
            reply,
        })
        .await?;
        let leases: BTreeMap<uuid::Uuid, &Lease> = run
            .as_ref()
            .map(|run| {
                run.machines
                    .iter()
                    .map(|lease| (lease.request_id, lease))
                    .collect()
            })
            .unwrap_or_default();
        // every machine, released ones too, since their leases show the
        // class's boot grace and lifetime
        let mut synced = Vec::with_capacity(machines.len());
        for machine in machines {
            if !machine.state.is_live() {
                // cloudlease prices an AWS Spot lease once it is gone, so a
                // released machine's final cost can arrive passes later
                let lease = leases.get(&machine.slot.as_uuid()).copied();
                synced.push(self.sync_released_spot(machine, lease).await?);
                continue;
            }
            let slot = machine.slot;
            // a join holds the same lock, so neither saves over the other's
            // record; read the machine again under it
            let _guard = self.state.locks.pool_joins.lock(slot).await;
            let Some(machine) = call(&self.state.store, |reply| StoreMsg::PoolMachine {
                slot,
                reply,
            })
            .await?
            else {
                continue;
            };
            let lease = leases.get(&slot.as_uuid()).copied();
            let machine = self
                .sync_machine(&mut pool, run.as_ref(), machine, lease)
                .await?;
            synced.push(machine);
        }
        let live: Vec<PoolMachine> = synced
            .iter()
            .filter(|machine| machine.state.is_live())
            .cloned()
            .collect();
        if let Some((failures, message)) = setup_failures(&synced)
            && failures >= MAX_SETUP_FAILURES
        {
            stop(&mut pool, PoolEnd::SetupFailed { failures, message });
        }

        match &pool.state {
            PoolState::Open => {
                let reach = PoolReach::new(&pool, &synced, self.state.clock.now());
                self.end_out_of_reach(&pool, &reach).await?;
                self.grow(&mut pool, run.as_ref(), &live, &reach).await?;
            }
            // once its machines finished their jobs and are gone, a stopped
            // pool winds down like a released one
            PoolState::Stopped { end } if live.is_empty() => {
                let end = end.clone();
                self.wind_down(&mut pool, run.as_ref(), &live, end).await?;
            }
            PoolState::Stopped { end } => {
                let end = end.clone();
                self.end_held_jobs(&pool, &end).await?;
            }
            PoolState::Releasing { end } => {
                let end = end.clone();
                self.wind_down(&mut pool, run.as_ref(), &live, end).await?;
            }
            PoolState::Released { .. } => {}
        }
        save_pool(self.state, &pool).await
    }

    /// The pool's run, created first if needed; `None` once there is no run
    /// to read because the pool ended before it had one
    async fn read_run(&self, pool: &mut Pool) -> Result<Option<Run>, CloudleaseError> {
        if pool.run.is_none() {
            if !matches!(pool.state, PoolState::Open) {
                return Ok(None);
            }
            let created = self
                .cloudlease
                .create_run(pool.run_request, &pool.name, &pool.settings)
                .await;
            match created {
                Ok(run) => {
                    info!(pool = %pool.name, run = %run.run_id, "cloudlease run created");
                    pool.run = Some(run.run_id.clone());
                    pool.last_error = None;
                    sync_cost(pool, &run);
                    return Ok(Some(run));
                }
                Err(error @ CloudleaseError::Refused { .. }) => {
                    pool.state = PoolState::Releasing {
                        end: refused_end(&error),
                    };
                    pool.last_error = Some(error.to_string());
                    return Ok(None);
                }
                Err(error) => return Err(error),
            }
        }
        let Some(run) = pool.run.clone() else {
            return Ok(None);
        };
        match self.cloudlease.run(&run).await {
            Ok(run) => {
                pool.last_error = None;
                sync_cost(pool, &run);
                if matches!(pool.state, PoolState::Open) && run.state != RunState::Open {
                    let end =
                        ended_outside(&run, pool.settings.deadline_at, self.state.clock.now());
                    warn!(pool = %pool.name, code = end.job_code(), "cloudlease ended the pool's run");
                    pool.state = PoolState::Releasing { end };
                }
                Ok(Some(run))
            }
            // a run cloudlease no longer has holds no machine and takes no
            // more, so the pool ends
            Err(error) if error.is_gone() => {
                if matches!(pool.state, PoolState::Open) {
                    pool.state = PoolState::Releasing {
                        end: PoolEnd::Refused {
                            code: "run_not_found".into(),
                            message: "cloudlease no longer has the pool's run".into(),
                        },
                    };
                }
                pool.last_error = Some(error.to_string());
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Whether the pool still asks for machines, as stored now: a `pool
    /// release` may have been saved since this pass read it
    async fn still_open(&self, pool: &Pool) -> Result<bool, AppError> {
        if !matches!(pool.state, PoolState::Open) {
            return Ok(false);
        }
        let stored = read_pool(self.state, &pool.name).await?;
        Ok(matches!(stored.state, PoolState::Open))
    }

    /// Move one machine to what cloudlease reports for its lease
    async fn sync_machine(
        &self,
        pool: &mut Pool,
        run: Option<&Run>,
        mut machine: PoolMachine,
        lease: Option<&Lease>,
    ) -> Result<PoolMachine, AppError> {
        let before = machine.clone();
        if let Some(lease) = lease {
            // taken before a release below finishes the machine, so its
            // released record keeps the placement and cost
            machine.sync_spot(lease);
        }
        match (lease, &machine.state) {
            (Some(lease), _) if lease.state == LeaseState::Released => {
                let reason = local_reason(&machine.state)
                    .or_else(|| lease.release_reason())
                    .unwrap_or(ReleaseReason::Other("unknown".into()));
                count_create_failure(pool, &machine, &reason, self.state.clock.now());
                let gone_at = lease.gone_at.unwrap_or_else(|| self.state.clock.now());
                return self.finish(pool, machine, reason, gone_at).await;
            }
            // keep the reason this coordinator gave, if it gave one
            (Some(_), MachineState::Releasing { .. }) => {}
            (Some(lease), state) if lease.state == LeaseState::Releasing => {
                let reason = lease
                    .release_reason()
                    .unwrap_or(ReleaseReason::Other("unknown".into()));
                let joined = state.joined().cloned();
                // the stored lease keeps the boot deadline, which renewals
                // moved on cloudlease's side
                let kept = state.lease().cloned();
                count_create_failure(pool, &machine, &reason, self.state.clock.now());
                machine.state = MachineState::Releasing {
                    lease: kept.unwrap_or_else(|| machine_lease(lease)),
                    joined,
                    reason,
                };
            }
            // a create whose answer was lost and that the provider is still
            // working on: it is neither a success nor a failure yet, so it must
            // not reset the count of failed creates in a row
            (Some(lease), MachineState::Requested) if lease.state == LeaseState::Provisioning => {}
            // a create whose answer was lost, which the provider took
            (Some(lease), MachineState::Requested) => {
                pool.create_succeeded();
                machine.state = MachineState::Booting {
                    lease: machine_lease(lease),
                };
            }
            // cloudlease deletes a machine that has not joined by the end of
            // its boot grace, which the arm above then reads as releasing
            (
                Some(_),
                MachineState::Booting { .. }
                | MachineState::Joined { .. }
                | MachineState::Released { .. },
            ) => {}
            (None, MachineState::Requested) => match run {
                // the create may not have reached cloudlease: send it again
                Some(_) if self.still_open(pool).await? => {
                    if let Some(end) = self.create_machine(pool, &mut machine).await? {
                        stop(pool, end);
                    }
                }
                // wind-down releases the run first; cloudlease then lists
                // the lease if the create reached it
                Some(run)
                    if run.state == RunState::Open
                        && matches!(pool.state, PoolState::Releasing { .. }) => {}
                // the run ended, or the pool stopped, with no lease for this
                // slot; a create that still lands later holds a lease no
                // record knows, which ends with the run
                _ => machine.state = never_created(self.state.clock.now()),
            },
            (None, _) if run.is_some() => {
                // cloudlease lists every lease of a run, released ones too, so
                // a lease missing from it no longer exists
                return self
                    .finish(
                        pool,
                        machine,
                        ReleaseReason::Other("lease_not_found".into()),
                        self.state.clock.now(),
                    )
                    .await;
            }
            (None, _) if pool.run.is_some() => {
                // cloudlease no longer has the run at all
                return self
                    .finish(
                        pool,
                        machine,
                        ReleaseReason::Other("run_not_found".into()),
                        self.state.clock.now(),
                    )
                    .await;
            }
            (None, _) => {}
        }

        if ends_with_pool(&pool.state, &machine.state) {
            self.release_lease(&mut machine, ReleaseReason::Requested)
                .await;
        } else if setup_failed(&machine.state) {
            // it would never take a job, so it stops costing now
            self.release_lease(&mut machine, ReleaseReason::SetupFailed)
                .await;
        }
        if let MachineState::Joined { joined, .. } = &mut machine.state
            && lease.is_some_and(|lease| lease.state == LeaseState::Running)
            && let Some(link) = &self.state.fleet_link
        {
            restore_member(self.state, link, joined).await?;
        } else if let MachineState::Releasing {
            joined: Some(joined),
            ..
        } = &machine.state
        {
            retire_member(self.state, joined).await;
        }
        if machine != before {
            save_machine(self.state, &machine).await?;
        }
        Ok(machine)
    }

    /// Take a released machine's latest Spot details from its lease, saved
    /// only when they changed
    async fn sync_released_spot(
        &self,
        mut machine: PoolMachine,
        lease: Option<&Lease>,
    ) -> Result<PoolMachine, AppError> {
        let Some(lease) = lease else {
            return Ok(machine);
        };
        let before = machine.spot.clone();
        machine.sync_spot(lease);
        if machine.spot != before {
            save_machine(self.state, &machine).await?;
        }
        Ok(machine)
    }

    /// Read a released pool's run again while its actual cost is not final,
    /// for at most [`COST_SETTLE_WINDOW`] after its release, so `pool show`
    /// gives the cost cloudlease priced once the machines were gone
    ///
    /// A failed read is only logged: the pool is released either way
    async fn settle_cost(&self, pool: Pool) -> Result<(), AppError> {
        let name = pool.name.clone();
        let machines = call(&self.state.store, |reply| StoreMsg::PoolMachines {
            pool: name,
            reply,
        })
        .await?;
        if !pool.cost_settling(&machines, self.state.clock.now()) {
            return Ok(());
        }
        let Some(run_id) = pool.run.clone() else {
            return Ok(());
        };
        let run = match self.cloudlease.run(&run_id).await {
            Ok(run) => run,
            Err(error) => {
                debug!(pool = %pool.name, "reading a released pool's run: {error}");
                return Ok(());
            }
        };
        // a pool create may have replaced the released pool meanwhile, so
        // its cost is set only on the same pool, never by saving it whole
        if let Some(cost) = PoolCost::of_run(&run) {
            let saved = call(&self.state.store, |reply| StoreMsg::SetPoolCost {
                pool: pool.name.clone(),
                run_request: pool.run_request,
                cost,
                reply,
            })
            .await?;
            if !saved {
                return Ok(());
            }
        }
        let leases: BTreeMap<uuid::Uuid, &Lease> = run
            .machines
            .iter()
            .map(|lease| (lease.request_id, lease))
            .collect();
        for machine in machines {
            let lease = leases.get(&machine.slot.as_uuid()).copied();
            self.sync_released_spot(machine, lease).await?;
        }
        Ok(())
    }

    /// Ask cloudlease to release a machine's lease; a failed call is retried
    /// next pass, since the machine stays booting or joined
    async fn release_lease(&self, machine: &mut PoolMachine, reason: ReleaseReason) {
        let Some(lease) = machine.state.lease().cloned() else {
            return;
        };
        match self.cloudlease.release_lease(&lease.lease).await {
            Ok(()) => {}
            Err(error) if error.is_gone() => {}
            Err(error) => {
                warn!(machine = %machine.name, "release lease: {error}");
                return;
            }
        }
        info!(machine = %machine.name, %reason, "temporary machine releasing");
        machine.state = MachineState::Releasing {
            lease,
            joined: machine.state.joined().cloned(),
            reason,
        };
    }

    /// cloudlease confirmed the machine gone: drop it from the Fleet and end
    /// the jobs it still held
    async fn finish(
        &self,
        pool: &Pool,
        mut machine: PoolMachine,
        reason: ReleaseReason,
        gone_at: chrono::DateTime<Utc>,
    ) -> Result<PoolMachine, AppError> {
        let lease = machine.state.lease().cloned();
        let joined = machine.state.joined().cloned();
        if let Some(joined) = &joined {
            retire_member(self.state, joined).await;
            if let Some(fleet) = self.state.fleet.handle() {
                fleet.forget_machine(joined.machine).await;
            }
            let released = MachineReleased {
                pool: pool.name.clone(),
                machine: machine.name.clone(),
                output_lost: reason.may_lose_output(),
                reason: reason.clone(),
                hard_deadline_at: lease
                    .as_ref()
                    .map_or(pool.settings.deadline_at, |lease| lease.hard_deadline_at),
                gone_at,
                attempt: 1,
                not_rerun: None,
            };
            let policy = rerun_policy(self.state, pool, machine.slot).await?;
            end_jobs_of_lost_machine(self.state, joined.machine, &released, &policy).await?;
        }
        info!(machine = %machine.name, %reason, "temporary machine gone");
        machine.state = MachineState::Released {
            lease,
            joined,
            reason,
            gone_at,
        };
        save_machine(self.state, &machine).await?;
        Ok(machine)
    }

    /// Ask for machines while ready jobs of the pool's class have no slot to go to
    async fn grow(
        &self,
        pool: &mut Pool,
        run: Option<&Run>,
        live: &[PoolMachine],
        reach: &PoolReach,
    ) -> Result<(), AppError> {
        let backoff = self.config.reconcile_interval * CREATE_BACKOFF_PASSES;
        if run.is_none() || !pool.creates_allowed(self.state.clock.now(), backoff) {
            return Ok(());
        }
        let wanted = self.wanted_machines(pool, live, reach).await?;
        for _ in 0..wanted {
            if !self.still_open(pool).await? {
                break;
            }
            let token = JoinToken::generate()?;
            let slot = SlotId::new();
            let mut machine = PoolMachine {
                slot,
                pool: pool.name.clone(),
                name: pool.name.machine_name(slot),
                join_token: token.hash(),
                requested_at: self.state.clock.now(),
                state: MachineState::Requested,
                spot: None,
            };
            let Some(boot) = self.boot_data(pool, &machine, &token).await else {
                break;
            };
            // saved before the call, so a lost answer is retried with the same
            // slot and body
            let (saved, saved_boot) = (Box::new(machine.clone()), Box::new(boot.clone()));
            call(&self.state.store, |reply| StoreMsg::InsertPoolMachine {
                machine: saved,
                boot: saved_boot,
                reply,
            })
            .await?;
            let outcome = self.create(pool, &mut machine, &boot).await?;
            if let Some(end) = outcome {
                stop(pool, end);
                break;
            }
            // no answer, a refusal, or a machine the provider could not make
            if !matches!(machine.state, MachineState::Booting { .. }) {
                break;
            }
        }
        Ok(())
    }

    /// How many machines to ask for now, from one moment of the class; see
    /// [`sizing::wanted_machines`]
    async fn wanted_machines(
        &self,
        pool: &Pool,
        live: &[PoolMachine],
        reach: &PoolReach,
    ) -> Result<u32, AppError> {
        let slots_of: Vec<LiveSlots<&JoinedMachine>> = live
            .iter()
            .filter_map(|machine| {
                let ends_at = machine.state.lease().map(|lease| lease.hard_deadline_at);
                match &machine.state {
                    MachineState::Requested | MachineState::Booting { .. } => {
                        Some(LiveSlots::Coming { ends_at })
                    }
                    MachineState::Joined { joined, .. } => Some(LiveSlots::Joined {
                        machine: joined,
                        ends_at,
                    }),
                    MachineState::Releasing { .. } | MachineState::Released { .. } => None,
                }
            })
            .collect();
        let limits = SizingLimits {
            slots: pool.settings.slots.get(),
            room: pool
                .settings
                .max_machines
                .saturating_sub(u32::try_from(live.len()).unwrap_or(u32::MAX)),
        };
        let reads = PoolReads { pass: self, pool };
        sizing::wanted_machines(
            &reads,
            &self.state.locks.ci_placement,
            pool.name.class(),
            reach,
            &slots_of,
            limits,
        )
        .await
    }

    /// Free slots of the pool's class a joined machine offers now; one that
    /// does not answer offers none
    async fn free_slots(&self, pool: &Pool, joined: &JoinedMachine) -> u32 {
        // a machine that just joined is the Fleet's only once its address was
        // probed, and offers the class only once it applied the join answer;
        // it was asked for this pool, so count its slots rather than ask for
        // another machine in that window. Past it, a machine that cannot say
        // what it offers offers nothing, so waiting jobs get another machine
        // a machine runs the pool's setup before it offers the class, so its
        // slots count as coming until the setup could have timed out
        let settle = match (&pool.settings.setup, &joined.setup) {
            (
                _,
                Some(SetupResult {
                    outcome: SetupOutcome::Failed { .. },
                    ..
                }),
            ) => return 0,
            (Some(setup), None) => JOIN_SETTLE + setup.timeout,
            _ => JOIN_SETTLE,
        };
        let settling = (self.state.clock.now() - joined.joined_at)
            .to_std()
            .is_ok_and(|age| age < settle);
        let unknown = if settling {
            pool.settings.slots.into()
        } else {
            0
        };
        let Ok(status) = super::ci_api::machine_status(self.state, joined.machine).await else {
            return unknown;
        };
        if !status.offer.admission.is_open() {
            return 0;
        }
        status
            .offer
            .class(pool.name.class())
            .map_or(unknown, crate::queue::ci::ClassOffer::free)
    }

    /// Retry the create of a machine whose earlier call got no answer and
    /// left no lease in the run, with the body that call sent, so cloudlease
    /// takes it as the same request; returns why the pool must end when
    /// cloudlease refused for good
    async fn create_machine(
        &self,
        pool: &mut Pool,
        machine: &mut PoolMachine,
    ) -> Result<Option<PoolEnd>, AppError> {
        let slot = machine.slot;
        let boot = call(&self.state.store, |reply| StoreMsg::PendingBoot {
            slot,
            reply,
        })
        .await?
        .ok_or_else(|| AppError::Internal {
            message: format!("pool machine {slot} has no create body to send again"),
        })?;
        self.create(pool, machine, &boot).await
    }

    /// The boot data of a new machine; `None` without a Fleet link to join over
    async fn boot_data(
        &self,
        pool: &Pool,
        machine: &PoolMachine,
        token: &JoinToken,
    ) -> Option<BootPayload> {
        let link = self.state.fleet_link.as_ref()?;
        let hub = link.addr().await;
        let relays = link.member_relays();
        let boot = BootPlan {
            pool: &pool.name,
            slot: machine.slot,
            name: &machine.name,
            join_token: token,
            hub: &hub,
            relays: &relays,
            install: &self.config.machine_install,
            min_free_disk_gib: pool.settings.min_free_disk_gib,
        };
        Some(boot.render())
    }

    /// One create call; returns why the pool must end when cloudlease refused for good
    async fn create(
        &self,
        pool: &mut Pool,
        machine: &mut PoolMachine,
        boot: &BootPayload,
    ) -> Result<Option<PoolEnd>, AppError> {
        let Some(run) = pool.run.clone() else {
            return Ok(None);
        };
        let created = self
            .cloudlease
            .create_machine(&run, machine.slot, &machine.name, boot)
            .await;
        let end = match created {
            Ok(lease) => {
                info!(pool = %pool.name, machine = %machine.name, lease = %lease.lease_id, "temporary machine requested");
                machine.sync_spot(&lease);
                // cloudlease answers a provider failure with the lease already ending
                match lease.release_reason() {
                    Some(reason) => {
                        count_create_failure(pool, machine, &reason, self.state.clock.now());
                        machine.state = MachineState::Releasing {
                            lease: machine_lease(&lease),
                            joined: None,
                            reason,
                        };
                    }
                    None => {
                        pool.create_succeeded();
                        machine.state = MachineState::Booting {
                            lease: machine_lease(&lease),
                        };
                    }
                }
                None
            }
            Err(error) if error.is_capacity() => {
                pool.last_error = Some(error.to_string());
                machine.state = refused_state(self.state.clock.now());
                None
            }
            Err(error @ CloudleaseError::Refused { .. }) => {
                pool.last_error = Some(error.to_string());
                machine.state = refused_state(self.state.clock.now());
                Some(refused_end(&error))
            }
            Err(error) => {
                // no answer: the lease may exist; the next pass finds it in
                // the run or calls again with the same slot
                pool.last_error = Some(error.to_string());
                None
            }
        };
        save_machine(self.state, machine).await?;
        Ok(end)
    }

    /// The pool takes no more machines: release its run, end its waiting
    /// jobs, and mark it released once every machine is gone
    async fn wind_down(
        &self,
        pool: &mut Pool,
        run: Option<&Run>,
        live: &[PoolMachine],
        end: PoolEnd,
    ) -> Result<(), AppError> {
        // a run still open after a failed release is released next pass, so
        // the pool is not released before cloudlease took the run's release
        let mut run_open = false;
        if let Some(run) = run.filter(|run| run.state == RunState::Open) {
            match self.cloudlease.release_run(&run.run_id).await {
                Ok(()) => {}
                Err(error) if error.is_gone() => {}
                Err(error) => {
                    pool.last_error = Some(error.to_string());
                    run_open = true;
                }
            }
        }

        self.end_held_jobs(pool, &end).await?;
        if live.is_empty() && !run_open {
            info!(pool = %pool.name, "pool released");
            // no job of the pool is left to need its bundles
            super::bundles::remove(self.state, &pool.name);
            pool.state = PoolState::Released {
                end,
                at: self.state.clock.now(),
            };
        }
        Ok(())
    }

    /// End the pool's jobs that have not started and that no machine of the
    /// pool can run to their kill limit any more: time only takes reach away
    async fn end_out_of_reach(&self, pool: &Pool, reach: &PoolReach) -> Result<(), AppError> {
        let held = held_ci_routes(self.state, pool.name.class()).await?;
        for route in held.ready.into_iter().chain(held.waiting) {
            let Some(kill) = route.spec.ci.as_ref().map(|ci| ci.kill_after.get()) else {
                continue;
            };
            if reach.can_run(kill) {
                continue;
            }
            let job = route.job;
            let refusal = out_of_reach(pool, reach, kill);
            let ending = HeldJobEnding::Refused {
                code: refusal.code.as_str().to_owned(),
                message: refusal.message,
            };
            let _guard = self.state.locks.job_submissions.lock(job).await;
            let ended = call(&self.state.store, |reply| StoreMsg::EndPoolJob {
                job,
                ending,
                reply,
            })
            .await?;
            if ended {
                warn!(pool = %pool.name, %job, "job ended: no machine of the pool can run it to its kill limit");
            }
        }
        Ok(())
    }

    /// End the pool's jobs that have not started, with why the pool ended
    async fn end_held_jobs(&self, pool: &Pool, end: &PoolEnd) -> Result<(), AppError> {
        let held = held_ci_routes(self.state, pool.name.class()).await?;
        for route in held.ready.into_iter().chain(held.waiting) {
            let job = route.job;
            let ending = HeldJobEnding::Refused {
                code: end.job_code().to_owned(),
                message: end.job_message(&pool.name),
            };
            let _guard = self.state.locks.job_submissions.lock(job).await;
            call(&self.state.store, |reply| StoreMsg::EndPoolJob {
                job,
                ending,
                reply,
            })
            .await?;
        }
        Ok(())
    }
}

/// What sizing reads for one pool on this daemon
struct PoolReads<'a, C> {
    pass: &'a Pass<'a, C>,
    pool: &'a Pool,
}

impl<'a, C: Cloudlease> SizingReads for PoolReads<'a, C> {
    type Machine = &'a JoinedMachine;

    async fn ready_kills(&self) -> Result<Vec<Duration>, AppError> {
        let held = held_ci_routes(self.pass.state, self.pool.name.class()).await?;
        Ok(held
            .ready
            .iter()
            .filter_map(|route| Some(route.spec.ci.as_ref()?.kill_after.get()))
            .collect())
    }

    async fn free_slots(&self, machine: &Self::Machine) -> u32 {
        self.pass.free_slots(self.pool, machine).await
    }
}

/// Whether jobs of `pool` that lost the machine in `lost` run again: its
/// other machines, as stored, give the pool's reach
async fn rerun_policy(
    state: &AppState,
    pool: &Pool,
    lost: SlotId,
) -> Result<RerunPolicy, AppError> {
    let name = pool.name.clone();
    let machines = call(&state.store, |reply| StoreMsg::PoolMachines {
        pool: name,
        reply,
    })
    .await?;
    Ok(RerunPolicy::new(pool, &machines, lost, state.clock.now()))
}

/// Rerun or fail each job this origin sent to a machine cloudlease
/// confirmed gone, and fail each job held pinned to it
///
/// Each job's submission lock keeps a send still in flight from resolving
/// a route this moves back to held
async fn end_jobs_of_lost_machine(
    state: &AppState,
    machine: crate::machine::MachineId,
    released: &MachineReleased,
    policy: &RerunPolicy,
) -> Result<(), AppError> {
    let jobs = call(&state.store, |reply| StoreMsg::JobsOfReleasedMachine {
        machine,
        reply,
    })
    .await?;
    for job in jobs {
        let _guard = state.locks.job_submissions.lock(job).await;
        let released = Box::new(released.clone());
        let outcome = call(&state.store, |reply| StoreMsg::EndJobOfReleasedMachine {
            job,
            machine,
            released: released.clone(),
            policy: *policy,
            reply,
        })
        .await?;
        match outcome {
            Some(Rerun::Queue { attempt }) => {
                info!(machine = %released.machine, %job, attempt, reason = %released.reason, "job queued again: its machine was lost");
            }
            Some(Rerun::End(not_rerun)) => {
                warn!(machine = %released.machine, %job, reason = %released.reason, ?not_rerun, "job ended with its machine");
            }
            None => {}
        }
    }
    Ok(())
}

/// The lease of a machine that has not joined, so it never renewed and its
/// heartbeat deadline is still the end of its boot grace
/// Take the run's spend onto its pool, keeping the last known spend when
/// cloudlease reports none, so an older answer never erases it
fn sync_cost(pool: &mut Pool, run: &Run) {
    if let Some(cost) = PoolCost::of_run(run) {
        pool.cost = Some(cost);
    }
}

fn machine_lease(lease: &Lease) -> MachineLease {
    MachineLease {
        lease: lease.lease_id.clone(),
        hard_deadline_at: lease.hard_deadline_at,
        created_at: lease.created_at,
        boot_deadline_at: lease.heartbeat_deadline_at,
    }
}

/// Why a pool ends whose run cloudlease ended without this coordinator asking
///
/// The run itself carries no reason, so its leases tell: a spend cap
/// releases them with `spend_cap`. A run past its deadline ends like the
/// pool's own deadline, whichever clock saw it first
fn ended_outside(run: &Run, deadline: DateTime<Utc>, now: DateTime<Utc>) -> PoolEnd {
    let spend_cap = run
        .machines
        .iter()
        .any(|lease| lease.release_reason() == Some(ReleaseReason::SpendCap));
    if spend_cap {
        return PoolEnd::RunEnded {
            cause: RunEndCause::SpendCap,
        };
    }
    if now >= deadline || now >= run.deadline_at {
        return PoolEnd::Deadline;
    }
    PoolEnd::RunEnded {
        cause: RunEndCause::Released,
    }
}

/// A machine whose create cloudlease never took, now that its run ended
fn never_created(now: DateTime<Utc>) -> MachineState {
    MachineState::Released {
        lease: None,
        joined: None,
        reason: ReleaseReason::Other("never_created".into()),
        gone_at: now,
    }
}

/// Whether a joined machine reported that its setup script failed
fn setup_failed(state: &MachineState) -> bool {
    matches!(
        state,
        MachineState::Joined { joined, .. }
            if matches!(
                joined.setup,
                Some(SetupResult { outcome: SetupOutcome::Failed { .. }, .. })
            )
    )
}

/// Stop the pool for a refusal, so its machines finish their jobs
fn stop(pool: &mut Pool, end: PoolEnd) {
    warn!(pool = %pool.name, code = end.job_code(), "pool stopped: it asks for no more machines");
    pool.stop(end);
}

/// Count a machine that ended before it ever joined because the provider
/// could not create it
fn count_create_failure(
    pool: &mut Pool,
    machine: &PoolMachine,
    reason: &ReleaseReason,
    now: DateTime<Utc>,
) {
    let unjoined = matches!(
        machine.state,
        MachineState::Requested | MachineState::Booting { .. }
    );
    if *reason != ReleaseReason::CreateFailed || !unjoined {
        return;
    }
    pool.create_failed(now);
    let failures = pool.create_failures.map_or(0, |failures| failures.count);
    warn!(pool = %pool.name, machine = %machine.name, failures, "the provider could not create a machine");
}

/// Whether a machine is released because its pool no longer runs: a
/// releasing pool releases every machine, a stopped one only those that
/// have not joined, so joined ones finish their jobs
fn ends_with_pool(pool: &PoolState, machine: &MachineState) -> bool {
    match pool {
        PoolState::Open => false,
        PoolState::Stopped { .. } => matches!(machine, MachineState::Booting { .. }),
        PoolState::Releasing { .. } | PoolState::Released { .. } => matches!(
            machine,
            MachineState::Booting { .. } | MachineState::Joined { .. }
        ),
    }
}

fn refused_state(now: DateTime<Utc>) -> MachineState {
    MachineState::Released {
        lease: None,
        joined: None,
        reason: ReleaseReason::Refused,
        gone_at: now,
    }
}

fn refused_end(error: &CloudleaseError) -> PoolEnd {
    match error {
        CloudleaseError::Refused { code, message, .. } => PoolEnd::Refused {
            code: code.clone(),
            message: message.clone(),
        },
        CloudleaseError::Unavailable { message } => PoolEnd::Refused {
            code: "unavailable".into(),
            message: message.clone(),
        },
    }
}

/// The reason this coordinator gave when it started the release itself
fn local_reason(state: &MachineState) -> Option<ReleaseReason> {
    match state {
        MachineState::Releasing { reason, .. } => Some(reason.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod sim;
