//! `homebased update`: replace the binary and restart serve plus dashboard,
//! here and, on request, on other Fleet machines through held tasks

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::client::Client;
use crate::daemon::fleet_api::MachinesBody;
use crate::error::AppError;
use crate::fleet::directory::{PeerView, Reachability};
use crate::fleet::identity::IdentityStatus;
use crate::fleet::protocol::Compatibility;
use crate::machine::MachineName;
use crate::update::{self, UpdateRequest};

use super::daemon;
use super::{Ctx, OutputMode};

/// Coalesce key of every update task sent to a Fleet machine, so a newer
/// update replaces one still waiting for its machine
pub const FLEET_UPDATE_COALESCE: &str = "homebased-update";

/// Replace this binary from a GitHub release and restart the daemon.
#[derive(Debug, clap::Args)]
#[command(after_help = crate::cli::AFTER_HELP)]
pub struct UpdateArgs {
    /// Release tag (for example `v0.2.0`). Default: latest.
    #[arg(long)]
    pub tag: Option<String>,
    /// GitHub repository that hosts the release.
    #[arg(long, default_value = update::DEFAULT_GIT)]
    pub git: String,
    /// Directory for the `homebased` binary on this machine.
    #[arg(long, conflicts_with = "machine")]
    pub to: Option<PathBuf>,
    /// Also update every known Fleet machine to the same tag. Each gets a task
    /// that runs `homebased update --tag <tag>` there and waits while the
    /// machine is unreachable. Machines already on the tag are skipped
    #[arg(long, conflicts_with = "machine")]
    pub fleet: bool,
    /// Update this Fleet machine instead of this one, as `--fleet` would.
    /// Repeat for each machine
    #[arg(long, value_name = "NAME")]
    pub machine: Vec<String>,
    /// Resolve the release, and the machines it would reach, without
    /// installing, restarting, or sending anything.
    #[arg(long)]
    pub dry_run: bool,
    /// Override the GitHub origin (tests).
    #[arg(long, env = "HOMEBASED_UPDATE_BASE_URL", hide = true)]
    pub base_url: Option<String>,
}

/// Which machines one `homebased update` reaches
enum Reach {
    /// Only this machine
    Local,
    /// This machine, then every known Fleet machine
    Fleet,
    /// Only the named Fleet machines
    Machines(Vec<String>),
}

impl Reach {
    fn from_args(fleet: bool, machines: Vec<String>) -> Self {
        match (fleet, machines.is_empty()) {
            (true, _) => Self::Fleet,
            (false, false) => Self::Machines(machines),
            (false, true) => Self::Local,
        }
    }

    fn updates_local(&self) -> bool {
        matches!(self, Self::Local | Self::Fleet)
    }
}

/// Why one Fleet machine gets no update task
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SkipReason {
    /// Its last probe reported the target version already
    AlreadyOnTag,
    /// It shares no cluster protocol version with this machine, so it would
    /// refuse the task; update it by hand
    Incompatible,
    /// Two live daemons claim its UUID, so nothing may route to it
    DuplicateIdentity,
    /// Another machine has the same name, so a task by name is ambiguous
    NameConflict,
}

impl SkipReason {
    fn code(self) -> &'static str {
        match self {
            Self::AlreadyOnTag => "already_on_tag",
            Self::Incompatible => "protocol_incompatible",
            Self::DuplicateIdentity => "duplicate_machine_identity",
            Self::NameConflict => "name_conflict",
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::AlreadyOnTag => "already on this release",
            Self::Incompatible => "cluster protocol incompatible; update it by hand",
            Self::DuplicateIdentity => "two daemons claim this machine; resolve that first",
            Self::NameConflict => "another machine has this name; update it by hand",
        }
    }
}

/// One Fleet machine an update was aimed at, before anything is sent
struct Target {
    name: MachineName,
    version: String,
    reachable: bool,
    skip: Option<SkipReason>,
}

impl Target {
    fn new(peer: &PeerView, tag: &str) -> Self {
        let skip = if !matches!(peer.identity, IdentityStatus::Consistent) {
            Some(SkipReason::DuplicateIdentity)
        } else if peer.name_conflict {
            Some(SkipReason::NameConflict)
        } else if matches!(peer.compatibility, Compatibility::Incompatible { .. }) {
            Some(SkipReason::Incompatible)
        } else if tag.strip_prefix('v').unwrap_or(tag) == peer.version {
            Some(SkipReason::AlreadyOnTag)
        } else {
            None
        };
        Self {
            name: peer.name.clone(),
            version: peer.version.clone(),
            reachable: matches!(peer.reachability, Reachability::Reachable { .. }),
            skip,
        }
    }
}

/// What happened for one Fleet machine
enum Outcome {
    /// Dry run: a task would be sent
    WouldSend,
    /// Nothing was sent
    Skipped(SkipReason),
    /// The task was accepted; `status` is `held` while the machine is away
    Submitted { task: String, status: String },
    /// The submit failed
    Failed(AppError),
}

impl Outcome {
    fn json(&self, target: &Target) -> Value {
        let mut value = json!({
            "machine": target.name,
            "version": target.version,
            "reachable": target.reachable,
        });
        match self {
            Self::WouldSend => value["outcome"] = json!("would_send"),
            Self::Skipped(reason) => {
                value["outcome"] = json!("skipped");
                value["reason"] = json!(reason.code());
            }
            Self::Submitted { task, status } => {
                value["outcome"] = json!("submitted");
                value["task"] = json!(task);
                value["status"] = json!(status);
            }
            Self::Failed(error) => {
                value["outcome"] = json!("failed");
                value["error"] = error.to_json()["error"].clone();
            }
        }
        value
    }

    fn human(&self, target: &Target) -> String {
        let name = &target.name;
        match self {
            Self::WouldSend => format!("would send to {name} (on {})", target.version),
            Self::Skipped(reason) => format!("skipped {name}: {}", reason.message()),
            Self::Submitted { task, status } if status == "held" => {
                format!("sent to {name}: {task} (held until {name} is reachable)")
            }
            Self::Submitted { task, .. } => format!("sent to {name}: {task}"),
            Self::Failed(error) => format!("failed {name}: {error}"),
        }
    }
}

/// Download the release, replace the binary, and restart serve (and the
/// dashboard), then send the same release to the requested Fleet machines
pub async fn run(ctx: &Ctx, args: UpdateArgs) -> Result<ExitCode, AppError> {
    let reach = Reach::from_args(args.fleet, args.machine);
    let plan = update::plan(&UpdateRequest {
        git: args.git.clone(),
        tag: args.tag,
        dest_dir: args.to,
        base_url: args.base_url,
    })?;
    // resolved before installing, so an unknown machine name fails with nothing changed
    let targets = targets(ctx, &reach, &plan.tag).await?;

    let previous_version = env!("CARGO_PKG_VERSION");
    let local = if args.dry_run || !reach.updates_local() {
        None
    } else {
        update::install(&plan)?;
        daemon::restart_daemon(ctx).await?;
        let status = wait_status(ctx, update::STATUS_WAIT).await;
        Some(
            status
                .as_ref()
                .and_then(|body| body.get("web"))
                .and_then(Value::as_str)
                .map(str::to_owned),
        )
    };

    let mut outcomes = Vec::with_capacity(targets.len());
    for target in &targets {
        let outcome = match (target.skip, args.dry_run) {
            (Some(reason), _) => Outcome::Skipped(reason),
            (None, true) => Outcome::WouldSend,
            (None, false) => send(ctx, target, &plan.tag, &args.git).await,
        };
        outcomes.push(outcome);
    }

    print_result(
        ctx,
        &Report {
            plan: &plan,
            reach: &reach,
            dry_run: args.dry_run,
            local: local.as_ref().map(Option::as_deref),
            previous_version,
            fleet: targets.iter().zip(&outcomes).collect(),
        },
    )?;
    let failed = outcomes
        .iter()
        .any(|outcome| matches!(outcome, Outcome::Failed(_)));
    Ok(if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

/// Fleet machines this update aims at, each with its skip reason if any
async fn targets(ctx: &Ctx, reach: &Reach, tag: &str) -> Result<Vec<Target>, AppError> {
    if matches!(reach, Reach::Local) {
        return Ok(Vec::new());
    }
    let client = Client::new(ctx.home.sock_path());
    let inventory: MachinesBody = super::fleet::decode(client.get("/v1/fleet/machines").await?)?;
    match reach {
        Reach::Local => Ok(Vec::new()),
        Reach::Fleet => Ok(inventory
            .machines
            .iter()
            .map(|peer| Target::new(peer, tag))
            .collect()),
        Reach::Machines(names) => {
            let mut targets: Vec<Target> = Vec::with_capacity(names.len());
            for name in names {
                if name == inventory.local.name.as_str()
                    || name == &inventory.local.machine.to_string()
                {
                    return Err(AppError::Usage {
                        message: format!(
                            "{name} is this machine; run `homebased update` without --machine"
                        ),
                    });
                }
                let target = Target::new(super::fleet::resolve_peer(&inventory, name)?, tag);
                if !targets.iter().any(|seen| seen.name == target.name) {
                    targets.push(target);
                }
            }
            Ok(targets)
        }
    }
}

/// Submit the update task for one machine
async fn send(ctx: &Ctx, target: &Target, tag: &str, git: &str) -> Outcome {
    let mut command = vec!["homebased", "update", "--tag", tag];
    if git != update::DEFAULT_GIT {
        command.extend(["--git", git]);
    }
    let spec = json!({
        "api_version": crate::domain::API_VERSION,
        "name": format!("homebased update {tag}"),
        "cwd": "~/",
        "machine": target.name,
        "wait_for_machine": true,
        "coalesce": FLEET_UPDATE_COALESCE,
        "workload": { "type": "task", "command": command },
    });
    match super::task::submit_spec_value(ctx, spec).await {
        Ok(response) => Outcome::Submitted {
            task: field(&response, "id"),
            status: field(&response, "status"),
        },
        Err(error) => Outcome::Failed(error),
    }
}

fn field(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// Everything one update prints
struct Report<'a> {
    plan: &'a update::UpdatePlan,
    reach: &'a Reach,
    dry_run: bool,
    /// `Some(web)` when this machine was updated and restarted
    local: Option<Option<&'a str>>,
    previous_version: &'a str,
    fleet: Vec<(&'a Target, &'a Outcome)>,
}

fn print_result(ctx: &Ctx, report: &Report<'_>) -> Result<(), AppError> {
    let plan = report.plan;
    let local = report.reach.updates_local();
    match ctx.output {
        OutputMode::Quiet => {
            if local {
                println!("{}", plan.dest.display());
            }
            for (target, outcome) in &report.fleet {
                if let Outcome::Submitted { task, .. } = outcome {
                    println!("{} {task}", target.name);
                }
            }
            Ok(())
        }
        OutputMode::Json => {
            let mut value = json!({
                "api_version": crate::domain::API_VERSION,
                "tag": plan.tag,
                "dry_run": report.dry_run,
            });
            if local {
                value["target"] = json!(plan.target);
                value["path"] = json!(plan.dest);
                value["url"] = json!(plan.url);
                value["previous_version"] = json!(report.previous_version);
                value["restarted"] = json!(report.local.is_some());
                value["web"] = json!(report.local.flatten());
            }
            if !matches!(report.reach, Reach::Local) {
                value["fleet"] = report
                    .fleet
                    .iter()
                    .map(|(target, outcome)| outcome.json(target))
                    .collect();
            }
            ctx.print_json(value)
        }
        OutputMode::Human => {
            if local {
                if report.dry_run {
                    println!(
                        "would install {} to {} ({})",
                        plan.tag,
                        plan.dest.display(),
                        plan.target
                    );
                } else {
                    println!("installed {} to {}", plan.tag, plan.dest.display());
                }
            }
            if let Some(web) = report.local {
                println!("restarted  web: {}", web.unwrap_or("down"));
            }
            if matches!(report.reach, Reach::Fleet) && report.fleet.is_empty() {
                println!("no other Fleet machines known");
            }
            for (target, outcome) in &report.fleet {
                println!("{}", outcome.human(target));
            }
            Ok(())
        }
    }
}

async fn wait_status(ctx: &Ctx, budget: Duration) -> Option<Value> {
    let client = Client::new(ctx.home.sock_path());
    let start = Instant::now();
    loop {
        if let Ok(body) = client.get("/v1/status").await {
            return Some(body);
        }
        if start.elapsed() > budget {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
