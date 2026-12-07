//! `homebased gc`: prune finished output and idle T3 threads now, under the
//! `[retention]` settings

use std::process::ExitCode;

use clap::Args;
use serde_json::json;

use super::{Ctx, OutputMode};
use crate::client::Client;
use crate::error::AppError;
use crate::retention::{GcReport, OutputKind, T3Pass, T3Report};

/// Largest pruned entries a human report lists
const LISTED: usize = 15;

/// Prune the output of finished tasks, jobs, service runs, direct-message
/// delivery directories, and idle CI slot clones now, rotate oversized
/// append-only logs, prune old terminal database history, and delete idle T3
/// Code threads
///
/// The daemon also does this on `retention.interval`. Only output whose task,
/// job, service run, or message has ended, whose events are settled, and that
/// no waiting task, job, chain, or sleeping thread still needs is pruned. A
/// task whose output was pruned keeps its row, events, and reports until
/// `retention.history_max_age` (90 days by default; `"off"` keeps rows
/// indefinitely), while `task log` says when its output went. A pruned service
/// run loses its row and log together, and each standing service keeps its
/// newest 32 runs. Each applied pass also runs bounded incremental vacuum,
/// passive WAL checkpoint, and `PRAGMA optimize`.
///
/// T3 threads idle longer than `retention.t3.max_age` (7 days by default) are
/// deleted through T3's own `thread.delete`, at most `retention.t3.batch_limit`
/// per pass, so T3 purges their history. Pinned, snoozed, running, waiting, and
/// recent threads, threads with background work, an undelivered subagent
/// result, or an unconsumed merge-back, threads homebased still uses, and
/// threads whose subagents or side chats are kept are never deleted. `gc` exits
/// non-zero when T3's state is unreadable, or T3 is unreachable or older than
/// 0.1.12 with threads to delete, but not on a machine without T3 Code
#[derive(Debug, Args)]
#[command(after_help = crate::cli::AFTER_HELP)]
pub struct GcArgs {
    /// Print what would be pruned and how much it would free, and remove nothing
    #[arg(long)]
    pub dry_run: bool,
    /// After pruning, rebuild the database to return its free pages to disk;
    /// the daemon's other database work waits while it runs
    #[arg(long, conflicts_with = "dry_run")]
    pub vacuum: bool,
}

/// Run one pass in the daemon and print its report
pub async fn run(ctx: &Ctx, args: GcArgs) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    let body = json!({ "dry_run": args.dry_run, "vacuum": args.vacuum });
    let value = client.post("/v1/gc", &body).await?;
    let report: GcReport = serde_json::from_value(value.clone())?;
    match ctx.output {
        OutputMode::Json => ctx.print_json(value)?,
        OutputMode::Quiet => println!("{}", report.freed()),
        OutputMode::Human => print_human(&report),
    }

    Ok(if report.completed() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn print_human(report: &GcReport) {
    let verb = if report.dry_run {
        "would free"
    } else {
        "freed"
    };
    println!("{verb} {}", size(report.freed()));
    println!();
    println!(
        "{:<9} {:>8} {:>10} {:>7} {:>10} {:>6} {:>7} {:>6}",
        "kind", "entries", "size", "pruned", "freed", "live", "recent", "young"
    );
    for kind in &report.kinds {
        println!(
            "{:<9} {:>8} {:>10} {:>7} {:>10} {:>6} {:>7} {:>6}",
            kind_label(kind.kind),
            kind.entries,
            size(kind.bytes),
            kind.pruned,
            size(kind.pruned_bytes),
            kind.kept_live,
            kind.kept_recent,
            kind.kept_young,
        );
    }

    let database = report.database;
    let history_note = if database.history_pruned > 0 {
        let verb = if report.dry_run {
            "would prune"
        } else {
            "pruned"
        };
        format!(", {verb} {} old history rows", database.history_pruned)
    } else {
        String::new()
    };
    let reclaimed_note = if database.reclaimed_bytes > 0 {
        format!(
            ", reclaimed {} via incremental vacuum",
            size(database.reclaimed_bytes)
        )
    } else {
        String::new()
    };
    match database.vacuumed_bytes {
        Some(after) => println!(
            "\ndatabase {} -> {} after vacuum{history_note}",
            size(database.bytes),
            size(after)
        ),
        None if database.incremental_vacuum => println!(
            "\ndatabase {}, {} free (incremental vacuum on){history_note}{reclaimed_note}",
            size(database.bytes),
            size(database.free_bytes)
        ),
        None => println!(
            "\ndatabase {}, {} free (`homebased gc --vacuum` compacts and enables incremental vacuum){history_note}",
            size(database.bytes),
            size(database.free_bytes)
        ),
    }

    if !report.pruned.is_empty() {
        let heading = if report.dry_run {
            "largest to prune"
        } else {
            "largest pruned"
        };
        println!("\n{heading}:");
        for entry in report.pruned.iter().take(LISTED) {
            let ended = entry.ended_at.map_or_else(String::new, |at| {
                format!("  ended {}", at.format("%Y-%m-%d"))
            });
            println!(
                "  {:>8}  {:<8} {:<8} {}{ended}",
                size(entry.bytes),
                kind_label(entry.kind),
                entry.reason.as_str(),
                entry.path.display(),
            );
        }
        if report.pruned.len() > LISTED {
            println!(
                "  ... and {} more (`--json` lists all)",
                report.pruned.len() - LISTED
            );
        }
    }

    for failure in &report.failures {
        eprintln!(
            "could not remove {}: {}",
            failure.path.display(),
            failure.error
        );
    }

    match &report.t3 {
        Some(T3Report::Planned(pass)) => print_t3(report.dry_run, pass),
        Some(T3Report::Skipped { reason }) => eprintln!("\ncould not read T3 threads: {reason}"),
        Some(T3Report::Absent) => println!("\nT3 threads: none, T3 Code is not installed"),
        Some(T3Report::Disabled) => {
            println!("\nT3 threads: off (`[retention.t3] enabled = false`)")
        }
        None => {}
    }
}

fn print_t3(dry_run: bool, pass: &T3Pass) {
    let verb = if dry_run { "would delete" } else { "deleted" };
    println!(
        "\nT3 threads: {} live, {} idle past max_age, {verb} {}, {} left for later passes",
        pass.threads,
        pass.eligible,
        pass.deleted.len(),
        pass.deferred
    );
    if !pass.kept.is_empty() {
        let kept: Vec<String> = pass
            .kept
            .iter()
            .map(|(reason, count)| format!("{} {count}", reason.as_str()))
            .collect();
        println!("  kept: {}", kept.join(", "));
    }
    for deleted in pass.deleted.iter().take(LISTED) {
        println!(
            "  {:<10} idle since {}  {}",
            match deleted.kind {
                crate::retention::T3ThreadKind::TopLevel => "thread",
                crate::retention::T3ThreadKind::Subagent => "subagent",
                crate::retention::T3ThreadKind::SideChat => "side chat",
                crate::retention::T3ThreadKind::Child => "child",
            },
            deleted.last_activity.format("%Y-%m-%d"),
            deleted.title,
        );
    }
    if pass.deleted.len() > LISTED {
        println!(
            "  ... and {} more (`--json` lists all)",
            pass.deleted.len() - LISTED
        );
    }
    let storage = pass.storage;
    println!(
        "  statev2.sqlite {}, {} free for T3 to reuse",
        size(storage.bytes),
        size(storage.free_bytes)
    );
    if !storage.incremental_vacuum {
        println!(
            "  auto_vacuum is off, so the file never shrinks on its own; run `t3 doctor --fix` \
             once to compact it and turn on incremental vacuum (it pauses T3's background \
             service, needs the desktop app closed, and can take an hour on a large file)"
        );
    }
    if let Some(reason) = &pass.unavailable {
        eprintln!("could not reach T3 to delete threads: {reason}");
    }
    for failure in &pass.failures {
        eprintln!(
            "could not delete T3 thread {}: {}",
            failure.thread, failure.error
        );
    }
}

const fn kind_label(kind: OutputKind) -> &'static str {
    match kind {
        OutputKind::Task => "tasks",
        OutputKind::Job => "jobs",
        OutputKind::Service => "services",
        OutputKind::Checkout => "ci",
        OutputKind::Message => "messages",
    }
}

/// Bytes in the largest binary unit that keeps the number at least 1
fn size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    // display only; precision loss above 2^53 bytes does not matter
    #[allow(clippy::cast_precision_loss)]
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    match unit {
        0 => format!("{bytes}B"),
        _ => format!("{value:.1}{}", UNITS[unit]),
    }
}
