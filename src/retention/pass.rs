//! One retention pass: read the facts, plan, then tombstone and remove

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::Utc;
use uuid::Uuid;

use super::disk;
use super::inventory::{self, Inventory, Roots};
use super::t3::T3Report;
use super::{
    DatabaseReport, Entry, EntryState, GcReport, KeepReason, KindReport, OutputKind, Owner,
    PruneFailure, PruneReason, PrunedEntry, RetentionConfig, Verdict, plan,
};
use crate::daemon::compaction_log::{
    MAX_LOG_BYTES, rotate_compaction_log, rotate_if_oversized, rotated_path,
};
use crate::error::AppError;
use crate::home::{Home, MESSAGE_DELIVERY_LOCK, RUNNER_LOCK_FILE};
use crate::machine::MachineId;
use crate::store::{HistoryGuards, HistoryPruneReport, Store, Tombstone};
use crate::t3::{Freshness, T3Env};

/// Whether a pass removes what it plans to prune
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassMode {
    /// Plan and report only
    DryRun,
    /// Plan, then tombstone and remove
    Apply,
}

/// Wait this long for the daemon's store actor to release the write lock;
/// each write of a pass is one short transaction
const BUSY_TIMEOUT: Duration = Duration::from_secs(30);

/// Tombstones saved per transaction before their directories are removed
const TOMBSTONE_BATCH: usize = 256;

/// Maximum free pages returned to the filesystem by `PRAGMA incremental_vacuum`
/// in one retention pass (1024 × 4 KiB = 4 MiB per pass)
const INCREMENTAL_VACUUM_PAGES: u32 = 1024;

/// Run one pass over `home` with its own database connection, then over the
/// T3 Code install of `t3`
///
/// It reads large directory trees and removes files, so it runs on a blocking
/// thread and never holds the daemon's store actor. `stop` is checked between
/// entries; a stopped pass reports what it did so far
pub fn run_pass(
    home: &Home,
    checkout_root: &Path,
    t3: &T3Env,
    config: &RetentionConfig,
    mode: PassMode,
    stop: &dyn Fn() -> bool,
) -> Result<GcReport, AppError> {
    let started_at = Utc::now();
    let store = Store::open_with_busy_timeout(&home.db_path(), BUSY_TIMEOUT)?;
    let trash = Trash {
        clones: disk::trash_dir(checkout_root),
        services: home.retired_services_dir(),
    };
    let mut failures = Vec::new();
    if mode == PassMode::Apply {
        if let Err(error) = disk::empty_trash(&trash.clones) {
            failures.push(PruneFailure {
                path: trash.clones.clone(),
                error: error.to_string(),
            });
        }
        restore_retired(&store, &home.services_dir(), &trash.services, &mut failures)?;
    }

    let facts = store.retention_facts(checkout_root)?;
    let roots = Roots {
        tasks: home.tasks_dir(),
        jobs: home.jobs_dir(),
        services: home.services_dir(),
        messages: home.messages_dir(),
        checkouts: checkout_root.to_path_buf(),
    };
    let inventory = inventory::entries(&roots, &facts, stop)?;
    let verdicts = plan(config, started_at, &inventory.entries);

    let decided: Vec<(&Entry, Verdict)> = inventory.entries.iter().zip(verdicts).collect();
    let done = match mode {
        PassMode::DryRun => decided
            .iter()
            .map(|(_, verdict)| matches!(verdict, Verdict::Prune(_)))
            .collect(),
        PassMode::Apply => apply(&store, started_at, &decided, &trash, &mut failures, stop)?,
    };

    if mode == PassMode::Apply && !stop() {
        maintain_logs(home, config, started_at, &mut failures);
    }

    // T3 threads run before DB history pruning so freshly deleted local child
    // threads are visible when deciding which attached child-thread links ended;
    // a T3 problem only marks its own part of the report
    let t3_report = super::t3::run(t3, &store, checkout_root, &config.t3, mode, stop);

    let history = if let Some(max_age) = config.history_max_age
        && !stop()
    {
        let age = chrono::Duration::from_std(max_age).map_err(|error| AppError::Internal {
            message: format!("history_max_age out of range: {error}"),
        })?;
        match started_at.checked_sub_signed(age) {
            Some(cutoff) => {
                let guards = history_guards(
                    home,
                    t3,
                    &store,
                    mode,
                    &inventory,
                    &decided,
                    (&done, &t3_report),
                )?;
                store.prune_history(cutoff, &guards, mode == PassMode::DryRun, stop)?
            }
            // an extreme duration whose cutoff precedes representable UTC dates matches no rows
            None => HistoryPruneReport::default(),
        }
    } else {
        HistoryPruneReport::default()
    };

    let mut reclaimed_bytes = 0;
    if mode == PassMode::Apply && !stop() {
        reclaimed_bytes = store.incremental_vacuum(INCREMENTAL_VACUUM_PAGES)?;
        let _ = store.wal_checkpoint_passive()?;
        store.optimize()?;
    }

    let (bytes, free_bytes) = store.database_usage()?;
    let incremental_vacuum = store.auto_vacuum_incremental()?;
    let mut report = report(
        mode,
        started_at,
        &decided,
        &done,
        failures,
        DatabaseReport {
            bytes,
            free_bytes,
            vacuumed_bytes: None,
            history_pruned: history.total,
            incremental_vacuum,
            reclaimed_bytes,
        },
    );
    report.t3 = Some(t3_report);
    Ok(report)
}

/// Where removed directories are moved before they are deleted, each on the
/// filesystem of what it receives so the move is a rename
struct Trash {
    /// Slot clones, under the checkout root
    clones: PathBuf,
    /// Service run directories, under `services/`
    services: PathBuf,
}

/// Prune every entry with a prune verdict; returns which entries are gone
fn apply(
    store: &Store,
    started_at: chrono::DateTime<Utc>,
    decided: &[(&Entry, Verdict)],
    trash: &Trash,
    failures: &mut Vec<PruneFailure>,
    stop: &dyn Fn() -> bool,
) -> Result<Vec<bool>, AppError> {
    let mut done = vec![false; decided.len()];
    let pruned: Vec<usize> = (0..decided.len())
        .filter(|&index| matches!(decided[index].1, Verdict::Prune(_)))
        .collect();
    for batch in pruned.chunks(TOMBSTONE_BATCH) {
        if stop() {
            break;
        }
        let ids: Vec<Uuid> = batch
            .iter()
            .filter_map(|&index| entry_id(decided[index].0))
            .collect();
        let tombstones: Vec<Tombstone> = batch
            .iter()
            .filter_map(|&index| tombstone(decided[index].0, decided[index].1))
            .collect();
        let needed = store.save_tombstones(Utc::now(), started_at, &ids, &tombstones)?;
        let runs: Vec<(Uuid, PathBuf)> = batch
            .iter()
            .filter_map(|&index| match decided[index].0.owner {
                Owner::Service { id } => Some((id, decided[index].0.path.clone())),
                _ => None,
            })
            .collect();
        let lock_held = |dir: &Path| disk::lock_held(&dir.join(RUNNER_LOCK_FILE));
        let retirement = store.retire_service_runs(&runs, &trash.services, &lock_held)?;
        failures.extend(
            retirement
                .unmoved
                .into_iter()
                .map(|(path, error)| PruneFailure { path, error }),
        );
        let retired: HashMap<Uuid, Option<PathBuf>> = retirement
            .retired
            .into_iter()
            .map(|run| (run.id, run.moved))
            .collect();

        for &index in batch {
            let entry = decided[index].0;
            if entry_id(entry).is_some_and(|id| needed.contains(&id)) {
                continue;
            }
            if let Owner::Service { id } = entry.owner {
                // a run kept by the recheck, or whose directory would not
                // move, keeps its row and directory
                let Some(moved) = retired.get(&id) else {
                    continue;
                };
                match moved.as_deref().map(disk::remove).transpose() {
                    Ok(_) => done[index] = true,
                    // the row is gone, and the next pass empties the trash
                    Err(error) => failures.push(PruneFailure {
                        path: entry.path.clone(),
                        error: error.to_string(),
                    }),
                }
                continue;
            }
            match remove(store, entry, &trash.clones) {
                Ok(removed) => done[index] = removed,
                Err(error) => failures.push(PruneFailure {
                    path: entry.path.clone(),
                    error: error.to_string(),
                }),
            }
        }
    }

    // the service trash sits among the run directories, so it goes once
    // empty; anything left in it is the next pass's to sort out
    let _ = std::fs::remove_dir(&trash.services);
    Ok(done)
}

/// Sort out what an earlier pass left in the service trash: a directory
/// whose row is gone is removed, and one whose row a rollback kept goes back
/// to `services/`, so no live row loses its log
fn restore_retired(
    store: &Store,
    services: &Path,
    trash: &Path,
    failures: &mut Vec<PruneFailure>,
) -> Result<(), AppError> {
    // an unreadable trash only stops service runs, which then cannot move
    // into it, not the rest of the pass
    let left = match disk::uuid_dirs(trash) {
        Ok(left) => left,
        Err(error) => {
            failures.push(PruneFailure {
                path: trash.to_path_buf(),
                error: error.to_string(),
            });
            return Ok(());
        }
    };
    let ids: Vec<Uuid> = left.iter().map(|(id, _)| *id).collect();
    let kept = store.existing_services(&ids)?;
    for (id, path) in left {
        let result = if kept.contains(&id) {
            std::fs::rename(&path, services.join(id.to_string()))
        } else {
            disk::remove(&path)
        };
        if let Err(error) = result {
            failures.push(PruneFailure {
                path,
                error: error.to_string(),
            });
        }
    }
    let _ = std::fs::remove_dir(trash);
    Ok(())
}

/// The task or job id an entry's directory is named by; service runs are
/// rechecked by [`Store::retire_service_runs`] instead, and slot clones have
/// none
const fn entry_id(entry: &Entry) -> Option<Uuid> {
    match entry.owner {
        Owner::Record { id } | Owner::Delivery { id } => Some(id),
        Owner::Service { .. }
        | Owner::Message { .. }
        | Owner::Unreferenced
        | Owner::Slot { .. } => None,
    }
}

/// The tombstone a pruned task or job row gets; a leftover already has one,
/// and other owners have no row to mark
fn tombstone(entry: &Entry, verdict: Verdict) -> Option<Tombstone> {
    let Verdict::Prune(reason @ (PruneReason::Age | PruneReason::Size)) = verdict else {
        return None;
    };
    let Owner::Record { id } = entry.owner else {
        return None;
    };
    Some(Tombstone {
        kind: entry.kind,
        id,
        bytes: entry.bytes,
        reason,
    })
}

/// Build external disk and T3 guards for [`Store::prune_history`]
fn history_guards(
    home: &Home,
    t3: &T3Env,
    store: &Store,
    mode: PassMode,
    inventory: &Inventory,
    decided: &[(&Entry, Verdict)],
    (done, t3_report): (&[bool], &T3Report),
) -> Result<HistoryGuards, AppError> {
    let mut guards = HistoryGuards::default();
    guards
        .kept_records
        .extend(inventory.skipped_records.iter().copied());
    guards
        .kept_clones
        .extend(inventory.skipped_clones.iter().cloned());
    guards
        .kept_messages
        .extend(inventory.skipped_messages.iter().copied());

    for ((entry, verdict), &removed) in decided.iter().zip(done) {
        if removed {
            if mode == PassMode::DryRun
                && let Some(t) = tombstone(entry, *verdict)
            {
                guards
                    .planned_tombstones
                    .insert((t.kind.as_str(), t.id.to_string()));
            }
            continue;
        }
        match &entry.owner {
            Owner::Record { id } | Owner::Delivery { id } => {
                guards.kept_records.insert(*id);
            }
            Owner::Slot { .. } => {
                guards.kept_clones.push(entry.path.clone());
            }
            Owner::Message { id } => {
                guards.kept_messages.insert(*id);
            }
            Owner::Unreferenced if entry.kind == OutputKind::Message => {
                if let Some(id) = entry
                    .path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| Uuid::parse_str(name).ok())
                {
                    guards.kept_messages.insert(id);
                }
            }
            Owner::Service { .. } | Owner::Unreferenced => {}
        }
    }

    // classify local child-thread links against an existing, readable local T3
    // database: dead links may prune once reported and old, while live links
    // stay even if stopped (`closed_at IS NOT NULL`) so a resumed child can
    // still report. Re-check `state_file.is_file()` after reading so a file
    // removed mid-call is never mistaken for an empty thread list
    let state_file = t3.userdata().join("statev2.sqlite");
    if state_file.is_file()
        && let Some(local) = std::fs::read_to_string(home.machine_id_path())
            .ok()
            .and_then(|raw| raw.trim().parse::<MachineId>().ok())
        && let Ok(snapshot) = crate::t3::thread_index(t3, Freshness::Latest)
        && state_file.is_file()
    {
        let planned_t3_deletes: HashSet<&str> = match (mode, t3_report) {
            (PassMode::DryRun, T3Report::Planned(pass)) => {
                pass.deleted.iter().map(|d| d.thread.as_str()).collect()
            }
            _ => HashSet::new(),
        };
        for link in store.thread_links()? {
            if link.lineage.child.machine == local {
                let gone = snapshot.thread(&link.lineage.child.t3_thread).is_none()
                    || planned_t3_deletes.contains(link.lineage.child.t3_thread.as_str());
                if gone {
                    guards
                        .dead_local_child_links
                        .insert(link.lineage.id.to_string());
                } else {
                    guards
                        .live_local_child_links
                        .insert(link.lineage.id.to_string());
                }
            }
        }
    }
    Ok(guards)
}

/// Remove one task, job, message, or unreferenced directory, or a slot clone;
/// returns `false` when a concurrent owner reclaimed the entry before removal
fn remove(store: &Store, entry: &Entry, trash: &Path) -> Result<bool, AppError> {
    if entry.kind == OutputKind::Message {
        if disk::lock_held(&entry.path.join(MESSAGE_DELIVERY_LOCK))
            || entry.path.join("t3-pending").exists()
        {
            return Ok(false);
        }
        if let Owner::Message { id } = entry.owner
            && store.message_active(id)?
        {
            return Ok(false);
        }
        disk::remove(&entry.path)?;
        return Ok(true);
    }
    let Owner::Slot { lane } = &entry.owner else {
        disk::remove(&entry.path)?;
        return Ok(true);
    };
    // only an ended clone gets a prune verdict
    let EntryState::Ended { at: last_use, .. } = entry.state else {
        return Ok(false);
    };
    let moved = trash.join(trash_name(&entry.path));
    if !store.retire_slot_clone(lane, &entry.path, last_use, &moved)? {
        return Ok(false);
    }
    disk::remove(&moved)?;
    Ok(true)
}

/// Rotate oversized append-only logs (`compactions.jsonl`, `callback-fallback.log`)
/// and remove rotated `.1` backups older than `history_max_age`
fn maintain_logs(
    home: &Home,
    config: &RetentionConfig,
    now: chrono::DateTime<Utc>,
    failures: &mut Vec<PruneFailure>,
) {
    let compaction = home.compaction_log_path();
    if let Err(error) = rotate_compaction_log(&compaction, MAX_LOG_BYTES) {
        failures.push(PruneFailure {
            path: compaction.clone(),
            error: error.to_string(),
        });
    }
    let fallback = home.fallback_log_path();
    if let Err(error) = rotate_if_oversized(&fallback, MAX_LOG_BYTES) {
        failures.push(PruneFailure {
            path: fallback.clone(),
            error: error.to_string(),
        });
    }

    let Some(max_age) = config.history_max_age else {
        return;
    };
    for active in [&compaction, &fallback] {
        let backup = rotated_path(active);
        let Ok(meta) = std::fs::symlink_metadata(&backup) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let modified: chrono::DateTime<Utc> = meta
            .modified()
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH)
            .into();
        let age = (now - modified).to_std().unwrap_or_default();
        if age >= max_age
            && let Err(error) = std::fs::remove_file(&backup)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            failures.push(PruneFailure {
                path: backup,
                error: error.to_string(),
            });
        }
    }
}

/// `<remote>--<lane>--<nanoseconds>`, so neither two clones nor one clone
/// retired again after a failed removal ever meet in the trash
fn trash_name(clone: &Path) -> PathBuf {
    let name = |path: Option<&Path>| {
        path.and_then(Path::file_name)
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default()
    };
    let stamp = Utc::now().timestamp_nanos_opt().unwrap_or_default();
    PathBuf::from(format!(
        "{}--{}--{stamp}",
        name(clone.parent()),
        name(Some(clone))
    ))
}

fn report(
    mode: PassMode,
    started_at: chrono::DateTime<Utc>,
    decided: &[(&Entry, Verdict)],
    done: &[bool],
    failures: Vec<PruneFailure>,
    database: DatabaseReport,
) -> GcReport {
    let kinds = OutputKind::ALL
        .iter()
        .map(|&kind| kind_report(kind, decided, done))
        .collect();
    let mut pruned: Vec<PrunedEntry> = decided
        .iter()
        .zip(done)
        .filter_map(|((entry, verdict), &done)| {
            let Verdict::Prune(reason) = verdict else {
                return None;
            };
            done.then(|| PrunedEntry {
                kind: entry.kind,
                path: entry.path.clone(),
                bytes: entry.bytes,
                reason: *reason,
                ended_at: match entry.state {
                    EntryState::Ended { at, .. } => Some(at),
                    EntryState::Live { .. } | EntryState::Tombstoned => None,
                },
            })
        })
        .collect();
    pruned.sort_by_key(|entry| std::cmp::Reverse(entry.bytes));

    GcReport {
        dry_run: mode == PassMode::DryRun,
        started_at,
        kinds,
        pruned,
        failures,
        database,
        t3: None,
    }
}

fn kind_report(kind: OutputKind, decided: &[(&Entry, Verdict)], done: &[bool]) -> KindReport {
    let mut report = KindReport {
        kind,
        entries: 0,
        bytes: 0,
        pruned: 0,
        pruned_bytes: 0,
        kept_live: 0,
        kept_recent: 0,
        kept_young: 0,
    };
    for ((entry, verdict), &done) in decided.iter().zip(done) {
        if entry.kind != kind {
            continue;
        }
        report.entries += 1;
        report.bytes += entry.bytes;
        match verdict {
            Verdict::Prune(_) if done => {
                report.pruned += 1;
                report.pruned_bytes += entry.bytes;
            }
            // a prune that failed, lost its slot to a run, or that new work came
            // to need stays on disk
            Verdict::Prune(_) => {}
            Verdict::Keep(KeepReason::Live { .. }) => report.kept_live += 1,
            Verdict::Keep(KeepReason::Recent) => report.kept_recent += 1,
            Verdict::Keep(KeepReason::Young) => report.kept_young += 1,
        }
    }

    report
}
