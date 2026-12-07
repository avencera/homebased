//! Join the directories on disk with what the database says about their owners

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use uuid::Uuid;

use super::disk::{self, Usage};
use super::{Entry, EntryState, LiveReason, OutputKind, Owner, Sibling};
use crate::error::AppError;
use crate::home::{MESSAGE_DELIVERY_LOCK, RUNNER_LOCK_FILE};
use crate::store::{RecordFact, RetentionFacts, ServiceFact, ServiceState, Standing};

/// Where a pass looks
#[derive(Debug, Clone)]
pub(super) struct Roots {
    /// `tasks/`
    pub(super) tasks: PathBuf,
    /// `jobs/`
    pub(super) jobs: PathBuf,
    /// `services/`
    pub(super) services: PathBuf,
    /// `messages/`
    pub(super) messages: PathBuf,
    /// CI slot clone root
    pub(super) checkouts: PathBuf,
}

/// Measured entries plus directories skipped during inventory whose database
/// rows must still be protected from history pruning
#[derive(Debug, Default)]
pub(super) struct Inventory {
    /// Measured entries ready for planning
    pub(super) entries: Vec<Entry>,
    /// Task and job ids whose output directories exist on disk but could not be
    /// measured or were left to event retention
    pub(super) skipped_records: HashSet<Uuid>,
    /// CI slot clones on disk whose directory could not be measured
    pub(super) skipped_clones: Vec<PathBuf>,
    /// Message ids whose directory exists on disk but could not be measured
    pub(super) skipped_messages: HashSet<Uuid>,
}

/// Every entry under `roots`, measured, with its state from `facts`
///
/// An entry that cannot be measured is skipped: it is never pruned blind, and
/// its id or clone path is recorded so history pruning keeps its database row
pub(super) fn entries(
    roots: &Roots,
    facts: &RetentionFacts,
    stop: &dyn Fn() -> bool,
) -> Result<Inventory, AppError> {
    let mut inventory = Inventory::default();
    for (id, path) in disk::uuid_dirs(&roots.tasks)? {
        if stop() {
            return Ok(inventory);
        }
        match task_entry(facts, id, path) {
            Some(entry) => inventory.entries.push(entry),
            None => {
                inventory.skipped_records.insert(id);
            }
        }
    }
    for (id, path) in disk::uuid_dirs(&roots.jobs)? {
        if stop() {
            return Ok(inventory);
        }
        match job_entry(facts, id, path) {
            Some(entry) => inventory.entries.push(entry),
            None => {
                inventory.skipped_records.insert(id);
            }
        }
    }
    let mut seen = HashSet::new();
    for (id, path) in disk::uuid_dirs(&roots.services)? {
        if stop() {
            return Ok(inventory);
        }
        seen.insert(id);
        inventory.entries.extend(service_entry(facts, id, path));
    }
    // a run whose worker never started has a row and no directory
    let mut bare: Vec<(&Uuid, &ServiceFact)> = facts
        .services
        .iter()
        .filter(|(id, _)| !seen.contains(id))
        .collect();
    bare.sort_by_key(|(id, _)| **id);
    for (&id, fact) in bare {
        inventory.entries.push(Entry {
            kind: OutputKind::Service,
            path: roots.services.join(id.to_string()),
            owner: Owner::Service { id },
            bytes: 0,
            state: service_state(fact),
        });
    }
    for (lane, path) in disk::slot_clones(&roots.checkouts)? {
        if stop() {
            return Ok(inventory);
        }
        let known_clone = facts.clones.contains_key(&path);
        match clone_entry(facts, lane, path.clone()) {
            Some(entry) => inventory.entries.push(entry),
            None if known_clone => inventory.skipped_clones.push(path),
            None => {}
        }
    }
    for (id, path) in disk::uuid_dirs(&roots.messages)? {
        if stop() {
            return Ok(inventory);
        }
        match message_entry(facts, id, path) {
            Some(entry) => inventory.entries.push(entry),
            None => {
                inventory.skipped_messages.insert(id);
            }
        }
    }

    Ok(inventory)
}

fn task_entry(facts: &RetentionFacts, id: Uuid, path: PathBuf) -> Option<Entry> {
    let usage = disk::measure(&path).ok()?;
    let (owner, state) = if let Some(record) = facts.tasks.get(&id) {
        (
            Owner::Record { id },
            record_state(facts, OutputKind::Task, id, record),
        )
    } else if let Some(standing) = facts.task_routes.get(&id) {
        (
            Owner::Delivery { id },
            delivery_state(facts, id, *standing, &usage),
        )
    } else if facts.task_mentions.contains(&id) {
        // events of a task this machine knows only by its events; leave them
        // to the event retention that owns those rows
        return None;
    } else {
        (Owner::Unreferenced, unreferenced_state(&path, &usage))
    };

    Some(Entry {
        kind: OutputKind::Task,
        path,
        owner,
        bytes: usage.bytes,
        state,
    })
}

fn job_entry(facts: &RetentionFacts, id: Uuid, path: PathBuf) -> Option<Entry> {
    let usage = disk::measure(&path).ok()?;
    let (owner, state) = if let Some(record) = facts.jobs.get(&id) {
        (
            Owner::Record { id },
            record_state(facts, OutputKind::Job, id, record),
        )
    } else if let Some(standing) = facts.job_routes.get(&id) {
        (
            Owner::Delivery { id },
            delivery_state(facts, id, *standing, &usage),
        )
    } else {
        (Owner::Unreferenced, unreferenced_state(&path, &usage))
    };

    Some(Entry {
        kind: OutputKind::Job,
        path,
        owner,
        bytes: usage.bytes,
        state,
    })
}

fn service_entry(facts: &RetentionFacts, id: Uuid, path: PathBuf) -> Option<Entry> {
    let usage = disk::measure(&path).ok()?;
    let (owner, state) = match facts.services.get(&id) {
        // the worker records the end and then exits, so it may hold the lock
        // a moment longer
        Some(_) if disk::lock_held(&path.join(RUNNER_LOCK_FILE)) => (
            Owner::Service { id },
            EntryState::Live {
                reason: LiveReason::Locked,
            },
        ),
        Some(fact) => (Owner::Service { id }, service_state(fact)),
        None => (Owner::Unreferenced, unreferenced_state(&path, &usage)),
    };

    Some(Entry {
        kind: OutputKind::Service,
        path,
        owner,
        bytes: usage.bytes,
        state,
    })
}

fn service_state(fact: &ServiceFact) -> EntryState {
    match fact.state {
        ServiceState::Live(reason) => EntryState::Live { reason },
        ServiceState::Ended { ended, aged_from } => EntryState::Ended {
            at: aged_from,
            thread: fact.owner.map(|thread| Sibling { thread, ended }),
        },
    }
}

fn message_entry(facts: &RetentionFacts, id: Uuid, path: PathBuf) -> Option<Entry> {
    let usage = disk::measure(&path).ok()?;
    let state = if disk::lock_held(&path.join(MESSAGE_DELIVERY_LOCK)) {
        EntryState::Live {
            reason: LiveReason::Locked,
        }
    } else if path.join("t3-pending").exists() {
        // durable record of an uncertain T3 send; removing it would let a retry fall back and duplicate
        EntryState::Live {
            reason: LiveReason::UnsettledEvents,
        }
    } else {
        match facts.messages.get(&id).copied() {
            Some(Standing::Live(reason)) => EntryState::Live { reason },
            Some(Standing::Ended(at)) => EntryState::Ended {
                at: at.max(usage.newest),
                thread: None,
            },
            None => EntryState::Ended {
                at: usage.newest,
                thread: None,
            },
        }
    };
    let owner = if facts.messages.contains_key(&id) {
        Owner::Message { id }
    } else {
        Owner::Unreferenced
    };

    Some(Entry {
        kind: OutputKind::Message,
        path,
        owner,
        bytes: usage.bytes,
        state,
    })
}

fn record_state(
    facts: &RetentionFacts,
    kind: OutputKind,
    id: Uuid,
    record: &RecordFact,
) -> EntryState {
    if facts.pruned.contains(&(kind, id)) {
        return EntryState::Tombstoned;
    }
    match (record.standing, facts.needed(id)) {
        (Standing::Live(reason), _) | (Standing::Ended(_), Some(reason)) => {
            EntryState::Live { reason }
        }
        (Standing::Ended(at), None) => EntryState::Ended {
            at,
            thread: Some(Sibling {
                thread: record.thread,
                ended: at,
            }),
        },
    }
}

/// Delivery files of work that ran elsewhere, dated by their newest change
/// when that is later than the last settled event
fn delivery_state(
    facts: &RetentionFacts,
    id: Uuid,
    standing: Standing,
    usage: &Usage,
) -> EntryState {
    match (standing, facts.needed(id)) {
        (Standing::Live(reason), _) | (Standing::Ended(_), Some(reason)) => {
            EntryState::Live { reason }
        }
        (Standing::Ended(settled), None) => EntryState::Ended {
            at: settled.max(usage.newest),
            thread: None,
        },
    }
}

/// A directory nothing names, dated by its newest change
///
/// A task directory exists for a moment before its row during a submit, and a
/// worker of a database this release never opens may still run, so a recent
/// change or a held runner lock keeps it
fn unreferenced_state(path: &Path, usage: &Usage) -> EntryState {
    if disk::lock_held(&path.join(RUNNER_LOCK_FILE)) {
        return EntryState::Live {
            reason: LiveReason::Locked,
        };
    }
    EntryState::Ended {
        at: usage.newest,
        thread: None,
    }
}

/// A slot clone, dated by its latest run
///
/// A clone is not dated by its newest file: a later run's build can leave
/// files whose times say nothing about use, and the runs already say when the
/// slot last used it
///
/// `ci.checkout_root` can be any directory, so only a directory shaped like a
/// clone, under a remote's clone key, whose path a run's `cwd` names is an
/// entry; anything else there, such as a clone from a database this release
/// never opens, is never touched
fn clone_entry(facts: &RetentionFacts, lane: String, path: PathBuf) -> Option<Entry> {
    let runs = facts.clones.get(&path)?;
    let remote = path.parent()?.file_name()?.to_str()?;
    if !is_clone_key(remote) {
        return None;
    }
    let usage = disk::measure(&path).ok()?;
    let busy = facts.lanes.get(&lane).is_some_and(|fact| fact.busy);
    let state = if busy || runs.live {
        EntryState::Live {
            reason: LiveReason::SlotBusy,
        }
    } else {
        EntryState::Ended {
            at: runs.last,
            thread: None,
        }
    };

    Some(Entry {
        kind: OutputKind::Checkout,
        path,
        owner: Owner::Slot { lane },
        bytes: usage.bytes,
        state,
    })
}

/// Whether `name` has the `<segment>-<16 hex digits>` shape of a remote's
/// clone key
fn is_clone_key(name: &str) -> bool {
    name.rsplit_once('-').is_some_and(|(segment, digest)| {
        !segment.is_empty()
            && digest.len() == 16
            && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}
