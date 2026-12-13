//! The scan loop every event sender runs
//!
//! A sender names the keys with work pending, such as a task's outbox or a
//! watch's next event, and sends one key's work at a time. The loop owns the
//! rest: it scans at start, after each store change, after each finished
//! attempt, and at each retry time; it runs at most one attempt per key and
//! at most [`Limits::slots`] at once; and it remembers, in memory only, each
//! key's backoff, how many of its event's attempts failed, and since when its
//! receiver could not take the event. A restart forgets all of that, so it
//! grants every event a fresh budget and wait

use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::future::Future;
use std::hash::Hash;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::task::JoinError;
use tokio::time::Instant;
use tracing::warn;

use super::{ActiveWorkers, Retry, earliest};
use crate::clock::Clock;
use crate::daemon::actors::store::StoreChanges;
use crate::error::AppError;

/// How long a failed scan waits before the next
const SCAN_RETRY: Duration = Duration::from_secs(1);

/// Why an attempt left its key's work pending
#[derive(Debug)]
pub(super) enum Unsettled {
    /// A failure that spends one of the event's attempts
    Spent(String),
    /// The receiver cannot take the event yet, or the daemon could not try
    Later(String),
}

impl From<AppError> for Unsettled {
    fn from(error: AppError) -> Self {
        Self::Later(error.to_string())
    }
}

/// One attempt: `Ok` once the key's current work settled
pub(super) type Attempt = Result<(), Unsettled>;

/// What an attempt may still do with its event
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Budget {
    /// One more spent failure uses up the event's attempts, so the sender
    /// settles the event as failed instead
    pub(super) last: bool,
    /// The receiver could not take the event for the whole wait limit, so a
    /// sender that would wait again settles the event as failed instead
    pub(super) waited_out: bool,
}

/// How much one sender does at once and how long an event may fail or wait
#[derive(Debug, Clone, Copy)]
pub(super) struct Limits {
    /// Most attempts running at once
    pub(super) slots: usize,
    /// Spent failures an event may have
    pub(super) attempts: u32,
    /// How long an event may wait for its receiver
    pub(super) wait: chrono::TimeDelta,
}

impl Limits {
    /// Limits of a sender that retries until its work settles
    pub(super) const fn unbudgeted(slots: usize) -> Self {
        Self {
            slots,
            attempts: u32::MAX,
            wait: chrono::TimeDelta::MAX,
        }
    }
}

/// Each key with work pending and what its attempt needs, in the order to
/// try them
pub(super) type Pending<O> = Vec<(<O as Outbox>::Key, <O as Outbox>::Item)>;

/// One kind of saved work a daemon sends, key by key
pub(super) trait Outbox: Clone + Send + Sync + 'static {
    /// What one attempt at a time is allowed for
    type Key: Copy + Eq + Hash + Display + Send + Sync + 'static;
    /// What the scan read for a key and its attempt needs
    type Item: Send + 'static;

    /// Names the work in logs
    const NAME: &'static str;

    /// Every key with work pending, in the order to try them
    fn pending(&self) -> impl Future<Output = Result<Pending<Self>, AppError>> + Send;

    /// Where `item` stands in its key's sequence; an event's budget and wait
    /// start over once this moves
    fn position(item: &Self::Item) -> u64;

    /// Try the key's pending work once
    fn send(
        &self,
        key: Self::Key,
        item: Self::Item,
        budget: Budget,
    ) -> impl Future<Output = Attempt> + Send + 'static;
}

/// What the loop remembers of one key
#[derive(Debug, Clone, Copy)]
struct Memory {
    first_seen: Instant,
    /// Backoff after the last failed attempt
    retry: Option<Retry>,
    /// Position of the event `spent` and `waiting_since` count for
    on: u64,
    spent: u32,
    waiting_since: Option<DateTime<Utc>>,
}

impl Memory {
    fn on(position: u64) -> Self {
        Self {
            first_seen: Instant::now(),
            retry: None,
            on: position,
            spent: 0,
            waiting_since: None,
        }
    }
}

/// The loop's state between wakeups
struct Scan<O: Outbox> {
    outbox: O,
    clock: Clock,
    limits: Limits,
    workers: ActiveWorkers<O::Key, Attempt>,
    memory: HashMap<O::Key, Memory>,
}

/// Send `outbox`'s pending work for as long as the daemon runs
///
/// With every slot busy a store change cannot start an attempt, so the loop
/// waits only for an attempt to finish; the change's wake stays pending and
/// the scan after that finish reads it
pub(super) async fn run<O: Outbox>(outbox: O, changes: StoreChanges, clock: Clock, limits: Limits) {
    let mut scan = Scan {
        outbox,
        clock,
        limits,
        workers: ActiveWorkers::default(),
        memory: HashMap::new(),
    };
    let mut next_retry = None;
    loop {
        // biased, so a seed replays the same branch order; a finished
        // attempt is recorded before the next scan reads the outbox
        tokio::select! {
            biased;
            result = scan.workers.join_next(), if !scan.workers.is_empty() => {
                if let Some((key, joined)) = result {
                    scan.record(key, joined);
                }
            }
            () = changes.changed_or(next_retry), if scan.has_free_slot() => {}
        }
        next_retry = scan.schedule().await;
    }
}

impl<O: Outbox> Scan<O> {
    fn has_free_slot(&self) -> bool {
        self.workers.len() < self.limits.slots
    }

    /// Forget a settled key, or count its failure and back it off
    fn record(&mut self, key: O::Key, joined: Result<Attempt, JoinError>) {
        let error = match joined {
            Ok(Ok(())) => {
                self.memory.remove(&key);
                return;
            }
            Ok(Err(Unsettled::Spent(error))) => {
                let memory = self.remembered(key);
                memory.spent = memory.spent.saturating_add(1);
                error
            }
            Ok(Err(Unsettled::Later(error))) => {
                let now = self.clock.now();
                self.remembered(key).waiting_since.get_or_insert(now);
                error
            }
            Err(error) => format!("worker exited abnormally: {error}"),
        };
        let memory = self.remembered(key);
        let retry = Retry::after_failure(memory.retry, Instant::now());
        memory.retry = Some(retry);
        warn!(%key, "{} delivery deferred: {error}", O::NAME);
    }

    /// The memory of a key an attempt ran for; the attempt's start made it
    fn remembered(&mut self, key: O::Key) -> &mut Memory {
        self.memory.entry(key).or_insert_with(|| Memory::on(0))
    }

    /// Start an attempt for each pending key that has none and is not
    /// backing off, and return the earliest time a backing-off key may be
    /// tried again
    ///
    /// With every slot busy it reads nothing: the scan after the next
    /// finished attempt reads the store and the retry times again
    async fn schedule(&mut self) -> Option<Instant> {
        if !self.has_free_slot() {
            return None;
        }
        let mut pending = match self.outbox.pending().await {
            Ok(pending) => pending,
            Err(error) => {
                warn!("{} scan: {error}", O::NAME);
                return Some(Instant::now() + SCAN_RETRY);
            }
        };
        // a key no longer pending settled; its memory must not outlive it
        let keys: HashSet<O::Key> = pending.iter().map(|(key, _)| *key).collect();
        let workers = &self.workers;
        self.memory
            .retain(|key, _| keys.contains(key) || workers.contains(key));
        // remember even the keys that do not fit. A slow attempt can outlast
        // the backoff of every earlier key and otherwise starve the rest
        pending.retain(|(key, _)| !workers.contains(key));
        for (key, item) in &pending {
            let position = O::position(item);
            self.memory
                .entry(*key)
                .and_modify(|memory| {
                    // a new event starts with a full budget and no wait
                    if memory.on != position {
                        *memory = Memory::on(position);
                    }
                })
                .or_insert_with(|| Memory::on(position));
        }
        pending.sort_by_cached_key(|(key, _)| {
            let memory = &self.memory[key];
            memory.retry.map_or(memory.first_seen, |retry| retry.next)
        });
        let now = Instant::now();
        let mut next_retry = None;
        for (key, item) in pending {
            if !self.has_free_slot() {
                break;
            }
            let memory = &self.memory[&key];
            if let Some(until) = memory.retry.and_then(|retry| retry.waiting_until(now)) {
                next_retry = earliest(next_retry, Some(until));
                continue;
            }
            let budget = Budget {
                last: memory.spent.saturating_add(1) >= self.limits.attempts,
                waited_out: memory
                    .waiting_since
                    .is_some_and(|since| self.clock.now() - since >= self.limits.wait),
            };
            self.workers.spawn(key, self.outbox.send(key, item, budget));
        }
        next_retry
    }
}

#[cfg(test)]
mod sim;
