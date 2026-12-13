//! Deterministic simulation of the scan loop
//!
//! The real loop runs against an in-memory outbox of a dozen keys, each a
//! sequence of events, on a paused current-thread runtime. A seeded driver
//! appends events, settles a key's next event outside the loop, as a
//! connected wait or a suppression does, and restarts the daemon, which
//! aborts the loop and every attempt in flight. Each attempt takes a seeded time and settles its event,
//! spends one of its attempts, waits for its receiver, or panics; a scan of
//! the outbox may fail. Each attempt checks, as it starts:
//!
//! - no key has two attempts running, and no more than [`SLOTS`] run at once
//! - the outbox is not read while every slot is busy
//! - a key that failed is not tried again before its backoff ends
//! - the event it carries is the key's next unsettled one, so no event is
//!   sent again after it settled, unless it settled outside the loop after
//!   the scan read it, which the attempt then finds settled
//! - its budget's `last` is set exactly on the event's last attempt in this
//!   daemon life, and `waited_out` only once the receiver could not take it
//!   for the wait limit, and always soon after; a new event starts over
//!
//! Then faults stop and every event must settle, each exactly once and in order

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::TimeZone;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::super::backoff;
use super::{Attempt, Budget, Limits, Outbox, Unsettled, run};
use crate::clock::Clock;
use crate::daemon::actors::store::StoreChanges;
use crate::error::AppError;
use crate::test_support::sim::{Rng, run_seeds, seeds};

const TEST: &str = "daemon::event_sender::scan::sim::scan_loop_simulation";
const KEYS: usize = 12;
const SLOTS: usize = 3;
const ATTEMPTS: u32 = 3;
const WAIT: Duration = Duration::from_secs(30);
const STEPS: usize = 300;
/// How late past the wait limit an attempt may still not be told it waited
/// out: the loop starts the wait when it reads the failure, after a scan at most
const WAIT_SLACK: Duration = Duration::from_secs(1);
/// Longest the drain may take: an attempt that hangs, then the longest backoff
const DRAIN_LIMIT: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Key(usize);

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "key#{}", self.0)
    }
}

/// What the scan read for a key: its next unsettled event
struct Item {
    position: u64,
}

/// One key's events and what the simulation remembers of its attempts
#[derive(Debug, Default)]
struct Stream {
    appended: u64,
    settled: u64,
    /// Events that settled as failed rather than delivered
    failed: u64,
    /// Events that settled outside the loop
    elsewhere: BTreeSet<u64>,
    running: bool,
    /// Spent failures of the next event in this daemon life
    spent: u32,
    /// When the receiver first could not take the next event, in this life
    waiting_since: Option<Instant>,
    /// Until when the receiver cannot take events
    away_until: Option<Instant>,
    /// Failures in a row and when the last one ended, in this life
    failures: u32,
    failed_at: Option<Instant>,
}

impl Stream {
    /// Forget what one event's attempts did, when it settles or a life ends
    fn forget(&mut self) {
        self.spent = 0;
        self.waiting_since = None;
        self.failures = 0;
        self.failed_at = None;
    }
}

struct World {
    rng: Rng,
    streams: Vec<Stream>,
    running: usize,
    faults: bool,
    changes: Arc<Notify>,
    violations: Vec<String>,
    trace: Vec<String>,
}

impl World {
    fn violate(&mut self, message: String) {
        self.trace.push(format!("VIOLATION {message}"));
        self.violations.push(message);
    }
}

type Shared = Arc<Mutex<World>>;

fn lock(world: &Shared) -> MutexGuard<'_, World> {
    // a panicking attempt never holds the lock, so it is never poisoned
    world
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Marks a key's attempt running until it ends or the daemon dies under it
struct Running {
    world: Shared,
    key: usize,
}

impl Drop for Running {
    fn drop(&mut self) {
        let mut world = lock(&self.world);
        world.streams[self.key].running = false;
        world.running -= 1;
    }
}

#[derive(Clone)]
struct Fake(Shared);

impl Outbox for Fake {
    type Key = Key;
    type Item = Item;

    const NAME: &'static str = "simulated event";

    async fn pending(&self) -> Result<Vec<(Key, Item)>, AppError> {
        let (latency, fails) = {
            let mut world = lock(&self.0);
            if world.running >= SLOTS {
                let running = world.running;
                world.violate(format!("scanned with all {running} slots busy"));
            }
            let fails = world.faults && world.rng.chance(5);
            (world.rng.below(50), fails)
        };
        tokio::time::sleep(Duration::from_millis(latency)).await;
        if fails {
            return Err(AppError::DaemonBusy);
        }
        let world = lock(&self.0);
        Ok(world
            .streams
            .iter()
            .enumerate()
            .filter(|(_, stream)| stream.settled < stream.appended)
            .map(|(key, stream)| {
                (
                    Key(key),
                    Item {
                        position: stream.settled + 1,
                    },
                )
            })
            .collect())
    }

    fn position(item: &Item) -> u64 {
        item.position
    }

    fn send(
        &self,
        Key(key): Key,
        item: Item,
        budget: Budget,
    ) -> impl Future<Output = Attempt> + Send + 'static {
        let world = Arc::clone(&self.0);
        async move { attempt(world, key, item, budget).await }
    }
}

/// One attempt: check how it started, take a seeded time, then settle, fail,
/// wait, or panic
async fn attempt(shared: Shared, key: usize, item: Item, budget: Budget) -> Attempt {
    let latency = {
        let mut world = lock(&shared);
        let stream = &world.streams[key];
        if item.position <= stream.settled && stream.elsewhere.contains(&item.position) {
            // the store says it settled, so the attempt sends nothing
            let position = item.position;
            world.trace.push(format!(
                "key#{key} event {position}: found settled elsewhere"
            ));
            return Ok(());
        }
        check_start(&mut world, key, &item, budget);
        world.streams[key].running = true;
        world.running += 1;
        let roll = world.rng.below(100);
        match roll {
            0..2 if world.faults => Duration::from_secs(10 * 60),
            2..10 if world.faults => Duration::from_secs(world.rng.range(5..40)),
            _ => Duration::from_millis(world.rng.below(2000)),
        }
    };
    let running = Running {
        world: Arc::clone(&shared),
        key,
    };
    tokio::time::sleep(latency).await;
    let mut world = lock(&shared);
    let roll = if world.faults {
        world.rng.below(100)
    } else {
        99
    };
    let now = Instant::now();
    let position = item.position;
    if (18..33).contains(&roll) {
        let away = Duration::from_secs(world.rng.range(5..90));
        world.streams[key].away_until = Some(now + away);
    }
    let away = world.faults
        && world.streams[key]
            .away_until
            .is_some_and(|until| now < until);
    let outcome = match roll {
        0..3 => {
            world
                .trace
                .push(format!("key#{key} event {position}: attempt panicked"));
            failed(&mut world.streams[key], now);
            drop(world);
            drop(running);
            panic!("simulated attempt panic");
        }
        _ if away && !budget.waited_out => {
            let stream = &mut world.streams[key];
            stream.waiting_since.get_or_insert(now);
            failed(stream, now);
            Err(Unsettled::Later("simulated receiver away".into()))
        }
        3..18 if !away && !budget.last => {
            let stream = &mut world.streams[key];
            stream.spent += 1;
            failed(stream, now);
            Err(Unsettled::Spent("simulated failure".into()))
        }
        _ if away || (3..18).contains(&roll) => {
            // the sender settles an event whose budget or wait ran out as failed
            let stream = &mut world.streams[key];
            stream.settled += 1;
            stream.failed += 1;
            stream.forget();
            Ok(())
        }
        _ => {
            let stream = &mut world.streams[key];
            stream.settled += 1;
            stream.forget();
            Ok(())
        }
    };
    world.trace.push(format!(
        "key#{key} event {position}: {}",
        match &outcome {
            Ok(()) => "settled".to_owned(),
            Err(unsettled) => format!("{unsettled:?}"),
        }
    ));
    if outcome.is_ok() {
        // settling is a store change, which wakes the loop
        world.changes.notify_one();
    }
    drop(world);
    drop(running);
    outcome
}

fn failed(stream: &mut Stream, now: Instant) {
    stream.failures += 1;
    stream.failed_at = Some(now);
}

/// The checks every attempt makes as it starts
fn check_start(world: &mut World, key: usize, item: &Item, budget: Budget) {
    let now = Instant::now();
    let stream = &world.streams[key];
    let mut violations = Vec::new();
    if stream.running {
        violations.push(format!("key#{key} started a second attempt"));
    }
    if world.running >= SLOTS {
        violations.push(format!(
            "key#{key} started with {} attempts already running",
            world.running
        ));
    }
    if item.position != stream.settled + 1 {
        violations.push(format!(
            "key#{key} sent event {} with {} settled",
            item.position, stream.settled
        ));
    }
    if let Some(at) = stream.failed_at
        && now < at + backoff(stream.failures)
    {
        violations.push(format!(
            "key#{key} tried {:?} after failure {}, before its backoff of {:?}",
            now - at,
            stream.failures,
            backoff(stream.failures)
        ));
    }
    let last = stream.spent + 1 >= ATTEMPTS;
    if budget.last != last {
        violations.push(format!(
            "key#{key} event {} had {} spent failures but last was {}",
            item.position, stream.spent, budget.last
        ));
    }
    let waited = stream.waiting_since.map(|since| now - since);
    if budget.waited_out && waited.is_none_or(|waited| waited < WAIT) {
        violations.push(format!(
            "key#{key} event {} waited out after only {waited:?}",
            item.position
        ));
    }
    if !budget.waited_out && waited.is_some_and(|waited| waited >= WAIT + WAIT_SLACK) {
        violations.push(format!(
            "key#{key} event {} waited {waited:?} without waiting out",
            item.position
        ));
    }
    for violation in violations {
        world.violate(violation);
    }
}

/// One daemon life: the loop on its own task
fn start(shared: &Shared, clock: Clock) -> tokio::task::JoinHandle<()> {
    let notify = Arc::clone(&lock(shared).changes);
    // the first wait returns at once, as a fresh subscription does
    notify.notify_one();
    let limits = Limits {
        slots: SLOTS,
        attempts: ATTEMPTS,
        wait: chrono::TimeDelta::from_std(WAIT).unwrap_or(chrono::TimeDelta::MAX),
    };
    tokio::spawn(run(
        Fake(Arc::clone(shared)),
        StoreChanges::from_notify(notify),
        clock,
        limits,
    ))
}

/// Kill a life and wait until none of its attempts runs
async fn stop(shared: &Shared, life: tokio::task::JoinHandle<()>) -> Result<(), String> {
    life.abort();
    let _ = life.await;
    for _ in 0..100 {
        if lock(shared).running == 0 {
            let mut world = lock(shared);
            for stream in &mut world.streams {
                stream.forget();
            }
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    Err("attempts outlived their daemon".into())
}

async fn simulate(seed: u64) -> Result<(), String> {
    let origin = chrono::Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, 0).unwrap();
    let clock = Clock::following_tokio(origin);
    let shared: Shared = Arc::new(Mutex::new(World {
        rng: Rng::new(seed),
        streams: (0..KEYS).map(|_| Stream::default()).collect(),
        running: 0,
        faults: true,
        changes: Arc::new(Notify::new()),
        violations: Vec::new(),
        trace: Vec::new(),
    }));
    let mut life = start(&shared, clock);
    for step in 0..STEPS {
        let (pause, roll) = {
            let mut world = lock(&shared);
            (world.rng.below(3000), world.rng.below(100))
        };
        tokio::time::sleep(Duration::from_millis(pause)).await;
        match roll {
            0..2 => {
                lock(&shared).trace.push(format!("step {step}: restart"));
                stop(&shared, life).await?;
                life = start(&shared, clock);
            }
            2..8 => {
                let mut world = lock(&shared);
                let key = usize::try_from(world.rng.below(KEYS as u64)).unwrap_or(0);
                let stream = &mut world.streams[key];
                // an attempt in flight settles it itself
                if stream.settled < stream.appended && !stream.running {
                    stream.settled += 1;
                    let position = stream.settled;
                    stream.elsewhere.insert(position);
                    stream.forget();
                    world.trace.push(format!(
                        "step {step}: key#{key} event {position} settled elsewhere"
                    ));
                    world.changes.notify_one();
                }
            }
            8..50 => {
                let mut world = lock(&shared);
                let key = usize::try_from(world.rng.below(KEYS as u64)).unwrap_or(0);
                let count = world.rng.range(1..4);
                world.streams[key].appended += count;
                world.trace.push(format!("step {step}: key#{key} +{count}"));
                world.changes.notify_one();
            }
            _ => {}
        }
        if !lock(&shared).violations.is_empty() {
            break;
        }
    }
    lock(&shared).faults = false;
    let deadline = Instant::now() + DRAIN_LIMIT;
    loop {
        let drained = {
            let world = lock(&shared);
            !world.violations.is_empty()
                || world
                    .streams
                    .iter()
                    .all(|stream| stream.settled == stream.appended)
        };
        if drained || Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    stop(&shared, life).await?;
    let mut world = lock(&shared);
    for (key, stream) in world.streams.iter().enumerate() {
        if stream.settled != stream.appended {
            let message = format!(
                "key#{key} settled {} of {} events by the end of the drain",
                stream.settled, stream.appended
            );
            world.violations.push(message);
            break;
        }
    }
    if world.violations.is_empty() {
        return Ok(());
    }
    let tail = world.trace.len().saturating_sub(40);
    Err(format!(
        "{}\nlast trace:\n{}",
        world.violations.join("\n"),
        world.trace[tail..].join("\n")
    ))
}

#[test]
fn scan_loop_simulation() {
    run_seeds(TEST, &seeds(0..48), simulate);
}

#[tokio::test(start_paused = true)]
async fn a_slow_peer_cannot_keep_later_tasks_behind_its_retries() {
    #[derive(Clone)]
    struct Slow;

    impl Outbox for Slow {
        type Key = u8;
        type Item = ();
        const NAME: &'static str = "slow peer";

        async fn pending(&self) -> Result<Vec<(u8, ())>, AppError> {
            Ok(vec![(1, ()), (2, ()), (3, ())])
        }

        fn position((): &()) -> u64 {
            0
        }

        fn send(&self, _: u8, (): (), _: Budget) -> impl Future<Output = Attempt> + Send + 'static {
            let delay = tokio::time::sleep(Duration::from_secs(5));
            async move {
                delay.await;
                Err(Unsettled::Later("peer offline".into()))
            }
        }
    }

    let mut scan = super::Scan {
        outbox: Slow,
        clock: Clock::System,
        limits: Limits::unbudgeted(1),
        workers: Default::default(),
        memory: Default::default(),
    };
    for expected in [1, 2, 3, 1, 2, 3] {
        scan.schedule().await;
        let Some((key, result)) = scan.workers.join_next().await else {
            panic!("no attempt for {expected}");
        };
        assert_eq!(key, expected);
        scan.record(key, result);
    }
}
