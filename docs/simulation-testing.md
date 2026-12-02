# Simulation testing

The queue actor decides what runs on each resource from durable state, while workers claim, exit, and crash around it and the daemon itself can die at any point. Bugs here show up as rare interleavings: two children on one GPU, a run stuck in `Launching`, a job that ends twice. Hand-written tests cover the cases someone thought of. The simulations run the real queue, store, and memory actors against seeded random faults on a paused tokio runtime, so a seed covers hours of simulated time without waiting for it and replays the same way every time.

## Run the simulations

```sh
cargo test --lib queue_simulation
```

This runs the fixed seed set, seeds 0 to 23. It is part of `cargo test`, so `just ci` runs it on every CI build.

For a longer sweep, run the ignored test:

```sh
HOMEBASED_SIM_SEEDS=2000 cargo test --lib queue_simulation_sweep -- --ignored
```

`HOMEBASED_SIM_SEEDS` sets how many seeds to run. `HOMEBASED_SIM_START` sets the first one (default 0), so sweeps can split a range:

```sh
HOMEBASED_SIM_START=2000 HOMEBASED_SIM_SEEDS=2000 cargo test --lib queue_simulation_sweep -- --ignored
```

Without `HOMEBASED_SIM_SEEDS`, the sweep runs seeds 0 to 499.

Each seed's database lives under `/dev/shm` when the host has it, since fsync on each commit is most of a seed's run time. Other hosts use the normal temporary directory.

`a_cancel_while_down_and_a_lost_worker_recover` runs a fixed script on the same harness: a cancel committed while the daemon is down, a worker killed with its child left behind, and a job after both. It replaced the recovery half of the wall-clock test `recovery_user_cancel_before_marker_and_lost_worker_children`; the real-process half, which checks that a lost worker's children are swept, stays as `lost_worker_children_are_swept_before_the_next_job`.

## Replay a failure

A failed seed stops the test and prints the seed, the violations, the last 60 trace lines, and the command that replays it:

```text
simulation daemon::actors::queue::tests::sim::queue_simulation failed at seed 1234: ...
replay: HOMEBASED_SIM_SEED=1234 cargo test --lib daemon::actors::queue::tests::sim::queue_simulation -- --exact --nocapture
```

`HOMEBASED_SIM_SEED` runs that one seed and nothing else. A failure in the sweep prints the same command, which replays the seed through `queue_simulation`. Add `HOMEBASED_SIM_TRACE=1` to print every step of the run:

```sh
HOMEBASED_SIM_TRACE=1 HOMEBASED_SIM_SEED=1234 cargo test --lib daemon::actors::queue::tests::sim::queue_simulation -- --exact --nocapture
```

The trace names jobs by submission order (`job#3`) rather than by id, so two runs of a seed give the same text. `a_seed_replays_the_same_run` checks this.

## What the queue simulation drives

Each seed sets up two GPU resources, `gpu0` and `gpu1`, then takes 160 random steps. A step may:

- submit a job with a random priority, preempt mode (`wait`, `restart`, or `yield`), hold flag, step count, and sometimes a pin to `gpu0`
- cancel a queued or active job, or manually preempt an active one
- release resources held for attention, as `resource release` does
- restart the daemon by killing its actors and its event deliveries mid-flight, sometimes cancelling a job while it is down, then starting them again

On every step, each fake worker may move one stage: claim its task, start its child, exit with 0 or 1, yield when asked, stop on SIGTERM, or die before its claim, before its child, while running, or after writing `exit.json` but before committing it. A child that exits sometimes leaves a detached helper running, which only the run's cleanup sweep or an attention release removes. Cleanups fail at random, more often when a dead worker left processes behind, which puts the resource into attention.

Time moves between steps, sometimes past the 10 s launch confirmation bound. Restarts leave the daemon down for up to 15 s, 16 minutes, or 31 minutes. The long downtimes move the clock past the 15 and 30 minute notice thresholds and the 30 minute hold.

After the chaos steps, the simulation drains: workers finish without faults, attention is released, and the network stops failing, until every resource is idle, every job has ended, and every event has reached the origin and settled.

## Invariants

After every step:

- No job or resource has two children running at once. A dead worker's children count until cleanup or a release removes them.
- No run stays `Launching` with its task unclaimed past the confirmation bound, plus 2 s of slack, while the daemon is up, and none is `Launching` once its worker has confirmed the child started. A worker that claimed its task may take longer to start the child, as in production.
- The stored queue invariants hold: queue positions are dense within each priority level, a job is active exactly when it owns a launching, executing, or stopping run, and each run's task belongs to that run's job, number, and step.

After the drain:

- The queue settles: every resource is idle, every job is terminal, and no worker is alive.
- Every job's event sequence numbers are dense from 1.
- Every job has exactly one final event, and it matches the job's stored state.
- At least one child started, so a launch path that fails every job before it spawns a worker cannot pass unnoticed.

### Job event outbox

Every simulated job comes from a second machine, the origin, with its own database. Each step, the authority starts one delivery per job with an unacknowledged event, through `deliver_authority_with`, the same loop the daemon's event sender runs. The simulated network between the two machines delays each request and answer, and loses or duplicates some of them. It also replays old requests late. The origin settles its inbox the way its thread delivery does. Sometimes it dies after waking the thread but before settling, then reopens its database and delivers that event again: waking a thread is at least once, and only settlement is exactly once. A daemon restart abandons every delivery in flight.

After every step:

- The authority's outbox only grows: an event it held at one check is still there, unchanged, at every later one.
- The origin's inbox holds exactly the authority's events, dense from 1, with the same content.
- The authority never acknowledges an event the origin has not accepted.
- The origin settles each event once and never offers a settled event again.
- A duplicated or replayed request gets the same answer and changes nothing.

After the drain, every event of every job is accepted, acknowledged, and settled.

## How the seams work

Three seams let a test control what the daemon normally gets from the host.

`Clock` (`src/clock.rs`) is the wall-clock source for the queue actor, the store, and the event senders. `Clock::System` reads the host clock. `Clock::Tokio`, built with `Clock::following_tokio(origin)`, returns `origin` plus however far tokio's clock has moved. The store takes a clock through `Store::with_clock` and reads it with `Store::now`; the store actor takes it in `StoreArgs`, and the queue actor in `QueueArgs`.

`RunProcesses` (`src/daemon/actors/queue/processes.rs`) is how the queue actor launches, observes, signals, asks to yield, and cleans up the worker of a run. The queue actor is generic over it. `Supervised` hands each call to the supervisor and the cleanup sweep. The simulation's `SimProcesses` keeps fake workers in memory instead.

`run_seeds` (`src/test_support/sim.rs`) runs each seed on a fresh current-thread tokio runtime with paused time. Only one task runs at a time, so timers and messages interleave in a fixed order. When every task is idle, tokio jumps the clock to the next timer, so a 30 minute downtime costs nothing. The event senders time their retry backoff with `tokio::time::Instant`, so paused time drives their retries too. All randomness comes from one SplitMix64 `Rng` seeded per run.

Production always uses `Clock::System` and `Supervised`. Only simulation tests pass anything else.

## Limits

The simulations do not cover:

- Real process trees. No processes are spawned, signalled, or swept; fake workers record what a real one would do.
- The supervisor and the task actor. Fakes stand in for them and make the same store transitions: launching a worker for a still-queued run, ending a run whose preparation failed as a spawn failure, and settling a dead worker's task as exited or lost.
- Thread delivery at the origin. The origin settles its inbox directly; waking the thread, wait streams, sleep holds, and notice suppression are not simulated.
- The event sender's scan loop. The simulation starts deliveries itself, since the loop's `select!` picks a ready branch at random.
- Fleet transport. The simulated network stands in for `send_to_origin`, and the local origin path is not exercised.
- Events lost before a check. The outbox checks compare what the store holds now with what earlier checks saw; an event written and lost within one step, with no independent count of what the queue should have emitted, goes unnoticed.
- Other clock reads. Much of the codebase still calls `Utc::now()` directly, so paused time does not reach it.
