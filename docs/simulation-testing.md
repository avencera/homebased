# Simulation testing

The queue actor decides what runs on each resource from durable state, while workers claim, exit, and crash around it and the daemon itself can die at any point. Bugs here show up as rare interleavings: two children on one GPU, a run stuck in `Launching`, a job that ends twice. Hand-written tests cover the cases someone thought of. The simulations run the real queue, store, and memory actors against seeded random faults on a paused tokio runtime, so a seed covers hours of simulated time without waiting for it and replays the same way every time.

The [TLA+ checks](formal/README.md) explore every reachable state within small bounds. The source map pairs each rule with the Rust code and the tests that exercise it.

## Run the simulations

```sh
cargo test --lib sim
```

This runs every simulation on its fixed seed set. They are part of the Rust test suite, so both local `just ci` and the `rust` job in `.github/workflows/ci.yml` run them on every build:

| Simulation | Test | Seeds |
| --- | --- | --- |
| Queue and job event outbox | `daemon::actors::queue::tests::sim::queue_simulation` | 0 to 23 |
| Origin thread delivery | `daemon::actors::callback::sim::origin_thread_delivery_simulation` | 0 to 31 |
| Event sender scan loop | `daemon::event_sender::scan::sim::scan_loop_simulation` | 0 to 47 |
| Fleet transport to the origin | `daemon::event_sender::peers::sim::fleet_transport_simulation` | 0 to 31 |
| Pool coordinator and cloudlease | `daemon::pools::sim::pool_coordinator_simulation` | 0 to 47 |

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

`HOMEBASED_SIM_SEEDS` and `HOMEBASED_SIM_START` work the same way for every simulation; only the queue has an ignored sweep test.

`a_cancel_while_down_and_a_lost_worker_recover` runs a fixed script on the same harness: a cancel committed while the daemon is down, a worker killed with its child left behind, and a job after both. It replaced the recovery half of the wall-clock test `recovery_user_cancel_before_marker_and_lost_worker_children`; the real-process half, which checks that a lost worker's children are swept, stays as `lost_worker_children_are_swept_before_the_next_job`.

The pool simulation's harness also runs four fixed scenarios that replaced wall-clock subprocess tests of the same names in `tests/fleet/pools.rs`: `a_pool_stops_asking_after_machines_the_provider_cannot_create`, `creates_whose_answers_were_lost_still_count_as_failed_in_a_row`, `a_pool_whose_run_cloudlease_lost_ends_and_fails_its_waiting_jobs`, and `a_machine_that_never_joins_frees_its_slot_when_its_boot_grace_ends`. They ran a coordinator daemon against the fake cloudlease over HTTP and waited up to 90 s of real time each; on the paused clock they take milliseconds. Two more scenarios hold the pool's ending to the cases cloudlease cannot cover for it: `a_released_pool_keeps_its_run_until_cloudlease_takes_the_release` and `a_pool_ends_at_its_deadline_while_cloudlease_is_unreachable`. The pool tests that boot real machine daemons, run jobs, and renew leases stay as end-to-end tests, and `a_pool_boots_machines_for_jobs_hands_over_secrets_and_releases_idle_machines` now also checks that the run create carries `--spend-cap` over the wire.

## Replay a failure

A failed seed stops the test and prints the seed, the violations, the trace's tail, and the command that replays it:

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

### Origin thread delivery

Two tasks can report to the same thread. The callback actor takes a turn for that thread before it reserves an attempt. It releases the turn when the send returns. A worker waiting for its turn can stop without spending an attempt. `two_tasks_cannot_knock_on_one_thread_at_once` puts two pending reports on one thread and checks that each arrives once without overlap.

The real callback actor drains the real origin inbox of four tasks. Its store is the real store actor behind a slow front that holds each message for a seeded time, sometimes past the 5 s call timeout, so a write its caller gave up on still commits later. A simulated thread stands where the agent's session would: it takes the event, refuses it, takes it without the send knowing, is away, cannot be woken, or the daemon is too busy to try. The driver accepts events into the inbox, restarts the whole daemon, and restarts the callback actor alone, the two ways the daemon's callback actor ends: a graceful stop, whose state goes to a supervisor that keeps it as a busy daemon supervisor would, or a panic in its handler, which skips the stop hook. A graceful stop asks each inbox worker to stop before its next attempt and waits while a send under way saves its result; a panic aborts the workers wherever they are, as a crash would. Either way no knock may answer after its actor ended.

Each knock on the thread checks that no other knock on the same thread is in flight, every earlier event of the task settled, the event itself has not settled, it has not spent its three attempts, and the store counts at least every spent attempt plus this one, so no attempt is refunded twice. After the drain every event settled, each delivered one reached its thread, each that failed three times settled as failed, and each failed one reached the fallback log.

`daemon_stop_saves_a_send_under_way` covers the stop the simulated thread cannot: a real send runs on a blocking thread that outlives an aborted worker. It stops the daemon supervisor while such a send is under way and checks that the event settled as delivered, so the next daemon does not send it again.

### Event sender scan loop

The scan loop (`src/daemon/event_sender/scan.rs`) is shared by every outbound sender: task events, job events, watch events, and service events. It reads the pending keys, starts at most one attempt per key within its slots, backs a failed key off, gives an event a budget of attempts and a wait limit for an absent receiver, and starts both over when the key moves to its next event. The simulation runs it over a fake outbox of twelve keys whose attempts panic, are spent, find the receiver away for a while, or settle, while the driver appends events, settles some elsewhere, and restarts the loop.

Each attempt checks that no other attempt of its key runs, the slots are not exceeded, it carries the key's next event, its backoff passed, its budget flags are exact, and a scan never reads the outbox while every slot is busy. After the drain every event settled.

### Fleet transport to the origin

The executor's real store actor and the real task event sender run in the real scan loop. A simulated network stands in for Fleet. It answers with an origin that checks routes, API version, and protocol the way the cluster route does and stores events in its own database. On the way it loses requests and answers, delivers requests twice, answers from a proxy that is not the origin or from another machine that took its address, and replays old requests late. The origin restarts with a new boot and is unreachable meanwhile, Fleet's directory may still name its old boot, and the executor sometimes sees its own identity claimed twice. One task in some seeds has no route on the origin.

After every step the executor's outbox only grows, the origin's inbox holds exactly the executor's events dense from 1, the executor acknowledges only events the origin accepted, and only the routeless task is ever orphaned. After the drain every routed task's events are accepted and acknowledged.

### Pool coordinator

The real reconcile loop runs over the real store actor and the coordinator's Fleet link against an in-memory cloudlease. Each seed draws its own fault rates, so some seeds lose most calls and others fail most creates or submit few jobs. The cloudlease loses calls and their answers, refuses creates for capacity, fails creates at once or after a slow provisioning, lets the heartbeat of a machine that never joins lapse, and ends the run at its deadline. Machines that boot join through the real join route with the token in their boot data. The driver submits CI jobs of the pool's class through pool admission, places ready ones on joined machines, lets idle machines release themselves, loses the run or ends it by spend cap, releases the pool, and restarts the coordinator wherever its pass was.

Each create of a new machine checks that the run has fewer live leases than `--max`, fewer than three failed creates were reported in a row since the last success, the pool waited its create backoff since the last failure it was told of, and the deadline has not passed. A create sent again for the same slot must carry the same body, and a machine that boots from it is never refused for its token. After every step a released pool has no open run and no pool is open past its deadline. After the drain the pool is released, every lease and the run have ended, and no admitted job still waits.

## How the seams work

These seams let a test control what the daemon normally gets from the host.

`Clock` (`src/clock.rs`) is the wall-clock source for the queue actor, the store, and the event senders. `Clock::System` reads the host clock. `Clock::Tokio`, built with `Clock::following_tokio(origin)`, returns `origin` plus however far tokio's clock has moved. The store takes a clock through `Store::with_clock` and reads it with `Store::now`; the store actor takes it in `StoreArgs`, and the queue actor in `QueueArgs`.

`RunProcesses` (`src/daemon/actors/queue/processes.rs`) is how the queue actor launches, observes, signals, asks to yield, and cleans up the worker of a run. The queue actor is generic over it. `Supervised` hands each call to the supervisor and the cleanup sweep. The simulation's `SimProcesses` keeps fake workers in memory instead.

`ThreadDoor` (`src/daemon/actors/callback.rs`) is how the callback actor offers an event to its origin thread. `ThreadDoor::Agents` drives the real agent sessions; the simulation's `Simulated` door answers from a seeded thread.

`Outbox` (`src/daemon/event_sender/scan.rs`) is one kind of saved work the scan loop sends: how to read what is pending and how to try one key. Each sender implements it, and the scan simulation implements it with a fake.

`Peers` (`src/daemon/event_sender/peers.rs`) is how the task event sender reaches a remote origin: check its own identity, find and verify the origin, post to it, and ask which boot answers there now. `FleetPeers` goes through the Fleet runtime over HTTP; the transport simulation's network implements it in memory.

`Cloudlease` (`src/daemon/pools.rs`) is what the pool coordinator asks cloudlease. `CloudleaseClient` sends each call over HTTP; the pool simulation answers from an in-memory cloudlease.

`run_seeds` (`src/test_support/sim.rs`) runs each seed on a fresh current-thread tokio runtime with paused time. Only one task runs at a time, so timers and messages interleave in a fixed order. When every task is idle, tokio jumps the clock to the next timer, so a 30 minute downtime costs nothing. The event senders time their retry backoff with `tokio::time::Instant`, so paused time drives their retries too. The scan loop's `select!` is biased, so a ready attempt result is always taken before the next scan and a seed takes the same branches every time. All randomness comes from one SplitMix64 `Rng` seeded per run.

Production always uses `Clock::System`, `Supervised`, `ThreadDoor::Agents`, `FleetPeers`, and `CloudleaseClient`. Only simulation tests pass anything else.

## Limits

The simulations do not cover:

- Real process trees. No processes are spawned, signalled, or swept; fake workers record what a real one would do.
- The supervisor and the task actor. Fakes stand in for them and make the same store transitions: launching a worker for a still-queued run, ending a run whose preparation failed as a spawn failure, and settling a dead worker's task as exited or lost.
- A killed callback actor. Ractor kills a supervisor's children once it stops, so the daemon supervisor first stops the callback actor gracefully and kills it only when a send outlasts the 10 s stop limit. A killed actor skips the stop hook and aborts its workers when its state drops, as a panic does, so the simulation restarts it only by a stop or a panic.
- Agent sessions. The origin thread simulation replaces the send to an agent with a seeded answer; waking a Claude or Codex session, wait streams, sleep holds, and notice suppression are not simulated.
- The queue simulation's job events still start their deliveries themselves rather than through the scan loop; the scan loop has its own simulation over a fake outbox.
- Real networks. The transport simulation replaces HTTP and Fleet discovery with `Peers`; the bytes of the cluster route's answers are real, but sockets, TLS, and the Fleet link are not. The local origin path is not exercised.
- Cloudlease itself and real machines. The pool simulation's machines only join; they run no jobs, renew no leases, and run no setup scripts, so those stay covered by the end-to-end tests in `tests/fleet/pools.rs`. Pool sizing reads no free slots from joined machines, since the simulated coordinator has no Fleet.
- Exact replay of the pool simulation's trace. Slots and join tokens are random, so machine names differ between runs of a seed; `a_seed_replays_the_same_steps` checks that a seed takes the same steps once machines are named by the order they appear. The origin, scan loop, and transport simulations have no replay check of their own.
- Events lost before a check. The outbox checks compare what the store holds now with what earlier checks saw; an event written and lost within one step, with no independent count of what the queue should have emitted, goes unnoticed.
- Other clock reads. Much of the codebase still calls `Utc::now()` directly, so paused time does not reach it.
