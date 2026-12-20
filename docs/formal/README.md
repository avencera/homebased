# Queue and delivery checks

Model checking found one failure in the modeled rules. Two tasks could start a callback to the same thread at the same time. The Rust simulator reproduced it. The callback actor now takes a lock for that thread before it reserves an attempt. The five bounded checks below pass with that change.

WarpSpec and TLC explore all reachable states of each **model**. The [simulations](../simulation-testing.md) run the Rust actors and store. A passing model alone gives no guarantee that a Rust change preserves the rule.

## Reproduce the checks

Run from `docs/formal` with `warpspec` on CPU (`CUDA_VISIBLE_DEVICES=""`). The commands use two CPU workers and need no daemon, cluster or GPU.

```sh
cd docs/formal
CUDA_VISIBLE_DEVICES="" warpspec check --cpu --threads 2 HomebasedQueue.tla HomebasedQueue.cfg
CUDA_VISIBLE_DEVICES="" warpspec check --cpu --threads 2 HomebasedQueue.tla Recovery.cfg
CUDA_VISIBLE_DEVICES="" warpspec check --cpu --threads 2 HomebasedDelivery.tla HomebasedDelivery.cfg
CUDA_VISIBLE_DEVICES="" warpspec check --cpu --threads 2 HomebasedDelivery.tla SharedThread.cfg
CUDA_VISIBLE_DEVICES="" warpspec check --cpu --threads 2 HomebasedDelivery.tla JobOutbox.cfg
```

WarpSpec `0.5.0` (`origin/master` `aae97c118`, `--cpu --threads 2`, `interp` backend, 9.2 s total) and TLC `2026.11.28.004411` (`40a7882`, `-workers 2`) both completed exhaustive breadth-first search with zero states left on the queue and matched on every generated count, distinct count, depth and verdict. Depth counts initial states as 1; the longest shortest path from an initial state has one fewer transition.

| Module | Configuration | Generated | Distinct | Depth | Result |
| --- | --- | ---: | ---: | ---: | --- |
| [HomebasedQueue](HomebasedQueue.tla) | [HomebasedQueue.cfg](HomebasedQueue.cfg) | 79,488 | 48,384 | 2 | Pass |
| HomebasedQueue | [Recovery.cfg](Recovery.cfg) | 85,256 | 16,648 | 19 | Pass |
| [HomebasedDelivery](HomebasedDelivery.tla) | [HomebasedDelivery.cfg](HomebasedDelivery.cfg) | 182,107 | 22,683 | 33 | Pass |
| HomebasedDelivery | [SharedThread.cfg](SharedThread.cfg) | 131,451 | 28,145 | 32 | Pass |
| HomebasedDelivery | [JobOutbox.cfg](JobOutbox.cfg) | 44,794 | 4,773 | 26 | Pass |

## Queue placement and recovery

`HomebasedQueue.cfg` enumerates 24,192 distinct input snapshots and one complete decision per snapshot. Each has two local GPUs in name order, a foreign GPU, three jobs and three ready tasks. The queue already has an authority machine. `Any` can use either GPU **on that machine**. Resource 0 belongs to the peer and must never win. A job can pin the first local GPU. Job numbers stand for stored positions within a level. Levels 1 through 3 mean low through high.

The memory bar is four units. Zero peak means undeclared. The three job peaks are 1, 3 and 0–2. The task peaks in descending priority are 0–1, 0–2 and 0. Up to two units can go to other work between the snapshot and the grant checks. A failed grant keeps its room from later grants. A job waiting for memory keeps both its GPU and its peak. A job waiting for a busy GPU with `hold_room` keeps only the shortfall from tasks. It can still lose room to a launch on another GPU. The preemption decision uses the original snapshot.

`Recovery.cfg` runs repeated passes on two local GPUs. A low-priority job can run before a higher pinned job arrives. The low job can yield or restart. A hold takes effect at 30 minutes. A cancel can commit while the daemon is down. The worker can still claim, start, exit or die. The next daemon reads the stored cause and sends any missing signal. A worker loss can leave a child behind. Even a successful exit can leave a detached helper. Failed cleanup puts the resource in `Attention`. The operator must clear leftovers before release.

| Action or check | Rust implementation and rule |
| --- | --- |
| `Init`, `Step` submission, `Before`, `First` | [src/store/queue/jobs.rs:60](../../src/store/queue/jobs.rs#L60) enters the job. [src/store/queue/jobs.rs:224](../../src/store/queue/jobs.rs#L224) and [src/store/queue.rs:46](../../src/store/queue.rs#L46) read the machine queue by priority and position. |
| `Machine`, `Local`, `Allows`, `Queued`, `Free` | [src/store/queue.rs:286](../../src/store/queue.rs#L286) selects the GPU pool. [src/queue.rs:612](../../src/queue.rs#L612) tests the target. [src/queue/schedule.rs:472](../../src/queue/schedule.rs#L472) excludes a job with unfinished cleanup. [src/store/queue/runs.rs:91](../../src/store/queue/runs.rs#L91) checks the machine, resource, job and pin again. |
| `Walk`, `Plan`, `ServingOrder`, `ValidPlan` | [src/queue/schedule.rs:224](../../src/queue/schedule.rs#L224) removes the lowest eligible free resource before testing memory. The check reconstructs the remaining resources and earlier peaks for each job. |
| `Claims`, `Room`, `Grant`, `Granted`, `Capacity` | [src/store/memory.rs:53](../../src/store/memory.rs#L53) reads claims. [src/daemon/actors/memory.rs:453](../../src/daemon/actors/memory.rs#L453) measures room. [src/memory.rs:489](../../src/memory.rs#L489) and [src/memory.rs:497](../../src/memory.rs#L497) subtract claims and peaks. [src/daemon/actors/queue.rs:325](../../src/daemon/actors/queue.rs#L325) and [src/daemon/actors/memory.rs:556](../../src/daemon/actors/memory.rs#L556) recheck each launch. The prefix sum checks grants against the bar. |
| `NextFor`, `Credit`, `Held`, `Reserved` | [src/queue/schedule.rs:299](../../src/queue/schedule.rs#L299) credits the least peak freed on a resource where this job is next. [src/memory.rs:437](../../src/memory.rs#L437) and [src/daemon/actors/memory.rs:237](../../src/daemon/actors/memory.rs#L237) count that credit while the job ahead still claims or reserves its peak. |
| `Ahead`, `Admit`, `TaskSafe` | [src/daemon/dependencies.rs:116](../../src/daemon/dependencies.rs#L116) excludes remote peaks. [src/daemon/actors/queue.rs:357](../../src/daemon/actors/queue.rs#L357) publishes waits and holds. [src/daemon/actors/memory.rs:259](../../src/daemon/actors/memory.rs#L259) and [src/daemon/actors/memory.rs:571](../../src/daemon/actors/memory.rs#L571) apply equal or higher job reservations. Only a memory wait blocks an undeclared task. |
| `Headroom`, `Victims`, `Rank`, `Stop`, `StopSafe`, `OneStop` | [src/queue/schedule.rs:440](../../src/queue/schedule.rs#L440), [src/queue/schedule.rs:465](../../src/queue/schedule.rs#L465) and [src/queue/schedule.rs:481](../../src/queue/schedule.rs#L481) allow one stop, for the first eligible challenger. All launches and only earlier waits reduce room. [src/queue.rs:381](../../src/queue.rs#L381) applies the hold. Compare victim level, restart before yield, then most recent start. The two-victim inputs have distinct start times. |
| `Schedule`, `Run`, `Exclusive`, `Ownership` | [src/daemon/actors/queue.rs:275](../../src/daemon/actors/queue.rs#L275) and [src/daemon/actors/queue.rs:792](../../src/daemon/actors/queue.rs#L792) reserve before launch. [src/store/queue/runs.rs:81](../../src/store/queue/runs.rs#L81) rejects double ownership. [src/daemon/actors/supervisor.rs:466](../../src/daemon/actors/supervisor.rs#L466) starts the worker. [src/store/queue/test_support.rs:16](../../src/store/queue/test_support.rs#L16) checks that active jobs own launching, executing or stopping runs. Cleaning and Attention still occupy a GPU. |
| `Cancel`, `Signal`, `Change` | [src/store/queue/jobs.rs:433](../../src/store/queue/jobs.rs#L433) ends queued jobs or requests a stop. [src/store/queue/runs.rs:325](../../src/store/queue/runs.rs#L325) upgrades the cause. [src/daemon/actors/queue.rs:697](../../src/daemon/actors/queue.rs#L697), [src/store/queue/runtime.rs:97](../../src/store/queue/runtime.rs#L97) and [src/store/lifecycle.rs:292](../../src/store/lifecycle.rs#L292) apply it to the run or write a yield request. |
| `Worker`, `Executing`, `Finish`, `SetJob`, `Once` | [src/store/lifecycle.rs:60](../../src/store/lifecycle.rs#L60) claims the task. [src/store/queue/runs.rs:251](../../src/store/queue/runs.rs#L251) confirms the child. [src/daemon/actors/task.rs:997](../../src/daemon/actors/task.rs#L997) handles loss. [src/store/queue/runs.rs:515](../../src/store/queue/runs.rs#L515) and [src/store/queue/runs.rs:576](../../src/store/queue/runs.rs#L576) commit once. [src/queue/classify.rs:120](../../src/queue/classify.rs#L120) and [src/store/queue/runs.rs:634](../../src/store/queue/runs.rs#L634) requeue or end the job and begin cleanup. A final-step exit of zero wins over cancellation. `finals` counts terminal events separately from job state. |
| `Restart`, `Step` time boundaries, `Due`, `Abandon`, `Confirmation` | [src/daemon/actors/queue.rs:187](../../src/daemon/actors/queue.rs#L187) drops transient work. [src/daemon/actors/queue.rs:203](../../src/daemon/actors/queue.rs#L203) starts reconciliation. [src/daemon/actors/queue.rs:653](../../src/daemon/actors/queue.rs#L653) scans stored runs. [src/daemon/actors/queue.rs:49](../../src/daemon/actors/queue.rs#L49) sets the ten-second bound. [src/store/queue/runs.rs:451](../../src/store/queue/runs.rs#L451) abandons only an unclaimed launch. [src/queue.rs:220](../../src/queue.rs#L220) sets the hold boundary. |
| `Cleanup`, `AttentionFence` | [src/daemon/actors/queue.rs:893](../../src/daemon/actors/queue.rs#L893) starts the sweep. [src/daemon/actors/queue/processes.rs:136](../../src/daemon/actors/queue/processes.rs#L136) checks processes. [src/store/queue/runs.rs:405](../../src/store/queue/runs.rs#L405) clears the run or records Attention. [src/store/queue/jobs.rs:535](../../src/store/queue/jobs.rs#L535) requires the matching release ID. The simulator models operator cleanup at [src/daemon/actors/queue/tests/sim.rs:822](../../src/daemon/actors/queue/tests/sim.rs#L822). |

### Queue limits

- The placement check groups the snapshot, grants, publication and task decision into one pass. It checks a readable gauge, fixed outstanding peaks and one change in free room. It excludes changes between individual grants, stale publications, actual process growth, peak edits, and task launches that time out. CPU task admission ends at the grant. The lifecycle model follows GPU run tasks.
- Recovery uses single-step jobs, one current run per job and a worker with one claim. Store transitions are atomic. Task IDs, cleanup attempts and Attention IDs always refer to the current run. The model excludes stale messages, manual moves and preemption, CI, dependency resolution and notices. A repeat run represents both checkpoint resume and a fresh step.
- Times are threshold crossings. With weak fairness for abandonment, an overdue unclaimed launch eventually leaves that condition or the daemon goes down. A claimed worker can take longer. This gives no wall-clock deadline, guarantee of restart or guarantee of queue drain. A successful sweep or an operator check is assumed to remove all leftovers. Rust cannot verify an operator's claim.

## Outbox, Fleet and callbacks

`HomebasedDelivery.cfg` runs two task events from production through settlement. `JobOutbox.cfg` runs three job events through the job sender. Each has one route and immutable numbered payloads. The sender offers the first unacknowledged event. Delivery can retain a copy for replay. An old request or reply can arrive after a newer one. A lost reply can cause a second offer. Sender order prevents an honest first copy of event 2 from overtaking the acceptance of event 1.

`SharedThread.cfg` starts with two tasks on the same thread. Both have one accepted event. The two streams use identical input prefixes and separate worker, attempt and settlement state. A thread turn covers reservation through the answer. A different task can send while the first saves its answer. Only settlement has an at-most-once guarantee. A crash after a send can lead to another send.

| Action or check | Rust implementation and rule |
| --- | --- |
| `Init`, `Produce`, `AppendOnly` | [src/store/events/outbox.rs:273](../../src/store/events/outbox.rs#L273) and [src/store/queue/jobs.rs:751](../../src/store/queue/jobs.rs#L751) append the next numbered payload. An acknowledgement preserves the earlier payloads within the retention window. |
| `Transport`, `Offer`, `Lose` | [src/daemon/event_sender/scan.rs:181](../../src/daemon/event_sender/scan.rs#L181) and [src/daemon/event_sender/scan.rs:216](../../src/daemon/event_sender/scan.rs#L216) retry pending keys. [src/daemon/event_sender.rs:308](../../src/daemon/event_sender.rs#L308) and [src/daemon/event_sender/jobs.rs:146](../../src/daemon/event_sender/jobs.rs#L146) select the next event. [src/daemon/event_sender/peers.rs:99](../../src/daemon/event_sender/peers.rs#L99) and [src/daemon/event_sender/peers.rs:106](../../src/daemon/event_sender/peers.rs#L106) resolve and send. Faults follow [src/daemon/event_sender/peers/sim.rs:228](../../src/daemon/event_sender/peers/sim.rs#L228) and [src/daemon/actors/queue/tests/sim/outbox.rs:316](../../src/daemon/actors/queue/tests/sim/outbox.rs#L316). |
| `Receive`, `DenseInbox` | [src/store/events/inbox.rs:291](../../src/store/events/inbox.rs#L291) and [src/store/queue/delivery.rs:696](../../src/store/queue/delivery.rs#L696) accept the next event, compare duplicate content and refuse gaps. Check the entire prefix against the authority. |
| `Reply`, `AcceptedAck` | [src/daemon/event_sender.rs:381](../../src/daemon/event_sender.rs#L381) and [src/daemon/event_sender/jobs.rs:146](../../src/daemon/event_sender/jobs.rs#L146) match the answer to the offer. [src/store/events/outbox.rs:207](../../src/store/events/outbox.rs#L207) and [src/store/queue/delivery.rs:660](../../src/store/queue/delivery.rs#L660) mark acknowledgements. Neither a reply nor the acknowledged cursor can pass acceptance. |
| `Callback`, `Reserve`, `MissReserveReply`, `OneKnock` | [src/daemon/actors/callback.rs:645](../../src/daemon/actors/callback.rs#L645) tracks workers by task. [src/daemon/actors/callback.rs:968](../../src/daemon/actors/callback.rs#L968) and [src/daemon/keyed_locks.rs:45](../../src/daemon/keyed_locks.rs#L45) serialize task sends by thread. [src/store/events/inbox.rs:27](../../src/store/events/inbox.rs#L27) and [src/store/events/inbox.rs:56](../../src/store/events/inbox.rs#L56) select and charge the earliest event. Losing the reservation reply can leave the charge in place. |
| `Knock`, `Answer`, `Save`, `AttemptBudget` | [src/daemon/actors/callback.rs:156](../../src/daemon/actors/callback.rs#L156) sends. [src/daemon/actors/callback.rs:938](../../src/daemon/actors/callback.rs#L938) handles exhaustion. [src/daemon/actors/callback.rs:1041](../../src/daemon/actors/callback.rs#L1041) maps the outcome. [src/store/events/inbox.rs:471](../../src/store/events/inbox.rs#L471) refunds a deferral, charges a retryable error and ends the third failure. The model counts spent attempts independently and checks each refund against the reservation. |
| `Timeout`, `Commit`, `Check`, `OrderedOnce` | [src/daemon/actors/callback.rs:1167](../../src/daemon/actors/callback.rs#L1167), [src/daemon/actors/callback.rs:1265](../../src/daemon/actors/callback.rs#L1265) and [src/daemon/actors/callback.rs:1297](../../src/daemon/actors/callback.rs#L1297) read after a timeout before another write. [src/store/events/inbox.rs:135](../../src/store/events/inbox.rs#L135) advances only a contiguous prefix. Each worker can offer only the next unsettled sequence. |
| `Lifecycle`, `Crash`, `Idle`, `NoLateAnswer` | [src/daemon/actors/callback.rs:443](../../src/daemon/actors/callback.rs#L443) and [src/daemon/actors/callback.rs:744](../../src/daemon/actors/callback.rs#L744) stop new attempts and join workers. [src/daemon/actors/callback.rs:757](../../src/daemon/actors/callback.rs#L757) aborts workers on drop. [src/daemon/actors/callback/sim.rs:163](../../src/daemon/actors/callback/sim.rs#L163) checks the actor lifetime of each answer. A store message can still commit. |
| `JobAttempt`, `JobNext`, `OrderedOnce` | [src/daemon/event_sender/jobs.rs:65](../../src/daemon/event_sender/jobs.rs#L65) and [src/daemon/event_sender/jobs.rs:103](../../src/daemon/event_sender/jobs.rs#L103) select one item per job and stage without an attempt limit. [src/daemon/event_sender/jobs.rs:324](../../src/daemon/event_sender/jobs.rs#L324) and [src/daemon/event_sender/jobs.rs:383](../../src/daemon/event_sender/jobs.rs#L383) retry an unsuccessful send. [src/store/queue/delivery.rs:889](../../src/store/queue/delivery.rs#L889) advances the settled cursor once. |

### Delivery limits

- The network represents arbitrary delay by interleaving and duplicate copies by set membership. It assumes a verified peer, a stable route, no data corruption, no pruning, and no job reroute or sequence offset. It omits backoff times, slot competition and routing errors. Permanent loss is possible. There is no eventual-delivery claim.
- The task actor has three durable attempts per event. The store processes messages in order. A timed-out write can commit before a later read or fail to apply. A changed charge identifies a refund. The model collapses repeated read timeouts and permits an idempotent retry when only error text changed. It omits the thread wait deadline, holds, wait streams and fallback log writes.
- A knock is the task inbox worker's asynchronous attempt. A panic aborts the worker. It cannot undo external work already submitted to a blocking thread. The check excludes external side effects after abort, other callback sources and overlapping daemon processes. The job configuration has a separate sender and a single job. It checks ordered retries without a task attempt budget. It gives no mutual exclusion guarantee across job and task senders.

## Counterexample and Rust tests

With `Serialize = FALSE` in a temporary copy of `SharedThread.cfg`, both WarpSpec and TLC violated `OneKnock` in four transitions (State 1 through State 5). Task A reserved and started its send. Task B reserved and started its send to the same thread before A answered. The old worker map keyed by task allowed both. The original simulation gave each task a different thread and counted sends by task. The new test reproduced the overlap before the fix. The simulator now counts sends by thread and actor lifetime. All other checked rules held within these bounds.

To reproduce the failure from `docs/formal`, run in a temporary directory to keep the trace separate. WarpSpec `0.5.0` stopped after 109 generated / 60 distinct states (exit 12); TLC stopped after 285 generated / 135 distinct states. These early-stop counts can vary with worker order. An incomplete search has no final diameter.

```sh
trace=$(mktemp -d)
cp HomebasedDelivery.tla "$trace/"
sed 's/Serialize = TRUE/Serialize = FALSE/' SharedThread.cfg > "$trace/Before.cfg"
(cd "$trace" && CUDA_VISIBLE_DEVICES="" warpspec check --cpu --threads 2 HomebasedDelivery.tla Before.cfg)
rm -rf "$trace"
```

Run these commands from the repository root. The binary is needed by the full library suite.

```sh
cargo build --bin homebased
cargo test --lib -- two_tasks_cannot_knock attention_keeps a_pinned_hold
cargo test --lib sim
cargo test --lib
```

| Regression | Observable result |
| --- | --- |
| `two_tasks_cannot_knock_on_one_thread_at_once` at [src/daemon/actors/callback/sim.rs:740](../../src/daemon/actors/callback/sim.rs#L740) | Two reports to one thread each arrive once. The sends do not overlap. |
| `attention_keeps_a_cancelled_workers_gpu_across_restart` at [src/daemon/actors/queue/tests/sim.rs:1321](../../src/daemon/actors/queue/tests/sim.rs#L1321) | A cancel during downtime and worker loss produce one cancellation, then Attention. The next pinned job stays queued through restart and succeeds after release. |
| `a_pinned_hold_leaves_the_other_gpu_free_but_its_launch_can_prevent_a_stop` at [src/queue/schedule/tests.rs:561](../../src/queue/schedule/tests.rs#L561) | The second GPU can launch despite a hold. The first job can stop only with enough memory and before its hold takes effect. |

The existing simulations also cover the slow store and actor stop at [src/daemon/actors/callback/sim.rs:835](../../src/daemon/actors/callback/sim.rs#L835), the job outbox at [src/daemon/actors/queue/tests/sim.rs:1195](../../src/daemon/actors/queue/tests/sim.rs#L1195), the scan at [src/daemon/event_sender/scan/sim.rs:479](../../src/daemon/event_sender/scan/sim.rs#L479) and Fleet at [src/daemon/event_sender/peers/sim.rs:790](../../src/daemon/event_sender/peers/sim.rs#L790). The tests at [src/daemon/actors/memory.rs:791](../../src/daemon/actors/memory.rs#L791) and [src/daemon/actors/memory.rs:893](../../src/daemon/actors/memory.rs#L893) exercise changing claims and priority. The test at [src/daemon/actors/callback.rs:2029](../../src/daemon/actors/callback.rs#L2029) checks a settlement timeout followed by a read timeout.
