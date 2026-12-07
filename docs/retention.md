# Retention

The daemon prunes the output that finished work leaves in its state
directory: task directories (`tasks/<id>`, which hold `output.log` and the
`evidence` of task events), queue job directories (`jobs/<id>`, which hold the
checkpoint state all runs of a job share), ended service runs (their row and
`services/<id>`, which holds the service's `output.log`), direct-message
delivery directories (`messages/<id>`, which hold `queue.log` and
`delivery.lock`), and idle CI slot clones. It also rotates oversized
append-only logs (`compactions.jsonl` and `callback-fallback.log`), prunes old
terminal database history, and reclaims free database pages incrementally. It
runs a pass 10 minutes after it starts and then every `retention.interval`.

A pass prunes only output whose task or job has ended and whose events are
delivered and settled. A task's age counts from the later of its end and its
last event settling. It keeps output that a task or job that has not ended
waits on with `after`, that a parked worker's report names, that belongs to a
parked agent's chain or to an earlier run of a job that has not ended, that
`homebased wait --long` still holds, or that is a Claude worker's log whose
usage has not been read yet. It also keeps the newest `keep_last` ended tasks
and jobs of each thread, whatever their age. A CI clone is pruned only while
its slot has no run and only if a run used it; its age counts from its last
run. A task or service directory that no record names, such as one an
earlier release left, is dated by its newest file and kept while a worker
holds its runner lock.

A service run is pruned only once it has ended, its `SERVICE_EXITED` event has
settled, and its worker no longer holds its runner lock; its age counts from
the later of its end and its event settling. `keep_last` counts the newest
ended runs of each owner thread. A standing service always keeps its newest 32
runs, live or ended, because its restart backoff and failure alerts read them;
older ones age out like any other run, so a crash loop restarting every 10
minutes (about 144 runs a day) stays bounded. Pruning a run deletes its row
together with its directory, so `service list --ended` no longer lists it and
`service log <id>` fails with `service_not_found`. A directory the pass cannot
move keeps its row, so its log stays readable, and the next pass tries again.

These protections read this machine's database only. Work that ran here for
another machine is kept until its events are delivered there, but a task or
parked worker on that machine that waits on it does not protect it, so keep
`max_age` longer than such waits.

A task whose output was pruned keeps its row, events, and reports until
database history retention removes it after `retention.history_max_age` (default
90 days). While the row remains, `task show` adds `output_pruned_at`, and
`task log` fails with `output_pruned`, which says when the output went.

Direct-message delivery directories (`messages/<id>`) are pruned once they are
older than `retention.messages.max_age` (default 14 days), no process holds
their `delivery.lock`, no `t3-pending` marker remains from an uncertain T3
send, and no scheduled message for that id is waiting or sending. Oversized
append-only logs (`compactions.jsonl` and `callback-fallback.log`) rotate
atomically to a single `<name>.1` backup at 10 MiB (`compactions.jsonl` also
rotates on write), and rotated `.1` backups older than
`retention.history_max_age` are removed.

## Database history and hygiene

Each pass prunes terminal, settled, unreferenced historical rows older than
`retention.history_max_age` (default 90 days; set `"off"` to keep rows
indefinitely) in bounded batches across `tasks` and their dependent tables,
`resource_jobs` and their dependent tables, `resource_job_routes`,
`resource_operations`, `origin_routes`, `executor_identities`, event receipts,
`cancellation_requests`, `executor_cancellations`, `scheduled_messages`,
`message_attempts`/`message_receipts`/`outbound_message_bindings`, ended
`thread_watches`, ended/detached `thread_lineage` (and superseded intermediate
`thread_reports`, keeping `seq = 0` and the latest report while attached),
closed `task_chains`, and orphaned `pruned_outputs`. Active, queued, running,
held, or unsettled rows (including unreceipted `message_attempts`), accepted
job routes still owing a final event, rows needed by open `after` dependencies
(including accepted remote jobs that may rerun), waiting reports, open chains,
sleep holds, task or job rows whose output directory (even if unreadable) or CI
clone is still kept on disk, and attached child-thread links whose child thread
is not confirmed deleted from an existing local T3 database are never pruned.

Newly created `homebased_v1.sqlite` databases start with
`auto_vacuum = INCREMENTAL`. Each applied pass runs a bounded
`PRAGMA incremental_vacuum` (up to 1024 pages), `PRAGMA wal_checkpoint(PASSIVE)`,
and `PRAGMA optimize` (including on the daemon's long-lived store connection).
Running `homebased gc --vacuum` once on a legacy database created without
incremental auto-vacuum switches it to `auto_vacuum = INCREMENTAL` as part of
the rebuild so future passes reclaim freed pages automatically.

Separately from these passes, every 6 hours the daemon compacts settled event
payloads older than 30 days into digest receipts and deletes executor
cancellation receipts that settled more than 30 days ago. A requester still
retrying such a cancellation is answered again from the task's state.

```toml
[retention]
enabled = true          # false: prune only with `homebased gc`
interval = "6h"
min_age = "3d"          # nothing younger is pruned, not even over a size limit
history_max_age = "90d" # terminal SQLite history TTL; "off" keeps rows indefinitely

[retention.tasks]
max_age = "14d"
keep_last = 3           # newest ended tasks of each thread, always kept
# max_size_gib = 20     # no ceiling by default

[retention.jobs]
max_age = "14d"
keep_last = 1

[retention.services]
max_age = "14d"
keep_last = 3           # newest ended runs of each owner thread, always kept

[retention.messages]
max_age = "14d"         # direct-message delivery dirs (`messages/<id>`)

[retention.ci]
max_age = "7d"          # slot clones; the next CI job on the slot clones again

[retention.t3]
enabled = true          # false: never delete T3 threads, not even with `homebased gc`
max_age = "7d"          # idle at least this long; at least min_age
keep_last = 0           # newest top-level threads of each T3 project, always kept
batch_limit = 100       # most threads one pass deletes
```

Each `max_size_gib` is a ceiling on that kind's total size on disk. While a
kind is over it, its oldest ended output at least `min_age` old is pruned too;
a service row with no directory frees nothing, so a size limit never prunes it.
Unset `retention.services.max_age`, `retention.messages.max_age`,
`retention.t3.max_age`, and `retention.history_max_age` follow a raised
`min_age` up so existing configs stay valid.
`min_age` must be at least 3 days, the longest an event waits for its thread,
so a late final event never names output that is gone, and every `max_age` must
be at least `min_age`.

## T3 Code threads

T3 Code keeps every thread's tool output, node tree, and messages in
`~/.t3/userdata/statev2.sqlite` until the thread is deleted, so the file only
grows. After pruning its own output, each pass deletes T3 threads that have
been idle longer than `retention.t3.max_age`, at most `batch_limit` per pass,
so a large backlog drains over several passes. A thread's idle time counts from
the latest of its creation, its last update, and its last message.

homebased reads `statev2.sqlite` read-only and never writes it. It deletes each
thread with T3's own `thread.delete` command. Inside the daemon, retention
reuses the daemon's cached T3 session and persistent WebSocket (revoked on
daemon shutdown or T3 server restart); standalone `homebased gc` opens one
scoped session and WebSocket per pass and revokes the session when the pass
ends. T3 marks the thread deleted and purges its turn items, nodes, messages,
runs, and events; its six-hourly maintenance sweeps whatever that purge left.

A pass never deletes a thread that:

- is pinned, or snoozed until a time still to come
- has a T3 schedule, enabled or not, since T3 deletes a thread's schedules
  with it
- has a run that has not ended, or waits on a question, an approval, or a
  request to link a machine
- is the child of a delegated task that its live parent has not settled, or
  is owed a finished task's result that T3 has not delivered yet, or is that
  task's child, or runs a task another machine delegated to this one, whose
  parent reads the result from here whenever that machine is back (a T3
  database without the `completion_delivery_state` column keeps the delivery
  state only in the task's payload, which the pass reads there)
- has effects T3 has not run yet
- is the source or the target of a merge-back whose live target has not consumed it
- has background work T3 keeps going after a run ends: a command, monitor,
  tool, or subagent still running (not idle, and not from a run T3 rolled
  back), a provider background task, or a pull request watch
- homebased still uses: an open child-thread link that has not reported, a
  live watch, a watch whose last event has not reached its caller, a sleeping
  thread, a live service, or a task or job that has not
  ended and been reported, including one running on another Fleet machine or
  held here, and including threads imported from an agent session
- was active within `max_age`, or is one of its project's newest `keep_last`
  top-level threads
- has a subagent, side chat, or fork that is kept, since T3 deletes a thread's
  subagents and side chats with it

Subagents and side chats are deleted before the thread they came from, oldest
first. Right before each delete the pass reads the thread again and skips it if
it woke, was pinned or snoozed, gained a child, a schedule, or a link request
since the pass planned, gained a result to deliver, background work, or a
merge-back, or homebased started using it, such as with a new watch or task. A
run, request, task, item, transfer, or delivery status that a later T3 adds
counts as busy. T3 has no conditional delete, so a pin or run that lands in the
moment between that read and the delete is still lost.

Without `statev2.sqlite`, T3 Code is not installed and the pass has no T3
part. If something else is at that path, including a link to a missing file,
or the file cannot be read or lacks the tables the pass reads, the pass skips
T3 threads and says why. If T3's server is not running or cannot be
reached when there are threads to delete, or is older than 0.1.12, whose
`thread.delete` hides a thread without purging its history, it deletes nothing
and says so.
Neither stops the rest of the pass. A delete T3 refuses is listed, and the pass
goes on with threads that do not depend on it. Each pass sends its deletes
under command ids of its own, since T3 answers a command id it has seen with
its first answer, so a delete T3 refused once is tried afresh next pass.

Deleted rows free pages inside the file, which T3 reuses before the file grows
again. T3 returns free pages to disk only when the file has
`auto_vacuum = INCREMENTAL`, which files created before T3 Code turned it on do
not. The report says when it is off: run `t3 doctor --fix` once, which pauses
T3's background service, rewrites the file with incremental vacuum on, and can
take an hour on a large file. The desktop app must be closed while it runs.

## Running a pass now

Run a pass now with `homebased gc`:

```sh
homebased gc --dry-run   # what would be pruned, and how much it would free
homebased gc             # prune
homebased gc --vacuum    # prune, then rebuild the database to return its free pages
homebased --json gc --dry-run
```

The report lists each kind's entries, size, and how many were pruned or kept
and why, the largest pruned entries, and the database size with its free
space. Its T3 part counts live threads, those idle past `max_age`, those deleted
(or that `--dry-run` would delete), those left for later passes, and those kept
by reason, lists the deleted threads, and shows `statev2.sqlite`'s size and
free space. `--json` lists every pruned entry and deleted thread. A vacuum holds the database while it
runs, so other daemon work waits for it; run it only when the report shows
free space worth returning. `gc` exits non-zero when it could not remove
something, could not read `statev2.sqlite`, could not reach T3's server, or
found one older than 0.1.12, with threads to delete, or T3 refused a delete, and the next pass tries again. A
machine without T3 Code does not make it fail.
