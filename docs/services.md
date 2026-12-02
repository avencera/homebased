# Services

A service is a long-lived process that an agent starts and does not wait on,
such as a dev server, a binding proxy, an Android emulator, or a phone test
runner. Run it with `service start` instead of a background shell command, which
dies with the agent's shell and is never cleaned up:

```sh
homebased service start --name api --port 8787 -- pnpm wrangler dev --port 8787
homebased service start --name emulator --ready-line 'boot completed' --ready-timeout 5m -- emulator -avd Pixel_8
homebased --json service list                # this thread's live services and their state
homebased service log <id> --tail 100
homebased service stop <id>                  # idempotent
```

The daemon runs the service on this machine, detached from the caller's shell,
in the current directory or `--cwd`, with the caller's whole environment, as a
background shell command would have. A `task run` command gets the daemon's
environment with only the caller's `PATH` and `HOME`, because it may start
later or on another machine; a service starts now, here, on the caller's
behalf, so it gets the tools, versions, and tokens the caller sees. The environment goes to the service's worker in memory and is not stored.

`start` returns once the service is ready and prints its id. With `--port`, it
is ready when `127.0.0.1` or `::1` accepts a TCP connection on that port. With
`--ready-line`, it is ready when a line of its output matches the regular
expression. With neither, it is ready when it spawns. If it exits or is not
ready within `--ready-timeout` (default `2m`), Homebased stops it, prints its
last 20 output lines on stderr, and fails with `service_not_ready`.

A service belongs to the calling thread, found as for `task run`. It is
stopped, with its whole process group, by `service stop`, when that thread's T3
thread is archived, settled, finished with its delegated task, or deleted, or
when `--max` (default `12h`) elapses. None of these sends an event. If the
service exits on its own after it was ready, the thread gets one
`SERVICE_EXITED` event with its exit and last output lines, through normal
callback delivery. A service has no output-inactivity check. Services are kept
apart from tasks: `task list`, `homebased wait`, and task callbacks never see
them, and `daemon stop` or `restart` leaves them running.

## Standing services

A standing service is a long-running program that the daemon keeps alive on
one machine with no agent thread owning it, such as a watcher that logs to
stderr and runs until stopped. Declare each one in
`~/.config/homebased/config.toml`, or the file `--config` or
`HOMEBASED_CONFIG` selects, and restart the daemon:

```toml
[services.agy-watch]
command = ["~/.local/bin/cmd", "agy", "watch"]   # required argv
cwd = "~"                                        # optional, default the home directory
env = { RUST_LOG = "info" }                      # optional, set over the daemon's environment
```

- The table key is the service's name: lowercase letters, digits, and dashes,
  not starting with a dash. `homebased config validate` rejects a bad name, an
  empty `command`, a relative `cwd`, and unknown keys. With `--json` it lists
  each service's `env` names but not their values, which can be credentials.
- An argument or `cwd` that starts with `~/` is under the home directory;
  any other `cwd` must be an absolute path. A
  bare program name is found on `PATH`, from `env` if it sets one and from the
  daemon's environment otherwise. A daemon under systemd or launchd has the
  `PATH` the host unit stored at `daemon install`.
- The service runs with the daemon's environment plus `env`, with no shell:
  use `["sh", "-c", "..."]` for shell syntax. Its stdout and stderr go to its
  log. `env` cannot set the variables homebased sets for its own runs, such
  as `HOMEBASED_TASK_ID` and `CUDA_VISIBLE_DEVICES`, since every service
  worker removes them.

The daemon reads config.toml only when it starts, and checks its standing
services then and about every 10 seconds:

- A declared service with no live run is started.
- A live run that matches is left alone, across daemon restarts too.
- A live run whose `command`, `cwd`, or `env` differs from what this daemon
  loaded, or whose program file changed since it started, is stopped and
  started again at once. The run records the program file's device, inode,
  size, and modification time, so a binary an update replaced restarts it.
- A live standing service that config.toml no longer declares is stopped.

A run that ends on its own (it exits, fails to spawn, or its worker is lost)
starts again after a backoff: 30 seconds, doubling to at most 10 minutes. The
backoff resets once a run stays up 10 minutes, and a changed declaration or
program file starts the next run at once, so a fix is tried without waiting
out the backoff of what it fixed. With
[`[notify.ntfy]`](install.md#push-notifications-ntfy) set, the daemon sends
one push notification when a standing service ends 3 times in a row without
staying up 10 minutes, and one more when a later run stays up 10 minutes. A
daemon that starts while a service is failing sends the first one again, since
the failure may have come while no daemon ran.

Each run is an ordinary service row: `service list --all-threads` lists it
with `standing` set to its name and no owner or `--max`, `service log <id>`
reads its output, and the vanished-worker check covers it. It never sends
`SERVICE_EXITED`, and the owner cleanup never touches it. `service stop` on a
standing service fails with `usage`, because the daemon would only start it
again: remove its table from config.toml and restart the daemon instead.

Ended runs, owned or standing, lose their row and log once
`retention.services.max_age` (default 14 days) has passed since they ended
and their `SERVICE_EXITED` event settled. Each owner thread keeps its newest
`retention.services.keep_last` (default 3) ended runs, and each standing
service its newest 32 runs; see [Retention](retention.md).

`homebased status` prints one `standing` line per declared service, and
`homebased ls` one `standing` row, with its state (`starting`, `running`,
`stopping`, `backing_off`, or `pending`), pid, restarts in a row, and when it
restarts while it backs off. With `--json`, `status` has a `standing` list
and each `ls` item of kind `standing` carries the same fields.
