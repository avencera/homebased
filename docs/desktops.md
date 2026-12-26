# Private Linux desktops

An agent can open one desktop per verified session. An operator can create a manual test session. Two sessions can use the same project and keep separate displays, input, clipboards and application data. Project edits are shared. Use this feature only for trusted work under one Linux account. Processes with the same UID can read one another's files and open their displays.

No desktop starts at login. The default configuration omits `[desktop]` and disables the feature. Use the local CLI for agent sessions and the local Unix socket for manual sessions. Watch either over SSH. Keep T3 preview for normal browser work.

## Host requirements

Use a systemd user manager with cgroup v2, Xvfb, Openbox, XTEST, xdotool and dbus-daemon. Use hostctl for the desktop packages, storage and complete schema 1 table. The [example](../tests/fixtures/homebased-desktop.toml) names a test device. Use your actual disk settings. Do not copy the test device name. Remove the entire table to disable desktops. An older binary can reject the table.

- All fields are required. Unknown fields are errors. The boolean `t3` controls T3 attachment. It grants no access on its own.
- The daemon checks the whole disk by ID, partition 1, XFS label, exact mount at `/build` and filesystem root. Use `/` for a direct mount or the source path within the filesystem for a bind. Keep hostctl's `/build/tmp` on that filesystem. At least 512 MiB and 1024 free inodes must remain available for a new desktop or app.
- One or two desktops can run at 1600 × 900 and 24 bits. Each gets a 200% CPU quota and 512 tasks. The kill score must match the batch score, the daemon's score plus 300, capped at 1000. The supported range is 301 through 1000.
- Set positive whole MiB limits. The high threshold must be below the maximum, which cannot exceed 3072 MiB. Capacity times maximum must fit the [memory bar](memory.md). The memory actor holds each service's maximum through cleanup. If the gauge covers the service, only the unused part is added. A missing gauge or insufficient room blocks a start.
- Supply whole minutes in seconds. Warning precedes idle close. Idle close cannot exceed the lifetime, at most eight hours. With the example settings, a warning appears after 25 idle minutes and the desktop closes after 30. Activity, a helper-confirmed live viewer or an explicit keepalive can extend the idle deadline up to the hard deadline. Status reads do not extend it.

## Use a desktop from an agent

Run these commands on the Linux host in the approved project directory. Use the same directory for later launches. The first `open` or `run` starts a desktop. Only one desktop can belong to the current session. A ready result includes the desktop ID, label, SSH watch command, control state, deadline and any launch block. Give the operator the label and watch command. The host in the command is the Homebased machine name. Use a matching SSH alias or substitute the approved host name.

```sh
homebased desktop status
homebased desktop open
homebased desktop run -- chromium https://example.org
homebased desktop run --automation -- playwright ./check.cjs
homebased desktop windows
homebased desktop keepalive 3600
```

Use `--automation` for a foreground driver. The desktop starts `chromium`, `electron` and `playwright` through `/usr/local/sbin/hostctl`. If it cannot execute that file, the launch fails. It never searches `PATH` for another copy. For other programs, supply an absolute path to run the executable directly or a command for the CLI to find on the caller's path.

The launcher passes each argument separately. The application inherits the desktop's private environment. A launch result confirms that a process started. Check its window or output to confirm application readiness.

Read the active window and frame from one screenshot. `--png` saves pixels to a new private file. Without it, the CLI returns only metadata. Use `--json` for scripts. The default also prints the full result on success. `--quiet` prints just the desktop ID or `absent`.

```sh
capture() {
    shot=$(homebased --json desktop screenshot) || return
    frame=$(printf '%s' "$shot" | jq -er .output.frame) || return
    window=$(printf '%s' "$shot" | jq -cer .output.active)
}
homebased desktop screenshot --png first.png
capture && homebased desktop click --window "$window" --frame "$frame" 800 450
capture && printf '%s' 'sample' | homebased desktop type --window "$window" --frame "$frame"
capture && homebased desktop key --window "$window" --frame "$frame" End
capture && homebased desktop scroll --window "$window" --frame "$frame" 800 450 down
```

Check the image before selecting coordinates. A window handle is a JSON object or `DESKTOP_UUID:XID`. Use `homebased desktop focus "$window"` to activate a listed window. Capture again after focus or an input attempt. A newer capture invalidates earlier frames. A changed target, a frame from another desktop or a point outside the active window cannot authorize input. The click button defaults to `left`. Use `--button middle` or `--button right` for another button. Type reads 1 to 1024 UTF-8 bytes from standard input, including line breaks. Invalid text, NUL and longer inputs are usage errors. Keep input and images out of logs. Copy wanted files to the project, then run `homebased desktop close`.

### How the daemon identifies the caller

The local socket supplies the peer PID and UID. The daemon checks the process ancestry and reads the session markers from the peer's launch environment. Do not set the markers by hand. They identify work within a trusted account. They cannot authenticate one user against another process with the same privileges.

- A task takes precedence over all provider variables. The task ID must name a running local attempt. Its recorded child PID and kernel start time must match the caller or an ancestor. A copied ID, a task on another host or an unverified container cannot attach. Completion or cancellation revokes the attempt. Each new attempt gets a separate desktop. The callback thread has no access through the task ID.
- Standalone Codex uses `CODEX_THREAD_ID` or `CODEX_SESSION_ID`. Both must agree if present. Claude uses `CLAUDE_CODE_SESSION_ID`. The matching launcher must supply a distinct native UUID to the command. The daemon resolves `codex` and `claude` from its own PATH or the absolute `HOMEBASED_CODEX` and `HOMEBASED_CLAUDE` overrides. Native executable paths can include symlinks to versioned files. For a Node launcher, the daemon must resolve the same Node executable and the same `.js`, `.cjs` or `.mjs` file. The absolute script path must be the first argument after Node. A nested provider cannot reuse its parent's UUID. A native session recorded in T3 cannot attach as standalone. If the T3 data directory exists, the daemon needs a readable local database to check this even with T3 attachment off. A missing or unreadable launcher, conflicting variables or a wrapper with no identifiable provider blocks attachment.
- For T3, set `t3 = true` in the desktop policy. The daemon also checks the local environment ID, `T3CODE_THREAD_ID`, selected provider instance, driver and active native session in T3's local state. A thread ID alone never grants access. A fork needs its own mapping and native session. A resumed turn reuses the desktop. A confirmed replacement, archive or deletion closes it. An unreadable or missing current mapping, unreadable database, duplicate owner or pending provider switch blocks attachment and leaves idle cleanup in effect. Ending a turn does not close the desktop.

A change to the local T3 environment ID blocks attachment to the original desktop and leaves it to expire. The daemon checks active bindings every three seconds. An old desktop that still needs cleanup after a reboot reports `stopping`. A confirmed replacement must wait for cleanup to succeed. A standalone session closes explicitly or on expiry. No display is exported into the agent shell.

A failed command exits nonzero. With `--json`, inspect `error`. For `session` or `lookup`, check the launcher and the current mapping. Never try a different desktop ID. For `project`, return to the original directory. For `capacity` or `memory`, wait for room. For `paused`, wait for operator release and take a new screenshot. For `expired`, start a new desktop. The daemon remembers expiry for one minute after cleanup, then reports `absent` on status. For `launch`, check the executable. For `bounds`, `stale` or `target`, inspect a fresh frame before continuing.

### Live self-test

From an operator terminal on the Linux host, run `homebased --json desktop self-test`. This uses one free slot. It creates a manual session, opens an xmessage window, captures its frame, sends Return and checks that the window disappeared. It ends the session and checks the inventory and memory claim. It does not close an existing session. A disabled result is separate from a pass. Only a pass returns success.

Ordinary status and configuration checks do not run this test. For hostctl release verification, record `desktop-self-test` with the result, a reason and a reference to the test record for the tested revision and boot. Omit disabled checks. Record skipped required checks as `untested`. Failed or untested required checks block release. Check real provider launches, nested commands, resume, T3 attachment, two-session isolation and SSH control separately. A manual test cannot establish those results.

## Watch over SSH

Use the same Homebased version on both computers. The Linux host needs x11vnc. The operator needs OpenSSH and TigerVNC Viewer with Unix socket support. Put `xtigervncviewer` or `vncviewer` on the operator's path. The SSH login must find `homebased`, use the daemon's state directory and start silently. Configure the SSH host, login and trusted host key first. For Forge, use the SSH host that routes over Tailscale. The client uses batch mode, strict host key checks and no port, X or agent forwarding.

```sh
homebased desktop list --host forge
homebased desktop watch --host forge <id>
```

List shows ready desktops, project, owner, thread, control, remaining seconds, viewer reservation and automation status. A reserved desktop is busy even during handoff. An unresponsive desktop stays in the list as unavailable. You can still use the other desktop. The owner is `codex`, `claude`, `task` or `manual`. The reference is the T3 thread, standalone session, task attempt or a dash for a manual session. Use the printed short ID or the full UUID. The client rejects ambiguous suffixes. Listing and watching do not create a desktop. Each desktop accepts one viewer. Keep the terminal open and check the full target and mode before you send input.

| Terminal command | Result |
| --- | --- |
| `switch <id>` | Check the next desktop, release any human control, close the old window and open a fresh view-only window |
| `take` | Wait for managed input to finish and reconnect with keyboard and pointer control |
| `release` | Stop viewer input, release keys and buttons and reconnect in view-only mode |
| `quit` | Release human control and close the viewer and SSH connections. The desktop continues to run |

The server rejects viewer input in watch mode. Watching permits managed actions. During transfer the helper cancels queued actions and blocks new ones. While a person has control, managed actions, including launch and screenshot, return `paused`. The helper discards the old frame. Get a new screenshot before the next input. A foreground automation run permits viewing and blocks takeover until the process exits. This rule applies to managed requests. An independent X client or a driver started outside Homebased can still send input.

If a window or SSH connection closes unexpectedly during takeover, the helper stops the server, releases held input and leaves control paused. A daemon restart during takeover also leaves control paused. The operator sends a heartbeat every two seconds. After ten seconds without renewal the helper stops the stream. Reconnect with `watch`, check the target, then use `release` to resume managed actions or `take` to resume human input. Watching or quitting a paused session alone does not enable managed input.

SSH carries control and VNC on separate connections. The remote command uses the private daemon socket. A one-use grant connects one stream to its desktop and control session. The native viewer connects once through a Unix socket in a private temporary directory. The client removes that socket on connection. There is no VNC TCP listener or shared VNC password. Clipboard and file transfer, remote configuration and extra listeners are disabled. The helper stops and reaps the old x11vnc process before it changes modes.

## Local socket

Send JSON by POST to `/v1/desktop` on the daemon's mode 0600 Unix socket. The kernel peer UID must match the daemon. These operations are unavailable on Fleet and dashboard routes. Pass tokens and private data in the request body. Keep them out of command history, process arguments and logs.

| Operation | Fields in addition to `op` | Result |
| --- | --- | --- |
| `create` | `project`, an approved absolute directory | New manual session token, no desktop |
| `inventory` | None | Desktop IDs, units, project paths, states, expiry and the memory actor's claims in MiB |
| `open` | `token` | Start once or reuse the session's desktop |
| `status` | `token` | Absent, ready or stopping |
| `keepalive` | `token`, `id`, positive `seconds` within the configured lifetime | Extend the deadline if later |
| `act` | `token`, `id`, `action` | One result under `output` |
| `close` | `token`, `id` | Stop this desktop. The session can open a fresh ID |
| `end` | `token` | Stop the desktop and revoke the session |

The token is a capability. The daemon saves its digest. Manual sessions end on reboot or after the configured lifetime from creation. A ready reply includes `id`, Unix expiry seconds, a warning flag, control state, automation activity and any storage block on launch. Errors have `state` set to `error` and a short `error` code such as `session`, `capacity`, `memory`, `expired`, `stale`, `paused` or `launch`.

The daemon serializes session changes. Each helper has one queue for managed actions. Concurrent opens for one session share the start result. While one helper starts or waits for input, you can use the other desktop. Use `inventory` to check for `starting`, `ready` and `stopping` desktops without waiting for a helper to respond.

### Actions

Set `kind` on each action. Pass arguments as individual strings. The helper starts programs in the session's project with a small environment, software graphics, private bus, X cookie, home, XDG directories and temporary files.

- `launch` takes `mode`, `program` and `args`. Use `interactive` for an app or `automation` for a driver. The managed programs are `chromium`, `electron` and `playwright`. The last runs a Node script through hostctl and requires automation mode. Use `chromiumSandbox: true` in Playwright. For another application, pass an object such as `{"executable":"/usr/bin/xmessage"}`. The service supplies managed browser profiles. Do not supply a user data directory. A launch reply confirms process creation. Check the app window or its own output for readiness. Keep the driver in the foreground until automation ends.
- `windows` returns window handles and the active handle. A handle contains the desktop UUID and X window number. `focus` takes a `window` handle from this list.
- `screenshot` returns a base64 PNG, pixel width and height, frame ID and active handle. `input` requires this `frame`, its active `window` and an `event`. Each frame permits one input attempt. A change in active window, stacking order or target geometry requires a new frame.
- Events include `{"kind":"click","x":800,"y":450,"button":"left"}`, `{"kind":"scroll","x":800,"y":450,"direction":"down"}`, `{"kind":"key","chord":"ctrl+a"}` and `{"kind":"type","text":"test"}`. Use screen coordinates within the active window. Type at most 1024 UTF-8 bytes per request. Do not replay input after a timeout.

## Recovery

Copy wanted output into the project before closing. The service owns the helper, Xvfb, Openbox, bus and applications. The daemon writes the session and deadline to `desktops.json` under its state directory before launch. Keep this private file intact. The runtime directory is under the user runtime path and the disposable home is under `/build/tmp`. Xvfb uses standard local X sockets with cookie authentication. It has no TCP listener.

On restart, the daemon restores reservations before admitting jobs. It checks the Linux boot ID, service, cgroup limits and authenticated helper. Unmatched managed services stop. A stopping desktop holds capacity and memory until the group is empty and its files are gone. Cleanup handles read-only cache directories inside the private tree. The top directory must still belong to the service user and have mode 0700. If cleanup stalls, check the user manager and the configured build mount. Restore the correct disk or directory permissions and let the daemon retry. Never remove another display's lock.
