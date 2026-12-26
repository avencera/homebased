# Private Linux desktops

An operator can start one desktop per test session. Two sessions can use the same project and keep separate displays, input, clipboards and application data. Project edits are shared. Use this feature only for trusted work under one Linux account. Processes with the same UID can read one another's files and open their displays.

No desktop starts at login. The default configuration omits `[desktop]` and disables the feature. Create manual sessions on the local Unix socket. You can watch them over SSH. There is no automatic provider attachment. Keep T3 preview for normal browser work.

## Host requirements

Use a systemd user manager with cgroup v2, Xvfb, Openbox, XTEST, xdotool and dbus-daemon. Use hostctl for the desktop packages, storage and complete schema 1 table. The [example](../tests/fixtures/homebased-desktop.toml) names a test device. Use your actual disk settings. Do not copy the test device name. Remove the entire table to disable desktops. An older binary can reject the table.

- All fields are required. Unknown fields are errors. Only the boolean `t3` enables future T3 attachment. It grants no access on its own.
- The daemon checks the whole disk by ID, partition 1, XFS label, exact mount at `/build` and filesystem root. Use `/` for a direct mount or the source path within the filesystem for a bind. Keep hostctl's `/build/tmp` on that filesystem. At least 512 MiB and 1024 free inodes must remain available for a new desktop or app.
- One or two desktops can run at 1600 × 900 and 24 bits. Each gets a 200% CPU quota and 512 tasks. The kill score must match the batch score, the daemon's score plus 300, capped at 1000. The supported range is 301 through 1000.
- Set positive whole MiB limits. The high threshold must be below the maximum, which cannot exceed 3072 MiB. Capacity times maximum must fit the [memory bar](memory.md). The memory actor holds each service's maximum through cleanup. If the gauge covers the service, only the unused part is added. A missing gauge or insufficient room blocks a start.
- Supply whole minutes in seconds. Warning precedes idle close. Idle close cannot exceed the lifetime, at most eight hours. With the example settings, a warning appears after 25 idle minutes and the desktop closes after 30. Activity, a helper-confirmed live viewer or an explicit keepalive can extend the idle deadline up to the hard deadline. Status reads do not extend it.

## Watch over SSH

Use the same Homebased version on both computers. The Linux host needs x11vnc. The operator needs OpenSSH and TigerVNC Viewer with Unix socket support. Put `xtigervncviewer` or `vncviewer` on the operator's path. The SSH login must find `homebased`, use the daemon's state directory and start silently. Configure the SSH host, login and trusted host key first. For Forge, use the SSH host that routes over Tailscale. The client uses batch mode, strict host key checks and no port, X or agent forwarding.

```sh
homebased desktop list --host forge
homebased desktop watch --host forge <id>
```

List shows ready desktops, project, owner, thread, control, remaining seconds, viewer reservation and automation status. A reserved desktop is busy even during handoff. An unresponsive desktop stays in the list as unavailable. You can still use the other desktop. A manual session shows `manual` and no thread. Use the printed short ID or the full UUID. The client rejects ambiguous suffixes. Listing and watching do not create a desktop. Each desktop accepts one viewer. Keep the terminal open and check the full target and mode before you send input.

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
