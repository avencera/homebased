# Private Linux desktops

An operator can start one desktop per test session. Two sessions can use the same project and keep separate displays, input, clipboards and application data. Project edits are shared. Use this feature only for trusted work under one Linux account. Processes with the same UID can read one another's files and open their displays.

No desktop starts at login. The default configuration omits `[desktop]` and disables the feature. This version supports manual sessions on the local Unix socket. It has no automatic provider attachment, remote desktop commands or built-in viewer. Keep T3 preview for normal browser work.

## Host requirements

Use a systemd user manager with cgroup v2, Xvfb, Openbox, XTEST, xdotool and dbus-daemon. Use hostctl for the desktop packages, storage and complete schema 1 table. The [example](../tests/fixtures/homebased-desktop.toml) names a test device. Use your actual disk settings. Do not copy the test device name. Remove the entire table to disable desktops. An older binary can reject the table.

- All fields are required. Unknown fields are errors. Only the boolean `t3` enables future T3 attachment. It grants no access on its own.
- The daemon checks the whole disk by ID, partition 1, XFS label, exact mount at `/build` and filesystem root. Use `/` for a direct mount or the source path within the filesystem for a bind. Keep hostctl's `/build/tmp` on that filesystem. At least 512 MiB and 1024 free inodes must remain available for a new desktop or app.
- One or two desktops can run at 1600 × 900 and 24 bits. Each gets a 200% CPU quota and 512 tasks. The kill score must match the batch score, the daemon's score plus 300, capped at 1000. The supported range is 301 through 1000.
- Set positive whole MiB limits. The high threshold must be below the maximum, which cannot exceed 3072 MiB. Capacity times maximum must fit the [memory bar](memory.md). The memory actor holds each service's maximum through cleanup. If the gauge covers the service, only the unused part is added. A missing gauge or insufficient room blocks a start.
- Supply whole minutes in seconds. Warning precedes idle close. Idle close cannot exceed the lifetime, at most eight hours. With the example settings, a warning appears after 25 idle minutes and the desktop closes after 30. Activity, a helper-confirmed live viewer or an explicit keepalive can extend the idle deadline up to the hard deadline. Status reads do not extend it.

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

The daemon processes one operation at a time for each session. Concurrent opens for one session share the start result. While one helper starts or waits for input, you can use the other desktop. Use `inventory` to check for `starting`, `ready` and `stopping` desktops without waiting for a helper to respond.

### Actions

Set `kind` on each action. Pass arguments as individual strings. The helper starts programs in the session's project with a small environment, software graphics, private bus, X cookie, home, XDG directories and temporary files.

- `launch` takes `mode`, `program` and `args`. Use `interactive` for an app or `automation` for a driver. The managed programs are `chromium`, `electron` and `playwright`. The last runs a Node script through hostctl and requires automation mode. Use `chromiumSandbox: true` in Playwright. For another application, pass an object such as `{"executable":"/usr/bin/xmessage"}`. The service supplies managed browser profiles. Do not supply a user data directory. A launch reply confirms process creation. Check the app window or its own output for readiness. Keep the driver in the foreground until automation ends.
- `windows` returns window handles and the active handle. A handle contains the desktop UUID and X window number. `focus` takes a `window` handle from this list.
- `screenshot` returns a base64 PNG, pixel width and height, frame ID and active handle. `input` requires this `frame`, its active `window` and an `event`. Each frame permits one input attempt. A change in active window, stacking order or target geometry requires a new frame.
- Events include `{"kind":"click","x":800,"y":450,"button":"left"}`, `{"kind":"scroll","x":800,"y":450,"direction":"down"}`, `{"kind":"key","chord":"ctrl+a"}` and `{"kind":"type","text":"test"}`. Use screen coordinates within the active window. Type at most 1024 UTF-8 bytes per request. Do not replay input after a timeout.

## Recovery

Copy wanted output into the project before closing. The service owns the helper, Xvfb, Openbox, bus and applications. The daemon writes the session and deadline to `desktops.json` under its state directory before launch. Keep this private file intact. The runtime directory is under the user runtime path and the disposable home is under `/build/tmp`. Xvfb uses standard local X sockets with cookie authentication. It has no TCP listener.

On restart, the daemon restores reservations before admitting jobs. It checks the Linux boot ID, service, cgroup limits and authenticated helper. Unmatched managed services stop. A stopping desktop holds capacity and memory until the group is empty and its files are gone. Cleanup handles read-only cache directories inside the private tree. The top directory must still belong to the service user and have mode 0700. If cleanup stalls, check the user manager and the configured build mount. Restore the correct disk or directory permissions and let the daemon retry. Never remove another display's lock.
