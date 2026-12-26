# Private Linux desktops

Keep T3 preview for normal browser work. Use a private desktop for a headed browser, Electron or another X application. Run commands on the enabled Linux host from the approved project directory.

Managed `chromium`, `electron` and `playwright` launches require `/usr/local/sbin/hostctl`. On a `launch` error, check that exact file. Changing `PATH` cannot select another copy. Use an absolute executable path to run another application directly.

1. Run `homebased desktop status`. This never allocates. Use `homebased desktop open` or `homebased desktop run -- chromium https://example.org` to start or reuse your desktop. Give the operator the returned label and watch command. Use the same directory for later launches.
2. Use `homebased desktop run --automation -- playwright ./check.cjs` for a foreground driver. Takeover stays blocked until the driver exits.
3. Use `homebased desktop windows` and `homebased desktop focus "$window"`. Run `homebased --json desktop screenshot --png frame.png` with a new private file. Omit `--png` for metadata only. Read `output.active` as a compact JSON window handle and `output.frame` as the frame ID.
4. Check the image and target before sending input. Add `--window "$window" --frame "$frame"` to each `homebased desktop` input command. Examples are `click 800 450`, `scroll 800 450 down`, `key End` and `type`. Pipe up to 1024 UTF-8 bytes to `type` on standard input. Capture a fresh frame before each input and after operator release. Never replay failed input.
5. Use `homebased desktop keepalive 3600` to request one hour within the lifetime limit. Copy wanted files into the project before `homebased desktop close` or task completion.

The daemon checks the local task attempt first. Otherwise it checks the native session and the configured Codex or Claude launcher. The daemon must resolve the same executable and, for Node, the same script. T3 also needs a unique active mapping. A thread ID alone cannot attach. On `session` or `lookup`, stop desktop actions and report the failure. On `stopping`, wait for cleanup. Never set identity or display variables, select another desktop by ID, or reuse a browser profile. Keep text, images, cookies, tokens and arguments out of logs.

## Operator

Run `homebased --json desktop self-test` only for an explicit live check from a Linux operator terminal. It uses a temporary manual session and checks window input and cleanup. Disabled or untested checks do not count as passes.

On the operator computer use OpenSSH with the approved host key, the matching client and TigerVNC Viewer with Unix socket support. Use the configured SSH route over Tailscale.

1. Run `homebased desktop list --host forge`. Check the project, owner, control and time left. Skip unavailable or reserved desktops.
2. Run `homebased desktop watch --host forge <id>`. Check the target and mode. Only one viewer can connect. Clipboard and file transfer are off.
3. In that terminal use `switch <id>`, `take`, `release` and `quit`. Switch and quit release human input first. On a lost connection or restart during takeover, reconnect and explicitly release or take control.

See [desktop operations](https://github.com/avencera/homebased/blob/master/docs/desktops.md) for the manual socket contract and failure codes.
