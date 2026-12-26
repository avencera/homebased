# Private Linux desktops

Use the local desktop socket only for an explicit operator test on an enabled host. Keep T3 preview for normal browser work. Sessions are manual. There is no automatic agent attachment.

On the operator computer use OpenSSH with an approved host key, the matching Homebased client and TigerVNC Viewer with Unix socket support. Use the configured SSH route over Tailscale.

1. Run `homebased desktop list --host forge`. Check the project, manual owner, control and time left. Use a unique ID. Skip unavailable or reserved desktops.
2. Run `homebased desktop watch --host forge <id>`. Check the target and mode. Only one viewer can connect. Clipboard and file transfer are off.
3. In that terminal, use `switch <id>` to change the view, `take` for human control, `release` to resume managed actions and `quit` to disconnect. Switch and quit release human input first. The desktop stays open.
4. Wait for automation to exit before takeover. Do not send managed actions during transfer or human control. On a lost connection or restart during takeover, reconnect and explicitly release or take control. After release, get a fresh frame. Never replay queued input.

The operator creates a session for one approved project. Keep its token private. Send JSON in the body of a local socket request. For managed actions, never select a session by project, display, PID, environment variable or desktop ID alone. Never set a shell display or reuse another browser profile.

- Use `status` to inspect the session. Only `open` allocates. If a helper is slow, use `inventory` to check its state and memory claim. Other sessions can continue.
- Mark scripts that drive the screen as automation. Use an interactive launch for an application a person can drive.
- Capture a fresh screenshot before each input. Use the active window and frame from that response. If the target changed, check a new frame. Never replay a failed input.
- Keep arguments, text, tokens, cookies and screenshots out of logs.
- Copy outputs to the project before `close`. Use `end` to revoke the session. A stopping desktop keeps its reservation until cleanup succeeds.

See the [socket contract](https://github.com/avencera/homebased/blob/master/docs/desktops.md) for the request format and failure codes.
