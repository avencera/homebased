---
name: homebased
description: "Use $homebased or $hbd for background commands, agents, GPU and CI jobs, worker sessions, private Linux desktops, and HOMEBASED_EVENT callbacks. Check, cancel, or resubmit tasks, read Fleet and T3 threads, or compact agent context. Skip commands that finish this turn."
---

# Homebased

Let Homebased deliver events. Never write to agent sockets or run `codex queue`. Omit `thread`. Submit from the current machine and select a remote with `--machine`. Chain steps with `--after`. Report the ID, end the turn and wait for events without polling. Deduplicate by task, job or watch ID and sequence.

Open only the matching guide. In T3, read [T3](references/t3.md) before submitting. Follow the printed wait instruction. Launch children with `homebased t3 launch --child`.

- `HOMEBASED_TASK_ID` set → [worker](references/worker.md). Park on long commands.
- `SERVICE_EXITED` or long-lived servers → [services](references/services.md). Use service start and stop. Never background servers in the shell.
- Other events → [events](references/events.md). Leave `TASK_WAITING` alone.
- [Commands](references/commands.md), [specs and memory](references/submit.md), [logs and cancellation](references/inspect.md).
- GPU work → [resource queue](references/resource-queue.md) only. Keep CPU stages separate.
- Offloaded builds and tests → [CI queue](references/ci-queue.md). Use [pools](references/pools.md) for cloud batches.
- [Threads](references/threads.md), [messages](references/messages.md), [Fleet](references/fleet.md).
- For agent desktop actions, the operator self-test or SSH viewing, read [desktops](references/desktops.md).
- [Errors](references/errors.md) or [setup](references/setup.md). Use `homebased status` to inspect the daemon. Stop or restart it only through `homebased daemon`.
