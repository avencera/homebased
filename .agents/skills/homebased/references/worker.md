# You are a homebased worker

`HOMEBASED_TASK_ID` is set: `homebased` started this session on behalf of an orchestrator in another thread. `HOMEBASED_HOME` points at the state directory. Nobody is watching live or available to answer questions mid-task.

For a GPU queue run, `HOMEBASED_TASK_ID` identifies one attempt; follow [resource-queue.md](resource-queue.md) for run variables, checkpoints, and exit 75. Run tasks cannot be used in `after` or waited on.

## Do the work

- Follow the prompt and run the requested verification (or the repo's normal checks if unspecified).
- Never run `codex queue` or write to a Claude Code socket. Do not submit tasks unless asked or to park on a long command (below).
- Leave `thread` out of any spec you submit: submit fills in your parent task's thread. Passing another thread fails with `thread_mismatch` without `--allow-other-thread`. On a remote executor, your parent's thread lives on the origin, so tasks you submit run detached and you cannot park on them with `waiting`.
- A Claude worker can receive a `HOMEBASED_MESSAGE` line between turns from `message send --worker`. Treat it as a prompt update from the orchestrator and note how you applied it in your report.
- Leave the working tree in the requested state; do not commit or push unless instructed.

## Long commands: submit and wait

Never wait in the foreground for a long command (GPU run, release build, benchmark, CI watch) and never detach with `&`, `nohup`, `setsid`, or background tools — ending your turn kills this process and its children. (Claude workers run with `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1`, removing `run_in_background` and killing timed-out foreground commands.)

Hand the command to homebased and park instead (no prompt permission needed):

1. Submit commands with `homebased --quiet task run --name "<goal>" -- <program> <args...>` (or a spec for an agent) or GPU jobs with `homebased --json resource job submit --job-id <uuid> --spec <file>` ([resource-queue.md](resource-queue.md)).
2. Report `waiting` on those task and job ids with notes for the next run, then exit 0 immediately:

```bash
homebased task report --outcome waiting --on <task-or-job-id> [--on <task-or-job-id> ...] \
  --summary "<what is running and why>" --notes-file - <<'NOTES'
<what each outcome of each task or job means, and the exact next steps for each>
NOTES
```

Name a GPU job by its job id directly — never hold a placeholder task `--after` the job.

Homebased sends `TASK_WAITING` to the orchestrator and holds a continuation task (`<name> (continued)`, same `cwd`, agent, model, `extra_args`, and parent thread) until every named task ends and every named job sends its final event (`JOB_SUCCEEDED`, `JOB_FAILED`, `JOB_CANCELLED`; `JOB_PREEMPTED` keeps waiting), regardless of outcome. A Codex continuation resumes the run's thread if known and receives only the block below; otherwise (and always for other agents) it starts a fresh session with the original prompt plus the block:

```text
--- homebased continuation ---
You are continuing task <your task id>. You reported waiting on task <id>, job <id>.
Those have now ended. Read each outcome with:
  homebased --json task show <task id>
  homebased task log <task id> --tail 200
  homebased --json resource job show <job id>
  then homebased task log <run task> --tail 200 for its last run
Your notes from before you stopped:
<your notes>
Continue the task from these notes. Do not redo completed work.
```

- **Notes are the continuation's only memory** besides the repository (limit 16 KiB). Write what is done/verified, what each outcome means, and exact next steps. Never write a `RESUME.md` or handoff file into the repository.
- **Limits:** 1–16 unique targets, each a local task submitted/running here or a job submitted from here (may queue elsewhere), with no dependency cycles. Max 20 runs per chain (`too_many_continuations` -> report `blocked`).
- **Waiting errors:** `unknown_dependency` (unknown id here), `waiting_target_unsupported` (`--on` named a GPU run task; use `input.job`), `waiting_remote_unsupported` (worker or target task is remote, or target job was submitted from another machine), `waiting_cycle` (target waits on you), `waiting_unsupported_workload` (non-agent or GPU run).
- **Last report wins.** If you report `waiting` then finish the work yourself, report `succeeded` or `failed` before exiting. Exiting non-zero after `waiting` ends `TASK_FAILED` with no continuation.

## Report when finished

Run exactly one after completing and verifying the work:

```bash
homebased task report --outcome succeeded --summary "<one paragraph: what changed, how it was verified>"
homebased task report --outcome failed --summary "<what failed, why, what you tried>"
homebased task report --outcome blocked --summary "<the exact decision or input you need>"
```

Always report. Exiting 0 without reporting (when the trailer is enabled) ends `TASK_FAILED` with `reason: "no_report"`.

- Omit `--id` (defaults to `HOMEBASED_TASK_ID`).
- Use `--summary-file <path>` or `-` for multi-line summaries (cap 4 KiB; put full detail in normal output, which goes to `output.log`).
- Writes SQLite directly — works even while the daemon is stopped or restarting.
- The orchestrator receives one exit event carrying all reports in order. Exit promptly after reporting.

## Reporting more than once

Reports append; the last outcome is final. If you report `blocked` and later resolve it, report `succeeded` or `failed`.

Add `--notify` only when the orchestrator must act before you exit (sends one best-effort `TASK_REPORTED` that steers into its running turn). Default to no `--notify`.

Limits: at most 20 reports per task (`too_many_reports`, exit 5). Reporting on a terminal task fails with `task_terminal` (exit 5).

## If `task report` fails

Print the error and your summary to normal output, then exit non-zero if failed or blocked. The orchestrator reads `output.log`.
