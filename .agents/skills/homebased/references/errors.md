# Errors and recovery

Errors go to stderr. With `--json`, they print one object:

```json
{"api_version":1,"error":{"code":"invalid_spec","message":"…","retryable":false,"input":{"pointer":"/thread","value":"nope"}}}
```

Exit codes: `0` success, `1` error, `2` usage (including bad spec or `--json` with `--quiet`), `3` not found, `4` permission, `5` conflict.

## Task, daemon, Fleet, T3, and thread errors

| `code` | Exit | Cause | Recovery |
| --- | --- | --- | --- |
| `daemon_unavailable` | 1, retry | Socket missing or refused | `homebased --json daemon status`. If down, start/restart ([setup.md](setup.md)). Running tasks survive. |
| `daemon_busy` | 1 | Internal actor call timed out (slow disk); operation may still finish | Check state (`task show`/`task list`) before repeating; local submit, `message send` (now or scheduled), and `thread report` auto-retry for ~90 s with the same identity (a persistent busy send/schedule fails as `message_delivery_failed` naming the `--message-id` to reuse). If it keeps happening, tell the user the daemon or its disk needs attention. |
| `daemon_already_running` | 5 | `daemon serve` while `daemon.lock` is held | Use the existing daemon. |
| `tasks_in_flight` | 5 | `daemon stop` or `uninstall` with queued/running tasks | Wait for events, or confirm with user before `--yes`. |
| `host_unit_home_mismatch` | 5 | `daemon uninstall` targets a different `--home` than installed unit | Match `--home`/`HOMEBASED_HOME` to `input.configured`, or reinstall for the desired home. |
| `unit_invalid` | 1 | Generated unit failed validation or existing unit unparseable | Run `homebased daemon install --dry-run` and report output. |
| `config_invalid` | 2 | Explicit config missing, unreadable, or invalid TOML | Fix reported path/setting; check `homebased --json config validate`. |
| `schema_too_new` | 1 | DB written by a newer build (`input.found` > `input.supported`) | Update homebased; never edit or delete the DB. |
| `invalid_spec` | 2 | Bad JSON, wrong `api_version`, unknown/cross-variant field, timeout <30m, blank prompt, forbidden Claude/OpenCode flags, invalid container mount, `mem_peak` over bar or without cgroup v2 | Fix field at `input.pointer`; run `homebased task schema`. |
| `invalid_cwd` | 2 | `cwd` missing, not a dir, or inaccessible on execution machine (`input.problem`) | Must be a host path; if container mount target, use `input.suggested_cwd` + `workload.workdir`. |
| `unknown_thread` | 2 | Spec `thread` matches no Claude session, Codex thread, Antigravity session, or Cursor session here | Omit `thread`, copy exact id, or check `input.suggestions`. Task ids are not threads. |
| `thread_mismatch` | 2 | Inside worker (`HOMEBASED_TASK_ID`), spec `thread` != parent task's thread | Omit `thread` or use `input.parent_thread`. Pass `--allow-other-thread` only when the events must go to another session. |
| `subagent_cannot_wait` | 2 | A Codex, Antigravity, or Cursor T3 subagent submitted a task or queue job, or ran `wait --long`, `t3 launch --child`, `thread watch`, or `message send --self`; T3 would report it done before any event arrives | Run short local commands in the turn; for GPU or long work, finish and ask the caller to launch a child thread (`homebased t3 launch --child`). |
| `agent_configuration` | 1 | Malformed inherited `OPENCODE_CONFIG_CONTENT` or extra-args conflict | Fix `OPENCODE_CONFIG_CONTENT` (keep secrets out of specs/logs) and retry. |
| `executable_missing` | 3 | Program missing or not executable (`HOMEBASED_<AGENT>` checked for agents) | Put on `PATH`, use absolute path, or export `HOMEBASED_CODEX`, `HOMEBASED_CLAUDE`, `HOMEBASED_GROK`, or `HOMEBASED_OPENCODE`. |
| `unknown_dependency` | 3 | `after` or `waiting --on` id not submitted through this daemon (`input.task`) | Use a task/job UUID submitted from this machine. |
| `dependency_failed` | 5 | `after` entry already ended without success (`input.task`, `input.dependency`, `input.outcome`) | Handle the dependency's result first, then resubmit after its replacement. |
| `task_not_found` | 3 | No task with that full UUID in checked Fleet scope | Check UUID; `task list` is local only. |
| `task_not_started` | 3 | Task is held, cancelled before start, or rejected | Check submission/cancel state; no log exists. |
| `task_unavailable` | 1, retry | Executor unreachable for detail/log | Restore executor connection and retry (`task show` may show cached origin state). |
| `cluster_lookup_incomplete` | 1, retry | Some Fleet peers failed to answer (`input.unchecked`) | Retry `task show`/`log`/`cancel` once peers answer; not proof of absence. |
| `output_pruned` | 3 | Retention pruned task dir (`input.pruned_at`) | Status, events, and reports remain in `task show`; output cannot be recovered. |
| `wait_target_not_found` | 3 | `wait` id is not a task, job, or watch of this machine (`input.id`) | Check full UUID and wait only on this session's local submissions. |
| `wait_unavailable` | 5 | `wait` cannot follow target (wrong thread/machine, detached, queue run, unconfirmed/refused job) | Wait only on tasks/jobs/watches owned by this session on this machine; pass job UUID, not run task UUID. |
| `wait_target_ambiguous` | 5 | `wait` id matches more than one of task/job/watch (`input.id`) | Wait on the other ids; inspect this one with `task show` or `resource job show`. |
| `summary_too_long` | 2 | Report summary >4 KiB | Shorten summary; put detail in normal output (`output.log`). |
| `too_many_reports` | 5 | Task already has 20 reports | Stop reporting; last outcome stands. |
| `task_terminal` | 5 | Report or mutate on an already-exited task | Resubmit if more work is needed. |
| `waiting_unsupported_workload` | 5 | `task report --outcome waiting` from non-agent or GPU queue run | Report `succeeded`, `failed`, or `blocked`. |
| `waiting_target_unsupported` | 5 | `--on` named a GPU run task (`input.task`, `input.job`) | Pass `--on <input.job>` instead. |
| `waiting_remote_unsupported` | 5 | Worker/target task is remote or target job submitted from another machine | Submit local tasks/jobs from this machine, or report `blocked`. |
| `waiting_cycle` | 5 | `--on` target waits on this worker directly or transitively | Remove cyclic target or finish and report. |
| `too_many_continuations` | 5 | Chain hit 20-run limit (`input.runs`) | Report `blocked` with remaining work. |
| `followup_unavailable` | 5 | Cannot resume task (`input.reason`: `unsupported_agent`, `session_not_saved`, `not_terminal`, `no_worker_thread`) | Only terminal Codex tasks with `worker_thread` or persisted Claude tasks can follow up; otherwise submit a new task pointing at `evidence`. |
| `followup_wrong_machine` | 2 | Not task's origin or execution machine | Run `task followup` on the origin or execution machine. |
| `resume_thread_busy` | 5 | Codex thread already being resumed or parked (`input.task`) | Wait for its event (or cancel its held continuation). |
| `worker_message_unavailable` | 5 | `message send --worker` target unavailable (`no_worker_thread` or `terminal`) | Wait until Claude worker is running; use `task followup` for finished workers. |
| `service_not_ready` | 1 | `service start` exited, failed spawn, timed out, or port busy (`input.reason`, `input.output_tail`) | Read tail, fix command/port/`--ready-line`/timeout, restart. |
| `service_not_found` | 3 | No local service with `input.service` | Check `homebased --json service list --ended --all-threads` on the starting machine. |
| `thread_not_found` | 3 | Reference matches no thread (or T3 thread has no session yet for `compact`) | Check ref or `--machine`; for chips pass `threadId` from `<t3_context>`. A machine that did not answer may still have it; retry once it is reachable. |
| `thread_lookup_incomplete` | 1, retry | `thread watch --children` missed reachable peers (`input.unanswered`); nothing saved | Retry when peers answer. |
| `thread_ref_ambiguous` | 5 | Reference/prefix matches multiple threads (`input.matches`) | Pass one candidate's `exact_reference`. |
| `thread_control_refused` | 5 | T3 refused interrupt/stop/answer (stale request, wrong answer count, or approval) | Answer a listed pending request (1 `--answer` per question); handle approvals in T3 Code. |
| `not_child_thread` | 5 | `thread report`/`detach` on a thread not launched with `t3 launch --child` or already detached | Use `homebased message send` to report; nothing to detach. |
| `thread_report_refused` | 5 | Child still has open work (`input.open`; `input.stopped` if `--stop-children` ran) | Wait for open work (or pass `--stop-children` when only children remain), then retry. |
| `thread_report_conflict` | 5 | Different report text while `undelivered` or in `same_run` (`input.reason`, `input.stage`) | Repeat original text for `undelivered`; use `message send` or report in a later turn for `same_run`. |
| `compact_unsupported_host` | 5 | `thread compact` or `--action compact` on non-T3 thread | Ask that session to run `/compact`, or watch with `--action notify`. |
| `read_unsupported_host` | 5 | `thread read` / `thread interrupt` on non-T3 thread (`input.host`) | Read its transcript on its machine, or cancel workers via `task cancel`. |
| `watch_not_found` | 3 | `thread unwatch` id not found on this machine | Check `homebased --json thread watches`. |
| `t3_project_not_found` | 3 | Project missing on target T3 (`input.projects`; `input.repository: true` if repo) | Use a listed project, or add `--clone-if-missing` for a repo. |
| `t3_worktree_base_missing` | 3 | `--worktree` base missing on target (`input.fetched`, `input.local.kind`) | `unpushed_branch`: push it and add `--from-origin`. `unpushed_commit`: push a branch at it and launch from that branch with `--from-origin`. `pushed`: add `--from-origin`. Otherwise fix the ref. |
| `t3_launch_refused` | 5 | Invalid launch or T3 refused (lists enabled providers when relevant) | Fix reported issue (e.g., `--provider` id) and retry. |
| `t3_project_refused` | 5 | `t3 project add`/`icon` refused (missing dir, not a project, bad icon) | Create/clone dir (`--clone-if-missing`), add project, or fix icon flags. |
| `t3_unavailable` | 1, retry | T3 not running or state temporarily unreadable | Start T3 or retry shortly. |
| `t3_incompatible` | 5 | T3 API or remote homebased too old | Run `homebased t3 check` or `homebased update` on that machine; retrying unchanged does not help. |
| `t3_launch_outcome_unknown` | 1, retry | Launch reply lost (`input.request_id`, `input.machine`) | Retry exact command with `--request-id <input.request_id>`. |
| `machine_not_found` | 3 | Unknown machine name or UUID | Check `homebased --json fleet machines`. |
| `machine_unavailable` | 1, retry | Peer has no reachable verified address | Check listener/network and run `fleet discover`, or use `wait_for_machine: true`. |
| `machine_identity_mismatch` | 5 | Address answered for another machine UUID | Refresh discovery; do not retry through that address. |
| `duplicate_machine_identity` | 5 | Two live daemons share one machine UUID | Give cloned host a fresh state dir. |
| `duplicate_machine_name` | 5 | Two live machines share one name | Set unique `fleet.machine_name`, restart, rediscover. |
| `cluster_protocol_incompatible` | 5 | Peer and local daemon share no compatible protocol/feature version | Update the older Homebased installation. |
| `submission_outcome_unknown` | 1, retry | Executor may have accepted (`input.request_id`, `input.task_id`) | Retry unchanged spec with the same `--request-id` (origin also resolves on its own within ~2m). |
| `submission_rejected` | 5 | Executor durably rejected this identity | Fix cause and submit with a new `--request-id`. |
| `submission_conflict` | 5 | `--request-id` reused with changed spec/`after`/`mem_peak` | Restore original content or use a new `--request-id`. |
| `remote_submission_unavailable` | 1, retry | Daemon cannot dispatch remote work now | Check Fleet config and executor, then retry. |
| `route_not_found` | 3 | Executor record has no origin route | Check ownership; do not guess destination thread. |
| `cluster_task_conflict` | 5 | Fleet disagrees on task owner | Resolve identity/ownership conflict before acting. |

## Direct-message errors

| `code` | Exit | Cause | Recovery |
| --- | --- | --- | --- |
| `agent_thread_not_found` | 3 | Receiver has no matching Claude, T3 Antigravity, or Codex session (or Codex `cwd`) | Check thread id or receiver `cwd` and retry. |
| `message_conflict` | 5 | `--message-id` reused with different content or destination | Reuse id only for original request; use new UUID for new message. |
| `message_delivery_failed` | 1, retry | Receiver could not complete T3, Claude socket, or `codex queue` delivery | Retry explicitly with the same `--message-id` and unchanged request. |
| `message_outcome_unknown` | 1, retry | Receiver may have delivered without returning receipt | Retry unchanged with same `--message-id` (may duplicate if receiver crashed before receipt). |
| `message_receiver_unavailable` | 1, retry | Receiver could not read local Claude, T3 Antigravity, or Codex session metadata | Check receiver session files/T3 state and retry. |
| `message_invalid` | 2 | Invalid message body (>16 KiB), UUID, or `cwd` | Fix reported value. |
| `message_to_self` | 2 | Destination equals source (`--task` targets origin thread, not worker) | Pick another target; use `--worker` for running Claude workers or `task followup` for finished ones. To remind yourself later, use `--self --at`/`--in`. |
| `scheduled_message_not_found` | 3 | `message cancel` names a UUID this daemon never scheduled | Run `homebased message scheduled --all` on the machine that scheduled it. |
| `scheduled_message_closed` | 5 | `message cancel` on a message already `sending`, `delivered`, or `failed` | Nothing to cancel; check `state` in the error input. |

## Queue errors

| `code` | Exit | Recovery |
| --- | --- | --- |
| `invalid_queue_input` | 2 | Fix full UUID, priority, resource name/label, step count, or CI argument. |
| `move_refused` | 2 | Pass one valid placement; check target existence, state, level, and whether CI job already left origin. |
| `job_not_found` | 3 | Check full job UUID and authority machine. |
| `resource_not_found` | 3 | Check `resource list` on target machine. |
| `attention_not_found` | 3 | Refresh `resource list`; never release a different Attention without re-checking the machine. |
| `class_not_offered` | 3 | No reachable eligible machine offers the CI class; check `ci slots`. |
| `job_terminal` | 5 | Read result; submit a new job only for new work. |
| `job_conflict` | 5 | Restore original spec for `--job-id`, or use a new UUID for a different job. |
| `operation_conflict` | 5 | Restore original flags for `--operation-id`, or use a new UUID. |
| `resource_conflict` | 5 | Use existing resource; names and device indices must be unique. |
| `preempt_refused` | 5 | Check `input.reason.kind` (`not_running`, `launching`, `preemption_pending`, `cancelling`, `ci`, `nothing_waiting`, `no_memory`). |
| `stale_run` | 5 | Refresh job/resource state; do not act on an old run. |
| `internal` | 1 | Keep error and state evidence; ask operator to inspect; never edit SQLite. |

## Pool errors

| `code` | Exit | Recovery |
| --- | --- | --- |
| `pools_not_configured` | 2 | Run `pool` commands on the coordinator (the daemon with `[pools]`). Do not add a `[pools]` section without the user. |
| `pool_deadline_too_close` | 2 | Lower `--kill-after` to the max named in the error, or ask user for a pool with a later `--deadline`. |
| `commit_unavailable` | 2 | Push the commit, or fix remote/credentials on the coordinator. |
| `submodules_not_requested` | 2 | Commit pins submodules; resubmit with `--submodules`, or vendor them. |
| `too_many_submodules` | 2 | More than 64 submodule commits or nesting deeper than 8; vendor some. |
| `bundle_too_large` | 2 | The job's shallow bundles, submodules included, exceed 2 GiB. |
| `pool_not_found` | 3 | Check `homebased --json pool list` on the coordinator. |
| `pool_exists` | 5 | Use the open pool, or release it first if misconfigured. |
| `class_offered` | 5 | A Fleet machine already offers that CI class; pick another pool name. |
| `pool_ended` | 5 | Pool is stopped, releasing, or released (error carries cloudlease code); ask user before creating a new one. |
| `join_refused` | 5 | Machine join mismatched coordinator request; cloudlease deletes it at boot grace. |

## Recovery notes

- **Socket down while tasks run:** Workers keep running independently (`daemon status` still reads `in_flight` from SQLite). Restart with `homebased daemon restart` (or `systemctl --user start homebased.service`); startup reconciles non-terminal tasks and delivers pending events.
- **Callback failed (`callback: "failed"`):** Terminal event delivery failed after permanent error or 3 attempts; text is in `<home>/callback-fallback.log` and failed sequences appear in `task show`'s `failed_events`. Process status is unaffected.
- **Claude Code session events missing after a Claude Code update:** Direct Claude socket delivery uses an internal socket protocol. If `task show` reports events sent but the session never receives them after a Claude update, tell the user (do not write to the socket yourself; diagnostic notes are in the module comment of `src/callback/claude_inbox.rs`).
