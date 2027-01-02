// Typed client for the daemon web API: reads plus the guarded queue controls. Each wire shape is
// one Effect schema, and its type derives from the schema. The shapes mirror the serde views in
// `src/daemon/api/views.rs` and the queue routes in `src/daemon/queue_api.rs`; keep both sides in
// step.

import { Schema } from 'effect';

/** Schema version this client is written against. */
export const API_VERSION = 1;

/** Every request uses the dashboard origin, so a slow answer means trouble. */
const REQUEST_TIMEOUT_MS = 5000;

const API_BASE = '/v1';

const ApiVersionSchema = Schema.Literal(API_VERSION);

/**
 * Task lifecycle, `TaskStatus` in the daemon: `held` waits on its origin for dependencies, and
 * `preempted` is a run stopped for higher-priority work whose queued job runs again later.
 */
const ProcessStatusSchema = Schema.Literal(
	'held',
	'queued',
	'running',
	'succeeded',
	'failed',
	'cancelled',
	'lost',
	'preempted'
);
export type ProcessStatus = typeof ProcessStatusSchema.Type;

/** Every status, in lifecycle order. */
export const PROCESS_STATUSES: readonly ProcessStatus[] = ProcessStatusSchema.literals;

/** Statuses of a task that can still change on its own. */
export const IN_FLIGHT_STATUSES: readonly ProcessStatus[] = ['held', 'queued', 'running'];

/** Narrow a URL or user supplied string to a known status. */
export function isProcessStatus(value: string): value is ProcessStatus {
	return (PROCESS_STATUSES as readonly string[]).includes(value);
}

/** Whether the worker can still change status on its own. */
export function isInFlight(status: ProcessStatus): boolean {
	return IN_FLIGHT_STATUSES.includes(status);
}

/** Agent CLI that runs the task. */
const AgentKindSchema = Schema.Literal('codex', 'claude', 'grok', 'opencode');
export type AgentKind = typeof AgentKindSchema.Type;

/** Callback delivery state. Outlives the process state. `held` is kept back for a sleeping thread. */
const CallbackStatusSchema = Schema.Literal(
	'pending',
	'sending',
	'waiting',
	'held',
	'sent',
	'failed'
);
export type CallbackStatus = typeof CallbackStatusSchema.Type;

/** Worker-authored outcome of one report. `waiting` parks an agent worker on other tasks. */
const ReportOutcomeSchema = Schema.Literal('succeeded', 'failed', 'blocked', 'waiting');
export type ReportOutcome = typeof ReportOutcomeSchema.Type;

/** Why the process ended, once known. Tagged by `kind` in JSON. */
const ExitReasonSchema = Schema.Union(
	Schema.Struct({ kind: Schema.Literal('exit'), code: Schema.Finite }),
	Schema.Struct({ kind: Schema.Literal('signal'), signal: Schema.Finite }),
	Schema.Struct({ kind: Schema.Literal('cancelled') }),
	Schema.Struct({ kind: Schema.Literal('spawn_failed'), message: Schema.String })
);
export type ExitReason = typeof ExitReasonSchema.Type;

/** Public workload view. Omits private prompt and extra-arg fields. */
const WorkloadSchema = Schema.Union(
	Schema.Struct({
		type: Schema.Literal('agent'),
		agent: AgentKindSchema,
		model: Schema.NullOr(Schema.String),
		/** Reasoning effort from the agent argv, when the caller set one. */
		reasoning: Schema.optional(Schema.NullOr(Schema.String))
	}),
	Schema.Struct({ type: Schema.Literal('task'), command: Schema.Array(Schema.String) }),
	Schema.Struct({
		type: Schema.Literal('container'),
		/** Image pinned by digest. */
		image: Schema.String,
		/** Argv head that replaces the image entrypoint, when set. */
		entrypoint: Schema.optional(Schema.Array(Schema.String)),
		/** Arguments after the image. */
		args: Schema.Array(Schema.String),
		/** "all" or device indices, when set. */
		gpus: Schema.optional(Schema.Union(Schema.Literal('all'), Schema.Array(Schema.Finite)))
	})
);
export type WorkloadView = typeof WorkloadSchema.Type;

/** Witness that a container task's container stopped and was removed. */
const ContainerExitEvidenceSchema = Schema.Union(
	Schema.Struct({ type: Schema.Literal('unconfirmed') }),
	Schema.Struct({ type: Schema.Literal('never_started') }),
	Schema.Struct({
		type: Schema.Literal('confirmed'),
		container_id: Schema.String,
		exit_code: Schema.Finite
	})
);
export type ContainerExitEvidence = typeof ContainerExitEvidenceSchema.Type;

/** Container that a container task owns, as the task layer saved it. */
const ContainerDetailSchema = Schema.Struct({
	/** Fixed container name. */
	name: Schema.String,
	image: Schema.String,
	/** Container ID, once the worker saved it. */
	container_id: Schema.optional(Schema.String),
	/** When a worker first saw the container start. */
	started_at: Schema.optional(Schema.String),
	/** Unconfirmed until the task ends. */
	exit_evidence: ContainerExitEvidenceSchema
});
export type ContainerDetail = typeof ContainerDetailSchema.Type;

/** Inactivity-reminder state for the check timeout. */
const CheckTimeoutStatusSchema = Schema.Literal('pending', 'sent');
export type CheckTimeoutStatus = typeof CheckTimeoutStatusSchema.Type;

/** `GET /v1/status`. */
const DaemonStatusSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	/** Crate version of the running daemon. */
	version: Schema.String,
	pid: Schema.Finite,
	/** Unix socket path the CLI talks to. */
	socket: Schema.String,
	/** Dashboard base URL, or null when the TCP listener is off. */
	web: Schema.NullOr(Schema.String),
	/** Queued plus running tasks. */
	in_flight: Schema.Finite
});
export type DaemonStatus = typeof DaemonStatusSchema.Type;

/** Fields every chain state carries: the chain id, this task's run number, and the run count. */
const ChainRunFields = {
	/** Task id of the chain's first run. */
	id: Schema.String,
	/** 1-based position of this task in the chain. */
	run: Schema.Finite,
	/** Runs the chain has so far, including a held continuation. */
	runs: Schema.Finite
};

/** One target a parked run waits on: a task, or a GPU queue job by its job id. */
const WaitTargetSchema = Schema.Union(
	Schema.Struct({ task: Schema.String }),
	Schema.Struct({ job: Schema.String })
);
export type WaitTarget = typeof WaitTargetSchema.Type;

/** A wait target as `task <id>` or `job <id>`. */
export function waitTargetLabel(target: WaitTarget): string {
	return 'task' in target ? `task ${target.task}` : `job ${target.job}`;
}

/**
 * Chain of an agent run that parked or continues parked work. `waiting` means the run in
 * `current` parked on the tasks and jobs in `on`, and `continuation` starts once they all ended.
 */
const ChainSchema = Schema.Union(
	Schema.Struct({ ...ChainRunFields, state: Schema.Literal('running'), current: Schema.String }),
	Schema.Struct({
		...ChainRunFields,
		state: Schema.Literal('waiting'),
		current: Schema.String,
		on: Schema.Array(WaitTargetSchema),
		continuation: Schema.String
	}),
	Schema.Struct({ ...ChainRunFields, state: Schema.Literal('ended'), outcome: Schema.String })
);
export type Chain = typeof ChainSchema.Type;

/** One row of `GET /v1/tasks`. */
const TaskSummarySchema = Schema.Struct({
	id: Schema.String,
	/** Submitted name. */
	name: Schema.String,
	status: ProcessStatusSchema,
	workload: WorkloadSchema,
	/** Submitting Codex thread or Claude Code session. */
	thread: Schema.String,
	/** Codex thread created by the task worker, when the worker printed one. */
	worker_thread: Schema.optional(Schema.String),
	cwd: Schema.String,
	/** Git worktree root that the executor found, when there is one. */
	project_root: Schema.optional(Schema.NullOr(Schema.String)),
	/** Machine that runs the submitting thread. Absent for a task that stays on one machine. */
	origin_machine: Schema.optional(Schema.String),
	/** Machine that runs the task. Present with `origin_machine`. */
	execution_machine: Schema.optional(Schema.String),
	/** Worker pid while running. */
	pid: Schema.NullOr(Schema.Finite),
	/** Terminal callback delivery, or null when this machine delivers none for the task. */
	callback: Schema.NullOr(CallbackStatusSchema),
	/** Output-inactivity timeout in seconds. */
	timeout_secs: Schema.Finite,
	/** Whether the inactivity reminder is pending or sent. */
	check_timeout: CheckTimeoutStatusSchema,
	exit_reason: Schema.NullOr(ExitReasonSchema),
	cancel_requested_at: Schema.NullOr(Schema.String),
	created_at: Schema.String,
	/** For a terminal task this is the finish time. */
	updated_at: Schema.String,
	/** Chain of a run of parked work. A parked run's own status reads `succeeded`. */
	chain: Schema.optional(ChainSchema)
});
export type TaskSummary = typeof TaskSummarySchema.Type;

/** Whether this task is the run that parked its chain, so its work is still waiting. */
export function isParked(task: TaskSummary): boolean {
	return task.chain?.state === 'waiting' && task.chain.current === task.id;
}

/** Where a browser opens one machine's dashboard. */
const MachineLocationSchema = Schema.Union(
	Schema.Struct({ type: Schema.Literal('local') }),
	/**
	 * A peer at its best-ranked address, when the daemon knows one, and the
	 * HTTPS URL of its dashboard when it sets `dashboard.https_url`.
	 */
	Schema.Struct({
		type: Schema.Literal('peer'),
		address: Schema.NullOr(Schema.String),
		dashboard_url: Schema.NullOr(Schema.String)
	})
);
export type MachineLocation = typeof MachineLocationSchema.Type;

/** Result of reading one machine for a fleet-wide view. */
const MachineReadSchema = Schema.Union(
	Schema.Struct({ state: Schema.Literal('online') }),
	Schema.Struct({ state: Schema.Literal('unavailable'), message: Schema.String })
);
export type MachineRead = typeof MachineReadSchema.Type;

/** One machine of `GET /v1/fleet/roster`, before any read. */
const ViewMachineSchema = Schema.Struct({
	machine: Schema.String,
	name: Schema.String,
	/** Homebased version of the daemon, from the last probe for a peer. */
	version: Schema.String,
	location: MachineLocationSchema
});
export type ViewMachine = typeof ViewMachineSchema.Type;

/** One machine of `GET /v1/fleet/tasks` or `GET /v1/fleet/queues` and how its read went. */
const FleetMachineSchema = Schema.Struct({ ...ViewMachineSchema.fields, read: MachineReadSchema });

/** A machine's read as the page shows it: `loading` until the machine first answers. */
export type MachineReadState = MachineRead | { readonly state: 'loading' };

/** One machine of a fleet view as the dashboard lists it. */
export type FleetMachine = ViewMachine & { readonly read: MachineReadState };

/** `GET /v1/fleet/roster`. The serving machine comes first. */
const RosterSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	machines: Schema.Array(ViewMachineSchema)
});
export type Roster = typeof RosterSchema.Type;

/** One task of `GET /v1/fleet/tasks` and the machine that runs it. */
const FleetTaskSchema = Schema.Struct({ machine: Schema.String, task: TaskSummarySchema });
export type FleetTask = typeof FleetTaskSchema.Type;

/** `GET /v1/fleet/tasks`. The serving machine comes first, and a `machine` query lists that one only. */
const FleetTaskListSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	machines: Schema.Array(FleetMachineSchema),
	/** Newest first. */
	tasks: Schema.Array(FleetTaskSchema),
	/** Whether the `limit` left out older tasks that pass the filter. */
	has_more: Schema.Boolean
});
export type FleetTaskList = typeof FleetTaskListSchema.Type;

/** `POST /v1/fleet/thread-titles`. */
const ThreadTitlesSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	titles: Schema.Array(
		Schema.Struct({
			machine: Schema.optional(Schema.String),
			thread: Schema.String,
			title: Schema.NullOr(Schema.String)
		})
	)
});

/** Directory entry kind from `GET /v1/files/{token}`. */
const FileEntryKindSchema = Schema.Literal('directory', 'file', 'symlink', 'other');
export type FileEntryKind = typeof FileEntryKindSchema.Type;

/** One entry in a directory listing. */
const FileEntrySchema = Schema.Struct({
	name: Schema.String,
	kind: FileEntryKindSchema,
	target_kind: Schema.optional(Schema.NullOr(FileEntryKindSchema)),
	token: Schema.String,
	content_path: Schema.optional(Schema.NullOr(Schema.String)),
	size: Schema.optional(Schema.NullOr(Schema.Finite)),
	modified: Schema.optional(Schema.NullOr(Schema.String))
});
export type FileEntry = typeof FileEntrySchema.Type;

/** `POST /v1/files/resolve`. */
const ResolvedPathSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	requested: Schema.String,
	resolved: Schema.optional(Schema.NullOr(Schema.String)),
	kind: FileEntryKindSchema,
	token: Schema.String,
	content_path: Schema.optional(Schema.NullOr(Schema.String)),
	size: Schema.optional(Schema.NullOr(Schema.Finite)),
	modified: Schema.optional(Schema.NullOr(Schema.String))
});
export type ResolvedPath = typeof ResolvedPathSchema.Type;

/** `GET /v1/files/{token}`. */
const DirectoryListingSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	path: Schema.String,
	token: Schema.String,
	parent: Schema.optional(Schema.NullOr(Schema.String)),
	entries: Schema.Array(FileEntrySchema)
});
export type DirectoryListing = typeof DirectoryListingSchema.Type;

/** `GET /v1/files/origin`. */
const ContentOriginSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	port: Schema.Finite,
	https_port: Schema.optional(Schema.NullOr(Schema.Finite))
});
export type ContentOrigin = typeof ContentOriginSchema.Type;

/** One append-only worker report. */
const TaskReportSchema = Schema.Struct({
	/** 1-based sequence. */
	seq: Schema.Finite,
	outcome: ReportOutcomeSchema,
	summary: Schema.String,
	reported_at: Schema.String,
	/** When an interim `--notify` send succeeded. */
	notified_at: Schema.optional(Schema.NullOr(Schema.String))
});
export type TaskReport = typeof TaskReportSchema.Type;

/**
 * Callback event already sent, or the one that will be sent. Rendered as JSON,
 * so only the discriminating `event` name is typed.
 */
const TaskEventSchema = Schema.Record({ key: Schema.String, value: Schema.Unknown }).pipe(
	Schema.filter(
		(value): value is Record<string, unknown> & { event: string } => typeof value.event === 'string'
	)
);
export type TaskEvent = typeof TaskEventSchema.Type;

/** `GET /v1/tasks/{id}`: the list fields plus everything on disk. */
const TaskDetailSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	...TaskSummarySchema.fields,
	reports: Schema.Array(TaskReportSchema),
	/** Combined stdout and stderr of the child. Absent until the task launches. */
	output_log: Schema.optional(Schema.String),
	/** Task directory. Absent until the task launches. */
	evidence: Schema.optional(Schema.String),
	/** When retention removed the task directory and its log. Absent while kept. */
	output_pruned_at: Schema.optional(Schema.String),
	last_event: Schema.NullOr(TaskEventSchema),
	/** Container and its witness. Present only for container tasks. */
	container: Schema.optional(ContainerDetailSchema)
});
export type TaskDetail = typeof TaskDetailSchema.Type;

/**
 * `GET /v1/tasks/{id}` for a task this machine knows only by its route, such
 * as one another machine holds until this one accepts it. Detail and log stay
 * on the machine that has them.
 */
const TaskRouteSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	id: Schema.String,
	/** Null when the route cannot vouch for one, such as a rejected submit. */
	status: Schema.NullOr(ProcessStatusSchema),
	availability: Schema.Literal('detail_unavailable', 'executor_unavailable', 'rejected'),
	origin_machine: Schema.optional(Schema.String),
	execution_machine: Schema.optional(Schema.String),
	/** Machine whose record answered. */
	found_on: Schema.optional(Schema.String),
	last_update: Schema.optional(Schema.String),
	submission: Schema.optional(Schema.Struct({ type: Schema.String })),
	/** Why the executor rejected the task, when it did. */
	reason: Schema.optional(Schema.String)
});
export type TaskRoute = typeof TaskRouteSchema.Type;

/**
 * Whether the executor rejected the task. A machine that knows only the
 * rejected identity reports `detail_unavailable`, so the submission decides.
 */
export function isRejectedRoute(route: TaskRoute): boolean {
	return route.availability === 'rejected' || route.submission?.type === 'rejected';
}

/** Either answer of `GET /v1/tasks/{id}`. */
const TaskRecordSchema = Schema.Union(TaskDetailSchema, TaskRouteSchema);
export type TaskRecord = typeof TaskRecordSchema.Type;

/** Whether the record carries the task's own fields rather than only its route. */
export function isTaskDetail(record: TaskRecord): record is TaskDetail {
	return 'name' in record;
}

/** `GET /v1/tasks/{id}/log`. */
const LogTailSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	id: Schema.String,
	/** Log text. Empty while the child has written nothing. */
	log: Schema.String,
	/** Whether earlier lines were dropped. */
	truncated: Schema.Boolean
});
export type LogTail = typeof LogTailSchema.Type;

/** Serving level of a queued job. */
const PrioritySchema = Schema.Literal('high', 'medium', 'low');
export type Priority = typeof PrioritySchema.Type;

/**
 * How a running job gives up its resource to higher-priority work. `wait` comes from specs for
 * earlier releases and stops like `restart`; `restart_within` is ignored.
 */
const PreemptionSchema = Schema.Struct({
	mode: Schema.Literal('restart', 'yield', 'wait'),
	restart_within: Schema.optional(Schema.String),
	/** Keeps the resource once the run is 30 minutes old; older daemons send none. */
	hold: Schema.optional(Schema.Boolean)
});
export type Preemption = typeof PreemptionSchema.Type;

/** Resources a job may run on: any free one, or one pinned resource by ID. */
const JobTargetSchema = Schema.Union(
	Schema.Struct({ type: Schema.Literal('any') }),
	Schema.Struct({ type: Schema.Literal('pinned'), resource: Schema.String })
);
export type JobTarget = typeof JobTargetSchema.Type;

/** Where a job is in its life. */
const JobStateSchema = Schema.Union(
	Schema.Struct({
		state: Schema.Literal('queued'),
		/** The next run resumes the step from a checkpoint. */
		resume: Schema.Boolean
	}),
	Schema.Struct({ state: Schema.Literal('active'), resource: Schema.String }),
	Schema.Struct({ state: Schema.Literal('succeeded', 'cancelled') }),
	Schema.Struct({ state: Schema.Literal('failed'), run: Schema.String })
);
export type JobState = typeof JobStateSchema.Type;

/** Why the queue asked an active run to stop. */
const StopCauseSchema = Schema.Literal('yield', 'restart', 'user_cancel');
export type StopCause = typeof StopCauseSchema.Type;

/**
 * Why cleanup after a run could not finish. `processes` carries the cleanup module's own failure,
 * tagged by `kind`.
 */
const CleanupFailureSchema = Schema.Union(
	Schema.Struct({ kind: Schema.Literal('process_group_unconfirmed', 'container_unconfirmed') }),
	Schema.Struct({
		kind: Schema.Literal('processes'),
		failure: Schema.Struct(
			{ kind: Schema.String },
			Schema.Record({ key: Schema.String, value: Schema.Unknown })
		)
	})
);
export type CleanupFailure = typeof CleanupFailureSchema.Type;

/** Lifecycle of a resource's active run. */
const RunPhaseSchema = Schema.Union(
	Schema.Struct({ phase: Schema.Literal('launching'), reserved_at: Schema.String }),
	Schema.Struct({ phase: Schema.Literal('executing'), started_at: Schema.String }),
	Schema.Struct({
		phase: Schema.Literal('stopping'),
		started_at: Schema.NullOr(Schema.String),
		cause: StopCauseSchema,
		requested_at: Schema.String
	}),
	Schema.Struct({ phase: Schema.Literal('cleaning'), attempt: Schema.Finite }),
	Schema.Struct({
		phase: Schema.Literal('attention'),
		id: Schema.String,
		failure: CleanupFailureSchema
	})
);
export type RunPhase = typeof RunPhaseSchema.Type;

/** The one run a resource holds. */
const ActiveRunSchema = Schema.Struct({
	resource: Schema.String,
	job: Schema.String,
	/** Run task, an ordinary task with its own page and logs. */
	task: Schema.String,
	run_number: Schema.Finite,
	/** 0-based step index. */
	step: Schema.Finite,
	/** Whether the run resumes its step from a checkpoint. */
	resume: Schema.Boolean,
	phase: RunPhaseSchema
});
export type ActiveRun = typeof ActiveRunSchema.Type;

/** One exclusive lane, normally one GPU. */
const ResourceSchema = Schema.Struct({
	id: Schema.String,
	name: Schema.String,
	/** GPU index exported to runs, if any. */
	device: Schema.NullOr(Schema.Finite),
	/** Display nickname; specs and commands keep using `name`. Absent from older peers. */
	label: Schema.optional(Schema.NullOr(Schema.String))
});
export type Resource = typeof ResourceSchema.Type;

/** One row of `GET /v1/resources`. */
const ResourceRecordSchema = Schema.Struct({
	machine: Schema.String,
	resource: ResourceSchema,
	/** Null while idle. */
	run: Schema.NullOr(ActiveRunSchema)
});
export type ResourceRecord = typeof ResourceRecordSchema.Type;

/** `GET /v1/resources`. */
const ResourceListSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	machine: Schema.String,
	/** By name. */
	resources: Schema.Array(ResourceRecordSchema)
});
export type ResourceList = typeof ResourceListSchema.Type;

/** Workload of one job step, as accepted. Only the fields the dashboard shows are typed. */
const StepViewSchema = Schema.Union(
	Schema.Struct({ type: Schema.Literal('task'), command: Schema.Array(Schema.String) }),
	Schema.Struct({
		type: Schema.Literal('container'),
		image: Schema.String,
		args: Schema.optional(Schema.Array(Schema.String))
	})
);
export type StepView = typeof StepViewSchema.Type;

/** The accepted job spec fields the dashboard shows. */
const JobSpecViewSchema = Schema.Struct({
	name: Schema.String,
	cwd: Schema.String,
	thread: Schema.String,
	preempt: PreemptionSchema,
	/** Resource name or ID the submitter pinned, if any. */
	resource: Schema.optional(Schema.NullOr(Schema.String)),
	steps: Schema.Array(StepViewSchema),
	/** Present for a CI job, which is never preempted; only its presence is read. */
	ci: Schema.optional(Schema.NullOr(Schema.Unknown))
});
export type JobSpecView = typeof JobSpecViewSchema.Type;

/** One job of `GET /v1/resource/jobs`, and the head of a job detail. */
const JobRecordSchema = Schema.Struct({
	id: Schema.String,
	/** Machine whose queue holds the job. */
	machine: Schema.String,
	/** Machine that submitted it. */
	origin: Schema.String,
	spec: JobSpecViewSchema,
	target: JobTargetSchema,
	priority: PrioritySchema,
	/** 1-based position within the level; null once terminal. */
	position: Schema.NullOr(Schema.Finite),
	state: JobStateSchema,
	/** 0-based step the job is at: the step its next or current run executes, or the step it ended on. */
	step: Schema.Finite,
	/** Runs started so far. */
	runs: Schema.Finite,
	created_at: Schema.String,
	updated_at: Schema.String
});
export type JobRecord = typeof JobRecordSchema.Type;

/** A GPU lease guard trip: the run held no CUDA context past the threshold. */
const LeaseIdleTripSchema = Schema.Struct({
	attempt: Schema.String,
	gpu_uuid: Schema.String,
	idle_since: Schema.String,
	tripped_at: Schema.String,
	idle_after_secs: Schema.Number,
	action: Schema.Literal('yield', 'restart', 'cancel'),
	trip: Schema.Number,
	escalated_at: Schema.optional(Schema.String)
});
export type LeaseIdleTrip = typeof LeaseIdleTripSchema.Type;

/** A job's latest lease guard trip and any pending yield request. */
const JobLeaseNoteSchema = Schema.Struct({
	lease_idle: Schema.optional(LeaseIdleTripSchema),
	yield_requested_at: Schema.optional(Schema.String)
});
export type JobLeaseNote = typeof JobLeaseNoteSchema.Type;

/** One-line label of a lease guard trip. */
export function leaseIdleLabel(trip: LeaseIdleTrip): string {
	if (trip.escalated_at) return 'lease idle: cancelled, yield ignored';
	const done = { yield: 'yielded', restart: 'requeued', cancel: 'cancelled' }[trip.action];
	return `lease idle: no CUDA context, ${done}`;
}

/** One machine's resources and jobs in `GET /v1/fleet/queues`, read together. */
const MachineQueueSchema = Schema.Struct({
	machine: Schema.String,
	/** By name. */
	resources: Schema.Array(ResourceRecordSchema),
	/** Serving order. */
	jobs: Schema.Array(JobRecordSchema),
	/** Lease guard trips and pending yields by job id; older daemons send none. */
	lease_notes: Schema.optionalWith(
		Schema.Record({ key: Schema.String, value: JobLeaseNoteSchema }),
		{
			default: () => ({})
		}
	)
});
export type MachineQueue = typeof MachineQueueSchema.Type;

/** `GET /v1/fleet/queues`. The serving machine comes first, and a `machine` query lists that one only. */
const FleetQueuesSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	machines: Schema.Array(FleetMachineSchema),
	/** One per machine that answered, in `machines` order. */
	queues: Schema.Array(MachineQueueSchema)
});
export type FleetQueues = typeof FleetQueuesSchema.Type;

/** Attributable cleanup result after a run: `Ok` or the failure. */
const CleanupResultSchema = Schema.Union(
	Schema.Struct({ Ok: Schema.Null }),
	Schema.Struct({ Err: CleanupFailureSchema })
);
export type CleanupResult = typeof CleanupResultSchema.Type;

/** One attempt of one step. */
const JobRunSchema = Schema.Struct({
	task: Schema.String,
	run_number: Schema.Finite,
	step: Schema.Finite,
	status: ProcessStatusSchema,
	/** Present once the run task ended. */
	outcome: Schema.NullOr(ProcessStatusSchema),
	/** Unknown for runs stored before resource history was kept. */
	resource: Schema.NullOr(Schema.String),
	stop_cause: Schema.NullOr(StopCauseSchema),
	/** Present once cleanup finished. */
	cleanup: Schema.NullOr(CleanupResultSchema)
});
export type JobRun = typeof JobRunSchema.Type;

/** One stored job event. Rendered as data, so only its kind and time are typed. */
const JobEventViewSchema = Schema.Struct(
	{ seq: Schema.Finite, event: Schema.String, at: Schema.String },
	Schema.Record({ key: Schema.String, value: Schema.Unknown })
);
export type JobEventView = typeof JobEventViewSchema.Type;

/** `GET /v1/resource/jobs/{job}`. */
const JobDetailSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	job: JobRecordSchema,
	active_run: Schema.NullOr(ActiveRunSchema),
	/** Every attempt, oldest first. */
	runs: Schema.Array(JobRunSchema),
	last_stop_cause: Schema.NullOr(StopCauseSchema),
	events: Schema.Array(JobEventViewSchema),
	/** Every lease guard trip, oldest first; older daemons send none. */
	lease_idle: Schema.optionalWith(Schema.Array(LeaseIdleTripSchema), { default: () => [] })
});
export type JobDetail = typeof JobDetailSchema.Type;

/** Where a move puts a job; `priority: null` keeps its current level. */
export type Placement =
	| { type: 'edge'; priority: Priority | null; end: 'front' | 'back' }
	| { type: 'relative'; target: string; side: 'before' | 'after'; expect: Priority | null };

/** `POST /v1/resource/jobs/{job}/move`. */
const MoveResultSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	job: Schema.String,
	priority: PrioritySchema,
	position: Schema.Finite
});
export type MoveResult = typeof MoveResultSchema.Type;

/** `POST /v1/resource/jobs/{job}/preempt`. */
const PreemptResultSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	job: Schema.String,
	/** Resource the killed run frees. */
	resource: Schema.String,
	task: Schema.String,
	priority: PrioritySchema,
	/** Its position at its level afterwards: the front. */
	position: Schema.Finite
});
export type PreemptResult = typeof PreemptResultSchema.Type;

/** `POST /v1/resource/jobs/{job}/cancel`. */
const CancelResultSchema = Schema.Union(
	Schema.Struct({ api_version: ApiVersionSchema, result: Schema.Literal('cancelled') }),
	Schema.Struct({
		api_version: ApiVersionSchema,
		result: Schema.Literal('stopping'),
		resource: Schema.String,
		task: Schema.String
	}),
	Schema.Struct({
		api_version: ApiVersionSchema,
		result: Schema.Literal('already_terminal'),
		state: Schema.String
	})
);
export type CancelResult = typeof CancelResultSchema.Type;

/**
 * `POST /v1/tasks/{id}/cancel`: the task's status when this machine runs it, or a saved
 * cancellation intent that the daemon delivers to the machine that does.
 */
const TaskCancelResultSchema = Schema.Union(
	Schema.Struct({ api_version: ApiVersionSchema, id: Schema.String, status: ProcessStatusSchema }),
	Schema.Struct({
		api_version: ApiVersionSchema,
		id: Schema.String,
		execution_machine: Schema.String,
		delivery: Schema.Struct({ state: Schema.Literal('pending', 'delivered') })
	})
);
export type TaskCancelResult = typeof TaskCancelResultSchema.Type;

/** `POST /v1/resource/release`. */
const ReleaseResultSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	resource: Schema.String,
	attention: Schema.String
});
export type ReleaseResult = typeof ReleaseResultSchema.Type;

/** `POST /v1/resource/label`: the relabeled resource. */
const LabelResultSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	...ResourceRecordSchema.fields
});
export type LabelResult = typeof LabelResultSchema.Type;

const ThreadPullRequestSchema = Schema.Struct({
	number: Schema.Number,
	url: Schema.String,
	state: Schema.NullOr(Schema.String)
});

/** What T3 records about a thread beyond its title. Every field may be missing. */
const ThreadDetailsSchema = Schema.Struct({
	project: Schema.NullOr(Schema.String),
	workspace: Schema.NullOr(Schema.String),
	branch: Schema.NullOr(Schema.String),
	model: Schema.NullOr(Schema.String),
	effort: Schema.NullOr(Schema.String),
	parent_title: Schema.NullOr(Schema.String),
	pull_request: Schema.NullOr(ThreadPullRequestSchema),
	created_at: Schema.NullOr(Schema.String)
});
export type ThreadDetails = typeof ThreadDetailsSchema.Type;

/** One open T3 thread and the size of its context. */
const ContextThreadSchema = Schema.Struct({
	provider: Schema.Literal('claude', 'codex', 'antigravity', 'cursor'),
	/** Claude Code session id, Codex thread id, Antigravity conversation id, or Cursor session id. */
	session: Schema.String,
	t3_thread: Schema.String,
	title: Schema.String,
	settled: Schema.Boolean,
	tokens: Schema.Number,
	tokens_estimated: Schema.Boolean,
	/** Model context window, when the provider records one. */
	context_window: Schema.NullOr(Schema.Number),
	last_active: Schema.String,
	cache_warm: Schema.NullOr(Schema.Boolean),
	details: ThreadDetailsSchema
});
export type ContextThread = typeof ContextThreadSchema.Type;

const ContextThreadsSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	min_tokens: Schema.Number,
	threads: Schema.Array(ContextThreadSchema)
});
export type ContextThreads = typeof ContextThreadsSchema.Type;

const CompactResultSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	outcome: Schema.Literal('started', 'queued', 'not_found', 'refused', 'unavailable'),
	detail: Schema.optional(Schema.String)
});
export type CompactResult = typeof CompactResultSchema.Type;

/** Token counts and cost shared by every usage grouping. */
const UsageTotalsFields = {
	input_tokens: Schema.Number,
	output_tokens: Schema.Number,
	cache_read_tokens: Schema.Number,
	cache_write_tokens: Schema.Number,
	cost_usd: Schema.Number
};

/** Sum over the grouped tasks; `partial_tasks` counts tasks whose output and cost are lower bounds. */
const UsageTotalsSchema = Schema.Struct({
	tasks: Schema.Number,
	partial_tasks: Schema.Number,
	...UsageTotalsFields
});
export type UsageTotals = typeof UsageTotalsSchema.Type;

/** One row of a usage grouping: a model, a local day, or a thread. */
const UsageGroupSchema = Schema.Struct({
	key: Schema.String,
	tasks: Schema.Number,
	partial_tasks: Schema.Number,
	...UsageTotalsFields
});
export type UsageGroup = typeof UsageGroupSchema.Type;

const ModelUsageSchema = Schema.Struct({
	model: Schema.String,
	...UsageTotalsFields
});
export type ModelUsage = typeof ModelUsageSchema.Type;

const TaskUsageSchema = Schema.Struct({
	/** False when the worker stopped before Claude Code wrote its final accounting. */
	complete: Schema.Boolean,
	turns: Schema.Number,
	...UsageTotalsFields,
	models: Schema.Array(ModelUsageSchema)
});
export type TaskUsage = typeof TaskUsageSchema.Type;

const UsageTaskSchema = Schema.Struct({
	task: Schema.String,
	name: Schema.String,
	thread: Schema.String,
	cwd: Schema.String,
	evidence: Schema.String,
	status: ProcessStatusSchema,
	created_at: Schema.String,
	usage: TaskUsageSchema
});
export type UsageTask = typeof UsageTaskSchema.Type;

/** `GET /v1/usage`: finished Claude worker tasks since a time, costliest first. */
const UsageReportSchema = Schema.Struct({
	api_version: ApiVersionSchema,
	since: Schema.String,
	totals: UsageTotalsSchema,
	by_model: Schema.Array(UsageGroupSchema),
	by_day: Schema.Array(UsageGroupSchema),
	by_thread: Schema.Array(UsageGroupSchema),
	tasks: Schema.Array(UsageTaskSchema)
});
export type UsageReport = typeof UsageReportSchema.Type;

/** Error envelope body: `{ error: { ... } }`. */
export interface ApiErrorBody {
	code: string;
	message: string;
	retryable: boolean;
	input: unknown;
}

const ErrorEnvelopeSchema = Schema.Struct({
	error: Schema.Struct({
		code: Schema.optional(Schema.String),
		message: Schema.optional(Schema.String),
		retryable: Schema.optional(Schema.Boolean),
		input: Schema.optional(Schema.Unknown)
	})
});

/** A daemon error envelope, or a transport failure shaped like one. */
export class ApiError extends Error {
	readonly code: string;
	readonly retryable: boolean;
	readonly input: unknown;
	/** HTTP status, or null when the request never reached the daemon. */
	readonly httpStatus: number | null;

	constructor(body: ApiErrorBody, httpStatus: number | null) {
		super(body.message);
		this.name = 'ApiError';
		this.code = body.code;
		this.retryable = body.retryable;
		this.input = body.input;
		this.httpStatus = httpStatus;
	}

	/** Whether the daemon answered at all. Drives the socket up/down marker. */
	get reachable(): boolean {
		return this.httpStatus !== null;
	}

	/** The request never produced an envelope: no listener, abort, or timeout. */
	static unreachable(cause: unknown): ApiError {
		return new ApiError(
			{
				code: 'daemon_unavailable',
				message: `daemon unreachable: ${describeCause(cause)}`,
				retryable: true,
				input: {}
			},
			null
		);
	}
}

/** Coerce a caught value into an `ApiError`. */
export function asApiError(cause: unknown): ApiError {
	return cause instanceof ApiError ? cause : ApiError.unreachable(cause);
}

/** `GET /v1/status`. */
export function fetchStatus(): Promise<DaemonStatus> {
	return getJson('/status', DaemonStatusSchema);
}

/** Query naming the machine whose queue a request reads or changes; omitted for this machine. */
function machineQuery(machine: string | null | undefined): string {
	return machine ? `?${new URLSearchParams({ machine })}` : '';
}

/** `GET /v1/resources`: one machine's resources and the run each holds. */
export function fetchResources(machine?: string | null): Promise<ResourceList> {
	return getJson(`/resources${machineQuery(machine)}`, ResourceListSchema);
}

/** `GET /v1/fleet/roster`: this machine and every known peer, without reading any of them. */
export function fetchRoster(): Promise<Roster> {
	return getJson('/fleet/roster', RosterSchema);
}

/** `GET /v1/fleet/queues?machine=`: one machine's resources and queue. */
export function fetchFleetQueues(machine: string): Promise<FleetQueues> {
	return getJson(`/fleet/queues?machine=${encodeURIComponent(machine)}`, FleetQueuesSchema);
}

/** `GET /v1/resource/jobs/{job}`, from the job's saved authority unless a machine is given. */
export function fetchJob(id: string, machine?: string | null): Promise<JobDetail> {
	return getJson(
		`/resource/jobs/${encodeURIComponent(id)}${machineQuery(machine)}`,
		JobDetailSchema
	);
}

/**
 * `POST /v1/resource/jobs/{job}/move`. The operation ID makes a retry of the same request return
 * the stored result instead of moving twice.
 */
export function moveJob(
	id: string,
	machine: string,
	operationId: string,
	placement: Placement
): Promise<MoveResult> {
	return postJson(
		`/resource/jobs/${encodeURIComponent(id)}/move${machineQuery(machine)}`,
		{ operation_id: operationId, placement },
		MoveResultSchema
	);
}

/** `POST /v1/resource/jobs/{job}/cancel`. */
export function cancelJob(id: string, machine: string, operationId: string): Promise<CancelResult> {
	return postJson(
		`/resource/jobs/${encodeURIComponent(id)}/cancel${machineQuery(machine)}`,
		{ operation_id: operationId },
		CancelResultSchema
	);
}

/**
 * `POST /v1/resource/jobs/{job}/preempt`. Kills the running job's run, whatever its preempt mode,
 * and requeues it at the front of its level; a run already asked to yield keeps yielding at its
 * checkpoint instead. The daemon refuses unless a waiting job of a higher level can start on the
 * freed resource, or while another run is stopping for higher-priority work.
 */
export function preemptJob(
	id: string,
	machine: string,
	operationId: string
): Promise<PreemptResult> {
	return postJson(
		`/resource/jobs/${encodeURIComponent(id)}/preempt${machineQuery(machine)}`,
		{ operation_id: operationId },
		PreemptResultSchema
	);
}

/**
 * `POST /v1/tasks/{id}/cancel`. Repeating it is safe: a cancelled task stays cancelled and a
 * saved intent is returned again.
 */
export function cancelTask(id: string): Promise<TaskCancelResult> {
	return postJson(`/tasks/${encodeURIComponent(id)}/cancel`, {}, TaskCancelResultSchema);
}

/** `POST /v1/resource/release`: leave one exact `Attention`, never a later one. */
export function releaseAttention(
	attention: string,
	machine: string,
	operationId: string
): Promise<ReleaseResult> {
	return postJson(
		`/resource/release${machineQuery(machine)}`,
		{ operation_id: operationId, attention },
		ReleaseResultSchema
	);
}

/** `POST /v1/resource/label`: set a resource's nickname, or clear it with null. */
export function setResourceLabel(
	resource: string,
	machine: string,
	label: string | null
): Promise<LabelResult> {
	return postJson(
		`/resource/label${machineQuery(machine)}`,
		{ resource, label },
		LabelResultSchema
	);
}

/**
 * `GET /v1/threads`: open T3 Claude and Codex threads with a large context, largest first. `all`
 * lists every open thread, and `include` adds those sessions at any size.
 */
export function fetchContextThreads(
	options: { all?: boolean; include?: readonly string[] } = {}
): Promise<ContextThreads> {
	const query = new URLSearchParams();
	if (options.all) query.set('all', 'true');
	if (options.include?.length) query.set('include', options.include.join(','));
	const search = query.size > 0 ? `?${query}` : '';
	return getJson(`/threads${search}`, ContextThreadsSchema);
}

/** `GET /v1/usage`: Claude token use and cost of finished tasks since `since`, optionally of one thread. */
export function fetchUsage(since: Date, thread?: string): Promise<UsageReport> {
	const query = new URLSearchParams({ since: since.toISOString() });
	if (thread) query.set('thread', thread);
	return getJson(`/usage?${query}`, UsageReportSchema);
}

/**
 * `POST /v1/threads/{session}/compact` for a Claude session or Codex thread. A repeat in the same
 * idle period or turn reuses T3's command id, so a double click compacts once. A thread running a
 * turn answers `queued`: T3 compacts it once that turn ends.
 */
export function compactThread(session: string): Promise<CompactResult> {
	return postJson(`/threads/${encodeURIComponent(session)}/compact`, {}, CompactResultSchema);
}

/** Filter for `GET /v1/fleet/tasks`. */
export interface TaskQuery {
	statuses?: readonly ProcessStatus[];
	thread?: string | null;
	/** Keep only the newest this many tasks. */
	limit?: number;
}

/**
 * `GET /v1/fleet/tasks?machine=`: the tasks one machine holds, including the origin records of
 * tasks it sent to a peer.
 */
export function fetchFleetTasks(machine: string, query: TaskQuery = {}): Promise<FleetTaskList> {
	const params = new URLSearchParams({ machine });
	if (query.statuses?.length) params.set('status', query.statuses.join(','));
	if (query.thread) params.set('thread', query.thread);
	if (query.limit !== undefined) params.set('limit', String(query.limit));
	return getJson(`/fleet/tasks?${params}`, FleetTaskListSchema);
}

/**
 * Dashboard URL of a task that runs on a peer. Task detail and logs stay on the
 * executor, so the link opens the peer's own dashboard.
 */
export function peerTaskHref(machine: FleetMachine | undefined, id: string): string | null {
	const base = machine && peerDashboardBase(machine);
	return base ? `${base}/tasks/${encodeURIComponent(id)}` : null;
}

/** Queue page on a peer's own dashboard, or null for this machine or a peer without an address. */
export function peerQueueHref(machine: FleetMachine): string | null {
	const base = peerDashboardBase(machine);
	return base ? `${base}/queue` : null;
}

/**
 * Origin of a peer's dashboard. An https page links the peer's HTTPS proxy,
 * because browsers upgrade or block a plain-HTTP link from a secure page and
 * the daemon itself never speaks TLS.
 */
function peerDashboardBase(machine: FleetMachine): string | null {
	const { location } = machine;
	if (location.type !== 'peer') return null;
	const secure = window.location.protocol === 'https:';
	const base =
		(secure ? location.dashboard_url : null) ?? location.address ?? location.dashboard_url;
	return base ? base.replace(/\/+$/, '') : null;
}

/** One thread and the machine that runs it. */
export interface ThreadRef {
	/** Machine that runs the thread. Omitted for the machine that serves the dashboard. */
	machine?: string;
	thread: string;
}

/** Title of one requested thread, or null when no store names it. */
export interface ThreadTitle extends ThreadRef {
	title: string | null;
}

/** Submitting thread of a fleet task and the machine that runs it. */
export function taskThread(entry: FleetTask): ThreadRef {
	return { machine: entry.task.origin_machine ?? entry.machine, thread: entry.task.thread };
}

/** Most threads one title read may name. */
export const MAX_THREAD_TITLES = 200;

/**
 * `POST /v1/fleet/thread-titles`: T3 Code title, else the agent's own title, read
 * on the machine that runs each thread.
 */
export async function fetchThreadTitles(
	threads: readonly ThreadRef[]
): Promise<readonly ThreadTitle[]> {
	const body = await postJson('/fleet/thread-titles', { threads }, ThreadTitlesSchema);
	return body.titles;
}

/** `GET /v1/tasks/{id}`. */
export function fetchTask(id: string): Promise<TaskRecord> {
	return getJson(`/tasks/${encodeURIComponent(id)}`, TaskRecordSchema);
}

/** `GET /v1/tasks/{id}/log?tail=N`. */
export function fetchLogTail(id: string, tail: number): Promise<LogTail> {
	return getJson(`/tasks/${encodeURIComponent(id)}/log?tail=${tail}`, LogTailSchema);
}

/** Read the log after the detail so the last poll includes the end of the output */
export async function fetchTaskWithLog(
	id: string,
	lines: number
): Promise<{ task: TaskRecord; logTail: LogTail | null }> {
	const task = await fetchTask(id);
	if (!isTaskDetail(task) || task.output_log === undefined || task.output_pruned_at !== undefined) {
		return { task, logTail: null };
	}
	try {
		return { task, logTail: await fetchLogTail(id, lines) };
	} catch (cause) {
		// retention may have removed the log since the detail read
		if (asApiError(cause).code === 'output_pruned') {
			return { task: await fetchTask(id), logTail: null };
		}
		throw cause;
	}
}

/** `POST /v1/files/resolve`. */
export async function resolvePath(path: string): Promise<ResolvedPath> {
	return postJson('/files/resolve', { path }, ResolvedPathSchema);
}

/** `GET /v1/files/{token}`. */
export function fetchDirectory(token: string): Promise<DirectoryListing> {
	return getJson(`/files/${encodeURIComponent(token)}`, DirectoryListingSchema);
}

/** `GET /v1/files/origin`. */
export function fetchContentOrigin(): Promise<ContentOrigin> {
	return getJson('/files/origin', ContentOriginSchema);
}

/**
 * Absolute URL on the content origin for a UTF-8 filesystem path. Uses the
 * current browser hostname so loopback, LAN, and Tailscale clients match.
 */
export function contentUrlForPath(origin: ContentOrigin, absolutePath: string): string {
	const trimmed = absolutePath.startsWith('/') ? absolutePath.slice(1) : absolutePath;
	const segments = trimmed.split('/').map(encodeURIComponent).join('/');
	return `${contentOriginBase(origin)}/raw/${segments}`;
}

/** Absolute URL on the content origin for an opaque path token. */
export function contentUrlForToken(origin: ContentOrigin, token: string): string {
	return `${contentOriginBase(origin)}/by-token/${encodeURIComponent(token)}`;
}

/**
 * An https page cannot load the daemon's plain-HTTP content port, so it uses
 * the port an HTTPS proxy serves it on when the daemon reports one.
 */
function contentOriginBase(origin: ContentOrigin): string {
	const { protocol, hostname } = window.location;
	const host = hostname.includes(':') ? `[${hostname}]` : hostname;
	const port = protocol === 'https:' ? (origin.https_port ?? origin.port) : origin.port;
	return `${protocol}//${host}:${port}`;
}

async function getJson<S extends Schema.Schema.AnyNoContext>(
	path: string,
	schema: S
): Promise<Schema.Schema.Type<S>> {
	return decodeResponse(schema, await requestJson(path, { method: 'GET' }));
}

async function postJson<S extends Schema.Schema.AnyNoContext>(
	path: string,
	body: unknown,
	schema: S
): Promise<Schema.Schema.Type<S>> {
	return decodeResponse(
		schema,
		await requestJson(path, {
			method: 'POST',
			headers: { 'content-type': 'application/json' },
			body: JSON.stringify(body)
		})
	);
}

async function requestJson(path: string, init: RequestInit): Promise<unknown> {
	let response: Response;
	try {
		response = await fetch(`${API_BASE}${path}`, {
			...init,
			headers: { accept: 'application/json', ...init.headers },
			signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS)
		});
	} catch (cause) {
		throw ApiError.unreachable(cause);
	}
	if (!response.ok) throw await errorFromResponse(response);
	try {
		const body: unknown = await response.json();
		return body;
	} catch (cause) {
		throw new ApiError(
			{
				code: 'invalid_json',
				message: `daemon returned invalid JSON: ${describeCause(cause)}`,
				retryable: true,
				input: {}
			},
			response.status
		);
	}
}

function decodeResponse<S extends Schema.Schema.AnyNoContext>(
	schema: S,
	input: unknown
): Schema.Schema.Type<S> {
	try {
		return Schema.decodeUnknownSync(schema)(input);
	} catch (cause) {
		const message = cause instanceof Error ? cause.message : String(cause);
		throw new ApiError(
			{
				code: 'invalid_response',
				message: `daemon returned an invalid response: ${message}`,
				retryable: false,
				input: {}
			},
			200
		);
	}
}

async function errorFromResponse(response: Response): Promise<ApiError> {
	const fallback: ApiErrorBody = {
		code: 'http_error',
		message: `${response.status} ${response.statusText}`.trim(),
		retryable: response.status >= 500,
		input: {}
	};
	try {
		const parsed: unknown = await response.json();
		const body = Schema.decodeUnknownSync(ErrorEnvelopeSchema)(parsed);
		const error = body.error;
		if (!error?.message) return new ApiError(fallback, response.status);
		return new ApiError(
			{
				code: error.code ?? fallback.code,
				message: error.message,
				retryable: error.retryable ?? fallback.retryable,
				input: error.input ?? {}
			},
			response.status
		);
	} catch {
		return new ApiError(fallback, response.status);
	}
}

function describeCause(cause: unknown): string {
	if (cause instanceof DOMException && cause.name === 'TimeoutError') return 'request timed out';
	if (cause instanceof Error) return cause.message;
	return String(cause);
}
