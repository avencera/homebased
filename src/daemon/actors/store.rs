//! `StoreActor` owns the daemon's single SQLite connection

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::clock::Clock;
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort};

use crate::cancellation::{
    CancellationReceipt, CancellationRequest, CancellationRequestIdentity, ExecutorCancelState,
};
use crate::child_thread::{
    Lineage, LinkEnd, LinkId, LinkView, ReportSeq, ReportStage, ThreadReport,
};
use crate::daemon::actors::{call, send_reply};
use crate::dependency::{DependencyId, DependencyLookup, HeldCancellation};
use crate::domain::{
    ExitReason, ProcessStatus, TaskEnv, TaskExitEvidence, TaskId, TaskReport, TaskRow, ThreadId,
};
use crate::error::AppError;
use crate::usage::TaskUsage;
use std::num::NonZeroU64;

use crate::events::{
    DeliveryGroup, DeliveryOutcome, EventAcceptance, EventError, EventRouteStatus,
    FailedInboxEvent, InboxEvent, OutboxEvent, TaskEvent, WaitingInboxEvent,
};
use crate::machine::MachineId;
use crate::machine_wait::CoalesceKey;
use crate::message::schedule::{AttemptOutcome, ScheduleMessageRequest, ScheduledMessage};
use crate::message::{
    MessageAttempt, MessageDelivery, MessageId, MessageReceipt, MessageSendRequest,
    OutboundMessageBinding, Recipient,
};
use crate::spec::NormalizedSpec;
use crate::store::{
    CancelResult, ClaimedScheduledMessages, CommitWatch, HeldCancel, IdentityError,
    InsertedOriginRoute, LocalAdmission, Look, OwedTarget, Store, TaskPresentation, UnlaunchedTask,
};
use crate::submission::{
    CallbackExecutable, DependentRoute, ExecutorIdentity, GateHold, OriginRoute,
    RejectionTombstone, ReleaseTerms, RequestId, SubmissionState,
};

fn identity_error(error: IdentityError) -> AppError {
    match error {
        IdentityError::Conflict => AppError::Usage {
            message: "executor identity conflict".into(),
        },
        IdentityError::RouteNotFound => AppError::Internal {
            message: "executor identity disappeared".into(),
        },
        IdentityError::Storage(error) => error,
    }
}

pub(crate) fn event_error(error: EventError) -> AppError {
    match error {
        EventError::RouteNotFound { task } => AppError::RouteNotFound { task },
        EventError::OwnerConflict { task } => AppError::ClusterTaskConflict { task },
        EventError::ContentConflict { task, seq } => AppError::EventContentConflict { task, seq },
        EventError::Invalid { message } => AppError::Usage { message },
        EventError::Storage(error) => error,
    }
}

/// Reply of a lease guard trip or escalation: the stopped run and its trip,
/// or `None` when the attempt is no longer the active run
pub(crate) type LeaseTripReply = RpcReplyPort<
    Result<
        Option<(
            crate::queue::ActiveRun,
            crate::queue::lease_guard::LeaseIdleTrip,
        )>,
        AppError,
    >,
>;

/// Messages for daemon SQLite operations
pub(crate) enum StoreMsg {
    /// Retained authority events for sequence gap recovery
    QueueEvents {
        job: crate::queue::JobId,
        reply: RpcReplyPort<Result<Vec<crate::queue::JobEvent>, AppError>>,
    },
    /// Public queue operation, dispatched only through the store API
    QueueInterface {
        machine: MachineId,
        request: Box<crate::store::queue::interface::QueueRequest>,
        env: crate::domain::TaskEnv,
        /// Cluster protocol the request arrived with
        protocol: crate::fleet::protocol::ClusterProtocolVersion,
        /// Host memory room, read for a preempt
        memory: Option<crate::memory::Room>,
        reply: RpcReplyPort<Result<serde_json::Value, AppError>>,
    },
    /// Running attempts the GPU idle watcher samples
    GpuIdleTargets {
        machine: MachineId,
        now: DateTime<Utc>,
        reply: RpcReplyPort<Result<Vec<crate::store::queue::GpuIdleTarget>, AppError>>,
    },
    /// GPU runs the lease guard watches
    LeaseGuardTargets {
        machine: MachineId,
        reply: RpcReplyPort<Result<Vec<crate::store::queue::LeaseTarget>, AppError>>,
    },
    /// Record a lease guard trip and commit its stop
    LeaseGuardTrip {
        task: TaskId,
        gpu_uuid: crate::queue::gpu::GpuUuid,
        idle_since: DateTime<Utc>,
        idle_after: std::time::Duration,
        now: DateTime<Utc>,
        reply: LeaseTripReply,
    },
    /// Turn an unhonored guard yield into a cancel
    LeaseGuardEscalate {
        task: TaskId,
        now: DateTime<Utc>,
        reply: LeaseTripReply,
    },
    /// Save one attempt's idle accounting and produce its alert if still due
    GpuIdleCommit {
        task: TaskId,
        watch: Box<crate::queue::gpu_idle::AttemptWatch>,
        source: Option<crate::queue::gpu_idle::SampleSource>,
        alert: Option<Box<crate::queue::gpu_idle::GpuIdleNotice>>,
        now: DateTime<Utc>,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Origin route lookup
    JobRoute {
        job: crate::queue::JobId,
        reply: RpcReplyPort<Result<Option<crate::queue::delivery::JobRoute>, AppError>>,
    },
    /// First final event in a job's origin inbox
    JobFinalEvent {
        job: crate::queue::JobId,
        reply: RpcReplyPort<Result<Option<crate::queue::JobEvent>, AppError>>,
    },
    /// Save origin routing before any submit reaches the authority
    InsertJobRoute {
        route: Box<crate::queue::delivery::JobRoute>,
        reply: RpcReplyPort<Result<crate::queue::delivery::JobRoute, AppError>>,
    },
    /// Retain the authority's submission result
    ResolveJobRoute {
        job: crate::queue::JobId,
        submission: crate::queue::delivery::JobSubmission,
        target: Option<crate::queue::Target>,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Origin routes held for their `after` tasks or sent and unconfirmed
    HeldJobRoutes {
        reply: RpcReplyPort<Result<Vec<crate::queue::delivery::JobRoute>, AppError>>,
    },
    /// Mark a held route sent
    ReleaseHeldJob {
        job: crate::queue::JobId,
        reply: RpcReplyPort<Result<crate::queue::delivery::JobRoute, AppError>>,
    },
    /// Send a CI job held for placement to a machine
    PlaceHeldJob {
        job: crate::queue::JobId,
        authority: MachineId,
        reply: RpcReplyPort<Result<Option<crate::queue::delivery::JobRoute>, AppError>>,
    },
    /// End a CI job its pool still holds, as the pool ends
    EndPoolJob {
        job: crate::queue::JobId,
        ending: crate::queue::delivery::HeldJobEnding,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Hold a placed CI job for placement again
    UnplaceCiJob {
        job: crate::queue::JobId,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Change a held CI job's machine choice or level
    MoveHeldCiJob {
        job: crate::queue::JobId,
        machine: Option<crate::queue::spec::MachineSelector>,
        authority: MachineId,
        priority: Option<crate::queue::Priority>,
        reply: RpcReplyPort<Result<crate::queue::delivery::JobRoute, AppError>>,
    },
    /// Record the authority's definite refusal of a sent route
    RefuseJob {
        job: crate::queue::JobId,
        refusal: crate::queue::delivery::JobRefusal,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Record a cancel request for a job this origin sent
    RequestJobCancel {
        job: crate::queue::JobId,
        authority: crate::machine::MachineId,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// End a held job before it joins the queue, with its terminal event
    EndHeldJob {
        job: crate::queue::JobId,
        ending: crate::queue::delivery::HeldJobEnding,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// First unacknowledged event per authority job
    PendingJobOutbox {
        reply: RpcReplyPort<Result<Vec<crate::queue::delivery::RoutedJobEvent>, AppError>>,
    },
    /// Retain the origin's acknowledgement
    AckJobEvent {
        job: crate::queue::JobId,
        seq: u64,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Deduplicate and accept an authority event
    AcceptJobEvent {
        event: Box<crate::queue::delivery::RoutedJobEvent>,
        reply: RpcReplyPort<Result<EventAcceptance, AppError>>,
    },
    /// First undelivered event per origin job
    PendingJobInbox {
        reply: RpcReplyPort<
            Result<
                Vec<(
                    crate::queue::delivery::JobRoute,
                    crate::queue::delivery::RoutedJobEvent,
                )>,
                AppError,
            >,
        >,
    },
    /// Whether an origin job's inbox holds a later event that ends the run
    JobNoticeOvertaken {
        job: crate::queue::JobId,
        seq: u64,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Settle an obsolete blocked notice without callback delivery
    SuppressJobNotice {
        job: crate::queue::JobId,
        seq: u64,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Read the delivered or suppressed events of one job's origin inbox
    SettledJobEvents {
        job: crate::queue::JobId,
        reply: RpcReplyPort<Result<Vec<crate::queue::JobEvent>, AppError>>,
    },
    /// Advance only after callback delivery succeeds
    SettleJobEvent {
        job: crate::queue::JobId,
        seq: u64,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Settle a progress event into a sleep's hold on its job
    HoldJobEvent {
        job: crate::queue::JobId,
        seq: u64,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Hold a task chain for a sleeping thread, from the run that carries on its work
    HoldTask {
        task: TaskId,
        thread: ThreadId,
        reply: RpcReplyPort<Result<crate::task_wait::SleepOutcome, AppError>>,
    },
    /// Hold a job for a sleeping thread unless its final event settled
    HoldJob {
        job: crate::queue::JobId,
        thread: ThreadId,
        reply: RpcReplyPort<Result<crate::task_wait::SleepOutcome, AppError>>,
    },
    /// Read the hold on one target
    SleepHold {
        target: crate::task_wait::HoldTarget,
        reply: RpcReplyPort<Result<Option<crate::task_wait::SleepHold>, AppError>>,
    },
    /// Whether a thread has at least one hold
    ThreadSleeps {
        thread: ThreadId,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Read threads with at least one hold
    SleepingThreads {
        reply: RpcReplyPort<Result<Vec<ThreadId>, AppError>>,
    },
    /// Wake the local queue after every committed change
    WatchQueue { queue: super::queue::QueueWake },
    /// Wake a loop after every committed change, see [`StoreChanges`]
    Subscribe {
        reply: RpcReplyPort<Result<StoreChanges, AppError>>,
    },
    /// Look for commits other connections made under simulated Tokio time
    CheckCommits,
    /// Refresh SQLite query planner statistics on the long-lived daemon connection
    Optimize {
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Report the OS thread name running SQLite operations
    #[cfg(test)]
    WorkerThreadName { reply: RpcReplyPort<Option<String>> },
    /// When the next CI run on the machine passes its `kill_after`
    NextCiKill {
        machine: MachineId,
        reply: RpcReplyPort<Result<Option<DateTime<Utc>>, AppError>>,
    },
    /// Fail executable resolution without exposing a launchable reservation
    QueueLaunchFailed {
        machine: MachineId,
        job: crate::queue::JobId,
        resource: crate::queue::ResourceId,
        task: TaskId,
        message: String,
        now: chrono::DateTime<chrono::Utc>,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Typed queue store operation
    QueueDetect {
        machine: MachineId,
        detected: Vec<crate::queue::gpu::DetectedResource>,
        reply: RpcReplyPort<Result<Vec<crate::store::queue::ResourceRecord>, AppError>>,
    },
    /// Typed queue store operation
    QueueSnapshot {
        machine: MachineId,
        now: chrono::DateTime<chrono::Utc>,
        thresholds: crate::queue::schedule::NoticeThresholds,
        reply: RpcReplyPort<Result<crate::queue::schedule::Snapshot, AppError>>,
    },
    /// Started tasks and runs that declared a memory peak
    MemoryClaims {
        machine: MachineId,
        reply: RpcReplyPort<Result<Vec<crate::memory::Claim>, AppError>>,
    },
    /// GPU queue runs whose process trees the memory actor samples for their peak
    SampledRuns {
        machine: MachineId,
        reply: RpcReplyPort<Result<Vec<crate::store::SampledRun>, AppError>>,
    },
    /// Raise a run's observed host memory peak
    RecordHostPeak {
        task: TaskId,
        bytes: u64,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Typed queue store operation
    QueueResources {
        machine: MachineId,
        reply: RpcReplyPort<Result<Vec<crate::store::queue::ResourceRecord>, AppError>>,
    },
    /// Typed queue store operation
    QueueJob {
        id: crate::queue::JobId,
        reply: RpcReplyPort<Result<Option<crate::store::queue::JobRecord>, AppError>>,
    },
    /// Typed queue store operation
    QueueJobEnv {
        id: crate::queue::JobId,
        reply: RpcReplyPort<Result<TaskEnv, AppError>>,
    },
    /// Typed queue store operation
    QueueCheckpoint {
        task: TaskId,
        reply: RpcReplyPort<Result<Option<crate::queue::checkpoint::Checkpoint>, AppError>>,
    },
    /// Typed queue store operation
    QueueReserve {
        machine: MachineId,
        job: crate::queue::JobId,
        resource: crate::queue::ResourceId,
        task: TaskId,
        binary: PathBuf,
        /// The checkout wrapper of a CI job with `git`
        checkout: Option<crate::store::queue::ci::CheckoutRun>,
        now: chrono::DateTime<chrono::Utc>,
        reply: RpcReplyPort<Result<crate::queue::ActiveRun, AppError>>,
    },
    /// Each CI class's slots and jobs on the machine
    CiPools {
        machine: MachineId,
        now: chrono::DateTime<chrono::Utc>,
        reply: RpcReplyPort<Result<Vec<crate::store::queue::ci::CiPool>, AppError>>,
    },
    /// Stop CI runs past their `kill_after`
    CiExpire {
        machine: MachineId,
        now: chrono::DateTime<chrono::Utc>,
        reply: RpcReplyPort<Result<Vec<crate::queue::ActiveRun>, AppError>>,
    },
    /// The machine's drain, per-class counts, and slots
    CiSlotList {
        machine: MachineId,
        reply: RpcReplyPort<Result<crate::store::queue::interface::CiSlotList, AppError>>,
    },
    /// Typed queue store operation
    QueueStop {
        stop: crate::queue::schedule::Preempt,
        now: chrono::DateTime<chrono::Utc>,
        reply: RpcReplyPort<Result<Option<crate::queue::ActiveRun>, AppError>>,
    },
    /// Typed queue store operation
    QueueBeginCleanup {
        resource: crate::queue::ResourceId,
        task: TaskId,
        reply: RpcReplyPort<Result<u32, AppError>>,
    },
    /// Typed queue store operation
    QueueCleanupResult {
        resource: crate::queue::ResourceId,
        task: TaskId,
        attempt: u32,
        result: Result<(), crate::queue::CleanupFailure>,
        reply: RpcReplyPort<Result<Option<crate::queue::RunPhase>, AppError>>,
    },
    /// Typed queue store operation
    QueueAbandon {
        resource: crate::queue::ResourceId,
        task: TaskId,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Typed queue store operation
    QueueRecordHead {
        machine: MachineId,
        head: Option<(crate::queue::JobId, chrono::DateTime<chrono::Utc>)>,
        reply: RpcReplyPort<Result<Option<crate::queue::schedule::StoredEpisode>, AppError>>,
    },
    /// Typed queue store operation
    QueueBlocked {
        machine: MachineId,
        episode: crate::queue::schedule::StoredEpisode,
        thresholds: crate::queue::schedule::NoticeThresholds,
        now: chrono::DateTime<chrono::Utc>,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Typed queue store operation
    QueueProtected {
        reply: RpcReplyPort<Result<Vec<i32>, AppError>>,
    },
    /// Typed queue store operation
    QueueTaskJob {
        task: TaskId,
        reply: RpcReplyPort<Result<Option<crate::queue::JobId>, AppError>>,
    },
    /// Typed queue store operation
    QueueCheckDue {
        task: TaskId,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },

    /// Save or reuse a caller-owned cancellation before network delivery
    InsertCancellationRequest {
        request: CancellationRequest,
        reply: RpcReplyPort<Result<(CancellationRequest, bool), AppError>>,
    },
    /// Read the retained caller-owned request for one task
    GetCancellationRequest {
        task: TaskId,
        reply: RpcReplyPort<Result<Option<CancellationRequest>, AppError>>,
    },
    /// Resume caller-owned requests after restart
    PendingCancellationRequests {
        reply: RpcReplyPort<Result<Vec<CancellationRequest>, AppError>>,
    },
    /// Set delivery complete after a validated executor receipt
    AcknowledgeCancellation {
        receipt: CancellationReceipt,
        reply: RpcReplyPort<Result<CancellationRequest, AppError>>,
    },
    /// Store executor receipt and a possible pre-acceptance tombstone
    ReceiveCancellation {
        request: CancellationRequestIdentity,
        reply: RpcReplyPort<Result<CancellationReceipt, AppError>>,
    },
    /// Resume accepted cancellation after executor restart
    PendingExecutorCancellations {
        reply: RpcReplyPort<Result<Vec<CancellationReceipt>, AppError>>,
    },
    /// Retain executor application result
    FinishExecutorCancellation {
        cancellation: uuid::Uuid,
        state: ExecutorCancelState,
        reply: RpcReplyPort<Result<CancellationReceipt, AppError>>,
    },
    /// Reserve a message UUID and compare its complete caller request
    BeginOutboundMessage {
        request: MessageSendRequest,
        reply: RpcReplyPort<Result<OutboundMessageBinding, AppError>>,
    },
    /// Commit the fixed receiver and recipient for a reserved message
    BindOutboundMessage {
        request: MessageSendRequest,
        destination_machine: MachineId,
        recipient: Recipient,
        reply: RpcReplyPort<Result<OutboundMessageBinding, AppError>>,
    },
    /// Save a scheduled message, or return the one a retry of the call saved
    ScheduleMessage {
        request: ScheduleMessageRequest,
        now: DateTime<Utc>,
        reply: RpcReplyPort<Result<ScheduledMessage, AppError>>,
    },
    /// List scheduled messages by due time
    ScheduledMessages {
        include_closed: bool,
        reply: RpcReplyPort<Result<Vec<ScheduledMessage>, AppError>>,
    },
    /// Cancel a scheduled message that was not sent yet
    CancelScheduledMessage {
        id: MessageId,
        now: DateTime<Utc>,
        reply: RpcReplyPort<Result<ScheduledMessage, AppError>>,
    },
    /// Reclaim expired orphaned claims and claim due scheduled messages while
    /// keeping `active` in-process attempts in `Sending`
    ClaimDueScheduledMessages {
        now: DateTime<Utc>,
        active: Vec<MessageId>,
        reply: RpcReplyPort<Result<ClaimedScheduledMessages, AppError>>,
    },
    /// Record how one scheduled message's attempt ended
    SettleScheduledMessage {
        id: MessageId,
        outcome: AttemptOutcome,
        now: DateTime<Utc>,
        reply: RpcReplyPort<Result<ScheduledMessage, AppError>>,
    },
    /// Put scheduled-message attempts that a daemon stop cut short back in line
    RequeueInterruptedScheduledMessages {
        now: DateTime<Utc>,
        reply: RpcReplyPort<Result<usize, AppError>>,
    },
    /// Read one message's saved attempt and optional success receipt
    MessageDelivery {
        id: MessageId,
        reply: RpcReplyPort<Result<MessageDelivery, AppError>>,
    },
    /// Bind a message UUID to immutable content and its resolved destination
    BindMessageAttempt {
        attempt: MessageAttempt,
        reply: RpcReplyPort<Result<MessageAttempt, AppError>>,
    },
    /// Commit a message receipt after the queue command succeeds
    CommitMessageReceipt {
        receipt: MessageReceipt,
        reply: RpcReplyPort<Result<MessageReceipt, AppError>>,
    },
    /// Find all deliverable executor outbox tasks
    PendingOutboundTasks {
        local: MachineId,
        group: DeliveryGroup,
        reply: RpcReplyPort<Result<Vec<TaskId>, AppError>>,
    },
    /// Compact one bounded batch of old, settled event payloads
    CompactOldEventPayloads {
        reply: RpcReplyPort<Result<crate::store::EventRetentionBatch, AppError>>,
    },
    /// Read the earliest pending row for one task
    FirstPendingOutbound {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<OutboxEvent>, AppError>>,
    },
    /// Read one retained row at or after one sequence
    OutboundEventAtOrAfter {
        id: TaskId,
        seq: NonZeroU64,
        reply: RpcReplyPort<Result<Option<OutboxEvent>, AppError>>,
    },
    /// Record durable origin receipt for one row
    AcknowledgeOutbound {
        id: TaskId,
        seq: NonZeroU64,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Stop sends after a verified route-not-found response
    OrphanOutboundRoute {
        id: TaskId,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Read the executor transport state without mutation
    OutboundRouteStatus {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<EventRouteStatus>, AppError>>,
    },
    /// Find tasks with callback work left from this or a previous daemon
    PendingInboxTasks {
        reply: RpcReplyPort<Result<Vec<TaskId>, AppError>>,
    },
    /// Read only the first event after the settled cursor
    EarliestInbox {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<InboxEvent>, AppError>>,
    },
    /// Reserve exactly one queue attempt for the earliest pending event
    ReserveInboxAttempt {
        id: TaskId,
        seq: NonZeroU64,
        reply: RpcReplyPort<Result<Option<InboxEvent>, AppError>>,
    },
    /// Record one command result and advance the contiguous settled cursor
    SettleInboxAttempt {
        id: TaskId,
        seq: NonZeroU64,
        outcome: DeliveryOutcome,
        reply: RpcReplyPort<Result<InboxEvent, AppError>>,
    },
    /// Settle the earliest inbox event into a sleep's hold on its task
    HoldInboxEvent {
        id: TaskId,
        seq: NonZeroU64,
        reply: RpcReplyPort<Result<InboxEvent, AppError>>,
    },
    /// Read retained origin callback failures
    FailedInboxEvents {
        id: TaskId,
        reply: RpcReplyPort<Result<Vec<FailedInboxEvent>, AppError>>,
    },
    /// Read origin callbacks that wait for their origin thread
    WaitingInboxEvents {
        id: TaskId,
        reply: RpcReplyPort<Result<Vec<WaitingInboxEvent>, AppError>>,
    },
    /// Fetch the immutable origin callback route
    OriginRoute {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<OriginRoute>, AppError>>,
    },
    /// Fetch the original route for a caller retry UUID
    OriginRouteByRequest {
        request: RequestId,
        reply: RpcReplyPort<Result<Option<OriginRoute>, AppError>>,
    },
    /// Find origin routes whose executor has not yet given a definitive answer
    UnknownOriginRoutes {
        reply: RpcReplyPort<Result<Vec<OriginRoute>, AppError>>,
    },
    /// Durably allocate a request and its origin route, with the release
    /// terms it was submitted with, before any network send
    InsertOriginRoute {
        route: Box<OriginRoute>,
        terms: ReleaseTerms,
        /// Level a route with a memory peak waits at; not part of its identity
        priority: crate::queue::Priority,
        /// Whether it starts held at the memory gate beyond its terms; not
        /// part of its identity
        gate: GateHold,
        /// Cancel older coalesced waiting routes in the same transaction when
        /// the origin has already admitted a held route
        supersede_older: bool,
        reply: RpcReplyPort<Result<InsertedOriginRoute, AppError>>,
    },
    /// Read the release terms saved with one origin route
    RouteTerms {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<ReleaseTerms>, AppError>>,
    },
    /// Read older waiting routes that a newer submit with this coalesce key replaces
    CoalescedWaitingRoutes {
        key: CoalesceKey,
        execution_machine: MachineId,
        newer: TaskId,
        reply: RpcReplyPort<Result<Vec<OriginRoute>, AppError>>,
    },
    /// Cancel waiting coalesced routes already superseded before a daemon stop
    ReconcileCoalescedWaitingRoutes {
        reply: RpcReplyPort<Result<Vec<TaskId>, AppError>>,
    },
    /// Read the dependencies saved with one origin route
    RouteReleaseTerms {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<ReleaseTerms>, AppError>>,
    },
    /// Read the retained origin inbox of one task in sequence order
    InboundEvents {
        id: TaskId,
        reply: RpcReplyPort<Result<Vec<InboxEvent>, AppError>>,
    },
    /// Save a thread watch, or update the caller's live watch of the same target
    UpsertWatch {
        watch: Box<crate::thread_watch::ThreadWatch>,
        reply: RpcReplyPort<Result<(crate::store::WatchRecord, bool), AppError>>,
    },
    /// Read one thread watch
    GetWatch {
        id: crate::thread_watch::WatchId,
        reply: RpcReplyPort<Result<Option<crate::store::WatchRecord>, AppError>>,
    },
    /// Read thread watches of one caller or every caller
    ListWatches {
        caller: Option<ThreadId>,
        ended: bool,
        reply: RpcReplyPort<Result<Vec<crate::store::WatchRecord>, AppError>>,
    },
    /// Apply one check of a watch
    UpdateWatch {
        id: crate::thread_watch::WatchId,
        update: crate::store::WatchUpdate,
        reply: RpcReplyPort<Result<Vec<crate::thread_watch::WatchEvent>, AppError>>,
    },
    /// Earliest unsettled event of each watch
    PendingWatchEvents {
        reply: RpcReplyPort<
            Result<
                Vec<(
                    crate::thread_watch::ThreadWatch,
                    crate::thread_watch::WatchEvent,
                )>,
                AppError,
            >,
        >,
    },
    /// Settle one watch event
    SettleWatchEvent {
        id: crate::thread_watch::WatchId,
        seq: u64,
        delivery: String,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Settled events of one watch, in sequence
    SettledWatchEvents {
        id: crate::thread_watch::WatchId,
        reply: RpcReplyPort<Result<Vec<crate::thread_watch::WatchEvent>, AppError>>,
    },
    /// Save a new pool
    InsertPool {
        pool: Box<crate::pool::Pool>,
        reply: RpcReplyPort<Result<crate::store::PoolInsert, AppError>>,
    },
    /// Read one pool
    Pool {
        name: crate::pool::PoolName,
        reply: RpcReplyPort<Result<Option<crate::pool::Pool>, AppError>>,
    },
    /// Read every pool
    Pools {
        reply: RpcReplyPort<Result<Vec<crate::pool::Pool>, AppError>>,
    },
    /// Replace a pool's record
    UpdatePool {
        pool: Box<crate::pool::Pool>,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Set a released pool's run spend; false when the stored pool is a
    /// newer one of the same name
    SetPoolCost {
        pool: crate::pool::PoolName,
        run_request: uuid::Uuid,
        cost: crate::pool::PoolCost,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Read every machine of a pool
    PoolMachines {
        pool: crate::pool::PoolName,
        reply: RpcReplyPort<Result<Vec<crate::pool::PoolMachine>, AppError>>,
    },
    /// Read one pool machine
    PoolMachine {
        slot: crate::pool::SlotId,
        reply: RpcReplyPort<Result<Option<crate::pool::PoolMachine>, AppError>>,
    },
    /// Save a machine before its create call
    InsertPoolMachine {
        machine: Box<crate::pool::PoolMachine>,
        boot: Box<crate::pool::boot::BootPayload>,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Read the create body of a machine cloudlease has not answered for
    PendingBoot {
        slot: crate::pool::SlotId,
        reply: RpcReplyPort<Result<Option<crate::pool::boot::BootPayload>, AppError>>,
    },
    /// Move an open pool to releasing
    ReleasePool {
        name: crate::pool::PoolName,
        end: crate::pool::PoolEnd,
        reply: RpcReplyPort<Result<Option<crate::pool::Pool>, AppError>>,
    },
    /// Replace a machine's record
    UpdatePoolMachine {
        machine: Box<crate::pool::PoolMachine>,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Activate the prepared link only when the join reaches disk
    JoinPoolMachine {
        machine: Box<crate::pool::PoolMachine>,
        admission: Box<crate::daemon::fleet_link::PoolAdmission>,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// What runs or waits on this temporary machine
    TemporaryActivity {
        reply: RpcReplyPort<Result<crate::store::StoredActivity, AppError>>,
    },
    /// Jobs this origin sent to a machine or holds pinned to it that have no
    /// final event
    JobsOfReleasedMachine {
        machine: MachineId,
        reply: RpcReplyPort<Result<Vec<crate::queue::JobId>, AppError>>,
    },
    /// Rerun or end an unfinished job this origin sent to a machine
    /// cloudlease deleted, or end one held pinned to it
    EndJobOfReleasedMachine {
        job: crate::queue::JobId,
        machine: MachineId,
        released: Box<crate::pool::MachineReleased>,
        policy: crate::pool::RerunPolicy,
        reply: RpcReplyPort<Result<Option<crate::pool::Rerun>, AppError>>,
    },
    /// Save a new service
    InsertService {
        service: Box<crate::service::Service>,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Record a service's spawned worker
    SetServiceWorker {
        id: crate::service::ServiceId,
        pid: i32,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Read one service
    GetService {
        id: crate::service::ServiceId,
        reply: RpcReplyPort<Result<Option<crate::service::ServiceRecord>, AppError>>,
    },
    /// Read the services of one owner or every owner
    ListServices {
        owner: Option<ThreadId>,
        ended: bool,
        reply: RpcReplyPort<Result<Vec<crate::service::ServiceRecord>, AppError>>,
    },
    /// The newest runs of one standing service, newest first
    StandingRuns {
        name: crate::service::StandingName,
        limit: usize,
        reply: RpcReplyPort<Result<Vec<crate::service::ServiceRecord>, AppError>>,
    },
    /// Ask a live service to stop
    RequestServiceStop {
        id: crate::service::ServiceId,
        request: crate::service::StopRequest,
        reply: RpcReplyPort<Result<crate::service::ServiceRecord, AppError>>,
    },
    /// End a live service whose worker cannot
    EndService {
        id: crate::service::ServiceId,
        ending: crate::service::Ending,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Ended services whose event has not settled
    PendingServiceEvents {
        reply: RpcReplyPort<Result<Vec<crate::service::ServiceRecord>, AppError>>,
    },
    /// Settle one service event
    SettleServiceEvent {
        id: crate::service::ServiceId,
        delivery: String,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Worker sessions of local tasks, with whether each task still runs
    WorkerThreads {
        reply: RpcReplyPort<Result<Vec<crate::store::WorkerThread>, AppError>>,
    },
    /// Read origin threads that still wait for a task or queue job callback
    WaitingThreads {
        reply: RpcReplyPort<Result<Vec<ThreadId>, AppError>>,
    },
    /// Read each task and queue job that still owes a thread events
    OwedTargets {
        reply: RpcReplyPort<Result<Vec<OwedTarget>, AppError>>,
    },
    /// Read each sleep hold, as open work of the thread it holds for
    HoldTargets {
        reply: RpcReplyPort<Result<Vec<OwedTarget>, AppError>>,
    },
    /// Save the link a `t3 launch --child` made
    InsertLineage {
        lineage: Lineage,
        reply: RpcReplyPort<Result<Lineage, AppError>>,
    },
    /// Read the link that names a thread as its child
    LineageOfChild {
        child: LinkEnd,
        reply: RpcReplyPort<Result<Option<Lineage>, AppError>>,
    },
    /// Read every child-thread link this machine holds
    ThreadLinks {
        reply: RpcReplyPort<Result<Vec<LinkView>, AppError>>,
    },
    /// Close a link whose child was put away without a report
    CloseLink {
        id: LinkId,
        now: DateTime<Utc>,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Record a link detached, and read it back; `None` when this machine
    /// holds no copy
    DetachLink {
        id: LinkId,
        now: DateTime<Utc>,
        reply: RpcReplyPort<Result<Option<Lineage>, AppError>>,
    },
    /// Save a child thread's report, or read the latest one when another
    /// call saved it first
    BeginReport {
        report: Box<ThreadReport>,
        reply: RpcReplyPort<Result<(ThreadReport, bool), AppError>>,
    },
    /// Read the latest report a child thread saved
    LatestReport {
        id: LinkId,
        reply: RpcReplyPort<Result<Option<ThreadReport>, AppError>>,
    },
    /// Read reports whose send or settle is unfinished
    OpenReports {
        reply: RpcReplyPort<Result<Vec<ThreadReport>, AppError>>,
    },
    /// Move a report on to its next stage
    AdvanceReport {
        id: LinkId,
        seq: ReportSeq,
        next: ReportStage,
        reply: RpcReplyPort<Result<ThreadReport, AppError>>,
    },
    /// Read routes that wait for dependencies or for their launch to be answered
    HeldRoutes {
        reply: RpcReplyPort<Result<Vec<DependentRoute>, AppError>>,
    },
    /// Set the level a task waiting for memory is admitted at
    SetHeldPriority {
        task: TaskId,
        priority: crate::queue::Priority,
        reply: RpcReplyPort<Result<crate::store::PriorityChange, AppError>>,
    },
    /// Lower the peak a held or started task waits for or holds
    LowerPeak {
        task: TaskId,
        peak: crate::memory::MemPeak,
        reply: RpcReplyPort<Result<crate::store::PeakChange, AppError>>,
    },
    /// Read local tasks submitted with dependencies whose rows still wait for a worker
    UnstartedDependentTasks {
        reply: RpcReplyPort<Result<Vec<TaskId>, AppError>>,
    },
    /// Read tasks with dependencies that never launched, with their callback delivery
    UnlaunchedTasks {
        reply: RpcReplyPort<Result<Vec<UnlaunchedTask>, AppError>>,
    },
    /// Read one task with dependencies that never launched
    UnlaunchedTask {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<UnlaunchedTask>, AppError>>,
    },
    /// Read the state of each dependency, or `None` for one with no origin route here
    DependencyStates {
        ids: Vec<DependencyId>,
        reply: RpcReplyPort<Result<DependencyLookup, AppError>>,
    },
    /// Cancel a waiting held route and queue its terminal event
    CancelHeldRoute {
        id: TaskId,
        cause: HeldCancellation,
        reply: RpcReplyPort<Result<HeldCancel, AppError>>,
    },
    /// Mark a waiting remote held route as launching before its first send
    BeginHeldLaunch {
        id: TaskId,
        reply: RpcReplyPort<Result<OriginRoute, AppError>>,
    },
    /// Reject a waiting held route whose launch was refused before any task was saved
    RefuseHeldLaunch {
        id: TaskId,
        reason: String,
        reply: RpcReplyPort<Result<OriginRoute, AppError>>,
    },
    /// Persist a definitive executor result
    ResolveOriginRoute {
        id: TaskId,
        outcome: SubmissionState,
        reply: RpcReplyPort<Result<OriginRoute, AppError>>,
    },
    /// Accept a sequenced origin event and return only after commit
    AcceptInboundEvent {
        event: Box<TaskEvent>,
        reply: RpcReplyPort<Result<EventAcceptance, AppError>>,
    },
    /// Read a retained executor identity
    ExecutorIdentity {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<ExecutorIdentity>, AppError>>,
    },
    /// Store a definitive pre-acceptance rejection
    RejectExecution {
        tombstone: RejectionTombstone,
        reply: RpcReplyPort<Result<ExecutorIdentity, AppError>>,
    },
    /// Abandon an identity before acceptance
    AbandonExecution {
        id: TaskId,
        origin: MachineId,
        execution: MachineId,
        reply: RpcReplyPort<Result<ExecutorIdentity, AppError>>,
    },
    /// Insert a new local task with retained ownership and its queued event
    InsertLocalTask {
        row: Box<TaskRow>,
        spec: Box<NormalizedSpec>,
        machine: MachineId,
        admission: LocalAdmission,
        codex: CallbackExecutable,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Atomically retain a remote identity, queued detail, and first event
    InsertRemoteTask {
        row: Box<TaskRow>,
        spec: Box<NormalizedSpec>,
        origin: MachineId,
        execution: MachineId,
        reply: RpcReplyPort<Result<ExecutorIdentity, AppError>>,
    },
    /// Check the typed compatibility boundary for a task
    IsEventTask {
        id: TaskId,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Fetch one task
    GetTask {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<TaskRow>, AppError>>,
    },
    /// List with optional filters, only the newest `limit` when set
    ListTasks {
        statuses: Vec<ProcessStatus>,
        thread: Option<ThreadId>,
        limit: Option<usize>,
        reply: RpcReplyPort<Result<Vec<TaskRow>, AppError>>,
    },
    /// Read dashboard metadata for a set of task rows
    TaskPresentations {
        ids: Vec<TaskId>,
        reply: RpcReplyPort<Result<HashMap<TaskId, TaskPresentation>, AppError>>,
    },
    /// Queued and running tasks
    NonTerminal {
        reply: RpcReplyPort<Result<Vec<TaskRow>, AppError>>,
    },
    /// Count of queued or running tasks
    InFlightCount {
        reply: RpcReplyPort<Result<usize, AppError>>,
    },
    /// Compare-and-swap process status. Replies with the post-update row, or
    /// `None` when the CAS did not match
    CasStatus {
        id: TaskId,
        from: ProcessStatus,
        to: ProcessStatus,
        worker_thread: Option<crate::domain::ThreadId>,
        reply: RpcReplyPort<Result<Option<TaskRow>, AppError>>,
    },
    /// Compare-and-swap to the status the reason implies, storing the reason,
    /// its evidence, and any worker thread
    CasExit {
        id: TaskId,
        from: ProcessStatus,
        reason: ExitReason,
        evidence: TaskExitEvidence,
        worker_thread: Option<crate::domain::ThreadId>,
        reply: RpcReplyPort<Result<Option<TaskRow>, AppError>>,
    },
    /// Save a task's token usage
    RecordUsage {
        id: TaskId,
        usage: TaskUsage,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Read a task's token usage
    TaskUsage {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<TaskUsage>, AppError>>,
    },
    /// When retention pruned a task's output, if it did
    OutputPrunedAt {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<chrono::DateTime<chrono::Utc>>, AppError>>,
    },
    /// Rebuild the database to return its free pages, on the actor's own
    /// connection so no other daemon write runs meanwhile; replies the new size
    Vacuum {
        reply: RpcReplyPort<Result<u64, AppError>>,
    },
    /// Usage of the tasks submitted since a time, optionally from one thread
    UsageSince {
        since: DateTime<Utc>,
        thread: Option<ThreadId>,
        reply: RpcReplyPort<Result<Vec<(TaskRow, TaskUsage)>, AppError>>,
    },
    /// Record the worker pid
    SetPid {
        id: TaskId,
        pid: i32,
        reply: RpcReplyPort<Result<(), AppError>>,
    },
    /// Count one adopting worker for a running container task, within `limit`
    ClaimContainerAdoption {
        id: TaskId,
        limit: u32,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Read the saved container lifecycle of one task
    TaskContainer {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<crate::store::TaskContainerRecord>, AppError>>,
    },
    /// Publish a committed run stop without upgrading a restart to user cancellation
    QueueSignalStop {
        id: TaskId,
        reply: RpcReplyPort<Result<CancelResult, AppError>>,
    },
    /// Request cancel
    RequestCancel {
        id: TaskId,
        reply: RpcReplyPort<Result<CancelResult, AppError>>,
    },
    /// Commit a typed task's inactivity event and claim in one transaction
    ProduceAttentionEvent {
        id: TaskId,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Produce a running task's one memory review; replies whether it was produced now
    ProduceMemoryReview {
        id: TaskId,
        review: crate::memory::MemoryReview,
        reply: RpcReplyPort<Result<bool, AppError>>,
    },
    /// Reports in seq order
    Reports {
        id: TaskId,
        reply: RpcReplyPort<Result<Vec<TaskReport>, AppError>>,
    },
    /// What a parked run handed to its continuation
    Parking {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<crate::waiting::Parking>, AppError>>,
    },
    /// Run that owns the work of a task's chain now
    ChainCurrentRun {
        id: TaskId,
        reply: RpcReplyPort<Result<Option<TaskId>, AppError>>,
    },
}

impl StoreMsg {
    /// Whether this message may be skipped when its caller already dropped the
    /// reply port (for example after `CALL_TIMEOUT`)
    ///
    /// Covers all read-only queries plus `ReserveInboxAttempt`, where a timed-out
    /// caller will never run a delivery attempt and committing the reservation
    /// would burn the 3-attempt delivery budget for nothing. All other mutating
    /// and side-effectful messages always return `false` so timed-out writes
    /// still commit cleanly
    pub(crate) fn is_dropped_read(&self) -> bool {
        match self {
            Self::ReserveInboxAttempt { reply, .. } => reply.is_closed(),
            Self::QueueEvents { reply, .. } => reply.is_closed(),
            Self::GpuIdleTargets { reply, .. } => reply.is_closed(),
            Self::LeaseGuardTargets { reply, .. } => reply.is_closed(),
            Self::JobRoute { reply, .. } => reply.is_closed(),
            Self::JobFinalEvent { reply, .. } => reply.is_closed(),
            Self::HeldJobRoutes { reply } => reply.is_closed(),
            Self::PendingJobOutbox { reply } => reply.is_closed(),
            Self::PendingJobInbox { reply } => reply.is_closed(),
            Self::JobNoticeOvertaken { reply, .. } => reply.is_closed(),
            Self::SettledJobEvents { reply, .. } => reply.is_closed(),
            Self::SleepHold { reply, .. } => reply.is_closed(),
            Self::ThreadSleeps { reply, .. } => reply.is_closed(),
            Self::SleepingThreads { reply } => reply.is_closed(),
            Self::Subscribe { reply } => reply.is_closed(),
            #[cfg(test)]
            Self::WorkerThreadName { reply } => reply.is_closed(),
            Self::NextCiKill { reply, .. } => reply.is_closed(),
            Self::QueueSnapshot { reply, .. } => reply.is_closed(),
            Self::MemoryClaims { reply, .. } => reply.is_closed(),
            Self::SampledRuns { reply, .. } => reply.is_closed(),
            Self::QueueResources { reply, .. } => reply.is_closed(),
            Self::QueueJob { reply, .. } => reply.is_closed(),
            Self::QueueJobEnv { reply, .. } => reply.is_closed(),
            Self::QueueCheckpoint { reply, .. } => reply.is_closed(),
            Self::CiPools { reply, .. } => reply.is_closed(),
            Self::CiSlotList { reply, .. } => reply.is_closed(),
            Self::QueueProtected { reply } => reply.is_closed(),
            Self::QueueTaskJob { reply, .. } => reply.is_closed(),
            Self::GetCancellationRequest { reply, .. } => reply.is_closed(),
            Self::PendingCancellationRequests { reply } => reply.is_closed(),
            Self::PendingExecutorCancellations { reply } => reply.is_closed(),
            Self::ScheduledMessages { reply, .. } => reply.is_closed(),
            Self::MessageDelivery { reply, .. } => reply.is_closed(),
            Self::PendingOutboundTasks { reply, .. } => reply.is_closed(),
            Self::FirstPendingOutbound { reply, .. } => reply.is_closed(),
            Self::OutboundEventAtOrAfter { reply, .. } => reply.is_closed(),
            Self::OutboundRouteStatus { reply, .. } => reply.is_closed(),
            Self::PendingInboxTasks { reply } => reply.is_closed(),
            Self::EarliestInbox { reply, .. } => reply.is_closed(),
            Self::FailedInboxEvents { reply, .. } => reply.is_closed(),
            Self::WaitingInboxEvents { reply, .. } => reply.is_closed(),
            Self::OriginRoute { reply, .. } => reply.is_closed(),
            Self::OriginRouteByRequest { reply, .. } => reply.is_closed(),
            Self::UnknownOriginRoutes { reply } => reply.is_closed(),
            Self::RouteTerms { reply, .. } => reply.is_closed(),
            Self::CoalescedWaitingRoutes { reply, .. } => reply.is_closed(),
            Self::RouteReleaseTerms { reply, .. } => reply.is_closed(),
            Self::InboundEvents { reply, .. } => reply.is_closed(),
            Self::GetWatch { reply, .. } => reply.is_closed(),
            Self::ListWatches { reply, .. } => reply.is_closed(),
            Self::PendingWatchEvents { reply } => reply.is_closed(),
            Self::SettledWatchEvents { reply, .. } => reply.is_closed(),
            Self::Pool { reply, .. } => reply.is_closed(),
            Self::Pools { reply } => reply.is_closed(),
            Self::PoolMachines { reply, .. } => reply.is_closed(),
            Self::PoolMachine { reply, .. } => reply.is_closed(),
            Self::PendingBoot { reply, .. } => reply.is_closed(),
            Self::TemporaryActivity { reply } => reply.is_closed(),
            Self::JobsOfReleasedMachine { reply, .. } => reply.is_closed(),
            Self::GetService { reply, .. } => reply.is_closed(),
            Self::ListServices { reply, .. } => reply.is_closed(),
            Self::StandingRuns { reply, .. } => reply.is_closed(),
            Self::PendingServiceEvents { reply } => reply.is_closed(),
            Self::WorkerThreads { reply } => reply.is_closed(),
            Self::WaitingThreads { reply } => reply.is_closed(),
            Self::OwedTargets { reply } => reply.is_closed(),
            Self::HoldTargets { reply } => reply.is_closed(),
            Self::LineageOfChild { reply, .. } => reply.is_closed(),
            Self::ThreadLinks { reply } => reply.is_closed(),
            Self::LatestReport { reply, .. } => reply.is_closed(),
            Self::OpenReports { reply } => reply.is_closed(),
            Self::HeldRoutes { reply } => reply.is_closed(),
            Self::UnstartedDependentTasks { reply } => reply.is_closed(),
            Self::UnlaunchedTasks { reply } => reply.is_closed(),
            Self::UnlaunchedTask { reply, .. } => reply.is_closed(),
            Self::DependencyStates { reply, .. } => reply.is_closed(),
            Self::ExecutorIdentity { reply, .. } => reply.is_closed(),
            Self::IsEventTask { reply, .. } => reply.is_closed(),
            Self::GetTask { reply, .. } => reply.is_closed(),
            Self::ListTasks { reply, .. } => reply.is_closed(),
            Self::TaskPresentations { reply, .. } => reply.is_closed(),
            Self::NonTerminal { reply } => reply.is_closed(),
            Self::InFlightCount { reply } => reply.is_closed(),
            Self::TaskUsage { reply, .. } => reply.is_closed(),
            Self::OutputPrunedAt { reply, .. } => reply.is_closed(),
            Self::UsageSince { reply, .. } => reply.is_closed(),
            Self::TaskContainer { reply, .. } => reply.is_closed(),
            Self::Reports { reply, .. } => reply.is_closed(),
            Self::Parking { reply, .. } => reply.is_closed(),
            Self::ChainCurrentRun { reply, .. } => reply.is_closed(),

            Self::QueueInterface { .. }
            | Self::LeaseGuardTrip { .. }
            | Self::LeaseGuardEscalate { .. }
            | Self::GpuIdleCommit { .. }
            | Self::InsertJobRoute { .. }
            | Self::ResolveJobRoute { .. }
            | Self::ReleaseHeldJob { .. }
            | Self::PlaceHeldJob { .. }
            | Self::EndPoolJob { .. }
            | Self::UnplaceCiJob { .. }
            | Self::MoveHeldCiJob { .. }
            | Self::RefuseJob { .. }
            | Self::RequestJobCancel { .. }
            | Self::EndHeldJob { .. }
            | Self::AckJobEvent { .. }
            | Self::AcceptJobEvent { .. }
            | Self::SuppressJobNotice { .. }
            | Self::SettleJobEvent { .. }
            | Self::HoldJobEvent { .. }
            | Self::HoldTask { .. }
            | Self::HoldJob { .. }
            | Self::WatchQueue { .. }
            | Self::CheckCommits
            | Self::Optimize { .. }
            | Self::QueueLaunchFailed { .. }
            | Self::QueueDetect { .. }
            | Self::QueueReserve { .. }
            | Self::CiExpire { .. }
            | Self::QueueStop { .. }
            | Self::QueueBeginCleanup { .. }
            | Self::QueueCleanupResult { .. }
            | Self::QueueAbandon { .. }
            | Self::QueueRecordHead { .. }
            | Self::QueueBlocked { .. }
            | Self::QueueCheckDue { .. }
            | Self::InsertCancellationRequest { .. }
            | Self::AcknowledgeCancellation { .. }
            | Self::ReceiveCancellation { .. }
            | Self::FinishExecutorCancellation { .. }
            | Self::BeginOutboundMessage { .. }
            | Self::BindOutboundMessage { .. }
            | Self::ScheduleMessage { .. }
            | Self::CancelScheduledMessage { .. }
            | Self::ClaimDueScheduledMessages { .. }
            | Self::SettleScheduledMessage { .. }
            | Self::RequeueInterruptedScheduledMessages { .. }
            | Self::BindMessageAttempt { .. }
            | Self::CommitMessageReceipt { .. }
            | Self::CompactOldEventPayloads { .. }
            | Self::AcknowledgeOutbound { .. }
            | Self::OrphanOutboundRoute { .. }
            | Self::SettleInboxAttempt { .. }
            | Self::HoldInboxEvent { .. }
            | Self::InsertOriginRoute { .. }
            | Self::UpsertWatch { .. }
            | Self::UpdateWatch { .. }
            | Self::SettleWatchEvent { .. }
            | Self::InsertPool { .. }
            | Self::UpdatePool { .. }
            | Self::SetPoolCost { .. }
            | Self::InsertPoolMachine { .. }
            | Self::ReleasePool { .. }
            | Self::UpdatePoolMachine { .. }
            | Self::JoinPoolMachine { .. }
            | Self::EndJobOfReleasedMachine { .. }
            | Self::InsertService { .. }
            | Self::SetServiceWorker { .. }
            | Self::RequestServiceStop { .. }
            | Self::EndService { .. }
            | Self::SettleServiceEvent { .. }
            | Self::InsertLineage { .. }
            | Self::CloseLink { .. }
            | Self::DetachLink { .. }
            | Self::BeginReport { .. }
            | Self::AdvanceReport { .. }
            | Self::SetHeldPriority { .. }
            | Self::LowerPeak { .. }
            | Self::CancelHeldRoute { .. }
            | Self::BeginHeldLaunch { .. }
            | Self::ReconcileCoalescedWaitingRoutes { .. }
            | Self::RefuseHeldLaunch { .. }
            | Self::ResolveOriginRoute { .. }
            | Self::AcceptInboundEvent { .. }
            | Self::RejectExecution { .. }
            | Self::AbandonExecution { .. }
            | Self::InsertLocalTask { .. }
            | Self::InsertRemoteTask { .. }
            | Self::CasStatus { .. }
            | Self::CasExit { .. }
            | Self::RecordUsage { .. }
            | Self::Vacuum { .. }
            | Self::SetPid { .. }
            | Self::ClaimContainerAdoption { .. }
            | Self::QueueSignalStop { .. }
            | Self::RequestCancel { .. }
            | Self::ProduceAttentionEvent { .. }
            | Self::RecordHostPeak { .. }
            | Self::ProduceMemoryReview { .. } => false,
        }
    }
}

/// Owns `rusqlite::Connection` via `Store`
pub(crate) struct StoreActor;

/// Where the store actor opens its database, and the clock it reads
pub(crate) struct StoreArgs {
    /// SQLite file of this daemon
    pub path: PathBuf,
    /// The daemon's clock; only simulation tests pass another
    pub clock: Clock,
}

impl From<PathBuf> for StoreArgs {
    fn from(path: PathBuf) -> Self {
        Self {
            path,
            clock: Clock::System,
        }
    }
}

/// Longest a loop waiting on [`StoreChanges`] sleeps without a change
///
/// Every commit wakes the loops, so this only bounds a wakeup that was missed
pub(crate) const CHANGE_FALLBACK: Duration = Duration::from_secs(60);

/// How often the actor looks for commits other connections made
///
/// A daemon message after such a commit finds it sooner: a task worker's exit
/// releases its lock, and the task's watch then reads the task here. Each
/// look reads `data_version`, one read transaction
const FOREIGN_CHECK: Duration = Duration::from_secs(1);

/// One loop's wakeup on committed store changes
///
/// The store actor signals every subscriber after each message that changed
/// a row, and when it sees another connection's commit. A signal sent while
/// the loop is busy is kept, so a loop that rereads its pending work after
/// each wakeup never misses a change
pub(crate) struct StoreChanges {
    notify: Arc<Notify>,
}

impl StoreChanges {
    /// Subscribe to the store's changes, retrying until the store answers
    ///
    /// The first wait returns at once, so the loop reads its pending work at start
    pub(crate) async fn subscribe(store: &ActorRef<StoreMsg>) -> Self {
        loop {
            match call(store, |reply| StoreMsg::Subscribe { reply }).await {
                Ok(changes) => return changes,
                Err(error) => {
                    tracing::warn!("subscribe to store changes: {error}");
                    tokio::time::sleep(FOREIGN_CHECK).await;
                }
            }
        }
    }

    /// Changes a simulation signals itself through `notify`
    #[cfg(test)]
    pub(crate) fn from_notify(notify: Arc<Notify>) -> Self {
        Self { notify }
    }

    /// Wait for a change since the last wait, for `deadline`, or for
    /// [`CHANGE_FALLBACK`], whichever comes first
    pub(crate) async fn changed_or(&self, deadline: Option<Instant>) {
        let fallback = Instant::now() + CHANGE_FALLBACK;
        let until = deadline.map_or(fallback, |deadline| deadline.min(fallback));
        tokio::select! {
            () = self.notify.notified() => {}
            () = tokio::time::sleep_until(until) => {}
        }
    }
}

/// The tokio instant of wall time `at`, read against `now`; a time already
/// past is due now
pub(crate) fn instant_at(at: DateTime<Utc>, now: DateTime<Utc>) -> Instant {
    Instant::now() + (at - now).to_std().unwrap_or(Duration::ZERO)
}

/// Execution backend of [`StoreActor`]
pub(crate) enum StoreState {
    /// Dedicated `hb-store` OS thread used by the daemon (`Clock::System`) so
    /// synchronous SQLite work never blocks Tokio async worker threads
    DedicatedThread {
        tx: Option<std::sync::mpsc::Sender<StoreMsg>>,
        stopping: Arc<AtomicBool>,
        thread: Option<std::thread::JoinHandle<()>>,
    },
    /// Inline execution used only under simulated `Clock::Tokio` so paused-time
    /// deterministic simulations do not auto-advance timers across OS-thread hops
    SimulatedInline(Box<StoreWorker>),
}

impl Drop for StoreState {
    fn drop(&mut self) {
        if let Self::DedicatedThread { tx, stopping, .. } = self {
            // signal stop before closing the channel so buffered requests are not executed
            stopping.store(true, Ordering::Release);
            tx.take();
        }
    }
}

/// Store connection and subscriber registry owned by [`StoreActor`]
pub(crate) struct StoreWorker {
    store: Store,
    queue: Option<super::queue::QueueWake>,
    /// Loops waiting on [`StoreChanges`]; a dropped loop's entry goes at the next signal
    subscribers: Vec<Weak<Notify>>,
    /// Other connections' commits as of the last check
    commits: CommitWatch,
}

impl StoreWorker {
    /// Signal every subscriber and the queue when the message just handled
    /// changed a row or another connection committed since the last check
    ///
    /// A read never signals, so a loop whose pass only reads goes back to sleep
    fn publish(&mut self, changes_before: u64, look: Look) {
        let own = self.store.total_changes() != changes_before;
        let foreign = match self.commits.foreign_commit(&self.store, look) {
            Ok(foreign) => foreign,
            // a check that keeps failing must not wake every loop on every
            // message, so the loops' fallback covers it
            Err(error) => {
                tracing::warn!("store commit check: {error}");
                false
            }
        };
        if !own && !foreign {
            return;
        }
        self.subscribers
            .retain(|subscriber| match subscriber.upgrade() {
                Some(notify) => {
                    notify.notify_one();
                    true
                }
                None => false,
            });
        if let Some(queue) = &self.queue {
            queue.wake();
        }
    }
}

impl std::ops::Deref for StoreWorker {
    type Target = Store;
    fn deref(&self) -> &Store {
        &self.store
    }
}

impl std::ops::DerefMut for StoreWorker {
    fn deref_mut(&mut self) -> &mut Store {
        &mut self.store
    }
}

/// Entry point of the dedicated `hb-store` OS thread
fn run_store_thread(
    path: PathBuf,
    clock: Clock,
    rx: std::sync::mpsc::Receiver<StoreMsg>,
    stopping: Arc<AtomicBool>,
    ready: tokio::sync::oneshot::Sender<Result<(), AppError>>,
) {
    let store = match Store::open_daemon(&path) {
        Ok(store) => store.with_clock(clock),
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    let commits = CommitWatch::new(&store);
    if ready.send(Ok(())).is_err() {
        return;
    }
    let mut worker = StoreWorker {
        store,
        queue: None,
        subscribers: Vec::new(),
        commits,
    };
    let mut next_foreign_check = std::time::Instant::now() + FOREIGN_CHECK;
    loop {
        if stopping.load(Ordering::Acquire) {
            break;
        }
        let wait = next_foreign_check.saturating_duration_since(std::time::Instant::now());
        match rx.recv_timeout(wait) {
            Ok(message) => {
                if stopping.load(Ordering::Acquire) {
                    break;
                }
                // the periodic tick reads `data_version`, which no commit can slip past;
                // between ticks, checking the WAL finds most commits sooner
                let now = std::time::Instant::now();
                let look = if now >= next_foreign_check {
                    next_foreign_check = now + FOREIGN_CHECK;
                    Look::Version
                } else {
                    Look::WalChange
                };
                worker.handle(message, look);
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                if stopping.load(Ordering::Acquire) {
                    break;
                }
                let changes_before = worker.store.total_changes();
                worker.publish(changes_before, Look::Version);
                next_foreign_check = std::time::Instant::now() + FOREIGN_CHECK;
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
}

impl Actor for StoreActor {
    type Msg = StoreMsg;
    type State = StoreState;
    type Arguments = StoreArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        StoreArgs { path, clock }: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        if matches!(clock, Clock::Tokio { .. }) {
            let store = Store::open_daemon(&path)?.with_clock(clock);
            let commits = CommitWatch::new(&store);
            // under simulated Tokio time, drive foreign-commit checks from the paused clock
            myself.send_interval(FOREIGN_CHECK, || StoreMsg::CheckCommits);
            return Ok(StoreState::SimulatedInline(Box::new(StoreWorker {
                store,
                queue: None,
                subscribers: Vec::new(),
                commits,
            })));
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let stopping = Arc::new(AtomicBool::new(false));
        let thread_stopping = Arc::clone(&stopping);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let thread = std::thread::Builder::new()
            .name("hb-store".into())
            .spawn(move || run_store_thread(path, clock, rx, thread_stopping, ready_tx))?;
        match ready_rx.await {
            Ok(Ok(())) => Ok(StoreState::DedicatedThread {
                tx: Some(tx),
                stopping,
                thread: Some(thread),
            }),
            Ok(Err(error)) => {
                let _ = tokio::task::spawn_blocking(move || thread.join()).await;
                Err(error.into())
            }
            Err(_) => {
                let _ = tokio::task::spawn_blocking(move || thread.join()).await;
                Err(AppError::Internal {
                    message: "store worker thread stopped during startup".into(),
                }
                .into())
            }
        }
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        message: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match state {
            StoreState::DedicatedThread { tx, .. } => {
                if message.is_dropped_read() {
                    return Ok(());
                }
                let Some(tx) = tx else {
                    return Err(AppError::Internal {
                        message: "store worker channel is closed".into(),
                    }
                    .into());
                };
                tx.send(message).map_err(|_| AppError::Internal {
                    message: "store worker thread exited".into(),
                })?;
            }
            StoreState::SimulatedInline(worker) => {
                let look = match message {
                    StoreMsg::CheckCommits => Look::Version,
                    _ => Look::WalChange,
                };
                worker.handle(message, look);
            }
        }
        Ok(())
    }

    async fn post_stop(
        &self,
        _myself: ActorRef<Self::Msg>,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        if let StoreState::DedicatedThread {
            tx,
            stopping,
            thread,
        } = state
        {
            stopping.store(true, Ordering::Release);
            tx.take();
            if let Some(thread) = thread.take() {
                let _ = tokio::task::spawn_blocking(move || thread.join()).await;
            }
        }
        Ok(())
    }
}

impl StoreWorker {
    fn handle(&mut self, message: StoreMsg, look: Look) {
        if message.is_dropped_read() {
            // still honor a periodic foreign-commit tick attached to this dequeued item
            if matches!(look, Look::Version) {
                let changes_before = self.total_changes();
                self.publish(changes_before, look);
            }
            return;
        }
        let state = self;
        let changes_before = state.total_changes();
        match message {
            StoreMsg::QueueEvents { job, reply } => send_reply(reply, state.job_events(job)),
            StoreMsg::QueueInterface {
                machine,
                request,
                env,
                protocol,
                memory,
                reply,
            } => send_reply(
                reply,
                state.queue_request_at(machine, &request, &env, protocol, memory),
            ),
            StoreMsg::GpuIdleTargets {
                machine,
                now,
                reply,
            } => send_reply(reply, state.gpu_idle_targets(machine, now)),
            StoreMsg::LeaseGuardTargets { machine, reply } => {
                send_reply(reply, state.lease_guard_targets(machine));
            }
            StoreMsg::LeaseGuardTrip {
                task,
                gpu_uuid,
                idle_since,
                idle_after,
                now,
                reply,
            } => send_reply(
                reply,
                state.commit_lease_trip(task, gpu_uuid, idle_since, idle_after, now),
            ),
            StoreMsg::LeaseGuardEscalate { task, now, reply } => {
                send_reply(reply, state.escalate_lease_yield(task, now));
            }
            StoreMsg::GpuIdleCommit {
                task,
                watch,
                source,
                alert,
                now,
                reply,
            } => send_reply(
                reply,
                state.commit_gpu_idle(task, *watch, source, alert.map(|alert| *alert), now),
            ),
            StoreMsg::JobRoute { job, reply } => send_reply(reply, state.job_route(job)),
            StoreMsg::JobFinalEvent { job, reply } => send_reply(reply, state.job_final_event(job)),
            StoreMsg::HeldJobRoutes { reply } => send_reply(reply, state.held_job_routes()),
            StoreMsg::ReleaseHeldJob { job, reply } => {
                send_reply(reply, state.release_held_job(job));
            }
            StoreMsg::PlaceHeldJob {
                job,
                authority,
                reply,
            } => send_reply(reply, state.place_held_job(job, authority)),
            StoreMsg::UnplaceCiJob { job, reply } => send_reply(reply, state.unplace_ci_job(job)),
            StoreMsg::EndPoolJob { job, ending, reply } => {
                send_reply(reply, state.end_pool_job(job, ending));
            }
            StoreMsg::MoveHeldCiJob {
                job,
                machine,
                authority,
                priority,
                reply,
            } => send_reply(
                reply,
                state.move_held_ci_job(job, machine, authority, priority),
            ),
            StoreMsg::RefuseJob {
                job,
                refusal,
                reply,
            } => send_reply(reply, state.refuse_job(job, refusal)),
            StoreMsg::RequestJobCancel {
                job,
                authority,
                reply,
            } => {
                send_reply(reply, state.request_job_cancel(job, authority));
            }
            StoreMsg::EndHeldJob { job, ending, reply } => {
                send_reply(reply, state.end_held_job(job, ending));
            }
            StoreMsg::InsertJobRoute { route, reply } => {
                send_reply(reply, state.insert_job_route(&route))
            }
            StoreMsg::ResolveJobRoute {
                job,
                submission,
                target,
                reply,
            } => send_reply(reply, state.resolve_job_route(job, submission, target)),
            StoreMsg::PendingJobOutbox { reply } => send_reply(reply, state.pending_job_outbox()),
            StoreMsg::AckJobEvent { job, seq, reply } => {
                send_reply(reply, state.acknowledge_job_event(job, seq))
            }
            StoreMsg::AcceptJobEvent { event, reply } => {
                send_reply(reply, state.accept_job_event(&event))
            }
            StoreMsg::PendingJobInbox { reply } => send_reply(reply, state.pending_job_inbox()),
            StoreMsg::JobNoticeOvertaken { job, seq, reply } => {
                send_reply(reply, state.job_notice_overtaken(job, seq))
            }
            StoreMsg::SuppressJobNotice { job, seq, reply } => {
                send_reply(reply, state.suppress_job_notice(job, seq))
            }
            StoreMsg::SettledJobEvents { job, reply } => {
                send_reply(reply, state.settled_job_events(job))
            }
            StoreMsg::SettleJobEvent { job, seq, reply } => {
                send_reply(reply, state.settle_job_event(job, seq))
            }
            StoreMsg::HoldJobEvent { job, seq, reply } => {
                send_reply(reply, state.hold_job_event(job, seq))
            }
            StoreMsg::HoldTask {
                task,
                thread,
                reply,
            } => send_reply(reply, state.hold_task(task, thread, state.now())),
            StoreMsg::HoldJob { job, thread, reply } => {
                send_reply(reply, state.hold_job(job, thread, state.now()))
            }
            StoreMsg::SleepHold { target, reply } => send_reply(reply, state.sleep_hold(target)),
            StoreMsg::ThreadSleeps { thread, reply } => {
                send_reply(reply, state.thread_sleeps(thread))
            }
            StoreMsg::SleepingThreads { reply } => send_reply(reply, state.sleeping_threads()),
            StoreMsg::WatchQueue { queue } => state.queue = Some(queue),
            StoreMsg::Subscribe { reply } => {
                let notify = Arc::new(Notify::new());
                // the subscriber's first wait returns, so it reads its work at start
                notify.notify_one();
                state.subscribers.push(Arc::downgrade(&notify));
                send_reply(reply, Ok(StoreChanges { notify }));
            }
            StoreMsg::CheckCommits => {}
            StoreMsg::Optimize { reply } => send_reply(reply, state.optimize()),
            #[cfg(test)]
            StoreMsg::WorkerThreadName { reply } => {
                send_reply(reply, std::thread::current().name().map(str::to_owned));
            }
            StoreMsg::NextCiKill { machine, reply } => {
                send_reply(reply, state.next_ci_kill(machine));
            }
            StoreMsg::QueueLaunchFailed {
                machine,
                job,
                resource,
                task,
                message,
                now,
                reply,
            } => {
                send_reply(
                    reply,
                    state.fail_job_launch(machine, job, resource, task, message, now),
                );
            }
            StoreMsg::QueueDetect {
                machine,
                detected,
                reply,
            } => send_reply(reply, state.ensure_detected_resources(machine, &detected)),
            StoreMsg::QueueSnapshot {
                machine,
                now,
                thresholds,
                reply,
            } => send_reply(reply, state.queue_snapshot(machine, now, thresholds)),
            StoreMsg::MemoryClaims { machine, reply } => {
                send_reply(reply, state.memory_claims(machine));
            }
            StoreMsg::SampledRuns { machine, reply } => {
                send_reply(reply, state.sampled_runs(machine));
            }
            StoreMsg::RecordHostPeak { task, bytes, reply } => {
                send_reply(reply, state.record_host_peak(task, bytes));
            }
            StoreMsg::QueueResources { machine, reply } => {
                send_reply(reply, state.resources_on(machine))
            }
            StoreMsg::QueueJob { id, reply } => send_reply(reply, state.job(id)),
            StoreMsg::QueueJobEnv { id, reply } => send_reply(reply, state.job_env(id)),
            StoreMsg::QueueCheckpoint { task, reply } => {
                send_reply(reply, state.run_checkpoint(task))
            }
            StoreMsg::QueueReserve {
                machine,
                job,
                resource,
                task,
                binary,
                checkout,
                now,
                reply,
            } => send_reply(
                reply,
                match &checkout {
                    Some(checkout) => state
                        .reserve_checkout_run(machine, job, resource, task, binary, checkout, now),
                    None => state.reserve_run(machine, job, resource, task, binary, now),
                },
            ),
            StoreMsg::CiPools {
                machine,
                now,
                reply,
            } => send_reply(reply, state.ci_pools(machine, now)),
            StoreMsg::CiExpire {
                machine,
                now,
                reply,
            } => send_reply(reply, state.expire_ci_runs(machine, now)),
            StoreMsg::CiSlotList { machine, reply } => {
                send_reply(reply, state.ci_slot_list(machine));
            }
            StoreMsg::QueueStop { stop, now, reply } => {
                send_reply(reply, state.commit_preemption(stop, now))
            }
            StoreMsg::QueueBeginCleanup {
                resource,
                task,
                reply,
            } => send_reply(reply, state.begin_cleanup_attempt(resource, task)),
            StoreMsg::QueueCleanupResult {
                resource,
                task,
                attempt,
                result,
                reply,
            } => send_reply(
                reply,
                state.apply_cleanup_result(resource, task, attempt, result),
            ),
            StoreMsg::QueueAbandon {
                resource,
                task,
                reply,
            } => send_reply(reply, state.abandon_launch(resource, task)),
            StoreMsg::QueueRecordHead {
                machine,
                head,
                reply,
            } => send_reply(reply, state.record_blocked_head(machine, head)),
            StoreMsg::QueueBlocked {
                machine,
                episode,
                thresholds,
                now,
                reply,
            } => send_reply(
                reply,
                state.produce_job_blocked(machine, episode, thresholds, now),
            ),
            StoreMsg::QueueProtected { reply } => send_reply(reply, state.cleanup_protected_pids()),
            StoreMsg::QueueTaskJob { task, reply } => send_reply(reply, state.job_run_link(task)),
            StoreMsg::QueueCheckDue { task, reply } => {
                send_reply(reply, state.produce_job_check_due(task))
            }

            StoreMsg::InsertCancellationRequest { request, reply } => {
                send_reply(reply, state.insert_cancellation_request(request));
            }
            StoreMsg::GetCancellationRequest { task, reply } => {
                send_reply(reply, state.cancellation_request(task));
            }
            StoreMsg::PendingCancellationRequests { reply } => {
                send_reply(reply, state.pending_cancellation_requests());
            }
            StoreMsg::AcknowledgeCancellation { receipt, reply } => {
                send_reply(reply, state.acknowledge_cancellation(&receipt));
            }
            StoreMsg::ReceiveCancellation { request, reply } => {
                send_reply(reply, state.receive_cancellation(request));
            }
            StoreMsg::PendingExecutorCancellations { reply } => {
                send_reply(reply, state.pending_executor_cancellations());
            }
            StoreMsg::FinishExecutorCancellation {
                cancellation,
                state: result,
                reply,
            } => {
                send_reply(
                    reply,
                    state.finish_executor_cancellation(cancellation, result),
                );
            }
            StoreMsg::BeginOutboundMessage { request, reply } => {
                send_reply(reply, state.begin_outbound_message(&request));
            }
            StoreMsg::BindOutboundMessage {
                request,
                destination_machine,
                recipient,
                reply,
            } => send_reply(
                reply,
                state.bind_outbound_message(&request, destination_machine, &recipient),
            ),
            StoreMsg::ScheduleMessage {
                request,
                now,
                reply,
            } => send_reply(reply, state.schedule_message(request, now)),
            StoreMsg::ScheduledMessages {
                include_closed,
                reply,
            } => send_reply(reply, state.scheduled_messages(include_closed)),
            StoreMsg::CancelScheduledMessage { id, now, reply } => {
                send_reply(reply, state.cancel_scheduled_message(id, now));
            }
            StoreMsg::ClaimDueScheduledMessages { now, active, reply } => {
                send_reply(
                    reply,
                    state.claim_due_scheduled_messages_active(now, &active),
                );
            }
            StoreMsg::SettleScheduledMessage {
                id,
                outcome,
                now,
                reply,
            } => send_reply(reply, state.settle_scheduled_message(id, outcome, now)),
            StoreMsg::RequeueInterruptedScheduledMessages { now, reply } => {
                send_reply(reply, state.requeue_interrupted_scheduled_messages(now));
            }
            StoreMsg::MessageDelivery { id, reply } => {
                send_reply(reply, state.message_delivery(id));
            }
            StoreMsg::BindMessageAttempt { attempt, reply } => {
                send_reply(reply, state.bind_message_attempt(&attempt));
            }
            StoreMsg::CommitMessageReceipt { receipt, reply } => {
                send_reply(reply, state.commit_message_receipt(&receipt));
            }
            StoreMsg::PendingOutboundTasks {
                local,
                group,
                reply,
            } => send_reply(
                reply,
                state
                    .pending_outbound_group(Some((local, group)))
                    .map_err(event_error),
            ),
            StoreMsg::CompactOldEventPayloads { reply } => send_reply(
                reply,
                state.compact_old_event_payloads().map_err(event_error),
            ),
            StoreMsg::FirstPendingOutbound { id, reply } => {
                send_reply(reply, state.first_pending_outbound(id).map_err(event_error))
            }
            StoreMsg::OutboundEventAtOrAfter { id, seq, reply } => send_reply(
                reply,
                state
                    .outbound_event_at_or_after(id, seq)
                    .map_err(event_error),
            ),
            StoreMsg::AcknowledgeOutbound { id, seq, reply } => send_reply(
                reply,
                state
                    .mark_outbound_acknowledged(id, seq)
                    .map_err(event_error),
            ),
            StoreMsg::OrphanOutboundRoute { id, reply } => {
                send_reply(reply, state.orphan_outbound_route(id).map_err(event_error))
            }
            StoreMsg::OutboundRouteStatus { id, reply } => {
                send_reply(reply, state.outbound_route_status(id).map_err(event_error))
            }
            StoreMsg::PendingInboxTasks { reply } => {
                send_reply(reply, state.pending_inbox_tasks().map_err(event_error))
            }
            StoreMsg::EarliestInbox { id, reply } => send_reply(
                reply,
                state.earliest_unsettled_inbox(id).map_err(event_error),
            ),
            StoreMsg::ReserveInboxAttempt { id, seq, reply } => send_reply(
                reply,
                state.reserve_inbox_attempt(id, seq).map_err(event_error),
            ),
            StoreMsg::SettleInboxAttempt {
                id,
                seq,
                outcome,
                reply,
            } => send_reply(
                reply,
                state
                    .settle_inbox_attempt(id, seq, outcome)
                    .map_err(event_error),
            ),
            StoreMsg::HoldInboxEvent { id, seq, reply } => {
                send_reply(reply, state.hold_inbox_event(id, seq).map_err(event_error))
            }
            StoreMsg::FailedInboxEvents { id, reply } => {
                send_reply(reply, state.failed_inbox_events(id).map_err(event_error))
            }
            StoreMsg::WaitingInboxEvents { id, reply } => {
                send_reply(reply, state.waiting_inbox_events(id).map_err(event_error))
            }
            StoreMsg::OriginRoute { id, reply } => send_reply(
                reply,
                state.origin_route_by_task(id).map_err(identity_error),
            ),
            StoreMsg::OriginRouteByRequest { request, reply } => send_reply(
                reply,
                state
                    .origin_route_by_request(request)
                    .map_err(identity_error),
            ),
            StoreMsg::UnknownOriginRoutes { reply } => {
                send_reply(reply, state.unknown_origin_routes().map_err(identity_error))
            }
            StoreMsg::InsertOriginRoute {
                route,
                terms,
                priority,
                gate,
                supersede_older,
                reply,
            } => send_reply(
                reply,
                state
                    .insert_origin_route_admitting(&route, &terms, priority, gate, supersede_older)
                    .map_err(identity_error),
            ),
            StoreMsg::RouteTerms { id, reply } => {
                send_reply(reply, state.route_terms(id).map_err(identity_error));
            }
            StoreMsg::CoalescedWaitingRoutes {
                key,
                execution_machine,
                newer,
                reply,
            } => send_reply(
                reply,
                state.coalesced_waiting_routes(&key, execution_machine, newer),
            ),
            StoreMsg::ReconcileCoalescedWaitingRoutes { reply } => {
                send_reply(reply, state.reconcile_coalesced_waiting_routes());
            }
            StoreMsg::RouteReleaseTerms { id, reply } => {
                send_reply(reply, state.route_release_terms(id));
            }
            StoreMsg::InboundEvents { id, reply } => {
                send_reply(reply, state.inbound_events(id).map_err(event_error));
            }
            StoreMsg::WaitingThreads { reply } => send_reply(reply, state.waiting_threads()),
            StoreMsg::OwedTargets { reply } => send_reply(reply, state.owed_targets()),
            StoreMsg::HoldTargets { reply } => send_reply(reply, state.hold_targets()),
            StoreMsg::InsertLineage { lineage, reply } => {
                send_reply(reply, state.insert_lineage(&lineage));
            }
            StoreMsg::LineageOfChild { child, reply } => {
                send_reply(reply, state.lineage_of_child(&child));
            }
            StoreMsg::ThreadLinks { reply } => send_reply(reply, state.thread_links()),
            StoreMsg::CloseLink { id, now, reply } => send_reply(reply, state.close_link(id, now)),
            StoreMsg::DetachLink { id, now, reply } => {
                send_reply(reply, state.detach_link(id, now));
            }
            StoreMsg::BeginReport { report, reply } => {
                send_reply(reply, state.begin_report(&report));
            }
            StoreMsg::LatestReport { id, reply } => send_reply(reply, state.latest_report(id)),
            StoreMsg::OpenReports { reply } => send_reply(reply, state.open_reports()),
            StoreMsg::AdvanceReport {
                id,
                seq,
                next,
                reply,
            } => {
                send_reply(reply, state.advance_report(id, seq, next));
            }
            StoreMsg::UpsertWatch { watch, reply } => send_reply(reply, state.upsert_watch(&watch)),
            StoreMsg::GetWatch { id, reply } => send_reply(reply, state.watch_record(id)),
            StoreMsg::ListWatches {
                caller,
                ended,
                reply,
            } => send_reply(reply, state.watch_records(caller, ended)),
            StoreMsg::UpdateWatch { id, update, reply } => {
                send_reply(reply, state.update_watch(id, update, state.now()));
            }
            StoreMsg::PendingWatchEvents { reply } => {
                send_reply(reply, state.pending_watch_events());
            }
            StoreMsg::SettleWatchEvent {
                id,
                seq,
                delivery,
                reply,
            } => send_reply(
                reply,
                state.settle_watch_event(id, seq, &delivery, state.now()),
            ),
            StoreMsg::SettledWatchEvents { id, reply } => {
                send_reply(reply, state.settled_watch_events(id));
            }
            StoreMsg::InsertPool { pool, reply } => send_reply(reply, state.insert_pool(&pool)),
            StoreMsg::Pool { name, reply } => send_reply(reply, state.pool(&name)),
            StoreMsg::Pools { reply } => send_reply(reply, state.pools()),
            StoreMsg::UpdatePool { pool, reply } => send_reply(reply, state.update_pool(&pool)),
            StoreMsg::SetPoolCost {
                pool,
                run_request,
                cost,
                reply,
            } => send_reply(reply, state.set_pool_cost(&pool, run_request, &cost)),
            StoreMsg::PoolMachines { pool, reply } => {
                send_reply(reply, state.pool_machines(&pool));
            }
            StoreMsg::PoolMachine { slot, reply } => send_reply(reply, state.pool_machine(slot)),
            StoreMsg::InsertPoolMachine {
                machine,
                boot,
                reply,
            } => {
                send_reply(reply, state.insert_pool_machine(&machine, &boot));
            }
            StoreMsg::PendingBoot { slot, reply } => send_reply(reply, state.pending_boot(slot)),
            StoreMsg::ReleasePool { name, end, reply } => {
                send_reply(reply, state.release_pool(&name, end));
            }
            StoreMsg::UpdatePoolMachine { machine, reply } => {
                send_reply(reply, state.update_pool_machine(&machine));
            }
            StoreMsg::JoinPoolMachine {
                machine,
                admission,
                reply,
            } => {
                // a caller timeout does not cancel a store write
                let result = state
                    .update_pool_machine(&machine)
                    .map(|()| admission.commit());
                send_reply(reply, result);
            }
            StoreMsg::TemporaryActivity { reply } => send_reply(reply, state.temporary_activity()),
            StoreMsg::JobsOfReleasedMachine { machine, reply } => {
                send_reply(reply, state.jobs_of_released_machine(machine));
            }
            StoreMsg::EndJobOfReleasedMachine {
                job,
                machine,
                released,
                policy,
                reply,
            } => send_reply(
                reply,
                state.end_job_of_released_machine(job, machine, &released, &policy),
            ),
            StoreMsg::InsertService { service, reply } => {
                send_reply(reply, state.insert_service(&service));
            }
            StoreMsg::SetServiceWorker { id, pid, reply } => {
                send_reply(reply, state.set_service_worker(id, pid));
            }
            StoreMsg::GetService { id, reply } => send_reply(reply, state.service_record(id)),
            StoreMsg::ListServices {
                owner,
                ended,
                reply,
            } => send_reply(reply, state.service_records(owner, ended)),
            StoreMsg::StandingRuns { name, limit, reply } => {
                send_reply(reply, state.standing_runs(&name, limit));
            }
            StoreMsg::RequestServiceStop { id, request, reply } => {
                send_reply(reply, state.request_service_stop(id, request));
            }
            StoreMsg::EndService { id, ending, reply } => {
                send_reply(reply, state.end_service(id, ending));
            }
            StoreMsg::PendingServiceEvents { reply } => {
                send_reply(reply, state.pending_service_events());
            }
            StoreMsg::SettleServiceEvent {
                id,
                delivery,
                reply,
            } => send_reply(
                reply,
                state.settle_service_event(id, &delivery, state.now()),
            ),
            StoreMsg::WorkerThreads { reply } => send_reply(reply, state.worker_threads()),
            StoreMsg::HeldRoutes { reply } => send_reply(reply, state.held_routes()),
            StoreMsg::SetHeldPriority {
                task,
                priority,
                reply,
            } => send_reply(reply, state.set_held_priority(task, priority)),
            StoreMsg::LowerPeak { task, peak, reply } => {
                send_reply(reply, state.lower_peak(task, peak));
            }
            StoreMsg::UnstartedDependentTasks { reply } => {
                send_reply(reply, state.unstarted_dependent_tasks());
            }
            StoreMsg::UnlaunchedTasks { reply } => send_reply(reply, state.unlaunched_tasks()),
            StoreMsg::UnlaunchedTask { id, reply } => send_reply(reply, state.unlaunched_task(id)),
            StoreMsg::DependencyStates { ids, reply } => {
                send_reply(reply, state.dependency_states(&ids));
            }
            StoreMsg::CancelHeldRoute { id, cause, reply } => {
                send_reply(reply, state.cancel_held_route(id, cause));
            }
            StoreMsg::BeginHeldLaunch { id, reply } => {
                send_reply(reply, state.begin_held_launch(id));
            }
            StoreMsg::RefuseHeldLaunch { id, reason, reply } => {
                send_reply(reply, state.refuse_held_launch(id, &reason));
            }
            StoreMsg::ResolveOriginRoute { id, outcome, reply } => send_reply(
                reply,
                state
                    .resolve_origin_route(id, outcome)
                    .map_err(identity_error),
            ),
            StoreMsg::AcceptInboundEvent { event, reply } => {
                send_reply(
                    reply,
                    state.accept_inbound_event(&event).map_err(event_error),
                );
            }
            StoreMsg::ExecutorIdentity { id, reply } => {
                send_reply(reply, state.executor_identity(id).map_err(identity_error))
            }
            StoreMsg::RejectExecution { tombstone, reply } => send_reply(
                reply,
                state
                    .reject_execution(&tombstone)
                    .map_err(|error| match error {
                        IdentityError::Conflict => AppError::ClusterTaskConflict {
                            task: tombstone.task,
                        },
                        other => identity_error(other),
                    }),
            ),
            StoreMsg::AbandonExecution {
                id,
                origin,
                execution,
                reply,
            } => send_reply(
                reply,
                state
                    .abandon_before_acceptance(id, origin, execution)
                    .map_err(|error| match error {
                        IdentityError::Conflict => AppError::ClusterTaskConflict { task: id },
                        other => identity_error(other),
                    }),
            ),
            StoreMsg::InsertLocalTask {
                row,
                spec,
                machine,
                admission,
                codex,
                reply,
            } => {
                send_reply(
                    reply,
                    state.admit_local_task(&row, &spec, machine, &admission, codex),
                );
            }
            StoreMsg::InsertRemoteTask {
                row,
                spec,
                origin,
                execution,
                reply,
            } => {
                send_reply(
                    reply,
                    state.insert_remote_task(&row, &spec, origin, execution),
                );
            }
            StoreMsg::IsEventTask { id, reply } => send_reply(reply, state.is_event_task(id)),
            StoreMsg::GetTask { id, reply } => send_reply(reply, state.get_task(id)),
            StoreMsg::ListTasks {
                statuses,
                thread,
                limit,
                reply,
            } => send_reply(
                reply,
                match limit {
                    Some(limit) => state.list_newest_tasks(&statuses, thread, limit),
                    None => state.list_tasks(&statuses, thread),
                },
            ),
            StoreMsg::TaskPresentations { ids, reply } => {
                send_reply(reply, state.task_presentations(&ids));
            }
            StoreMsg::NonTerminal { reply } => send_reply(reply, state.non_terminal()),
            StoreMsg::InFlightCount { reply } => send_reply(reply, state.in_flight_count()),
            StoreMsg::CasStatus {
                id,
                from,
                to,
                worker_thread,
                reply,
            } => send_reply(
                reply,
                state.cas_status_with_worker_thread(id, from, to, worker_thread),
            ),
            StoreMsg::CasExit {
                id,
                from,
                reason,
                evidence,
                worker_thread,
                reply,
            } => send_reply(
                reply,
                state.cas_exit_with_evidence(id, from, &reason, evidence, worker_thread),
            ),
            StoreMsg::RecordUsage { id, usage, reply } => {
                send_reply(reply, state.record_task_usage(id, &usage));
            }
            StoreMsg::TaskUsage { id, reply } => send_reply(reply, state.task_usage(id)),
            StoreMsg::OutputPrunedAt { id, reply } => send_reply(
                reply,
                state.pruned_at(crate::retention::OutputKind::Task, id.0),
            ),
            StoreMsg::Vacuum { reply } => send_reply(reply, state.vacuum()),
            StoreMsg::UsageSince {
                since,
                thread,
                reply,
            } => send_reply(reply, state.usage_since(since, thread)),
            StoreMsg::SetPid { id, pid, reply } => send_reply(reply, state.set_pid(id, pid)),
            StoreMsg::ClaimContainerAdoption { id, limit, reply } => {
                send_reply(reply, state.claim_task_container_adoption(id, limit));
            }
            StoreMsg::TaskContainer { id, reply } => send_reply(reply, state.task_container(id)),
            StoreMsg::RequestCancel { id, reply } => send_reply(reply, state.request_cancel(id)),
            StoreMsg::QueueSignalStop { id, reply } => {
                send_reply(reply, state.signal_committed_run_stop(id))
            }
            StoreMsg::ProduceAttentionEvent { id, reply } => {
                send_reply(reply, state.produce_attention_event(id));
            }
            StoreMsg::ProduceMemoryReview { id, review, reply } => {
                send_reply(reply, state.produce_memory_review(id, review));
            }
            StoreMsg::Reports { id, reply } => send_reply(reply, state.reports(id)),
            StoreMsg::Parking { id, reply } => send_reply(reply, state.parking(id)),
            StoreMsg::ChainCurrentRun { id, reply } => {
                send_reply(reply, state.chain_current_run(id));
            }
        }
        state.publish(changes_before, look);
    }
}

#[cfg(test)]
mod tests;
