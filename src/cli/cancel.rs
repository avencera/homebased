//! `homebased cancel <id>`: cancel a task or GPU queue or CI job, or stop a
//! service, by id alone

use std::process::ExitCode;

use uuid::Uuid;

use super::Ctx;
use super::resource::{self, JobCommand, MachineArgs, ResourceCommand};
use super::service::{self, ServiceCommand};
use super::task::{self, TaskCommand};
use crate::domain::TaskId;
use crate::error::AppError;
use crate::queue::JobId;
use crate::service::ServiceId;

/// Cancel whatever `id` names, as `task cancel`, `resource job cancel`, or
/// `service stop` would
///
/// Ids of the three kinds never collide, so the first kind that knows the id
/// owns it. Services and jobs answer from this machine, while a task this
/// machine does not know is looked up across Fleet, so tasks go last and an
/// unreachable machine cannot refuse a job or service id
pub(super) async fn run(ctx: &Ctx, id: Uuid) -> Result<ExitCode, AppError> {
    let stopped = service::run(
        ctx,
        ServiceCommand::Stop {
            id: ServiceId::from_uuid(id),
        },
    )
    .await;
    if !is_unknown(&stopped, "service_not_found") {
        return stopped;
    }
    let cancelled = resource::run(
        ctx,
        ResourceCommand::Job {
            command: JobCommand::Cancel {
                job: JobId::from_uuid(id),
                operation_id: None,
                machine: MachineArgs { machine: None },
            },
        },
    )
    .await;
    if !is_unknown(&cancelled, "job_not_found") {
        return cancelled;
    }
    task::run(ctx, TaskCommand::Cancel { id: TaskId(id) }).await
}

fn is_unknown(result: &Result<ExitCode, AppError>, code: &str) -> bool {
    matches!(result, Err(error) if error.code() == code)
}
