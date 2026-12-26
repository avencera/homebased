use serde_json::json;
use tempfile::tempdir;

use super::recovery::{StartupRecoveryAction, startup_recovery_action};
use super::{
    SUPERVISOR_TEST_LOCK, SupervisorActor, SupervisorArgs, SupervisorMsg, callback_executable,
};
use crate::daemon::actors::{StoreMsg, call};
use crate::domain::{ProcessStatus, TaskEnv, TaskId, TaskRow, TaskWorkload, Workload};
use crate::error::AppError;
use crate::home::{Home, LockMode, flock_exclusive};
use crate::machine::{MachineId, load_or_create_machine_id};
use crate::spec::{NormalizedSpec, NormalizedWorkload};
use crate::store::{NewTask, Store, new_queued_task};
use crate::submission::{
    CallbackContext, CallbackExecutable, ExecutionRecord, ExecutorIdentity, OriginRoute, RequestId,
};
use ractor::{Actor, ActorRef};
use std::path::PathBuf;

fn echo_command() -> NormalizedSpec {
    serde_json::from_value(json!({
        "api_version": 1,
        "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431",
        "name": "supervisor test",
        "cwd": "/tmp",
        "timeout": "4h",
        "workload": { "type": "task", "command": ["/bin/echo", "hello"] }
    }))
    .unwrap()
}

fn command_task_row(id: TaskId, spec: &NormalizedSpec, path: String, binary: &str) -> TaskRow {
    let NormalizedWorkload::Task(workload) = &spec.workload else {
        panic!("supervisor test must use a command workload");
    };

    new_queued_task(NewTask {
        id,
        name: spec.name.clone(),
        thread: spec.thread,
        workload: Workload::Task(TaskWorkload {
            command: workload.command.clone(),
            envrc: crate::envrc::EnvrcPolicy::Load,
        }),
        cwd: spec.cwd.clone(),
        timeout: spec.timeout,
        env: TaskEnv {
            path,
            home: "/tmp".into(),
        },
        binary: binary.into(),
    })
}

fn configure_task_runner() {
    crate::runner::set_task_run_executable_for_tests(crate::test_support::homebased_binary());
}

async fn acquire_runner_lock_after_task_exit(home: &Home, task_id: TaskId) -> std::fs::File {
    let lock_path = home.task_paths(task_id).runner_lock;
    tokio::task::spawn_blocking(move || flock_exclusive(&lock_path, LockMode::Blocking))
        .await
        .unwrap()
        .unwrap()
}

async fn stop_supervisor(
    supervisor: ActorRef<SupervisorMsg>,
    handle: ractor::concurrency::JoinHandle<()>,
) {
    supervisor.stop(None);
    let _ = handle.await;
}

#[tokio::test]
async fn losing_the_waiter_stops_the_supervisor() {
    let _guard = SUPERVISOR_TEST_LOCK.lock().await;
    let directory = tempdir().unwrap();
    let home = Home::resolve(Some(directory.path().to_path_buf())).unwrap();
    home.ensure().unwrap();
    let (supervisor, handle) =
        SupervisorActor::spawn(None, SupervisorActor, SupervisorArgs::new(home, None))
            .await
            .unwrap();
    let waiter = supervisor
        .get_children()
        .into_iter()
        .find(|child| child.is_message_type_of::<crate::daemon::actors::WaiterMsg>() == Some(true))
        .unwrap();
    waiter.stop(None);
    tokio::time::timeout(std::time::Duration::from_secs(2), handle)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(supervisor.get_status(), ractor::ActorStatus::Stopped);
}

#[tokio::test]
async fn direct_launch_still_starts_its_command() {
    let _guard = SUPERVISOR_TEST_LOCK.lock().await;
    configure_task_runner();
    let directory = tempdir().unwrap();
    let home = Home::resolve(Some(directory.path().to_path_buf())).unwrap();
    home.ensure().unwrap();
    let spec = echo_command();
    let id = TaskId::new();
    let row = command_task_row(id, &spec, "/bin".into(), "/bin/echo");
    home.prepare_task(id).unwrap();

    let (supervisor, handle) = SupervisorActor::spawn(
        None,
        SupervisorActor,
        SupervisorArgs::new(home.clone(), None),
    )
    .await
    .unwrap();
    call(&supervisor, |reply| SupervisorMsg::Launch {
        row: Box::new(row),
        spec: Box::new(spec),
        admission: crate::store::LocalAdmission::Submitted {
            request: RequestId::new(),
            after: None,
            priority: crate::queue::Priority::default(),
        },
        reply,
    })
    .await
    .unwrap();
    let runner_lock = acquire_runner_lock_after_task_exit(&home, id).await;
    assert_eq!(
        std::fs::read_to_string(home.task_paths(id).output).unwrap(),
        "hello\n"
    );
    let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
        .await
        .unwrap();
    let row = call(&store, |reply| StoreMsg::GetTask { id, reply })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status(), ProcessStatus::Succeeded);

    drop(runner_lock);
    stop_supervisor(supervisor, handle).await;
}

#[tokio::test]
async fn resume_local_starts_a_committed_row_whose_launch_stopped() {
    let _guard = SUPERVISOR_TEST_LOCK.lock().await;
    configure_task_runner();
    let directory = tempdir().unwrap();
    let home = Home::resolve(Some(directory.path().to_path_buf())).unwrap();
    home.ensure().unwrap();
    let spec = echo_command();
    let id = TaskId::new();
    let row = command_task_row(id, &spec, "/bin".into(), "/bin/echo");
    home.prepare_task(id).unwrap();
    let (supervisor, handle) = SupervisorActor::spawn(
        None,
        SupervisorActor,
        SupervisorArgs::new(home.clone(), None),
    )
    .await
    .unwrap();
    // the row commits under its request after startup recovery ran, as when the
    // submit's caller timed out and the supervisor never spawned the worker
    let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
        .await
        .unwrap();
    let machine = load_or_create_machine_id(&home).unwrap();
    call(&store, |reply| StoreMsg::InsertLocalTask {
        row: Box::new(row),
        spec: Box::new(spec),
        machine,
        admission: crate::store::LocalAdmission::Submitted {
            request: RequestId::new(),
            after: None,
            priority: crate::queue::Priority::default(),
        },
        codex: CallbackExecutable::available("/bin/echo".into()),
        reply,
    })
    .await
    .unwrap();

    let status = call(&supervisor, |reply| SupervisorMsg::ResumeLocal {
        id,
        reply,
    })
    .await
    .unwrap();
    // the status is read after the launch, so the worker may already have claimed or finished the task
    assert!(
        matches!(
            status,
            ProcessStatus::Queued | ProcessStatus::Running | ProcessStatus::Succeeded
        ),
        "{status:?}"
    );
    let runner_lock = acquire_runner_lock_after_task_exit(&home, id).await;
    assert_eq!(
        std::fs::read_to_string(home.task_paths(id).output).unwrap(),
        "hello\n"
    );
    let status = call(&supervisor, |reply| SupervisorMsg::ResumeLocal {
        id,
        reply,
    })
    .await
    .unwrap();
    assert_eq!(status, ProcessStatus::Succeeded);

    drop(runner_lock);
    stop_supervisor(supervisor, handle).await;
}

#[tokio::test]
async fn direct_launch_keeps_an_unresolved_callback_codex_unavailable() {
    let _guard = SUPERVISOR_TEST_LOCK.lock().await;
    configure_task_runner();
    let directory = tempdir().unwrap();
    let home = Home::resolve(Some(directory.path().join("home"))).unwrap();
    home.ensure().unwrap();
    // a PATH with no executables, so no Codex can be found for callbacks
    let empty_path = directory.path().join("empty-bin");
    std::fs::create_dir(&empty_path).unwrap();
    let spec = echo_command();
    let id = TaskId::new();
    let row = command_task_row(
        id,
        &spec,
        empty_path.to_string_lossy().into_owned(),
        "/bin/echo",
    );

    home.prepare_task(id).unwrap();

    let (supervisor, handle) = SupervisorActor::spawn(
        None,
        SupervisorActor,
        SupervisorArgs::new(home.clone(), None),
    )
    .await
    .unwrap();
    call(&supervisor, |reply| SupervisorMsg::Launch {
        row: Box::new(row),
        spec: Box::new(spec),
        admission: crate::store::LocalAdmission::Submitted {
            request: RequestId::new(),
            after: None,
            priority: crate::queue::Priority::default(),
        },
        reply,
    })
    .await
    .unwrap();
    let runner_lock = acquire_runner_lock_after_task_exit(&home, id).await;
    let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
        .await
        .unwrap();
    let route = call(&store, |reply| StoreMsg::OriginRoute { id, reply })
        .await
        .unwrap()
        .expect("direct launch saves an origin route");

    assert_eq!(route.callback.codex.path(), None);
    assert!(route.callback.codex.unavailable_reason().is_some());

    drop(runner_lock);
    stop_supervisor(supervisor, handle).await;
}

#[test]
fn direct_queued_tasks_keep_their_existing_startup_actions() {
    let spec = echo_command();
    let id = TaskId::new();
    let row = command_task_row(id, &spec, "/bin".into(), "/bin/echo");
    assert_eq!(
        startup_recovery_action(&row, None, false),
        StartupRecoveryAction::Observe
    );

    let origin_machine = MachineId::new();
    let mut execution_machine = MachineId::new();
    while execution_machine == origin_machine {
        execution_machine = MachineId::new();
    }
    let identity = ExecutorIdentity::Accepted(ExecutionRecord {
        task: id,
        origin_machine,
        execution_machine,
        spec,
        state: ProcessStatus::Queued,
    });
    assert_eq!(
        startup_recovery_action(&row, Some(&identity), false),
        StartupRecoveryAction::LaunchAccepted
    );
}

#[test]
fn unresolved_callback_codex_keeps_the_resolution_error() {
    let error = AppError::ExecutableMissing {
        program: "codex".into(),
    };
    let expected = error.to_string();

    let codex = callback_executable(Err(error));

    let reason = codex.unavailable_reason().expect("unavailable callback");
    assert!(reason.contains(&expected), "reason={reason}");
    assert_eq!(codex.path(), None);
}

#[test]
fn resolved_callback_codex_is_available() {
    let path = PathBuf::from("/bin/codex");

    let codex = callback_executable(Ok(path.clone()));

    assert_eq!(codex, CallbackExecutable::available(path));
}

/// Command task whose row and spec match, running `script` under `/bin/sh` in `/tmp`
fn shell_task(script: &str) -> (TaskRow, NormalizedSpec) {
    let spec: NormalizedSpec = serde_json::from_value(json!({
        "api_version": 1,
        "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431",
        "name": "released task",
        "cwd": "/tmp",
        "timeout": "4h",
        "workload": { "type": "task", "command": ["/bin/sh", "-c", script] }
    }))
    .unwrap();

    let row = command_task_row(TaskId::new(), &spec, "/bin".into(), "/bin/sh");
    (row, spec)
}

/// What a local submit held its route on
#[derive(Debug, Clone, Copy)]
enum HeldOn {
    After,
    Peak,
    GpuJob,
}

/// Save the waiting held route a local submit held on `held` saves for this task
fn save_held_local_route(
    home: &Home,
    row: &TaskRow,
    spec: &NormalizedSpec,
    held: HeldOn,
) -> RequestId {
    let machine = load_or_create_machine_id(home).unwrap();
    let request = RequestId::new();
    let route = OriginRoute::new_held(crate::submission::NewHeldRoute {
        request,
        task: row.id,
        origin_machine: machine,
        execution_machine: machine,
        callback: CallbackContext {
            env: row.env.clone(),
            cwd: row.cwd.clone(),
            codex: CallbackExecutable::available("/bin/echo".into()),
        },
        spec: spec.clone(),
    });
    let mut terms = crate::submission::ReleaseTerms::default();
    let mut gate = crate::submission::GateHold::Terms;
    match held {
        HeldOn::After => {
            terms.after =
                Some(crate::dependency::Dependencies::of_tasks(&[TaskId::new()]).unwrap());
        }
        HeldOn::Peak => terms.mem_peak = Some(crate::memory::MemPeak::parse("1").unwrap()),
        HeldOn::GpuJob => gate = crate::submission::GateHold::YieldsToGpuJob,
    }
    Store::open(&home.db_path())
        .unwrap()
        .insert_origin_route_admitting(
            &route,
            &terms,
            crate::queue::Priority::default(),
            gate,
            false,
        )
        .unwrap();
    request
}

async fn release_launch(
    supervisor: &ActorRef<SupervisorMsg>,
    row: &TaskRow,
    spec: &NormalizedSpec,
    request: RequestId,
) -> Result<(), AppError> {
    call(supervisor, |reply| SupervisorMsg::Launch {
        row: Box::new(row.clone()),
        spec: Box::new(spec.clone()),
        admission: crate::store::LocalAdmission::Released { request },
        reply,
    })
    .await
}

#[tokio::test]
async fn startup_launches_a_released_task_whose_worker_never_started() {
    let _guard = SUPERVISOR_TEST_LOCK.lock().await;
    configure_task_runner();
    // a peak or a hold behind a GPU job releases a task with no `after`, and
    // a restart must launch it rather than call it lost
    for held in [HeldOn::After, HeldOn::Peak, HeldOn::GpuJob] {
        relaunches_after_restart(held).await;
    }
}

async fn relaunches_after_restart(held: HeldOn) {
    let directory = tempdir().unwrap();
    let home = Home::resolve(Some(directory.path().to_path_buf())).unwrap();
    home.ensure().unwrap();
    let (row, spec) = shell_task("echo released");
    let id = row.id;
    let request = save_held_local_route(&home, &row, &spec, held);
    // the release committed its row, then the daemon stopped before the worker started
    home.prepare_task(id).unwrap();
    Store::open(&home.db_path())
        .unwrap()
        .admit_local_task(
            &row,
            &spec,
            load_or_create_machine_id(&home).unwrap(),
            &crate::store::LocalAdmission::Released { request },
            CallbackExecutable::available("/bin/echo".into()),
        )
        .unwrap();

    let (supervisor, handle) = SupervisorActor::spawn(
        None,
        SupervisorActor,
        SupervisorArgs::new(home.clone(), None),
    )
    .await
    .unwrap();
    let runner_lock = acquire_runner_lock_after_task_exit(&home, id).await;
    assert_eq!(
        std::fs::read_to_string(home.task_paths(id).output).unwrap(),
        "released\n"
    );
    let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
        .await
        .unwrap();
    let row = call(&store, |reply| StoreMsg::GetTask { id, reply })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status(), ProcessStatus::Succeeded, "{held:?}");

    drop(runner_lock);
    stop_supervisor(supervisor, handle).await;
}

#[tokio::test]
async fn a_resent_release_leaves_the_running_task_and_its_files_alone() {
    let _guard = SUPERVISOR_TEST_LOCK.lock().await;
    configure_task_runner();
    let directory = tempdir().unwrap();
    let home = Home::resolve(Some(directory.path().to_path_buf())).unwrap();
    home.ensure().unwrap();
    let gate = directory.path().join("gate");
    let (row, spec) = shell_task(&format!(
        "while [ ! -f '{}' ]; do sleep 0.1; done; echo released",
        gate.display()
    ));
    let id = row.id;
    let request = save_held_local_route(&home, &row, &spec, HeldOn::After);
    let (supervisor, handle) = SupervisorActor::spawn(
        None,
        SupervisorActor,
        SupervisorArgs::new(home.clone(), None),
    )
    .await
    .unwrap();
    let store = call(&supervisor, |reply| SupervisorMsg::GetStore { reply })
        .await
        .unwrap();

    release_launch(&supervisor, &row, &spec, request)
        .await
        .unwrap();
    // the loop resends a release whose first attempt timed out but still committed
    release_launch(&supervisor, &row, &spec, request)
        .await
        .unwrap();
    assert!(home.task_paths(id).dir.is_dir());

    // a refused launch under the same task UUID keeps the committed task's files too
    let refused = call(&supervisor, |reply| SupervisorMsg::Launch {
        row: Box::new(row.clone()),
        spec: Box::new(spec.clone()),
        admission: crate::store::LocalAdmission::Submitted {
            request: RequestId::new(),
            after: None,
            priority: crate::queue::Priority::default(),
        },
        reply,
    })
    .await;
    assert!(refused.is_err());
    assert!(home.task_paths(id).dir.is_dir());

    std::fs::write(&gate, "").unwrap();
    let runner_lock = acquire_runner_lock_after_task_exit(&home, id).await;
    assert_eq!(
        std::fs::read_to_string(home.task_paths(id).output).unwrap(),
        "released\n"
    );
    let row = call(&store, |reply| StoreMsg::GetTask { id, reply })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status(), ProcessStatus::Succeeded);

    drop(runner_lock);
    stop_supervisor(supervisor, handle).await;
}

#[tokio::test]
async fn observe_queue_runs_skips_store_lookups_for_already_watched_tasks() {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use ractor::ActorProcessingErr;
    use tokio::sync::watch;

    use super::{SupervisorState, observe_queue_runs};
    use crate::config::MemoryConfig;
    use crate::daemon::actors::callback::{CallbackActor, CallbackArgs};
    use crate::daemon::actors::memory::{MemoryActor, MemoryArgs, MemoryLimits};
    use crate::daemon::actors::queue::{RunProcesses, Supervised};
    use crate::daemon::actors::{StoreActor, WaiterRegistry, send_reply};

    struct CountingStore {
        inner: ActorRef<StoreMsg>,
        get_task_calls: Arc<AtomicUsize>,
    }

    impl Actor for CountingStore {
        type Msg = StoreMsg;
        type State = ();
        type Arguments = ();

        async fn pre_start(
            &self,
            _myself: ActorRef<Self::Msg>,
            _args: Self::Arguments,
        ) -> Result<Self::State, ActorProcessingErr> {
            Ok(())
        }

        async fn handle(
            &self,
            _myself: ActorRef<Self::Msg>,
            message: Self::Msg,
            _state: &mut Self::State,
        ) -> Result<(), ActorProcessingErr> {
            if let StoreMsg::GetTask { id, reply } = message {
                self.get_task_calls.fetch_add(1, Ordering::SeqCst);
                let result = call(&self.inner, |r| StoreMsg::GetTask { id, reply: r }).await;
                send_reply(reply, result);
            } else {
                let _ = self.inner.cast(message);
            }
            Ok(())
        }
    }

    struct DummySupervisor;

    impl Actor for DummySupervisor {
        type Msg = SupervisorMsg;
        type State = ();
        type Arguments = ();

        async fn pre_start(
            &self,
            _myself: ActorRef<Self::Msg>,
            _args: Self::Arguments,
        ) -> Result<Self::State, ActorProcessingErr> {
            Ok(())
        }

        async fn handle(
            &self,
            _myself: ActorRef<Self::Msg>,
            message: Self::Msg,
            _state: &mut Self::State,
        ) -> Result<(), ActorProcessingErr> {
            if let SupervisorMsg::ObserveQueueRuns { reply, .. }
            | SupervisorMsg::ObserveQueueRun { reply, .. } = message
            {
                send_reply(
                    reply,
                    Err(AppError::Internal {
                        message: "watched task should not reach supervisor RPC".into(),
                    }),
                );
            }
            Ok(())
        }
    }

    let _guard = SUPERVISOR_TEST_LOCK.lock().await;
    let directory = tempdir().unwrap();
    let home = Home::resolve(Some(directory.path().to_path_buf())).unwrap();
    home.ensure().unwrap();
    let machine = load_or_create_machine_id(&home).unwrap();

    // seed one running task whose runner lock is held so its TaskActor stays alive
    let spec = echo_command();
    let id = TaskId::new();
    let row = command_task_row(id, &spec, "/bin".into(), "/bin/echo");
    let paths = home.prepare_task(id).unwrap();
    let _runner_lock = flock_exclusive(&paths.runner_lock, LockMode::NonBlocking).unwrap();
    let direct_store = Store::open(&home.db_path()).unwrap();
    direct_store.insert_task(&row).unwrap();
    assert!(
        direct_store
            .cas_status(id, ProcessStatus::Queued, ProcessStatus::Running)
            .unwrap()
            .is_some()
    );
    drop(direct_store);

    let (real_store, real_store_handle) = Actor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let get_task_calls = Arc::new(AtomicUsize::new(0));
    let (counting_store, counting_store_handle) = Actor::spawn(
        None,
        CountingStore {
            inner: real_store.clone(),
            get_task_calls: Arc::clone(&get_task_calls),
        },
        (),
    )
    .await
    .unwrap();
    let waiters = WaiterRegistry::spawn(None).await.unwrap();
    let (memory, memory_handle) = Actor::spawn(
        None,
        MemoryActor,
        MemoryArgs {
            limits: MemoryLimits::new(&MemoryConfig::default()),
            store: real_store.clone(),
            machine,
        },
    )
    .await
    .unwrap();
    let (callback, callback_handle) = Actor::spawn(
        None,
        CallbackActor,
        CallbackArgs {
            store: real_store.clone(),
            home: home.clone(),
            notifier: None,
            machine_name: "test".into(),
            claude_sessions: None,
            waiters: waiters.clone(),
            door: crate::daemon::actors::callback::ThreadDoor::Agents,
        },
    )
    .await
    .unwrap();
    let (dummy_sup, dummy_sup_handle) = Actor::spawn(None, DummySupervisor, ()).await.unwrap();

    let mut state = SupervisorState {
        home: home.clone(),
        callback_codex_pin: None,
        machine,
        store: counting_store.clone(),
        callback: callback.clone(),
        waiters,
        memory: memory.clone(),
        tasks: HashMap::new(),
        watched: watch::Sender::new(Arc::new(HashSet::new())),
        queue: None,
    };

    // first observation queries the store and spawns a live TaskActor
    observe_queue_runs(&dummy_sup, &mut state, &[id])
        .await
        .unwrap();
    assert!(get_task_calls.load(Ordering::SeqCst) >= 1);
    assert!(state.tasks.contains_key(&id));
    assert!(state.watched.borrow().contains(&id));

    // let the newly spawned TaskActor complete its startup read, then verify
    // repeated observations add zero StoreMsg::GetTask lookups
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let baseline = get_task_calls.load(Ordering::SeqCst);

    // subsequent supervisor observations skip StoreMsg::GetTask completely
    for _ in 0..3 {
        observe_queue_runs(&dummy_sup, &mut state, &[id])
            .await
            .unwrap();
    }
    assert_eq!(get_task_calls.load(Ordering::SeqCst), baseline);

    // Supervised::observe_many skips even the SupervisorMsg RPC for watched tasks
    let supervised = Supervised {
        home: home.clone(),
        supervisor: dummy_sup.clone(),
        watched: state.watched.subscribe(),
    };
    for _ in 0..3 {
        supervised.observe_many(&[id]).await.unwrap();
        supervised.observe(id).await.unwrap();
    }
    assert_eq!(get_task_calls.load(Ordering::SeqCst), baseline);

    for (_, task_ref) in state.tasks.drain() {
        task_ref.stop(None);
    }
    dummy_sup.stop(None);
    let _ = dummy_sup_handle.await;
    callback.stop(None);
    let _ = callback_handle.await;
    memory.stop(None);
    let _ = memory_handle.await;
    counting_store.stop(None);
    let _ = counting_store_handle.await;
    real_store.stop(None);
    let _ = real_store_handle.await;
}
