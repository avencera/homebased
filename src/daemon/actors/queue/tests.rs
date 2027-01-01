//! Queue actor tests: a real daemon and task workers, with direct store inputs

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use chrono::Utc;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use serde_json::{Value, json};
use tempfile::TempDir;

use crate::cleanup::{self, CleanupTiming, ProcessIdentity};
use crate::domain::{ExitReason, ProcessStatus, TaskEnv, TaskId, Workload};
use crate::home::Home;
use crate::machine::{MachineId, load_or_create_machine_id};
use crate::queue::spec::JobSpec;
use crate::queue::{
    HOLD_AFTER, JobEventKind, JobId, JobState, LevelEnd, OperationId, Placement, ResourceId,
    ResourceName, RunPhase, StopCause,
};
use crate::store::Store;
use crate::store::queue::{JobRecord, NewJob};

mod sim;

static QUEUE_DAEMON_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

const WAIT: Duration = Duration::from_secs(25);

fn wait(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !condition() {
        assert!(Instant::now() < deadline, "queue condition did not settle");
        thread::sleep(Duration::from_millis(20));
    }
}

fn quote(path: &Path) -> String {
    format!("'{}'", path.display().to_string().replace('\'', "'\\''"))
}

struct Harness {
    _guard: std::sync::MutexGuard<'static, ()>,
    directory: TempDir,
    home: Home,
    machine: MachineId,
    daemon: Option<Child>,
    helpers: Vec<ProcessIdentity>,
}

impl Harness {
    fn new(threshold: &str) -> Self {
        crate::runner::set_task_run_executable_for_tests(crate::test_support::homebased_binary());
        let directory = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(directory.path().join("state"))).unwrap();
        home.ensure().unwrap();
        let machine = load_or_create_machine_id(&home).unwrap();
        Store::open(&home.db_path()).unwrap();
        fs::write(
            directory.path().join("config.toml"),
            format!(
                "[resource.notify_blocked_after]\nyield = \"{threshold}\"\nwait = \"{threshold}\"\n"
            ),
        )
        .unwrap();
        let mut harness = Self {
            _guard: QUEUE_DAEMON_TEST_LOCK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            directory,
            home,
            machine,
            daemon: None,
            helpers: vec![],
        };
        harness.start();
        harness
    }

    fn store(&self) -> Store {
        Store::open(&self.home.db_path()).unwrap()
    }

    fn start(&mut self) {
        let log = fs::File::create(self.directory.path().join("daemon.log")).unwrap();
        let mut command = Command::new(crate::test_support::homebased_binary());
        crate::run_env::scrub(&mut command);
        let child = command
            .args(["daemon", "serve", "--home"])
            .arg(self.home.root())
            .env(
                "HOMEBASED_CONFIG",
                self.directory.path().join("config.toml"),
            )
            .env("HOMEBASED_WEB_LISTEN", "off")
            .env(
                "HOMEBASED_CODEX",
                PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-codex"),
            )
            .env("FAKE_RECORD_DIR", self.directory.path())
            .env("HOME", self.directory.path())
            .env_remove("HOMEBASED_TASK_ID")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap();
        self.daemon = Some(child);
        wait(|| {
            if !self.home.sock_path().exists() {
                return false;
            }
            Command::new(crate::test_support::homebased_binary())
                .args(["--json", "daemon", "status", "--home"])
                .arg(self.home.root())
                .env(
                    "HOMEBASED_CONFIG",
                    self.directory.path().join("config.toml"),
                )
                .stdin(Stdio::null())
                .output()
                .is_ok_and(|output| output.status.success())
        });
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.daemon.take() {
            child.kill().unwrap();
            child.wait().unwrap();
        }
        let _ = fs::remove_file(self.home.sock_path());
    }

    fn restart(&mut self) {
        self.stop();
        self.start();
    }

    /// Move the start of `resource`'s executing run back past the hold, with
    /// the daemon stopped so it reads the earlier start from the store
    fn backdate_past_hold(&mut self, resource: &str) {
        self.stop();
        let started = Utc::now() - chrono::Duration::from_std(HOLD_AFTER).unwrap();
        rusqlite::Connection::open(self.home.db_path())
            .unwrap()
            .execute(
                "UPDATE resources SET run_started_at = ?1 WHERE id = ?2",
                rusqlite::params![started.to_rfc3339(), self.resource(resource).to_string()],
            )
            .unwrap();
        self.start();
    }

    fn resource(&self, name: &str) -> ResourceId {
        self.store()
            .resources_on(self.machine)
            .unwrap()
            .into_iter()
            .find(|record| record.resource.name.as_str() == name)
            .unwrap()
            .resource
            .id
    }

    fn submit(
        &self,
        priority: &str,
        preempt: Value,
        scripts: &[String],
        pin: Option<&str>,
    ) -> JobId {
        let steps: Vec<_> = scripts
            .iter()
            .map(|script| {
                let command = ["/bin/sh", "-c", &format!("set -eu; {script}")].map(String::from);
                json!({ "type": "task", "command": command })
            })
            .collect();
        let mut value = json!({
            "api_version": 1, "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431",
            "name": "queue command", "cwd": self.directory.path(), "timeout": "30m",
            "priority": priority, "preempt": preempt, "steps": steps,
        });
        if let Some(pin) = pin {
            value["resource"] = json!(pin);
        }
        let spec = JobSpec::parse_value(&value).unwrap();
        spec.check_on_authority(&std::env::var("PATH").unwrap())
            .unwrap();
        let id = JobId::new();
        self.store()
            .submit_job(&NewJob {
                id,
                machine: self.machine,
                origin: self.machine,
                spec,
                env: TaskEnv::capture(),
                origin_protocol: crate::fleet::protocol::CLUSTER_PROTOCOL_VERSION,
                submitted_at: None,
                placement: None,
            })
            .unwrap();
        id
    }

    fn job(&self, id: JobId) -> JobRecord {
        self.store().job(id).unwrap().unwrap()
    }

    fn events(&self, id: JobId) -> Vec<JobEventKind> {
        self.store()
            .job_events(id)
            .unwrap()
            .iter()
            .map(|event| event.event)
            .collect()
    }

    fn task(&self, id: JobId) -> TaskId {
        self.store()
            .resources_on(self.machine)
            .unwrap()
            .iter()
            .filter_map(|resource| resource.run.as_ref())
            .find(|run| run.job == id)
            .unwrap()
            .task
    }

    fn executing(&self, id: JobId) {
        wait(|| {
            self.store()
                .resources_on(self.machine)
                .unwrap()
                .iter()
                .filter_map(|resource| resource.run.as_ref())
                .any(|run| run.job == id && matches!(run.phase, RunPhase::Executing { .. }))
        });
    }

    fn ended(&self, id: JobId, expected: &str) {
        wait(|| {
            self.job(id).state.as_str() == expected
                && !self
                    .store()
                    .resources_on(self.machine)
                    .unwrap()
                    .iter()
                    .filter_map(|resource| resource.run.as_ref())
                    .any(|run| run.job == id)
        });
    }

    fn cancel(&self, id: JobId) {
        self.store()
            .cancel_job(self.machine, OperationId::new(), id, Utc::now())
            .unwrap();
    }

    fn path(&self, name: &str) -> PathBuf {
        self.directory.path().join(name)
    }

    fn helper(&mut self, task: TaskId) -> ProcessIdentity {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "cleanup::tests::helper_process",
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("HOMEBASED_CLEANUP_TEST_HELPER", "sleep")
            .env(crate::run_env::TASK_ID, task.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let identity = cleanup::process_identity(Pid::from_raw(child.id() as i32)).unwrap();
        self.helpers.push(identity);
        thread::spawn(move || {
            let _ = child.wait();
        });
        identity
    }

    fn cancel_jobs(&self, store: &Store) {
        let Ok(jobs) = store.machine_queue(self.machine) else {
            return;
        };

        for job in jobs {
            let _ = store.cancel_job(self.machine, OperationId::new(), job.id, Utc::now());
            let Ok(resources) = store.resources_on(self.machine) else {
                continue;
            };

            for run in resources
                .iter()
                .filter_map(|resource| resource.run.as_ref())
                .filter(|run| run.job == job.id)
            {
                let _ = store.request_cancel(run.task);
            }
        }
    }

    fn cleanup_tasks(store: &Store) {
        let deadline = Instant::now() + Duration::from_secs(12);
        while store
            .non_terminal()
            .map(|rows| !rows.is_empty())
            .unwrap_or(false)
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(25));
        }

        let Ok(rows) = store.non_terminal() else {
            return;
        };

        for row in rows {
            if let Some(pid) = row.pid() {
                let _ = kill(Pid::from_raw(pid), Signal::SIGKILL);
            }

            if let Some(child) = row.child {
                let _ = cleanup::cleanup_lost_group(
                    child,
                    row.id,
                    &Default::default(),
                    CleanupTiming::STANDARD,
                );
            }
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if thread::panicking() {
            let log = fs::read_to_string(self.path("daemon.log")).unwrap_or_default();
            eprintln!("daemon log:\n{log}");
            if let Ok(store) = Store::open(&self.home.db_path()) {
                eprintln!(
                    "resources={:?}\nqueue={:?}\ntasks={:?}",
                    store.resources_on(self.machine),
                    store.machine_queue(self.machine),
                    store.non_terminal()
                );
            }
        }

        if let Ok(store) = Store::open(&self.home.db_path()) {
            self.cancel_jobs(&store);
            Self::cleanup_tasks(&store);
        }

        for identity in &self.helpers {
            if cleanup::process_identity(identity.pid).ok() == Some(*identity) {
                let _ = kill(identity.pid, Signal::SIGKILL);
            }
        }

        if let Some(mut child) = self.daemon.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn script(value: &str) -> Vec<String> {
    vec![value.into()]
}
fn wait_mode() -> Value {
    json!({"mode": "wait"})
}

fn restart_mode() -> Value {
    json!({"mode": "restart"})
}

fn held_mode() -> Value {
    json!({"mode": "restart", "hold": true})
}

#[test]
fn launch_steps_failure_and_checkpoint_environment() {
    let h = Harness::new("30m");
    let trace = h.path("trace");
    let command = format!(
        "test \"$HOMEBASED_RESUME\" = 0; test -d \"$HOMEBASED_JOB_DIR\"; test \"$HOMEBASED_RESOURCE\" = gpu0; echo \"$HOMEBASED_STEP_INDEX:$HOMEBASED_RUN_NUMBER\" >> {}",
        quote(&trace)
    );
    let job = h.submit("low", wait_mode(), &[command.clone(), command], None);
    h.ended(job, "succeeded");
    assert_eq!(fs::read_to_string(trace).unwrap(), "0:1\n1:2\n");
    assert_eq!(h.events(job), vec![JobEventKind::JobSucceeded]);
    let fail = h.submit(
        "low",
        wait_mode(),
        &[
            "exit 9".into(),
            format!("touch {}", quote(&h.path("wrong"))),
        ],
        None,
    );
    h.ended(fail, "failed");
    assert_eq!(h.job(fail).runs, 1);
    assert!(!h.path("wrong").exists());
    assert_eq!(h.events(fail), vec![JobEventKind::JobFailed]);
}

#[test]
fn yield_resumes_same_directory_without_overlap() {
    let h = Harness::new("30m");
    let order = h.path("order");
    let directory = h.path("job-dir");
    let command = format!(
        r#"
        mkdir {lock} || exit 90
        trap 'rmdir {lock}' EXIT
        echo "low:$HOMEBASED_RESUME:$HOMEBASED_RUN_NUMBER" >> {order}
        if [ "$HOMEBASED_RESUME" = 1 ]; then
            test "$(cat {directory})" = "$HOMEBASED_JOB_DIR" || exit 91
            test ! -e "$HOMEBASED_YIELD_FILE" || exit 92
            exit 0
        fi
        echo "$HOMEBASED_JOB_DIR" > {directory}
        while [ ! -f "$HOMEBASED_YIELD_FILE" ]; do sleep 0.02; done
        exit 75
    "#,
        lock = quote(&h.path("exclusive")),
        order = quote(&order),
        directory = quote(&directory)
    );
    let low = h.submit("low", json!({"mode": "yield"}), &script(&command), None);
    h.executing(low);
    wait(|| directory.exists());
    let first = h.task(low);
    let high = h.submit(
        "high",
        wait_mode(),
        &script(&format!(
            "mkdir {lock} || exit 93; echo high >> {order}; rmdir {lock}",
            lock = quote(&h.path("exclusive")),
            order = quote(&order)
        )),
        None,
    );
    h.ended(high, "succeeded");
    h.ended(low, "succeeded");
    assert_eq!(
        h.events(low),
        vec![JobEventKind::JobPreempted, JobEventKind::JobSucceeded]
    );
    assert_eq!(
        h.store().require_task(first).unwrap().status(),
        ProcessStatus::Preempted
    );
    assert_eq!(
        fs::read_to_string(order).unwrap(),
        "low:0:1\nhigh\nlow:1:2\n"
    );
    assert_eq!(h.job(low).runs, 2);
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        fs::metadata(
            h.home
                .root()
                .join("jobs")
                .join(low.to_string())
                .join("state")
        )
        .unwrap()
        .permissions()
        .mode()
            & 0o777,
        0o700,
        "a host step's job directory is owner-only"
    );
}

#[test]
fn hold_keeps_only_an_old_run_and_a_manual_preempt_requeues_it_first() {
    let mut h = Harness::new("30m");
    let ready = h.path("ready");
    let body = format!(
        "echo \"$HOMEBASED_RESUME:$HOMEBASED_RUN_NUMBER\" >> {ready}; if [ \"$HOMEBASED_RUN_NUMBER\" = 1 ]; then while :; do sleep 0.02; done; fi",
        ready = quote(&ready)
    );
    let low = h.submit("low", json!({"mode":"restart"}), &script(&body), None);
    h.executing(low);
    wait(|| ready.exists());
    let first = h.task(low);
    let high = h.submit("high", restart_mode(), &script("exit 0"), None);
    h.ended(high, "succeeded");
    h.ended(low, "succeeded");
    assert_eq!(
        h.store().require_task(first).unwrap().status(),
        ProcessStatus::Preempted
    );
    assert_eq!(fs::read_to_string(&ready).unwrap(), "0:1\n0:2\n");

    // a held run younger than the hold, and a spec from an earlier release
    // that relied on `wait`, are both preempted
    for preempt in [
        json!({"mode":"restart", "hold": true}),
        json!({"mode":"wait", "restart_within":"1m"}),
    ] {
        let young = h.submit(
            "low",
            preempt,
            &script("if [ \"$HOMEBASED_RUN_NUMBER\" = 1 ]; then while :; do sleep 0.02; done; fi"),
            None,
        );
        h.executing(young);
        let high = h.submit("high", restart_mode(), &script("exit 0"), None);
        h.ended(high, "succeeded");
        h.ended(young, "succeeded");
        assert!(h.events(young).contains(&JobEventKind::JobPreempted));
    }

    // a held run past the hold, without a half-hour sleep
    let old = h.submit(
        "medium",
        held_mode(),
        &script(
            "echo \"old $HOMEBASED_RUN_NUMBER\" >> runs; while [ ! -e done ]; do sleep 0.02; done",
        ),
        None,
    );
    h.executing(old);
    let task = h.task(old);
    h.backdate_past_hold("gpu0");

    // a medium job moved ahead of the held one, then a high job it holds off
    let other = h.submit(
        "medium",
        restart_mode(),
        &script("echo other >> runs"),
        None,
    );
    let front = Placement::Edge {
        priority: None,
        end: LevelEnd::Front,
    };
    h.store()
        .move_job(h.machine, OperationId::new(), other, front)
        .unwrap();
    let high = h.submit("high", restart_mode(), &script("echo high >> runs"), None);
    thread::sleep(Duration::from_millis(600));
    assert!(matches!(h.job(high).state, JobState::Queued { .. }));
    assert_eq!(
        h.store().require_task(task).unwrap().status(),
        ProcessStatus::Running
    );

    let preempted = h
        .store()
        .preempt_job(h.machine, OperationId::new(), old, Utc::now(), None)
        .unwrap();
    assert_eq!((preempted.task, preempted.position), (task, 1));
    h.ended(high, "succeeded");
    fs::write(h.path("done"), "").unwrap();
    h.ended(old, "succeeded");
    h.ended(other, "succeeded");
    assert_eq!(
        fs::read_to_string(h.path("runs")).unwrap(),
        "old 1\nhigh\nold 2\nother\n",
        "the high job runs first, then the preempted job ahead of its level"
    );
    assert_eq!(
        h.events(old),
        vec![JobEventKind::JobPreempted, JobEventKind::JobSucceeded]
    );
    h.restart();
}

#[test]
fn cancel_active_and_queued() {
    let h = Harness::new("30m");
    let active = h.submit(
        "low",
        wait_mode(),
        &script("while :; do sleep 0.02; done"),
        None,
    );
    h.executing(active);
    let queued = h.submit("low", wait_mode(), &script("exit 0"), None);
    h.cancel(queued);
    h.cancel(active);
    h.ended(queued, "cancelled");
    h.ended(active, "cancelled");
    assert_eq!(h.job(queued).runs, 0);
    assert_eq!(h.events(queued), vec![JobEventKind::JobCancelled]);
    assert_eq!(h.events(active), vec![JobEventKind::JobCancelled]);
}

#[test]
fn two_resources_pinning_and_device_environment() {
    let mut h = Harness::new("30m");
    h.store()
        .register_resource(h.machine, ResourceName::parse("gpu1").unwrap(), Some(7))
        .unwrap();
    let low = h.submit(
        "low",
        held_mode(),
        &script("while [ ! -e done ]; do sleep 0.02; done"),
        Some("gpu0"),
    );
    h.executing(low);
    // past the hold, so the pinned high job waits for gpu0
    h.backdate_past_hold("gpu0");
    let pin = h.submit("high", wait_mode(), &script("exit 0"), Some("gpu0"));
    let body = "test \"$HOMEBASED_RESOURCE\" = gpu1 && test \"$CUDA_VISIBLE_DEVICES\" = 7 && test \"$CUDA_DEVICE_ORDER\" = PCI_BUS_ID || exit 1; while [ ! -e done ]; do sleep 0.02; done";
    let any = h.submit("medium", wait_mode(), &script(body), None);
    h.executing(any);
    assert!(matches!(h.job(pin).state, JobState::Queued { .. }));
    assert_eq!(
        h.store()
            .resources_on(h.machine)
            .unwrap()
            .iter()
            .filter(|resource| matches!(
                resource.run.as_ref().map(|run| &run.phase),
                Some(RunPhase::Executing { .. })
            ))
            .count(),
        2
    );
    fs::write(h.path("done"), "").unwrap();
    h.ended(low, "succeeded");
    h.ended(any, "succeeded");
    h.ended(pin, "succeeded");
}

#[test]
fn cleanup_kills_detached_helper_before_next_launch() {
    let mut h = Harness::new("30m");
    let pidfile = h.path("detached");
    let command = format!(
        "env HOMEBASED_CLEANUP_TEST_HELPER=escape HOMEBASED_CLEANUP_TEST_PIDFILE={} {} cleanup::tests::helper_process --exact --nocapture --test-threads=1",
        quote(&pidfile),
        quote(&std::env::current_exe().unwrap())
    );
    let job = h.submit("low", wait_mode(), &script(&command), None);
    wait(|| pidfile.exists());
    let pid: i32 = fs::read_to_string(&pidfile)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    if let Ok(identity) = cleanup::process_identity(Pid::from_raw(pid)) {
        h.helpers.push(identity);
    }
    let next = h.submit(
        "low",
        wait_mode(),
        &script(&format!("kill -0 {pid} 2>/dev/null && exit 95; exit 0")),
        None,
    );
    h.ended(job, "succeeded");
    h.ended(next, "succeeded");
    assert!(cleanup::process_identity(Pid::from_raw(pid)).is_err());
}

#[test]
fn attention_holds_lane_and_release_is_exact() {
    let mut h = Harness::new("30m");
    h.stop();
    h.store()
        .register_resource(h.machine, ResourceName::parse("gpu1").unwrap(), None)
        .unwrap();
    let job = h.submit("low", wait_mode(), &script("exit 0"), Some("gpu0"));
    let task = TaskId::new();
    let resource = h.resource("gpu0");
    h.store()
        .reserve_run(h.machine, job, resource, task, "/bin/sh".into(), Utc::now())
        .unwrap();
    h.store()
        .cas_status(task, ProcessStatus::Queued, ProcessStatus::Running)
        .unwrap();
    h.store()
        .cas_exit_with_evidence(
            task,
            ProcessStatus::Running,
            &ExitReason::Exit { code: 0 },
            crate::domain::ProcessGroupExitEvidence::ConfirmedExited,
            None,
        )
        .unwrap();
    let marked = h.helper(task);
    // model another live task worker carrying the ended run's marker
    let protected_id = TaskId::new();
    let mut row = h.store().require_task(task).unwrap();
    row.id = protected_id;
    row.state = crate::domain::TaskState::Queued;
    row.workload = Workload::Task(crate::domain::TaskWorkload {
        command: crate::invocation::CommandLine::try_from_argv(vec!["/bin/true".into()]).unwrap(),
        envrc: crate::envrc::EnvrcPolicy::Load,
    });
    h.store().insert_task(&row).unwrap();
    h.store()
        .cas_status(protected_id, ProcessStatus::Queued, ProcessStatus::Running)
        .unwrap();
    h.store()
        .set_pid(protected_id, marked.pid.as_raw())
        .unwrap();
    let held_lock =
        crate::runner::lock_before_spawn(&h.home.prepare_task(protected_id).unwrap()).unwrap();
    // a worker remains protected between its terminal commit and lock release
    h.store()
        .cas_exit(protected_id, ProcessStatus::Running, &ExitReason::Cancelled)
        .unwrap();
    let pin = h.submit("high", wait_mode(), &script("exit 0"), Some("gpu0"));
    h.start();
    wait(|| {
        matches!(
            h.store()
                .resource(resource)
                .unwrap()
                .unwrap()
                .run
                .unwrap()
                .phase,
            RunPhase::Attention { .. }
        )
    });
    let RunPhase::Attention { id, .. } = h
        .store()
        .resource(resource)
        .unwrap()
        .unwrap()
        .run
        .unwrap()
        .phase
    else {
        panic!("attention missing")
    };
    assert_eq!(
        h.events(job),
        vec![JobEventKind::JobSucceeded, JobEventKind::JobAttention]
    );
    assert!(cleanup::process_identity(marked.pid).is_ok());
    let other = h.submit("medium", wait_mode(), &script("exit 0"), Some("gpu1"));
    h.ended(other, "succeeded");
    assert!(matches!(h.job(pin).state, JobState::Queued { .. }));
    kill(marked.pid, Signal::SIGKILL).unwrap();
    h.store()
        .cas_exit(protected_id, ProcessStatus::Running, &ExitReason::Cancelled)
        .unwrap();
    drop(held_lock);
    let operation = OperationId::new();
    h.store()
        .release_resource_attention(h.machine, operation, id)
        .unwrap();
    h.store()
        .release_resource_attention(h.machine, operation, id)
        .unwrap();
    h.ended(pin, "succeeded");
    assert!(
        h.store()
            .release_resource_attention(h.machine, OperationId::new(), id)
            .is_err()
    );
}

#[test]
fn notices_fire_once_per_episode_and_survive_restart() {
    let mut h = Harness::new("500ms");
    let low = h.submit(
        "low",
        held_mode(),
        &script("while :; do sleep 0.02; done"),
        None,
    );
    h.executing(low);
    // past the hold, so it blocks the high job instead of yielding to it
    h.backdate_past_hold("gpu0");
    let high = h.submit("high", wait_mode(), &script("exit 0"), None);
    wait(|| h.store().blocked_episode(h.machine).unwrap().is_some());
    h.stop();
    thread::sleep(Duration::from_millis(600));
    h.start();
    wait(|| h.events(high).contains(&JobEventKind::JobBlocked));
    let events = h.store().job_events(high).unwrap();
    let notice = events[0].blocked.as_ref().unwrap();
    assert_eq!(notice.blockers.len(), 1);
    assert_eq!(
        notice.episode,
        h.store().blocked_episode(h.machine).unwrap().unwrap().id
    );
    h.restart();
    thread::sleep(Duration::from_millis(700));
    assert_eq!(h.events(high), vec![JobEventKind::JobBlocked]);
    assert_eq!(
        h.store().require_task(h.task(low)).unwrap().status(),
        ProcessStatus::Running
    );
    h.cancel(high);
    let another = h.submit("high", wait_mode(), &script("exit 0"), None);
    wait(|| h.events(another).contains(&JobEventKind::JobBlocked));
    h.cancel(low);
    h.ended(low, "cancelled");
    h.ended(another, "succeeded");
}

#[test]
fn recovery_executing_and_committed_stops() {
    let mut h = Harness::new("30m");
    let body = "if [ \"$HOMEBASED_RESUME\" = 1 ]; then exit 0; fi; while [ ! -f \"$HOMEBASED_YIELD_FILE\" ]; do sleep 0.02; done; exit 75";
    let low = h.submit("low", json!({"mode":"yield"}), &script(body), None);
    h.executing(low);
    let task = h.task(low);
    h.restart();
    h.executing(low);
    assert_eq!(h.task(low), task);
    h.stop();
    h.store()
        .commit_stop(h.resource("gpu0"), task, StopCause::Yield, Utc::now())
        .unwrap();
    assert!(!h.home.task_dir(task).join("control/yield").exists());
    let high = h.submit("high", wait_mode(), &script("exit 0"), None);
    h.start();
    h.ended(high, "succeeded");
    h.ended(low, "succeeded");
    assert_eq!(
        h.events(low),
        vec![JobEventKind::JobPreempted, JobEventKind::JobSucceeded]
    );

    let low = h.submit(
        "low",
        json!({"mode":"restart"}),
        &script("if [ \"$HOMEBASED_RUN_NUMBER\" = 1 ]; then while :; do sleep 0.02; done; fi"),
        None,
    );
    h.executing(low);
    let task = h.task(low);
    h.stop();
    h.store()
        .commit_stop(h.resource("gpu0"), task, StopCause::Restart, Utc::now())
        .unwrap();
    assert!(
        h.store()
            .require_task(task)
            .unwrap()
            .cancel_requested_at
            .is_none()
    );
    h.start();
    h.ended(low, "succeeded");
    assert_eq!(h.job(low).runs, 2);
}

#[test]
fn recovery_terminal_cleanup_and_abandoned_reservation() {
    let mut h = Harness::new("30m");
    h.stop();
    let job = h.submit("low", wait_mode(), &script("exit 0"), None);
    let task = TaskId::new();
    let resource = h.resource("gpu0");
    h.store()
        .reserve_run(h.machine, job, resource, task, "/bin/sh".into(), Utc::now())
        .unwrap();
    h.store()
        .cas_status(task, ProcessStatus::Queued, ProcessStatus::Running)
        .unwrap();
    h.store()
        .cas_exit_with_evidence(
            task,
            ProcessStatus::Running,
            &ExitReason::Exit { code: 0 },
            crate::domain::ProcessGroupExitEvidence::ConfirmedExited,
            None,
        )
        .unwrap();
    assert!(matches!(
        h.store()
            .resource(resource)
            .unwrap()
            .unwrap()
            .run
            .unwrap()
            .phase,
        RunPhase::Cleaning { .. }
    ));
    h.store().begin_cleanup_attempt(resource, task).unwrap();
    h.start();
    h.ended(job, "succeeded");

    h.stop();
    let job = h.submit("low", wait_mode(), &script("exit 0"), None);
    let task = TaskId::new();
    h.store()
        .reserve_run(
            h.machine,
            job,
            resource,
            task,
            "/bin/sh".into(),
            Utc::now() - chrono::Duration::seconds(11),
        )
        .unwrap();
    h.start();
    h.ended(job, "succeeded");
    assert_eq!(
        h.store().require_task(task).unwrap().status(),
        ProcessStatus::Failed
    );
    assert_eq!(h.job(job).runs, 2);
    assert_eq!(h.events(job), vec![JobEventKind::JobSucceeded]);
}

#[test]
fn check_due_is_a_job_event_and_never_stops_the_run() {
    let mut h = Harness::new("30m");
    let job = h.submit(
        "low",
        wait_mode(),
        &script("while :; do sleep 0.02; done"),
        None,
    );
    h.executing(job);
    let task = h.task(job);
    h.stop();
    let connection = rusqlite::Connection::open(h.home.db_path()).unwrap();
    connection
        .execute(
            "UPDATE tasks SET created_at = ?1 WHERE id = ?2",
            rusqlite::params![
                (Utc::now() - chrono::Duration::minutes(31)).to_rfc3339(),
                task.to_string()
            ],
        )
        .unwrap();
    h.start();
    wait(|| h.events(job).contains(&JobEventKind::JobCheckDue));
    assert_eq!(
        h.store().require_task(task).unwrap().status(),
        ProcessStatus::Running
    );
    assert!(!h.store().is_event_task(task).unwrap());
    assert!(!h.store().produce_job_check_due(task).unwrap());
    h.restart();
    thread::sleep(Duration::from_millis(350));
    assert_eq!(h.events(job), vec![JobEventKind::JobCheckDue]);
    h.cancel(job);
    h.ended(job, "cancelled");
    assert_eq!(
        h.events(job),
        vec![JobEventKind::JobCheckDue, JobEventKind::JobCancelled]
    );
    assert!(!h.store().produce_job_check_due(task).unwrap());
}

/// The real process half of a lost worker: its children are swept before the
/// next job runs. The recovery logic around it, a cancel committed while the
/// daemon is down and the lost worker's failed job, runs in paused time in
/// `sim::a_cancel_while_down_and_a_lost_worker_recover`
#[test]
fn lost_worker_children_are_swept_before_the_next_job() {
    let mut h = Harness::new("30m");
    let pidfile = h.path("lost-children");
    let command = format!(
        "exec env HOMEBASED_CLEANUP_TEST_HELPER=group-leader HOMEBASED_CLEANUP_TEST_PIDFILE={} {} cleanup::tests::helper_process --exact --nocapture --test-threads=1",
        quote(&pidfile),
        quote(&std::env::current_exe().unwrap())
    );
    let job = h.submit("low", wait_mode(), &script(&command), None);
    h.executing(job);
    wait(|| pidfile.exists());
    let task = h.task(job);
    let row = h.store().require_task(task).unwrap();
    if let Some(identity) = row.child {
        h.helpers.push(identity);
    }
    let pid: i32 = fs::read_to_string(pidfile).unwrap().trim().parse().unwrap();
    if let Ok(identity) = cleanup::process_identity(Pid::from_raw(pid)) {
        h.helpers.push(identity);
    }
    kill(Pid::from_raw(row.pid().unwrap()), Signal::SIGKILL).unwrap();
    h.ended(job, "failed");
    assert_eq!(
        h.store().require_task(task).unwrap().status(),
        ProcessStatus::Lost
    );
    assert_eq!(h.events(job), vec![JobEventKind::JobFailed]);
    assert!(cleanup::process_identity(Pid::from_raw(pid)).is_err());
    let next = h.submit("low", wait_mode(), &script("exit 0"), None);
    h.ended(next, "succeeded");
}

#[test]
fn spawn_failure_serves_the_next_job() {
    let mut h = Harness::new("30m");
    h.stop();
    let job = h.submit("low", wait_mode(), &script("exit 0"), None);
    let task = TaskId::new();
    let resource = h.resource("gpu0");
    h.store()
        .reserve_run(h.machine, job, resource, task, "/bin/sh".into(), Utc::now())
        .unwrap();
    let checkpoint = h.store().run_checkpoint(task).unwrap().unwrap();
    checkpoint.prepare(&h.home).unwrap();
    // the accepted working directory can disappear before the worker spawns
    let missing = h.path("missing-cwd");
    let connection = rusqlite::Connection::open(h.home.db_path()).unwrap();
    connection
        .execute(
            "UPDATE tasks SET cwd = ?1 WHERE id = ?2",
            rusqlite::params![missing.display().to_string(), task.to_string()],
        )
        .unwrap();
    let lock = crate::runner::lock_before_spawn(&h.home.task_paths(task)).unwrap();
    crate::runner::spawn_task_run(&h.home, task, lock).unwrap();
    wait(|| h.store().require_task(task).unwrap().status().is_terminal());
    h.start();
    h.ended(job, "failed");
    assert_eq!(h.events(job), vec![JobEventKind::JobFailed]);
    let next = h.submit("low", wait_mode(), &script("exit 0"), None);
    h.ended(next, "succeeded");
}

#[test]
fn container_contract_uses_resource_and_fixed_mounts() {
    use crate::container::docker::{CreateContext, create_args};
    use crate::container::{ContainerUser, ContainerWorkload};
    let mut h = Harness::new("30m");
    h.stop();
    let resource = h.resource("gpu0");
    let job = h.submit("low", wait_mode(), &script("exit 0"), None);
    let task = TaskId::new();
    h.store()
        .reserve_run(h.machine, job, resource, task, "/bin/sh".into(), Utc::now())
        .unwrap();
    let mut checkpoint = h.store().run_checkpoint(task).unwrap().unwrap();
    checkpoint.resource.device = Some(3);
    checkpoint.step = crate::queue::checkpoint::StepKind::Container;
    checkpoint.prepare(&h.home).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(checkpoint.job_dir(&h.home))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o777, "a container user may have another UID");
    }
    checkpoint.request_yield(&h.home).unwrap();
    let workload = ContainerWorkload::from_value(&json!({
        "image": format!("sha256:{}", "0".repeat(64)), "memory": "1g",
        "network": "none", "read_only": true, "shm_size": "64m"
    }))
    .unwrap();
    let workload = checkpoint.container_workload(&h.home, &workload).unwrap();
    assert_eq!(workload.mounts[0].target, Path::new("/homebased/job"));
    assert!(!workload.mounts[0].read_only);
    assert_eq!(workload.mounts[1].target, Path::new("/homebased/run"));
    assert!(workload.mounts[1].read_only);
    let env: std::collections::BTreeMap<_, _> = workload
        .env
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    assert_eq!(env["HOMEBASED_JOB_DIR"], "/homebased/job");
    assert_eq!(env["HOMEBASED_YIELD_FILE"], "/homebased/run/yield");
    assert_eq!(env["CUDA_VISIBLE_DEVICES"], "0");
    assert_eq!(env["CUDA_DEVICE_ORDER"], "PCI_BUS_ID");
    let host = checkpoint.host_environment(&h.home);
    assert!(host.contains(&("CUDA_VISIBLE_DEVICES", "3".into())));
    // the host index means the card `nvidia-smi` and Docker call 3
    assert!(host.contains(&("CUDA_DEVICE_ORDER", "PCI_BUS_ID".into())));
    let paths = h.home.task_paths(task);
    let args = create_args(
        &workload,
        &CreateContext {
            task,
            cidfile: &paths.container_cid,
            default_user: ContainerUser::current(),
        },
    );
    assert!(
        args.windows(2)
            .any(|pair| pair == ["--gpus", "\"device=3\""])
    );
    assert!(args.windows(2).any(|pair| pair == ["--network", "none"]));
    assert!(args.iter().any(|arg| arg == "--read-only"));
    assert!(
        args.windows(2)
            .any(|pair| pair == ["--shm-size", "67108864"])
    );
    checkpoint.resource.device = None;
    let workload = checkpoint
        .container_workload(
            &h.home,
            &ContainerWorkload::from_value(&json!({
                "image": format!("sha256:{}", "0".repeat(64)),
                "memory": "1g",
                "env": { "CUDA_VISIBLE_DEVICES": "99", "CUDA_DEVICE_ORDER": "FASTEST_FIRST" },
            }))
            .unwrap(),
        )
        .unwrap();
    let args = create_args(
        &workload,
        &CreateContext {
            task,
            cidfile: &paths.container_cid,
            default_user: ContainerUser::current(),
        },
    );
    assert!(!args.iter().any(|arg| arg == "--gpus"));
    assert!(
        !workload
            .env
            .keys()
            .any(|key| matches!(key.as_str(), "CUDA_VISIBLE_DEVICES" | "CUDA_DEVICE_ORDER"))
    );
    assert!(
        !checkpoint
            .host_environment(&h.home)
            .iter()
            .any(|(key, _)| *key == "CUDA_VISIBLE_DEVICES")
    );
    h.cancel(job);
    h.store().request_cancel(task).unwrap();
}

#[test]
fn two_yields_keep_distinct_tasks_and_control_files() {
    let h = Harness::new("30m");
    let command = "echo \"$HOMEBASED_TASK_ID\" >> attempts; if [ \"$HOMEBASED_RUN_NUMBER\" = 3 ]; then test \"$HOMEBASED_RESUME\" = 1; test ! -e \"$HOMEBASED_YIELD_FILE\"; exit 0; fi; while [ ! -f \"$HOMEBASED_YIELD_FILE\" ]; do sleep 0.02; done; exit 75";
    let low = h.submit("low", json!({"mode":"yield"}), &script(command), None);
    h.executing(low);
    let first = h.task(low);
    let high = h.submit("high", wait_mode(), &script("exit 0"), None);
    h.ended(high, "succeeded");
    wait(|| h.job(low).runs == 2);
    h.executing(low);
    let second = h.task(low);
    assert_ne!(first, second);
    assert!(h.home.task_dir(first).join("control/yield").exists());
    assert!(!h.home.task_dir(second).join("control/yield").exists());
    let high = h.submit("high", wait_mode(), &script("exit 0"), None);
    h.ended(high, "succeeded");
    h.ended(low, "succeeded");
    let ids = fs::read_to_string(h.path("attempts")).unwrap();
    assert_eq!(ids.lines().count(), 3);
    assert_eq!(
        ids.lines().collect::<std::collections::BTreeSet<_>>().len(),
        3
    );
    assert_eq!(
        h.events(low),
        vec![
            JobEventKind::JobPreempted,
            JobEventKind::JobPreempted,
            JobEventKind::JobSucceeded
        ]
    );
}

#[test]
fn moves_and_cancel_do_not_withdraw_a_committed_yield() {
    use crate::queue::{LevelEnd, Placement, Priority};
    let h = Harness::new("30m");
    let body = "if [ \"$HOMEBASED_RESUME\" = 1 ]; then exit 0; fi; while [ ! -f \"$HOMEBASED_YIELD_FILE\" ]; do sleep 0.02; done; touch saw-yield; while [ ! -e finish-yield ]; do sleep 0.02; done; exit 75";
    let low = h.submit("low", json!({"mode":"yield"}), &script(body), None);
    h.executing(low);
    // an equal-priority job cannot preempt until the move raises its level
    let head = h.submit("low", wait_mode(), &script("exit 0"), None);
    thread::sleep(Duration::from_millis(300));
    assert!(!h.path("saw-yield").exists());
    h.store()
        .move_job(
            h.machine,
            OperationId::new(),
            head,
            Placement::Edge {
                priority: Some(Priority::High),
                end: LevelEnd::Front,
            },
        )
        .unwrap();
    wait(|| h.path("saw-yield").exists());
    h.cancel(head);
    h.store()
        .move_job(
            h.machine,
            OperationId::new(),
            low,
            Placement::Edge {
                priority: Some(Priority::High),
                end: LevelEnd::Front,
            },
        )
        .unwrap();
    fs::write(h.path("finish-yield"), "").unwrap();
    h.ended(low, "succeeded");
    h.ended(head, "cancelled");
    assert_eq!(
        h.events(low),
        vec![JobEventKind::JobPreempted, JobEventKind::JobSucceeded]
    );
    assert_eq!(h.job(head).runs, 0);
}

#[test]
fn step_boundary_is_success_and_restart_only_repeats_current_step() {
    let h = Harness::new("30m");
    let low = h.submit("low", json!({"mode":"yield"}), &[
        "echo step0 >> order; while [ ! -e \"$HOMEBASED_YIELD_FILE\" ]; do sleep 0.02; done; exit 0".into(),
        "test \"$HOMEBASED_STEP_INDEX\" = 1; test \"$HOMEBASED_RESUME\" = 0; echo step1 >> order".into(),
    ], None);
    h.executing(low);
    let high = h.submit("high", wait_mode(), &script("echo high >> order"), None);
    h.ended(high, "succeeded");
    h.ended(low, "succeeded");
    assert_eq!(
        fs::read_to_string(h.path("order")).unwrap(),
        "step0\nhigh\nstep1\n"
    );
    assert_eq!(h.events(low), vec![JobEventKind::JobSucceeded]);

    let low = h.submit("low", json!({"mode":"restart"}), &[
        "echo completed >> later-steps".into(),
        "echo \"$HOMEBASED_STEP_INDEX:$HOMEBASED_RUN_NUMBER:$HOMEBASED_RESUME\" >> later-steps; if [ \"$HOMEBASED_RUN_NUMBER\" = 2 ]; then while :; do sleep 0.02; done; fi".into(),
    ], None);
    wait(|| h.job(low).runs == 2);
    h.executing(low);
    wait(|| fs::read_to_string(h.path("later-steps")).is_ok_and(|text| text.lines().count() == 2));
    let high = h.submit("high", wait_mode(), &script("exit 0"), None);
    h.ended(high, "succeeded");
    h.ended(low, "succeeded");
    assert_eq!(
        fs::read_to_string(h.path("later-steps")).unwrap(),
        "completed\n1:2:0\n1:3:0\n"
    );
    assert_eq!(
        h.events(low),
        vec![JobEventKind::JobPreempted, JobEventKind::JobSucceeded]
    );
}

#[test]
fn missing_executable_fails_once_and_does_not_block_the_queue() {
    use std::os::unix::fs::PermissionsExt;
    let mut h = Harness::new("30m");
    h.stop();
    let executable = h.path("entry");
    fs::write(&executable, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o755)).unwrap();
    let spec = JobSpec::parse_value(&json!({
        "api_version": 1, "thread": "01a0ab97-a7aa-7463-a5b0-8d500e40e431", "name": "removed executable",
        "cwd": h.directory.path(), "timeout": "30m", "priority":"low", "preempt":{"mode":"wait"},
        "workload":{"type":"task", "command":[executable]},
    })).unwrap();
    spec.check_on_authority(&TaskEnv::capture().path).unwrap();
    let id = JobId::new();
    h.store()
        .submit_job(&NewJob {
            id,
            machine: h.machine,
            origin: h.machine,
            spec,
            env: TaskEnv::capture(),
            origin_protocol: crate::fleet::protocol::CLUSTER_PROTOCOL_VERSION,
            submitted_at: None,
            placement: None,
        })
        .unwrap();
    fs::remove_file(executable).unwrap();
    let next = h.submit("low", wait_mode(), &script("exit 0"), None);
    h.start();
    h.ended(id, "failed");
    h.ended(next, "succeeded");
    assert_eq!(h.job(id).runs, 1);
    assert_eq!(h.events(id), vec![JobEventKind::JobFailed]);
}

#[test]
fn unconfirmed_cleanup_waits_for_release_and_fresh_reservation_waits_for_bound() {
    let mut h = Harness::new("30m");
    h.stop();
    let resource = h.resource("gpu0");
    let job = h.submit("low", wait_mode(), &script("exit 0"), None);
    let task = TaskId::new();
    h.store()
        .reserve_run(h.machine, job, resource, task, "/bin/sh".into(), Utc::now())
        .unwrap();
    h.store()
        .cas_status(task, ProcessStatus::Queued, ProcessStatus::Running)
        .unwrap();
    h.store()
        .cas_exit(task, ProcessStatus::Running, &ExitReason::Exit { code: 0 })
        .unwrap();
    h.start();
    wait(|| {
        matches!(
            h.store()
                .resource(resource)
                .unwrap()
                .unwrap()
                .run
                .unwrap()
                .phase,
            RunPhase::Attention { .. }
        )
    });
    let RunPhase::Attention { id, failure } = h
        .store()
        .resource(resource)
        .unwrap()
        .unwrap()
        .run
        .unwrap()
        .phase
    else {
        panic!("attention missing")
    };
    assert_eq!(
        failure,
        crate::queue::CleanupFailure::ProcessGroupUnconfirmed
    );
    h.restart();
    thread::sleep(Duration::from_millis(350));
    assert_eq!(
        h.events(job),
        vec![JobEventKind::JobSucceeded, JobEventKind::JobAttention]
    );
    h.store()
        .release_resource_attention(h.machine, OperationId::new(), id)
        .unwrap();
    h.ended(job, "succeeded");

    h.stop();
    let job = h.submit("low", wait_mode(), &script("exit 0"), None);
    let task = TaskId::new();
    h.store()
        .reserve_run(h.machine, job, resource, task, "/bin/sh".into(), Utc::now())
        .unwrap();
    h.start();
    thread::sleep(Duration::from_millis(350));
    assert_eq!(
        h.store().require_task(task).unwrap().status(),
        ProcessStatus::Queued
    );
    assert_eq!(h.job(job).runs, 1);
    assert!(!h.home.task_paths(task).output.exists());
    let connection = rusqlite::Connection::open(h.home.db_path()).unwrap();
    connection
        .execute(
            "UPDATE resources SET run_reserved_at = ?1 WHERE id = ?2",
            rusqlite::params![
                (Utc::now() - chrono::Duration::seconds(11)).to_rfc3339(),
                resource.to_string()
            ],
        )
        .unwrap();
    h.ended(job, "succeeded");
    assert_eq!(h.job(job).runs, 2);
    assert_eq!(h.events(job), vec![JobEventKind::JobSucceeded]);
}

#[test]
fn an_idle_queue_sleeps_until_its_next_deadline_and_a_waiting_one_polls() {
    use super::{Pace, RECONCILE_INTERVAL};
    use crate::daemon::actors::store::CHANGE_FALLBACK;

    let now = Utc::now();
    let soon = now + chrono::Duration::seconds(10);
    let later = now + chrono::Duration::seconds(20);
    // no queued job and nothing timed: only a commit or the fallback wakes it
    assert_eq!(Pace::Until(None).wait(now), CHANGE_FALLBACK);
    assert_eq!(
        Pace::Until(Some(later))
            .min(Pace::Until(Some(soon)))
            .min(Pace::Until(None))
            .wait(now),
        Duration::from_secs(10)
    );
    assert_eq!(
        Pace::Until(Some(now + chrono::Duration::hours(1))).wait(now),
        CHANGE_FALLBACK
    );
    // a time the pass already reached never runs the next pass at once
    assert_eq!(
        Pace::Until(Some(now - chrono::Duration::seconds(1))).wait(now),
        RECONCILE_INTERVAL
    );
    // a queued job waits on memory or admission, which no commit announces
    assert_eq!(
        Pace::Until(Some(soon)).min(Pace::Poll).wait(now),
        RECONCILE_INTERVAL
    );
}

#[tokio::test]
async fn schedule_ci_offloads_gauge_read_and_launches_only_above_a_gpu_job_waiting_for_memory() {
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};

    use ractor::Actor;

    use super::{Pace, QueueArgs, RunProcesses, schedule_ci};
    use crate::clock::Clock;
    use crate::config::MemoryConfig;
    use crate::daemon::actors::StoreActor;
    use crate::daemon::actors::memory::{MemoryActor, MemoryArgs, MemoryLimits};
    use crate::error::AppError;
    use crate::fleet::protocol::ClusterProtocolVersion;
    use crate::queue::checkpoint::Checkpoint;
    use crate::queue::ci::{CiConfig, CommitFrom, CommitOrigin, JobClass, LoadLimit, SlotCapacity};
    use crate::queue::schedule::NoticeThresholds;
    use crate::queue::{CleanupFailure, Priority};
    use crate::store::CancelResult;

    #[derive(Default)]
    struct RecordingProcesses {
        launched: Mutex<Vec<TaskId>>,
    }

    impl RunProcesses for RecordingProcesses {
        async fn launch(
            &self,
            task: TaskId,
            prepared: Result<(), AppError>,
        ) -> Result<(), AppError> {
            prepared?;
            self.launched.lock().unwrap().push(task);
            Ok(())
        }

        async fn observe(&self, _task: TaskId) -> Result<(), AppError> {
            Ok(())
        }

        fn signal_stop(&self, _task: TaskId, _result: &CancelResult) {}

        fn request_yield(&self, _checkpoint: &Checkpoint) -> Result<(), AppError> {
            Ok(())
        }

        async fn cleanup(
            &self,
            _row: crate::domain::TaskRow,
            _protected: BTreeSet<Pid>,
        ) -> Result<(), CleanupFailure> {
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
    home.ensure().unwrap();
    let machine = MachineId::new();
    let class = JobClass::parse("cpu").unwrap();
    let store_conn = Store::open(&home.db_path()).unwrap();
    store_conn
        .set_ci_capacity(machine, &class, SlotCapacity::try_from(1).unwrap())
        .unwrap();
    let job_id = JobId::new();
    let spec = JobSpec::parse_value(&json!({
        "api_version": 1,
        "thread": uuid::Uuid::now_v7(),
        "name": "ci-gauge-test",
        "cwd": dir.path(),
        "priority": "medium",
        "preempt": { "mode": "wait" },
        "ci": { "class": "cpu", "kill_after": "10m" },
        "steps": [
            { "type": "task", "command": ["true"] }
        ]
    }))
    .unwrap();
    store_conn
        .submit_job(&NewJob {
            id: job_id,
            machine,
            origin: machine,
            spec,
            env: TaskEnv {
                path: "/bin:/usr/bin".into(),
                home: dir.path().display().to_string(),
            },
            origin_protocol: ClusterProtocolVersion(1),
            submitted_at: Some(Utc::now()),
            placement: None,
        })
        .unwrap();
    drop(store_conn);

    let (store, store_handle) = Actor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (memory, memory_handle) = Actor::spawn(
        None,
        MemoryActor,
        MemoryArgs {
            limits: MemoryLimits::new(&MemoryConfig::default()),
            store: store.clone(),
            machine,
        },
    )
    .await
    .unwrap();
    let processes = Arc::new(RecordingProcesses::default());
    let args = QueueArgs {
        home: home.clone(),
        machine,
        store: store.clone(),
        processes: Arc::clone(&processes),
        thresholds: NoticeThresholds::default(),
        ci: CiConfig {
            checkout_root: Some(dir.path().join("checkouts")),
            max_load_per_core: LoadLimit::parse(1000.0).unwrap(),
            min_free_disk: 0,
        },
        commits: CommitOrigin {
            from: CommitFrom::Remote,
            program: PathBuf::from("/bin/true"),
        },
        memory: memory.clone(),
        clock: Clock::System,
        stall: None,
    };

    // a medium or high GPU job waiting for memory keeps this medium CI job out
    for gpu_level in [Priority::Medium, Priority::High] {
        schedule_ci(&args, Some(gpu_level)).await.unwrap();
        assert!(processes.launched.lock().unwrap().is_empty(), "{gpu_level}");
    }
    // a low one does not, since the CI job is above its level
    let pace = schedule_ci(&args, Some(Priority::Low)).await.unwrap();
    assert_eq!(pace, Pace::Poll);
    assert_eq!(processes.launched.lock().unwrap().len(), 1);

    memory.stop(None);
    memory_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();
}

#[tokio::test]
async fn reconcile_batches_observations_across_executing_runs() {
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};

    use ractor::Actor;

    use super::{QueueActor, QueueArgs, QueueMsg, RunProcesses};
    use crate::clock::Clock;
    use crate::config::MemoryConfig;
    use crate::daemon::actors::StoreActor;
    use crate::daemon::actors::memory::{MemoryActor, MemoryArgs, MemoryLimits};
    use crate::error::AppError;
    use crate::fleet::protocol::ClusterProtocolVersion;
    use crate::queue::CleanupFailure;
    use crate::queue::checkpoint::Checkpoint;
    use crate::queue::ci::{CiConfig, CommitFrom, CommitOrigin, JobClass, SlotCapacity};
    use crate::queue::schedule::NoticeThresholds;
    use crate::store::CancelResult;

    #[derive(Default)]
    struct BatchRecordingProcesses {
        batches: Mutex<Vec<Vec<TaskId>>>,
    }

    impl RunProcesses for BatchRecordingProcesses {
        async fn launch(
            &self,
            _task: TaskId,
            prepared: Result<(), AppError>,
        ) -> Result<(), AppError> {
            prepared
        }

        async fn observe(&self, task: TaskId) -> Result<(), AppError> {
            self.batches.lock().unwrap().push(vec![task]);
            Ok(())
        }

        async fn observe_many(&self, tasks: &[TaskId]) -> Result<(), AppError> {
            self.batches.lock().unwrap().push(tasks.to_vec());
            Ok(())
        }

        fn signal_stop(&self, _task: TaskId, _result: &CancelResult) {}

        fn request_yield(&self, _checkpoint: &Checkpoint) -> Result<(), AppError> {
            Ok(())
        }

        async fn cleanup(
            &self,
            _row: crate::domain::TaskRow,
            _protected: BTreeSet<Pid>,
        ) -> Result<(), CleanupFailure> {
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
    home.ensure().unwrap();
    let machine = MachineId::new();
    let class = JobClass::parse("cpu").unwrap();
    let store_conn = Store::open(&home.db_path()).unwrap();
    store_conn
        .set_ci_capacity(machine, &class, SlotCapacity::try_from(2).unwrap())
        .unwrap();
    let resources = store_conn.resources_on(machine).unwrap();
    assert_eq!(resources.len(), 2);

    let mut expected_tasks = Vec::new();
    for resource in &resources {
        let job_id = JobId::new();
        let spec = JobSpec::parse_value(&json!({
            "api_version": 1,
            "thread": uuid::Uuid::now_v7(),
            "name": "batch-observe-test",
            "cwd": dir.path(),
            "priority": "medium",
            "preempt": { "mode": "wait" },
            "ci": { "class": "cpu", "kill_after": "10m" },
            "steps": [{ "type": "task", "command": ["true"] }]
        }))
        .unwrap();
        store_conn
            .submit_job(&NewJob {
                id: job_id,
                machine,
                origin: machine,
                spec,
                env: TaskEnv {
                    path: "/bin:/usr/bin".into(),
                    home: dir.path().display().to_string(),
                },
                origin_protocol: ClusterProtocolVersion(1),
                submitted_at: Some(Utc::now()),
                placement: None,
            })
            .unwrap();
        let task = TaskId::new();
        store_conn
            .reserve_run(
                machine,
                job_id,
                resource.resource.id,
                task,
                PathBuf::from("/bin/true"),
                Utc::now(),
            )
            .unwrap();
        assert!(
            store_conn
                .cas_status(task, ProcessStatus::Queued, ProcessStatus::Running)
                .unwrap()
                .is_some()
        );
        store_conn.confirm_job_run_started(task).unwrap();
        expected_tasks.push(task);
    }
    drop(store_conn);

    let (store, store_handle) = Actor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (memory, memory_handle) = Actor::spawn(
        None,
        MemoryActor,
        MemoryArgs {
            limits: MemoryLimits::new(&MemoryConfig::default()),
            store: store.clone(),
            machine,
        },
    )
    .await
    .unwrap();
    let processes = Arc::new(BatchRecordingProcesses::default());
    let (queue, queue_handle) = Actor::spawn(
        None,
        QueueActor::new(),
        QueueArgs {
            home: home.clone(),
            machine,
            store: store.clone(),
            processes: Arc::clone(&processes),
            thresholds: NoticeThresholds::default(),
            ci: CiConfig::default(),
            commits: CommitOrigin {
                from: CommitFrom::Remote,
                program: PathBuf::from("/bin/true"),
            },
            memory: memory.clone(),
            clock: Clock::System,
            stall: None,
        },
    )
    .await
    .unwrap();

    // wait for the initial reconcile pass to observe both executing runs in one batch
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let batches = processes.batches.lock().unwrap().clone();
        if !batches.is_empty() {
            assert_eq!(batches[0].len(), 2, "expected one batch of 2: {batches:?}");
            for task in &expected_tasks {
                assert!(batches[0].contains(task));
            }
            break;
        }
        assert!(Instant::now() < deadline, "reconcile did not observe runs");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let _ = queue.cast(QueueMsg::Reconcile);
    queue.stop(None);
    let _ = queue_handle.await;
    memory.stop(None);
    let _ = memory_handle.await;
    store.stop(None);
    let _ = store_handle.await;
}

#[tokio::test]
async fn a_stall_alert_is_queued_as_a_message_to_the_configured_thread() {
    use std::sync::Arc;

    use ractor::Actor;

    use super::{QueueArgs, StallAlerts, send_stall_alert};
    use crate::clock::Clock;
    use crate::config::MemoryConfig;
    use crate::daemon::actors::StoreActor;
    use crate::daemon::actors::memory::{
        AtLevel, JobMemory, MemoryActor, MemoryArgs, MemoryLimits,
    };
    use crate::fleet::protocol::ClusterProtocolVersion;
    use crate::memory::{MemPeak, MemoryWait};
    use crate::message::MessageTarget;
    use crate::queue::Priority;
    use crate::queue::ci::{CiConfig, CommitFrom, CommitOrigin};
    use crate::queue::schedule::NoticeThresholds;
    use crate::queue::stall::{AlertMachine, AlertThread, GpuStallConfig, IdleGpu, StallDue};

    const GIB: u64 = 1 << 30;
    let dir = tempfile::tempdir().unwrap();
    let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
    home.ensure().unwrap();
    let machine = MachineId::new();
    let job = JobId::new();
    let spec = JobSpec::parse_value(&json!({
        "api_version": 1,
        "thread": uuid::Uuid::now_v7(),
        "name": "trace",
        "cwd": dir.path(),
        "priority": "medium",
        "mem_peak": 40,
        "preempt": { "mode": "wait" },
        "steps": [{ "type": "task", "command": ["true"] }]
    }))
    .unwrap();
    Store::open(&home.db_path())
        .unwrap()
        .submit_job(&NewJob {
            id: job,
            machine,
            origin: machine,
            spec,
            env: TaskEnv {
                path: "/bin:/usr/bin".into(),
                home: dir.path().display().to_string(),
            },
            origin_protocol: ClusterProtocolVersion(1),
            submitted_at: Some(Utc::now()),
            placement: None,
        })
        .unwrap();

    let (store, store_handle) = Actor::spawn(None, StoreActor, home.db_path().into())
        .await
        .unwrap();
    let (memory, memory_handle) = Actor::spawn(
        None,
        MemoryActor,
        MemoryArgs {
            limits: MemoryLimits::new(&MemoryConfig::default()),
            store: store.clone(),
            machine,
        },
    )
    .await
    .unwrap();
    let args = QueueArgs {
        home: home.clone(),
        machine,
        store: store.clone(),
        processes: Arc::new(()),
        thresholds: NoticeThresholds::default(),
        ci: CiConfig::default(),
        commits: CommitOrigin {
            from: CommitFrom::Remote,
            program: PathBuf::from("/bin/true"),
        },
        memory: memory.clone(),
        clock: Clock::System,
        stall: None,
    };
    let alerts = StallAlerts {
        config: GpuStallConfig {
            machine: Some(AlertMachine::parse("root-box").unwrap()),
            thread: AlertThread::parse("thread_root").unwrap(),
            after: Duration::from_secs(5 * 60),
            cooldown: Duration::from_secs(30 * 60),
        },
        machine_name: "forge".into(),
    };
    let gpu = IdleGpu {
        resource: ResourceId::new(),
        name: "gpu0".parse().unwrap(),
        waiting: vec![job],
    };
    let mut jobs = JobMemory::default();
    jobs.waits.insert(
        job,
        AtLevel {
            priority: Priority::Medium,
            value: MemoryWait::Room {
                peak: MemPeak::parse("40").unwrap(),
                free: 33 * GIB,
                bar: 40 * GIB,
            },
        },
    );
    let due = StallDue {
        stalled_for: Duration::from_secs(6 * 60),
    };
    send_stall_alert(&args, &alerts, &gpu, due, &jobs)
        .await
        .unwrap();

    memory.stop(None);
    memory_handle.await.unwrap();
    store.stop(None);
    store_handle.await.unwrap();

    // one message, due now, to the configured thread on the configured machine
    let queued = Store::open(&home.db_path())
        .unwrap()
        .scheduled_messages(false)
        .unwrap();
    assert_eq!(queued.len(), 1, "{queued:?}");
    let message = &queued[0];
    assert!(message.deliver_at <= Utc::now());
    match &message.request.target {
        MessageTarget::Reference {
            machine,
            reference,
            carried_by,
        } => assert_eq!(
            (machine.as_str(), reference.as_str(), carried_by),
            ("root-box", "thread_root", &None)
        ),
        other => panic!("expected a thread reference, got {other:?}"),
    }
    let body = &message.request.body;
    assert!(
        body.starts_with("GPU stall on forge: gpu0 has had no run for 6m"),
        "{body}"
    );
    assert!(body.contains(&format!("job {job} \"trace\"")), "{body}");
    assert!(body.contains("its peak is the whole bar"), "{body}");
}
