use std::collections::BTreeSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{Connection, params};
use tempfile::{TempDir, tempdir};
use uuid::Uuid;

use super::{
    Entry, EntryState, KeepReason, Limits, LiveReason, OutputKind, Owner, PassMode, PruneReason,
    RetentionConfig, Sibling, Verdict, plan, run_pass,
};
use crate::domain::ThreadId;
use crate::home::Home;
use crate::store::Store;
use crate::t3::T3Env;

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

fn days_ago(days: u32) -> DateTime<Utc> {
    Utc::now() - chrono::Duration::from_std(days * DAY).unwrap()
}

fn stamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// A state directory with a database, and helpers that write the few columns
/// retention reads straight into it
struct Fixture {
    _dir: TempDir,
    home: Home,
    conn: Connection,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().join("state"))).unwrap();
        home.ensure().unwrap();
        drop(Store::open(&home.db_path()).unwrap());
        let conn = Connection::open(home.db_path()).unwrap();
        Self {
            _dir: dir,
            home,
            conn,
        }
    }

    fn checkouts(&self) -> PathBuf {
        self.home.root().join("ci").join("checkouts")
    }

    /// A task row and its directory with a 4 KiB `output.log`, both dated `at`
    fn task(&self, thread: Uuid, status: &str, at: DateTime<Utc>, cwd: &Path) -> Uuid {
        let id = Uuid::now_v7();
        self.conn
            .execute(
                "INSERT INTO tasks (id, thread_id, name, workload_json, cwd, timeout_secs,
                     env_path, env_home, binary, status, created_at, updated_at,
                     process_group_exit_evidence)
                 VALUES (?1, ?2, 'job', '{\"type\":\"task\",\"command\":[\"true\"]}', ?3, '60',
                     '/bin', '/tmp', '/bin/true', ?4, ?5, ?5, 'unconfirmed')",
                params![
                    id.to_string(),
                    thread.to_string(),
                    cwd.to_string_lossy(),
                    status,
                    stamp(at)
                ],
            )
            .unwrap();
        let dir = self.home.tasks_dir().join(id.to_string());
        write_dated(&dir.join("output.log"), 4096, at);
        id
    }

    fn ended_task(&self, thread: Uuid, at: DateTime<Utc>) -> Uuid {
        self.task(thread, "succeeded", at, Path::new("/tmp"))
    }

    /// A succeeded queue job and its `state/` checkpoint
    fn job(&self, thread: Uuid, at: DateTime<Utc>) -> Uuid {
        let id = Uuid::now_v7();
        let machine = Uuid::now_v7().to_string();
        self.conn
            .execute(
                "INSERT INTO resource_jobs (id, machine, origin_machine, thread_id, spec_json,
                     spec_digest, env_path, env_home, priority, state, step, last_run_number,
                     event_seq, created_at, updated_at)
                 VALUES (?1, ?2, ?2, ?3, '{}', 'digest', '/bin', '/tmp', 1, 'succeeded', 0, 1, 0,
                     ?4, ?4)",
                params![id.to_string(), machine, thread.to_string(), stamp(at)],
            )
            .unwrap();
        let state = self.home.jobs_dir().join(id.to_string()).join("state");
        write_dated(&state.join("state.pt"), 64 * 1024, at);
        id
    }

    /// A service row created at `created`, ended at `ended` unless live, with
    /// a 4 KiB `output.log` in its directory when `with_dir`
    fn service(&self, run: ServiceRun<'_>) -> Uuid {
        let id = Uuid::now_v7();
        let ended = run.ended.map(stamp);
        self.conn
            .execute(
                "INSERT INTO services (id, owner_thread, standing, service_json, created_at,
                     ended_at, ending_json, event_due)
                 VALUES (?1, ?2, ?3, '{}', ?4, ?5, CASE WHEN ?5 IS NOT NULL THEN '{}' END, ?6)",
                params![
                    id.to_string(),
                    run.owner.map(|owner| owner.to_string()),
                    run.standing,
                    stamp(run.created),
                    ended,
                    run.unsettled_event,
                ],
            )
            .unwrap();
        if run.with_dir {
            let at = run.ended.unwrap_or(run.created);
            write_dated(&self.service_dir(id).join("output.log"), 4096, at);
        }
        id
    }

    fn service_dir(&self, id: Uuid) -> PathBuf {
        self.home.services_dir().join(id.to_string())
    }

    fn task_dir(&self, id: Uuid) -> PathBuf {
        self.home.tasks_dir().join(id.to_string())
    }

    /// A home without T3 Code, whose T3 part of a pass is skipped
    fn no_t3(&self) -> T3Env {
        T3Env::new(self._dir.path().to_path_buf(), std::ffi::OsString::new())
    }

    fn pass(&self, config: &RetentionConfig, mode: PassMode) -> super::GcReport {
        run_pass(
            &self.home,
            &self.checkouts(),
            &self.no_t3(),
            config,
            mode,
            &|| false,
        )
        .unwrap()
    }
}

/// One service run for [`Fixture::service`]
#[derive(Clone, Copy)]
struct ServiceRun<'a> {
    owner: Option<Uuid>,
    standing: Option<&'a str>,
    created: DateTime<Utc>,
    ended: Option<DateTime<Utc>>,
    unsettled_event: bool,
    with_dir: bool,
}

impl ServiceRun<'_> {
    /// An owned run that ended an hour after it started, with its directory
    fn owned(owner: Uuid, created: DateTime<Utc>) -> Self {
        Self {
            owner: Some(owner),
            standing: None,
            created,
            ended: Some(created + chrono::Duration::hours(1)),
            unsettled_event: false,
            with_dir: true,
        }
    }
}

/// Write `bytes` to `path` and date it and its parent directories at `at`
fn write_dated(path: &Path, bytes: usize, at: DateTime<Utc>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, vec![7_u8; bytes]).unwrap();
    let time = SystemTime::from(at);
    File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(time)
        .unwrap();
    let mut dir = path.parent();
    while let Some(current) = dir {
        if current.file_name().is_some_and(|name| {
            ["tasks", "jobs", "services", "checkouts"].contains(&name.to_string_lossy().as_ref())
        }) {
            break;
        }
        File::open(current).unwrap().set_modified(time).unwrap();
        dir = current.parent();
    }
}

#[test]
fn a_pass_prunes_only_ended_output_nothing_needs_and_tombstones_its_rows() {
    let fixture = Fixture::new();
    let config = RetentionConfig::default();
    let old = days_ago(20);

    // five old tasks of one thread: keep_last 3 keeps the newest three
    let thread = Uuid::now_v7();
    let mut history: Vec<Uuid> = (0..5)
        .map(|offset| fixture.ended_task(thread, old + chrono::Duration::hours(offset)))
        .collect();
    let kept_recent = history.split_off(2);
    let pruned_old = history;

    // old output that something still needs, each on a thread of its own
    let running = fixture.task(Uuid::now_v7(), "running", old, Path::new("/tmp"));
    let unsettled = fixture.ended_task(Uuid::now_v7(), old);
    fixture
        .conn
        .execute(
            "INSERT INTO origin_inbox (task_id, seq, event_json, delivery_json)
             VALUES (?1, 1, '{}', '{}')",
            [unsettled.to_string()],
        )
        .unwrap();
    let depended_on = fixture.ended_task(Uuid::now_v7(), old);
    fixture
        .conn
        .execute(
            "INSERT INTO origin_routes (request_id, task_id, route_json, after_json)
             VALUES (?1, ?2, '{}', ?3)",
            params![
                Uuid::now_v7().to_string(),
                Uuid::now_v7().to_string(),
                format!("[\"{depended_on}\"]")
            ],
        )
        .unwrap();
    let slept_on = fixture.ended_task(Uuid::now_v7(), old);
    fixture
        .conn
        .execute(
            "INSERT INTO sleep_holds (target_kind, target_id, thread_id, created_at)
             VALUES ('task', ?1, ?2, ?3)",
            params![
                slept_on.to_string(),
                Uuid::now_v7().to_string(),
                stamp(Utc::now())
            ],
        )
        .unwrap();
    let needed = [running, unsettled, depended_on, slept_on];

    // young tasks: one thread with four, so one is neither recent nor old
    let young_thread = Uuid::now_v7();
    let young: Vec<Uuid> = (0..4)
        .map(|offset| fixture.ended_task(young_thread, days_ago(5 - offset)))
        .collect();

    // a directory from an earlier database, and one whose worker still runs
    let legacy = fixture.task_dir(Uuid::now_v7());
    write_dated(&legacy.join("output.log"), 4096, old);
    let locked = fixture.task_dir(Uuid::now_v7());
    write_dated(&locked.join("runner.lock"), 0, old);
    let lock = nix::fcntl::Flock::lock(
        File::open(locked.join("runner.lock")).unwrap(),
        nix::fcntl::FlockArg::LockExclusiveNonblock,
    )
    .unwrap();

    // keep_last 1 keeps the thread's newer job
    let job_thread = Uuid::now_v7();
    let old_job = fixture.job(job_thread, old);
    let young_job = fixture.job(job_thread, days_ago(3));

    // an idle slot clone last used ten days ago, and a busy one
    let idle_clone = fixture
        .checkouts()
        .join("repo-0011223344556677")
        .join("rust-1");
    write_dated(
        &idle_clone.join("target").join("lib.rlib"),
        8192,
        days_ago(10),
    );
    fixture.task(Uuid::now_v7(), "succeeded", days_ago(10), &idle_clone);
    let busy_clone = fixture
        .checkouts()
        .join("repo-0011223344556677")
        .join("rust-2");
    write_dated(
        &busy_clone.join("target").join("lib.rlib"),
        8192,
        days_ago(10),
    );
    fixture.task(Uuid::now_v7(), "running", days_ago(10), &busy_clone);

    let dry = fixture.pass(&config, PassMode::DryRun);
    assert!(dry.dry_run);
    let planned: Vec<&Path> = dry
        .pruned
        .iter()
        .map(|entry| entry.path.as_path())
        .collect();
    assert_eq!(planned.len(), 5, "{planned:?}");
    assert!(
        fixture.task_dir(pruned_old[0]).exists(),
        "a dry run removes nothing"
    );

    let report = fixture.pass(&config, PassMode::Apply);
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(report.pruned.len(), 5);
    // a home without T3 skips only the T3 part
    assert!(
        matches!(&report.t3, Some(super::T3Report::Skipped { reason }) if reason.contains("not installed")),
        "{:?}",
        report.t3
    );
    for id in &pruned_old {
        assert!(!fixture.task_dir(*id).exists());
    }
    assert!(!legacy.exists());
    assert!(!fixture.home.jobs_dir().join(old_job.to_string()).exists());
    assert!(!idle_clone.exists());

    for id in kept_recent.iter().chain(&needed).chain(&young) {
        assert!(fixture.task_dir(*id).exists(), "{id} must be kept");
    }
    assert!(locked.exists());
    assert!(fixture.home.jobs_dir().join(young_job.to_string()).exists());
    assert!(busy_clone.exists());

    let store = Store::open(&fixture.home.db_path()).unwrap();
    assert!(
        store
            .pruned_at(OutputKind::Task, pruned_old[0])
            .unwrap()
            .is_some()
    );
    assert!(store.pruned_at(OutputKind::Job, old_job).unwrap().is_some());
    assert!(
        store
            .pruned_at(OutputKind::Task, kept_recent[0])
            .unwrap()
            .is_none()
    );

    let task_kind = &report.kinds[0];
    assert_eq!(task_kind.kind, OutputKind::Task);
    // the idle clone's run is the newest task of its thread
    assert_eq!(task_kind.kept_recent, 3 + 3 + 1);
    // the locked directory and the busy clone's run are live too
    assert_eq!(task_kind.kept_live, needed.len() + 2);
    assert_eq!(task_kind.kept_young, 1);

    let again = fixture.pass(&config, PassMode::Apply);
    assert!(again.pruned.is_empty(), "{:?}", again.pruned);
    drop(lock);
}

#[test]
fn chains_waiting_reports_open_jobs_and_work_during_the_walk_keep_output_until_their_work_ends() {
    let fixture = Fixture::new();
    let mut config = RetentionConfig::default();
    config.tasks.keep_last = 0;
    let old = days_ago(20);
    let thread = Uuid::now_v7();

    // a running worker parked on an old task's result
    let waited_on = fixture.ended_task(thread, old);
    let reporter = fixture.task(thread, "running", old, Path::new("/tmp"));
    fixture
        .conn
        .execute(
            "INSERT INTO reports (task_id, seq, outcome, summary, reported_at, waiting_on, notes)
             VALUES (?1, 1, 'waiting', 'parked', ?2, ?3, '')",
            params![
                reporter.to_string(),
                stamp(Utc::now()),
                format!("{{\"kind\":\"task\",\"id\":\"{waited_on}\"}}")
            ],
        )
        .unwrap();

    // an ended run of a chain whose next run is still going
    let chain = Uuid::now_v7().to_string();
    let earlier = fixture.ended_task(thread, old);
    let later = fixture.task(thread, "running", old, Path::new("/tmp"));
    fixture
        .conn
        .execute(
            "INSERT INTO task_chains (id, state_json, updated_at) VALUES (?1, '{}', ?2)",
            params![chain, stamp(Utc::now())],
        )
        .unwrap();
    for (run, task) in [(1, earlier), (2, later)] {
        fixture
            .conn
            .execute(
                "INSERT INTO chain_runs (task_id, chain_id, run_number) VALUES (?1, ?2, ?3)",
                params![task.to_string(), chain, run],
            )
            .unwrap();
    }

    // a preempted run of a queue job that waits to run again
    let job = fixture.job(thread, old);
    let preempted = fixture.task(thread, "preempted", old, Path::new("/tmp"));
    fixture
        .conn
        .execute_batch(&format!(
            "UPDATE resource_jobs SET state = 'queued', position = 1, resume = 1 WHERE id = '{job}';
             UPDATE tasks SET resource_job_id = '{job}', run_number = 1, step_index = 0
                 WHERE id = '{preempted}';"
        ))
        .unwrap();

    // a Claude worker whose usage the backfill has not read yet
    let unread = fixture.ended_task(thread, old);
    fixture
        .conn
        .execute(
            "UPDATE tasks SET workload_json = '{\"type\":\"agent\",\"agent\":\"claude\"}'
             WHERE id = ?1",
            [unread.to_string()],
        )
        .unwrap();

    // a slot clone last used ten days ago, which a short run uses again
    // during the walk
    let clone = fixture
        .checkouts()
        .join("repo-0011223344556677")
        .join("rust-1");
    write_dated(&clone.join("target").join("lib.rlib"), 8192, days_ago(10));
    fixture.task(Uuid::now_v7(), "succeeded", days_ago(10), &clone);

    // a dependent submitted on an old task after the pass read its facts
    let late = fixture.ended_task(thread, old);
    let dependent = Uuid::now_v7().to_string();
    let submitted = std::cell::Cell::new(false);
    let submit_during_walk = || {
        if !submitted.replace(true) {
            fixture
                .conn
                .execute(
                    "INSERT INTO origin_routes (request_id, task_id, route_json, after_json)
                     VALUES (?1, ?2, '{}', ?3)",
                    params![
                        Uuid::now_v7().to_string(),
                        dependent,
                        format!("[\"{late}\"]")
                    ],
                )
                .unwrap();
            fixture.task(Uuid::now_v7(), "succeeded", Utc::now(), &clone);
        }
        false
    };

    let protected = [waited_on, earlier, preempted, unread, late];
    let report = run_pass(
        &fixture.home,
        &fixture.checkouts(),
        &fixture.no_t3(),
        &config,
        PassMode::Apply,
        &submit_during_walk,
    )
    .unwrap();
    assert!(submitted.get());
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    for id in protected {
        assert!(fixture.task_dir(id).exists(), "{id} must be kept");
    }
    assert!(clone.exists(), "a clone used during the walk must be kept");
    let store = Store::open(&fixture.home.db_path()).unwrap();
    assert!(
        store.pruned_at(OutputKind::Task, late).unwrap().is_none(),
        "a kept entry gets no tombstone"
    );

    // once the work that needed them ends, they go
    let now = stamp(Utc::now());
    fixture
        .conn
        .execute_batch(&format!(
            "UPDATE tasks SET status = 'succeeded' WHERE id IN ('{reporter}', '{later}');
             UPDATE resource_jobs SET state = 'succeeded', position = NULL, resume = NULL WHERE id = '{job}';
             UPDATE origin_routes SET outcome = 'succeeded' WHERE task_id = '{dependent}';
             INSERT INTO task_usage (task_id, complete, turns, models_json, recorded_at)
                 VALUES ('{unread}', 1, 1, '{{}}', '{now}');"
        ))
        .unwrap();
    fixture.pass(&config, PassMode::Apply);
    for id in protected.into_iter().chain([reporter, later]) {
        assert!(!fixture.task_dir(id).exists(), "{id} must be pruned");
        assert!(store.pruned_at(OutputKind::Task, id).unwrap().is_some());
    }
}

#[test]
fn a_tombstoned_directory_left_by_an_interrupted_pass_is_removed_next_time() {
    let fixture = Fixture::new();
    let id = fixture.ended_task(Uuid::now_v7(), days_ago(1));
    fixture
        .conn
        .execute(
            "INSERT INTO pruned_outputs (kind, id, pruned_at, bytes, reason)
             VALUES ('task', ?1, ?2, 4096, 'age')",
            params![id.to_string(), stamp(Utc::now())],
        )
        .unwrap();

    let report = fixture.pass(&RetentionConfig::default(), PassMode::Apply);

    assert!(!fixture.task_dir(id).exists());
    assert_eq!(report.pruned[0].reason, PruneReason::Leftover);
}

#[test]
fn a_task_stays_dated_by_its_last_settled_event_after_compaction_removes_it() {
    let fixture = Fixture::new();
    let mut config = RetentionConfig::default();
    config.tasks.keep_last = 0;
    config.tasks.limits.max_age = 60 * DAY;
    let thread = Uuid::now_v7();
    // both ended 70 days ago; one reached its origin 50 days ago, and that
    // event's row is gone, leaving only its receipts
    let settled_late = fixture.ended_task(thread, days_ago(70));
    let settled_early = fixture.ended_task(thread, days_ago(70));
    for (task, settled) in [(settled_late, days_ago(50)), (settled_early, days_ago(70))] {
        fixture
            .conn
            .execute_batch(&format!(
                "INSERT INTO executor_event_receipts
                     (task_id, seq, event_digest, result_json, terminal_callback, acknowledged_at)
                 VALUES ('{task}', 1, 'd', '\"acknowledged\"', 1, '{at}');
                 INSERT INTO origin_event_receipts
                     (task_id, seq, event_digest, delivery_json, terminal_callback, settled_at)
                 VALUES ('{task}', 1, 'd', '{{\"type\":\"delivered\"}}', 1, '{at}');",
                at = stamp(settled)
            ))
            .unwrap();
    }

    fixture.pass(&config, PassMode::Apply);

    assert!(fixture.task_dir(settled_late).exists());
    assert!(!fixture.task_dir(settled_early).exists());
}

fn ended(kind: OutputKind, thread: u128, days: u32, bytes: u64) -> Entry {
    Entry {
        kind,
        path: PathBuf::from(format!("/state/{thread}/{days}")),
        owner: Owner::Unreferenced,
        bytes,
        state: EntryState::Ended {
            at: days_ago(days),
            thread: Some(Sibling {
                thread: ThreadId(Uuid::from_u128(thread)),
                ended: days_ago(days),
            }),
        },
    }
}

#[test]
fn a_size_limit_prunes_the_oldest_young_output_but_never_inside_min_age_or_keep_last() {
    let mut config = RetentionConfig::default();
    config.jobs.limits = Limits {
        max_age: 14 * DAY,
        max_size: Some(250),
    };
    let entries = vec![
        // newest of its thread, so kept whatever the size
        ended(OutputKind::Job, 1, 3, 100),
        ended(OutputKind::Job, 1, 4, 100),
        ended(OutputKind::Job, 1, 6, 100),
        ended(OutputKind::Job, 2, 5, 100),
        // inside min_age
        Entry {
            state: EntryState::Ended {
                at: Utc::now() - chrono::Duration::hours(2),
                thread: None,
            },
            ..ended(OutputKind::Job, 3, 0, 100)
        },
        Entry {
            state: EntryState::Live {
                reason: LiveReason::Running,
            },
            ..ended(OutputKind::Job, 4, 30, 100)
        },
    ];

    let verdicts = plan(&config, Utc::now(), &entries);

    assert_eq!(
        verdicts,
        vec![
            Verdict::Keep(KeepReason::Recent),
            Verdict::Prune(PruneReason::Size),
            Verdict::Prune(PruneReason::Size),
            Verdict::Keep(KeepReason::Recent),
            Verdict::Keep(KeepReason::Young),
            Verdict::Keep(KeepReason::Live {
                reason: LiveReason::Running
            }),
        ]
    );
}

#[test]
fn a_pass_prunes_ended_service_runs_with_their_rows_but_keeps_standing_history() {
    let fixture = Fixture::new();
    let config = RetentionConfig::default();
    let old = days_ago(20);
    let hour = |hours: i64| old + chrono::Duration::hours(hours);

    // one thread's six old runs: keep_last 3 keeps the newest three, a held
    // runner lock keeps another, and the oldest never got a directory
    let thread = Uuid::now_v7();
    let no_dir = fixture.service(ServiceRun {
        with_dir: false,
        ..ServiceRun::owned(thread, hour(0))
    });
    let locked = fixture.service(ServiceRun::owned(thread, hour(1)));
    let lock_path = fixture.service_dir(locked).join("runner.lock");
    write_dated(&lock_path, 0, hour(2));
    let lock = nix::fcntl::Flock::lock(
        File::open(&lock_path).unwrap(),
        nix::fcntl::FlockArg::LockExclusiveNonblock,
    )
    .unwrap();
    let aged = fixture.service(ServiceRun::owned(thread, hour(2)));
    let recent: Vec<Uuid> = (3..6)
        .map(|offset| fixture.service(ServiceRun::owned(thread, hour(offset))))
        .collect();

    // old runs something still needs, each on a thread of its own
    let live = fixture.service(ServiceRun {
        ended: None,
        ..ServiceRun::owned(Uuid::now_v7(), old)
    });
    let unsettled = fixture.service(ServiceRun {
        unsettled_event: true,
        ..ServiceRun::owned(Uuid::now_v7(), old)
    });
    let young = fixture.service(ServiceRun::owned(Uuid::now_v7(), days_ago(5)));

    // a crash-looping standing service: 40 old ended runs and a live newest
    // one, so its newest 32 are the live run and 31 ended ones
    let standing = |name, created, ended| ServiceRun {
        owner: None,
        standing: Some(name),
        created,
        ended,
        unsettled_event: false,
        with_dir: true,
    };
    let looping: Vec<Uuid> = (0..40)
        .map(|offset| {
            let created = hour(offset);
            fixture.service(standing(
                "web",
                created,
                Some(created + chrono::Duration::minutes(1)),
            ))
        })
        .collect();
    let looping_live = fixture.service(standing("web", hour(40), None));
    // a quiet standing service's two old runs stay in its history
    let quiet: Vec<Uuid> = (0..2)
        .map(|offset| fixture.service(standing("api", hour(offset), Some(hour(offset + 1)))))
        .collect();

    // a directory no row names, from a pass interrupted after its delete, and
    // one whose worker still holds its lock
    let orphan = fixture.service_dir(Uuid::now_v7());
    write_dated(&orphan.join("output.log"), 4096, old);
    let orphan_locked = fixture.service_dir(Uuid::now_v7());
    write_dated(&orphan_locked.join("runner.lock"), 0, old);
    let orphan_lock = nix::fcntl::Flock::lock(
        File::open(orphan_locked.join("runner.lock")).unwrap(),
        nix::fcntl::FlockArg::LockExclusiveNonblock,
    )
    .unwrap();

    let rows = service_rows;
    let dirs = |fixture: &Fixture| -> BTreeSet<PathBuf> {
        fs::read_dir(fixture.home.services_dir())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect()
    };
    let rows_before = rows(&fixture);
    let dirs_before = dirs(&fixture);

    let dry = fixture.pass(&config, PassMode::DryRun);
    let dry_kind = &dry.kinds[2];
    assert_eq!(dry_kind.kind, OutputKind::Service);
    assert_eq!(dry_kind.pruned, 2 + 9 + 1);
    assert_eq!(rows(&fixture), rows_before, "a dry run deletes no row");
    assert_eq!(
        dirs(&fixture),
        dirs_before,
        "a dry run removes no directory"
    );

    let report = fixture.pass(&config, PassMode::Apply);
    assert!(report.failures.is_empty(), "{:?}", report.failures);

    let mut kept_rows: BTreeSet<Uuid> = recent.iter().copied().collect();
    kept_rows.extend([locked, live, unsettled, young, looping_live]);
    kept_rows.extend(&looping[9..]);
    kept_rows.extend(&quiet);
    assert_eq!(rows(&fixture), kept_rows);
    assert_eq!(looping[9..].len() + 1, crate::service::standing::HISTORY);

    // every kept row keeps its directory, and only the locked orphan stays
    let mut kept_dirs: BTreeSet<PathBuf> = kept_rows
        .iter()
        .map(|id| fixture.service_dir(*id))
        .collect();
    kept_dirs.insert(orphan_locked.clone());
    assert_eq!(dirs(&fixture), kept_dirs);
    for gone in [no_dir, aged].iter().chain(&looping[..9]) {
        assert!(!fixture.service_dir(*gone).exists());
    }
    assert!(!orphan.exists());

    let kind = &report.kinds[2];
    assert_eq!(kind.kind, OutputKind::Service);
    assert_eq!(kind.pruned, 2 + 9 + 1, "{:?}", report.pruned);
    // the thread's newest three and the young run, its thread's only one
    assert_eq!(kind.kept_recent, 3 + 1);
    // the locked run and orphan, the live and unsettled runs, and the
    // standing history of 32 plus 2
    assert_eq!(kind.kept_live, 2 + 2 + 32 + 2);
    assert_eq!(kind.kept_young, 0);

    let again = fixture.pass(&config, PassMode::Apply);
    assert!(again.pruned.is_empty(), "{:?}", again.pruned);
    drop((lock, orphan_lock));
}

#[test]
fn keep_last_ranks_service_runs_by_their_end_not_a_late_event_settling() {
    let fixture = Fixture::new();
    let mut config = RetentionConfig::default();
    config.services.keep_last = 1;
    let thread = Uuid::now_v7();

    // run a ended before run b, but its event settled after b ended
    let a = fixture.service(ServiceRun {
        ended: Some(days_ago(32)),
        ..ServiceRun::owned(thread, days_ago(33))
    });
    fixture
        .conn
        .execute(
            "UPDATE services SET event_due = 1, event_settled_at = ?2, event_delivery = 'delivered'
             WHERE id = ?1",
            params![a.to_string(), stamp(days_ago(29))],
        )
        .unwrap();
    let b = fixture.service(ServiceRun {
        ended: Some(days_ago(30)),
        ..ServiceRun::owned(thread, days_ago(31))
    });

    let report = fixture.pass(&config, PassMode::Apply);

    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(service_rows(&fixture), BTreeSet::from([b]));
    assert!(!fixture.service_dir(a).exists());
    assert!(fixture.service_dir(b).exists());
}

#[test]
fn a_service_run_whose_directory_cannot_move_keeps_its_row_until_a_later_pass() {
    use std::os::unix::fs::PermissionsExt;

    // root ignores directory permissions, so nothing would fail to move
    if nix::unistd::geteuid().is_root() {
        return;
    }
    // with the trash already there the move fails; without it, making the
    // trash fails, which must not stop the pass removing the task it
    // tombstoned in the same batch
    for trash_exists in [true, false] {
        let fixture = Fixture::new();
        let mut config = RetentionConfig::default();
        config.services.keep_last = 0;
        config.tasks.keep_last = 0;
        let run = fixture.service(ServiceRun::owned(Uuid::now_v7(), days_ago(20)));
        let other = fixture.service(ServiceRun::owned(Uuid::now_v7(), days_ago(20)));
        let task = fixture.ended_task(Uuid::now_v7(), days_ago(20));

        // a read-only `services/` lets nothing move out of it
        let services = fixture.home.services_dir();
        let trash = fixture.home.retired_services_dir();
        if trash_exists {
            fs::create_dir_all(&trash).unwrap();
        }
        fs::set_permissions(&services, fs::Permissions::from_mode(0o555)).unwrap();
        let blocked = fixture.pass(&config, PassMode::Apply);
        fs::set_permissions(&services, fs::Permissions::from_mode(0o755)).unwrap();

        let failed: BTreeSet<PathBuf> = blocked
            .failures
            .iter()
            .map(|failure| failure.path.clone())
            .collect();
        assert!(failed.contains(&fixture.service_dir(run)), "{failed:?}");
        let pruned: Vec<&Path> = blocked.pruned.iter().map(|e| e.path.as_path()).collect();
        assert_eq!(pruned, [fixture.task_dir(task).as_path()]);
        assert!(!fixture.task_dir(task).exists());
        assert_eq!(service_rows(&fixture), BTreeSet::from([run, other]));
        assert!(fixture.service_dir(run).join("output.log").exists());

        let next = fixture.pass(&config, PassMode::Apply);
        assert!(next.failures.is_empty(), "{:?}", next.failures);
        assert_eq!(next.pruned.len(), 2);
        assert!(service_rows(&fixture).is_empty());
        assert!(!fixture.service_dir(run).exists());
        assert!(!trash.exists());
    }
}

#[test]
fn a_pass_returns_a_retired_directory_whose_row_survived_and_empties_the_rest() {
    let fixture = Fixture::new();
    let config = RetentionConfig::default();
    // a rollback after the move left this young run's row and its
    // directory in the trash
    let kept = fixture.service(ServiceRun::owned(Uuid::now_v7(), days_ago(5)));
    let trash = fixture.home.retired_services_dir();
    fs::create_dir_all(&trash).unwrap();
    fs::rename(fixture.service_dir(kept), trash.join(kept.to_string())).unwrap();
    // and a directory whose row did go
    let gone = trash.join(Uuid::now_v7().to_string());
    write_dated(&gone.join("output.log"), 4096, days_ago(20));

    let paths = fixture
        .home
        .service_paths(crate::service::ServiceId::from_uuid(kept));
    let read = paths.read_output(None).unwrap().unwrap();
    assert_eq!(
        read.text.len(),
        4096,
        "the log reads from the trash meanwhile"
    );

    let report = fixture.pass(&config, PassMode::Apply);

    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(service_rows(&fixture), BTreeSet::from([kept]));
    assert!(fixture.service_dir(kept).join("output.log").exists());
    assert!(!trash.exists());
}

fn service_rows(fixture: &Fixture) -> BTreeSet<Uuid> {
    let mut statement = fixture.conn.prepare("SELECT id FROM services").unwrap();
    statement
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|id| Uuid::parse_str(&id.unwrap()).unwrap())
        .collect()
}

#[test]
fn a_rolled_back_run_whose_directory_cannot_return_keeps_its_row() {
    use std::os::unix::fs::PermissionsExt;

    if nix::unistd::geteuid().is_root() {
        return;
    }
    let fixture = Fixture::new();
    let mut config = RetentionConfig::default();
    config.services.keep_last = 0;
    // an old run that a rollback left with its directory in the trash
    let run = fixture.service(ServiceRun::owned(Uuid::now_v7(), days_ago(20)));
    let trash = fixture.home.retired_services_dir();
    fs::create_dir_all(&trash).unwrap();
    fs::rename(fixture.service_dir(run), trash.join(run.to_string())).unwrap();

    // a read-only `services/` keeps the restore from putting it back
    let services = fixture.home.services_dir();
    fs::set_permissions(&services, fs::Permissions::from_mode(0o555)).unwrap();
    let blocked = fixture.pass(&config, PassMode::Apply);
    fs::set_permissions(&services, fs::Permissions::from_mode(0o755)).unwrap();

    assert!(blocked.pruned.is_empty(), "{:?}", blocked.pruned);
    assert_eq!(service_rows(&fixture), BTreeSet::from([run]));
    assert!(trash.join(run.to_string()).join("output.log").exists());

    // once it can go back, the next pass restores it and prunes it whole
    let next = fixture.pass(&config, PassMode::Apply);
    assert!(next.failures.is_empty(), "{:?}", next.failures);
    assert_eq!(next.pruned.len(), 1);
    assert!(service_rows(&fixture).is_empty());
    assert!(!trash.exists());
}

#[test]
fn an_unreadable_service_trash_stops_only_service_runs() {
    use std::os::unix::fs::PermissionsExt;

    if nix::unistd::geteuid().is_root() {
        return;
    }
    let fixture = Fixture::new();
    let mut config = RetentionConfig::default();
    config.tasks.keep_last = 0;
    config.services.keep_last = 0;
    let task = fixture.ended_task(Uuid::now_v7(), days_ago(20));
    let run = fixture.service(ServiceRun::owned(Uuid::now_v7(), days_ago(20)));
    // a trash holding a directory it cannot sort out, so it stays in place
    let trash = fixture.home.retired_services_dir();
    write_dated(
        &trash.join(Uuid::now_v7().to_string()).join("output.log"),
        16,
        days_ago(20),
    );
    fs::set_permissions(&trash, fs::Permissions::from_mode(0o000)).unwrap();
    let report = fixture.pass(&config, PassMode::Apply);
    fs::set_permissions(&trash, fs::Permissions::from_mode(0o755)).unwrap();

    let pruned: Vec<&Path> = report.pruned.iter().map(|e| e.path.as_path()).collect();
    assert_eq!(pruned, [fixture.task_dir(task).as_path()]);
    assert!(!fixture.task_dir(task).exists());
    assert_eq!(service_rows(&fixture), BTreeSet::from([run]));
    assert!(fixture.service_dir(run).join("output.log").exists());
    assert!(!report.failures.is_empty());
}
