//! Standing services: programs config.toml declares, which the daemon keeps
//! running on this machine with no thread owning them
//!
//! Each `[services.<name>]` table names one. The daemon runs it through the
//! same store row and `service-run` worker as any service, so it outlives a
//! daemon restart and shows in `service list` and `service log`. Unlike a
//! thread's service it has no owner, no lifetime limit, and no
//! `SERVICE_EXITED` event: when it ends on its own the daemon starts it again
//! after a backoff, and when its declaration or program file changes the
//! daemon replaces it

use std::collections::BTreeMap;
use std::fmt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{ServiceEnd, ServiceId, ServiceRecord, ServiceState};

/// Longest standing service name
const NAME_MAX_CHARS: usize = 64;

/// Name of a standing service: its `[services.<name>]` key in config.toml,
/// made of lowercase ASCII letters, digits, and dashes
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct StandingName(String);

impl StandingName {
    /// Validate a name of 1 to 64 lowercase letters, digits, or dashes that
    /// does not start with a dash, so it never reads as a flag
    pub fn parse(raw: &str) -> Result<Self, String> {
        if raw.is_empty() || raw.chars().count() > NAME_MAX_CHARS {
            return Err(format!(
                "service name {raw:?} must have 1 to {NAME_MAX_CHARS} characters"
            ));
        }
        if raw.starts_with('-')
            || !raw
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        {
            return Err(format!(
                "service name {raw:?} may contain only lowercase letters, digits, and dashes, and must not start with a dash"
            ));
        }
        Ok(Self(raw.to_owned()))
    }

    /// Borrow the name
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StandingName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for StandingName {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

/// A standing service as config.toml declares it
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StandingSpec {
    /// Program and arguments; never empty. An argument that starts with `~/`
    /// is under the home directory, and a bare program name is found on `PATH`
    pub command: Vec<String>,
    /// Working directory; the home directory when unset
    pub cwd: Option<PathBuf>,
    /// Variables set over the daemon's own environment; serialized as their
    /// names only, since a value can be a credential
    #[serde(serialize_with = "variable_names")]
    pub env: BTreeMap<String, String>,
}

fn variable_names<S: serde::Serializer>(
    env: &BTreeMap<String, String>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(env.keys())
}

impl StandingSpec {
    /// The spec as the daemon runs it, with `~` expanded under `home` and
    /// `env` set over `base`, the daemon's own environment
    #[must_use]
    pub fn resolve(
        &self,
        name: &StandingName,
        home: &Path,
        base: &BTreeMap<String, String>,
    ) -> Declared {
        let command: Vec<String> = self
            .command
            .iter()
            .map(|arg| expand_home(arg, home))
            .collect();
        let cwd = self.cwd.as_ref().map_or_else(
            || home.to_path_buf(),
            |cwd| PathBuf::from(expand_home(&cwd.to_string_lossy(), home)),
        );
        // the declared variables, not the whole environment, decide a change:
        // a daemon started from another shell must not restart everything
        let digest = digest(&command, &cwd, &self.env);
        let mut env = base.clone();
        env.extend(self.env.clone());
        Declared {
            name: name.clone(),
            command,
            cwd,
            env,
            digest,
        }
    }
}

fn expand_home(arg: &str, home: &Path) -> String {
    match arg.strip_prefix("~/") {
        Some(rest) => home.join(rest).to_string_lossy().into_owned(),
        None if arg == "~" => home.to_string_lossy().into_owned(),
        None => arg.to_owned(),
    }
}

fn digest(command: &[String], cwd: &Path, env: &BTreeMap<String, String>) -> String {
    let canonical = serde_json::json!({ "command": command, "cwd": cwd, "env": env });
    let hash = Sha256::digest(canonical.to_string().as_bytes());
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A standing service as this daemon runs it, fixed when the daemon starts
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Declared {
    /// Its config.toml key
    pub name: StandingName,
    /// Program and arguments with `~` expanded
    pub command: Vec<String>,
    /// Working directory
    pub cwd: PathBuf,
    /// The whole environment it runs with
    pub env: BTreeMap<String, String>,
    /// Digest of the command, directory, and declared variables, which a run
    /// records so a later daemon can tell that the declaration changed
    pub digest: String,
}

impl Declared {
    /// The program file the command runs now
    pub fn program(&self) -> Result<ProgramFile, String> {
        ProgramFile::locate(
            &self.command[0],
            self.env.get("PATH").map(String::as_str),
            &self.cwd,
        )
    }

    /// Whether `run` still runs what this declares: the same declaration and
    /// the same program file. A program that cannot be found now, such as
    /// one an update is replacing, leaves the run alone
    #[must_use]
    pub fn matches(&self, run: &Standing, program: Option<&ProgramFile>) -> bool {
        if run.digest != self.digest {
            return false;
        }
        match (program, &run.program) {
            (Some(now), Some(then)) => now == then,
            (None, _) => true,
            (Some(_), None) => false,
        }
    }
}

/// Identity of an executable file, so a binary an update replaced or
/// rewrote restarts the service that runs it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProgramFile {
    /// Absolute path the command runs
    pub path: PathBuf,
    /// Device of the file the path leads to
    pub dev: u64,
    /// Inode of that file
    pub ino: u64,
    /// Size in bytes
    pub size: u64,
    /// Modification time, whole seconds since the epoch
    pub mtime: i64,
    /// Nanoseconds past `mtime`
    pub mtime_nsec: i64,
}

impl ProgramFile {
    /// Find `program` as `execvp` would: a name with a slash is a path,
    /// relative to `cwd`, and a bare name is looked up on `path_var`
    pub fn locate(program: &str, path_var: Option<&str>, cwd: &Path) -> Result<Self, String> {
        if program.contains('/') {
            return Self::read(&cwd.join(program));
        }
        path_var
            .unwrap_or_default()
            .split(':')
            .filter(|dir| !dir.is_empty())
            .map(|dir| cwd.join(dir).join(program))
            .find_map(|candidate| Self::read(&candidate).ok())
            .ok_or_else(|| format!("{program} is not an executable file on PATH"))
    }

    fn read(path: &Path) -> Result<Self, String> {
        // metadata follows a symlink, so retargeting a link counts as a change
        let metadata = std::fs::metadata(path)
            .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
        if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
            return Err(format!("{} is not an executable file", path.display()));
        }
        Ok(Self {
            path: path.to_path_buf(),
            dev: metadata.dev(),
            ino: metadata.ino(),
            size: metadata.size(),
            mtime: metadata.mtime(),
            mtime_nsec: metadata.mtime_nsec(),
        })
    }
}

/// What a standing service's stored run records: which declaration and
/// program file it started from
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Standing {
    /// Its config.toml key
    pub name: StandingName,
    /// [`Declared::digest`] when the run started
    pub digest: String,
    /// The program file when the run started; `None` when it could not be
    /// found, in which case the run ended at once
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<ProgramFile>,
}

/// How long standing services wait, fixed for the daemon's life
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timing {
    /// Time between reconcile passes
    pub tick: Duration,
    /// Wait before the first restart after a run ends on its own
    pub first_backoff: Duration,
    /// Longest wait between restarts
    pub max_backoff: Duration,
    /// How long a run must stay up to reset the backoff
    pub healthy_after: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            tick: Duration::from_secs(10),
            first_backoff: Duration::from_secs(30),
            max_backoff: Duration::from_secs(10 * 60),
            healthy_after: Duration::from_secs(10 * 60),
        }
    }
}

impl Timing {
    /// The default timing scaled so one tick lasts `tick`, keeping the
    /// ratios of 10 seconds, 30 seconds, and 10 minutes
    #[must_use]
    pub fn scaled(tick: Duration) -> Self {
        Self {
            tick,
            first_backoff: tick * 3,
            max_backoff: tick * 60,
            healthy_after: tick * 60,
        }
    }

    /// Wait before the next start after `ends` runs in a row ended on their
    /// own: none after none, then the first backoff, doubling to the cap
    #[must_use]
    pub fn backoff(&self, ends: u32) -> Duration {
        let Some(doublings) = ends.checked_sub(1) else {
            return Duration::ZERO;
        };
        let factor = 1u32 << doublings.min(16);
        self.first_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }
}

/// Runs in a row before an alert that a standing service keeps failing
pub const FAILING_RUNS: u32 = 3;

/// Runs of one standing service the reconciler reads per pass; enough for
/// the longest backoff and the failure count, so retention keeps at least
/// these
pub const HISTORY: usize = 32;

/// What a standing service's ended runs say about its next start
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Streak {
    /// Runs in a row that ended on their own, newest first, up to and
    /// including one that stayed up long enough to reset the backoff
    pub ends: u32,
    /// Of those, the newest in a row that did not stay up that long
    pub short: u32,
    /// When the newest run ended
    pub last_end: Option<DateTime<Utc>>,
}

impl Streak {
    /// Read `runs` of one standing service, newest first; live runs are
    /// skipped. A stop the daemon asked for ends the streak, so a replaced
    /// service starts again at once, and so does a run that `current` says
    /// started from another declaration or program file, so a fix is tried
    /// without waiting out the backoff of what it fixed
    #[must_use]
    pub fn of(
        runs: &[ServiceRecord],
        timing: &Timing,
        current: impl Fn(&Standing) -> bool,
    ) -> Self {
        let mut streak = Self::default();
        for run in runs {
            let Some(ending) = &run.ending else {
                continue;
            };
            streak.last_end.get_or_insert(ending.at);
            if ending.end.requested() || run.service.standing().is_some_and(|then| !current(then)) {
                break;
            }
            streak.ends += 1;
            if run.lasted(ending.at) >= timing.healthy_after {
                break;
            }
            streak.short += 1;
        }
        streak
    }

    /// When the next start is due
    #[must_use]
    pub fn next_start(&self, timing: &Timing) -> Option<DateTime<Utc>> {
        let last_end = self.last_end?;
        let wait = chrono::Duration::from_std(timing.backoff(self.ends)).ok()?;
        Some(last_end + wait)
    }

    /// Whether the newest runs ended too soon, [`FAILING_RUNS`] in a row
    #[must_use]
    pub fn failing(&self) -> bool {
        self.short >= FAILING_RUNS
    }
}

impl ServiceRecord {
    /// How long the run was up by `at`, counted from its spawn
    #[must_use]
    pub fn lasted(&self, at: DateTime<Utc>) -> Duration {
        let since = self.started_at.unwrap_or(self.service.created_at);
        (at - since).to_std().unwrap_or_default()
    }
}

/// Where a standing service stands
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandingState {
    /// Spawned or spawning, and not up a second yet
    Starting,
    /// Running
    Running,
    /// Being stopped, to be replaced or because it is no longer declared
    Stopping,
    /// Ended on its own; it starts again at `next_restart_at`
    BackingOff,
    /// No run yet; the next reconcile pass starts it
    Pending,
}

impl StandingState {
    /// Lowercase name, as on the wire
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::BackingOff => "backing_off",
            Self::Pending => "pending",
        }
    }
}

/// A standing service as `status` and `ls` show it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingView {
    /// Its config.toml key
    pub name: StandingName,
    /// Where it stands
    pub state: StandingState,
    /// Its live run, or the run that ended last
    pub service: Option<ServiceId>,
    /// Process id of the live run
    pub pid: Option<i32>,
    /// Runs in a row that ended on their own without a reset
    pub restarts: u32,
    /// When it starts again, while it backs off
    pub next_restart_at: Option<DateTime<Utc>>,
    /// Program and arguments, as declared with `~` expanded
    pub command: Vec<String>,
    /// Why the last run ended, while it backs off
    pub detail: Option<String>,
}

impl StandingView {
    /// The view of `declared` from its runs, newest first
    #[must_use]
    pub fn of(
        declared: &Declared,
        runs: &[ServiceRecord],
        timing: &Timing,
        now: DateTime<Utc>,
    ) -> Self {
        let program = declared.program().ok();
        let streak = Streak::of(runs, timing, |run| declared.matches(run, program.as_ref()));
        let live = runs.iter().find(|run| run.is_live());
        let mut view = Self {
            name: declared.name.clone(),
            state: StandingState::Pending,
            service: runs.first().map(|run| run.service.id),
            pid: None,
            restarts: streak.ends,
            next_restart_at: None,
            command: declared.command.clone(),
            detail: None,
        };
        match live {
            Some(run) => {
                view.service = Some(run.service.id);
                view.pid = run.child.map(|child| child.pid.as_raw());
                view.state = match run.state() {
                    ServiceState::Starting => StandingState::Starting,
                    ServiceState::Stopping => StandingState::Stopping,
                    ServiceState::Ready | ServiceState::Ended => StandingState::Running,
                };
                if run.lasted(now) >= timing.healthy_after {
                    view.restarts = 0;
                }
            }
            None => {
                let next = streak.next_start(timing).filter(|next| *next > now);
                if next.is_some() {
                    view.state = StandingState::BackingOff;
                    view.next_restart_at = next;
                    view.detail = runs
                        .first()
                        .and_then(|run| run.ending.as_ref())
                        .map(describe_end);
                }
            }
        }
        view
    }
}

fn describe_end(ending: &super::Ending) -> String {
    let exit = match &ending.exit {
        Some(crate::domain::ExitReason::Exit { code }) => format!(" with exit {code}"),
        Some(crate::domain::ExitReason::Signal { signal }) => format!(" by signal {signal}"),
        Some(crate::domain::ExitReason::SpawnFailed { message }) => {
            format!(": spawn failed: {message}")
        }
        Some(crate::domain::ExitReason::Cancelled) | None => String::new(),
    };
    match (&ending.detail, ending.end) {
        (Some(detail), _) => format!("{}{exit}: {detail}", ending.end.as_str()),
        (None, ServiceEnd::Exited) => format!("exited{exit}"),
        (None, end) => format!("{}{exit}", end.as_str()),
    }
}

/// A push notification a standing service's runs call for
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Alert {
    /// It ended [`FAILING_RUNS`] times in a row without staying up
    Failing,
    /// After that, a run stayed up long enough to reset the backoff
    Recovered,
}

/// Which standing services were last reported failing, so each failure and
/// each recovery is announced once
///
/// It lives in memory: a daemon that starts announces a service it first
/// sees failing, since the failure may have come while no daemon ran, so a
/// restart during a crash loop repeats that alert
#[derive(Debug, Default)]
pub struct AlertMemory {
    failing: std::collections::HashMap<StandingName, bool>,
}

impl AlertMemory {
    /// Note one pass's view of `name`, and return the alert it calls for:
    /// `failing` when its newest runs ended too soon, `healthy` when its live
    /// run has stayed up long enough
    pub fn observe(&mut self, name: &StandingName, failing: bool, healthy: bool) -> Option<Alert> {
        let now_failing = failing && !healthy;
        let Some(was_failing) = self.failing.insert(name.clone(), now_failing) else {
            return now_failing.then_some(Alert::Failing);
        };
        match (was_failing, now_failing, healthy) {
            (false, true, _) => Some(Alert::Failing),
            (true, false, true) => Some(Alert::Recovered),
            // still failing, or between a failure and a run that has not
            // stayed up yet, which stays reported as failing
            (true, false, false) => {
                self.failing.insert(name.clone(), true);
                None
            }
            _ => None,
        }
    }

    /// Forget services config.toml no longer declares
    pub fn retain(&mut self, declared: &[Declared]) {
        self.failing
            .retain(|name, _| declared.iter().any(|service| &service.name == name));
    }
}

/// `GET /v1/services/standing` answer
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StandingResponse {
    /// Public API version
    pub api_version: u32,
    /// Declared standing services, by name
    pub services: Vec<StandingView>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::tests::standing_run;

    #[test]
    fn a_healthy_service_first_seen_is_not_announced() {
        let name = StandingName::parse("watcher").unwrap();
        let mut memory = AlertMemory::default();
        assert_eq!(memory.observe(&name, false, true), None);
        assert_eq!(memory.observe(&name, true, true), None);
    }

    #[test]
    fn names_are_lowercase_letters_digits_and_dashes() {
        for good in ["agy-watch", "a", "x86-64", &"a".repeat(64)] {
            assert_eq!(StandingName::parse(good).unwrap().as_str(), good);
        }
        for bad in [
            "",
            "Agy",
            "agy_watch",
            "agy watch",
            "-agy",
            "agy.watch",
            &"a".repeat(65),
        ] {
            assert!(StandingName::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn backoff_doubles_from_thirty_seconds_to_ten_minutes() {
        let timing = Timing::default();
        let waits: Vec<u64> = (0..8).map(|ends| timing.backoff(ends).as_secs()).collect();
        assert_eq!(waits, vec![0, 30, 60, 120, 240, 480, 600, 600]);
        assert_eq!(timing.backoff(u32::MAX), Duration::from_secs(600));
    }

    #[test]
    fn a_streak_counts_ends_on_their_own_until_a_requested_stop_or_a_long_run() {
        let timing = Timing::default();
        let now = Utc::now();
        // newest first: two crashes after seconds, a run of an hour, then older crashes
        let runs = vec![
            standing_run(now, 5, Some(ServiceEnd::Exited)),
            standing_run(
                now - chrono::Duration::minutes(1),
                5,
                Some(ServiceEnd::Lost),
            ),
            standing_run(
                now - chrono::Duration::minutes(2),
                3600,
                Some(ServiceEnd::Exited),
            ),
            standing_run(
                now - chrono::Duration::hours(2),
                5,
                Some(ServiceEnd::Exited),
            ),
        ];
        let streak = Streak::of(&runs, &timing, |_| true);
        assert_eq!((streak.ends, streak.short), (3, 2));
        assert!(!streak.failing());
        assert_eq!(
            streak.next_start(&timing),
            Some(now + chrono::Duration::seconds(120))
        );

        // a replacement the daemon asked for starts again at once
        let replaced = vec![
            standing_run(now, 5, Some(ServiceEnd::Reconciled)),
            standing_run(
                now - chrono::Duration::minutes(1),
                5,
                Some(ServiceEnd::Exited),
            ),
        ];
        let streak = Streak::of(&replaced, &timing, |_| true);
        assert_eq!(streak.ends, 0);
        assert_eq!(streak.next_start(&timing), Some(now));

        // three quick ends in a row are failing; a live run on top is skipped
        let failing = vec![
            standing_run(now, 1, None),
            standing_run(now, 5, Some(ServiceEnd::NotReady)),
            standing_run(
                now - chrono::Duration::minutes(1),
                5,
                Some(ServiceEnd::Exited),
            ),
            standing_run(
                now - chrono::Duration::minutes(2),
                5,
                Some(ServiceEnd::Exited),
            ),
        ];
        let streak = Streak::of(&failing, &timing, |_| true);
        assert_eq!((streak.ends, streak.short), (3, 3));
        assert!(streak.failing());

        // a fixed declaration or program is tried at once
        let fixed = Streak::of(&failing, &timing, |run| run.digest != "d");
        assert_eq!((fixed.ends, fixed.short), (0, 0));
        assert_eq!(fixed.next_start(&timing), Some(now));
    }

    #[test]
    fn a_failure_and_its_recovery_are_announced_once_each() {
        let name = StandingName::parse("watcher").unwrap();
        let mut memory = AlertMemory::default();
        // a starting daemon announces a failure it first sees, once
        assert_eq!(memory.observe(&name, true, false), Some(Alert::Failing));
        assert_eq!(memory.observe(&name, true, false), None);
        assert_eq!(memory.observe(&name, false, true), Some(Alert::Recovered));
        assert_eq!(
            memory.observe(&name, true, true),
            None,
            "an old streak under a healthy run"
        );
        assert_eq!(memory.observe(&name, false, false), None);
        assert_eq!(memory.observe(&name, true, false), Some(Alert::Failing));
        assert_eq!(memory.observe(&name, true, false), None);
        // a run that has not stayed up yet keeps it reported as failing
        assert_eq!(memory.observe(&name, false, false), None);
        assert_eq!(memory.observe(&name, false, true), Some(Alert::Recovered));
    }

    #[test]
    fn a_change_of_declaration_or_program_file_no_longer_matches() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        let program = bin.join("watcher");
        std::fs::write(&program, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let base = BTreeMap::from([("PATH".to_owned(), bin.display().to_string())]);
        let name = StandingName::parse("watcher").unwrap();
        let spec = StandingSpec {
            command: vec!["watcher".into(), "~/state".into()],
            cwd: None,
            env: BTreeMap::from([("RUST_LOG".to_owned(), "info".to_owned())]),
        };
        let declared = spec.resolve(&name, dir.path(), &base);
        assert_eq!(declared.cwd, dir.path());
        assert_eq!(
            declared.command[1],
            dir.path().join("state").display().to_string()
        );
        assert_eq!(declared.env["RUST_LOG"], "info");
        let found = declared.program().unwrap();
        assert_eq!(found.path, program);
        let run = Standing {
            name: name.clone(),
            digest: declared.digest.clone(),
            program: Some(found.clone()),
        };
        assert!(declared.matches(&run, Some(&found)));
        assert!(declared.matches(&run, None), "a missing program waits");

        let louder = StandingSpec {
            env: BTreeMap::from([("RUST_LOG".to_owned(), "debug".to_owned())]),
            ..spec.clone()
        }
        .resolve(&name, dir.path(), &base);
        assert!(!louder.matches(&run, Some(&found)));
        // the daemon's own environment is not part of the declaration
        let other_base =
            BTreeMap::from([("PATH".to_owned(), format!("{}:/usr/bin", bin.display()))]);
        assert_eq!(
            spec.resolve(&name, dir.path(), &other_base).digest,
            declared.digest
        );

        // an update writes a new file over the old one
        std::fs::remove_file(&program).unwrap();
        std::fs::write(&program, "#!/bin/sh\necho new\n").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let replaced = declared.program().unwrap();
        assert_ne!(replaced, found);
        assert!(!declared.matches(&run, Some(&replaced)));
    }
}
