//! Where Claude Code transcripts and Codex rollouts live, and what their
//! tails say, remembered across reads
//!
//! The daemon looks up the same sessions every scan. Finding a Claude
//! transcript means probing every project directory, a Codex rollout means
//! walking every day directory, and reading a session's context means reading
//! its tail. Each answer here is kept until the file system shows it changed:
//! a transcript path while the file is there, a rollout index while no
//! directory's modification time moved, and a context while the file keeps
//! its inode, size, and modification time

use std::collections::{HashMap, HashSet};
use std::fs;
use std::hash::Hash;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use crate::domain::ThreadId;

/// How long a Claude session with no transcript is taken to have none
/// without probing the project directories again
const MISSING_TRANSCRIPT_TTL: Duration = Duration::from_secs(30);

/// Entries a cache keeps before it starts over, far above the sessions one
/// machine runs
const CACHE_LIMIT: usize = 8192;

/// How recent a directory's modification time must be before its listing
/// cannot be trusted to hold every entry with that time
const RACY_MTIME: Duration = Duration::from_secs(2);

fn lock<T>(mutex: &'static OnceLock<Mutex<T>>) -> MutexGuard<'static, T>
where
    T: Default,
{
    mutex
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Insert into a process-wide cache, starting it over at [`CACHE_LIMIT`]
fn remember<K: Eq + Hash, V>(cache: &mut HashMap<K, V>, key: K, value: V) {
    if cache.len() >= CACHE_LIMIT {
        cache.clear();
    }
    cache.insert(key, value);
}

/// How sure a Claude transcript lookup must be that none exists
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Missing {
    /// A recent probe that found none will do, as for a periodic scan
    Recent,
    /// Probe again, as before delivering to a session that may have just
    /// started
    Probe,
}

/// What a Claude transcript lookup found
#[derive(Debug, Clone)]
enum Transcript {
    Found(PathBuf),
    Missing(Instant),
}

/// `<projects>/<project>/<session>.jsonl`, the transcript Claude Code keeps
/// for `session`
pub(crate) fn claude_transcript(
    projects: &Path,
    session: ThreadId,
    missing: Missing,
) -> Option<PathBuf> {
    static CACHE: OnceLock<Mutex<HashMap<(PathBuf, ThreadId), Transcript>>> = OnceLock::new();
    let key = (projects.to_path_buf(), session);
    let known = lock(&CACHE).get(&key).cloned();
    match known {
        Some(Transcript::Found(path)) if path.is_file() => return Some(path),
        Some(Transcript::Missing(at))
            if missing == Missing::Recent && at.elapsed() < MISSING_TRANSCRIPT_TTL =>
        {
            return None;
        }
        _ => {}
    }
    let found = probe_transcript(projects, session);
    let entry = found
        .clone()
        .map_or_else(|| Transcript::Missing(Instant::now()), Transcript::Found);
    remember(&mut lock(&CACHE), key, entry);
    found
}

fn probe_transcript(projects: &Path, session: ThreadId) -> Option<PathBuf> {
    let file = format!("{session}.jsonl");
    fs::read_dir(projects)
        .ok()?
        .filter_map(Result::ok)
        .map(|entry| entry.path().join(&file))
        .find(|path| path.is_file())
}

/// One directory of a Codex sessions tree as last listed
#[derive(Debug, Clone)]
struct Listing {
    modified: SystemTime,
    /// Whether `modified` was too recent to rule out an entry added in the
    /// same tick after the listing
    racy: bool,
    directories: Vec<PathBuf>,
    rollouts: Vec<(ThreadId, PathBuf)>,
    /// `rollout-*.jsonl` files whose filenames carry no thread UUID
    unindexed_rollouts: Vec<PathBuf>,
}

static CODEX_TREES: OnceLock<Mutex<HashMap<PathBuf, Tree>>> = OnceLock::new();

/// Every rollout under the Codex `sessions` directory, by thread id
///
/// A directory whose modification time has not moved since it was last
/// listed keeps that listing, so a walk of an unchanged tree costs one stat
/// per directory
pub(crate) fn codex_rollouts(sessions: &Path) -> Arc<HashMap<ThreadId, PathBuf>> {
    let mut trees = lock(&CODEX_TREES);
    let tree = trees.entry(sessions.to_path_buf()).or_default();
    tree.refresh(sessions);
    Arc::clone(&tree.rollouts)
}

/// Candidate rollout files under the Codex `sessions` directory for `thread`
///
/// Returns every rollout whose filename names `thread`, plus any unindexed
/// `rollout-*.jsonl` files without a thread UUID in their filename, so callers
/// avoid opening unrelated rollouts while keeping newest-match semantics when
/// one thread spans multiple files
///
/// # Errors
///
/// Returns the first non-`NotFound` directory metadata or read error seen
/// during the refresh so callers treat transient filesystem failures as
/// retryable instead of reporting the thread missing
pub(crate) fn codex_thread_rollouts(
    sessions: &Path,
    thread: ThreadId,
) -> Result<Vec<PathBuf>, io::Error> {
    let mut trees = lock(&CODEX_TREES);
    let tree = trees.entry(sessions.to_path_buf()).or_default();
    if let Some(error) = tree.refresh_checked(sessions) {
        return Err(error);
    }
    let mut candidates = tree.by_thread.get(&thread).cloned().unwrap_or_default();
    candidates.extend(tree.unindexed.iter().cloned());
    Ok(candidates)
}

/// The listings of one sessions tree and the index they make
#[derive(Debug, Default)]
struct Tree {
    listings: HashMap<PathBuf, Listing>,
    rollouts: Arc<HashMap<ThreadId, PathBuf>>,
    by_thread: HashMap<ThreadId, Vec<PathBuf>>,
    unindexed: Vec<PathBuf>,
}

impl Tree {
    fn refresh(&mut self, sessions: &Path) {
        let _ = self.refresh_checked(sessions);
    }

    fn refresh_checked(&mut self, sessions: &Path) -> Option<io::Error> {
        let mut listings = HashMap::with_capacity(self.listings.len());
        let mut visited: HashSet<(u64, u64)> = HashSet::new();
        let mut changed = false;
        let mut first_error: Option<io::Error> = None;
        let mut pending = vec![sessions.to_path_buf()];
        while let Some(directory) = pending.pop() {
            let listing = match self.listing(&directory, &mut visited, &mut changed) {
                Ok(Some(listing)) => listing,
                Ok(None) => continue,
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    continue;
                }
            };
            pending.extend(listing.directories.iter().cloned());
            listings.insert(directory, listing);
        }
        // a directory that went away takes its rollouts with it
        changed |= listings.len() != self.listings.len();
        self.listings = listings;
        if changed {
            let mut by_thread: HashMap<ThreadId, Vec<PathBuf>> = HashMap::new();
            let mut unindexed = Vec::new();
            for listing in self.listings.values() {
                for (id, path) in &listing.rollouts {
                    by_thread.entry(*id).or_default().push(path.clone());
                }
                unindexed.extend(listing.unindexed_rollouts.iter().cloned());
            }
            let mut rollouts = HashMap::with_capacity(by_thread.len());
            for (&id, paths) in &mut by_thread {
                paths.sort();
                if let Some(latest) = paths.last() {
                    rollouts.insert(id, latest.clone());
                }
            }
            self.by_thread = by_thread;
            self.unindexed = unindexed;
            self.rollouts = Arc::new(rollouts);
        }
        first_error
    }

    /// `directory` as it is now, from the last listing when its modification
    /// time has not moved
    fn listing(
        &self,
        directory: &Path,
        visited: &mut HashSet<(u64, u64)>,
        changed: &mut bool,
    ) -> Result<Option<Listing>, io::Error> {
        let metadata = match fs::metadata(directory) {
            Ok(metadata) => metadata,
            Err(error) => {
                *changed |= self.listings.contains_key(directory);
                // a missing Codex home has no rollouts, which is not worth a line
                if error.kind() == io::ErrorKind::NotFound {
                    return Ok(None);
                }
                tracing::debug!("stat {}: {error}", directory.display());
                return Err(error);
            }
        };
        // deduplicate by (device, inode) so cyclic directory symlinks never loop
        if !visited.insert((metadata.dev(), metadata.ino())) {
            return Ok(None);
        }
        let modified = match metadata.modified() {
            Ok(modified) => modified,
            Err(error) => {
                *changed |= self.listings.contains_key(directory);
                tracing::debug!("mtime {}: {error}", directory.display());
                return Err(error);
            }
        };
        if let Some(listing) = self.listings.get(directory)
            && listing.modified == modified
            && !listing.racy
        {
            return Ok(Some(listing.clone()));
        }
        *changed = true;
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) => {
                tracing::debug!("read {}: {error}", directory.display());
                return Err(error);
            }
        };
        let racy = SystemTime::now()
            .duration_since(modified)
            .is_ok_and(|age| age < RACY_MTIME)
            || modified > SystemTime::now();
        let mut listing = Listing {
            modified,
            racy,
            directories: Vec::new(),
            rollouts: Vec::new(),
            unindexed_rollouts: Vec::new(),
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    tracing::debug!("read entry in {}: {error}", directory.display());
                    return Err(error);
                }
            };
            let path = entry.path();
            let file_type = match entry.file_type() {
                Ok(file_type) => file_type,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    tracing::debug!("file_type {}: {error}", path.display());
                    return Err(error);
                }
            };
            if file_type.is_dir() {
                listing.directories.push(path);
            } else if file_type.is_symlink() {
                // follow symlinked day directories and rollout files while
                // skipping broken/cyclic links and propagating access errors
                match fs::metadata(&path) {
                    Ok(target) if target.is_dir() => listing.directories.push(path),
                    Ok(target) if target.is_file() && has_rollout_name(&path) => {
                        if let Some(id) = rollout_id(&path) {
                            listing.rollouts.push((ThreadId(id), path));
                        } else {
                            listing.unindexed_rollouts.push(path);
                        }
                    }
                    Ok(_) => {}
                    Err(error)
                        if error.kind() == io::ErrorKind::NotFound
                            || error.raw_os_error() == Some(nix::libc::ELOOP) => {}
                    Err(error) => {
                        tracing::debug!("stat symlink {}: {error}", path.display());
                        return Err(error);
                    }
                }
            } else if file_type.is_file() && has_rollout_name(&path) {
                if let Some(id) = rollout_id(&path) {
                    listing.rollouts.push((ThreadId(id), path));
                } else {
                    listing.unindexed_rollouts.push(path);
                }
            }
        }
        Ok(Some(listing))
    }
}

fn has_rollout_name(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("rollout-") && name.ends_with(".jsonl"))
}

/// Thread id in a `rollout-<timestamp>-<thread id>.jsonl` file name
fn rollout_id(path: &Path) -> Option<uuid::Uuid> {
    let name = path.file_name()?.to_str()?;
    let stem = name.strip_prefix("rollout-")?.strip_suffix(".jsonl")?;
    let start = stem.len().checked_sub(36)?;
    uuid::Uuid::parse_str(stem.get(start..)?).ok()
}

/// Which file a read saw, so a later read can tell the file did not change
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileVersion {
    device: u64,
    inode: u64,
    len: u64,
    modified: Option<SystemTime>,
}

impl FileVersion {
    /// The version of the file at `path` now, `None` when it cannot be read
    pub(crate) fn of(path: &Path) -> Option<Self> {
        let metadata = fs::metadata(path).ok()?;
        Some(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            len: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }
}

/// What one read of a file made of it
#[derive(Debug)]
pub(crate) enum Reading<T> {
    /// All the file says, worth keeping until the file changes
    Whole(Option<T>),
    /// What a read an I/O error cut short still found, used once and read
    /// again next time, as a passing error leaves the file as it was
    Partial(Option<T>, io::Error),
}

impl<T> From<io::Result<Option<T>>> for Reading<T> {
    fn from(read: io::Result<Option<T>>) -> Self {
        match read {
            Ok(value) => Self::Whole(value),
            Err(error) => Self::Partial(None, error),
        }
    }
}

/// What `read` makes of the file at `path`, read again only once the file
/// changed; `kind` tells apart reads of one file that differ
///
/// The value must hold no time but what the file says, since a caller judges
/// it at its own time. A [`Reading::Partial`] is answered but not kept
pub(crate) fn read_cached<T: Clone + Send + 'static>(
    path: &Path,
    kind: &'static str,
    read: impl FnOnce(&Path) -> Reading<T>,
) -> Option<T> {
    type Entries = HashMap<(PathBuf, &'static str), (FileVersion, Box<dyn std::any::Any + Send>)>;
    static CACHE: OnceLock<Mutex<Entries>> = OnceLock::new();
    let version = FileVersion::of(path)?;
    let key = (path.to_path_buf(), kind);
    if let Some((seen, value)) = lock(&CACHE).get(&key)
        && *seen == version
        && let Some(value) = value.downcast_ref::<Option<T>>()
    {
        return value.clone();
    }
    let value = match read(path) {
        Reading::Whole(value) => value,
        Reading::Partial(value, error) => {
            tracing::debug!("read {kind} from {}: {error}", path.display());
            return value;
        }
    };
    // a file that changed while it was read is read again next time
    if FileVersion::of(path) == Some(version) {
        remember(&mut lock(&CACHE), key, (version, Box::new(value.clone())));
    }
    value
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tempfile::TempDir;

    use super::{
        Missing, Reading, claude_transcript, codex_rollouts, codex_thread_rollouts, read_cached,
    };
    use crate::domain::ThreadId;

    const SESSION: &str = "0199aaaa-1111-7000-8000-000000000001";
    const ROLLOUT: &str = "0199bbbb-2222-7000-8000-000000000002";

    #[test]
    fn a_transcript_is_found_once_and_its_absence_remembered() {
        let home = TempDir::new().unwrap();
        let projects = home.path().join("projects");
        fs::create_dir_all(projects.join("-code-a")).unwrap();
        let session: ThreadId = SESSION.parse().unwrap();

        assert_eq!(claude_transcript(&projects, session, Missing::Recent), None);
        let path = projects.join("-code-b").join(format!("{SESSION}.jsonl"));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, "{}\n").unwrap();
        // a scan trusts the recent probe, while a delivery probes again
        assert_eq!(claude_transcript(&projects, session, Missing::Recent), None);
        assert_eq!(
            claude_transcript(&projects, session, Missing::Probe),
            Some(path.clone())
        );
        assert_eq!(
            claude_transcript(&projects, session, Missing::Recent),
            Some(path.clone())
        );

        // a transcript that moved is looked for again
        let moved = projects.join("-code-a").join(format!("{SESSION}.jsonl"));
        fs::rename(&path, &moved).unwrap();
        assert_eq!(
            claude_transcript(&projects, session, Missing::Recent),
            Some(moved)
        );
    }

    #[test]
    fn a_new_day_directory_adds_its_rollouts() {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        let day = sessions.join("2026/10/02");
        fs::create_dir_all(&day).unwrap();
        fs::write(
            day.join(format!("rollout-2026-10-02T10-00-00-{SESSION}.jsonl")),
            "",
        )
        .unwrap();
        let first = codex_rollouts(&sessions);
        assert_eq!(first.len(), 1);

        let next = sessions.join("2026/10/03");
        fs::create_dir_all(&next).unwrap();
        let path = next.join(format!("rollout-2026-10-03T10-00-00-{ROLLOUT}.jsonl"));
        fs::write(&path, "").unwrap();
        let second = codex_rollouts(&sessions);
        assert_eq!(second.get(&ROLLOUT.parse().unwrap()), Some(&path));
        assert_eq!(second.len(), 2);

        fs::remove_dir_all(sessions.join("2026/10/02")).unwrap();
        let third = codex_rollouts(&sessions);
        assert_eq!(third.len(), 1);
        assert!(codex_rollouts(&home.path().join("missing")).is_empty());
    }

    #[test]
    fn a_cached_read_runs_again_only_after_the_file_changes() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("transcript.jsonl");
        fs::write(&path, "one\n").unwrap();
        let reads = AtomicUsize::new(0);
        let lines = |path: &std::path::Path| {
            reads.fetch_add(1, Ordering::Relaxed);
            Reading::Whole(Some(fs::read_to_string(path).unwrap().lines().count()))
        };

        assert_eq!(read_cached(&path, "lines", lines), Some(1));
        assert_eq!(read_cached(&path, "lines", lines), Some(1));
        assert_eq!(reads.load(Ordering::Relaxed), 1);

        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"two\n")
            .unwrap();
        assert_eq!(read_cached(&path, "lines", lines), Some(2));
        assert_eq!(reads.load(Ordering::Relaxed), 2);

        // a file replaced by one of the same size is a new inode
        let replacement = home.path().join("replacement.jsonl");
        fs::write(&replacement, "uno\ndos\n").unwrap();
        fs::rename(&replacement, &path).unwrap();
        assert_eq!(read_cached(&path, "lines", lines), Some(2));
        assert_eq!(reads.load(Ordering::Relaxed), 3);
        // another kind of read of the same file is its own entry
        assert_eq!(read_cached(&path, "other", lines), Some(2));
        assert_eq!(reads.load(Ordering::Relaxed), 4);
    }

    #[test]
    fn a_read_cut_short_is_answered_but_read_again() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("transcript.jsonl");
        fs::write(&path, "one\n").unwrap();
        let reads = AtomicUsize::new(0);
        let read = |_: &std::path::Path| {
            if reads.fetch_add(1, Ordering::Relaxed) == 0 {
                Reading::Partial(Some(1), std::io::Error::other("history read failed"))
            } else {
                Reading::Whole(Some(2))
            }
        };

        assert_eq!(read_cached(&path, "partial", read), Some(1));
        assert_eq!(read_cached(&path, "partial", read), Some(2));
        assert_eq!(read_cached(&path, "partial", read), Some(2));
        assert_eq!(reads.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn codex_thread_rollouts_returns_all_matches_for_one_thread_and_skips_others() {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        let day1 = sessions.join("2026/10/02");
        let day2 = sessions.join("2026/10/03");
        fs::create_dir_all(&day1).unwrap();
        fs::create_dir_all(&day2).unwrap();

        let match1 = day1.join(format!("rollout-2026-10-02T10-00-00-{SESSION}.jsonl"));
        let match2 = day2.join(format!("rollout-2026-10-03T11-00-00-{SESSION}.jsonl"));
        let other = day2.join(format!("rollout-2026-10-03T12-00-00-{ROLLOUT}.jsonl"));
        let unindexed = day2.join("rollout-custom.jsonl");
        for path in [&match1, &match2, &other, &unindexed] {
            fs::write(path, "").unwrap();
        }

        let thread: ThreadId = SESSION.parse().unwrap();
        let found = codex_thread_rollouts(&sessions, thread).unwrap();
        assert!(found.contains(&match1));
        assert!(found.contains(&match2));
        assert!(found.contains(&unindexed));
        assert!(!found.contains(&other));
    }

    #[test]
    fn codex_rollout_index_handles_symlinked_files_directory_cycles_and_target_access_errors() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        let day = sessions.join("2026/10/04");
        fs::create_dir_all(&day).unwrap();

        // symlinked rollout file is still indexed
        let external = home.path().join("external-rollout.jsonl");
        fs::write(&external, "").unwrap();
        let linked_rollout = day.join(format!("rollout-2026-10-04T10-00-00-{SESSION}.jsonl"));
        symlink(&external, &linked_rollout).unwrap();

        // two symlinks to `.` create a directory cycle that must terminate immediately
        symlink(".", sessions.join("loop-a")).unwrap();
        symlink(".", sessions.join("loop-b")).unwrap();

        let thread: ThreadId = SESSION.parse().unwrap();
        let found = codex_thread_rollouts(&sessions, thread).unwrap();
        assert_eq!(found, vec![linked_rollout.clone()]);
        assert_eq!(
            codex_rollouts(&sessions).get(&thread),
            Some(&linked_rollout)
        );

        // permission error on a symlinked day directory's parent propagates and is not cached
        if !nix::unistd::geteuid().is_root() {
            let locked_parent = home.path().join("locked");
            let linked_day_target = locked_parent.join("day");
            fs::create_dir_all(&linked_day_target).unwrap();
            let hidden_rollout =
                linked_day_target.join(format!("rollout-2026-10-04T11-00-00-{ROLLOUT}.jsonl"));
            fs::write(&hidden_rollout, "").unwrap();
            let linked_day = sessions.join("linked-day");
            symlink(&linked_day_target, &linked_day).unwrap();

            fs::set_permissions(&locked_parent, fs::Permissions::from_mode(0o000)).unwrap();
            let other: ThreadId = ROLLOUT.parse().unwrap();
            assert!(codex_thread_rollouts(&sessions, other).is_err());

            fs::set_permissions(&locked_parent, fs::Permissions::from_mode(0o700)).unwrap();
            let recovered = codex_thread_rollouts(&sessions, other).unwrap();
            assert_eq!(
                recovered,
                vec![linked_day.join(format!("rollout-2026-10-04T11-00-00-{ROLLOUT}.jsonl"))]
            );
        }
    }
}
