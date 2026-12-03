//! One-commit git bundles that carry a pool job's code to its machine
//!
//! A pool machine holds no git credential. At submit, the coordinator
//! fetches the job's commit from its remote with its own credentials into a
//! shallow mirror of the pool, and writes a bundle of that one commit with
//! no history and no other refs. The machine the job is placed on downloads
//! the bundle over the Fleet link when the run starts and checks the commit
//! out from it. Jobs on the same commit share one bundle. A job that asks
//! for submodules gets one bundle per pinned commit, each fetched from its
//! own remote. See `docs/temporary-machines.md`

use std::collections::BTreeSet;
use std::future::Future;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{PoolCode, PoolError, PoolName};
use crate::client::Client;
use crate::error::AppError;
use crate::home::Home;
use crate::queue::JobId;
use crate::queue::ci::submodules::{
    self, GitRun, MAX_DEPTH, MAX_SUBMODULES, SUBMODULE_FETCH_ENV, resolve_url,
};
use crate::queue::ci::{CommitId, GitCheckout, GitRemote};

/// Largest bundle, or bundles together with a job's submodules, a pool job
/// may have; more is refused at submit
pub const MAX_BUNDLE_BYTES: u64 = 2 << 30;

/// Time limit for the coordinator's fetch of one commit
const FETCH_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Time limit for writing one bundle
const BUNDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Time limit for a git command that only reads or writes a ref
const QUERY_TIMEOUT: Duration = Duration::from_secs(60);

/// A bundle ready to serve, with what its download is checked against
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleFile {
    /// Where the bundle is
    #[serde(skip)]
    pub path: PathBuf,
    /// Its size in bytes
    pub len: u64,
    /// Lowercase hex sha256 of its bytes
    pub sha256: String,
    /// The submodules its commit pins, at every level
    #[serde(flatten)]
    pub pins: Pins,
}

/// The submodules a bundle's commit pins, at every level, counted as a
/// slot's checkout counts them, so the limits refuse at submit exactly what
/// would fail on the machine
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pins {
    /// Every submodule commit, each with a bundle of its own
    #[serde(default, rename = "submodules", skip_serializing_if = "Vec::is_empty")]
    pub commits: Vec<CommitId>,
    /// Submodules a slot checks out: one per pinned path, at every level,
    /// though paths may share a commit
    #[serde(default, skip_serializing_if = "is_zero")]
    pub checkouts: usize,
    /// Levels of submodules below the commit
    #[serde(default, skip_serializing_if = "is_zero")]
    pub depth: usize,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

/// The bundles of one pool's jobs on its coordinator and the mirrors they
/// are made from, under `pools/<pool>` in the state directory
///
/// The directory goes once the pool is released, so its bundles live only
/// while its jobs may still need them
#[derive(Debug, Clone)]
pub struct PoolBundles {
    root: PathBuf,
}

impl PoolBundles {
    /// The bundles of `pool` in `home`
    #[must_use]
    pub fn new(home: &Home, pool: &PoolName) -> Self {
        Self {
            root: home.root().join("pools").join(pool.class().as_str()),
        }
    }

    /// The finished bundle of `commit`, if one was made
    ///
    /// A bundle counts only once its sidecar names its size and digest, and
    /// the sidecar is written after the bundle, so a bundle cut short by a
    /// crash is never served
    pub fn bundle(&self, commit: &CommitId) -> io::Result<Option<BundleFile>> {
        let sidecar = match std::fs::read(self.sidecar_path(commit)) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut file: BundleFile = serde_json::from_slice(&sidecar)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        file.path = self.bundle_path(commit);
        Ok(Some(file))
    }

    /// The bundle of `git`'s commit, fetched and written now if this pool has
    /// none, and with `git.submodules` the bundles of every commit it pins
    ///
    /// Refuses with `commit_unavailable` when a remote does not give a
    /// commit, `submodules_not_requested` when the commit pins submodules the
    /// job did not ask for, `too_many_submodules` past [`MAX_SUBMODULES`] or
    /// [`MAX_DEPTH`], and `bundle_too_large` when its bundles together pass
    /// [`MAX_BUNDLE_BYTES`]. The caller holds the pool's bundle lock, since
    /// one mirror takes one fetch at a time
    pub async fn prepare(&self, git: &GitCheckout) -> Result<BundleFile, AppError> {
        let file = self
            .prepare_commit(&git.remote, &git.commit, git.submodules, 0)
            .await?;
        let mut total = file.len;
        for commit in &file.pins.commits {
            let pinned = self.bundle(commit)?.ok_or_else(|| AppError::Internal {
                message: format!("the bundle of submodule commit {} is gone", commit.as_str()),
            })?;
            total = total.saturating_add(pinned.len);
        }
        if total > MAX_BUNDLE_BYTES {
            return Err(PoolError::new(
                PoolCode::BundleTooLarge,
                format!(
                    "the bundles of commit {} and its submodules are {total} bytes, more than \
                     the {MAX_BUNDLE_BYTES} a pool machine takes",
                    git.commit.as_str(),
                ),
            )
            .into());
        }
        Ok(file)
    }

    /// The bundle of `commit` from `remote`, after the bundles of the
    /// submodules it pins when `submodules`, so its sidecar, written last,
    /// names only bundles that exist
    fn prepare_commit<'a>(
        &'a self,
        remote: &'a GitRemote,
        commit: &'a CommitId,
        submodules: bool,
        depth: usize,
    ) -> Pin<Box<dyn Future<Output = Result<BundleFile, AppError>> + Send + 'a>> {
        Box::pin(async move {
            if let Some(file) = self.bundle(commit)? {
                if !submodules && !file.pins.commits.is_empty() {
                    return Err(not_requested(commit, &[]));
                }
                // a subtree that fit on its own may not fit this deep
                if file.pins.depth > MAX_DEPTH - depth {
                    return Err(too_deep(commit));
                }
                return Ok(file);
            }
            let mirror = self.mirror(remote, commit).await?;
            let id = commit.as_str();
            if !has_commit(&mirror, id).await? {
                // a submodule's url comes from the repository, not the user,
                // so it is fetched under git's submodule protocol policy
                let env = if depth == 0 {
                    &[][..]
                } else {
                    SUBMODULE_FETCH_ENV
                };
                fetch(&mirror, remote, commit, env).await?;
            }
            if !has_commit(&mirror, id).await? {
                return Err(PoolError::new(
                    PoolCode::CommitUnavailable,
                    format!("{id} from {} is not a commit", remote.as_str()),
                )
                .into());
            }
            let pinned = submodules::pinned(&mirror, commit)
                .await
                .map_err(|error| PoolError::new(PoolCode::CommitUnavailable, error.to_string()))?;
            if pinned.is_empty() {
                return self.write_bundle(&mirror, commit, Pins::default()).await;
            }
            if !submodules {
                let paths: Vec<String> = pinned
                    .iter()
                    .map(|submodule| submodule.path.as_path().display().to_string())
                    .collect();
                return Err(not_requested(commit, &paths));
            }
            if depth >= MAX_DEPTH {
                return Err(too_deep(commit));
            }
            let mut closure = BTreeSet::new();
            let mut checkouts = 0;
            let mut below = 0;
            for submodule in &pinned {
                let path = submodule.path.as_path().display();
                let url = resolve_url(remote.as_str(), &submodule.url).map_err(|message| {
                    PoolError::new(
                        PoolCode::CommitUnavailable,
                        format!("submodule {path} of commit {id}: {message}"),
                    )
                })?;
                let file = self
                    .prepare_commit(&url, &submodule.commit, true, depth + 1)
                    .await
                    .map_err(|error| in_submodule(error, &path.to_string()))?;
                closure.insert(submodule.commit.clone());
                closure.extend(file.pins.commits);
                checkouts += 1 + file.pins.checkouts;
                below = below.max(file.pins.depth);
                if checkouts > MAX_SUBMODULES {
                    return Err(PoolError::new(
                        PoolCode::TooManySubmodules,
                        format!("commit {id} pins more than {MAX_SUBMODULES} submodules"),
                    )
                    .into());
                }
            }
            let pins = Pins {
                commits: closure.into_iter().collect(),
                checkouts,
                depth: below + 1,
            };
            self.write_bundle(&mirror, commit, pins).await
        })
    }

    /// Remove every bundle and mirror of the pool
    pub fn remove(&self) -> io::Result<()> {
        match std::fs::remove_dir_all(&self.root) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }

    fn bundle_path(&self, commit: &CommitId) -> PathBuf {
        self.root
            .join("bundles")
            .join(format!("{}.bundle", commit.as_str()))
    }

    fn sidecar_path(&self, commit: &CommitId) -> PathBuf {
        self.root
            .join("bundles")
            .join(format!("{}.json", commit.as_str()))
    }

    /// The pool's bare mirror of `remote`, created empty on first use
    ///
    /// It only ever gets commits fetched at depth 1, so every commit in it is
    /// a shallow root and a bundle of one holds that commit alone
    async fn mirror(&self, remote: &GitRemote, commit: &CommitId) -> Result<PathBuf, AppError> {
        // a commit id's length names its object format, and a mirror has one,
        // so a wrong-length id for a remote never spoils the mirror its real
        // commits use
        let format = match commit.as_str().len() {
            64 => "sha256",
            _ => "sha1",
        };
        let mirror = self
            .root
            .join("git")
            .join(format!("{}-{format}.git", remote.clone_key()));
        if mirror.join("HEAD").is_file() {
            return Ok(mirror);
        }
        std::fs::create_dir_all(&mirror)?;
        let format = format!("--object-format={format}");
        let init = run_git(&mirror, &["init", "-q", "--bare", &format], QUERY_TIMEOUT).await?;
        if !init.success {
            return Err(AppError::Internal {
                message: format!("git init {}: {}", mirror.display(), init.stderr_tail()),
            });
        }
        Ok(mirror)
    }

    /// Write the bundle of `commit` from `mirror`, then its sidecar
    async fn write_bundle(
        &self,
        mirror: &Path,
        commit: &CommitId,
        pins: Pins,
    ) -> Result<BundleFile, AppError> {
        let path = self.bundle_path(commit);
        let dir = path.parent().unwrap_or(&self.root).to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let partial = path.with_extension("bundle.part");
        // a bundle names refs, not commits, so the commit gets a ref of its own
        // for as long as the bundle takes; the pool's lock keeps it unique
        let reference = format!("refs/homebased/bundle/{}", commit.as_str());
        let set = run_git(
            mirror,
            &["update-ref", &reference, commit.as_str()],
            QUERY_TIMEOUT,
        )
        .await?;
        if !set.success {
            return Err(AppError::Internal {
                message: format!("git update-ref: {}", set.stderr_tail()),
            });
        }
        let partial_text = partial.display().to_string();
        let created = run_git(
            mirror,
            &["bundle", "create", "-q", &partial_text, &reference],
            BUNDLE_TIMEOUT,
        )
        .await;
        let _ = run_git(mirror, &["update-ref", "-d", &reference], QUERY_TIMEOUT).await;
        let created = created?;
        if !created.success {
            let _ = std::fs::remove_file(&partial);
            return Err(AppError::Internal {
                message: format!("git bundle create: {}", created.stderr_tail()),
            });
        }
        let digest = tokio::task::spawn_blocking({
            let partial = partial.clone();
            move || file_digest(&partial)
        })
        .await
        .map_err(|error| AppError::Internal {
            message: format!("bundle digest thread: {error}"),
        })??;
        if digest.len > MAX_BUNDLE_BYTES {
            let _ = std::fs::remove_file(&partial);
            return Err(PoolError::new(
                PoolCode::BundleTooLarge,
                format!(
                    "the bundle of commit {} is {} bytes, more than the {MAX_BUNDLE_BYTES} \
                     a pool machine takes",
                    commit.as_str(),
                    digest.len
                ),
            )
            .into());
        }
        std::fs::rename(&partial, &path)?;
        let digest = BundleFile {
            path,
            pins,
            ..digest
        };
        let sidecar = self.sidecar_path(commit);
        let sidecar_partial = sidecar.with_extension("json.part");
        std::fs::write(&sidecar_partial, serde_json::to_vec(&digest)?)?;
        std::fs::rename(&sidecar_partial, &sidecar)?;
        Ok(digest)
    }
}

/// `POST /v1/ci/bundles` answer, also for one attempt that failed but may
/// work when tried again
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum FetchAnswer {
    /// The bundle is at `path`, checked
    Ready {
        /// Public API version
        api_version: u32,
        /// The checked bundle
        path: PathBuf,
    },
    /// This attempt failed in a way another attempt may not
    Retry {
        /// Public API version
        api_version: u32,
        /// What went wrong
        message: String,
    },
}

/// Size and sha256 of the file at `path`
pub fn file_digest(path: &Path) -> io::Result<BundleFile> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0_u8; 1 << 16];
    let mut len = 0_u64;
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        len += read as u64;
    }
    let sha256 = hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(BundleFile {
        path: path.to_path_buf(),
        len,
        sha256,
        pins: Pins::default(),
    })
}

/// Download attempts of one bundle before the checkout fails
const DOWNLOAD_ATTEMPTS: u32 = 3;

/// Wait before the second attempt, doubled before each later one
const DOWNLOAD_RETRY: Duration = Duration::from_secs(2);

/// On a temporary machine, ask its daemon for job `job`'s bundle of
/// `commit`, the job's own commit when `None`, until it has it, and return
/// where it is; each failed attempt goes to stderr, which is the run's log
pub async fn download(
    client: &Client,
    job: JobId,
    commit: Option<&CommitId>,
) -> Result<PathBuf, AppError> {
    let mut wait = DOWNLOAD_RETRY;
    let mut attempt = 1;
    loop {
        let answer: FetchAnswer = client
            .post_json("/v1/ci/bundles", &json!({ "job": job, "commit": commit }))
            .await?;
        let message = match answer {
            FetchAnswer::Ready { path, .. } => return Ok(path),
            FetchAnswer::Retry { message, .. } => message,
        };
        if attempt == DOWNLOAD_ATTEMPTS {
            return Err(AppError::Internal {
                message: format!(
                    "the bundle of job {job} did not arrive in {DOWNLOAD_ATTEMPTS} attempts: {message}"
                ),
            });
        }
        eprintln!(
            "homebased: bundle download attempt {attempt} of {DOWNLOAD_ATTEMPTS} failed: {message}; \
             trying again in {}",
            humantime::format_duration(wait)
        );
        tokio::time::sleep(wait).await;
        wait *= 2;
        attempt += 1;
    }
}

fn not_requested(commit: &CommitId, paths: &[String]) -> AppError {
    let at = if paths.is_empty() {
        String::new()
    } else {
        format!(" ({})", paths.join(", "))
    };
    PoolError::new(
        PoolCode::SubmodulesNotRequested,
        format!(
            "commit {} pins submodules{at}; pass --submodules to check them out on the \
             pool machine, or vendor them",
            commit.as_str()
        ),
    )
    .into()
}

fn too_deep(commit: &CommitId) -> AppError {
    PoolError::new(
        PoolCode::TooManySubmodules,
        format!(
            "commit {}'s submodules nest deeper than {MAX_DEPTH} levels",
            commit.as_str()
        ),
    )
    .into()
}

/// `error` from a submodule's commit, with the submodule's path
fn in_submodule(error: AppError, path: &str) -> AppError {
    match error {
        AppError::Pool(error) => {
            PoolError::new(error.code, format!("submodule {path}: {}", error.message)).into()
        }
        other => other,
    }
}

async fn has_commit(mirror: &Path, commit: &str) -> Result<bool, AppError> {
    let object = format!("{commit}^{{commit}}");
    Ok(run_git(mirror, &["cat-file", "-e", &object], QUERY_TIMEOUT)
        .await?
        .success)
}

/// Fetch only `commit` from `remote`, with no history and no tags
async fn fetch(
    mirror: &Path,
    remote: &GitRemote,
    commit: &CommitId,
    env: &[(&str, &str)],
) -> Result<(), AppError> {
    let fetched = submodules::run_git(
        mirror,
        &[
            "fetch",
            "-q",
            "--no-tags",
            "--no-recurse-submodules",
            "--no-write-fetch-head",
            "--depth=1",
            remote.as_str(),
            commit.as_str(),
        ],
        env,
        FETCH_TIMEOUT,
    )
    .await;
    let reason = match fetched {
        Ok(run) if run.success => return Ok(()),
        Ok(run) => run.stderr_tail(),
        Err(error) => error.to_string(),
    };
    Err(PoolError::new(
        PoolCode::CommitUnavailable,
        format!(
            "the coordinator could not fetch commit {} from {}: {reason}; push it, or \
             check the coordinator's git credentials for that remote",
            commit.as_str(),
            remote.as_str(),
        ),
    )
    .into())
}

/// Run git in `dir`, never prompting, killed past `limit`
async fn run_git(dir: &Path, args: &[&str], limit: Duration) -> Result<GitRun, AppError> {
    submodules::run_git(dir, args, &[], limit).await
}
