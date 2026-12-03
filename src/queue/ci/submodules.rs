//! The submodules a commit pins, and their checkout in a CI slot's clone
//!
//! A commit pins a submodule with a gitlink in its tree that its
//! `.gitmodules` names, with that entry's url. As with `git submodule
//! update`, a gitlink that `.gitmodules` does not name stays an empty
//! directory. A pool coordinator reads them to bundle every pinned commit
//! for the machine that runs the job; a slot's checkout reads them again
//! from the checked-out commit and checks each one out, from its remote on a
//! Fleet machine or from the coordinator's bundles on a temporary one. Both
//! fetch a submodule url the way `git submodule` does, which refuses local
//! paths and `file://` unless git's config allows them
//! (`protocol.file.allow`)

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use super::{CommitId, GitRemote, InnerPath};
use crate::client::Client;
use crate::error::AppError;
use crate::queue::JobId;

/// Most distinct submodule commits one job may pin, at every level
pub const MAX_SUBMODULES: usize = 64;

/// Deepest submodule nesting a job may have; a submodule of the job's
/// commit is at depth 1
pub const MAX_DEPTH: usize = 8;

/// Most bytes of git's error output a message quotes
const STDERR_TAIL: usize = 600;

/// Time limit for a git command that only reads the repository
const QUERY_TIMEOUT: Duration = Duration::from_secs(60);

/// Time limit for one submodule fetch in a slot's checkout; the run's own
/// kill limit is the real bound
const CHECKOUT_FETCH_TIMEOUT: Duration = Duration::from_secs(6 * 60 * 60);

/// A submodule's name in `.gitmodules`, which also names its git directory
/// under `.git/modules`, so it may not climb out of it
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubmoduleName(String);

impl SubmoduleName {
    /// Validate a name as git does before it uses one as a path
    pub fn parse(raw: &str) -> Result<Self, String> {
        let path = Path::new(raw);
        let valid = !raw.is_empty()
            && raw.len() <= 255
            && !raw.chars().any(|ch| ch.is_control() || ch == '\\')
            && path
                .components()
                .all(|component| matches!(component, Component::Normal(_)));
        if !valid {
            return Err(format!(
                "submodule name {raw:?} is not a safe relative path"
            ));
        }
        Ok(Self(raw.to_owned()))
    }

    /// The name
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One submodule a commit pins
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Submodule {
    /// Its name in `.gitmodules`
    pub name: SubmoduleName,
    /// Where it is checked out, inside the commit's tree
    pub path: InnerPath,
    /// Its url as `.gitmodules` gives it, maybe relative to the remote of
    /// the repository that pins it
    pub url: String,
    /// The commit the gitlink pins
    pub commit: CommitId,
}

/// The submodules `commit` in `repo` pins, by path
///
/// Refuses a `.gitmodules` entry for a pinned path that has no url or a name
/// or path that would leave the checkout
pub async fn pinned(repo: &Path, commit: &CommitId) -> Result<Vec<Submodule>, AppError> {
    let blob = format!("{}:.gitmodules", commit.as_str());
    if !run_git(repo, &["cat-file", "-e", &blob], &[], QUERY_TIMEOUT)
        .await?
        .success
    {
        return Ok(Vec::new());
    }
    let config = run_git(
        repo,
        &[
            "config",
            "--blob",
            &blob,
            "-z",
            "--get-regexp",
            r"^submodule\..*\.(path|url)$",
        ],
        &[],
        QUERY_TIMEOUT,
    )
    .await?;
    // `--get-regexp` exits 1 when nothing matches, which names no submodule
    if !config.success && config.code != Some(1) {
        return Err(invalid(format!(
            "read .gitmodules of {}: {}",
            commit.as_str(),
            config.stderr_tail()
        )));
    }
    let tree = run_git(
        repo,
        &["ls-tree", "-r", "-z", "--full-tree", commit.as_str()],
        &[],
        QUERY_TIMEOUT,
    )
    .await?;
    if !tree.success {
        return Err(invalid(format!(
            "list the tree of {}: {}",
            commit.as_str(),
            tree.stderr_tail()
        )));
    }
    join(
        &parse_gitmodules(&config.stdout),
        &parse_gitlinks(&tree.stdout),
    )
    .map_err(invalid)
}

fn invalid(message: String) -> AppError {
    AppError::Usage { message }
}

/// `path` and `url` of each `.gitmodules` entry, by name, from
/// `git config -z --get-regexp` output
fn parse_gitmodules(raw: &[u8]) -> BTreeMap<String, (Option<String>, Option<String>)> {
    let mut entries: BTreeMap<String, (Option<String>, Option<String>)> = BTreeMap::new();
    for record in raw.split(|byte| *byte == 0) {
        let record = String::from_utf8_lossy(record);
        let Some((key, value)) = record.split_once('\n') else {
            continue;
        };
        let Some(rest) = key.strip_prefix("submodule.") else {
            continue;
        };
        // the name may hold dots, so the variable is what follows the last one
        let Some((name, variable)) = rest.rsplit_once('.') else {
            continue;
        };
        let entry = entries.entry(name.to_owned()).or_default();
        match variable {
            "path" => entry.0 = Some(value.to_owned()),
            "url" => entry.1 = Some(value.to_owned()),
            _ => {}
        }
    }
    entries
}

/// Path and pinned commit of each gitlink, from `git ls-tree -r -z` output
fn parse_gitlinks(raw: &[u8]) -> Vec<(String, String)> {
    raw.split(|byte| *byte == 0)
        .filter_map(|record| {
            let record = String::from_utf8_lossy(record);
            let (meta, path) = record.split_once('\t')?;
            let mut fields = meta.split(' ');
            let (mode, kind, object) = (fields.next()?, fields.next()?, fields.next()?);
            (mode == "160000" && kind == "commit").then(|| (path.to_owned(), object.to_owned()))
        })
        .collect()
}

fn join(
    entries: &BTreeMap<String, (Option<String>, Option<String>)>,
    gitlinks: &[(String, String)],
) -> Result<Vec<Submodule>, String> {
    let mut submodules = Vec::new();
    for (path, object) in gitlinks {
        let Some((name, (_, url))) = entries
            .iter()
            .find(|(_, (entry_path, _))| entry_path.as_deref() == Some(path.as_str()))
        else {
            continue;
        };
        let url = url
            .clone()
            .ok_or_else(|| format!("submodule {name:?} at {path} has no url in .gitmodules"))?;
        let path = InnerPath::parse("submodule path", Path::new(path))
            .map_err(|error| error.to_string())?;
        submodules.push(Submodule {
            name: SubmoduleName::parse(name)?,
            path,
            url,
            commit: CommitId::parse(object).map_err(|error| error.to_string())?,
        });
    }
    Ok(submodules)
}

/// The url git fetches a submodule from: `url` itself, or, when it starts
/// with `./` or `../`, `url` taken relative to `base`, the remote of the
/// repository that pins the submodule, as `git submodule` resolves it
pub fn resolve_url(base: &str, url: &str) -> Result<GitRemote, String> {
    if !(url.starts_with("./") || url.starts_with("../")) {
        return GitRemote::parse(url).map_err(|error| error.to_string());
    }
    let mut remote = base.trim_end_matches('/').to_owned();
    let mut rest = url;
    let mut colon = false;
    loop {
        if let Some(after) = rest.strip_prefix("../") {
            // a component ends at a slash, or at the colon of an scp-like
            // `host:path` when no slash is left
            if let Some(index) = remote.rfind('/') {
                remote.truncate(index);
            } else if let Some(index) = remote.rfind(':') {
                remote.truncate(index);
                colon = true;
            } else {
                return Err(format!(
                    "submodule url {url} climbs above its repository's remote {base}"
                ));
            }
            rest = after;
        } else if let Some(after) = rest.strip_prefix("./") {
            rest = after;
        } else {
            break;
        }
    }
    let separator = if colon { ':' } else { '/' };
    let resolved = format!("{remote}{separator}{rest}");
    GitRemote::parse(&resolved).map_err(|error| error.to_string())
}

/// Where a slot's checkout gets the submodule commits it lacks
pub enum Fetch<'a> {
    /// From each submodule's remote, resolved against the job's remote,
    /// with this machine's git credentials
    Remote(GitRemote),
    /// From the bundles of job `job`'s pool coordinator, through this
    /// machine's daemon
    Coordinator {
        /// This machine's daemon
        client: &'a Client,
        /// The job whose bundles to download
        job: JobId,
    },
}

/// Check out every submodule that the commit checked out at `top` pins, at
/// its pinned commit, then theirs, in the layout `git submodule update
/// --init --recursive` makes, so `git submodule status` reads them
///
/// Each run checks them out afresh: forced, detached, and cleaned of
/// untracked files, as the wrapper treats the clone itself. Progress goes to
/// stderr, which is the run's log
pub async fn check_out(top: &Path, fetch: &Fetch<'_>) -> Result<(), AppError> {
    let base = match fetch {
        Fetch::Remote(remote) => Some(remote.clone()),
        Fetch::Coordinator { .. } => None,
    };
    let mut seen = 0;
    check_out_level(top.to_path_buf(), base, fetch, 1, &mut seen).await
}

fn check_out_level<'a>(
    dir: PathBuf,
    base: Option<GitRemote>,
    fetch: &'a Fetch<'a>,
    depth: usize,
    seen: &'a mut usize,
) -> std::pin::Pin<Box<dyn Future<Output = Result<(), AppError>> + Send + 'a>> {
    Box::pin(async move {
        let head = checked(run_git(&dir, &["rev-parse", "HEAD"], &[], QUERY_TIMEOUT).await?)?;
        let head = CommitId::parse(head.stdout_line().as_str())?;
        let submodules = pinned(&dir, &head).await?;
        if submodules.is_empty() {
            return Ok(());
        }
        if depth > MAX_DEPTH {
            return Err(invalid(format!(
                "submodules nest deeper than {MAX_DEPTH} levels at {}",
                dir.display()
            )));
        }
        let git_dir = checked(
            run_git(
                &dir,
                &["rev-parse", "--absolute-git-dir"],
                &[],
                QUERY_TIMEOUT,
            )
            .await?,
        )?;
        let modules = PathBuf::from(git_dir.stdout_line()).join("modules");
        for submodule in submodules {
            *seen += 1;
            if *seen > MAX_SUBMODULES {
                return Err(invalid(format!(
                    "the checkout pins more than {MAX_SUBMODULES} submodules"
                )));
            }
            let url = match &base {
                Some(base) => Some(
                    resolve_url(base.as_str(), &submodule.url)
                        .map_err(|message| invalid(message.clone()))?,
                ),
                None => None,
            };
            eprintln!(
                "homebased: submodule {} at {}",
                dir.join(submodule.path.as_path()).display(),
                submodule.commit.as_str()
            );
            let worktree = dir.join(submodule.path.as_path());
            check_out_one(
                &worktree,
                &modules.join(submodule.name.as_str()),
                &submodule.commit,
                url.as_ref(),
                fetch,
            )
            .await?;
            // what `git submodule init` records, so `git submodule status`
            // shows the submodule as checked out
            let key = |variable: &str| format!("submodule.{}.{variable}", submodule.name.as_str());
            let recorded = url
                .as_ref()
                .map_or(submodule.url.as_str(), GitRemote::as_str);
            for (variable, value) in [("url", recorded), ("active", "true")] {
                checked(
                    run_git(&dir, &["config", &key(variable), value], &[], QUERY_TIMEOUT).await?,
                )?;
            }
            check_out_level(worktree, url, fetch, depth + 1, seen).await?;
        }
        Ok(())
    })
}

/// Empty the directory of every submodule the commit checked out at `top`
/// pins, as a clone without submodules has them, for a run that asked for
/// none in a clone where an earlier run checked them out
///
/// Their git directories stay, so a later run that asks for them fetches
/// nothing it already has
pub async fn clear(top: &Path) -> Result<(), AppError> {
    let tree = checked(
        run_git(
            top,
            &["ls-tree", "-r", "-z", "--full-tree", "HEAD"],
            &[],
            QUERY_TIMEOUT,
        )
        .await?,
    )?;
    for (path, _) in parse_gitlinks(&tree.stdout) {
        let path = InnerPath::parse("submodule path", Path::new(&path))
            .map_err(|error| invalid(error.to_string()))?;
        let dir = top.join(path.as_path());
        if dir.join(".git").exists() {
            std::fs::remove_dir_all(&dir)?;
            std::fs::create_dir_all(&dir)?;
        }
    }
    Ok(())
}

/// Check out `commit` in `worktree`, whose git directory is `git_dir`
async fn check_out_one(
    worktree: &Path,
    git_dir: &Path,
    commit: &CommitId,
    url: Option<&GitRemote>,
    fetch: &Fetch<'_>,
) -> Result<(), AppError> {
    std::fs::create_dir_all(worktree)?;
    if let Some(parent) = git_dir.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if !worktree.join(".git").exists() {
        let git_dir_text = git_dir.display().to_string();
        let worktree_text = worktree.display().to_string();
        let mut args = vec!["init", "-q"];
        if commit.as_str().len() == 64 {
            args.push("--object-format=sha256");
        }
        args.extend(["--separate-git-dir", &git_dir_text, &worktree_text]);
        checked(run_git(worktree, &args, &[], QUERY_TIMEOUT).await?)?;
    }
    // a run killed mid-checkout leaves git locks that would fail every later one
    remove_locks(git_dir)?;
    let object = format!("{}^{{commit}}", commit.as_str());
    let present = run_git(worktree, &["cat-file", "-e", &object], &[], QUERY_TIMEOUT)
        .await?
        .success;
    if !present {
        match fetch {
            Fetch::Remote(_) => {
                let url = url.ok_or_else(|| AppError::Internal {
                    message: "a submodule fetched from its remote has a url".into(),
                })?;
                fetch_from_remote(worktree, url, commit).await?;
            }
            Fetch::Coordinator { client, job } => {
                let bundle = crate::pool::bundle::download(client, *job, Some(commit)).await?;
                // the bundle holds the commit without its parents, as the
                // job's own bundle does
                let shallow = git_dir.join("shallow");
                let listed = std::fs::read_to_string(&shallow)
                    .is_ok_and(|text| text.lines().any(|line| line == commit.as_str()));
                if !listed {
                    use std::io::Write;
                    let mut file = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&shallow)?;
                    writeln!(file, "{}", commit.as_str())?;
                }
                let bundle = bundle.display().to_string();
                checked(
                    run_git(
                        worktree,
                        &[
                            "fetch",
                            "-q",
                            "--no-tags",
                            "--no-recurse-submodules",
                            &bundle,
                            commit.as_str(),
                        ],
                        &[],
                        CHECKOUT_FETCH_TIMEOUT,
                    )
                    .await?,
                )?;
            }
        }
    }
    checked(
        run_git(
            worktree,
            &[
                "-c",
                "advice.detachedHead=false",
                "-c",
                "submodule.recurse=false",
                "checkout",
                "-q",
                "--detach",
                "-f",
                commit.as_str(),
            ],
            &[],
            QUERY_TIMEOUT,
        )
        .await?,
    )?;
    checked(run_git(worktree, &["clean", "-ffdq"], &[], QUERY_TIMEOUT).await?)?;
    Ok(())
}

/// Fetch `commit` from `url`, or every branch when the remote does not give
/// a commit by its id, as the wrapper fetches the job's own commit
async fn fetch_from_remote(
    worktree: &Path,
    url: &GitRemote,
    commit: &CommitId,
) -> Result<(), AppError> {
    let by_id = run_git(
        worktree,
        &[
            "fetch",
            "-q",
            "--no-tags",
            "--no-recurse-submodules",
            url.as_str(),
            commit.as_str(),
        ],
        SUBMODULE_FETCH_ENV,
        CHECKOUT_FETCH_TIMEOUT,
    )
    .await?;
    if by_id.success {
        return Ok(());
    }
    let branches = run_git(
        worktree,
        &[
            "fetch",
            "-q",
            "--no-tags",
            "--no-recurse-submodules",
            url.as_str(),
            "+refs/heads/*:refs/remotes/homebased-ci/*",
        ],
        SUBMODULE_FETCH_ENV,
        CHECKOUT_FETCH_TIMEOUT,
    )
    .await?;
    if !branches.success {
        return Err(AppError::Internal {
            message: format!(
                "fetch submodule commit {} from {}: {}",
                commit.as_str(),
                url.as_str(),
                branches.stderr_tail()
            ),
        });
    }
    Ok(())
}

/// What a submodule fetch runs with: git's own policy for urls that came
/// from a repository rather than its user, so a local path or `file://`
/// needs `protocol.file.allow=always` in git's config, as for `git
/// submodule update`
pub const SUBMODULE_FETCH_ENV: &[(&str, &str)] = &[("GIT_PROTOCOL_FROM_USER", "0")];

fn remove_locks(dir: &Path) -> std::io::Result<()> {
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let kind = entry.file_type()?;
            let path = entry.path();
            if kind.is_dir() {
                // nested submodules' git directories hold their own locks
                dirs.push(path);
            } else if kind.is_file() && path.extension().is_some_and(|ext| ext == "lock") {
                std::fs::remove_file(path)?;
            }
        }
    }
    Ok(())
}

/// What one git command printed
pub struct GitRun {
    /// Whether it exited 0
    pub success: bool,
    /// Its exit code, if it exited
    pub code: Option<i32>,
    /// Its standard output
    pub stdout: Vec<u8>,
    /// Its error output
    pub stderr: String,
}

impl GitRun {
    /// The end of git's error output, on one line
    #[must_use]
    pub fn stderr_tail(&self) -> String {
        let text = self.stderr.split_whitespace().collect::<Vec<_>>().join(" ");
        let start = text.len().saturating_sub(STDERR_TAIL);
        let start = (start..text.len())
            .find(|index| text.is_char_boundary(*index))
            .unwrap_or(text.len());
        text[start..].to_owned()
    }

    /// The first line of standard output
    fn stdout_line(&self) -> String {
        String::from_utf8_lossy(&self.stdout)
            .lines()
            .next()
            .unwrap_or_default()
            .to_owned()
    }
}

fn checked(run: GitRun) -> Result<GitRun, AppError> {
    if run.success {
        return Ok(run);
    }
    Err(AppError::Internal {
        message: format!("git: {}", run.stderr_tail()),
    })
}

/// Run git in `dir` with `env`, never prompting, killed past `limit`
pub async fn run_git(
    dir: &Path,
    args: &[&str],
    env: &[(&str, &str)],
    limit: Duration,
) -> Result<GitRun, AppError> {
    let child = tokio::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        // a prompt would wait on a terminal no daemon or run has
        .env("GIT_TERMINAL_PROMPT", "0")
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| AppError::Internal {
            message: format!("run git: {error}"),
        })?;
    let output = tokio::time::timeout(limit, child.wait_with_output())
        .await
        .map_err(|_| AppError::Internal {
            message: format!(
                "git {} took longer than {}",
                args.first().unwrap_or(&""),
                humantime::format_duration(limit)
            ),
        })??;
    Ok(GitRun {
        success: output.status.success(),
        code: output.status.code(),
        stdout: output.stdout,
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_urls_resolve_like_git_submodule() {
        let cases = [
            (
                "https://github.com/acme/app.git",
                "../lib.git",
                "https://github.com/acme/lib.git",
            ),
            (
                "https://github.com/acme/app.git/",
                "./lib",
                "https://github.com/acme/app.git/lib",
            ),
            (
                "git@github.com:acme/app.git",
                "../../other/lib.git",
                "git@github.com:other/lib.git",
            ),
            ("git@host:app.git", "../lib.git", "git@host:lib.git"),
            ("/srv/git/app.git", "../lib.git", "/srv/git/lib.git"),
            ("private:acme/app.git", "../lib.git", "private:acme/lib.git"),
            (
                "https://github.com/acme/app.git",
                "https://example.com/x.git",
                "https://example.com/x.git",
            ),
        ];
        for (base, url, want) in cases {
            assert_eq!(
                resolve_url(base, url).unwrap().as_str(),
                want,
                "{base} {url}"
            );
        }
        assert!(resolve_url("app", "../../lib").is_err());
        // a url is a remote like any other: no credentials, no options
        assert!(resolve_url("https://x/a", "https://tok@github.com/a/b.git").is_err());
        assert!(resolve_url("https://x/a", "--upload-pack=touch /tmp/x").is_err());
    }

    #[test]
    fn names_that_would_leave_the_modules_directory_are_refused() {
        for bad in ["", "../x", "a/../../b", "/abs", "a\\b", "a\nb"] {
            assert!(SubmoduleName::parse(bad).is_err(), "{bad:?}");
        }
        assert!(SubmoduleName::parse("tools/tlapm-src").is_ok());
        assert!(SubmoduleName::parse("lib.v2").is_ok());
    }

    #[test]
    fn only_gitlinks_that_gitmodules_names_are_pinned() {
        let config = b"submodule.lib.v2.path\nvendor/lib\0submodule.lib.v2.url\n../lib.git\0\
submodule.docs.path\ndocs\0submodule.docs.url\nhttps://x/docs\0";
        let entries = parse_gitmodules(config);
        assert_eq!(
            entries["lib.v2"],
            (Some("vendor/lib".into()), Some("../lib.git".into()))
        );
        let commit = "a".repeat(40);
        let tree = format!(
            "100644 blob {b}\t.gitmodules\0160000 commit {commit}\tvendor/lib\0\
160000 commit {commit}\tstray\0",
            b = "b".repeat(40)
        );
        let gitlinks = parse_gitlinks(tree.as_bytes());
        assert_eq!(gitlinks.len(), 2);
        let pinned = join(&entries, &gitlinks).unwrap();
        assert_eq!(pinned.len(), 1, "{pinned:?}");
        assert_eq!(pinned[0].name.as_str(), "lib.v2");
        assert_eq!(pinned[0].path.as_path(), Path::new("vendor/lib"));
        assert_eq!(pinned[0].commit.as_str(), commit);

        let mut no_url = entries.clone();
        no_url.insert("lib.v2".into(), (Some("vendor/lib".into()), None));
        assert!(join(&no_url, &gitlinks).is_err());
        let mut escaping = entries;
        escaping.insert("../../x".into(), (Some("stray".into()), Some("u".into())));
        assert!(join(&escaping, &gitlinks).is_err());
    }
}
