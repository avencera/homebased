//! Replace the installed binary from a GitHub release

use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use flate2::read::MultiGzDecoder;
use sha2::{Digest, Sha256};
use tar::{Archive, EntryType};

use crate::error::AppError;
use crate::http::{self, DownloadError};

const RESOLVE_TIMEOUT: Duration = Duration::from_secs(30);
const DOWNLOAD_HEAD_TIMEOUT: Duration = Duration::from_secs(30);
const DOWNLOAD_CHUNK_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_ARCHIVE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_CHECKSUM_BYTES: u64 = 4096;
const MAX_EXTRACTED_BYTES: u64 = 256 * 1024 * 1024;

/// Default GitHub repository that hosts release assets
pub const DEFAULT_GIT: &str = "avencera/homebased";
/// Binary name inside the release archive
pub const CRATE_NAME: &str = "homebased";

/// Where an update will write `homebased` and which asset it will fetch
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatePlan {
    /// Release tag, including the leading `v`
    pub tag: String,
    /// Rustc target triple for the GitHub asset
    pub target: String,
    /// Directory that will hold the binary
    pub dest_dir: PathBuf,
    /// Final binary path
    pub dest: PathBuf,
    /// Archive URL
    pub url: String,
    /// SHA-256 checksum asset URL
    pub checksum_url: String,
}

/// Inputs that resolve an [`UpdatePlan`]
#[derive(Debug, Clone)]
pub struct UpdateRequest {
    /// `owner/repo`. Ignored when `base_url` is set
    pub git: String,
    /// Explicit tag, or latest when `None`
    pub tag: Option<String>,
    /// Install directory override
    pub dest_dir: Option<PathBuf>,
    /// Replaces `https://github.com/{git}` (tests)
    pub base_url: Option<String>,
}

/// Resolve tag, target, destination, and download URL. Downloads nothing when
/// `tag` is already known
pub fn plan(request: &UpdateRequest) -> Result<UpdatePlan, AppError> {
    let git = request.git.trim();
    if git.is_empty() {
        return Err(AppError::Usage {
            message: "--git requires owner/repo".into(),
        });
    }
    let base = request
        .base_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map_or_else(|| format!("https://github.com/{git}"), str::to_string);
    let base = base.trim_end_matches('/');
    let tag = match request
        .tag
        .as_deref()
        .map(str::trim)
        .filter(|tag| !tag.is_empty())
    {
        Some(tag) => tag.to_string(),
        None => resolve_latest_tag(base)?,
    };
    let target = target_triple()?.to_string();
    let dest_dir = match &request.dest_dir {
        Some(dir) => expand_dest(dir)?,
        None => default_dest_dir()?,
    };
    let dest = dest_dir.join(CRATE_NAME);
    let url = asset_url(base, &tag, &target);
    let checksum_url = checksum_url(base, &tag, &target);
    Ok(UpdatePlan {
        tag,
        target,
        dest_dir,
        dest,
        url,
        checksum_url,
    })
}

/// Download the planned archive, verify its SHA-256 checksum, and replace the destination binary
pub fn install(plan: &UpdatePlan) -> Result<(), AppError> {
    let td = TempDir::create()?;
    let archive = td.0.join("homebased.tar.gz");
    let checksum = td.0.join("homebased.sha256");
    download(&plan.url, &archive, MAX_ARCHIVE_BYTES)?;
    download(&plan.checksum_url, &checksum, MAX_CHECKSUM_BYTES)?;
    let expected_name = archive_filename(&plan.tag, &plan.target);
    verify_sha256(&archive, &checksum, &expected_name)?;
    extract_archive(&archive, &td.0)?;
    let src = find_executable(&td.0)?;
    replace_binary(&src, &plan.dest)?;
    Ok(())
}

/// Rustc target whose GitHub asset this host should download
pub fn target_triple() -> Result<&'static str, AppError> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("macos", "aarch64") => Ok("aarch64-apple-darwin"),
        ("macos", "x86_64") => Ok("x86_64-apple-darwin"),
        ("linux", "aarch64") => Ok("aarch64-unknown-linux-musl"),
        ("linux", "x86_64") => Ok("x86_64-unknown-linux-musl"),
        (os, arch) => Err(AppError::Usage {
            message: format!("unsupported OS {os}/{arch}; supported: Linux and macOS"),
        }),
    }
}

/// Directory that receives the binary when `--to` is omitted
pub fn default_dest_dir() -> Result<PathBuf, AppError> {
    let fallback = local_bin_dir()?;
    let Ok(exe) = std::env::current_exe() else {
        return Ok(fallback);
    };
    if is_cargo_build_path(&exe) {
        return Ok(fallback);
    }
    Ok(exe
        .parent()
        .map(Path::to_path_buf)
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(fallback))
}

/// Expand a user-supplied `--to` directory, including a leading `~`
pub fn expand_dest(dest: &Path) -> Result<PathBuf, AppError> {
    let raw = dest.to_string_lossy();
    if raw == "~" {
        return home_dir();
    }
    if let Some(rest) = raw.strip_prefix("~/") {
        return Ok(home_dir()?.join(rest));
    }
    Ok(dest.to_path_buf())
}

/// Final URL of a GitHub `releases/latest` redirect
pub fn tag_from_latest_url(url: &str) -> Result<String, AppError> {
    let url = url.trim().trim_end_matches('/');
    match url.rsplit_once("/releases/tag/") {
        Some((_, tag)) if !tag.is_empty() && !tag.contains('/') => Ok(tag.to_string()),
        _ => Err(AppError::Internal {
            message: format!("no GitHub release found: {url}"),
        }),
    }
}

fn archive_filename(tag: &str, target: &str) -> String {
    format!("{CRATE_NAME}-{tag}-{target}.tar.gz")
}

fn asset_url(base: &str, tag: &str, target: &str) -> String {
    format!(
        "{base}/releases/download/{tag}/{}",
        archive_filename(tag, target)
    )
}

fn checksum_url(base: &str, tag: &str, target: &str) -> String {
    // release workflow names the checksum after the target without the `.tar.gz` suffix
    format!("{base}/releases/download/{tag}/{CRATE_NAME}-{tag}-{target}.sha256")
}

fn resolve_latest_tag(base: &str) -> Result<String, AppError> {
    let latest = format!("{base}/releases/latest");
    let url = http::resolve_redirect_url(&latest, RESOLVE_TIMEOUT)
        .map_err(|error| map_download_error(&latest, error))?;
    tag_from_latest_url(&url)
}

fn download(url: &str, dest: &Path, max_bytes: u64) -> Result<(), AppError> {
    eprintln!("downloading {url}");
    http::download_to_file(
        url,
        dest,
        max_bytes,
        DOWNLOAD_HEAD_TIMEOUT,
        DOWNLOAD_CHUNK_TIMEOUT,
    )
    .map(drop)
    .map_err(|error| map_download_error(url, error))
}

/// Parse a `sha256sum`-format or bare-digest checksum file and check its filename if present
fn parse_sha256(text: &str, expected_filename: &str) -> Result<String, AppError> {
    let mut lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
    let Some(line) = lines.next() else {
        return Err(AppError::Internal {
            message: "release checksum file is empty".into(),
        });
    };
    if lines.next().is_some() {
        return Err(AppError::Internal {
            message: "release checksum file contains multiple entries".into(),
        });
    }
    let (digest_raw, rest) = match line.split_once(char::is_whitespace) {
        Some((digest, rest)) => (digest, Some(rest.trim())),
        None => (line, None),
    };
    let digest = digest_raw.to_ascii_lowercase();
    if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(AppError::Internal {
            message: "release checksum file does not contain a valid 64-hex SHA-256 digest".into(),
        });
    }
    if let Some(filename) = rest.filter(|name| !name.is_empty()) {
        let filename = filename.strip_prefix('*').unwrap_or(filename);
        let filename = filename.strip_prefix("./").unwrap_or(filename);
        if filename != expected_filename {
            return Err(AppError::Internal {
                message: format!(
                    "release checksum file targets `{filename}`, expected `{expected_filename}`"
                ),
            });
        }
    }
    Ok(digest)
}

/// Compute lowercase hex SHA-256 of a file using bounded streaming reads
fn sha256_file(path: &Path) -> Result<String, AppError> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Ok(hex)
}

/// Verify that `archive` matches the expected SHA-256 recorded in `checksum_file`
fn verify_sha256(
    archive: &Path,
    checksum_file: &Path,
    expected_filename: &str,
) -> Result<(), AppError> {
    let text = std::fs::read_to_string(checksum_file).map_err(|error| AppError::Internal {
        message: format!("could not read release checksum file: {error}"),
    })?;
    let expected = parse_sha256(&text, expected_filename)?;
    let actual = sha256_file(archive)?;
    if actual != expected {
        return Err(AppError::Internal {
            message: format!(
                "release archive SHA-256 mismatch for {expected_filename}: expected {expected}, got {actual}"
            ),
        });
    }
    Ok(())
}

fn map_download_error(url: &str, error: DownloadError) -> AppError {
    match error {
        DownloadError::NotFound => AppError::FileNotFound {
            message: format!("{url} does not exist"),
        },
        DownloadError::HttpStatus(message) | DownloadError::Transport(message) => {
            AppError::Internal { message }
        }
        DownloadError::Io(err) => err.into(),
        DownloadError::TooLarge { limit } => AppError::Internal {
            message: format!("{url} exceeds the {limit}-byte archive limit"),
        },
    }
}

fn extract_archive(archive: &Path, dest: &Path) -> Result<(), AppError> {
    extract_archive_with_limit(archive, dest, MAX_EXTRACTED_BYTES)
}

/// Bounds total decompressed bytes read from the gzip stream, covering tar
/// headers, PAX/GNU extended metadata, file payloads, and trailing padding
struct BoundedReader<R> {
    inner: R,
    read: u64,
    limit: u64,
}

impl<R> BoundedReader<R> {
    fn new(inner: R, limit: u64) -> Self {
        Self {
            inner,
            read: 0,
            limit,
        }
    }
}

impl<R: Read> Read for BoundedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let remaining = self.limit.saturating_sub(self.read);
        if remaining == 0 {
            let mut probe = [0u8; 1];
            return match self.inner.read(&mut probe)? {
                0 => Ok(0),
                _ => Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "release archive exceeds the {}-byte decompressed size limit",
                        self.limit
                    ),
                )),
            };
        }
        let cap = usize::try_from(remaining)
            .unwrap_or(usize::MAX)
            .min(buf.len());
        let n = self.inner.read(&mut buf[..cap])?;
        self.read = self.read.saturating_add(n as u64);
        Ok(n)
    }
}

fn extract_archive_with_limit(archive: &Path, dest: &Path, limit: u64) -> Result<(), AppError> {
    let file = std::fs::File::open(archive)?;
    let decoder = BoundedReader::new(MultiGzDecoder::new(file), limit);
    let mut tar = Archive::new(decoder);

    {
        let entries = tar.entries().map_err(|error| AppError::Internal {
            message: format!("could not read release archive: {error}"),
        })?;

        for entry in entries {
            let mut entry = entry.map_err(|error| AppError::Internal {
                message: format!("invalid release archive entry: {error}"),
            })?;
            let raw_path = entry.path().map_err(|error| AppError::Internal {
                message: format!("invalid path in release archive: {error}"),
            })?;
            let relative = sanitize_archive_path(&raw_path)?;
            let entry_type = entry.header().entry_type();

            match entry_type {
                EntryType::Directory => {
                    if !relative.as_os_str().is_empty() {
                        std::fs::create_dir_all(dest.join(&relative))?;
                    }
                }
                EntryType::Regular => {
                    if relative.as_os_str().is_empty() {
                        return Err(AppError::Internal {
                            message: "release archive contains a file with an empty path".into(),
                        });
                    }
                    let size = entry.header().size().map_err(|error| AppError::Internal {
                        message: format!("invalid entry size in release archive: {error}"),
                    })?;
                    if size > limit {
                        return Err(AppError::Internal {
                            message: format!(
                                "release archive exceeds the {limit}-byte decompressed size limit"
                            ),
                        });
                    }
                    let mode = entry.header().mode().map_err(|error| AppError::Internal {
                        message: format!("invalid entry permissions in release archive: {error}"),
                    })?;
                    let target = dest.join(&relative);
                    if let Some(parent) = target.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    let mut out = std::fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&target)?;
                    std::io::copy(&mut entry, &mut out).map_err(|error| AppError::Internal {
                        message: format!("could not extract release archive: {error}"),
                    })?;
                    out.set_permissions(std::fs::Permissions::from_mode(mode & 0o777))?;
                }
                other => {
                    return Err(AppError::Internal {
                        message: format!(
                            "release archive contains unsupported entry type {other:?} for {}",
                            raw_path.display()
                        ),
                    });
                }
            }
        }
    }

    // tar stops at its end-of-archive marker; drain through gzip EOF so CRC32
    // and ISIZE trailers are verified while still respecting the byte limit
    let mut reader = tar.into_inner();
    std::io::copy(&mut reader, &mut std::io::sink()).map_err(|error| AppError::Internal {
        message: format!("release archive failed gzip integrity check: {error}"),
    })?;

    Ok(())
}

/// Normalize an archive entry path and reject absolute or `..` traversal paths
fn sanitize_archive_path(path: &Path) -> Result<PathBuf, AppError> {
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => clean.push(part),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(AppError::Internal {
                    message: format!("release archive contains unsafe path: {}", path.display()),
                });
            }
        }
    }
    Ok(clean)
}

fn find_executable(dir: &Path) -> Result<PathBuf, AppError> {
    let path = dir.join(CRATE_NAME);
    let metadata = std::fs::symlink_metadata(&path).map_err(|error| AppError::Internal {
        message: format!("archive did not contain an executable homebased binary: {error}"),
    })?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        return Err(AppError::Internal {
            message: "archive did not contain an executable homebased binary".into(),
        });
    }
    Ok(path)
}

/// Stage beside the destination, then atomically replace a running binary
pub fn replace_binary(src: &Path, dest: &Path) -> Result<(), AppError> {
    let dir = dest.parent().ok_or_else(|| AppError::Internal {
        message: format!("binary destination has no parent: {}", dest.display()),
    })?;
    std::fs::create_dir_all(dir)?;
    let staged_path = dir.join(format!(".homebased-update-{}", uuid::Uuid::now_v7()));

    let result = (|| {
        let mut source = std::fs::File::open(src)?;
        let mut staged = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staged_path)?;
        std::io::copy(&mut source, &mut staged)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            staged.set_permissions(std::fs::Permissions::from_mode(0o755))?;
        }
        staged.sync_all()?;
        std::fs::rename(&staged_path, dest)?;
        Ok(())
    })();

    if result.is_err() {
        let _ = std::fs::remove_file(&staged_path);
    }
    result
}

fn is_cargo_build_path(exe: &Path) -> bool {
    let parts: Vec<_> = exe.iter().map(|s| s.to_string_lossy()).collect();
    parts.windows(2).any(|pair| {
        pair[0] == "target" && (pair[1] == "debug" || pair[1] == "release" || pair[1].contains('-'))
    })
}

fn local_bin_dir() -> Result<PathBuf, AppError> {
    Ok(home_dir()?.join(".local/bin"))
}

fn home_dir() -> Result<PathBuf, AppError> {
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| AppError::Internal {
            message: "HOME is not set".into(),
        })
}

struct TempDir(PathBuf);

impl TempDir {
    fn create() -> Result<Self, AppError> {
        let dir = std::env::temp_dir().join(format!("homebased-update-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir)?;
        Ok(Self(dir))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Bound used by the CLI when waiting for `/v1/status` after restart
pub const STATUS_WAIT: Duration = Duration::from_secs(15);

#[cfg(test)]
mod tests {

    #[test]
    fn bugfix_archive_requires_the_named_binary() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let other = dir.path().join("other-tool");
        fs::write(&other, "wrong executable").unwrap();
        fs::set_permissions(&other, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(find_executable(dir.path()).is_err());
        let binary = dir.path().join("homebased");
        fs::write(&binary, "right executable").unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(find_executable(dir.path()).unwrap(), binary);
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(find_executable(dir.path()).is_err());
        fs::remove_file(&binary).unwrap();
        std::os::unix::fs::symlink(&other, &binary).unwrap();
        assert!(find_executable(dir.path()).is_err());
    }
    use super::{
        DEFAULT_GIT, TempDir, UpdatePlan, UpdateRequest, asset_url, checksum_url, expand_dest,
        extract_archive, find_executable, home_dir, is_cargo_build_path, parse_sha256, plan,
        replace_binary, sha256_file, tag_from_latest_url, target_triple, verify_sha256,
    };
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    #[test]
    fn latest_url_yields_tag() {
        assert_eq!(
            tag_from_latest_url("https://github.com/avencera/homebased/releases/tag/v0.2.0\n")
                .unwrap(),
            "v0.2.0"
        );
        assert_eq!(
            tag_from_latest_url("http://127.0.0.1:9/owner/repo/releases/tag/v1.0.0/").unwrap(),
            "v1.0.0"
        );
        assert!(tag_from_latest_url("https://github.com/avencera/homebased").is_err());
        assert!(tag_from_latest_url("https://example/releases/tag/a/b").is_err());
    }

    #[test]
    fn asset_url_matches_release_assets() {
        assert_eq!(
            asset_url(
                "https://github.com/avencera/homebased",
                "v0.2.0",
                "x86_64-unknown-linux-musl"
            ),
            "https://github.com/avencera/homebased/releases/download/v0.2.0/homebased-v0.2.0-x86_64-unknown-linux-musl.tar.gz"
        );
    }

    #[test]
    fn cargo_build_paths_fall_back() {
        assert!(is_cargo_build_path(Path::new(
            "/home/praveen/code/homebasd/target/debug/homebased"
        )));
        assert!(is_cargo_build_path(Path::new(
            "/tmp/target/x86_64-unknown-linux-gnu/release/homebased"
        )));
        assert!(!is_cargo_build_path(Path::new(
            "/home/praveen/.local/bin/homebased"
        )));
    }

    #[test]
    fn expand_tilde_uses_home() {
        let home = home_dir().unwrap();
        assert_eq!(expand_dest(Path::new("~")).unwrap(), home);
        assert_eq!(
            expand_dest(Path::new("~/opt/bin")).unwrap(),
            home.join("opt/bin")
        );
        assert_eq!(
            expand_dest(Path::new("/opt/homebased")).unwrap(),
            PathBuf::from("/opt/homebased")
        );
    }

    #[test]
    fn plan_with_tag_skips_network() {
        let dir = tempfile::tempdir().unwrap();
        let plan = plan(&UpdateRequest {
            git: DEFAULT_GIT.into(),
            tag: Some("v0.2.0".into()),
            dest_dir: Some(dir.path().to_path_buf()),
            base_url: None,
        })
        .unwrap();
        assert_eq!(plan.tag, "v0.2.0");
        assert_eq!(plan.dest, dir.path().join("homebased"));
        assert!(plan.url.contains("v0.2.0"));
        assert!(plan.url.contains(target_triple().unwrap()));
    }

    #[test]
    fn empty_git_is_usage() {
        let err = plan(&UpdateRequest {
            git: "  ".into(),
            tag: Some("v0.2.0".into()),
            dest_dir: None,
            base_url: None,
        })
        .unwrap_err();
        assert_eq!(err.code(), "usage");
    }

    #[test]
    fn replace_binary_overwrites_and_is_executable() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        let dest = dir.path().join("bin/homebased");
        fs::create_dir(dest.parent().unwrap()).unwrap();
        fs::write(&src, b"#!/bin/sh\n").unwrap();
        fs::write(&dest, b"old").unwrap();
        replace_binary(&src, &dest).unwrap();
        assert_eq!(fs::read(&dest).unwrap(), b"#!/bin/sh\n");
        let mode = fs::metadata(&dest).unwrap().permissions().mode();
        assert_eq!(mode & 0o111, 0o111);
    }

    #[test]
    fn replace_binary_failure_keeps_existing_executable() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("homebased");
        fs::write(&dest, b"old binary").unwrap();

        let result = replace_binary(&dir.path().join("missing"), &dest);

        assert!(result.is_err());
        assert_eq!(fs::read(&dest).unwrap(), b"old binary");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn replace_binary_preserves_running_process() {
        use std::os::unix::process::CommandExt;
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("homebased");
        fs::copy("/bin/sleep", &dest).unwrap();
        // a multi-call coreutils, such as uutils, picks the tool by argv[0]
        let mut child = Command::new(&dest).arg0("sleep").arg("30").spawn().unwrap();

        let result = replace_binary(Path::new("/usr/bin/true"), &dest);
        let old_process_running = child.try_wait().unwrap().is_none();
        child.kill().unwrap();
        child.wait().unwrap();

        result.unwrap();
        assert!(old_process_running);
        assert!(Command::new(&dest).status().unwrap().success());
    }

    #[test]
    fn install_archive_picks_executable() {
        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("homebased.tar.gz");
        write_tar_gz(&archive, &[("homebased", b"#!/bin/sh\necho ok\n", 0o755)]);

        let dest_dir = dir.path().join("dest");
        let plan = UpdatePlan {
            tag: "v9.9.9".into(),
            target: "test".into(),
            dest_dir: dest_dir.clone(),
            dest: dest_dir.join("homebased"),
            url: "unused".into(),
            checksum_url: "unused".into(),
        };
        let td = TempDir::create().unwrap();
        extract_archive(&archive, &td.0).unwrap();
        let src = find_executable(&td.0).unwrap();
        replace_binary(&src, &plan.dest).unwrap();
        assert!(plan.dest.is_file());
        let mode = fs::metadata(&plan.dest).unwrap().permissions().mode();
        assert_eq!(mode & 0o111, 0o111);
    }

    #[test]
    fn extract_archive_rejects_path_traversal_and_symlinks() {
        let dir = tempfile::tempdir().unwrap();

        // parent-directory traversal
        let traversal = dir.path().join("traversal.tar.gz");
        write_raw_tar_gz(&traversal, b"../escaped", tar::EntryType::Regular, b"bad");
        let out = tempfile::tempdir().unwrap();
        let err = extract_archive(&traversal, out.path()).unwrap_err();
        assert!(err.to_string().contains("unsafe path"), "{err}");
        assert!(!out.path().join("../escaped").exists());

        // absolute path
        let absolute = dir.path().join("absolute.tar.gz");
        write_raw_tar_gz(&absolute, b"/tmp/escaped", tar::EntryType::Regular, b"bad");
        let err = extract_archive(&absolute, out.path()).unwrap_err();
        assert!(err.to_string().contains("unsafe path"), "{err}");

        // symlink entry
        let symlink = dir.path().join("symlink.tar.gz");
        {
            let file = fs::File::create(&symlink).unwrap();
            let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::fast());
            let mut builder = tar::Builder::new(encoder);
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Symlink);
            header.set_size(0);
            header.set_mode(0o777);
            header.set_cksum();
            builder
                .append_link(&mut header, "homebased", "/bin/sh")
                .unwrap();
            builder.into_inner().unwrap().finish().unwrap();
        }
        let err = extract_archive(&symlink, out.path()).unwrap_err();
        assert!(err.to_string().contains("unsupported entry type"), "{err}");
    }

    #[test]
    fn extract_archive_verifies_gzip_trailer_and_bounds_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let valid = dir.path().join("valid.tar.gz");
        write_tar_gz(&valid, &[("homebased", b"#!/bin/sh\necho ok\n", 0o755)]);
        let bytes = fs::read(&valid).unwrap();

        // damaged gzip CRC32 checksum in the 8-byte trailer
        let mut bad_crc = bytes.clone();
        let crc_idx = bad_crc.len() - 6;
        bad_crc[crc_idx] ^= 0xff;
        let bad_crc_path = dir.path().join("bad-crc.tar.gz");
        fs::write(&bad_crc_path, &bad_crc).unwrap();
        let out = tempfile::tempdir().unwrap();
        let err = extract_archive(&bad_crc_path, out.path()).unwrap_err();
        assert!(err.to_string().contains("gzip integrity"), "{err}");

        // truncated gzip trailer
        let truncated_path = dir.path().join("truncated.tar.gz");
        fs::write(&truncated_path, &bytes[..bytes.len() - 4]).unwrap();
        let out = tempfile::tempdir().unwrap();
        let err = extract_archive(&truncated_path, out.path()).unwrap_err();
        assert!(err.to_string().contains("gzip integrity"), "{err}");

        // oversized PAX extended metadata header must hit the decompressed stream limit
        let pax_path = dir.path().join("big-pax.tar.gz");
        {
            let file = fs::File::create(&pax_path).unwrap();
            let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::fast());
            let mut builder = tar::Builder::new(encoder);
            let big_comment = "x".repeat(16 * 1024);
            builder
                .append_pax_extensions([("comment", big_comment.as_bytes())])
                .unwrap();
            let mut header = tar::Header::new_gnu();
            header.set_size(4);
            header.set_mode(0o755);
            header.set_cksum();
            builder
                .append_data(&mut header, "homebased", b"tiny".as_slice())
                .unwrap();
            builder.into_inner().unwrap().finish().unwrap();
        }
        let out = tempfile::tempdir().unwrap();
        let err = super::extract_archive_with_limit(&pax_path, out.path(), 4096).unwrap_err();
        assert!(err.to_string().contains("decompressed size limit"), "{err}");

        // multi-member valid gzip archive decompresses cleanly
        let multi_path = dir.path().join("multi-member.tar.gz");
        {
            let mut raw_tar = Vec::new();
            {
                let mut builder = tar::Builder::new(&mut raw_tar);
                let mut header = tar::Header::new_gnu();
                let payload = b"#!/bin/sh\necho multi\n";
                header.set_size(payload.len() as u64);
                header.set_mode(0o755);
                header.set_cksum();
                builder
                    .append_data(&mut header, "homebased", payload.as_slice())
                    .unwrap();
                builder.finish().unwrap();
            }
            // split inside the 512-byte-header + file payload so bytes from both
            // gzip members are required to reconstruct the executable
            let mid = 520;
            let mut combined = Vec::new();
            for part in [&raw_tar[..mid], &raw_tar[mid..]] {
                let mut enc =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                std::io::Write::write_all(&mut enc, part).unwrap();
                combined.extend_from_slice(&enc.finish().unwrap());
            }
            fs::write(&multi_path, &combined).unwrap();
        }
        let out = tempfile::tempdir().unwrap();
        extract_archive(&multi_path, out.path()).unwrap();
        assert_eq!(
            fs::read(out.path().join("homebased")).unwrap(),
            b"#!/bin/sh\necho multi\n"
        );

        // damaged second gzip member appended after a valid first member must fail
        let bad_second_path = dir.path().join("bad-second-member.tar.gz");
        let mut with_bad_second = bytes.clone();
        with_bad_second.extend_from_slice(&bytes[..bytes.len() - 4]);
        fs::write(&bad_second_path, &with_bad_second).unwrap();
        let out = tempfile::tempdir().unwrap();
        let err = extract_archive(&bad_second_path, out.path()).unwrap_err();
        assert!(err.to_string().contains("gzip integrity"), "{err}");

        // single oversized file and combined multiple files exceeding limit both fail
        let one_big = dir.path().join("one-big.tar.gz");
        write_tar_gz(&one_big, &[("homebased", &vec![b'a'; 6000], 0o755)]);
        let out = tempfile::tempdir().unwrap();
        let err = super::extract_archive_with_limit(&one_big, out.path(), 4096).unwrap_err();
        assert!(err.to_string().contains("decompressed size limit"), "{err}");

        let multi_small = dir.path().join("multi-small.tar.gz");
        write_tar_gz(
            &multi_small,
            &[
                ("part1", &vec![b'b'; 2000], 0o644),
                ("homebased", &vec![b'c'; 2000], 0o755),
            ],
        );
        let out = tempfile::tempdir().unwrap();
        let err = super::extract_archive_with_limit(&multi_small, out.path(), 4096).unwrap_err();
        assert!(err.to_string().contains("decompressed size limit"), "{err}");
    }

    #[test]
    fn plan_and_install_stream_over_redirects_without_external_tools() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::thread;

        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("release.tar.gz");
        write_tar_gz(&archive, &[("./homebased", b"#!/bin/sh\necho v1\n", 0o755)]);
        let archive_bytes = fs::read(&archive).unwrap();
        let target = target_triple().unwrap();
        let expected_asset = format!("/releases/download/v1.2.3/homebased-v1.2.3-{target}.tar.gz");
        let expected_checksum =
            format!("/releases/download/v1.2.3/homebased-v1.2.3-{target}.sha256");
        let digest = sha256_file(&archive).unwrap();
        let checksum_body = format!("{digest}  homebased-v1.2.3-{target}.tar.gz\n");

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let server_base = base.clone();

        let expected_checksum_server = expected_checksum.clone();
        let server = thread::spawn(move || {
            for _ in 0..5 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let path = req.split_whitespace().nth(1).unwrap_or("");
                if path == "/releases/latest" {
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: {server_base}/releases/tag/v1.2.3\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    stream.write_all(resp.as_bytes()).unwrap();
                } else if path == "/releases/tag/v1.2.3" {
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        )
                        .unwrap();
                } else if path == expected_asset {
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: {server_base}/cdn/archive.tar.gz\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    stream.write_all(resp.as_bytes()).unwrap();
                } else if path == "/cdn/archive.tar.gz" {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        archive_bytes.len()
                    );
                    stream.write_all(header.as_bytes()).unwrap();
                    stream.write_all(&archive_bytes).unwrap();
                } else if path == expected_checksum_server {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        checksum_body.len()
                    );
                    stream.write_all(header.as_bytes()).unwrap();
                    stream.write_all(checksum_body.as_bytes()).unwrap();
                } else {
                    panic!("unexpected request path: {path}");
                }
            }
        });

        let dest_dir = dir.path().join("bin");
        let resolved = plan(&UpdateRequest {
            git: DEFAULT_GIT.into(),
            tag: None,
            dest_dir: Some(dest_dir.clone()),
            base_url: Some(base),
        })
        .unwrap();
        assert_eq!(resolved.tag, "v1.2.3");
        assert!(resolved.checksum_url.ends_with(&expected_checksum));

        super::install(&resolved).unwrap();
        server.join().unwrap();

        assert_eq!(fs::read(&resolved.dest).unwrap(), b"#!/bin/sh\necho v1\n");
        let mode = fs::metadata(&resolved.dest).unwrap().permissions().mode();
        assert_eq!(mode & 0o111, 0o111);
    }

    #[test]
    fn checksum_url_and_sha256_verification_reject_tampered_or_missing_digests() {
        assert_eq!(
            checksum_url(
                "https://github.com/avencera/homebased",
                "v0.42.0",
                "x86_64-unknown-linux-musl"
            ),
            "https://github.com/avencera/homebased/releases/download/v0.42.0/homebased-v0.42.0-x86_64-unknown-linux-musl.sha256"
        );

        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("homebased.tar.gz");
        write_tar_gz(&archive, &[("homebased", b"#!/bin/sh\necho ok\n", 0o755)]);
        let digest = sha256_file(&archive).unwrap();
        let expected_name = "homebased-v1.0.0-x86_64-unknown-linux-musl.tar.gz";

        // valid checksum (including uppercase hex and binary `*` prefix) passes
        let checksum = dir.path().join("valid.sha256");
        fs::write(
            &checksum,
            format!("{}  *{expected_name}\n", digest.to_uppercase()),
        )
        .unwrap();
        verify_sha256(&archive, &checksum, expected_name).unwrap();

        // bare digest without filename also parses cleanly
        assert_eq!(
            parse_sha256(&format!("{digest}\n"), expected_name).unwrap(),
            digest
        );

        // wrong filename is rejected
        let wrong_name = parse_sha256(&format!("{digest}  other.tar.gz\n"), expected_name);
        assert!(wrong_name.is_err());

        // empty, truncated, or multi-line checksum files are rejected
        for bad in [
            "",
            "   \n",
            "not-a-digest  homebased-v1.0.0-x86_64-unknown-linux-musl.tar.gz",
            &format!("{digest}\n{digest}\n"),
        ] {
            assert!(parse_sha256(bad, expected_name).is_err(), "{bad:?}");
        }

        // tampered archive fails verification cleanly
        let tampered = dir.path().join("tampered.tar.gz");
        let mut bytes = fs::read(&archive).unwrap();
        bytes[0] ^= 0xff;
        fs::write(&tampered, &bytes).unwrap();
        let err = verify_sha256(&tampered, &checksum, expected_name).unwrap_err();
        assert!(err.to_string().contains("SHA-256 mismatch"), "{err}");

        // end-to-end install refuses a missing `.sha256` asset before extracting or replacing
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::thread;

        let target = target_triple().unwrap();
        let asset_path = format!("/releases/download/v2.0.0/homebased-v2.0.0-{target}.tar.gz");
        let checksum_path = format!("/releases/download/v2.0.0/homebased-v2.0.0-{target}.sha256");
        let archive_bytes = fs::read(&archive).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");

        let server = thread::spawn(move || {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let path = req.split_whitespace().nth(1).unwrap_or("");
                if path == asset_path {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        archive_bytes.len()
                    );
                    stream.write_all(header.as_bytes()).unwrap();
                    stream.write_all(&archive_bytes).unwrap();
                } else if path == checksum_path {
                    stream
                        .write_all(
                            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .unwrap();
                }
            }
        });

        let dest_dir = dir.path().join("missing-checksum-bin");
        let resolved = plan(&UpdateRequest {
            git: DEFAULT_GIT.into(),
            tag: Some("v2.0.0".into()),
            dest_dir: Some(dest_dir.clone()),
            base_url: Some(base),
        })
        .unwrap();
        let err = super::install(&resolved).unwrap_err();
        server.join().unwrap();
        assert_eq!(err.code(), "file_not_found", "{err}");
        assert!(!resolved.dest.exists());
    }

    fn write_tar_gz(dest: &Path, files: &[(&str, &[u8], u32)]) {
        let file = fs::File::create(dest).unwrap();
        let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::fast());
        let mut builder = tar::Builder::new(encoder);
        for (name, bytes, mode) in files {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(*mode);
            header.set_cksum();
            builder.append_data(&mut header, *name, *bytes).unwrap();
        }
        builder.into_inner().unwrap().finish().unwrap();
    }

    fn write_raw_tar_gz(dest: &Path, raw_path: &[u8], entry_type: tar::EntryType, content: &[u8]) {
        let file = fs::File::create(dest).unwrap();
        let mut encoder = flate2::write::GzEncoder::new(file, flate2::Compression::fast());
        let mut header = tar::Header::new_gnu();
        header.as_gnu_mut().unwrap().name[..raw_path.len()].copy_from_slice(raw_path);
        header.set_entry_type(entry_type);
        header.set_size(content.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        let mut data = Vec::new();
        data.extend_from_slice(header.as_bytes());
        data.extend_from_slice(content);
        let pad = (512 - (content.len() % 512)) % 512;
        data.resize(data.len() + pad, 0);
        std::io::Write::write_all(&mut encoder, &data).unwrap();
        std::io::Write::write_all(&mut encoder, &[0u8; 1024]).unwrap();
        encoder.finish().unwrap();
    }
}
