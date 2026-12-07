//! Process table access on Linux through `/proc` and pidfds

use std::fs::{self, File};
use std::io::{self, Read as _};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::OnceLock;

use nix::errno::Errno;
use nix::sys::signal::Signal;
use nix::unistd::Pid;

use super::{Environment, ProcessIdentity, ProcessInfo, ProcessName, ProcessStartTime, Read};

/// A pidfd pins the process, so a signal sent through it cannot reach a later
/// process that reused the PID
pub(crate) type SignalHandle = OwnedFd;

/// Every PID under `/proc`
pub(super) fn list_pids() -> io::Result<Vec<Pid>> {
    let mut pids = Vec::new();
    for entry in fs::read_dir("/proc")? {
        let entry = entry?;
        if let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<i32>().ok())
            .filter(|pid| *pid > 0)
        {
            pids.push(Pid::from_raw(pid));
        }
    }
    Ok(pids)
}

/// Whether this kernel exposes `/proc/<pid>/task/<tid>/children`
fn supports_proc_children() -> bool {
    static SUPPORTED: OnceLock<bool> = OnceLock::new();
    *SUPPORTED.get_or_init(|| {
        let pid = Pid::this();
        Path::new(&format!("/proc/{pid}/task/{pid}/children")).exists()
    })
}

/// Direct child PIDs of every thread of `pid` from `/proc/<pid>/task/<tid>/children`
///
/// Returns `Ok(None)` when the kernel lacks `CONFIG_PROC_CHILDREN` so the
/// caller can fall back to listing `/proc`
pub(super) fn direct_children(pid: Pid) -> io::Result<Option<Vec<Pid>>> {
    if !supports_proc_children() {
        return Ok(None);
    }
    let threads = match fs::read_dir(format!("/proc/{pid}/task")) {
        Ok(threads) => threads,
        Err(error)
            if matches!(
                error.raw_os_error().map(Errno::from_raw),
                Some(Errno::ENOENT | Errno::ESRCH)
            ) =>
        {
            return Ok(Some(Vec::new()));
        }
        Err(error) => return Err(error),
    };
    let mut children = Vec::new();
    // pre-size the read buffer so `/proc/<pid>/task/<tid>/children` fits in a
    // single `read()` syscall under one kernel `tasklist_lock` instead of
    // Rust's default 32-byte probe chunks for zero-length procfs files
    let mut buf = Vec::with_capacity(8192);
    for entry in threads {
        let Ok(entry) = entry else {
            continue;
        };
        let Ok(mut file) = File::open(entry.path().join("children")) else {
            continue;
        };
        buf.clear();
        if file.read_to_end(&mut buf).is_err() {
            continue;
        }
        let Ok(list) = std::str::from_utf8(&buf) else {
            continue;
        };
        for raw in list.split_whitespace() {
            if let Ok(child) = raw.parse::<i32>()
                && child > 0
            {
                children.push(Pid::from_raw(child));
            }
        }
    }
    Ok(Some(children))
}

/// NUL-separated argv of a live process from `/proc/<pid>/cmdline`
pub(super) fn command_args(pid: Pid) -> Option<Vec<Vec<u8>>> {
    let raw = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    if raw.is_empty() {
        return None;
    }
    Some(
        raw.split(|byte| *byte == 0)
            .filter(|arg| !arg.is_empty())
            .map(<[u8]>::to_vec)
            .collect(),
    )
}

/// Name, start time, parent, group, and state from `/proc/<pid>/stat`, owner from `/proc/<pid>`
pub(super) fn process_info(pid: Pid) -> Read<ProcessInfo> {
    let directory = format!("/proc/{pid}");
    let stat = match fs::read_to_string(format!("{directory}/stat")) {
        Ok(stat) => stat,
        Err(error) => return read_error(&error),
    };
    let uid = match fs::metadata(&directory) {
        Ok(metadata) => metadata.uid(),
        Err(error) => return read_error(&error),
    };
    let Some(stat) = parse_stat(&stat) else {
        return Read::Refused(Errno::EBADMSG);
    };
    // an unreaped zombie keeps its stat entry, so report its exit with the
    // identity it ran under, as the macOS reader does
    if matches!(stat.state, 'Z' | 'X') {
        return Read::Exited(ProcessIdentity {
            pid,
            start: ProcessStartTime(stat.start),
        });
    }
    Read::Found(ProcessInfo {
        start: ProcessStartTime(stat.start),
        ppid: Pid::from_raw(stat.ppid),
        pgid: Pid::from_raw(stat.pgid),
        uid,
        name: ProcessName::new(stat.name.as_bytes()),
    })
}

/// The executable a live process runs, or `None` when the read fails
///
/// The kernel appends ` (deleted)` once the file is replaced, as an update does,
/// so the suffix is dropped to compare against the path that now holds it
pub(super) fn executable_path(pid: Pid) -> Option<PathBuf> {
    let path = fs::read_link(format!("/proc/{pid}/exe")).ok()?;
    let bytes = path.as_os_str().as_bytes();
    Some(match bytes.strip_suffix(b" (deleted)") {
        Some(original) => Path::new(std::ffi::OsStr::from_bytes(original)).to_path_buf(),
        None => path,
    })
}

/// The fields of `/proc/<pid>/stat` that cleanup reads
#[derive(Debug, PartialEq, Eq)]
struct Stat<'a> {
    /// Command name (field 2)
    name: &'a str,
    /// State (field 3)
    state: char,
    /// Parent (field 4)
    ppid: i32,
    /// Process group (field 5)
    pgid: i32,
    /// Start time in clock ticks since boot (field 22)
    start: u64,
}

/// The command name in field 2 may hold spaces and parentheses, so it runs
/// from the first `(` to the last `)`, and later fields are counted from there
fn parse_stat(stat: &str) -> Option<Stat<'_>> {
    let name_start = stat.find('(')? + 1;
    let name_end = stat.rfind(')')?;
    let name = stat.get(name_start..name_end)?;
    let fields: Vec<&str> = stat[name_end + 1..].split_whitespace().collect();
    Some(Stat {
        name,
        state: fields.first()?.chars().next()?,
        ppid: fields.get(1)?.parse().ok()?,
        pgid: fields.get(2)?.parse().ok()?,
        start: fields.get(19)?.parse().ok()?,
    })
}

fn read_error<T>(error: &io::Error) -> Read<T> {
    match error.raw_os_error().map(Errno::from_raw) {
        Some(Errno::ENOENT | Errno::ESRCH) => Read::Gone,
        Some(errno) => Read::Refused(errno),
        None => Read::Refused(Errno::EIO),
    }
}

/// Reads `/proc/<pid>/environ`; kernel threads and zombies have an empty one
pub(crate) struct EnvironmentReader;

impl EnvironmentReader {
    pub(super) fn new() -> io::Result<Self> {
        Ok(Self)
    }

    pub(super) fn read(&mut self, pid: Pid) -> Read<Environment> {
        match fs::read(format!("/proc/{pid}/environ")) {
            Ok(block) => Read::Found(Environment::from_block(block)),
            Err(error) => read_error(&error),
        }
    }
}

pub(super) fn pin(pid: Pid) -> Read<SignalHandle> {
    // SAFETY: pidfd_open takes a PID and flags and returns a new descriptor or -1
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid.as_raw(), 0) };
    if fd < 0 {
        return match Errno::last() {
            Errno::ESRCH => Read::Gone,
            errno => Read::Refused(errno),
        };
    }
    let Ok(fd) = i32::try_from(fd) else {
        return Read::Refused(Errno::EBADF);
    };
    // SAFETY: the kernel just returned this descriptor, and nothing else owns it
    Read::Found(unsafe { OwnedFd::from_raw_fd(fd) })
}

pub(super) fn send(pidfd: &SignalHandle, signal: Signal) -> Result<(), Errno> {
    // SAFETY: pidfd_send_signal takes an open pidfd, a signal number, no
    // siginfo, and no flags
    let status = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            signal as libc::c_int,
            ptr::null::<libc::siginfo_t>(),
            0,
        )
    };
    if status < 0 {
        return Err(Errno::last());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Stat, parse_stat};

    #[test]
    fn stat_fields_count_from_the_last_parenthesis() {
        let stat = "4242 (odd ) name) S 1 4240 4240 0 -1 4194560 120 0 0 0 1 2 0 0 20 0 1 0 987654 1000 200";
        assert_eq!(
            parse_stat(stat),
            Some(Stat {
                name: "odd ) name",
                state: 'S',
                ppid: 1,
                pgid: 4240,
                start: 987_654,
            })
        );
        assert_eq!(parse_stat("4242 (short) S 1"), None);
    }
}
