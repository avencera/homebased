use std::fs::{self, DirBuilder};
use std::io;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

use nix::sys::statvfs::statvfs;
use nix::unistd::Uid;
use uuid::Uuid;

use super::{Failure, Result};
use crate::desktop::policy::Storage;

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct Stamp {
    device: u64,
    inode: u64,
    seconds: i64,
    nanos: i64,
}

impl Stamp {
    fn read(path: &Path) -> io::Result<Self> {
        let meta = fs::symlink_metadata(path)?;
        Ok(Self {
            device: meta.dev(),
            inode: meta.ino(),
            seconds: meta.ctime(),
            nanos: meta.ctime_nsec(),
        })
    }

    fn unlink(self, path: &Path) -> Result<()> {
        match Self::read(path) {
            Ok(current) if current == self => fs::remove_file(path)?,
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(Failure::Storage),
            _ => {}
        }
        Ok(())
    }
}

// SIGKILL leaves Xvfb's two public entries behind. A reused number alone
// never authorizes removal, even when the replacement has the same UID
#[derive(serde::Serialize, serde::Deserialize)]
struct Display {
    number: u16,
    lock: Stamp,
    socket: Stamp,
}

pub(super) fn record_display(id: Uuid, number: u16, pid: u32) -> Result<()> {
    let lock = PathBuf::from(format!("/tmp/.X{number}-lock"));
    if fs::read_to_string(&lock)?.trim() != pid.to_string() {
        return Err(Failure::Display);
    }
    let receipt = Display {
        number,
        lock: Stamp::read(&lock)?,
        socket: Stamp::read(&super::screen::socket(number))?,
    };
    let temp = runtime(id).join("display.new");
    fs::write(
        &temp,
        serde_json::to_vec(&receipt).map_err(|_| Failure::Display)?,
    )?;
    fs::rename(temp, runtime(id).join("display"))?;
    Ok(())
}

pub(super) fn clear_display(id: Uuid) -> Result<()> {
    let path = runtime(id).join("display");
    if path.try_exists()? {
        private(&runtime(id))?;
        let display: Display =
            serde_json::from_slice(&fs::read(path)?).map_err(|_| Failure::Display)?;
        let lock = PathBuf::from(format!("/tmp/.X{}-lock", display.number));
        display
            .socket
            .unlink(&super::screen::socket(display.number))?;
        display.lock.unlink(&lock)?;
    }
    Ok(())
}

pub(super) fn runtime(id: Uuid) -> PathBuf {
    PathBuf::from(format!("/run/user/{}/hb-{id}", Uid::effective()))
}

pub(super) fn scratch(id: Uuid) -> PathBuf {
    PathBuf::from(format!("/build/tmp/hb-{id}"))
}

fn mount_matches(info: &str, device: &str, root: &str) -> bool {
    let mut mounts = info.lines().filter_map(|line| {
        let (left, right) = line.split_once(" - ")?;
        let mut fields = left.split_whitespace().skip(2);
        let (dev, subdir, mount) = (fields.next()?, fields.next()?, fields.next()?);
        (mount == "/build").then_some((dev, subdir, right.split_whitespace().next()?))
    });
    mounts.next() == Some((device, root, "xfs")) && mounts.next().is_none()
}

impl Storage {
    pub(super) fn mounted(&self) -> Result<()> {
        let verify = || -> io::Result<bool> {
            let disk = fs::canonicalize(&self.disk)?;
            let partition = fs::canonicalize(format!("{}-part1", self.disk))?;
            let meta = partition.metadata()?;
            let block = |p: &Path| -> io::Result<PathBuf> {
                let dev = p.metadata()?.rdev();
                fs::canonicalize(format!(
                    "/sys/dev/block/{}:{}",
                    libc::major(dev),
                    libc::minor(dev)
                ))
            };
            let sys = block(&partition)?;
            let dev = format!("{}:{}", libc::major(meta.rdev()), libc::minor(meta.rdev()));
            let build = fs::symlink_metadata("/build")?;
            let tmp = fs::symlink_metadata("/build/tmp")?;
            Ok(meta.file_type().is_block_device()
                && disk.metadata()?.file_type().is_block_device()
                && sys.parent() == Some(block(&disk)?.as_path())
                && fs::read_to_string(sys.join("partition"))?.trim() == "1"
                && fs::canonicalize(format!("/dev/disk/by-label/{}", self.label))? == partition
                && tmp.is_dir()
                && tmp.dev() == build.dev()
                && build.is_dir()
                && build.dev() == meta.rdev()
                && mount_matches(
                    &fs::read_to_string("/proc/self/mountinfo")?,
                    &dev,
                    &self.root,
                ))
        };
        if verify().unwrap_or(false) {
            Ok(())
        } else {
            Err(Failure::Storage)
        }
    }

    pub(super) fn space(&self) -> Result<()> {
        self.mounted()?;
        let stat = statvfs("/build").map_err(|_| Failure::Storage)?;
        if stat.blocks_available().saturating_mul(stat.fragment_size()) < 512 << 20
            || stat.files_available() < 1024
        {
            return Err(Failure::Space);
        }
        Ok(())
    }
}

pub(super) fn private(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_dir() || meta.uid() != Uid::effective().as_raw() || meta.mode() & 0o777 != 0o700 {
        return Err(Failure::Storage);
    }
    Ok(())
}

pub(super) fn create(path: &Path) -> Result<()> {
    DirBuilder::new().mode(0o700).create(path)?;
    private(path)
}

pub(super) fn remove(path: &Path) -> Result<()> {
    if path.try_exists()? {
        private(path)?;
        fs::remove_dir_all(path)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_preserves_a_replacement_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        fs::write(&path, "first").unwrap();
        let first = Stamp::read(&path).unwrap();
        fs::rename(&path, dir.path().join("old")).unwrap();
        fs::write(&path, "replacement").unwrap();
        first.unlink(&path).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "replacement");
        Stamp::read(&path).unwrap().unlink(&path).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn require_exact_device_root_type_and_mountpoint() {
        let row = "42 1 8:1 /scratch /build rw - xfs /dev/sda1 rw";
        assert!(mount_matches(row, "8:1", "/scratch"));
        for bad in ["8:2", "8:10"] {
            assert!(!mount_matches(row, bad, "/scratch"));
        }
        for bad in [
            row.replace("xfs", "ext4"),
            row.replace("/build", "/build/a"),
            format!("{row}\n{row}"),
        ] {
            assert!(!mount_matches(&bad, "8:1", "/scratch"));
        }
        assert!(!mount_matches(row, "8:1", "/"));
    }
}
