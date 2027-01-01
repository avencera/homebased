//! Transient service discovery and authenticated helper channel

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::desktop::view;
use nix::unistd::Uid;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::process::Command as Process;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use super::{Command, Failure, Output, Policy, Result, storage};
use crate::desktop::policy::{CPU, TASKS};
use crate::machine::MachineId;

#[derive(Serialize, Deserialize)]
pub(super) struct Setup {
    pub machine: MachineId,
    pub secret: [u8; 32],
    pub project: PathBuf,
    pub policy: Policy,
}

fn prefix(machine: MachineId) -> String {
    format!("homebased-desktop-{machine}-")
}

pub(super) fn name(machine: MachineId, id: Uuid) -> String {
    format!("{}{id}.service", prefix(machine))
}

async fn checked(process: &mut Process) -> Result<String> {
    let output = timeout(Duration::from_secs(6), process.kill_on_drop(true).output())
        .await
        .map_err(|_| Failure::Timeout)?
        .map_err(|_| Failure::Unit)?;
    if !output.status.success() {
        return Err(Failure::Unit);
    }
    String::from_utf8(output.stdout).map_err(|_| Failure::Unit)
}

fn ctl() -> Process {
    let mut ctl = Process::new("/usr/bin/systemctl");
    ctl.args(["--user", "--no-pager", "--no-legend", "--plain"]);
    ctl
}

pub(super) async fn list(machine: MachineId) -> Result<Vec<Uuid>> {
    let prefix = prefix(machine);
    let units = checked(ctl().args(["list-units", "--all", &format!("{prefix}*.service")])).await?;
    Ok(units
        .lines()
        .filter_map(|line| {
            let unit = line.split_whitespace().next()?;
            let id = unit
                .strip_prefix(&prefix)?
                .strip_suffix(".service")?
                .parse()
                .ok()?;
            (unit == name(machine, id)).then_some(id)
        })
        .collect())
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Service {
    pub pid: u32,
    pub secret: [u8; 32],
    pub group: PathBuf,
}

impl Service {
    pub(super) async fn connect(&self, id: Uuid, command: Command) -> Result<UnixStream> {
        let mut socket = UnixStream::connect(storage::runtime(id).join("control"))
            .await
            .map_err(|_| Failure::Helper)?;
        let peer = socket.peer_cred().map_err(|_| Failure::Helper)?;
        if peer.uid() != Uid::effective().as_raw() || peer.pid() != i32::try_from(self.pid).ok() {
            return Err(Failure::Helper);
        }
        socket
            .write_all(&self.secret)
            .await
            .map_err(|_| Failure::Helper)?;
        view::write(&mut socket, &command)
            .await
            .map_err(|_| Failure::Helper)?;
        Ok(socket)
    }

    pub(super) async fn send(&self, id: Uuid, command: Command) -> Result<Output> {
        let exchange = async {
            let mut socket = self.connect(id, command).await?;
            view::read::<Result<Output>>(&mut socket, 8 << 20)
                .await
                .map_err(|_| Failure::Helper)?
        };
        timeout(Duration::from_secs(10), exchange)
            .await
            .map_err(|_| Failure::Timeout)?
    }

    pub(super) async fn inspect(unit: &str, policy: &Policy, secret: [u8; 32]) -> Result<Self> {
        let output = checked(ctl().args([
            "show",
            unit,
            "-p",
            "MainPID,ControlGroup,ActiveState,Transient",
        ]))
        .await?;
        let property = |key: &str| {
            output
                .lines()
                .find_map(|l| l.strip_prefix(key))
                .ok_or(Failure::Unit)
        };
        if property("ActiveState=")? != "active" || property("Transient=")? != "yes" {
            return Err(Failure::Unit);
        }
        let pid = property("MainPID=")?
            .parse::<u32>()
            .map_err(|_| Failure::Unit)?;
        let path = property("ControlGroup=")?;
        if pid == 0
            || !path.ends_with(&format!("/{unit}"))
            || fs::read_to_string(format!("/proc/{pid}/cgroup"))?.trim() != format!("0::{path}")
        {
            return Err(Failure::Unit);
        }
        let group = Path::new("/sys/fs/cgroup").join(path.trim_start_matches('/'));
        let value = |file: &str| fs::read_to_string(group.join(file)).map_err(|_| Failure::Limits);
        let cpu = value("cpu.max")?;
        let mut quota = cpu
            .split_whitespace()
            .map(|s| s.parse::<u64>().map_err(|_| Failure::Limits));
        let (limit, period) = (
            quota.next().ok_or(Failure::Limits)??,
            quota.next().ok_or(Failure::Limits)??,
        );
        if limit * 100 != period * u64::from(CPU)
            || value("memory.high")?.trim() != policy.high.bytes().to_string()
            || value("memory.max")?.trim() != policy.max.bytes().to_string()
            || value("pids.max")?.trim() != TASKS.to_string()
            || fs::read_to_string(format!("/proc/{pid}/oom_score_adj"))?.trim()
                != policy.score.to_string()
        {
            return Err(Failure::Limits);
        }
        Ok(Self { pid, group, secret })
    }

    pub(super) async fn probe(&self, id: Uuid) -> Result<super::Access> {
        self.snapshot(id).await.map(|(access, _)| access)
    }

    pub(super) async fn snapshot(&self, id: Uuid) -> Result<(super::Access, bool)> {
        match self.send(id, Command::Probe).await? {
            Output::Live {
                id: actual,
                access,
                occupied,
            } if actual == id => Ok((access, occupied)),
            _ => Err(Failure::Helper),
        }
    }
}

pub(super) async fn start(id: Uuid, setup: Setup) -> Result<(Service, super::Access)> {
    let policy = &setup.policy;
    let unit = name(setup.machine, id);
    policy.storage.space()?;
    let runtime = storage::runtime(id);
    storage::create(&runtime)?;
    storage::create(&storage::scratch(id))?;
    fs::write(
        runtime.join("setup"),
        serde_json::to_vec(&setup).map_err(|_| Failure::Journal)?,
    )?;
    let launch = async {
        checked(
            Process::new("/usr/bin/systemd-run")
                .args([
                    "--user",
                    "--collect",
                    "--quiet",
                    "--service-type=exec",
                    "--unit",
                    &unit,
                    "-p",
                    "KillMode=control-group",
                    "-p",
                    "OOMPolicy=kill",
                    "-p",
                    "TimeoutStopSec=3",
                    "-p",
                    "UMask=0077",
                    "-p",
                    "StandardOutput=null",
                    "-p",
                    "StandardError=null",
                    "-p",
                    &format!("MemoryHigh={}", policy.high.bytes()),
                    "-p",
                    &format!("MemoryMax={}", policy.max.bytes()),
                    "-p",
                    &format!("CPUQuota={CPU}%"),
                    "-p",
                    &format!("TasksMax={TASKS}"),
                    "-p",
                    &format!("OOMScoreAdjust={}", policy.score),
                    "-p",
                    &format!("RuntimeMaxSec={}", policy.lifetime),
                ])
                .arg(std::env::current_exe()?)
                .arg("desktop-helper")
                .arg(id.to_string()),
        )
        .await?;
        let service = Service::inspect(&unit, policy, setup.secret).await?;
        loop {
            if runtime.join("control").exists() {
                let access = service.probe(id).await?;
                return Ok((service, access));
            }
            if runtime.join("failed").exists() || !service.group.exists() {
                return Err(Failure::Helper);
            }
            sleep(Duration::from_millis(50)).await;
        }
    };
    match timeout(Duration::from_secs(15), launch).await {
        Ok(Ok(ready)) => Ok(ready),
        Ok(Err(error)) => Err(start_error(&runtime, error)),
        Err(_) => Err(start_error(&runtime, Failure::Timeout)),
    }
}

fn start_error(runtime: &Path, error: Failure) -> Failure {
    if matches!(error, Failure::Helper | Failure::Timeout)
        || (error == Failure::Unit && runtime.join("failed").exists())
    {
        return fs::read(runtime.join("step"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or(error);
    }
    error
}

pub(super) async fn stop(machine: MachineId, id: Uuid, known: Option<&Service>) -> Result<()> {
    let unit = name(machine, id);
    let info = match checked(ctl().args(["show", &unit, "-p", "LoadState,Transient,ControlGroup"]))
        .await
    {
        Ok(info) if info.lines().any(|l| l == "LoadState=not-found") => None,
        Ok(info) => Some(info),
        Err(_) if !list(machine).await?.contains(&id) => None,
        Err(error) => return Err(error),
    };
    if let Some(info) = info {
        if !info.lines().any(|l| l == "Transient=yes") {
            return Err(Failure::Unit);
        }
        let group = info
            .lines()
            .find_map(|line| line.strip_prefix("ControlGroup="))
            .filter(|p| !p.is_empty())
            .map(|p| PathBuf::from(format!("/sys/fs/cgroup{p}")));
        if let Err(error) = checked(ctl().args(["stop", &unit])).await
            && list(machine).await?.contains(&id)
        {
            return Err(error);
        }
        if let Some(group) = group {
            empty(&group).await?;
        }
    }
    if let Some(service) = known {
        empty(&service.group).await?;
    }
    Ok(())
}

async fn empty(group: &Path) -> Result<()> {
    timeout(Duration::from_secs(3), async {
        loop {
            match empty_now(group) {
                Err(Failure::Stopping) => sleep(Duration::from_millis(50)).await,
                other => return other,
            }
        }
    })
    .await
    .map_err(|_| Failure::Stopping)?
}

fn empty_now(group: &Path) -> Result<()> {
    match fs::read_to_string(group.join("cgroup.events")) {
        Ok(data) if data.lines().any(|line| line == "populated 0") => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && !group.try_exists()? => Ok(()),
        _ => Err(Failure::Stopping),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wait_for_empty_group_and_preserve_daemon_failure() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        fs::write(path.join("step"), br#""display""#).unwrap();
        assert_eq!(start_error(path, Failure::Limits), Failure::Limits);
        assert_eq!(start_error(path, Failure::Timeout), Failure::Display);
        let events = path.join("cgroup.events");
        fs::write(&events, "populated 1").unwrap();
        assert_eq!(empty_now(path), Err(Failure::Stopping));
        let (result, ()) = tokio::join!(empty(path), async {
            sleep(Duration::from_millis(5)).await;
            fs::write(events, "populated 0").unwrap();
        });
        assert_eq!(result, Ok(()));
    }
}
