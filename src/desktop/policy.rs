use serde::{Deserialize, Serialize};

use crate::memory::MemPeak;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawPolicy {
    schema: u8,
    t3: bool,
    mount: String,
    disk_by_id: String,
    label: String,
    fsroot: String,
    capacity: u8,
    width: u16,
    height: u16,
    depth: u8,
    memory_high_mib: u64,
    memory_max_mib: u64,
    cpu_quota_percent: u16,
    tasks_max: u16,
    oom_score_adj: u16,
    warn_seconds: u32,
    idle_seconds: u32,
    lifetime_seconds: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawPolicy", into = "RawPolicy")]
pub(crate) struct Policy {
    pub(super) t3: bool,
    pub(super) storage: Storage,
    pub(super) capacity: u8,
    pub(super) high: MemPeak,
    pub(super) max: MemPeak,
    pub(super) score: u16,
    pub(super) warn: u32,
    pub(super) idle: u32,
    pub(super) lifetime: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Storage {
    pub disk: String,
    pub label: String,
    pub root: String,
}

pub(super) const WIDTH: u16 = 1600;
pub(super) const HEIGHT: u16 = 900;
pub(super) const DEPTH: u8 = 24;
pub(super) const CPU: u16 = 200;
pub(super) const TASKS: u16 = 512;

impl RawPolicy {
    pub(crate) fn parse(self, bar: u64) -> Result<Policy, String> {
        if !cfg!(target_os = "linux") {
            return Err("desktop needs Linux".into());
        }
        let policy = Policy::try_from(self)?;
        if u64::from(policy.capacity) * policy.max.bytes() > bar {
            return Err("desktop pool exceeds memory.bar_gib".into());
        }
        Ok(policy)
    }
}

impl TryFrom<RawPolicy> for Policy {
    type Error = String;

    fn try_from(raw: RawPolicy) -> Result<Self, String> {
        if raw.schema != 1
            || (raw.width, raw.height, raw.depth) != (WIDTH, HEIGHT, DEPTH)
            || (raw.cpu_quota_percent, raw.tasks_max) != (CPU, TASKS)
            || !(301..=1000).contains(&raw.oom_score_adj)
        {
            return Err("unsupported desktop schema, screen or service limits".into());
        }
        if !(1..=2).contains(&raw.capacity)
            || raw.memory_high_mib >= raw.memory_max_mib
            || raw.memory_max_mib > 3072
        {
            return Err("invalid desktop capacity or memory limits".into());
        }
        if ![raw.warn_seconds, raw.idle_seconds, raw.lifetime_seconds]
            .into_iter()
            .all(|s| s > 0 && s.is_multiple_of(60))
            || raw.warn_seconds >= raw.idle_seconds
            || raw.idle_seconds > raw.lifetime_seconds
            || raw.lifetime_seconds > 8 * 3600
        {
            return Err("invalid desktop expiry times".into());
        }
        let safe = |s: &str, extra: &str| {
            !matches!(s, "" | "." | "..")
                && s.chars()
                    .all(|c| c.is_ascii_alphanumeric() || extra.contains(c))
        };
        if raw.mount != "/build"
            || !raw
                .disk_by_id
                .strip_prefix("/dev/disk/by-id/")
                .is_some_and(|name| {
                    safe(name, "_-.:")
                        && !name.contains("..")
                        && !name.contains("-part")
                        && !name.contains("REPLACE_WITH")
                })
            || raw.label.len() > 12
            || !safe(&raw.label, "-_")
            || raw.fsroot.len() > 255
            || (raw.fsroot != "/"
                && !raw
                    .fsroot
                    .strip_prefix('/')
                    .is_some_and(|p| p.split('/').all(|s| safe(s, "._+-"))))
        {
            return Err("invalid desktop build disk, label or filesystem root".into());
        }
        Ok(Self {
            t3: raw.t3,
            storage: Storage {
                disk: raw.disk_by_id,
                label: raw.label,
                root: raw.fsroot,
            },
            capacity: raw.capacity,
            high: MemPeak::from_mib(raw.memory_high_mib)?,
            max: MemPeak::from_mib(raw.memory_max_mib)?,
            score: raw.oom_score_adj,
            warn: raw.warn_seconds,
            idle: raw.idle_seconds,
            lifetime: raw.lifetime_seconds,
        })
    }
}

impl From<Policy> for RawPolicy {
    fn from(p: Policy) -> Self {
        Self {
            schema: 1,
            t3: p.t3,
            mount: "/build".into(),
            disk_by_id: p.storage.disk,
            label: p.storage.label,
            fsroot: p.storage.root,
            capacity: p.capacity,
            width: WIDTH,
            height: HEIGHT,
            depth: DEPTH,
            memory_high_mib: p.high.mib(),
            memory_max_mib: p.max.mib(),
            cpu_quota_percent: CPU,
            tasks_max: TASKS,
            oom_score_adj: p.score,
            warn_seconds: p.warn,
            idle_seconds: p.idle,
            lifetime_seconds: p.lifetime,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    const FIXTURE: &str = include_str!("../../tests/fixtures/homebased-desktop.toml");

    #[test]
    fn consumes_hostctl_table_only_when_complete_and_within_budget() {
        assert!(Config::parse("").unwrap().desktop.is_none());
        let parse = |gib| Config::parse(&format!("[memory]\nbar_gib={gib}\n{FIXTURE}"));
        if cfg!(target_os = "linux") {
            let policy = parse(6).unwrap().desktop.unwrap();
            assert_eq!(policy.capacity, 2);
            assert_eq!(policy.max.bytes(), 3 << 30);
            assert_eq!(policy.storage.root, "/");
            assert!(
                Config::parse(&FIXTURE.replace("fsroot = \"/\"", "fsroot = \"/scratch\"")).is_ok()
            );
        } else {
            assert!(parse(6).is_err());
        }
        assert!(parse(5).is_err());
        for line in FIXTURE.lines().skip(1) {
            assert!(Config::parse(&FIXTURE.replace(line, "")).is_err(), "{line}");
        }
        assert!(Config::parse(&format!("{FIXTURE}\nenabled = true")).is_err());
        for (from, to) in [
            ("schema = 1", "schema = 2"),
            ("false", "1"),
            ("1600", "1601"),
            ("900", "901"),
            ("24", "32"),
            ("2048", "3072"),
            ("3072", "3073"),
            ("200", "199"),
            ("512", "511"),
            ("400", "300"),
            ("1500", "1501"),
            ("1500", "1800"),
            ("28800", "28860"),
            ("capacity = 2", "capacity = 3"),
            ("nvme-test", "nvme-test-part1"),
            ("nvme-test", "REPLACE_WITHDISK"),
            ("test-build", "invalid/label"),
            ("/build", "/other"),
            ("fsroot = \"/\"", "fsroot = \"/../\""),
        ] {
            assert!(Config::parse(&FIXTURE.replace(from, to)).is_err(), "{from}");
        }
    }
}
