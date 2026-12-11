//! `config.toml`: declarative machine and fleet settings
//!
//! The file is the source of truth for managed peers. Machine UUIDs, the
//! discovery cache, and runtime state stay in the state directory. The file is
//! optional at its default path; a path chosen with `--config` or
//! `HOMEBASED_CONFIG` must exist, because a managed installation that points at
//! a missing file is misconfigured

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::daemon::web::DEFAULT_PORT;
use crate::error::AppError;
use crate::fleet::address::{DashboardUrl, MachineAddress};
use crate::machine::{MachineName, host_machine_name};
use crate::notify::{Notify, NtfyConfig, NtfyTopic};
use crate::power::{SleepPolicy, WaitingTasks};
use crate::queue::stall::{AlertMachine, AlertThread};
use crate::service::standing::{StandingName, StandingSpec};

/// Environment variable that selects the config file
pub const CONFIG_ENV: &str = "HOMEBASED_CONFIG";

/// Which config file to read and how it was chosen
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "source", content = "path", rename_all = "snake_case")]
pub enum ConfigLocation {
    /// `--config` or `HOMEBASED_CONFIG`. Must exist
    Explicit(PathBuf),
    /// `~/.config/homebased/config.toml`. Optional
    Default(PathBuf),
}

impl ConfigLocation {
    /// Resolve from the CLI value, which clap already fills from
    /// `HOMEBASED_CONFIG`, or fall back to `$HOME/.config/homebased/config.toml`
    pub fn resolve(explicit: Option<PathBuf>) -> Result<Self, AppError> {
        if let Some(path) = explicit.filter(|path| !path.as_os_str().is_empty()) {
            return Ok(Self::Explicit(path));
        }
        let home = std::env::var_os("HOME")
            .filter(|home| !home.is_empty())
            .ok_or_else(|| AppError::Internal {
                message: "HOME is unset".into(),
            })?;
        Ok(Self::Default(
            PathBuf::from(home).join(".config/homebased/config.toml"),
        ))
    }

    /// File path
    #[must_use]
    pub fn path(&self) -> &Path {
        match self {
            Self::Explicit(path) | Self::Default(path) => path,
        }
    }

    /// Read and validate the file
    pub fn load(&self) -> Result<Config, AppError> {
        let text = match fs::read_to_string(self.path()) {
            Ok(text) => text,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return match self {
                    Self::Default(_) => Ok(Config::default()),
                    Self::Explicit(path) => Err(AppError::ConfigInvalid {
                        path: path.clone(),
                        message: "file not found".into(),
                    }),
                };
            }
            Err(err) => {
                return Err(AppError::ConfigInvalid {
                    path: self.path().to_path_buf(),
                    message: err.to_string(),
                });
            }
        };
        Config::parse(&text).map_err(|message| AppError::ConfigInvalid {
            path: self.path().to_path_buf(),
            message,
        })
    }

    /// Validate the selected file for daemon installation and return an
    /// explicit path in absolute form for the installed host unit
    pub fn validated_host_unit_override(&self) -> Result<Option<PathBuf>, AppError> {
        let explicit = match self {
            Self::Explicit(path) => Some(std::path::absolute(path)?),
            Self::Default(_) => None,
        };
        match &explicit {
            Some(path) => Self::Explicit(path.clone()).load()?,
            None => self.load()?,
        };
        Ok(explicit)
    }
}

/// Validated configuration
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Config {
    /// Name from `fleet.machine_name`, when set
    pub machine_name: Option<MachineName>,
    /// Fleet support
    pub fleet: Fleet,
    /// Optional push notification settings
    pub notify: Notify,
    /// Whether the daemon keeps the host awake, from `power.keep_awake`
    pub sleep: SleepPolicy,
    /// When this host takes a task that waited for it, from
    /// `power.waiting_tasks`; `None` leaves it to [`WaitingTasks::effective`]
    pub waiting_tasks: Option<WaitingTasks>,
    /// Notice thresholds for the local resource queue
    pub resource: ResourceConfig,
    /// Dashboard content-origin ports
    pub dashboard: Dashboard,
    /// CI slot admission and checkouts, from `[ci]`
    pub ci: crate::queue::ci::CiConfig,
    /// Host memory admission of work with a declared peak, from `[memory]`
    pub memory: MemoryConfig,
    /// What finished output the daemon prunes, and when, from `[retention]`
    pub retention: crate::retention::RetentionConfig,
    /// How this daemon reaches cloudlease to run pools, from `[pools]`;
    /// `None` when it coordinates no pools
    pub pools: Option<PoolsConfig>,
    /// The pool slot this daemon fills, from `[temporary]`; set only on a
    /// temporary machine, by its boot data
    pub temporary: Option<TemporaryConfig>,
    /// Standing services the daemon keeps running, from `[services.<name>]`
    pub services: BTreeMap<StandingName, StandingSpec>,
}

/// How a pool coordinator reaches cloudlease and how its machines reach it
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PoolsConfig {
    /// Base URL of the cloudlease API
    pub cloudlease_url: String,
    /// File holding the cloudlease client token, read for each call
    pub cloudlease_token_file: PathBuf,
    /// Where temporary machines get the Homebased they install; this
    /// daemon's own release by default
    pub machine_install: crate::pool::boot::MachineInstall,
    /// Time between passes over each pool
    #[serde(with = "humantime_serde")]
    pub reconcile_interval: std::time::Duration,
}

/// The pool slot a temporary machine fills
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TemporaryConfig {
    /// Pool it was created for
    pub pool: crate::pool::PoolName,
    /// Its slot
    pub slot: crate::pool::SlotId,
    /// The coordinator's iroh endpoint
    #[serde(skip)]
    pub hub: crate::fleet::iroh::LinkAddr,
    /// Loopback address where this machine's Fleet reaches the coordinator
    pub link_listen: std::net::SocketAddr,
    /// Single-use token it joins with
    #[serde(skip)]
    pub join_token: crate::pool::JoinToken,
    /// `lease.json` cloudlease wrote at boot
    pub lease_file: PathBuf,
    /// Time between renewal decisions
    #[serde(with = "humantime_serde")]
    pub renew_interval: std::time::Duration,
}

/// Host memory admission settings
///
/// A task or GPU queue job submitted with `mem_peak` starts only while the
/// memory in use plus the room promised to started and earlier waiting items
/// plus its peak stays at or under `bar`
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MemoryConfig {
    /// The bar in bytes, from `bar_gib`. Default 40 GiB, which leaves 8 GiB
    /// of a 48 GiB `MemoryMax` for work started without a peak
    pub bar: u64,
    /// The cgroup v2 directory whose use, with every `run-*.scope` beside it,
    /// counts; the daemon's own cgroup when unset
    pub cgroup: Option<PathBuf>,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            bar: 40 << 30,
            cgroup: None,
        }
    }
}

/// Dashboard settings: the HTTPS proxy in front of it and the ports of its
/// separate content origin
///
/// The content listener serves raw file bytes on its own port so previewed
/// files cannot read the dashboard's origin. By default the OS picks that
/// port, which an HTTPS proxy cannot be pointed at ahead of time
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Dashboard {
    /// HTTPS URL where a proxy serves this dashboard. Peers advertise it so
    /// an HTTPS dashboard can link to them without a plain-HTTP hop
    pub https_url: Option<DashboardUrl>,
    /// Plain-HTTP port the daemon binds for the content origin. `None` keeps
    /// an OS-chosen port
    pub content_port: Option<u16>,
    /// Port where an HTTPS proxy such as `tailscale serve` fronts
    /// `content_port`. Browsers on an `https:` page use it instead
    pub content_https_port: Option<u16>,
}

/// Resource queue notice and guard settings
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ResourceConfig {
    /// Time to wait before recording a notice for the blocked head
    pub notify_blocked_after: crate::queue::schedule::NoticeThresholds,
    /// GPU idle alert sampling and thresholds; these alerts never stop a job
    pub gpu_idle: crate::queue::gpu_idle::GpuIdleConfig,
    /// The lease guard, which releases a GPU whose run holds no CUDA context
    pub lease_guard: crate::queue::lease_guard::LeaseGuardConfig,
    /// Messages to an orchestrator thread when a GPU sits without a run while
    /// queued jobs could use it; off unless a thread is set
    pub gpu_stall: Option<crate::queue::stall::GpuStallConfig>,
}

/// Whether this machine joins a fleet
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Fleet {
    /// Local tasks only. No cluster routes, discovery, or advertisement
    #[default]
    Disabled,
    /// Cluster routes, discovery, and advertisement are on
    Enabled(FleetSettings),
}

/// Settings that apply only when the fleet is enabled
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FleetSettings {
    /// Automatic discovery providers
    pub discovery: Discovery,
    /// Declared peers, each with its transports in the order to try them.
    /// No HTTP address or endpoint id appears in two entries
    pub machines: Vec<FleetMachine>,
    /// The iroh link, when `[fleet.iroh]` is present
    pub iroh: Option<IrohConfig>,
}

impl FleetSettings {
    /// Endpoint ids this daemon serves the whole Fleet API over the link:
    /// `[fleet.iroh] peers` and the `iroh` id of every declared machine
    #[must_use]
    pub fn link_peers(&self) -> BTreeSet<iroh::EndpointId> {
        let declared = self
            .machines
            .iter()
            .filter_map(|machine| machine.iroh().map(|link| link.id));
        let listed = self.iroh.iter().flat_map(|iroh| iroh.peers.iter().copied());
        declared.chain(listed).collect()
    }
}

/// One `[[fleet.machines]]` entry: the ways to reach one peer, most
/// preferred first
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FleetMachine {
    // never empty, and at most one transport of each kind
    transports: Vec<MachineTransport>,
}

impl FleetMachine {
    /// A peer reached over plain HTTP only, the form older configs use
    #[must_use]
    pub fn http(address: MachineAddress) -> Self {
        Self {
            transports: vec![MachineTransport::Http(address)],
        }
    }

    /// Transports in the order a caller tries them
    #[must_use]
    pub fn transports(&self) -> &[MachineTransport] {
        &self.transports
    }

    /// The HTTP base address, when HTTP is one of the transports
    #[must_use]
    pub fn http_address(&self) -> Option<&MachineAddress> {
        self.transports
            .iter()
            .find_map(|transport| match transport {
                MachineTransport::Http(address) => Some(address),
                MachineTransport::Iroh(_) => None,
            })
    }

    /// Where to dial the peer on the link, when iroh is one of the transports
    #[must_use]
    pub fn iroh(&self) -> Option<&crate::fleet::iroh::LinkAddr> {
        self.transports
            .iter()
            .find_map(|transport| match transport {
                MachineTransport::Iroh(link) => Some(link),
                MachineTransport::Http(_) => None,
            })
    }
}

/// One way to reach a declared peer
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "transport", content = "address", rename_all = "snake_case")]
pub enum MachineTransport {
    /// Plain HTTP to the peer's listener. No authentication
    Http(MachineAddress),
    /// The Fleet link to the peer's iroh endpoint, which authenticates both
    /// ends by endpoint id
    Iroh(crate::fleet::iroh::LinkAddr),
}

/// Transport names `transports` lists
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TransportKind {
    Http,
    Iroh,
}

impl TransportKind {
    /// Its name in `transports`, and the entry key that holds its address
    fn names(self) -> (&'static str, &'static str) {
        match self {
            Self::Http => ("http", "address"),
            Self::Iroh => ("iroh", "iroh"),
        }
    }
}

/// This daemon's iroh endpoint for the Fleet link
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IrohConfig {
    /// Relays the endpoint uses to find its peers, with the private relay
    /// `[fleet.iroh.private_relay]` adds
    #[serde(flatten)]
    pub relays: crate::fleet::iroh::LinkRelays<crate::fleet::iroh::PrivateRelaySource>,
    /// IPv4 UDP port of the endpoint; `0` picks one at each start
    pub port: u16,
    /// Endpoint ids, besides those of `[[fleet.machines]]`, that may use the
    /// whole Fleet API over the link
    pub peers: BTreeSet<iroh::EndpointId>,
}

/// Automatic discovery providers
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Discovery {
    /// DNS-SD over mDNS for `_homebased._tcp.local`
    pub mdns: bool,
    /// Tailscale peer discovery, when enabled
    pub tailscale: Option<TailscaleDiscovery>,
}

/// Tailscale peer discovery settings
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct TailscaleDiscovery {
    /// Homebased port to try on each Tailscale peer. Tailscale does not know
    /// which port a peer's daemon listens on
    pub port: u16,
}

/// Where the effective machine name came from
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MachineNameSource {
    /// `fleet.machine_name`
    Configured,
    /// Derived from the host name
    Hostname,
    /// Neither gave a usable name
    Fallback,
}

impl Config {
    /// Parse and validate TOML text. The error is a human-readable message
    /// with the TOML line and column when the parser has one, but not the
    /// source line, which can hold a secret written where it does not belong
    pub fn parse(text: &str) -> Result<Self, String> {
        let raw: RawConfig = toml::from_str(text).map_err(|err| {
            let message = err.message().trim_end();
            let Some(span) = err.span() else {
                return mask_values(message);
            };
            let before = &text[..span.start.min(text.len())];
            let line = before.matches('\n').count() + 1;
            let column = before
                .rsplit('\n')
                .next()
                .map_or(0, |part| part.chars().count())
                + 1;
            format!("line {line}, column {column}: {}", mask_values(message))
        })?;
        raw.validate()
    }

    /// Effective machine name and its source
    #[must_use]
    pub fn machine_name(&self) -> (MachineName, MachineNameSource) {
        if let Some(name) = &self.machine_name {
            return (name.clone(), MachineNameSource::Configured);
        }
        if let Some(name) = host_machine_name() {
            return (name, MachineNameSource::Hostname);
        }
        (MachineName::fallback(), MachineNameSource::Fallback)
    }

    /// Fleet settings when enabled
    #[must_use]
    pub fn fleet_settings(&self) -> Option<&FleetSettings> {
        match &self.fleet {
            Fleet::Enabled(settings) => Some(settings),
            Fleet::Disabled => None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    #[serde(default)]
    fleet: RawFleet,
    #[serde(default)]
    notify: RawNotify,
    #[serde(default)]
    power: RawPower,
    #[serde(default)]
    resource: RawResource,
    #[serde(default)]
    dashboard: RawDashboard,
    #[serde(default)]
    ci: RawCi,
    #[serde(default)]
    memory: RawMemory,
    #[serde(default)]
    retention: RawRetention,
    #[serde(default)]
    pools: Option<RawPools>,
    #[serde(default)]
    temporary: Option<RawTemporary>,
    #[serde(default)]
    services: BTreeMap<String, RawStandingService>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStandingService {
    command: Vec<String>,
    #[serde(default)]
    cwd: Option<PathBuf>,
    #[serde(default)]
    env: BTreeMap<String, String>,
}

impl RawStandingService {
    fn validate(self, name: &str) -> Result<StandingSpec, String> {
        if self
            .command
            .first()
            .is_none_or(|program| program.trim().is_empty())
        {
            return Err(format!(
                "services.{name}.command must name a program, such as [\"~/.local/bin/cmd\", \"agy\", \"watch\"]"
            ));
        }
        if let Some(key) = self
            .env
            .keys()
            .find(|key| key.is_empty() || key.contains(['=', '\0']))
        {
            return Err(format!(
                "services.{name}.env has an invalid variable name {key:?}"
            ));
        }
        // every service-run worker removes these, so a declared value would
        // never reach the service
        if let Some(key) = self
            .env
            .keys()
            .find(|key| crate::run_env::RUN_MARKER_VARS.contains(&key.as_str()))
        {
            return Err(format!(
                "services.{name}.env cannot set {key}, which homebased sets for its own runs"
            ));
        }
        // the daemon's own working directory is not a stable base
        if let Some(cwd) = &self.cwd {
            let raw = cwd.to_string_lossy();
            if !(cwd.is_absolute() || raw == "~" || raw.starts_with("~/")) {
                return Err(format!(
                    "services.{name}.cwd must be an absolute path or start with ~/, not {raw:?}"
                ));
            }
        }
        Ok(StandingSpec {
            command: self.command,
            cwd: self.cwd,
            env: self.env,
        })
    }
}

fn validate_services(
    raw: BTreeMap<String, RawStandingService>,
) -> Result<BTreeMap<StandingName, StandingSpec>, String> {
    raw.into_iter()
        .map(|(name, service)| {
            let spec = service.validate(&name)?;
            let name = StandingName::parse(&name).map_err(|error| format!("services: {error}"))?;
            Ok((name, spec))
        })
        .collect()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPools {
    cloudlease_url: String,
    cloudlease_token_file: PathBuf,
    #[serde(default)]
    homebased_version: Option<String>,
    #[serde(default)]
    homebased_archive: Option<RawArchive>,
    #[serde(default)]
    reconcile_interval: Option<String>,
    // read only to name the key's new home, since a config left with it
    // must say where it went rather than just that it is unknown
    #[serde(default)]
    private_relay_qad: Option<serde::de::IgnoredAny>,
}

/// A parser message with each value it quotes masked, since a value may be a
/// secret written where it does not belong; the key names of `unknown field`
/// and the like, and the `expected` list from the schema, stay
fn mask_values(message: &str) -> String {
    let (read, expected) = message
        .find("expected")
        .map_or((message, ""), |at| message.split_at(at));
    let mut masked = String::with_capacity(read.len());
    // inside a quote: its closing character, and whether its text stays
    let mut inside: Option<(char, bool)> = None;
    for ch in read.chars() {
        match inside {
            Some((close, keep)) if ch == close => {
                if !keep {
                    masked.push('…');
                }
                masked.push(ch);
                inside = None;
            }
            Some((_, true)) => masked.push(ch),
            Some((_, false)) => {}
            None => {
                let keep = [
                    "unknown field ",
                    "missing field ",
                    "duplicate field ",
                    "duplicate key ",
                ]
                .iter()
                .any(|label| masked.ends_with(label));
                masked.push(ch);
                if ch == '`' || ch == '"' {
                    inside = Some((ch, keep));
                }
            }
        }
    }
    if matches!(inside, Some((_, false))) {
        masked.push('…');
    }
    masked + expected
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawArchive {
    url: String,
    sha256: String,
}

impl RawPools {
    fn validate(self) -> Result<PoolsConfig, String> {
        if self.private_relay_qad.is_some() {
            return Err(
                "pools.private_relay_qad moved to [fleet.iroh.private_relay] pool_qad; move it there, or drop it without a private relay"
                    .into(),
            );
        }
        let url = self.cloudlease_url.trim_end_matches('/').to_owned();
        if !(url.starts_with("https://") || url.starts_with("http://")) {
            return Err(format!(
                "pools.cloudlease_url must be an http or https URL, got {url:?}"
            ));
        }
        if !self.cloudlease_token_file.is_absolute() {
            return Err(format!(
                "pools.cloudlease_token_file must be absolute, got {}",
                self.cloudlease_token_file.display()
            ));
        }
        use crate::pool::boot::MachineInstall;
        let machine_install = match (self.homebased_version, self.homebased_archive) {
            (Some(_), Some(_)) => {
                return Err(
                    "pools.homebased_version and pools.homebased_archive are exclusive".into(),
                );
            }
            (_, Some(archive)) => MachineInstall::archive(&archive.url, &archive.sha256)
                .map_err(|error| format!("pools.homebased_archive: {error}"))?,
            (version, None) => {
                let version = version.unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned());
                MachineInstall::release(&version)
                    .map_err(|error| format!("pools.homebased_version: {error}"))?
            }
        };
        let reconcile_interval = match self.reconcile_interval {
            Some(raw) => positive_duration("pools.reconcile_interval", &raw)?,
            None => std::time::Duration::from_secs(15),
        };
        Ok(PoolsConfig {
            cloudlease_url: url,
            cloudlease_token_file: self.cloudlease_token_file,
            machine_install,
            reconcile_interval,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTemporary {
    pool: crate::pool::PoolName,
    slot: crate::pool::SlotId,
    hub: iroh::EndpointId,
    #[serde(default)]
    hub_relay: Option<iroh::RelayUrl>,
    #[serde(default)]
    hub_addrs: Vec<std::net::SocketAddr>,
    #[serde(default)]
    link_listen: Option<std::net::SocketAddr>,
    join_token: String,
    #[serde(default)]
    lease_file: Option<PathBuf>,
    #[serde(default)]
    renew_interval: Option<String>,
}

impl RawTemporary {
    fn validate(self) -> Result<TemporaryConfig, String> {
        if self.join_token.trim().is_empty() {
            return Err("temporary.join_token must not be empty".into());
        }
        let lease_file = self
            .lease_file
            .unwrap_or_else(|| PathBuf::from(crate::pool::boot::LEASE_FILE));
        if !lease_file.is_absolute() {
            return Err(format!(
                "temporary.lease_file must be absolute, got {}",
                lease_file.display()
            ));
        }
        let link_listen = self
            .link_listen
            .unwrap_or(crate::pool::boot::DEFAULT_LINK_LISTEN);
        if !link_listen.ip().is_loopback() {
            return Err(format!(
                "temporary.link_listen must be a loopback address, got {link_listen}"
            ));
        }
        let renew_interval = match self.renew_interval {
            Some(raw) => positive_duration("temporary.renew_interval", &raw)?,
            // cloudlease's heartbeat window is 3 minutes by default, and it
            // expects a renew every 30 seconds within it
            None => std::time::Duration::from_secs(30),
        };
        Ok(TemporaryConfig {
            pool: self.pool,
            slot: self.slot,
            hub: crate::fleet::iroh::LinkAddr {
                id: self.hub,
                relay: self.hub_relay,
                addrs: self.hub_addrs,
            },
            link_listen,
            join_token: crate::pool::JoinToken::new(self.join_token),
            lease_file,
            renew_interval,
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRetention {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    interval: Option<String>,
    #[serde(default)]
    min_age: Option<String>,
    #[serde(default)]
    history_max_age: Option<String>,
    #[serde(default)]
    tasks: RawRecordRule,
    #[serde(default)]
    jobs: RawRecordRule,
    #[serde(default)]
    services: RawRecordRule,
    #[serde(default)]
    messages: RawLimits,
    #[serde(default)]
    ci: RawLimits,
    #[serde(default)]
    t3: RawT3Rule,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawT3Rule {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    max_age: Option<String>,
    #[serde(default)]
    keep_last: Option<u32>,
    #[serde(default)]
    batch_limit: Option<u32>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRecordRule {
    #[serde(default)]
    max_age: Option<String>,
    #[serde(default)]
    max_size_gib: Option<u64>,
    #[serde(default)]
    keep_last: Option<u32>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLimits {
    #[serde(default)]
    max_age: Option<String>,
    #[serde(default)]
    max_size_gib: Option<u64>,
}

impl RawRetention {
    fn validate(self) -> Result<crate::retention::RetentionConfig, String> {
        let mut config = crate::retention::RetentionConfig::default();
        if let Some(raw) = self.interval {
            config.interval = Some(positive_duration("retention.interval", &raw)?);
        }
        if self.enabled == Some(false) {
            config.interval = None;
        }
        if let Some(raw) = self.min_age {
            config.min_age = positive_duration("retention.min_age", &raw)?;
        }
        if config.min_age < crate::retention::MIN_AGE_FLOOR {
            return Err(format!(
                "retention.min_age must be at least {}, the longest an event waits for its thread",
                humantime::format_duration(crate::retention::MIN_AGE_FLOOR)
            ));
        }
        match self.history_max_age {
            Some(raw) if raw.eq_ignore_ascii_case("off") => {
                config.history_max_age = None;
            }
            Some(raw) => {
                let max_age = positive_duration("retention.history_max_age", &raw)?;
                if max_age < config.min_age {
                    return Err(format!(
                        "retention.history_max_age must be at least retention.min_age ({})",
                        humantime::format_duration(config.min_age)
                    ));
                }
                config.history_max_age = Some(max_age);
            }
            None => {
                config.history_max_age = config.history_max_age.map(|d| d.max(config.min_age));
            }
        }
        self.tasks.apply("retention.tasks", &mut config.tasks)?;
        self.jobs.apply("retention.jobs", &mut config.jobs)?;
        // a section added after a config set min_age above its default
        // max_age must not turn that config invalid, so an unset max_age
        // follows min_age up
        if self.services.max_age.is_none() {
            config.services.limits.max_age = config.services.limits.max_age.max(config.min_age);
        }
        self.services
            .apply("retention.services", &mut config.services)?;
        if self.messages.max_age.is_none() {
            config.messages.max_age = config.messages.max_age.max(config.min_age);
        }
        self.messages
            .apply("retention.messages", &mut config.messages)?;
        self.ci.apply("retention.ci", &mut config.ci)?;
        // like services, an unset t3 max_age follows a raised min_age up
        if self.t3.max_age.is_none() {
            config.t3.max_age = config.t3.max_age.max(config.min_age);
        }
        self.t3.apply(&mut config.t3)?;
        if config.t3.max_age < config.min_age {
            return Err(format!(
                "retention.t3.max_age must be at least retention.min_age ({})",
                humantime::format_duration(config.min_age)
            ));
        }
        for (name, limits) in [
            ("tasks", config.tasks.limits),
            ("jobs", config.jobs.limits),
            ("services", config.services.limits),
            ("messages", config.messages),
            ("ci", config.ci),
        ] {
            // min_age is the floor under every limit, so a lower max_age
            // would read as a promise the pass does not keep
            if limits.max_age < config.min_age {
                return Err(format!(
                    "retention.{name}.max_age must be at least retention.min_age ({})",
                    humantime::format_duration(config.min_age)
                ));
            }
        }
        Ok(config)
    }
}

impl RawT3Rule {
    fn apply(self, rule: &mut crate::retention::T3Rule) -> Result<(), String> {
        if let Some(enabled) = self.enabled {
            rule.enabled = enabled;
        }
        if let Some(raw) = self.max_age {
            rule.max_age = positive_duration("retention.t3.max_age", &raw)?;
        }
        if let Some(keep_last) = self.keep_last {
            rule.keep_last = keep_last;
        }
        if let Some(batch_limit) = self.batch_limit {
            if batch_limit == 0 {
                return Err(
                    "retention.t3.batch_limit must be more than 0; set enabled = false to stop deleting T3 threads"
                        .into(),
                );
            }
            rule.batch_limit = batch_limit;
        }
        Ok(())
    }
}

impl RawRecordRule {
    fn apply(self, name: &str, rule: &mut crate::retention::RecordRule) -> Result<(), String> {
        let limits = RawLimits {
            max_age: self.max_age,
            max_size_gib: self.max_size_gib,
        };
        limits.apply(name, &mut rule.limits)?;
        if let Some(keep_last) = self.keep_last {
            rule.keep_last = keep_last;
        }
        Ok(())
    }
}

impl RawLimits {
    fn apply(self, name: &str, limits: &mut crate::retention::Limits) -> Result<(), String> {
        if let Some(raw) = self.max_age {
            limits.max_age = positive_duration(&format!("{name}.max_age"), &raw)?;
        }
        if let Some(gib) = self.max_size_gib {
            if gib == 0 {
                return Err(format!("{name}.max_size_gib must be more than 0"));
            }
            limits.max_size = Some(
                gib.checked_mul(1024 * 1024 * 1024)
                    .ok_or_else(|| format!("{name}.max_size_gib {gib} is too large"))?,
            );
        }
        Ok(())
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawMemory {
    #[serde(default)]
    bar_gib: Option<f64>,
    #[serde(default)]
    cgroup: Option<PathBuf>,
}

impl RawMemory {
    fn validate(self) -> Result<MemoryConfig, String> {
        let mut config = MemoryConfig::default();
        if let Some(gib) = self.bar_gib {
            let bar = crate::memory::MemPeak::from_gib(gib).map_err(|_| {
                format!("memory.bar_gib must be more than 0 and at most 1024, not {gib}")
            })?;
            config.bar = bar.bytes();
        }
        if let Some(cgroup) = self.cgroup {
            if !cgroup.is_absolute() {
                return Err(format!(
                    "memory.cgroup must be an absolute path, not {}",
                    cgroup.display()
                ));
            }
            config.cgroup = Some(cgroup);
        }
        Ok(config)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCi {
    #[serde(default)]
    checkout_root: Option<PathBuf>,
    #[serde(default)]
    max_load_per_core: Option<f64>,
    #[serde(default)]
    min_free_disk_gib: Option<u64>,
}

impl RawCi {
    fn validate(self) -> Result<crate::queue::ci::CiConfig, String> {
        let mut config = crate::queue::ci::CiConfig::default();
        if let Some(root) = self.checkout_root {
            if !root.is_absolute() {
                return Err(format!(
                    "ci.checkout_root must be absolute, got {}",
                    root.display()
                ));
            }
            config.checkout_root = Some(root);
        }
        if let Some(limit) = self.max_load_per_core {
            config.max_load_per_core =
                crate::queue::ci::LoadLimit::parse(limit).map_err(|error| format!("ci.{error}"))?;
        }
        if let Some(gib) = self.min_free_disk_gib {
            config.min_free_disk = gib
                .checked_mul(1024 * 1024 * 1024)
                .ok_or_else(|| format!("ci.min_free_disk_gib {gib} is too large"))?;
        }
        Ok(config)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDashboard {
    #[serde(default)]
    https_url: Option<String>,
    #[serde(default)]
    content_port: Option<u16>,
    #[serde(default)]
    content_https_port: Option<u16>,
}

impl RawDashboard {
    fn validate(self) -> Result<Dashboard, String> {
        let Self {
            https_url,
            content_port,
            content_https_port,
        } = self;
        let https_url = https_url
            .map(|raw| raw.parse::<DashboardUrl>())
            .transpose()
            .map_err(|err| format!("dashboard.https_url: {err}"))?;
        if content_port == Some(0) {
            return Err(
                "dashboard.content_port must not be 0; omit it for an OS-chosen port".into(),
            );
        }
        if content_https_port == Some(0) {
            return Err("dashboard.content_https_port must not be 0".into());
        }
        if content_https_port.is_some() && content_port.is_none() {
            return Err(
                "dashboard.content_https_port requires dashboard.content_port, because an OS-chosen port cannot be proxied"
                    .into(),
            );
        }
        if content_https_port.is_some() && content_https_port == content_port {
            return Err(
                "dashboard.content_https_port must differ from dashboard.content_port; the proxy cannot share the port the daemon holds"
                    .into(),
            );
        }
        Ok(Dashboard {
            https_url,
            content_port,
            content_https_port,
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawResource {
    #[serde(default)]
    notify_blocked_after: RawBlockedThresholds,
    #[serde(default)]
    gpu_idle: RawGpuIdle,
    #[serde(default)]
    lease_guard: RawLeaseGuard,
    #[serde(default)]
    gpu_stall: RawGpuStall,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGpuStall {
    #[serde(default)]
    thread: Option<String>,
    #[serde(default)]
    machine: Option<String>,
    #[serde(default)]
    after: Option<String>,
    #[serde(default)]
    cooldown: Option<String>,
}

impl RawGpuStall {
    /// Alerts are off without a thread, and a setting without one is a mistake
    fn validate(self) -> Result<Option<crate::queue::stall::GpuStallConfig>, String> {
        let Some(thread) = self.thread else {
            if self.machine.is_some() || self.after.is_some() || self.cooldown.is_some() {
                return Err(
                    "resource.gpu_stall needs `thread`, the thread its alerts go to".into(),
                );
            }
            return Ok(None);
        };
        let thread = AlertThread::parse(&thread)
            .map_err(|error| format!("resource.gpu_stall.thread {error}"))?;
        let machine = self
            .machine
            .map(|machine| {
                AlertMachine::parse(machine.trim())
                    .map_err(|error| format!("resource.gpu_stall.machine: {error}"))
            })
            .transpose()?;
        let duration = |name: &str, raw: Option<String>, default| {
            raw.map_or(Ok(default), |raw| {
                positive_duration(&format!("resource.gpu_stall.{name}"), &raw)
            })
        };
        Ok(Some(crate::queue::stall::GpuStallConfig {
            machine,
            thread,
            after: duration("after", self.after, crate::queue::stall::DEFAULT_AFTER)?,
            cooldown: duration(
                "cooldown",
                self.cooldown,
                crate::queue::stall::DEFAULT_COOLDOWN,
            )?,
        }))
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLeaseGuard {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    idle_after: Option<String>,
    #[serde(default)]
    interval: Option<String>,
    #[serde(default)]
    yield_grace: Option<String>,
}

impl RawLeaseGuard {
    fn validate(self) -> Result<crate::queue::lease_guard::LeaseGuardConfig, String> {
        let mut config = crate::queue::lease_guard::LeaseGuardConfig::default();
        if let Some(enabled) = self.enabled {
            config.enabled = enabled;
        }
        for (name, raw, target) in [
            ("idle_after", self.idle_after, &mut config.idle_after),
            ("interval", self.interval, &mut config.interval),
            ("yield_grace", self.yield_grace, &mut config.yield_grace),
        ] {
            if let Some(raw) = raw {
                *target = positive_duration(&format!("resource.lease_guard.{name}"), &raw)?;
            }
        }
        Ok(config)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGpuIdle {
    #[serde(default)]
    source: Option<crate::queue::gpu_idle::SourceChoice>,
    #[serde(default)]
    netdata_url: Option<String>,
    #[serde(default)]
    after: Option<String>,
    #[serde(default)]
    util_below: Option<u8>,
    #[serde(default)]
    interval: Option<String>,
    #[serde(default)]
    never_busy_after: Option<String>,
    #[serde(default)]
    recover_after: Option<String>,
    #[serde(default)]
    remind_after: Option<String>,
}

impl RawGpuIdle {
    fn validate(self) -> Result<crate::queue::gpu_idle::GpuIdleConfig, String> {
        let mut config = crate::queue::gpu_idle::GpuIdleConfig::default();
        if let Some(source) = self.source {
            config.source = source;
        }
        if let Some(raw) = self.netdata_url {
            config.netdata_url = raw
                .parse()
                .map_err(|error| format!("resource.gpu_idle.netdata_url: {error}"))?;
        }
        if let Some(util) = self.util_below {
            if !(1..=100).contains(&util) {
                return Err("resource.gpu_idle.util_below must be from 1 to 100".into());
            }
            config.defaults.util_below = util;
        }
        let defaults = &mut config.defaults;
        for (name, raw, target) in [
            ("after", self.after, &mut defaults.after),
            ("interval", self.interval, &mut defaults.interval),
            (
                "recover_after",
                self.recover_after,
                &mut defaults.recover_after,
            ),
            (
                "remind_after",
                self.remind_after,
                &mut defaults.remind_after,
            ),
        ] {
            if let Some(raw) = raw {
                *target = positive_duration(&format!("resource.gpu_idle.{name}"), &raw)?;
            }
        }
        if let Some(raw) = self.never_busy_after {
            defaults.never_busy_after = Some(positive_duration(
                "resource.gpu_idle.never_busy_after",
                &raw,
            )?);
        }
        Ok(config)
    }
}

fn positive_duration(name: &str, raw: &str) -> Result<std::time::Duration, String> {
    let duration = humantime::parse_duration(raw).map_err(|error| format!("{name}: {error}"))?;
    if duration.is_zero() || chrono::Duration::from_std(duration).is_err() {
        return Err(format!(
            "{name}: duration must be positive and fit the clock"
        ));
    }
    Ok(duration)
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBlockedThresholds {
    #[serde(rename = "yield")]
    after_yield: Option<String>,
    #[serde(rename = "wait")]
    after_wait: Option<String>,
}

impl RawResource {
    fn validate(self) -> Result<ResourceConfig, String> {
        let mut thresholds = crate::queue::schedule::NoticeThresholds::default();
        for (name, raw, target) in [
            (
                "yield",
                self.notify_blocked_after.after_yield,
                &mut thresholds.after_yield,
            ),
            (
                "wait",
                self.notify_blocked_after.after_wait,
                &mut thresholds.after_wait,
            ),
        ] {
            let Some(raw) = raw else { continue };
            let duration = humantime::parse_duration(&raw)
                .map_err(|error| format!("resource.notify_blocked_after.{name}: {error}"))?;
            if duration.is_zero() || chrono::Duration::from_std(duration).is_err() {
                return Err(format!(
                    "resource.notify_blocked_after.{name}: duration must be positive and fit the clock"
                ));
            }
            *target = duration;
        }
        Ok(ResourceConfig {
            notify_blocked_after: thresholds,
            gpu_idle: self.gpu_idle.validate()?,
            lease_guard: self.lease_guard.validate()?,
            gpu_stall: self.gpu_stall.validate()?,
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPower {
    #[serde(default)]
    keep_awake: bool,
    #[serde(default)]
    waiting_tasks: Option<WaitingTasks>,
}

impl RawPower {
    fn policy(&self) -> SleepPolicy {
        if self.keep_awake {
            return SleepPolicy::Prevent;
        }
        SleepPolicy::Allow
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawNotify {
    #[serde(default)]
    ntfy: Option<RawNtfy>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawNtfy {
    topic: String,
    #[serde(default)]
    server: Option<String>,
    #[serde(default)]
    token_file: Option<PathBuf>,
}

impl RawNotify {
    fn validate(self) -> Result<Notify, String> {
        let ntfy = self
            .ntfy
            .map(|raw| {
                let topic = NtfyTopic::parse(&raw.topic)
                    .map_err(|error| format!("notify.ntfy.topic: {error}"))?;
                NtfyConfig::new(topic, raw.server, raw.token_file)
            })
            .transpose()?;
        Ok(Notify { ntfy })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFleet {
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    machine_name: Option<MachineName>,
    #[serde(default)]
    discovery: RawDiscovery,
    #[serde(default)]
    machines: Vec<RawMachine>,
    #[serde(default)]
    iroh: Option<RawIroh>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawIroh {
    #[serde(default)]
    relays: crate::fleet::iroh::Relays,
    #[serde(default)]
    port: Option<u16>,
    #[serde(default)]
    peers: Vec<iroh::EndpointId>,
    #[serde(default)]
    private_relay: Option<crate::fleet::iroh::PrivateRelaySource>,
}

impl RawIroh {
    fn validate(self) -> Result<IrohConfig, String> {
        if let Some(private) = &self.private_relay {
            // no path in the error: a token pasted here must not be echoed
            if !private.token_file.is_absolute() {
                return Err("fleet.iroh.private_relay.token_file must be an absolute path".into());
            }
            private
                .check_url()
                .map_err(|error| format!("fleet.iroh.private_relay.url: {error}"))?;
        }
        Ok(IrohConfig {
            relays: crate::fleet::iroh::LinkRelays::new(self.relays, self.private_relay)?,
            port: self.port.unwrap_or(crate::fleet::iroh::DEFAULT_PORT),
            peers: self.peers.into_iter().collect(),
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDiscovery {
    #[serde(default = "default_true")]
    mdns: bool,
    #[serde(default)]
    tailscale: bool,
    #[serde(default)]
    tailscale_port: Option<u16>,
}

impl Default for RawDiscovery {
    fn default() -> Self {
        Self {
            mdns: true,
            tailscale: false,
            tailscale_port: None,
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawMachine {
    #[serde(default)]
    address: Option<MachineAddress>,
    #[serde(default)]
    iroh: Option<iroh::EndpointId>,
    #[serde(default)]
    iroh_relay: Option<iroh::RelayUrl>,
    #[serde(default)]
    iroh_addrs: Vec<std::net::SocketAddr>,
    #[serde(default)]
    transports: Option<Vec<TransportKind>>,
}

impl RawMachine {
    fn validate(self, index: usize) -> Result<FleetMachine, String> {
        let at = format!("fleet.machines[{index}]");
        if self.iroh.is_none() && (self.iroh_relay.is_some() || !self.iroh_addrs.is_empty()) {
            return Err(format!("{at}: iroh_relay and iroh_addrs need iroh"));
        }
        let given: Vec<TransportKind> = [
            self.address.as_ref().map(|_| TransportKind::Http),
            self.iroh.as_ref().map(|_| TransportKind::Iroh),
        ]
        .into_iter()
        .flatten()
        .collect();
        if given.is_empty() {
            return Err(format!(
                "{at} needs an address, an iroh endpoint id, or both"
            ));
        }
        // with no list, HTTP comes first: the first rollout stage keeps
        // today's path and adds the link as its fallback
        let order = self.transports.unwrap_or_else(|| given.clone());
        let listed: BTreeSet<TransportKind> = order.iter().copied().collect();
        if listed.len() != order.len() {
            return Err(format!("{at}.transports lists a transport more than once"));
        }
        if let Some(missing) = order.iter().find(|kind| !given.contains(kind)) {
            let (name, key) = missing.names();
            return Err(format!(
                "{at}.transports lists {name} but {at}.{key} is not set"
            ));
        }
        // an address the list leaves out would never be used, so it is
        // refused rather than silently ignored
        if let Some(unused) = given.iter().find(|kind| !listed.contains(kind)) {
            let (name, key) = unused.names();
            return Err(format!(
                "{at}.transports leaves out {name}; add it or remove {at}.{key}"
            ));
        }

        let (mut address, mut iroh) = (self.address, self.iroh);
        let transports = order
            .into_iter()
            .filter_map(|kind| match kind {
                TransportKind::Http => address.take().map(MachineTransport::Http),
                TransportKind::Iroh => iroh.take().map(|id| {
                    MachineTransport::Iroh(crate::fleet::iroh::LinkAddr {
                        id,
                        relay: self.iroh_relay.clone(),
                        addrs: self.iroh_addrs.clone(),
                    })
                }),
            })
            .collect();
        Ok(FleetMachine { transports })
    }
}

/// Validate each `[[fleet.machines]]` entry, and that no HTTP address or
/// endpoint id names two entries
fn validate_machines(
    raw: Vec<RawMachine>,
    relays: Option<&crate::fleet::iroh::Relays>,
) -> Result<Vec<FleetMachine>, String> {
    let mut addresses = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut machines = Vec::with_capacity(raw.len());
    for (index, machine) in raw.into_iter().enumerate() {
        let machine = machine.validate(index)?;
        if let Some(address) = machine.http_address()
            && !addresses.insert(address.clone())
        {
            return Err(format!(
                "fleet.machines[{index}].address {address} is listed more than once"
            ));
        }
        if let Some(endpoint) = machine.iroh() {
            let Some(relays) = relays else {
                return Err(format!(
                    "fleet.machines[{index}].iroh needs [fleet.iroh] to run this daemon's endpoint"
                ));
            };
            // only n0's lookup finds an endpoint by its id alone, and with
            // relays off a relay url is never dialed
            let findable = match relays {
                crate::fleet::iroh::Relays::N0 => true,
                crate::fleet::iroh::Relays::Custom(_) => {
                    endpoint.relay.is_some() || !endpoint.addrs.is_empty()
                }
                crate::fleet::iroh::Relays::Disabled => !endpoint.addrs.is_empty(),
            };
            if !findable {
                let needs = match relays {
                    crate::fleet::iroh::Relays::Disabled => "iroh_addrs",
                    _ => "iroh_relay or iroh_addrs",
                };
                return Err(format!(
                    "fleet.machines[{index}]: with relays = {relays}, set {needs}"
                ));
            }
            if !ids.insert(endpoint.id) {
                return Err(format!(
                    "fleet.machines[{index}].iroh {} is listed more than once",
                    endpoint.id
                ));
            }
        }
        machines.push(machine);
    }
    Ok(machines)
}

impl RawConfig {
    fn validate(self) -> Result<Config, String> {
        let RawFleet {
            enabled,
            machine_name,
            discovery,
            machines,
            iroh,
        } = self.fleet;
        let iroh = iroh.map(RawIroh::validate).transpose()?;
        let notify = self.notify.validate()?;
        let sleep = self.power.policy();
        let waiting_tasks = self.power.waiting_tasks;
        let resource = self.resource.validate()?;
        let dashboard = self.dashboard.validate()?;
        let ci = self.ci.validate()?;
        let memory = self.memory.validate()?;
        let retention = self.retention.validate()?;
        let pools = self.pools.map(RawPools::validate).transpose()?;
        let temporary = self.temporary.map(RawTemporary::validate).transpose()?;
        let services = validate_services(self.services)?;
        if temporary.is_some() && !(enabled && iroh.is_some()) {
            return Err(
                "temporary needs fleet.enabled = true and [fleet.iroh] to join its coordinator"
                    .into(),
            );
        }
        if pools.is_some() && !(enabled && iroh.is_some()) {
            return Err(
                "pools need fleet.enabled = true and [fleet.iroh] for their machines to join"
                    .into(),
            );
        }
        let discovery = discovery.validate()?;
        let relays = iroh.as_ref().map(|iroh| iroh.relays.setting());
        let machines = validate_machines(machines, relays.as_ref())?;
        let fleet = if enabled {
            Fleet::Enabled(FleetSettings {
                discovery,
                machines,
                iroh,
            })
        } else {
            Fleet::Disabled
        };
        Ok(Config {
            machine_name,
            fleet,
            notify,
            sleep,
            waiting_tasks,
            resource,
            dashboard,
            ci,
            memory,
            retention,
            pools,
            temporary,
            services,
        })
    }
}

impl RawDiscovery {
    fn validate(self) -> Result<Discovery, String> {
        if self.tailscale_port == Some(0) {
            return Err("fleet.discovery.tailscale_port must not be 0".into());
        }
        if self.tailscale_port.is_some() && !self.tailscale {
            return Err("fleet.discovery.tailscale_port requires tailscale = true".into());
        }
        let tailscale = self.tailscale.then(|| TailscaleDiscovery {
            port: self.tailscale_port.unwrap_or(DEFAULT_PORT),
        });
        Ok(Discovery {
            mdns: self.mdns,
            tailscale,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::{Path, PathBuf};

    use super::{
        Config, ConfigLocation, Dashboard, MachineNameSource, MachineTransport, TailscaleDiscovery,
    };
    use crate::daemon::web::DEFAULT_PORT;
    use crate::power::SleepPolicy;

    #[test]
    fn standing_services_parse_and_refuse_bad_names_commands_and_keys() {
        let config = Config::parse(
            "[services.agy-watch]\n\
             command = [\"~/.local/bin/cmd\", \"agy\", \"watch\"]\n\
             cwd = \"~\"\n\
             env = { RUST_LOG = \"info\" }\n\
             [services.plain]\ncommand = [\"sleep\", \"9\"]\n",
        )
        .unwrap();
        let names: Vec<&str> = config.services.keys().map(|name| name.as_str()).collect();
        assert_eq!(names, vec!["agy-watch", "plain"]);
        let agy = config.services.values().next().unwrap();
        assert_eq!(agy.command, vec!["~/.local/bin/cmd", "agy", "watch"]);
        assert_eq!(agy.cwd.as_deref(), Some(Path::new("~")));
        assert_eq!(agy.env["RUST_LOG"], "info");
        let plain = &config.services.values().nth(1).unwrap();
        assert_eq!((plain.cwd.as_ref(), plain.env.len()), (None, 0));
        assert!(Config::default().services.is_empty());

        for (text, said) in [
            ("[services.Agy]\ncommand = [\"x\"]\n", "lowercase"),
            ("[services.agy_watch]\ncommand = [\"x\"]\n", "lowercase"),
            ("[services.agy]\ncommand = []\n", "must name a program"),
            ("[services.agy]\ncommand = [\"\"]\n", "must name a program"),
            ("[services.agy]\ncwd = \"/\"\n", "command"),
            (
                "[services.agy]\ncommand = [\"x\"]\nrestart = true\n",
                "unknown field",
            ),
            (
                "[services.agy]\ncommand = [\"x\"]\nenv = { \"A=B\" = \"1\" }\n",
                "variable name",
            ),
            (
                "[services.agy]\ncommand = [\"x\"]\nenv = { CUDA_VISIBLE_DEVICES = \"\" }\n",
                "cannot set CUDA_VISIBLE_DEVICES",
            ),
            (
                "[services.agy]\ncommand = [\"./x\"]\ncwd = \"work\"\n",
                "absolute path",
            ),
        ] {
            let error = Config::parse(text).unwrap_err();
            assert!(error.contains(said), "{text}: {error}");
        }
    }

    #[test]
    fn resource_notice_settings_validate_durations_and_keys() {
        let config =
            Config::parse("[resource.notify_blocked_after]\nyield = \"200ms\"\nwait = \"2s\"\n")
                .unwrap();
        assert_eq!(
            config.resource.notify_blocked_after.after_yield,
            std::time::Duration::from_millis(200)
        );
        assert_eq!(
            config.resource.notify_blocked_after.after_wait,
            std::time::Duration::from_secs(2)
        );
        for text in [
            "[resource.notify_blocked_after]\nyield = \"0s\"\n",
            "[resource.notify_blocked_after]\nwait = \"bad\"\n",
            "[resource.notify_blocked_after]\nyeld = \"1m\"\n",
        ] {
            assert!(Config::parse(text).is_err());
        }
    }

    #[test]
    fn gpu_stall_alerts_are_off_by_default_and_need_a_thread() {
        use std::time::Duration;

        use crate::queue::stall::{AlertMachine, AlertThread, GpuStallConfig};

        assert_eq!(Config::parse("").unwrap().resource.gpu_stall, None);
        let defaults =
            Config::parse("[resource.gpu_stall]\nthread = \" thread_a77b701a \"\n").unwrap();
        assert_eq!(
            defaults.resource.gpu_stall,
            Some(GpuStallConfig {
                machine: None,
                thread: AlertThread::parse("thread_a77b701a").unwrap(),
                after: Duration::from_secs(5 * 60),
                cooldown: Duration::from_secs(30 * 60),
            })
        );
        let custom = Config::parse(
            "[resource.gpu_stall]\nthread = \"thread_root\"\nmachine = \"forge\"\n\
             after = \"2m\"\ncooldown = \"1h\"\n",
        )
        .unwrap();
        assert_eq!(
            custom.resource.gpu_stall,
            Some(GpuStallConfig {
                machine: Some(AlertMachine::parse("forge").unwrap()),
                thread: AlertThread::parse("thread_root").unwrap(),
                after: Duration::from_secs(2 * 60),
                cooldown: Duration::from_secs(60 * 60),
            })
        );
        for (text, message) in [
            ("[resource.gpu_stall]\nafter = \"5m\"\n", "needs `thread`"),
            (
                "[resource.gpu_stall]\nthread = \"  \"\n",
                "must not be empty",
            ),
            (
                "[resource.gpu_stall]\nthread = \"t\"\nafter = \"0s\"\n",
                "resource.gpu_stall.after",
            ),
            (
                "[resource.gpu_stall]\nthread = \"t\"\nntfy = true\n",
                "ntfy",
            ),
            (
                "[resource.gpu_stall]\nthread = \"t\"\nmachine = \"  \"\n",
                "resource.gpu_stall.machine: machine name must not be empty",
            ),
            (
                "[resource.gpu_stall]\nthread = \"t\"\nmachine = \"Forge Box\"\n",
                "resource.gpu_stall.machine",
            ),
        ] {
            let error = Config::parse(text).unwrap_err();
            assert!(error.contains(message), "{text}: {error}");
        }
        let long = format!(
            "[resource.gpu_stall]\nthread = \"{}\"\n",
            "t".repeat(crate::message::MESSAGE_REFERENCE_MAX_BYTES + 1)
        );
        let error = Config::parse(&long).unwrap_err();
        assert!(
            error.contains("resource.gpu_stall.thread is over 4096 bytes"),
            "{error}"
        );
        // a machine UUID names the machine as well as its name does
        let by_id = Config::parse(
            "[resource.gpu_stall]\nthread = \"t\"\nmachine = \"01a24852-decd-721b-931f-461ec6441c15\"\n",
        )
        .unwrap();
        assert!(matches!(
            by_id.resource.gpu_stall.unwrap().machine,
            Some(AlertMachine::Id(_))
        ));
    }

    #[test]
    fn retention_settings_override_defaults_and_refuse_limits_below_min_age() {
        use std::time::Duration;

        let config = Config::parse(
            "[retention]\nenabled = false\nmin_age = \"4d\"\n\
             [retention.tasks]\nmax_age = \"30d\"\nkeep_last = 0\n\
             [retention.services]\nmax_age = \"5d\"\nkeep_last = 1\n\
             [retention.ci]\nmax_size_gib = 5\n",
        )
        .unwrap();
        let retention = config.retention;
        assert_eq!(retention.interval, None);
        assert_eq!(retention.min_age, Duration::from_secs(4 * 86_400));
        assert_eq!(
            retention.tasks.limits.max_age,
            Duration::from_secs(30 * 86_400)
        );
        assert_eq!(retention.tasks.keep_last, 0);
        assert_eq!(
            retention.jobs,
            crate::retention::RetentionConfig::default().jobs
        );
        assert_eq!(
            retention.services.limits.max_age,
            Duration::from_secs(5 * 86_400)
        );
        assert_eq!(retention.services.keep_last, 1);
        assert_eq!(retention.ci.max_size, Some(5 * 1024 * 1024 * 1024));

        // a config valid before services had retention stays valid: the
        // unset services max_age follows min_age up
        let raised = Config::parse(
            "[retention]\nmin_age = \"30d\"\n\
             [retention.tasks]\nmax_age = \"60d\"\n\
             [retention.jobs]\nmax_age = \"60d\"\n\
             [retention.ci]\nmax_age = \"60d\"\n",
        )
        .unwrap();
        assert_eq!(
            raised.retention.services.limits.max_age,
            Duration::from_secs(30 * 86_400)
        );

        for text in [
            "[retention.jobs]\nmax_age = \"2d\"\n",
            "[retention.services]\nmax_age = \"2d\"\n",
            "[retention]\nmin_age = \"1d\"\n",
            "[retention.ci]\nmax_size_gib = 0\n",
            "[retention.tasks]\nmax_age = \"0s\"\n",
            "[retention.tasks]\nkeep = 2\n",
        ] {
            assert!(Config::parse(text).is_err(), "{text}");
        }
    }

    #[test]
    fn t3_retention_defaults_to_seven_days_and_refuses_bad_values() {
        use std::time::Duration;

        let defaults = Config::parse("").unwrap().retention.t3;
        assert_eq!(defaults, crate::retention::T3Rule::default());
        assert!(defaults.enabled);
        assert_eq!(defaults.max_age, Duration::from_secs(7 * 86_400));
        assert_eq!(defaults.keep_last, 0);
        assert_eq!(defaults.batch_limit, 100);

        let set =
            Config::parse("[retention.t3]\nmax_age = \"14d\"\nkeep_last = 2\nbatch_limit = 25\n")
                .unwrap()
                .retention
                .t3;
        assert_eq!(
            set,
            crate::retention::T3Rule {
                enabled: true,
                max_age: Duration::from_secs(14 * 86_400),
                keep_last: 2,
                batch_limit: 25,
            }
        );

        let disabled = Config::parse("[retention.t3]\nenabled = false\n").unwrap();
        assert!(!disabled.retention.t3.enabled);
        // turning off timed passes leaves T3 retention to `homebased gc`
        let manual = Config::parse("[retention]\nenabled = false\n").unwrap();
        assert!(manual.retention.t3.enabled);

        // an unset max_age follows a raised min_age up, as services does
        // checkouts default to 7d, so a raised min_age must raise them too
        let raised_ci = "[retention]\nmin_age = \"10d\"\n[retention.ci]\nmax_age = \"10d\"\n";
        let raised = Config::parse(raised_ci).unwrap();
        assert_eq!(
            raised.retention.t3.max_age,
            Duration::from_secs(10 * 86_400)
        );

        for text in [
            "[retention.t3]\nmax_age = \"2d\"\n",
            "[retention.t3]\nmax_age = \"0s\"\n",
            "[retention.t3]\nmax_age = \"soon\"\n",
            "[retention.t3]\nbatch_limit = 0\n",
            "[retention.t3]\nkeep = 1\n",
        ] {
            assert!(Config::parse(text).is_err(), "{text}");
        }
        let below = Config::parse(&format!("{raised_ci}[retention.t3]\nmax_age = \"7d\"\n"));
        assert!(
            below.is_err_and(|error| error.to_string().contains("retention.t3.max_age")),
            "a t3 max_age below min_age is refused for itself"
        );
    }

    #[test]
    fn history_and_message_retention_settings_parse_and_validate() {
        use std::time::Duration;

        let defaults = Config::parse("").unwrap().retention;
        assert_eq!(
            defaults.history_max_age,
            Some(Duration::from_secs(90 * 86_400))
        );
        assert_eq!(defaults.messages.max_age, Duration::from_secs(14 * 86_400));
        assert_eq!(defaults.messages.max_size, None);

        let custom = Config::parse(
            "[retention]\nhistory_max_age = \"30d\"\n\
             [retention.messages]\nmax_age = \"5d\"\nmax_size_gib = 1\n",
        )
        .unwrap()
        .retention;
        assert_eq!(
            custom.history_max_age,
            Some(Duration::from_secs(30 * 86_400))
        );
        assert_eq!(custom.messages.max_age, Duration::from_secs(5 * 86_400));
        assert_eq!(custom.messages.max_size, Some(1024 * 1024 * 1024));

        let off = Config::parse("[retention]\nhistory_max_age = \"off\"\n")
            .unwrap()
            .retention;
        assert_eq!(off.history_max_age, None);

        // raising min_age past 90d raises unset history_max_age and messages.max_age too
        let raised = Config::parse(
            "[retention]\nmin_age = \"100d\"\n\
             [retention.tasks]\nmax_age = \"100d\"\n\
             [retention.jobs]\nmax_age = \"100d\"\n\
             [retention.ci]\nmax_age = \"100d\"\n",
        )
        .unwrap()
        .retention;
        assert_eq!(
            raised.history_max_age,
            Some(Duration::from_secs(100 * 86_400))
        );
        assert_eq!(raised.messages.max_age, Duration::from_secs(100 * 86_400));

        for bad in [
            "[retention]\nhistory_max_age = \"2d\"\n",
            "[retention]\nhistory_max_age = \"0s\"\n",
            "[retention]\nhistory_max_age = \"never\"\n",
            "[retention.messages]\nmax_age = \"2d\"\n",
            "[retention.messages]\nmax_size_gib = 0\n",
        ] {
            assert!(Config::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn gpu_idle_settings_parse_and_refuse_bad_values() {
        use crate::queue::gpu_idle::{GpuIdleConfig, SourceChoice};
        use std::time::Duration;

        assert_eq!(
            Config::parse("").unwrap().resource.gpu_idle,
            GpuIdleConfig::default()
        );
        let config = Config::parse(
            "[resource.gpu_idle]\nsource = \"nvidia-smi\"\nnetdata_url = \"http://10.0.0.2:19999\"\n\
             after = \"2m\"\nutil_below = 25\ninterval = \"5s\"\nnever_busy_after = \"3m\"\n",
        )
        .unwrap();
        let idle = config.resource.gpu_idle;
        assert_eq!(idle.source, SourceChoice::NvidiaSmi);
        assert_eq!(idle.netdata_url.to_string(), "http://10.0.0.2:19999");
        assert_eq!(idle.defaults.after, Duration::from_secs(120));
        assert_eq!(idle.defaults.util_below, 25);
        assert_eq!(idle.defaults.interval, Duration::from_secs(5));
        assert_eq!(
            idle.defaults.never_busy_after,
            Some(Duration::from_secs(180))
        );
        for text in [
            "[resource.gpu_idle]\nutil_below = 0\n",
            "[resource.gpu_idle]\nutil_below = 101\n",
            "[resource.gpu_idle]\nafter = \"0s\"\n",
            "[resource.gpu_idle]\ninterval = \"soon\"\n",
            "[resource.gpu_idle]\nsource = \"dcgm\"\n",
            "[resource.gpu_idle]\nnetdata_url = \"not a url\"\n",
            "[resource.gpu_idle]\nwindow = \"5m\"\n",
        ] {
            assert!(Config::parse(text).is_err(), "{text}");
        }
    }

    #[test]
    fn dashboard_content_ports_parse_and_reject_unusable_pairs() {
        assert_eq!(Config::parse("").unwrap().dashboard, Dashboard::default());
        let config =
            Config::parse("[dashboard]\ncontent_port = 7679\ncontent_https_port = 7680\n").unwrap();
        assert_eq!(
            config.dashboard,
            Dashboard {
                https_url: None,
                content_port: Some(7679),
                content_https_port: Some(7680),
            }
        );
        let config =
            Config::parse("[dashboard]\nhttps_url = \"https://mba.tail1234.ts.net:7678\"\n")
                .unwrap();
        assert_eq!(
            config.dashboard.https_url.unwrap().to_string(),
            "https://mba.tail1234.ts.net:7678"
        );
        let config = Config::parse("[dashboard]\ncontent_port = 7679\n").unwrap();
        assert_eq!(config.dashboard.content_https_port, None);

        for (text, needle) in [
            (
                "[dashboard]\ncontent_port = 0\n",
                "content_port must not be 0",
            ),
            (
                "[dashboard]\ncontent_port = 7679\ncontent_https_port = 0\n",
                "content_https_port must not be 0",
            ),
            (
                "[dashboard]\nhttps_url = \"http://mba:7677\"\n",
                "dashboard.https_url",
            ),
            (
                "[dashboard]\ncontent_https_port = 7680\n",
                "requires dashboard.content_port",
            ),
            (
                "[dashboard]\ncontent_port = 7679\ncontent_https_port = 7679\n",
                "must differ",
            ),
            ("[dashboard]\ncontent_port = 70000\n", "line 2, column 16"),
            ("[dashboard]\ncontent_prt = 7679\n", "content_prt"),
        ] {
            let err = Config::parse(text).unwrap_err();
            assert!(err.contains(needle), "{text:?}: {err}");
        }
    }

    #[test]
    fn empty_file_disables_fleet() {
        let config = Config::parse("").unwrap();
        assert_eq!(config, Config::default());
        assert_eq!(config.notify.ntfy, None);
    }

    #[test]
    fn keep_awake_selects_the_sleep_policy() {
        assert_eq!(Config::parse("").unwrap().sleep, SleepPolicy::Allow);
        let config = Config::parse("[power]\nkeep_awake = true\n").unwrap();
        assert_eq!(config.sleep, SleepPolicy::Prevent);
        let config = Config::parse("[power]\nkeep_awake = false\n").unwrap();
        assert_eq!(config.sleep, SleepPolicy::Allow);
        assert!(Config::parse("[power]\nkeep_wake = true\n").is_err());
    }

    #[test]
    fn full_example_parses() {
        let config = Config::parse(
            r#"
[fleet]
enabled = true
machine_name = "code"

[fleet.discovery]
mdns = true
tailscale = true

[[fleet.machines]]
address = "http://main:7677"

[[fleet.machines]]
address = "http://training:7677"
"#,
        )
        .unwrap();
        assert_eq!(config.machine_name.as_ref().unwrap().as_str(), "code");
        let settings = config.fleet_settings().unwrap();
        assert!(settings.discovery.mdns);
        assert_eq!(
            settings.discovery.tailscale,
            Some(TailscaleDiscovery { port: DEFAULT_PORT })
        );
        let machines: Vec<String> = settings
            .machines
            .iter()
            .filter_map(|machine| machine.http_address().map(ToString::to_string))
            .collect();
        assert_eq!(machines, vec!["http://main:7677", "http://training:7677"]);
        assert!(
            settings
                .machines
                .iter()
                .all(|machine| machine.transports().len() == 1)
        );
        assert_eq!(config.machine_name().1, MachineNameSource::Configured);
    }

    #[test]
    fn rejects_unknown_keys_bad_names_and_duplicates() {
        let err = Config::parse("[fleet]\nenabeld = true\n").unwrap_err();
        assert!(err.contains("enabeld"), "{err}");
        let err = Config::parse("[fleet]\nmachine_name = \"Code Box\"\n").unwrap_err();
        assert!(err.contains("machine name"), "{err}");
        let err = Config::parse(
            "[fleet]\nenabled = true\n[[fleet.machines]]\naddress = \"http://main:7677\"\n[[fleet.machines]]\naddress = \"http://MAIN:7677/\"\n",
        )
        .unwrap_err();
        assert!(err.contains("more than once"), "{err}");
        let err = Config::parse("[[fleet.machines]]\naddress = \"https://main\"\n").unwrap_err();
        assert!(err.contains("http://"), "{err}");
        let err = Config::parse("[fleet.discovery]\ntailscale_port = 7000\n").unwrap_err();
        assert!(err.contains("requires tailscale"), "{err}");
    }

    #[test]
    fn fleet_machines_list_transports_in_order_and_refuse_unused_addresses() {
        let id = iroh::SecretKey::generate().public();
        let other = iroh::SecretKey::generate().public();
        let parse = |machine: &str, iroh: &str| {
            Config::parse(&format!(
                "[fleet]\nenabled = true\n{iroh}\n[[fleet.machines]]\n{machine}\n"
            ))
        };
        let link = "[fleet.iroh]\nrelays = \"n0\"";
        let kinds = |config: &Config| -> Vec<&'static str> {
            config.fleet_settings().unwrap().machines[0]
                .transports()
                .iter()
                .map(|transport| match transport {
                    MachineTransport::Http(_) => "http",
                    MachineTransport::Iroh(_) => "iroh",
                })
                .collect()
        };

        // both given and no list: HTTP first, the first rollout stage
        let both = format!("address = \"http://main:7677\"\niroh = \"{id}\"");
        assert_eq!(kinds(&parse(&both, link).unwrap()), ["http", "iroh"]);
        let first = format!("{both}\ntransports = [\"iroh\", \"http\"]");
        assert_eq!(kinds(&parse(&first, link).unwrap()), ["iroh", "http"]);
        let only = format!("iroh = \"{id}\"");
        let config = parse(&only, link).unwrap();
        assert_eq!(kinds(&config), ["iroh"]);
        assert_eq!(
            config.fleet_settings().unwrap().machines[0].http_address(),
            None
        );

        // the declared id and the extra peers are both allowed
        let peers = format!("[fleet.iroh]\npeers = [\"{other}\"]");
        let config = parse(&only, &peers).unwrap();
        assert_eq!(
            config.fleet_settings().unwrap().link_peers(),
            BTreeSet::from([id, other])
        );

        let refused = [
            (
                format!("{both}\ntransports = [\"iroh\"]"),
                "leaves out http",
            ),
            (format!("{both}\ntransports = []"), "leaves out http"),
            (
                format!("{both}\ntransports = [\"iroh\", \"iroh\", \"http\"]"),
                "more than once",
            ),
            (
                "address = \"http://main:7677\"\ntransports = [\"iroh\"]".into(),
                "iroh is not set",
            ),
            ("iroh_addrs = [\"10.0.0.2:7679\"]".into(), "need iroh"),
            (String::new(), "needs an address"),
            (format!("{only}\ntransports = [\"tcp\"]"), "unknown variant"),
        ];
        for (machine, message) in refused {
            let err = parse(&machine, link).unwrap_err();
            assert!(err.contains(message), "{machine}: {err}");
        }
        let err = parse(&only, "").unwrap_err();
        assert!(err.contains("needs [fleet.iroh]"), "{err}");
        // only n0 finds an endpoint by its id alone
        let direct = "[fleet.iroh]\nrelays = \"disabled\"";
        let err = parse(&only, direct).unwrap_err();
        assert!(err.contains("iroh_addrs"), "{err}");
        // with relays off a relay url alone is never dialed
        let relayed = format!("{only}\niroh_relay = \"https://relay.example.com\"");
        let err = parse(&relayed, direct).unwrap_err();
        assert!(err.contains("set iroh_addrs"), "{err}");
        let custom = "[fleet.iroh]\nrelays = [\"https://relay.example.com\"]";
        parse(&relayed, custom).unwrap();
        let addressed = format!("{only}\niroh_addrs = [\"10.0.0.2:7679\"]");
        let config = parse(&addressed, direct).unwrap();
        let endpoint = config.fleet_settings().unwrap().machines[0].iroh().unwrap();
        assert_eq!(endpoint.addrs, vec!["10.0.0.2:7679".parse().unwrap()]);

        let twice = format!(
            "[fleet]\nenabled = true\n{link}\n[[fleet.machines]]\n{only}\n[[fleet.machines]]\n{only}\n"
        );
        let err = Config::parse(&twice).unwrap_err();
        assert!(err.contains("more than once"), "{err}");
    }

    #[test]
    fn a_private_relay_joins_n0_only_and_shows_its_token_file_not_its_token() {
        use crate::fleet::iroh::{LinkRelays, PrivateRelaySource, RelayQad, Relays};

        let parse = |iroh: &str| Config::parse(&format!("[fleet]\nenabled = true\n{iroh}\n"));
        let relays = |config: &Config| {
            config
                .fleet_settings()
                .unwrap()
                .iroh
                .as_ref()
                .unwrap()
                .relays
                .clone()
        };
        let private = "[fleet.iroh.private_relay]\nurl = \"https://relay.example.net\"\ntoken_file = \"/etc/homebased/relay-token\"";

        // no private relay: exactly the n0 setting it always was
        let plain = parse("[fleet.iroh]\nrelays = \"n0\"").unwrap();
        assert_eq!(relays(&plain), LinkRelays::N0(None));
        assert_eq!(relays(&plain).setting(), Relays::N0);

        let config = parse(&format!("[fleet.iroh]\nrelays = \"n0\"\n{private}")).unwrap();
        let source = PrivateRelaySource {
            url: "https://relay.example.net".parse().unwrap(),
            token_file: "/etc/homebased/relay-token".into(),
            qad: RelayQad::Off,
            pool_qad: None,
        };
        assert_eq!(relays(&config), LinkRelays::N0(Some(source.clone())));
        assert_eq!(relays(&config).setting(), Relays::N0);
        // relays defaults to n0, so the table alone is enough
        let config = parse(&format!("[fleet.iroh]\n{private}")).unwrap();
        assert_eq!(relays(&config), LinkRelays::N0(Some(source)));

        // `config validate` shows the setting and the token's path
        let shown = serde_json::to_value(&config.fleet).unwrap();
        let iroh = &shown["iroh"];
        assert_eq!(iroh["relays"], "n0");
        assert_eq!(iroh["private_relay"]["url"], "https://relay.example.net/");
        assert_eq!(
            iroh["private_relay"]["token_file"],
            "/etc/homebased/relay-token"
        );
        assert_eq!(iroh["private_relay"]["qad"], "off");
        let shown = serde_json::to_value(&plain.fleet).unwrap();
        assert_eq!(shown["iroh"]["relays"], "n0");
        assert!(shown["iroh"].get("private_relay").is_none(), "{shown}");

        let refused = [
            (
                format!("[fleet.iroh]\nrelays = \"disabled\"\n{private}"),
                "needs relays = \"n0\"",
            ),
            (
                format!("[fleet.iroh]\nrelays = [\"https://relay.example.com\"]\n{private}"),
                "needs relays = \"n0\"",
            ),
            (
                "[fleet.iroh.private_relay]\nurl = \"https://relay.example.net\"\ntoken_file = \"relay-token\"".into(),
                "must be an absolute path",
            ),
            (
                "[fleet.iroh.private_relay]\nurl = \"https://relay.example.net\"".into(),
                "token_file",
            ),
            (
                format!("{private}\ntoken = \"inl1ne-s3cret\""),
                "unknown field",
            ),
            (
                "[fleet.iroh.private_relay]\nurl = \"http://relay.example.net\"\ntoken_file = \"/etc/homebased/relay-token\"".into(),
                "must be https",
            ),
            (
                "[fleet.iroh.private_relay]\nurl = \"https://relay.example.net./\"\ntoken_file = \"/etc/homebased/relay-token\"".into(),
                "without a trailing dot",
            ),
            (
                "[fleet.iroh.private_relay]\nurl = \"https://USE1-1.relay.n0.iroh.link/\"\ntoken_file = \"/etc/homebased/relay-token\"".into(),
                "is one of n0's relays",
            ),
            (
                "[fleet.iroh.private_relay]\nurl = \"https://relay.example.net\"\ntoken_file = \"inl1ne-s3cret\"".into(),
                "must be an absolute path",
            ),
            (
                "[fleet.iroh.private_relay]\nurl = \"https://relay.example.net\"\ntoken_file = \"\"\"\ninl1ne-s3cret\n".into(),
                "line",
            ),
        ];
        for (iroh, message) in refused {
            let err = parse(&iroh).unwrap_err();
            assert!(err.contains(message), "{iroh}: {err}");
            // a value written where it does not belong is never echoed
            assert!(!err.contains("inl1ne-s3cret"), "{err}");
        }
        let err = parse(&format!(
            "[fleet.iroh]\n{private}\ntoken = \"inl1ne-s3cret\""
        ))
        .unwrap_err();
        assert!(
            err.starts_with("line 7, column 1: unknown field `token`, expected"),
            "{err}"
        );
        // a quoted value the parser read is masked, the schema's list is not
        let err = parse(&format!("[fleet.iroh]\n{private}\nqad = \"tok3n==\"")).unwrap_err();
        assert!(!err.contains("tok3n"), "{err}");
        assert!(
            err.contains("unknown variant `…`, expected `off` or `n0`"),
            "{err}"
        );
        let err = parse("[fleet.iroh]\ntok3n==\n").unwrap_err();
        assert!(!err.contains("tok3n"), "{err}");
        assert!(!err.contains("inl1ne-s3cret"), "{err}");
        // QAD is off on every relay unless n0's should keep it
        assert_eq!(
            relays(&parse(&format!("[fleet.iroh]\n{private}\nqad = \"n0\"")).unwrap())
                .private()
                .unwrap()
                .qad,
            RelayQad::N0
        );
        let err = parse(&format!("[fleet.iroh]\n{private}\nqad = \"all\"")).unwrap_err();
        assert!(err.contains("unknown variant"), "{err}");

        // a loopback relay may use plain http, as a local test relay does
        let local = "[fleet.iroh.private_relay]\nurl = \"http://127.0.0.1:3340\"\ntoken_file = \"/etc/homebased/relay-token\"";
        parse(local).unwrap();
    }

    #[test]
    fn pool_machines_take_the_private_relays_pool_qad_and_fall_back_to_n0_without_it() {
        use crate::fleet::iroh::{LinkRelays, RelayQad};
        use iroh::RelayUrl;

        let dir = tempfile::tempdir().unwrap();
        let token_file = dir.path().join("relay-token");
        std::fs::write(&token_file, "tok3n\n").unwrap();
        let pools = "[pools]\ncloudlease_url = \"https://cl.example\"\ncloudlease_token_file = \"/etc/cl-token\"\n";
        let parse = |iroh: &str| {
            Config::parse(&format!(
                "[fleet]\nenabled = true\n[fleet.iroh]\n{iroh}\n{pools}"
            ))
        };
        let relays = |config: &Config| {
            config
                .fleet_settings()
                .unwrap()
                .iroh
                .as_ref()
                .unwrap()
                .relays
                .clone()
        };

        // the coordinator keeps QAD off; its pool machines get n0's QAD
        let config = parse(&format!(
            "[fleet.iroh.private_relay]\nurl = \"https://relay.example.net\"\ntoken_file = \"{}\"\npool_qad = \"n0\"",
            token_file.display()
        ))
        .unwrap();
        let loaded = relays(&config)
            .try_map_private(crate::fleet::iroh::PrivateRelaySource::load)
            .unwrap();
        let own = loaded.private().unwrap();
        assert_eq!(own.qad(), RelayQad::Off);
        let pool = own.for_pools();
        assert_eq!(pool.qad(), RelayQad::N0);
        let map = pool.relay_map();
        let n0_url: RelayUrl = iroh::defaults::prod::default_relay_map()
            .urls::<Vec<RelayUrl>>()
            .remove(0);
        assert!(map.get(&n0_url).unwrap().quic.is_some(), "{n0_url}");
        assert_eq!(
            map.get(&"https://relay.example.net".parse::<RelayUrl>().unwrap())
                .unwrap()
                .auth_token
                .as_deref(),
            Some("tok3n")
        );

        // a config stripped of the table starts on n0's relays alone
        let stripped = parse("relays = \"n0\"").unwrap();
        assert!(stripped.pools.is_some());
        assert_eq!(relays(&stripped), LinkRelays::N0(None));

        // the key's old home on [pools] names its new one
        let err = Config::parse(&format!(
            "[fleet]\nenabled = true\n[fleet.iroh]\n{pools}private_relay_qad = \"n0\"\n"
        ))
        .unwrap_err();
        assert!(err.contains("[fleet.iroh.private_relay] pool_qad"), "{err}");
    }

    #[test]
    fn ntfy_config_uses_server_default_and_normalizes_trailing_slashes() {
        let config = Config::parse("[notify.ntfy]\ntopic = \"homebased_k7q2xm4p\"\n").unwrap();
        let ntfy = config.notify.ntfy.unwrap();
        assert_eq!(ntfy.topic().as_str(), "homebased_k7q2xm4p");
        assert_eq!(ntfy.server(), "https://ntfy.sh");
        assert_eq!(ntfy.token_file(), None);

        let config = Config::parse(
            "[notify.ntfy]\ntopic = \"homebased\"\nserver = \"https://ntfy.example/\"\ntoken_file = \"~/.config/homebased/token\"\n",
        )
        .unwrap();
        let ntfy = config.notify.ntfy.unwrap();
        assert_eq!(ntfy.server(), "https://ntfy.example");
        assert_eq!(
            ntfy.token_file(),
            Some(Path::new("~/.config/homebased/token"))
        );
    }

    #[test]
    fn rejects_bad_ntfy_topic_server_and_unknown_fields() {
        let bad_topic = Config::parse("[notify.ntfy]\ntopic = \"not valid\"\n").unwrap_err();
        assert!(bad_topic.contains("notify.ntfy.topic"));

        let bad_server = Config::parse(
            "[notify.ntfy]\ntopic = \"homebased\"\nserver = \"ftp://ntfy.example\"\n",
        )
        .unwrap_err();
        assert!(bad_server.contains("http:// or https://"));

        let unknown =
            Config::parse("[notify.ntfy]\ntopic = \"homebased\"\ntopci = \"typo\"\n").unwrap_err();
        assert!(unknown.contains("topci"));
    }

    #[test]
    fn missing_default_file_is_default_but_missing_explicit_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let default_location = ConfigLocation::Default(path.clone());
        assert_eq!(default_location.load().unwrap(), Config::default());
        assert_eq!(
            default_location.validated_host_unit_override().unwrap(),
            None
        );
        let err = ConfigLocation::Explicit(path).load().unwrap_err();
        assert_eq!(err.code(), "config_invalid");
    }

    #[test]
    fn explicit_path_wins() {
        let location = ConfigLocation::resolve(Some(PathBuf::from("/etc/hb.toml"))).unwrap();
        assert_eq!(
            location,
            ConfigLocation::Explicit(PathBuf::from("/etc/hb.toml"))
        );
    }

    #[test]
    fn host_unit_override_is_absolute_and_validated() {
        let dir = tempfile::Builder::new()
            .prefix("homebased-config-")
            .tempdir_in(".")
            .unwrap();
        let path = dir.path().join("config.toml");
        fs::write(&path, "[fleet]\nenabled = false\n").unwrap();
        let relative = PathBuf::from(dir.path().file_name().unwrap()).join("config.toml");

        let override_path = ConfigLocation::Explicit(relative)
            .validated_host_unit_override()
            .unwrap()
            .unwrap();
        assert!(override_path.is_absolute());
        assert!(override_path.ends_with("config.toml"));
    }

    #[test]
    fn host_unit_override_rejects_invalid_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(&path, "[fleet]\nenabeld = true\n").unwrap();

        let err = ConfigLocation::Explicit(path)
            .validated_host_unit_override()
            .unwrap_err();
        assert_eq!(err.code(), "config_invalid");
    }
}
