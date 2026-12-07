//! What a temporary machine runs at boot
//!
//! cloudlease writes `lease.json`, then writes these files and runs these
//! commands. The script installs the static Homebased release that matches
//! the coordinator and starts its daemon on loopback; the daemon dials the
//! coordinator's iroh endpoint and joins. Nothing here is secret except the
//! single-use join token and, when the coordinator has one, its private
//! relay's token, which every machine needs to reach a coordinator homed on
//! that relay. Both sit in owner-only files, and [`BootFile`]'s `Debug` omits
//! file contents; cloudlease's boot script writes them without echoing them

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

use serde::{Deserialize, Serialize};

use super::{JoinToken, PoolName, SlotId};
use crate::fleet::iroh::{LinkAddr, LinkRelays, PrivateRelay};
use crate::machine::MachineName;

/// Where cloudlease writes the machine's lease credential
pub const LEASE_FILE: &str = "/etc/cloudlease/lease.json";

/// Where the boot data puts the machine's Homebased config
pub const CONFIG_FILE: &str = "/etc/homebased/config.toml";

/// Where the boot data puts the coordinator's private relay token
pub const RELAY_TOKEN_FILE: &str = "/etc/homebased/relay-token";

const SCRIPT_FILE: &str = "/usr/local/lib/homebased/boot.sh";
const UNIT_FILE: &str = "/etc/systemd/system/homebased.service";

/// Loopback address where a temporary machine's Fleet reaches its coordinator
pub const DEFAULT_LINK_LISTEN: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 7678));

/// Systemd `[Unit]` start-limit settings shared by host and temporary-machine units
///
/// With `RestartSec=2`, allowing 10 restarts per 60s lets transient failures
/// recover without immediately exhausting systemd's default 5-in-10s limit
pub(crate) const SYSTEMD_UNIT_START_LIMITS: &str = "\
StartLimitIntervalSec=60
StartLimitBurst=10
";

/// Systemd `[Service]` worker-lifetime and restart settings shared by host and
/// temporary-machine units
///
/// `KillMode=process` keeps task and CI workers alive across daemon restarts;
/// `OOMPolicy=continue` prevents a kernel OOM kill of one worker in the cgroup
/// from taking down the daemon
pub(crate) const SYSTEMD_SERVICE_LIFETIME: &str = "\
KillMode=process
OOMPolicy=continue
Restart=on-failure
RestartSec=2
TimeoutStopSec=15
";

/// Loopback address a temporary machine's daemon serves its own API on; the
/// coordinator reaches it over the link
const MACHINE_WEB_LISTEN: &str = "127.0.0.1:7677";

/// Where a temporary machine gets the Homebased it installs
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum MachineInstall {
    /// A GitHub release, such as `0.37.0`, checked against the `.sha256` of
    /// the same release
    Release {
        /// Release version, without the `v`
        version: String,
    },
    /// One archive the coordinator pins by its sha256, for a build that has
    /// no release; the archive must hold the Linux build for the machine's
    /// architecture
    Archive {
        /// `https` URL of the `.tar.gz`
        url: String,
        /// Its sha256, 64 lowercase hex digits
        sha256: String,
    },
}

impl MachineInstall {
    /// A release install, checking that `version` looks like one
    pub fn release(version: &str) -> Result<Self, String> {
        let version = version.trim_start_matches('v');
        let semver_like = !version.is_empty()
            && version
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'+'));
        if !semver_like {
            return Err(format!("{version:?} is not a release version"));
        }
        Ok(Self::Release {
            version: version.to_owned(),
        })
    }

    /// An archive install, checking that the URL is safe to quote in the boot
    /// script and that the digest is a sha256
    pub fn archive(url: &str, sha256: &str) -> Result<Self, String> {
        // the script single-quotes the URL, so it may hold no quote, and no
        // whitespace or control character that could end the line
        let quotable = !url
            .chars()
            .any(|ch| ch == '\'' || ch.is_whitespace() || ch.is_control());
        if !url.starts_with("https://") || !quotable {
            return Err(format!(
                "the archive URL must be https with no quotes or whitespace, got {url:?}"
            ));
        }
        let sha256 = sha256.to_ascii_lowercase();
        if sha256.len() != 64 || !sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(format!("{sha256:?} is not a sha256 of 64 hex digits"));
        }
        Ok(Self::Archive {
            url: url.to_owned(),
            sha256,
        })
    }

    /// The boot script that installs and starts Homebased
    fn script(&self) -> String {
        let fetch = match self {
            Self::Release { version } => RELEASE_FETCH.replace("@VERSION@", version),
            Self::Archive { url, sha256 } => ARCHIVE_FETCH
                .replace("@URL@", url)
                .replace("@SHA256@", sha256),
        };
        format!("{fetch}{INSTALL}")
    }
}

/// One file cloudlease writes before running the boot commands
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootFile {
    /// Absolute path
    pub path: String,
    /// Octal mode, such as `0600`
    pub mode: String,
    /// UTF-8 content
    pub content: String,
}

// contents hold tokens, so debug output shows only their size
impl std::fmt::Debug for BootFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BootFile")
            .field("path", &self.path)
            .field("mode", &self.mode)
            .field("content_len", &self.content.len())
            .finish()
    }
}

/// The `boot` object of a machine create
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootPayload {
    /// Files to write, in order
    pub files: Vec<BootFile>,
    /// Commands to run in order, as root, each an argv
    pub run: Vec<Vec<String>>,
}

/// What one machine's boot data names
pub struct BootPlan<'a> {
    /// Its pool
    pub pool: &'a PoolName,
    /// Its slot
    pub slot: SlotId,
    /// Its Fleet name and hostname
    pub name: &'a MachineName,
    /// Its single-use join token
    pub join_token: &'a JoinToken,
    /// The coordinator's iroh endpoint
    pub hub: &'a LinkAddr,
    /// Relays the machine's endpoint uses, the coordinator's own, private
    /// relay and its token included
    pub relays: &'a LinkRelays<PrivateRelay>,
    /// Where it gets the Homebased it installs
    pub install: &'a MachineInstall,
    /// Free disk, in GiB, below which it admits no CI run
    pub min_free_disk_gib: u64,
}

impl BootPlan<'_> {
    /// The boot data for cloudlease
    #[must_use]
    pub fn render(&self) -> BootPayload {
        let token = self.relays.private().map(|private| BootFile {
            path: RELAY_TOKEN_FILE.into(),
            mode: "0600".into(),
            content: format!("{}\n", private.token().expose()),
        });
        BootPayload {
            files: token
                .into_iter()
                .chain([
                    BootFile {
                        path: CONFIG_FILE.into(),
                        mode: "0600".into(),
                        content: self.config(),
                    },
                    BootFile {
                        path: UNIT_FILE.into(),
                        mode: "0644".into(),
                        content: render_unit(),
                    },
                    BootFile {
                        path: SCRIPT_FILE.into(),
                        mode: "0755".into(),
                        content: self.install.script(),
                    },
                ])
                .collect(),
            run: vec![vec!["/bin/sh".into(), SCRIPT_FILE.into()]],
        }
    }

    /// The machine's `config.toml`
    #[must_use]
    pub fn config(&self) -> String {
        let relay = self
            .hub
            .relay
            .as_ref()
            .map(|url| format!("hub_relay = \"{url}\"\n"))
            .unwrap_or_default();
        let addrs: Vec<String> = self
            .hub
            .addrs
            .iter()
            .map(|addr| format!("\"{addr}\""))
            .collect();
        // the table names the token's file; the token itself never enters the config
        let private_relay = self
            .relays
            .private()
            .map(|private| {
                format!(
                    "\n[fleet.iroh.private_relay]\nurl = \"{}\"\ntoken_file = \"{RELAY_TOKEN_FILE}\"\nqad = \"{}\"\n",
                    private.url(),
                    private.qad()
                )
            })
            .unwrap_or_default();
        format!(
            r#"# written at boot by the pool's coordinator through cloudlease
[fleet]
enabled = true
machine_name = "{name}"

[fleet.discovery]
mdns = false

[fleet.iroh]
relays = {relays}
port = 0
{private_relay}
[temporary]
pool = "{pool}"
slot = "{slot}"
hub = "{hub}"
{relay}hub_addrs = [{addrs}]
join_token = "{token}"
lease_file = "{lease}"

[ci]
min_free_disk_gib = {min_free_disk_gib}
"#,
            name = self.name,
            pool = self.pool,
            slot = self.slot,
            hub = self.hub.id,
            addrs = addrs.join(", "),
            relays = self.relays.setting().to_toml(),
            token = self.join_token.expose(),
            lease = LEASE_FILE,
            min_free_disk_gib = self.min_free_disk_gib,
        )
    }
}

fn render_unit() -> String {
    format!(
        "[Unit]\n\
         Description=Homebased on a temporary machine\n\
         After=network-online.target\n\
         Wants=network-online.target\n\
         {SYSTEMD_UNIT_START_LIMITS}\
         \n\
         [Service]\n\
         Environment=HOME=/root\n\
         Environment=HOMEBASED_CONFIG=/etc/homebased/config.toml\n\
         Environment=HOMEBASED_WEB_LISTEN={MACHINE_WEB_LISTEN}\n\
         ExecStart=/usr/local/bin/homebased daemon serve\n\
         {SYSTEMD_SERVICE_LIFETIME}\
         \n\
         [Install]\n\
         WantedBy=multi-user.target\n"
    )
}

// the checksum comes from the same release as the archive, so it catches a
// corrupt download, not a compromised release
const RELEASE_FETCH: &str = r#"#!/bin/sh
set -eu
case "$(uname -m)" in
  x86_64) target=x86_64-unknown-linux-musl ;;
  aarch64 | arm64) target=aarch64-unknown-linux-musl ;;
  *) echo "homebased boot: unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac
tag=v@VERSION@
archive="homebased-$tag-$target.tar.gz"
base="https://github.com/avencera/homebased/releases/download/$tag"
work=$(mktemp -d)
curl -fsSL --retry 5 -o "$work/$archive" "$base/$archive"
# the release names the checksum after the target, without the archive suffix
curl -fsSL --retry 5 -o "$work/$archive.sha256" "$base/homebased-$tag-$target.sha256"
expected=$(cut -d ' ' -f 1 "$work/$archive.sha256")
"#;

// the coordinator pins the checksum, so the archive's host is not trusted
const ARCHIVE_FETCH: &str = r#"#!/bin/sh
set -eu
archive=homebased.tar.gz
work=$(mktemp -d)
curl -fsSL --retry 5 -o "$work/$archive" '@URL@'
expected=@SHA256@
"#;

const INSTALL: &str = r#"actual=$(sha256sum "$work/$archive" | cut -d ' ' -f 1)
if [ "$expected" != "$actual" ]; then
  echo "homebased boot: checksum mismatch for $archive" >&2
  exit 1
fi
tar -xzf "$work/$archive" -C "$work"
install -m 0755 "$(find "$work" -type f -name homebased | head -n 1)" /usr/local/bin/homebased
systemctl daemon-reload
systemctl enable --now homebased.service
"#;

#[cfg(test)]
mod tests {
    use super::*;

    fn hub() -> LinkAddr {
        LinkAddr {
            id: iroh::SecretKey::generate().public(),
            relay: Some("https://relay.example.com".parse().unwrap()),
            addrs: vec!["192.0.2.1:4433".parse().unwrap()],
        }
    }

    #[test]
    fn boot_data_carries_config_unit_and_script_and_parses_as_config() {
        let pool: PoolName = "afv".parse().unwrap();
        let slot = SlotId::new();
        let name = pool.machine_name(slot);
        let token = JoinToken::new("t0ken".into());
        let hub = hub();
        let plan = BootPlan {
            pool: &pool,
            slot,
            name: &name,
            join_token: &token,
            hub: &hub,
            relays: &LinkRelays::N0(None),
            install: &MachineInstall::release("v0.37.0").unwrap(),
            min_free_disk_gib: 3,
        };
        let payload = plan.render();
        let paths: Vec<&str> = payload
            .files
            .iter()
            .map(|file| file.path.as_str())
            .collect();
        assert_eq!(paths, [CONFIG_FILE, UNIT_FILE, SCRIPT_FILE]);
        assert!(payload.files[2].content.contains("tag=v0.37.0"));
        for file in &payload.files {
            assert!(
                !file.content.contains('@'),
                "unfilled template in {}",
                file.path
            );
        }
        assert!(
            payload.files[1]
                .content
                .contains("HOMEBASED_WEB_LISTEN=127.0.0.1:7677")
        );
        for setting in [
            "KillMode=process",
            "OOMPolicy=continue",
            "Restart=on-failure",
            "RestartSec=2",
            "TimeoutStopSec=15",
            "StartLimitIntervalSec=60",
            "StartLimitBurst=10",
        ] {
            assert!(
                payload.files[1].content.contains(setting),
                "pool boot unit missing {setting}:\n{}",
                payload.files[1].content
            );
        }

        let config = crate::config::Config::parse(&payload.files[0].content).unwrap();
        let temporary = config.temporary.clone().unwrap();
        assert_eq!(temporary.pool, pool);
        assert_eq!(temporary.slot, slot);
        assert_eq!(temporary.join_token.expose(), "t0ken");
        assert_eq!(temporary.hub, hub);
        assert_eq!(config.ci.min_free_disk, 3 << 30);
        let iroh = config.fleet_settings().unwrap().iroh.as_ref().unwrap();
        assert_eq!(iroh.relays, LinkRelays::N0(None));
        assert_eq!(config.machine_name, Some(name));
        // boot data stays well under cloudlease's 32 KiB limit
        assert!(serde_json::to_vec(&payload).unwrap().len() < 8 * 1024);
    }

    #[test]
    fn a_coordinators_private_relay_token_reaches_the_machine_only_in_an_owner_only_file() {
        use crate::fleet::iroh::{PrivateRelaySource, RelayQad, RelayToken};

        let secret = "relay-s3cret-token";
        let url: iroh::RelayUrl = "https://relay.example.net".parse().unwrap();
        // the coordinator homes on the private relay, its pool machines on n0
        let relays = LinkRelays::N0(Some(PrivateRelay::new(
            url.clone(),
            RelayToken::parse(secret).unwrap(),
            RelayQad::N0,
        )));
        let pool: PoolName = "afv".parse().unwrap();
        let slot = SlotId::new();
        let name = pool.machine_name(slot);
        let join_token = JoinToken::new("j0in-token".into());
        let hub = hub();
        let payload = BootPlan {
            pool: &pool,
            slot,
            name: &name,
            join_token: &join_token,
            hub: &hub,
            relays: &relays,
            install: &MachineInstall::release("v0.37.0").unwrap(),
            min_free_disk_gib: 3,
        }
        .render();

        // the token travels once, alone in its own owner-only file
        let paths: Vec<&str> = payload
            .files
            .iter()
            .map(|file| file.path.as_str())
            .collect();
        assert_eq!(
            paths,
            [RELAY_TOKEN_FILE, CONFIG_FILE, UNIT_FILE, SCRIPT_FILE]
        );
        assert_eq!(payload.files[0].mode, "0600");
        assert_eq!(payload.files[0].content, format!("{secret}\n"));
        let holding: Vec<&str> = payload
            .files
            .iter()
            .filter(|file| file.content.contains(secret))
            .map(|file| file.path.as_str())
            .collect();
        assert_eq!(holding, [RELAY_TOKEN_FILE]);

        // the machine's config names the relay and the token's file
        let config = crate::config::Config::parse(&payload.files[1].content).unwrap();
        let iroh = config.fleet_settings().unwrap().iroh.as_ref().unwrap();
        let source = PrivateRelaySource {
            url: url.clone(),
            token_file: RELAY_TOKEN_FILE.into(),
            qad: RelayQad::N0,
        };
        assert_eq!(iroh.relays, LinkRelays::N0(Some(source)));

        // the machine's daemon reads back the token the coordinator sent
        let dir = tempfile::tempdir().unwrap();
        let token_file = dir.path().join("relay-token");
        std::fs::write(&token_file, &payload.files[0].content).unwrap();
        let loaded = PrivateRelaySource {
            url,
            token_file,
            qad: RelayQad::N0,
        }
        .load()
        .unwrap();
        assert_eq!(loaded.token().expose(), secret);
        assert_eq!(loaded.qad(), RelayQad::N0);

        // debug output of the payload, as a store message or error shows
        // it, holds neither token
        let debug = format!("{payload:?}");
        assert!(!debug.contains(secret), "{debug}");
        assert!(!debug.contains("j0in-token"), "{debug}");
        assert!(debug.contains(RELAY_TOKEN_FILE), "{debug}");
    }

    #[test]
    fn archive_installs_are_checked_against_the_pinned_sha256() {
        assert!(MachineInstall::archive("http://example.com/hb.tar.gz", &"0".repeat(64)).is_err());
        assert!(MachineInstall::archive("https://example.com/a'b", &"0".repeat(64)).is_err());
        assert!(MachineInstall::archive("https://example.com/a b", &"0".repeat(64)).is_err());
        assert!(MachineInstall::archive("https://example.com/hb.tar.gz", "abc").is_err());
        assert!(MachineInstall::release("not a version").is_err());

        let url = "https://example.com/hb.tar.gz?X-Amz-Signature=ab&X-Amz-Expires=3600";
        let install = MachineInstall::archive(url, &"AB".repeat(32)).unwrap();
        let script = install.script();
        assert!(script.contains(&format!("'{url}'")), "{script}");
        assert!(
            script.contains(&format!("expected={}", "ab".repeat(32))),
            "{script}"
        );
        assert!(!script.contains("github.com"), "{script}");
    }

    /// Runs a rendered archive script with `curl`, `install`, and `systemctl`
    /// replaced, and returns whether it installed the binary
    #[cfg(target_os = "linux")]
    fn run_archive_script(archive: &std::path::Path, sha256: &str) -> bool {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        let installed = dir.path().join("installed");
        let stubs = [
            // curl -fsSL --retry 5 -o <out> <url>
            (
                "curl",
                format!("#!/bin/sh\ncp '{}' \"$5\"\n", archive.display()),
            ),
            (
                "install",
                format!("#!/bin/sh\ncp \"$3\" '{}'\n", installed.display()),
            ),
            ("systemctl", "#!/bin/sh\nexit 0\n".to_owned()),
        ];
        for (name, body) in stubs {
            let path = bin.join(name);
            std::fs::write(&path, body).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let install = MachineInstall::archive("https://example.com/hb.tar.gz", sha256).unwrap();
        let script = dir.path().join("boot.sh");
        std::fs::write(&script, install.script()).unwrap();
        let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        let status = std::process::Command::new("/bin/sh")
            .arg(&script)
            .env("PATH", path)
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        status.success() && installed.exists()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_archive_script_installs_only_the_archive_it_pinned() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("homebased"), "binary").unwrap();
        let archive = dir.path().join("hb.tar.gz");
        let packed = std::process::Command::new("tar")
            .arg("-czf")
            .arg(&archive)
            .arg("-C")
            .arg(dir.path())
            .arg("homebased")
            .status()
            .unwrap();
        assert!(packed.success());
        let digest = crate::queue::sha256_hex(&std::fs::read(&archive).unwrap());

        assert!(run_archive_script(&archive, &digest));
        assert!(!run_archive_script(&archive, &"0".repeat(64)));
    }
}
