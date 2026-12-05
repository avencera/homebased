//! Linux user systemd unit.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::config::CONFIG_ENV;
use crate::error::AppError;
use crate::home::Home;
use crate::install::{
    HostUnitState, WEB_LISTEN_ENV, agent_paths, binary_path, classify_configured_home,
    installer_path, web_listen_env,
};

/// Unit file path.
#[must_use]
pub fn unit_path() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join(".config/systemd/user/homebased.service")
}

/// Inspect whether the installed unit belongs to `home`.
pub fn inspect_host_unit(home: &Home) -> Result<HostUnitState, AppError> {
    inspect_host_unit_at(home, &unit_path())
}

fn inspect_host_unit_at(home: &Home, path: &Path) -> Result<HostUnitState, AppError> {
    if !path.exists() {
        return Ok(HostUnitState::Absent);
    }
    let text = std::fs::read_to_string(path)?;
    Ok(classify_configured_home(home, parse_unit_home(&text)))
}

/// Decode the `--home` path from unit text. `None` means absent, ambiguous, or
/// unrecognized daemon invocation.
pub(crate) fn parse_unit_home(text: &str) -> Option<PathBuf> {
    let mut service_sections = 0;
    let mut in_service = false;
    let mut exec_starts = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line == "[Service]" {
            service_sections += 1;
            in_service = true;
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            in_service = false;
            continue;
        }
        if let Some(exec_start) = line.strip_prefix("ExecStart=") {
            if !in_service {
                return None;
            }
            exec_starts.push(exec_start);
        }
    }
    if service_sections != 1 {
        return None;
    }
    match exec_starts.as_slice() {
        [one] => home_from_daemon_argv(&split_exec_args(one)?),
        _ => None,
    }
}

/// Render the unit with an optional explicit config file, keeping the
/// dashboard bind of the installed unit
pub fn render(home: &Home, config: Option<&Path>) -> Result<String, AppError> {
    let installed = std::fs::read_to_string(unit_path()).unwrap_or_default();
    // another home's unit is not this install's to inherit a dashboard from
    let same_home =
        classify_configured_home(home, parse_unit_home(&installed)) == HostUnitState::SelectedHome;
    render_with(
        home,
        config,
        installed_web_listen(&installed).filter(|_| same_home),
    )
}

/// Dashboard bind from unit text, as [`render`] writes it
fn installed_web_listen(text: &str) -> Option<String> {
    let prefix = format!("Environment={WEB_LISTEN_ENV}=");
    text.lines()
        .find_map(|line| line.trim().strip_prefix(prefix.as_str()))
        .map(str::to_owned)
}

/// Render the unit; `installed_listen` is the installed unit's dashboard bind
fn render_with(
    home: &Home,
    config: Option<&Path>,
    installed_listen: Option<String>,
) -> Result<String, AppError> {
    let bin = binary_path()?;
    let home = std::path::absolute(home.root())?;
    let mut env_lines = String::new();
    env_lines.push_str(&format!(
        "Environment={}\n",
        quote_systemd_environment("PATH", &installer_path())?
    ));
    for (key, path) in agent_paths() {
        env_lines.push_str(&format!(
            "Environment={}\n",
            quote_systemd_environment(key, &path.display().to_string())?
        ));
    }
    if let Some((key, value)) = web_listen_env(installed_listen)? {
        env_lines.push_str(&format!("Environment={key}={value}\n"));
    }
    if let Some(path) = config {
        env_lines.push_str(&format!(
            "Environment={}\n",
            quote_systemd_environment(CONFIG_ENV, &path.display().to_string())?
        ));
    }
    // `OOMPolicy=stop`, the default, stops the daemon whenever the kernel
    // OOM-kills any task in its cgroup, and every running task then waits for a
    // restart to be adopted again; the task that was killed already ends alone
    Ok(format!(
        "[Unit]\n\
         Description=homebased task supervisor\n\
         After=default.target\n\
         \n\
         [Service]\n\
         ExecStart={} daemon serve --home {}\n\
         KillMode=process\n\
         OOMPolicy=continue\n\
         Restart=on-failure\n\
         TimeoutStopSec=15\n\
         {env_lines}\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        quote_systemd_argument(&bin.display().to_string(), false)?,
        quote_systemd_argument(&home.display().to_string(), true)?,
    ))
}

/// Write, verify, enable, and start with an optional explicit config file.
pub fn install(home: &Home, config: Option<&Path>) -> Result<(), AppError> {
    let text = render(home, config)?;
    let path = unit_path();
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(&path, &text)?;
    verify(&path)?;
    run_systemctl(&["daemon-reload"])?;
    run_systemctl(&["enable", "--now", "homebased.service"])?;
    warn_linger();
    Ok(())
}

/// Disable and remove the unit file. Does not delete the database.
pub fn uninstall() -> Result<(), AppError> {
    // uninstall must succeed even when the unit was never enabled
    let _ = run_systemctl(&["disable", "--now", "homebased.service"]);
    let path = unit_path();
    if path.exists() {
        std::fs::remove_file(path)?;
    }
    // a stale generation only matters to systemd, not to this command's result
    let _ = run_systemctl(&["daemon-reload"]);
    Ok(())
}

/// `systemctl --user stop`.
pub fn host_stop() -> Result<(), AppError> {
    run_systemctl(&["stop", "homebased.service"])
}

/// `systemctl --user daemon-reload`, then `restart`.
pub fn host_restart() -> Result<(), AppError> {
    // an update may leave a unit file newer than the loaded one; restart must start from the file
    run_systemctl(&["daemon-reload"])?;
    run_systemctl(&["restart", "homebased.service"])
}

/// Drop-in homebased writes, and later removes, to set `OOMPolicy=continue`
/// on a unit whose own files leave it unset
#[must_use]
pub fn oom_policy_drop_in_path() -> PathBuf {
    let mut dir = unit_path().into_os_string();
    dir.push(".d");
    PathBuf::from(dir).join("homebased-oom-policy.conf")
}

/// The whole text of [`oom_policy_drop_in_path`]; a file there with other
/// text is not homebased's, so it is neither replaced nor removed
const OOM_POLICY_DROP_IN: &str = "\
# Written by homebased, which removes it once the unit or another drop-in sets
# OOMPolicy. Tasks share the daemon's cgroup, so under systemd's default
# OOMPolicy=stop a task the kernel kills at MemoryMax stops the daemon too
[Service]
OOMPolicy=continue
";

/// The files systemd loaded homebased.service from, as
/// `systemctl show -p FragmentPath -p DropInPaths` prints them
#[derive(Debug, PartialEq, Eq)]
struct LoadedUnit {
    fragment: PathBuf,
    /// In the order systemd applies them, so a later one wins
    drop_ins: Vec<PathBuf>,
}

impl LoadedUnit {
    fn parse(show: &str) -> Result<Self, String> {
        let mut fragment = None;
        let mut drop_ins = Vec::new();
        for line in show.lines() {
            match line.split_once('=') {
                Some(("FragmentPath", value)) if !value.is_empty() => {
                    fragment = Some(PathBuf::from(value));
                }
                // systemd separates drop-in paths with spaces and does not
                // quote them; a path with a space splits into paths that fail
                // to read, which leaves the unit alone
                Some(("DropInPaths", value)) => {
                    drop_ins.extend(value.split_whitespace().map(PathBuf::from));
                }
                _ => {}
            }
        }
        let fragment = fragment.ok_or("no FragmentPath in systemctl show output")?;
        Ok(Self { fragment, drop_ins })
    }
}

/// The value of the last `OOMPolicy` assignment in a unit file's
/// `[Service]` sections, the one systemd applies
fn service_oom_policy(text: &str) -> Option<String> {
    let mut in_service = false;
    let mut policy = None;
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_service = line == "[Service]";
            continue;
        }
        if !in_service {
            continue;
        }
        if let Some((key, value)) = line.split_once('=')
            && key.trim_end() == "OOMPolicy"
        {
            policy = Some(value.trim().to_owned());
        }
    }
    policy
}

/// What keeping a task's OOM kill from stopping the daemon takes
#[derive(Debug, PartialEq, Eq)]
enum OomPolicyRepair {
    /// The loaded unit is not the one at [`unit_path`], so it is not changed
    OtherUnit,
    /// A unit file could not be read, so whether it sets a policy is unknown
    Unreadable {
        path: PathBuf,
        error: String,
    },
    /// Nothing to change; carries a policy other than `continue` that the
    /// unit or a drop-in sets, to report
    Keep {
        chosen: Option<String>,
    },
    AddDropIn,
    /// The drop-in is on disk but systemd has not loaded it
    Reload,
    /// The unit or another drop-in now sets this policy, which homebased's
    /// drop-in would override
    RemoveDropIn {
        chosen: String,
    },
}

/// Decide from the loaded unit's files, read through `read`
fn oom_policy_repair(
    loaded: &LoadedUnit,
    unit: &Path,
    ours: &Path,
    read: impl Fn(&Path) -> std::io::Result<String>,
) -> OomPolicyRepair {
    if loaded.fragment != unit {
        return OomPolicyRepair::OtherUnit;
    }
    let ours_on_disk = match read(ours) {
        Ok(text) => text == OOM_POLICY_DROP_IN,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            return OomPolicyRepair::Unreadable {
                path: ours.to_path_buf(),
                error: error.to_string(),
            };
        }
    };
    let mut chosen = None;
    let files = std::iter::once(&loaded.fragment).chain(&loaded.drop_ins);
    for path in files.filter(|path| !(ours_on_disk && path.as_path() == ours)) {
        match read(path) {
            Ok(text) => chosen = service_oom_policy(&text).or(chosen),
            Err(error) => {
                return OomPolicyRepair::Unreadable {
                    path: path.clone(),
                    error: error.to_string(),
                };
            }
        }
    }
    match (chosen, ours_on_disk) {
        (Some(chosen), true) => OomPolicyRepair::RemoveDropIn { chosen },
        (Some(chosen), false) => OomPolicyRepair::Keep {
            chosen: Some(chosen).filter(|chosen| chosen != "continue"),
        },
        // a reload that failed after the write left it on disk but unloaded
        (None, true) if !loaded.drop_ins.iter().any(|path| path == ours) => OomPolicyRepair::Reload,
        (None, true) => OomPolicyRepair::Keep { chosen: None },
        (None, false) => OomPolicyRepair::AddDropIn,
    }
}

/// Make this daemon's unit keep running when the kernel OOM-kills a task
///
/// The daemon calls this at startup when the installed unit serves its
/// home, so the first start of a new release repairs a unit an earlier
/// release installed, whichever binary ran `update`. systemd applies a
/// reloaded `OOMPolicy` to the running unit. Best effort: a failure is a
/// warning and the daemon starts anyway
pub async fn keep_task_oom_kills_from_the_daemon() {
    use tracing::{info, warn};

    let loaded = systemctl_bounded(&[
        "show",
        "homebased.service",
        "-p",
        "FragmentPath",
        "-p",
        "DropInPaths",
    ])
    .await
    .and_then(|stdout| LoadedUnit::parse(&stdout));
    let loaded = match loaded {
        Ok(loaded) => loaded,
        Err(message) => {
            warn!("cannot read homebased.service's unit files: {message}");
            return;
        }
    };
    let ours = oom_policy_drop_in_path();
    let repair = oom_policy_repair(&loaded, &unit_path(), &ours, |path| {
        std::fs::read_to_string(path)
    });
    let changed = match repair {
        OomPolicyRepair::OtherUnit => return,
        OomPolicyRepair::Reload => Ok(format!("loaded {}", ours.display())),
        OomPolicyRepair::Unreadable { path, error } => {
            warn!(
                "OOMPolicy left as is: cannot read {}: {error}",
                path.display()
            );
            return;
        }
        OomPolicyRepair::Keep { chosen: None } => return,
        OomPolicyRepair::Keep {
            chosen: Some(chosen),
        } => {
            warn!(
                "homebased.service sets OOMPolicy={chosen}, so a task killed at its \
                 memory cap stops the daemon; set OOMPolicy=continue"
            );
            return;
        }
        OomPolicyRepair::RemoveDropIn { chosen } => std::fs::remove_file(&ours).map(|()| {
            if chosen != "continue" {
                warn!(
                    "homebased.service sets OOMPolicy={chosen}, so a task killed at its \
                     memory cap stops the daemon; set OOMPolicy=continue"
                );
            }
            format!(
                "removed {}: the unit sets OOMPolicy={chosen}",
                ours.display()
            )
        }),
        OomPolicyRepair::AddDropIn => ours
            .parent()
            .map_or(Ok(()), std::fs::create_dir_all)
            .and_then(|()| {
                // never replace a file this check did not see
                std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&ours)
            })
            .and_then(|mut file| {
                std::io::Write::write_all(&mut file, OOM_POLICY_DROP_IN.as_bytes())
            })
            .map(|()| {
                format!(
                    "added {} so a task killed for memory no longer stops the daemon",
                    ours.display()
                )
            }),
    };
    match changed {
        Ok(message) => match systemctl_bounded(&["daemon-reload"]).await {
            Ok(_) => info!("{message}"),
            Err(err) => warn!("{message}, but {err}"),
        },
        Err(err) => warn!("OOMPolicy drop-in {}: {err}", ours.display()),
    }
}

/// `systemctl --user <args>`'s stdout, failing on a non-zero exit or after
/// [`SYSTEMCTL_TIMEOUT`], when the process is killed
async fn systemctl_bounded(args: &[&str]) -> Result<String, String> {
    let run = tokio::process::Command::new("systemctl")
        .arg("--user")
        .args(args)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(SYSTEMCTL_TIMEOUT, run).await {
        Err(_) => Err(format!(
            "systemctl {args:?} still running after {}s",
            SYSTEMCTL_TIMEOUT.as_secs()
        )),
        Ok(Err(err)) => Err(format!("systemctl {args:?}: {err}")),
        Ok(Ok(out)) if !out.status.success() => Err(format!(
            "systemctl {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )),
        Ok(Ok(out)) => Ok(String::from_utf8_lossy(&out.stdout).into_owned()),
    }
}

/// How long one `systemctl` call may hold up daemon startup
const SYSTEMCTL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

fn verify(path: &Path) -> Result<(), AppError> {
    let out = Command::new("systemd-analyze")
        .args(["--user", "verify"])
        .arg(path)
        .output();
    match out {
        Ok(out) if out.status.success() => Ok(()),
        Ok(out) => Err(AppError::UnitInvalid {
            message: String::from_utf8_lossy(&out.stderr).into_owned(),
        }),
        Err(err) => Err(AppError::UnitInvalid {
            message: format!("systemd-analyze: {err}"),
        }),
    }
}

fn run_systemctl(args: &[&str]) -> Result<(), AppError> {
    let status = Command::new("systemctl")
        .arg("--user")
        .args(args)
        .status()
        .map_err(|err| AppError::Internal {
            message: format!("systemctl: {err}"),
        })?;
    if status.success() {
        Ok(())
    } else {
        Err(AppError::Internal {
            message: format!("systemctl {args:?} failed"),
        })
    }
}

fn warn_linger() {
    let out = Command::new("loginctl")
        .args(["show-user", "-p", "Linger"])
        .output();
    if let Ok(out) = out {
        let text = String::from_utf8_lossy(&out.stdout);
        if text.contains("Linger=no") {
            eprintln!(
                "warning: user lingering is off; `loginctl enable-linger` so homebased starts at login"
            );
        }
    }
}

fn quote_systemd_environment(key: &str, value: &str) -> Result<String, AppError> {
    if value.chars().any(char::is_control) {
        return Err(AppError::UnitInvalid {
            message: "systemd cannot store a config path with control characters".into(),
        });
    }

    let mut quoted = format!("{key}=\"");
    for character in value.chars() {
        match character {
            '\\' => quoted.push_str("\\\\"),
            '"' => quoted.push_str("\\\""),
            // systemd expands percent specifiers in unit-file values
            '%' => quoted.push_str("%%"),
            character => quoted.push(character),
        }
    }
    quoted.push('"');
    Ok(quoted)
}

/// Quote one literal `ExecStart` argument without variable or specifier expansion
fn quote_systemd_argument(value: &str, expand_environment: bool) -> Result<String, AppError> {
    if value.chars().any(char::is_control) {
        return Err(AppError::UnitInvalid {
            message: "systemd paths cannot contain control characters".into(),
        });
    }
    let mut quoted = String::from("\"");
    for character in value.chars() {
        match character {
            '\\' => quoted.push_str("\\\\"),
            '"' => quoted.push_str("\\\""),
            '%' => quoted.push_str("%%"),
            // systemd expands variables in argv, but not in the executable path
            '$' if expand_environment => quoted.push_str("$$"),
            character => quoted.push(character),
        }
    }
    quoted.push('"');
    Ok(quoted)
}

/// Read literal arguments in generated units and older unquoted units
///
/// Other expansions or escapes are refused so an unknown invocation cannot
/// claim ownership of the selected home
fn split_exec_args(rest: &str) -> Option<Vec<String>> {
    let mut characters = rest.chars().peekable();
    let mut args = Vec::new();
    while characters.peek().is_some() {
        while characters
            .peek()
            .is_some_and(|character| character.is_whitespace())
        {
            characters.next();
        }
        let Some(&first) = characters.peek() else {
            break;
        };
        let quote = matches!(first, '"' | '\'').then_some(first);
        if quote.is_some() {
            characters.next();
        }
        let mut argument = String::new();
        let mut closed = quote.is_none();
        while let Some(character) = characters.next() {
            if quote == Some(character) {
                closed = true;
                if characters
                    .peek()
                    .is_some_and(|character| !character.is_whitespace())
                {
                    return None;
                }
                break;
            }
            if quote.is_none() && character.is_whitespace() {
                break;
            }
            match character {
                '\\' => {
                    let escaped = characters.next()?;
                    if !matches!(escaped, '\\' | '"' | '\'') {
                        return None;
                    }
                    argument.push(escaped);
                }
                '$' if args.is_empty() => argument.push(character),
                '%' | '$' => {
                    if characters.next()? != character {
                        return None;
                    }
                    argument.push(character);
                }
                character if character.is_control() || matches!(character, '"' | '\'') => {
                    return None;
                }
                character => argument.push(character),
            }
        }
        if !closed {
            return None;
        }
        args.push(argument);
    }
    Some(args)
}

fn home_from_daemon_argv(args: &[String]) -> Option<PathBuf> {
    // require the exact shape generated by render so unrelated commands cannot claim ownership
    let [_, daemon, serve, flag, home] = args else {
        return None;
    };
    if daemon != "daemon" || serve != "serve" || flag != "--home" || home.is_empty() {
        return None;
    }
    Some(PathBuf::from(home))
}

#[cfg(test)]
mod tests {
    #[test]
    fn bugfix_unit_round_trips_quoted_home_and_binary_paths() {
        assert_eq!(
            super::quote_systemd_argument("/opt/my $tools/homebased", false).unwrap(),
            r#""/opt/my $tools/homebased""#
        );
        let path = PathBuf::from("/tmp/state with space");
        let home = Home::resolve(Some(path.clone())).unwrap();
        let text = render_with(&home, None, None).unwrap();
        assert_eq!(parse_unit_home(&text), Some(path));
        assert_eq!(
            parse_unit_home(&sample_unit(
                r#""/opt/my $tools/homebased""#,
                r#""/tmp/a \"b\" \\ c $$value %%i""#
            )),
            Some(PathBuf::from(r#"/tmp/a "b" \ c $value %i"#))
        );
    }

    use std::path::{Path, PathBuf};

    use super::{
        inspect_host_unit_at, installed_web_listen, parse_unit_home, quote_systemd_environment,
        render_with,
    };
    use crate::config::CONFIG_ENV;
    use crate::home::Home;
    use crate::install::{HostUnitState, WEB_LISTEN_ENV, classify_configured_home};

    fn sample_unit(bin: &str, home: &str) -> String {
        format!(
            "[Unit]\n\
             Description=homebased task supervisor\n\
             After=default.target\n\
             \n\
             [Service]\n\
             ExecStart={bin} daemon serve --home {home}\n\
             KillMode=process\n\
             Restart=on-failure\n\
             TimeoutStopSec=15\n\
             Environment=PATH=/usr/bin\n\
             Environment=HOMEBASED_WEB_LISTEN=127.0.0.1:9\n\
             \n\
             [Install]\n\
             WantedBy=default.target\n"
        )
    }

    #[test]
    fn unit_contains_required_fields() {
        let home = Home::resolve(Some(PathBuf::from("/tmp/hb-state"))).unwrap();
        let text = render_with(&home, None, None).unwrap();
        assert!(text.contains("KillMode=process"), "{text}");
        assert!(text.contains("OOMPolicy=continue"), "{text}");
        assert!(
            !text.lines().any(|line| line.starts_with("ExecStop=")),
            "{text}"
        );
        assert!(text.contains("ExecStart="), "{text}");
        assert!(
            text.contains("daemon serve --home \"/tmp/hb-state\""),
            "{text}"
        );
        assert!(text.contains("Environment=PATH="), "{text}");
        assert!(
            !text.contains(&format!("Environment={CONFIG_ENV}=")),
            "{text}"
        );
        assert!(text.contains("WantedBy=default.target"), "{text}");
        assert!(text.contains("Restart=on-failure"), "{text}");
        assert!(text.contains("TimeoutStopSec=15"), "{text}");
        let exec = text.lines().find(|l| l.starts_with("ExecStart=")).unwrap();
        assert!(exec.contains("/homebased") || exec.starts_with("ExecStart=/"));
    }

    #[test]
    fn unit_quotes_explicit_config_path_in_environment() {
        let home = Home::resolve(Some(PathBuf::from("/tmp/hb-state"))).unwrap();
        let config = Path::new("/tmp/config with \"quotes\" \\ and $value %specifier.toml");

        let text = render_with(&home, Some(config), None).unwrap();

        assert!(
            text.lines().any(|line| line
                == format!(
                    "Environment={}",
                    quote_systemd_environment(CONFIG_ENV, &config.display().to_string()).unwrap()
                )),
            "{text}"
        );
        assert_eq!(parse_unit_home(&text), Some(PathBuf::from("/tmp/hb-state")));
        assert_eq!(
            quote_systemd_environment(CONFIG_ENV, "/tmp/a \"b\" \\ $HOME %i").unwrap(),
            r#"HOMEBASED_CONFIG="/tmp/a \"b\" \\ $HOME %%i""#
        );
        assert!(quote_systemd_environment(CONFIG_ENV, "/tmp/config\n.toml").is_err());
    }

    #[test]
    fn unit_makes_a_relative_home_absolute() {
        let home = Home::resolve(Some(PathBuf::from("relative-state"))).unwrap();
        let expected = std::path::absolute(home.root()).unwrap();
        let text = render_with(&home, None, None).unwrap();
        assert!(
            text.contains(&format!("daemon serve --home \"{}\"", expected.display())),
            "{text}"
        );
    }

    #[test]
    fn parse_selected_home_from_generated_shape() {
        let text = sample_unit("/opt/homebased", "/tmp/hb-state");
        assert_eq!(parse_unit_home(&text), Some(PathBuf::from("/tmp/hb-state")));
    }

    #[test]
    fn parse_ignores_binary_and_environment_changes() {
        let a = sample_unit("/old/homebased", "/tmp/hb-state");
        let b = sample_unit("/new/homebased", "/tmp/hb-state");
        assert_eq!(parse_unit_home(&a), parse_unit_home(&b));
        assert!(a.contains("HOMEBASED_WEB_LISTEN"));
        assert_eq!(parse_unit_home(&a), Some(PathBuf::from("/tmp/hb-state")));
    }

    #[test]
    fn reinstall_keeps_the_installed_dashboard_bind() {
        // the installing shell's variable wins, so this only holds without it
        if std::env::var_os(WEB_LISTEN_ENV).is_some() {
            return;
        }
        let home = Home::resolve(Some(PathBuf::from("/tmp/hb-state"))).unwrap();
        let installed = sample_unit("/opt/homebased", "/tmp/hb-state");

        let text = render_with(&home, None, installed_web_listen(&installed)).unwrap();

        assert!(
            text.lines()
                .any(|line| line == "Environment=HOMEBASED_WEB_LISTEN=127.0.0.1:9"),
            "{text}"
        );
        let text = render_with(&home, None, Some("not a bind".into())).unwrap();
        assert!(!text.contains(WEB_LISTEN_ENV), "{text}");
    }

    #[test]
    fn parse_other_home() {
        let text = sample_unit("/usr/bin/homebased", "/tmp/other-home");
        let selected = Home::resolve(Some(PathBuf::from("/tmp/selected-home"))).unwrap();
        assert_eq!(
            classify_configured_home(&selected, parse_unit_home(&text)),
            HostUnitState::OtherHome {
                configured: PathBuf::from("/tmp/other-home"),
            }
        );
    }

    #[test]
    fn parse_rejects_malformed_and_ambiguous() {
        assert_eq!(parse_unit_home("Description=no exec\n"), None);
        assert_eq!(
            parse_unit_home("ExecStart=/bin/homebased daemon serve --home /tmp/a\n"),
            None
        );
        assert_eq!(
            parse_unit_home("ExecStart=/bin/homebased serve --home /tmp/x\n"),
            None
        );
        assert_eq!(
            parse_unit_home(
                "ExecStart=/bin/homebased daemon serve --home /tmp/a\n\
                 ExecStart=/bin/homebased daemon serve --home /tmp/b\n"
            ),
            None
        );
        assert_eq!(
            parse_unit_home(
                "ExecStart=/bin/homebased daemon serve --home /tmp/a daemon serve --home /tmp/b\n"
            ),
            None
        );
        assert_eq!(
            parse_unit_home("ExecStart=/bin/echo daemon serve --home /tmp/a extra\n"),
            None
        );
        assert_eq!(
            parse_unit_home(
                "ExecStart=/bin/homebased daemon serve --home /tmp/a\n\
                 ExecStart=/usr/bin/other\n"
            ),
            None
        );
        assert_eq!(parse_unit_home("ExecStart=/usr/bin/sleep 10\n"), None);
    }

    #[test]
    fn inspect_absent_and_selected() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir_all(&state).unwrap();
        let home = Home::resolve(Some(state.clone())).unwrap();
        let unit = dir.path().join("homebased.service");
        assert_eq!(
            inspect_host_unit_at(&home, &unit).unwrap(),
            HostUnitState::Absent
        );

        std::fs::write(
            &unit,
            sample_unit("/usr/bin/homebased", state.to_str().unwrap()),
        )
        .unwrap();
        assert_eq!(
            inspect_host_unit_at(&home, &unit).unwrap(),
            HostUnitState::SelectedHome
        );

        std::fs::write(&unit, "not a unit\n").unwrap();
        assert_eq!(
            inspect_host_unit_at(&home, &unit).unwrap(),
            HostUnitState::Unrecognized
        );
    }
}
