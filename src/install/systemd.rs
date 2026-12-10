//! Linux user systemd unit.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::config::CONFIG_ENV;
use crate::error::AppError;
use crate::home::{Home, LockMode, flock_exclusive};
use crate::install::{
    HostUnitState, WEB_LISTEN_ENV, agent_paths, binary_path, classify_configured_home,
    installer_path, web_listen_env,
};
use crate::pool::boot::SYSTEMD_SERVICE_LIFETIME;

/// Unit file path.
#[must_use]
pub fn unit_path() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join(".config/systemd/user/homebased.service")
}

/// Exclusive hold on the unit file, shared by every process that reads the
/// unit to decide what to write back
///
/// `daemon install` runs in its own process and a daemon of another home can
/// start at the same time, so an in-process lock would not serialize them. The
/// lock is a sibling file without a unit suffix, so systemd ignores it, and the
/// flock is released when the guard drops
#[must_use]
struct UnitLock {
    _file: std::fs::File,
}

impl UnitLock {
    /// Wait for the lock beside `unit`, creating its directory if needed
    fn acquire(unit: &Path) -> Result<Self, AppError> {
        let dir = unit.parent().ok_or_else(|| AppError::Internal {
            message: format!("{} has no parent directory", unit.display()),
        })?;
        std::fs::create_dir_all(dir)?;
        let _file = flock_exclusive(&dir.join(".homebased.service.lock"), LockMode::Blocking)?;
        Ok(Self { _file })
    }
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
    let exec_start = format!(
        "{} daemon serve --home {}",
        quote_systemd_argument(&bin.display().to_string(), false)?,
        quote_systemd_argument(&home.display().to_string(), true)?,
    );
    Ok(unit_text(&exec_start, &env_lines))
}

/// The unit template; `exec_start` and `env_lines` are the install-time
/// choices, everything else belongs to the release
fn unit_text(exec_start: &str, env_lines: &str) -> String {
    // with RestartSec=2, allowing 10 restarts per 60s lets transient failures
    // recover without immediately exhausting systemd's default 5-in-10s limit
    format!(
        "[Unit]\n\
         Description=homebased task supervisor\n\
         After=default.target\n\
         StartLimitIntervalSec=60\n\
         StartLimitBurst=10\n\
         \n\
         [Service]\n\
         ExecStart={exec_start}\n\
         {SYSTEMD_SERVICE_LIFETIME}\
         {env_lines}\
         \n\
         [Install]\n\
         WantedBy=default.target\n"
    )
}

/// What an installed unit becomes under this release's template
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum UnitRefresh {
    /// The unit already matches the template
    Current,
    /// The template text to write, and the installed lines it drops
    Stale { text: String, dropped: Vec<String> },
}

/// Re-render an installed unit with this release's template, keeping its
/// `ExecStart` and `[Service]` `Environment=` lines verbatim, since those were
/// chosen at install time from the installing shell
///
/// `None` when the unit is not one homebased generated: no single daemon
/// invocation, or a line continuation this reader does not follow
pub(crate) fn refresh_unit_text(installed: &str) -> Option<UnitRefresh> {
    parse_unit_home(installed)?;
    let mut exec_start = None;
    let mut env_lines = String::new();
    let mut in_service = false;
    for line in installed.lines() {
        let line = line.trim();
        if line.ends_with('\\') {
            return None;
        }
        if line.starts_with('[') && line.ends_with(']') {
            in_service = line == "[Service]";
            continue;
        }
        if !in_service {
            continue;
        }
        if let Some(value) = line.strip_prefix("ExecStart=") {
            exec_start = Some(value);
        } else if line
            .split_once('=')
            .is_some_and(|(key, _)| key.trim_end() == "Environment")
        {
            env_lines.push_str(line);
            env_lines.push('\n');
        }
    }
    let text = unit_text(exec_start?, &env_lines);
    if text == installed {
        return Some(UnitRefresh::Current);
    }
    let kept: std::collections::HashSet<&str> = text.lines().collect();
    let dropped = installed
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with(['#', ';']))
        .filter(|line| !kept.contains(line))
        .map(str::to_owned)
        .collect();
    Some(UnitRefresh::Stale { text, dropped })
}

/// Rewrite the installed unit from this release's template when it serves
/// `home` and differs, and say whether systemd needs a `daemon-reload`
///
/// Synchronous so the decision reflects the unit as it is when the daemon
/// starts. Drop-ins in `homebased.service.d/` are the user's and are left
/// alone. `ExecStart` and `Environment=` are kept, so nothing but template
/// directives such as `OOMPolicy` changes. Failures are logged and leave
/// startup alone
pub fn refresh_installed_unit(home: &Home) -> UnitReload {
    // without `HOME` the unit path falls back to a shared directory, which is
    // never this user's unit
    if std::env::var_os("HOME").is_none() {
        return UnitReload::NotNeeded;
    }
    let path = unit_path();
    // with no unit there is nothing to refresh, and no lock file to leave
    // behind; the checks below repeat under the lock
    if std::fs::symlink_metadata(&path).is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
    {
        return UnitReload::NotNeeded;
    }
    // held from the read through the rename, so a concurrent `daemon install`
    // or uninstall either lands first and is re-read, or waits for this write
    let _lock = match UnitLock::acquire(&path) {
        Ok(lock) => lock,
        Err(err) => {
            tracing::warn!("lock {}: {err}", path.display());
            return UnitReload::NotNeeded;
        }
    };
    match std::fs::symlink_metadata(&path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            // a linked unit lives in someone's checkout; replacing the link
            // would cut it off from its source
            tracing::info!("{} is a symlink; not refreshing it", path.display());
            return UnitReload::NotNeeded;
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return UnitReload::NotNeeded,
        Err(err) => {
            tracing::warn!("read {}: {err}", path.display());
            return UnitReload::NotNeeded;
        }
    }
    let installed = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(err) => {
            tracing::warn!("read {}: {err}", path.display());
            return UnitReload::NotNeeded;
        }
    };
    if classify_configured_home(home, parse_unit_home(&installed)) != HostUnitState::SelectedHome {
        return UnitReload::NotNeeded;
    }
    let Some(UnitRefresh::Stale { text, dropped }) = refresh_unit_text(&installed) else {
        return UnitReload::NotNeeded;
    };
    if let Err(err) = write_unit_atomically(&path, &text) {
        tracing::warn!("refresh {}: {err}", path.display());
        return UnitReload::NotNeeded;
    }
    if !dropped.is_empty() {
        tracing::warn!(
            ?dropped,
            "refreshed {} from this release's template; put custom settings in homebased.service.d/*.conf",
            path.display()
        );
    }
    UnitReload::Needed
}

/// Whether a startup refresh changed the unit file on disk
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum UnitReload {
    /// The unit was absent, current, or not this home's to change
    NotNeeded,
    /// The unit was rewritten and systemd still runs the old one
    Needed,
}

/// `systemctl --user daemon-reload` after a refresh, bounded by a timeout
pub async fn reload_after_refresh() {
    match reload_with_timeout().await {
        Ok(()) => tracing::info!("reloaded systemd after refreshing the unit"),
        // the next `daemon restart` or `update` reloads before restarting
        Err(err) => tracing::warn!("refreshed the unit, but daemon-reload failed: {err}"),
    }
}

fn write_unit_atomically(path: &Path, text: &str) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    // a reader never sees half a unit; the name has no unit suffix, so
    // systemd ignores it if a crash leaves it behind
    let tmp = path.with_file_name(".homebased.service.refresh");
    // a leftover, even a symlink, is removed rather than followed
    match std::fs::remove_file(&tmp) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err),
        _ => {}
    }
    let mode = std::fs::metadata(path)?.permissions().mode() & 0o7777;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&tmp)?;
    // the umask can narrow `mode`; the unit keeps exactly its old permissions
    file.set_permissions(std::fs::Permissions::from_mode(mode))?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)
}

/// Bound on the startup `daemon-reload`, so a wedged user manager cannot
/// hold the daemon's startup task
const RELOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

async fn reload_with_timeout() -> Result<(), String> {
    let status = tokio::time::timeout(
        RELOAD_TIMEOUT,
        tokio::process::Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .status(),
    )
    .await
    .map_err(|_| format!("timed out after {RELOAD_TIMEOUT:?}"))?
    .map_err(|err| format!("systemctl: {err}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("systemctl exited with {status}"))
    }
}

/// Write, verify, enable, and start with an optional explicit config file.
pub fn install(home: &Home, config: Option<&Path>) -> Result<(), AppError> {
    let path = unit_path();
    {
        // render reads the installed unit for its dashboard bind, so the lock
        // covers that read and the write; a startup refresh waiting on it then
        // re-reads this unit instead of writing back the old one
        let _lock = UnitLock::acquire(&path)?;
        let text = render(home, config)?;
        std::fs::write(&path, &text)?;
    }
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
        // a startup refresh that already read the unit must not rename it back
        let _lock = UnitLock::acquire(&path)?;
        std::fs::remove_file(&path)?;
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
        UnitRefresh, inspect_host_unit_at, installed_web_listen, parse_unit_home,
        quote_systemd_environment, refresh_unit_text, render_with,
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
    fn refresh_leaves_a_unit_this_release_rendered() {
        let home = Home::resolve(Some(PathBuf::from("/tmp/hb-state"))).unwrap();
        let config = Path::new("/tmp/config %i.toml");
        let text = render_with(&home, Some(config), Some("127.0.0.1:9".into())).unwrap();

        assert_eq!(refresh_unit_text(&text), Some(UnitRefresh::Current));
    }

    // the shape an October release installed: no `OOMPolicy`, so systemd's
    // `stop` restarted the daemon on every task OOM kill
    #[test]
    fn refresh_adds_template_settings_and_keeps_install_choices() {
        let installed = sample_unit(
            r#""/home/u/.local/bin/homebased""#,
            r#""/home/u/.local/state/homebased""#,
        )
        .replace(
            "TimeoutStopSec=15\n",
            "TimeoutStopSec=15\nExecStop=/bin/true\n",
        );

        let Some(UnitRefresh::Stale { text, dropped }) = refresh_unit_text(&installed) else {
            panic!("{installed}");
        };

        assert_eq!(
            text,
            "[Unit]\n\
             Description=homebased task supervisor\n\
             After=default.target\n\
             StartLimitIntervalSec=60\n\
             StartLimitBurst=10\n\
             \n\
             [Service]\n\
             ExecStart=\"/home/u/.local/bin/homebased\" daemon serve --home \"/home/u/.local/state/homebased\"\n\
             KillMode=process\n\
             OOMPolicy=continue\n\
             Restart=on-failure\n\
             RestartSec=2\n\
             TimeoutStopSec=15\n\
             Environment=PATH=/usr/bin\n\
             Environment=HOMEBASED_WEB_LISTEN=127.0.0.1:9\n\
             \n\
             [Install]\n\
             WantedBy=default.target\n"
        );
        assert_eq!(dropped, ["ExecStop=/bin/true"]);
        // systemd allows spaces around `=`, and a config override must survive
        let spaced = installed.replace(
            "Environment=PATH=/usr/bin\n",
            "Environment = HOMEBASED_CONFIG=/etc/hb.toml\n",
        );
        let Some(UnitRefresh::Stale { text, .. }) = refresh_unit_text(&spaced) else {
            panic!("{spaced}");
        };
        assert!(
            text.lines()
                .any(|line| line == "Environment = HOMEBASED_CONFIG=/etc/hb.toml"),
            "{text}"
        );
        assert_eq!(refresh_unit_text(&text), Some(UnitRefresh::Current));
    }

    #[test]
    fn refresh_refuses_units_it_did_not_generate() {
        assert_eq!(
            refresh_unit_text("[Service]\nExecStart=/usr/bin/sleep 10\n"),
            None
        );
        let continued = sample_unit("/opt/homebased", "/tmp/hb-state").replace(
            "Environment=PATH=/usr/bin\n",
            "Environment=PATH=/usr/bin \\\n  FOO=1\n",
        );
        assert_eq!(refresh_unit_text(&continued), None);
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
        assert!(text.contains("RestartSec=2"), "{text}");
        assert!(text.contains("StartLimitIntervalSec=60"), "{text}");
        assert!(text.contains("StartLimitBurst=10"), "{text}");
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
