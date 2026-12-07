//! macOS LaunchAgent plist.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use crate::config::CONFIG_ENV;
use crate::error::AppError;
use crate::home::Home;
use crate::install::{
    HostUnitState, WEB_LISTEN_ENV, agent_paths, binary_path, classify_configured_home,
    installer_path, web_listen_env,
};

/// LaunchAgent label.
pub const LABEL: &str = "dev.praveen.homebased";

/// File name of the daemon stderr log under the state directory
pub const DAEMON_LOG_NAME: &str = "daemon.log";

/// Path to the daemon stderr log file used for launchd `StandardErrorPath`
#[must_use]
pub fn daemon_log_path(home: &Home) -> PathBuf {
    home.root().join(DAEMON_LOG_NAME)
}

/// How long a bootstrap may retry while launchd finishes the bootout
const BOOTSTRAP_WAIT: Duration = Duration::from_secs(10);

/// Claude config directory variable baked into the plist
const CLAUDE_CONFIG_DIR_ENV: &str = "CLAUDE_CONFIG_DIR";

/// Plist path.
#[must_use]
pub fn plist_path() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join("Library/LaunchAgents/dev.praveen.homebased.plist")
}

/// Inspect whether the installed plist belongs to `home`.
pub fn inspect_host_unit(home: &Home) -> Result<HostUnitState, AppError> {
    inspect_host_unit_at(home, &plist_path())
}

fn inspect_host_unit_at(home: &Home, path: &Path) -> Result<HostUnitState, AppError> {
    if !path.exists() {
        return Ok(HostUnitState::Absent);
    }
    #[cfg(target_os = "macos")]
    if !plist_is_valid(path)? {
        return Ok(HostUnitState::Unrecognized);
    }
    let text = std::fs::read_to_string(path)?;
    Ok(classify_configured_home(home, parse_plist_home(&text)))
}

/// Decode the `--home` path from LaunchAgent plist text. `None` means absent,
/// ambiguous, or unrecognized daemon invocation.
pub(crate) fn parse_plist_home(text: &str) -> Option<PathBuf> {
    let trimmed = text.trim();
    if !trimmed.starts_with("<?xml ") || !trimmed.ends_with("</plist>") {
        return None;
    }
    if parse_string_value(text, "Label")?.as_str() != LABEL {
        return None;
    }
    let args = parse_program_arguments(text)?;
    home_from_program_arguments(&args)
}

/// Render the plist with an optional explicit config file, keeping the
/// dashboard bind of the installed plist
pub fn render(home: &Home, config: Option<&Path>) -> Result<String, AppError> {
    let installed = std::fs::read_to_string(plist_path()).unwrap_or_default();
    // another home's plist is not this install's to inherit a dashboard from
    let same_home =
        classify_configured_home(home, parse_plist_home(&installed)) == HostUnitState::SelectedHome;
    render_with(
        home,
        config,
        parse_string_value(&installed, WEB_LISTEN_ENV).filter(|_| same_home),
    )
}

/// Render the plist; `installed_listen` is the installed plist's dashboard bind
fn render_with(
    home: &Home,
    config: Option<&Path>,
    installed_listen: Option<String>,
) -> Result<String, AppError> {
    let bin = binary_path()?;
    let home = std::path::absolute(home.root())?;
    let mut env = String::new();
    env.push_str(&format!(
        "    <key>PATH</key>\n    <string>{}</string>\n",
        xml_escape(&installer_path())
    ));
    for (key, path) in agent_paths() {
        env.push_str(&format!(
            "    <key>{}</key>\n    <string>{}</string>\n",
            xml_escape(key),
            xml_escape(&path.display().to_string())
        ));
    }
    if let Some((key, value)) = web_listen_env(installed_listen)? {
        env.push_str(&format!(
            "    <key>{}</key>\n    <string>{}</string>\n",
            xml_escape(key),
            xml_escape(&value)
        ));
    }
    if let Some(path) = config {
        env.push_str(&format!(
            "    <key>{}</key>\n    <string>{}</string>\n",
            xml_escape(CONFIG_ENV),
            xml_escape(&path.display().to_string())
        ));
    }
    let claude_config_dir = claude_config_dir(
        std::env::var_os(CLAUDE_CONFIG_DIR_ENV),
        std::env::var_os("HOME"),
    );
    if let Some(path) = claude_config_dir {
        env.push_str(&format!(
            "    <key>{CLAUDE_CONFIG_DIR_ENV}</key>\n    <string>{}</string>\n",
            xml_escape(&path.display().to_string())
        ));
    }

    let stderr_log = home.join(DAEMON_LOG_NAME);
    Ok(format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{LABEL}</string>
  <key>KeepAlive</key>
  <true/>
  <key>RunAtLoad</key>
  <true/>
  <key>AbandonProcessGroup</key>
  <true/>
  <key>StandardErrorPath</key>
  <string>{}</string>
  <key>ProgramArguments</key>
  <array>
    <string>{}</string>
    <string>daemon</string>
    <string>serve</string>
    <string>--home</string>
    <string>{}</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
{env}  </dict>
</dict>
</plist>
"#,
        xml_escape(&stderr_log.display().to_string()),
        xml_escape(&bin.display().to_string()),
        xml_escape(&home.display().to_string()),
    ))
}

/// Claude config directory for agents the daemon starts
///
/// Over SSH the login keychain is locked, so `claude` keeps its login in
/// `~/.claude/.credentials.json`. The daemon runs in the GUI session, where
/// `claude` reads a keychain copy instead, and the two drift until the keychain
/// copy can no longer refresh. An explicit directory makes `claude` look up a
/// different keychain item, miss it, and use the shared file. The installing
/// shell's own `CLAUDE_CONFIG_DIR` wins so a separate account stays separate
fn claude_config_dir(installer: Option<OsString>, home: Option<OsString>) -> Option<PathBuf> {
    if let Some(dir) = installer.filter(|dir| !dir.is_empty()) {
        return Some(PathBuf::from(dir));
    }

    let home = home.filter(|home| !home.is_empty())?;
    Some(PathBuf::from(home).join(".claude"))
}

/// Write, lint, and bootstrap with an optional explicit config file.
pub fn install(home: &Home, config: Option<&Path>) -> Result<(), AppError> {
    home.ensure()?;
    let text = render(home, config)?;
    let path = plist_path();
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(&path, &text)?;
    lint(&path)?;
    reload(&path)
}

/// Unload and remove the plist.
pub fn uninstall() -> Result<(), AppError> {
    let path = plist_path();
    let uid = nix::unistd::getuid().as_raw();
    // uninstall must succeed even when the job was never loaded
    let _ = Command::new("launchctl")
        .args([
            "bootout",
            &format!("gui/{uid}"),
            &path.display().to_string(),
        ])
        .status();
    if path.exists() {
        std::fs::remove_file(path)?;
    }
    Ok(())
}

/// `launchctl bootout` equivalent of stop.
pub fn host_stop() -> Result<(), AppError> {
    let uid = nix::unistd::getuid().as_raw();
    // stopping an already-stopped job is a success for the caller
    let _ = Command::new("launchctl")
        .args(["bootout", &format!("gui/{uid}/{LABEL}")])
        .status();
    Ok(())
}

/// Unload the job, then bootstrap it again from the plist on disk.
pub fn host_restart() -> Result<(), AppError> {
    // `kickstart -k` keeps the loaded definition; an update may leave a newer plist on disk
    reload(&plist_path())
}

/// Bootout the loaded job, then bootstrap `path`. `AbandonProcessGroup` keeps
/// workers alive across the bootout
fn reload(path: &Path) -> Result<(), AppError> {
    let uid = nix::unistd::getuid().as_raw();
    // bootout fails when nothing is loaded; the bootstrap below is the real step
    let _ = Command::new("launchctl")
        .args(["bootout", &format!("gui/{uid}/{LABEL}")])
        .status();
    bootstrap(uid, path)
}

fn bootstrap(uid: u32, path: &Path) -> Result<(), AppError> {
    // launchd can still be tearing down the old job right after bootout and
    // then rejects the bootstrap, so retry for a short time
    let deadline = Instant::now() + BOOTSTRAP_WAIT;
    loop {
        let output = Command::new("launchctl")
            .args(["bootstrap", &format!("gui/{uid}")])
            .arg(path)
            .output()
            .map_err(|err| AppError::Internal {
                message: format!("launchctl bootstrap: {err}"),
            })?;
        if output.status.success() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(AppError::UnitInvalid {
                message: format!("launchctl bootstrap failed: {}", stderr.trim()),
            });
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn lint(path: &std::path::Path) -> Result<(), AppError> {
    let out = Command::new("plutil").args(["-lint"]).arg(path).output();
    match out {
        Ok(out) if out.status.success() => Ok(()),
        Ok(out) => Err(AppError::UnitInvalid {
            message: String::from_utf8_lossy(&out.stderr).into_owned(),
        }),
        Err(_) => Ok(()), // plutil is macOS-only; skip on Linux
    }
}

#[cfg(target_os = "macos")]
fn plist_is_valid(path: &Path) -> Result<bool, AppError> {
    let output = Command::new("plutil")
        .args(["-lint"])
        .arg(path)
        .output()
        .map_err(|err| AppError::Internal {
            message: format!("plutil: {err}"),
        })?;
    Ok(output.status.success())
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn xml_unescape(s: &str) -> String {
    s.replace("&quot;", "\"")
        .replace("&gt;", ">")
        .replace("&lt;", "<")
        .replace("&amp;", "&")
}

/// Extract the single `ProgramArguments` string list. Repeated keys or a
/// missing array yield `None`.
fn parse_program_arguments(text: &str) -> Option<Vec<String>> {
    let mut lines = text.lines().peekable();
    let mut found: Option<Vec<String>> = None;
    while let Some(line) = lines.next() {
        if line.trim() != "<key>ProgramArguments</key>" {
            continue;
        }
        if found.is_some() {
            return None;
        }
        let array_open = lines.next()?.trim();
        if array_open != "<array>" {
            return None;
        }
        let mut args = Vec::new();
        loop {
            let entry = lines.next()?.trim();
            if entry == "</array>" {
                break;
            }
            let value = entry.strip_prefix("<string>")?.strip_suffix("</string>")?;
            args.push(xml_unescape(value));
        }
        found = Some(args);
    }
    found
}

fn parse_string_value(text: &str, key: &str) -> Option<String> {
    let key_line = format!("<key>{key}</key>");
    let mut lines = text.lines();
    let mut found = None;
    while let Some(line) = lines.next() {
        if line.trim() != key_line {
            continue;
        }
        if found.is_some() {
            return None;
        }
        let value = lines
            .next()?
            .trim()
            .strip_prefix("<string>")?
            .strip_suffix("</string>")?;
        found = Some(xml_unescape(value));
    }
    found
}

fn home_from_program_arguments(args: &[String]) -> Option<PathBuf> {
    // require the exact shape generated by render so unrelated jobs cannot claim ownership
    if args.len() != 5
        || args[1] != "daemon"
        || args[2] != "serve"
        || args[3] != "--home"
        || args[4].is_empty()
    {
        return None;
    }
    Some(PathBuf::from(&args[4]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::home::Home;
    use crate::install::{HostUnitState, classify_configured_home};

    fn sample_plist(bin: &str, home: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{LABEL}</string>
  <key>KeepAlive</key>
  <true/>
  <key>RunAtLoad</key>
  <true/>
  <key>AbandonProcessGroup</key>
  <true/>
  <key>ProgramArguments</key>
  <array>
    <string>{bin}</string>
    <string>daemon</string>
    <string>serve</string>
    <string>--home</string>
    <string>{home}</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>/usr/bin</string>
    <key>HOMEBASED_WEB_LISTEN</key>
    <string>127.0.0.1:9</string>
  </dict>
</dict>
</plist>
"#
        )
    }

    #[test]
    fn plist_contains_required_fields() {
        let home = Home::resolve(Some(PathBuf::from("/tmp/hb-state"))).unwrap();
        let text = render_with(&home, None, None).unwrap();
        assert!(text.contains("AbandonProcessGroup"), "{text}");
        assert!(text.contains("<true/>"), "{text}");
        assert!(text.contains("KeepAlive"), "{text}");
        assert!(text.contains("RunAtLoad"), "{text}");
        assert!(text.contains("daemon"), "{text}");
        assert!(text.contains("serve"), "{text}");
        assert!(text.contains("/tmp/hb-state"), "{text}");
        assert_eq!(
            parse_string_value(&text, "StandardErrorPath"),
            Some("/tmp/hb-state/daemon.log".into())
        );
        assert_eq!(parse_string_value(&text, CONFIG_ENV), None);
        assert!(
            text.contains(&format!("<key>Label</key>\n  <string>{LABEL}</string>")),
            "plist must carry the reverse-DNS label: {text}"
        );
    }

    #[test]
    fn plist_preserves_explicit_config_with_xml_escaping() {
        let home = Home::resolve(Some(PathBuf::from("/tmp/hb-state"))).unwrap();
        let config = Path::new("/tmp/config & <quoted\".toml>");

        let text = render_with(&home, Some(config), None).unwrap();

        assert_eq!(
            parse_string_value(&text, CONFIG_ENV),
            Some(config.display().to_string())
        );
        assert_eq!(
            parse_plist_home(&text),
            Some(PathBuf::from("/tmp/hb-state"))
        );
        assert!(
            text.contains("/tmp/config &amp; &lt;quoted&quot;.toml&gt;"),
            "{text}"
        );
    }

    #[test]
    fn plist_points_claude_at_a_config_dir() {
        // without it the daemon's claude reads a stale keychain login
        let home = Home::resolve(Some(PathBuf::from("/tmp/hb-state"))).unwrap();
        let text = render_with(&home, None, None).unwrap();
        let dir = parse_string_value(&text, CLAUDE_CONFIG_DIR_ENV);
        assert!(dir.is_some_and(|dir| !dir.is_empty()), "{text}");
    }

    #[test]
    fn claude_config_dir_prefers_installer_then_home() {
        let cases = [
            (Some("/srv/claude"), Some("/Users/a"), Some("/srv/claude")),
            (None, Some("/Users/a"), Some("/Users/a/.claude")),
            (Some(""), Some("/Users/a"), Some("/Users/a/.claude")),
            (None, Some(""), None),
            (None, None, None),
        ];
        for (installer, home, expected) in cases {
            assert_eq!(
                claude_config_dir(installer.map(OsString::from), home.map(OsString::from)),
                expected.map(PathBuf::from),
                "installer={installer:?} home={home:?}"
            );
        }
    }

    #[test]
    fn plist_makes_a_relative_home_absolute() {
        let home = Home::resolve(Some(PathBuf::from("relative-state"))).unwrap();
        let expected = std::path::absolute(home.root()).unwrap();
        let text = render_with(&home, None, None).unwrap();
        assert!(
            text.contains(&format!("<string>{}</string>", expected.display())),
            "{text}"
        );
    }

    #[test]
    fn parse_selected_home_from_generated_shape() {
        let text = sample_plist("/opt/homebased", "/tmp/hb-state");
        assert_eq!(
            parse_plist_home(&text),
            Some(PathBuf::from("/tmp/hb-state"))
        );
    }

    #[test]
    fn parse_ignores_binary_and_environment_changes() {
        let a = sample_plist("/old/homebased", "/tmp/hb-state");
        let b = sample_plist("/new/homebased", "/tmp/hb-state");
        assert_eq!(parse_plist_home(&a), parse_plist_home(&b));
    }

    #[test]
    fn parse_other_home() {
        let text = sample_plist("/usr/bin/homebased", "/tmp/other-home");
        let selected = Home::resolve(Some(PathBuf::from("/tmp/selected-home"))).unwrap();
        assert_eq!(
            classify_configured_home(&selected, parse_plist_home(&text)),
            HostUnitState::OtherHome {
                configured: PathBuf::from("/tmp/other-home"),
            }
        );
    }

    #[test]
    fn parse_rejects_malformed_and_ambiguous() {
        assert_eq!(parse_plist_home("<plist></plist>\n"), None);
        assert_eq!(
            parse_plist_home(
                "<key>ProgramArguments</key>\n<array>\n<string>/bin/homebased</string>\n\
                 <string>daemon</string>\n<string>serve</string>\n<string>--home</string>\n\
                 <string>/tmp/a</string>\n</array>\n"
            ),
            None
        );
        let wrong_case = sample_plist("/bin/homebased", "/tmp/a")
            .replace("<key>ProgramArguments</key>", "<key>programarguments</key>");
        assert_eq!(parse_plist_home(&wrong_case), None);
        let wrong_label =
            sample_plist("/bin/homebased", "/tmp/a").replace(LABEL, "dev.example.other");
        assert_eq!(parse_plist_home(&wrong_label), None);
        assert_eq!(
            parse_plist_home(
                "<key>ProgramArguments</key>\n<array>\n<string>/bin/homebased</string>\n\
                 <string>serve</string>\n</array>\n"
            ),
            None
        );
        let mut dup = sample_plist("/bin/homebased", "/tmp/a");
        dup.push_str(&sample_plist("/bin/homebased", "/tmp/b"));
        assert_eq!(parse_plist_home(&dup), None);

        let mut extra = sample_plist("/bin/homebased", "/tmp/a");
        extra = extra.replace(
            "    <string>/tmp/a</string>",
            "    <string>/tmp/a</string>\n    <string>extra</string>",
        );
        assert_eq!(parse_plist_home(&extra), None);
    }

    #[test]
    fn parse_xml_unescapes_home() {
        let text = sample_plist("/bin/homebased", "/tmp/a&amp;b");
        assert_eq!(parse_plist_home(&text), Some(PathBuf::from("/tmp/a&b")));
    }

    #[test]
    fn inspect_absent_and_selected() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir_all(&state).unwrap();
        let home = Home::resolve(Some(state.clone())).unwrap();
        let path = dir.path().join("homebased.plist");
        assert_eq!(
            inspect_host_unit_at(&home, &path).unwrap(),
            HostUnitState::Absent
        );

        std::fs::write(
            &path,
            sample_plist("/usr/bin/homebased", state.to_str().unwrap()),
        )
        .unwrap();
        assert_eq!(
            inspect_host_unit_at(&home, &path).unwrap(),
            HostUnitState::SelectedHome
        );

        std::fs::write(&path, "not a plist\n").unwrap();
        assert_eq!(
            inspect_host_unit_at(&home, &path).unwrap(),
            HostUnitState::Unrecognized
        );
    }
}
