//! A pool's setup script on one of its temporary machines
//!
//! The coordinator hands the script over in the join answer. The machine
//! runs it once, as root, before it offers the pool's class, so every job
//! finds what it installed: a toolchain, system packages, a warmed cache.
//! The script gets the pool's variables and `HOMEBASED_SETUP_ENV`, a file it
//! may write `NAME=value` lines to, which every later run on the machine
//! gets too, such as a `PATH` that names the toolchain. A script that ran
//! to success is not run again on the same machine, such as after a daemon
//! restart, nor is an edited script on a machine that already ran one

use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Stdio;

use super::{MachineSetup, parse_env_file};
use crate::home::Home;

/// Variable naming the file a setup script writes run variables to
pub const SETUP_ENV_VAR: &str = "HOMEBASED_SETUP_ENV";

/// Most bytes of the script's output a failure quotes
const OUTPUT_TAIL: u64 = 2000;

/// Where a machine keeps its setup script, its output, and what it set
#[derive(Debug, Clone)]
pub struct SetupDir {
    root: PathBuf,
}

impl SetupDir {
    /// The setup directory in `home`
    #[must_use]
    pub fn new(home: &Home) -> Self {
        Self {
            root: home.root().join("temporary").join("setup"),
        }
    }

    /// The script's output, which counts as a run's for the machine's renewal
    #[must_use]
    pub fn log(&self) -> PathBuf {
        self.root.join("setup.log")
    }

    fn script(&self) -> PathBuf {
        self.root.join("setup.sh")
    }

    fn env(&self) -> PathBuf {
        self.root.join("env")
    }

    /// Variables of the script that already succeeded here; a machine sets
    /// up once, so an edit reaches only machines that join later
    fn done(&self) -> PathBuf {
        self.root.join("done.env")
    }

    /// Run `setup` with the pool's variables `pool_env`, unless it already
    /// succeeded here, and return the variables it set for runs
    ///
    /// A failure, a timeout, or a script that cannot start answers why, with
    /// the end of its output and the pool's variable values masked, since
    /// the coordinator shows it in `pool show`
    pub async fn run(
        &self,
        setup: &MachineSetup,
        pool_env: &[(String, String)],
    ) -> Result<Vec<(String, String)>, String> {
        self.run_unmasked(setup, pool_env)
            .await
            .map_err(|message| mask(message, pool_env))
    }

    async fn run_unmasked(
        &self,
        setup: &MachineSetup,
        pool_env: &[(String, String)],
    ) -> Result<Vec<(String, String)>, String> {
        let done = self.done();
        match std::fs::read_to_string(&done) {
            Ok(text) => return parse_env_file(&text),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("read {}: {error}", done.display())),
        }
        let started = self
            .start(setup, pool_env)
            .map_err(|error| format!("start the setup script: {error}"))?;
        let mut child = started;
        let status = match tokio::time::timeout(setup.timeout, child.wait()).await {
            Ok(status) => status.map_err(|error| format!("wait for the setup script: {error}"))?,
            Err(_) => {
                // the script's children are in its process group, so none
                // keeps installing after the machine gave up on it
                if let Some(pid) = child.id().and_then(|pid| i32::try_from(pid).ok()) {
                    let _ = nix::sys::signal::killpg(
                        nix::unistd::Pid::from_raw(pid),
                        nix::sys::signal::Signal::SIGKILL,
                    );
                }
                let _ = child.wait().await;
                return Err(format!(
                    "the setup script ran past its {} timeout: {}",
                    humantime::format_duration(setup.timeout),
                    self.output_tail()
                ));
            }
        };
        if !status.success() {
            return Err(format!("the setup script {status}: {}", self.output_tail()));
        }
        let text = match std::fs::read_to_string(self.env()) {
            Ok(text) => text,
            Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
            Err(error) => return Err(format!("read {SETUP_ENV_VAR}: {error}")),
        };
        let vars = parse_env_file(&text).map_err(|error| format!("{SETUP_ENV_VAR}: {error}"))?;
        let partial = done.with_extension("env.part");
        std::fs::write(&partial, &text)
            .and_then(|()| std::fs::rename(&partial, &done))
            .map_err(|error| format!("record the setup: {error}"))?;
        Ok(vars)
    }

    fn start(
        &self,
        setup: &MachineSetup,
        pool_env: &[(String, String)],
    ) -> io::Result<tokio::process::Child> {
        use std::os::unix::fs::OpenOptionsExt;

        std::fs::create_dir_all(&self.root)?;
        let script = self.script();
        let _ = std::fs::remove_file(&script);
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o700)
            .open(&script)
            .and_then(|mut file| io::Write::write_all(&mut file, setup.script.as_bytes()))?;
        std::fs::write(self.env(), "")?;
        let log = std::fs::File::create(self.log())?;
        // a script with no `#!` line is a POSIX shell script
        let mut command = if setup.script.starts_with("#!") {
            tokio::process::Command::new(&script)
        } else {
            let mut command = tokio::process::Command::new("/bin/sh");
            command.arg(&script);
            command
        };
        crate::run_env::scrub(command.as_std_mut());
        command
            .current_dir(&self.root)
            .envs(pool_env.iter().map(|(name, value)| (name, value)))
            .env(SETUP_ENV_VAR, self.env())
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
    }

    /// The end of the script's output, on one line
    fn output_tail(&self) -> String {
        tail(&self.log()).unwrap_or_else(|error| format!("(no output: {error})"))
    }
}

/// Shortest value masked; a shorter one, such as `1`, would mask unrelated
/// output and is no secret
const MIN_MASKED: usize = 4;

/// `message` with each of `env`'s values replaced by `***`
fn mask(mut message: String, env: &[(String, String)]) -> String {
    for (_, value) in env {
        if value.len() >= MIN_MASKED {
            message = message.replace(value.as_str(), "***");
        }
    }
    message
}

fn tail(path: &Path) -> io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    let len = file.metadata()?.len();
    file.seek(SeekFrom::Start(len.saturating_sub(OUTPUT_TAIL)))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let text = String::from_utf8_lossy(&bytes);
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    Ok(if text.is_empty() {
        "(no output)".to_owned()
    } else {
        text
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn setup(script: &str, timeout: Duration) -> MachineSetup {
        MachineSetup {
            script: script.to_owned(),
            timeout,
        }
    }

    #[tokio::test]
    async fn a_script_sets_run_variables_and_runs_once_per_machine() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        let setup_dir = SetupDir::new(&home);
        let counter = dir.path().join("count");
        let script = format!(
            "#!/bin/sh\nset -eu\necho \"$TOKEN\" >> '{}'\n\
             echo \"PATH=/opt/tool/bin:$PATH\" >> \"$HOMEBASED_SETUP_ENV\"\n\
             echo CARGO_HOME=/var/cache/cargo >> \"$HOMEBASED_SETUP_ENV\"\n",
            counter.display()
        );
        let setup = setup(&script, Duration::from_secs(30));
        let env = vec![("TOKEN".to_owned(), "t0k".to_owned())];
        let vars = setup_dir.run(&setup, &env).await.unwrap();
        assert_eq!(vars[1], ("CARGO_HOME".into(), "/var/cache/cargo".into()));
        assert!(vars[0].1.starts_with("/opt/tool/bin:"), "{vars:?}");
        assert_eq!(std::fs::read_to_string(&counter).unwrap(), "t0k\n");

        // a daemon restart joins again and gets the same script, or one
        // edited since, which this machine never runs: it already offers the
        // class and may be running jobs
        assert_eq!(setup_dir.run(&setup, &env).await.unwrap(), vars);
        let edited = MachineSetup {
            script: format!("{script}exit 1\n"),
            ..setup
        };
        assert_eq!(setup_dir.run(&edited, &env).await.unwrap(), vars);
        assert_eq!(std::fs::read_to_string(&counter).unwrap(), "t0k\n");
    }

    #[tokio::test]
    async fn failures_and_timeouts_quote_the_output_and_record_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::resolve(Some(dir.path().to_path_buf())).unwrap();
        let setup_dir = SetupDir::new(&home);

        let failing = setup("echo apt mirror down\nexit 3\n", Duration::from_secs(30));
        let error = setup_dir.run(&failing, &[]).await.unwrap_err();
        assert!(error.contains("exit status: 3"), "{error}");
        assert!(error.contains("apt mirror down"), "{error}");
        assert!(!setup_dir.done().exists());

        // `set -x` echoes a command with the pool's token in it
        let traced = setup(
            "set -x\ncurl -H \"Authorization: $TOKEN\" http://127.0.0.1:1/ 2>/dev/null\nexit 1\n",
            Duration::from_secs(30),
        );
        let env = vec![("TOKEN".to_owned(), "s3cret-token".to_owned())];
        let error = setup_dir.run(&traced, &env).await.unwrap_err();
        assert!(!error.contains("s3cret-token"), "{error}");
        assert!(error.contains("Authorization: ***"), "{error}");

        let marker = dir.path().join("late");
        let slow = setup(
            &format!(
                "echo started\n(sleep 2; touch '{}') &\nsleep 30\n",
                marker.display()
            ),
            Duration::from_millis(300),
        );
        let error = setup_dir.run(&slow, &[]).await.unwrap_err();
        assert!(error.contains("timeout"), "{error}");
        assert!(error.contains("started"), "{error}");
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(!marker.exists(), "the script's group outlived its timeout");

        let bad_env = setup(
            "echo HOMEBASED_HOME=/x >> \"$HOMEBASED_SETUP_ENV\"\n",
            Duration::from_secs(30),
        );
        let error = setup_dir.run(&bad_env, &[]).await.unwrap_err();
        assert!(error.contains(SETUP_ENV_VAR), "{error}");
    }
}
