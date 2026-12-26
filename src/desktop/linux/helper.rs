//! The service owns its display, bus and all child processes. Only this loop drives input

use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::process::{Child, Command as Process, ExitCode, Stdio};
use std::time::Duration;

use nix::unistd::Uid;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use super::{
    protocol::*,
    screen::{self, Screen},
    storage,
    unit::{self, Setup},
};
use crate::desktop::policy::{DEPTH, HEIGHT, WIDTH};
use crate::error::AppError;

struct Environment {
    runtime: PathBuf,
    scratch: PathBuf,
    project: PathBuf,
    display: u16,
}

impl Environment {
    fn process(&self, program: impl AsRef<std::ffi::OsStr>) -> Process {
        let mut p = Process::new(program);
        p.env_clear()
            .current_dir(&self.project)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .env("LANG", "C.UTF-8")
            .env("LIBGL_ALWAYS_SOFTWARE", "1")
            .env("DISPLAY", format!(":{}", self.display))
            .env("XAUTHORITY", self.runtime.join("auth"))
            .env("XDG_RUNTIME_DIR", &self.runtime)
            .env(
                "DBUS_SESSION_BUS_ADDRESS",
                format!("unix:path={}/bus", self.runtime.display()),
            );
        for (key, dir) in [
            ("HOME", "home"),
            ("XDG_CONFIG_HOME", "config"),
            ("XDG_DATA_HOME", "data"),
            ("XDG_STATE_HOME", "state"),
            ("XDG_CACHE_HOME", "cache"),
            ("TMPDIR", "tmp"),
            ("XDG_DOWNLOAD_DIR", "home/Downloads"),
            ("CHROME_USER_DATA_DIR", "chromium"),
        ] {
            p.env(key, self.scratch.join(dir));
        }
        p
    }

    fn application(&self, program: Program, args: &[String]) -> Result<Process> {
        if args.iter().any(|arg| {
            arg.contains('\0')
                || arg.trim_start_matches('-').split('=').next() == Some("user-data-dir")
        }) {
            return Err(Failure::Invalid);
        }
        let managed = |kind: &str| {
            let mut p = self.process("hostctl");
            p.args(["browser", "run", kind, "--"]);
            p
        };
        let mut p = match program {
            Program::Chromium | Program::Electron => {
                let kind = if matches!(program, Program::Chromium) {
                    "chromium"
                } else {
                    "electron"
                };
                let mut p = managed(kind);
                p.arg(format!(
                    "--user-data-dir={}",
                    self.scratch.join(kind).display()
                ));
                p
            }
            Program::Playwright => managed("node"),
            Program::Executable(path) if path.is_absolute() => self.process(path),
            _ => return Err(Failure::Invalid),
        };
        p.args(args);
        Ok(p)
    }

    fn drive(&self, args: &[&str], text: Option<&str>) -> Result<()> {
        let mut p = self.process("/usr/bin/xdotool");
        p.args(args);
        if text.is_some() {
            p.stdin(Stdio::piped());
        }
        let mut child = p.spawn().map_err(|_| Failure::Input)?;
        if let Some(text) = text {
            child
                .stdin
                .take()
                .ok_or(Failure::Input)?
                .write_all(text.as_bytes())
                .map_err(|_| Failure::Input)?;
        }
        if !child.wait()?.success() {
            return Err(Failure::Input);
        }
        Ok(())
    }

    fn input(&self, event: Input) -> Result<()> {
        let click = |x: u16, y: u16, button: &str| {
            self.drive(
                &["mousemove", &x.to_string(), &y.to_string(), "click", button],
                None,
            )
        };
        match event {
            Input::Click { x, y, button } => click(
                x,
                y,
                match button {
                    Button::Left => "1",
                    Button::Middle => "2",
                    Button::Right => "3",
                },
            ),
            Input::Scroll { x, y, direction } => click(
                x,
                y,
                match direction {
                    Direction::Up => "4",
                    Direction::Down => "5",
                },
            ),
            Input::Key { chord }
                if !chord.is_empty()
                    && chord.len() <= 96
                    && chord
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'+')) =>
            {
                self.drive(&["key", "--clearmodifiers", &chord], None)
            }
            Input::Type { text }
                if !text.is_empty() && text.len() <= 1024 && !text.contains('\0') =>
            {
                self.drive(&["type", "--delay", "1", "--file", "-"], Some(&text))
            }
            _ => Err(Failure::Invalid),
        }
    }
}

struct Helper {
    id: Uuid,
    setup: Setup,
    env: Environment,
    screen: Screen,
    _lease: File,
    essential: [Child; 3],
    apps: Vec<(LaunchMode, Child)>,
    control: Control,
}

fn cookie(env: &Environment) -> Result<[u8; 16]> {
    let cookie = random::<16>()?;
    let mut file = File::create_new(env.runtime.join("auth"))?;
    // FamilyWild permits hostname aliases, the display and secret are unique
    file.write_all(&u16::MAX.to_be_bytes())?;
    for field in [
        b"".as_slice(),
        env.display.to_string().as_bytes(),
        screen::AUTH,
        &cookie,
    ] {
        file.write_all(&(field.len() as u16).to_be_bytes())?;
        file.write_all(field)?;
    }
    Ok(cookie)
}

fn lease(display: u16) -> Result<Option<File>> {
    let path = format!("/run/user/{}/homebased-display-{display}", Uid::effective());
    let file = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    if file.try_lock().is_err()
        || fs::symlink_metadata(format!("/tmp/.X{display}-lock")).is_ok()
        || fs::symlink_metadata(screen::socket(display)).is_ok()
    {
        return Ok(None);
    }
    Ok(Some(file))
}

impl Helper {
    async fn start(id: Uuid, setup: Setup) -> Result<Self> {
        let runtime = storage::runtime(id);
        let scratch = storage::scratch(id);
        let step = |failure: Failure| {
            fs::write(
                runtime.join("step"),
                serde_json::to_vec(&failure).map_err(std::io::Error::other)?,
            )
        };
        step(Failure::Storage)?;
        setup.policy.storage.space()?;
        storage::private(&scratch)?;
        for dir in [
            "home",
            "home/Downloads",
            "config",
            "cache",
            "data",
            "state",
            "tmp",
            "chromium",
            "electron",
        ] {
            storage::create(&scratch.join(dir))?;
        }
        let mut env = Environment {
            scratch,
            runtime: runtime.clone(),
            project: setup.project.clone(),
            display: 0,
        };
        for display in 90..106 {
            step(Failure::Display)?;
            let Some(lease) = lease(display)? else {
                continue;
            };
            env.display = display;
            step(Failure::Cookie)?;
            let secret = cookie(&env)?;
            step(Failure::Display)?;
            let mut xvfb = env
                .process("/usr/bin/Xvfb")
                .args([
                    &format!(":{display}"),
                    "-screen",
                    "0",
                    &format!("{WIDTH}x{HEIGHT}x{DEPTH}"),
                    "-nolisten",
                    "tcp",
                    "-noreset",
                    "-auth",
                ])
                .arg(runtime.join("auth"))
                .spawn()?;
            let screen = loop {
                if xvfb.try_wait()?.is_some() {
                    break None;
                }
                if screen::socket(display).exists() {
                    step(Failure::Cookie)?;
                    if let Ok(screen) = Screen::connect(id, display, &secret) {
                        break Some(screen);
                    }
                }
                sleep(Duration::from_millis(40)).await;
            };
            let Some(screen) = screen else {
                fs::remove_file(runtime.join("auth"))?;
                continue;
            };
            storage::record_display(id, display, xvfb.id())?;
            step(Failure::Bus)?;
            let mut bus = env
                .process("/usr/bin/dbus-daemon")
                .args([
                    "--session",
                    "--nofork",
                    "--nopidfile",
                    &format!("--address=unix:path={}/bus", runtime.display()),
                ])
                .spawn()?;
            while !runtime.join("bus").exists() {
                if bus.try_wait()?.is_some() {
                    return Err(Failure::Bus);
                }
                sleep(Duration::from_millis(40)).await;
            }
            step(Failure::WindowManager)?;
            let mut wm = env.process("/usr/bin/openbox").spawn()?;
            while !screen.managed() {
                if wm.try_wait()?.is_some() {
                    return Err(Failure::WindowManager);
                }
                sleep(Duration::from_millis(40)).await;
            }
            step(Failure::Frame)?;
            screen.pixels()?;
            fs::remove_file(runtime.join("step"))?;
            return Ok(Self {
                id,
                setup,
                env,
                screen,
                _lease: lease,
                essential: [xvfb, bus, wm],
                apps: Vec::new(),
                control: Control::Agent,
            });
        }
        Err(Failure::Display)
    }

    fn reap(&mut self) -> Result<()> {
        for child in &mut self.essential {
            if child.try_wait()?.is_some() {
                return Err(Failure::Helper);
            }
        }
        self.apps
            .retain_mut(|(_, child)| !matches!(child.try_wait(), Ok(Some(_))));
        Ok(())
    }

    fn access(&self) -> Access {
        Access {
            control: self.control,
            viewer: None,
            automation: self
                .apps
                .iter()
                .any(|(mode, _)| *mode == LaunchMode::Automation),
        }
    }

    fn execute(&mut self, command: Command) -> Result<Output> {
        let Command::Act(action) = command else {
            return Ok(Output::Live {
                id: self.id,
                access: self.access(),
            });
        };
        self.access().permit()?;
        match action {
            Action::Launch {
                mode,
                program,
                args,
            } => {
                self.setup.policy.storage.space()?;
                if matches!(program, Program::Playwright) && mode != LaunchMode::Automation {
                    return Err(Failure::Invalid);
                }
                let child = self
                    .env
                    .application(program, &args)?
                    .spawn()
                    .map_err(|_| Failure::Launch)?;
                let pid = child.id();
                self.apps.push((mode, child));
                Ok(Output::Launched { pid })
            }
            Action::Windows => self.screen.windows(),
            Action::Screenshot => self.screen.capture(),
            Action::Focus { window } => {
                self.screen.focus(window)?;
                self.env
                    .drive(&["windowactivate", &window.xid.to_string()], None)?;
                Ok(Output::Done)
            }
            Action::Input {
                frame,
                window,
                event,
            } => {
                self.screen.input(frame, window, &event)?;
                self.env.input(event)?;
                Ok(Output::Done)
            }
        }
    }

    async fn exchange(&mut self, mut socket: UnixStream) -> Result<()> {
        if socket.peer_cred()?.uid() != Uid::effective().as_raw() {
            return Err(Failure::Caller);
        }
        let mut secret = [0u8; 32];
        socket.read_exact(&mut secret).await?;
        if secret != self.setup.secret {
            return Err(Failure::Caller);
        }
        let mut bytes = Vec::new();
        (&mut socket).take(2 << 20).read_to_end(&mut bytes).await?;
        let command = serde_json::from_slice(&bytes).map_err(|_| Failure::Invalid)?;
        self.reap()?;
        let response = self.execute(command);
        socket
            .write_all(&serde_json::to_vec(&response).map_err(|_| Failure::Invalid)?)
            .await?;
        Ok(())
    }

    async fn serve(&mut self) -> Result<()> {
        let listener = UnixListener::bind(self.env.runtime.join("control"))?;
        loop {
            self.reap()?;
            if let Ok(connection) = timeout(Duration::from_millis(500), listener.accept()).await {
                let (socket, _) = connection?;
                let _ = timeout(Duration::from_secs(10), self.exchange(socket)).await;
            }
        }
    }
}

pub(crate) async fn run(id: Uuid) -> std::result::Result<ExitCode, AppError> {
    let runtime = storage::runtime(id);
    let settings = runtime.join("setup");
    let setup: Setup =
        serde_json::from_slice(&fs::read(&settings)?).map_err(|_| AppError::Permission {
            message: "invalid desktop service settings".into(),
        })?;
    let unit = unit::name(setup.machine, id);
    if !fs::read_to_string("/proc/self/cgroup")?
        .trim()
        .ends_with(&format!("/{unit}"))
        || storage::private(&runtime).is_err()
    {
        return Err(AppError::Permission {
            message: "desktop helper needs its managed service".into(),
        });
    }
    fs::remove_file(settings)?;
    let result = async { Helper::start(id, setup).await?.serve().await }.await;
    if let Err(error) = result {
        fs::write(runtime.join("failed"), format!("{error:?}"))?;
    }
    Ok(ExitCode::FAILURE)
}
