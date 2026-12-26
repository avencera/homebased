//! The service owns its display, bus and all child processes. Only this loop drives input
mod seat;
use crate::desktop::view;
use std::collections::VecDeque;
use tokio::task::JoinSet;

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

#[derive(Clone)]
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
            .current_dir(&self.scratch)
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
            let arg = arg.trim();
            let flag = arg.split_once('=').map_or(arg, |(flag, _)| flag);
            arg.contains('\0')
                || (flag.starts_with('-')
                    && flag
                        .trim_start_matches('-')
                        .eq_ignore_ascii_case("user-data-dir"))
        }) {
            return Err(Failure::Invalid);
        }
        let managed = |kind: &str| {
            let mut p = self.process("/usr/local/sbin/hostctl");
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
        p.current_dir(&self.project).args(args);
        Ok(p)
    }

    async fn drive(&self, args: &[&str], text: Option<&str>) -> Result<()> {
        let mut p = self.process("/usr/bin/xdotool");
        p.args(args);
        if text.is_some() {
            p.stdin(Stdio::piped());
        }
        let mut child = tokio::process::Command::from(p)
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| Failure::Input)?;
        let drive = async {
            if let Some(text) = text {
                child
                    .stdin
                    .take()
                    .ok_or(Failure::Input)?
                    .write_all(text.as_bytes())
                    .await
                    .map_err(|_| Failure::Input)?;
            }
            child.wait().await.map_err(|_| Failure::Input)
        };
        match timeout(Duration::from_secs(7), drive).await {
            Ok(Ok(status)) if status.success() => Ok(()),
            Ok(Ok(_)) => Err(Failure::Input),
            failure => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                Err(if failure.is_err() {
                    Failure::Timeout
                } else {
                    Failure::Input
                })
            }
        }
    }

    async fn input(&self, event: Input) -> Result<()> {
        let click = async |x: u16, y: u16, button: &str| {
            self.drive(
                &["mousemove", &x.to_string(), &y.to_string(), "click", button],
                None,
            )
            .await
        };
        match event {
            Input::Click { x, y, button } => {
                click(
                    x,
                    y,
                    match button {
                        Button::Left => "1",
                        Button::Middle => "2",
                        Button::Right => "3",
                    },
                )
                .await
            }
            Input::Scroll { x, y, direction } => {
                click(
                    x,
                    y,
                    match direction {
                        Direction::Up => "4",
                        Direction::Down => "5",
                    },
                )
                .await
            }
            Input::Key { chord }
                if !chord.is_empty()
                    && chord.len() <= 96
                    && chord
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'+')) =>
            {
                self.drive(&["key", "--clearmodifiers", &chord], None).await
            }
            Input::Type { text }
                if !text.is_empty() && text.len() <= 1024 && !text.contains('\0') =>
            {
                self.drive(&["type", "--delay", "1", "--file", "-"], Some(&text))
                    .await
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
                match Screen::connect(id, display, &secret) {
                    Ok(Some(screen)) => break Some(screen),
                    Ok(None) => {}
                    Err(error) => {
                        step(error)?;
                        return Err(error);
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

    fn automation(&self) -> bool {
        self.apps
            .iter()
            .any(|(mode, _)| *mode == LaunchMode::Automation)
    }

    fn prepare(&mut self, action: Action) -> Result<Prepared> {
        let output = match action {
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
                Output::Launched { pid }
            }
            Action::Windows => self.screen.windows()?,
            Action::Screenshot => self.screen.capture()?,
            Action::Focus { window } => {
                self.screen.focus(window)?;
                return Ok(Prepared::Activate(window));
            }
            Action::Input {
                frame,
                window,
                event,
            } => {
                self.screen.input(frame, window, &event)?;
                return Ok(Prepared::Input(event));
            }
        };
        Ok(Prepared::Complete(output))
    }

    async fn serve(&mut self) -> Result<()> {
        let pending = self.env.runtime.join("pending");
        let listener = UnixListener::bind(&pending)?;
        fs::rename(pending, self.env.runtime.join("control"))?;
        let mut seat = seat::Seat::Agent(None);
        let mut queue = Queue::default();
        let mut receiving = JoinSet::new();
        let mut tick = tokio::time::interval(Duration::from_millis(200));
        loop {
            self.reap()?;
            seat.check(self).await?;
            if queue.running.is_empty() {
                seat.drained(self, &mut queue)?;
                if let Some((socket, action)) = queue.waiting.pop_front() {
                    if matches!(socket.try_read(&mut [0]),Err(e) if e.kind()==std::io::ErrorKind::WouldBlock)
                    {
                        let prepared = seat
                            .access(self.automation())
                            .permit()
                            .and_then(|()| self.prepare(action));
                        // rejected work never pressed a key or button and cannot invalidate a newer frame
                        let prepared = match prepared {
                            Ok(prepared) => prepared,
                            Err(error) => {
                                queue.respond(socket, Err(error));
                                continue;
                            }
                        };
                        let env = self.env.clone();
                        queue.running.spawn(async move {
                            let result = async {
                                match prepared {
                                    Prepared::Complete(out) => return Ok(out),
                                    Prepared::Input(event) => env.input(event).await?,
                                    Prepared::Activate(window) => {
                                        env.drive(
                                            &["windowactivate", &window.xid.to_string()],
                                            None,
                                        )
                                        .await?
                                    }
                                }
                                Ok(Output::Done)
                            }
                            .await;
                            (socket, result)
                        });
                    }
                    continue;
                }
            }
            tokio::select! {
                _=tick.tick()=>{}
                Some(done)=queue.running.join_next()=>{
                    let (reply,result)=done.map_err(|_|Failure::Helper)?;
                    if result.is_err(){self.screen.release()?;}
                    queue.respond(reply,result);
                }
                Some(_)=queue.writing.join_next()=>{}
                connection=listener.accept(),if receiving.len()<64=>{
                    let (socket,_)=connection?;
                    let secret=self.setup.secret;
                    receiving.spawn(async move {timeout(Duration::from_secs(3),receive(socket,secret)).await});
                }
                Some(message)=receiving.join_next()=>{
                    let Ok(Ok(Ok((socket,command))))=message else {continue};
                    self.reap()?;
                    seat.check(self).await?;
                    let access=seat.access(self.automation());
                    match command {
                        Command::Act(action)=>match access.permit(){
                            Err(e)=>queue.respond(socket,Err(e)),
                            Ok(()) if queue.waiting.len()>=16=>queue.respond(socket,Err(Failure::Busy)),
                            Ok(())=>queue.waiting.push_back((socket,action)),
                        },
                        Command::Probe=>queue.respond(socket,Ok(Output::Live{id:self.id,access,occupied:seat.occupied()})),
                        Command::Control(owner,op)=>seat.control(self,owner,op,socket,&mut queue).await?,
                        Command::Stream(ticket)=>seat.attach(ticket,socket,self).await?,
                        Command::Disconnected(ticket)=>{
                            seat.lost(ticket,self).await?;
                            queue.respond(socket,Ok(Output::Done));
                        }
                        Command::Recover=>{
                            queue.cancel();
                            seat.disconnect(self).await?;
                            queue.respond(socket,Ok(Output::Done));
                        }
                    }
                }
            }
        }
    }
}

enum Prepared {
    Complete(Output),
    Activate(Window),
    Input(Input),
}

#[derive(Default)]
struct Queue {
    waiting: VecDeque<(UnixStream, Action)>,
    running: JoinSet<(UnixStream, Result<Output>)>,
    writing: JoinSet<()>,
}

impl Queue {
    fn respond(&mut self, mut socket: UnixStream, response: Result<Output>) {
        self.writing.spawn(async move {
            let _ = timeout(Duration::from_secs(10), view::write(&mut socket, &response)).await;
        });
    }

    fn cancel(&mut self) {
        while let Some((socket, _)) = self.waiting.pop_front() {
            self.respond(socket, Err(Failure::Paused));
        }
    }
}

async fn receive(mut socket: UnixStream, secret: [u8; 32]) -> Result<(UnixStream, Command)> {
    if socket.peer_cred()?.uid() != Uid::effective().as_raw() {
        return Err(Failure::Caller);
    }
    let mut supplied = [0; 32];
    socket.read_exact(&mut supplied).await?;
    if supplied != secret {
        return Err(Failure::Caller);
    }
    let command = view::read(&mut socket, 2 << 20).await?;
    Ok((socket, command))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn environment() -> Environment {
        Environment {
            runtime: "/runtime".into(),
            scratch: "/scratch".into(),
            project: "/project".into(),
            display: 92,
        }
    }

    #[test]
    fn only_managed_programs_use_the_installed_hostctl() {
        let env = environment();
        for (program, kind) in [
            (Program::Chromium, "chromium"),
            (Program::Electron, "electron"),
            (Program::Playwright, "node"),
        ] {
            let app = env.application(program, &[]).unwrap();
            assert_eq!(app.get_program(), "/usr/local/sbin/hostctl", "{kind}");
            assert!(app.get_args().take(4).eq(["browser", "run", kind, "--"]));
            let path = app.get_envs().find(|(key, _)| *key == "PATH").unwrap().1;
            assert_eq!(
                path,
                Some(std::ffi::OsStr::new("/usr/local/bin:/usr/bin:/bin"))
            );
        }
        let app = env
            .application(
                Program::Executable("/usr/bin/xmessage".into()),
                &["hello".into()],
            )
            .unwrap();
        assert_eq!(app.get_program(), "/usr/bin/xmessage");
        assert!(app.get_args().eq(["hello"]));
    }

    #[test]
    fn private_profile_switches_and_application_directories() {
        let env = environment();
        for switch in [
            " --user-data-dir=/other",
            "--USER-DATA-DIR",
            "-User-Data-Dir=/elsewhere",
        ] {
            assert!(matches!(
                env.application(Program::Electron, &[switch.to_string()]),
                Err(Failure::Invalid)
            ));
        }
        let app = env
            .application(Program::Chromium, &["user-data-dir".into()])
            .unwrap();
        assert_eq!(app.get_current_dir(), Some(env.project.as_path()));
        assert!(
            app.get_args()
                .any(|s| s == "--user-data-dir=/scratch/chromium")
        );
        assert_eq!(
            env.process("/usr/bin/xdotool").get_current_dir(),
            Some(env.scratch.as_path())
        );
    }
}
