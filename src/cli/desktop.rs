//! Unix operator client. The SSH destination is the only user argument passed to OpenSSH

#[cfg(target_os = "linux")]
mod local;
use super::{Ctx, OutputMode};
use crate::desktop::view::{self, Availability, Listing, Reply, Request, Ticket};
use crate::error::AppError;
use clap::Subcommand;
use std::os::unix::fs::PermissionsExt;
use std::{
    io::{self, BufRead},
    process::{ExitCode, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
    process::{Child, Command},
    time::timeout,
};
use uuid::Uuid;

/// Private desktop operations
#[derive(Debug, Subcommand)]
pub enum DesktopCommand {
    /// Act only on the verified local session
    #[cfg(target_os = "linux")]
    #[command(flatten)]
    Local(local::Local),
    /// List active desktops and control owners
    List {
        /// Configured SSH host
        #[arg(long,value_parser=host)]
        host: String,
    },
    /// Open a native viewer and read take, release, switch ID or quit from stdin
    Watch {
        /// Configured SSH host
        #[arg(long,value_parser=host)]
        host: String,
        /// Unique short ID or full UUID
        id: String,
    },
}

fn host(value: &str) -> Result<String, String> {
    if value.is_empty()
        || value.starts_with('-')
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-@".contains(&b))
    {
        Err("use a configured SSH host name".into())
    } else {
        Ok(value.into())
    }
}

fn short_id(row: &Listing, rows: &[Listing]) -> String {
    let full = row.id.simple().to_string();
    for n in 8..32 {
        let short = &full[32 - n..];
        if !rows
            .iter()
            .any(|r| r.id != row.id && r.id.simple().to_string().ends_with(short))
        {
            return short.into();
        }
    }
    full
}

fn select(rows: &[Listing], name: &str) -> io::Result<Uuid> {
    let mut matches = rows.iter().filter(|r| {
        !name.is_empty() && (r.id.to_string() == name || r.id.simple().to_string().ends_with(name))
    });
    let row = matches
        .next()
        .ok_or_else(|| io::Error::other("unknown desktop ID"))?;
    if matches.next().is_some() {
        return Err(io::Error::other("ambiguous desktop ID"));
    }
    match row.availability {
        Availability::Ready {
            occupied: false, ..
        } => Ok(row.id),
        Availability::Ready { occupied: true, .. } => {
            Err(io::Error::other("desktop already has a viewer"))
        }
        Availability::Unavailable => Err(io::Error::other("desktop unavailable")),
    }
}

fn list(ctx: &Ctx, rows: &[Listing]) -> Result<(), AppError> {
    if matches!(ctx.output, OutputMode::Json) {
        let desktops = rows
            .iter()
            .map(|r| serde_json::json!({"short_id":short_id(r,rows),"desktop":r}))
            .collect::<Vec<_>>();
        return ctx.print_json(serde_json::json!({"desktops":desktops}));
    }
    if matches!(ctx.output, OutputMode::Human) {
        println!("ID\tPROJECT\tOWNER\tREFERENCE\tCONTROL\tLEFT\tVIEWER\tAUTOMATION");
    }
    for row in rows {
        let id = short_id(row, rows);
        if matches!(ctx.output, OutputMode::Quiet) {
            println!("{id}");
            continue;
        }
        let (agent, thread) = row.owner.columns();
        let left = row.seconds_left;
        let status = match row.availability {
            Availability::Ready {
                control,
                occupied,
                automation,
            } => format!("{control:?}\t{left}s\t{occupied}\t{automation}"),
            Availability::Unavailable => format!("Unavailable\t{left}s\t-\t-"),
        };
        println!("{id}\t{:?}\t{agent}\t{thread}\t{status}", row.project);
    }
    Ok(())
}

fn ssh(host: &str, stream: bool) -> io::Result<Child> {
    let mut p = Command::new("ssh");
    p.args([
        "-T",
        "-x",
        "-a",
        "-S",
        "none",
        "-oBatchMode=yes",
        "-oStrictHostKeyChecking=yes",
        "-oClearAllForwardings=yes",
        "-oConnectTimeout=8",
        "-oServerAliveInterval=3",
        "-oServerAliveCountMax=3",
        "--",
        host,
        "homebased",
        "desktop-bridge",
    ]);
    if stream {
        p.arg("--stream");
    }
    p.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
}

fn broken() -> io::Error {
    io::Error::other("desktop connection lost")
}

struct Control(Child);

impl Control {
    async fn call(&mut self, op: Request) -> io::Result<Reply> {
        timeout(Duration::from_secs(12), async {
            view::write(self.0.stdin.as_mut().ok_or_else(broken)?, &op).await?;
            view::read(self.0.stdout.as_mut().ok_or_else(broken)?, 1 << 20).await
        })
        .await?
    }

    async fn rows(&mut self) -> io::Result<Vec<Listing>> {
        match self.call(Request::List).await? {
            Reply::List(rows) => Ok(rows),
            _ => Err(broken()),
        }
    }

    async fn confirm(&mut self, op: Request) -> io::Result<()> {
        match self.call(op).await? {
            Reply::Ok => Ok(()),
            _ => Err(broken()),
        }
    }

    async fn watch(&mut self, host: &str, id: Uuid) -> io::Result<Native> {
        match self.call(Request::Watch(id)).await? {
            Reply::Stream(ticket) if ticket.id == id => {
                Native::open(self, host, ticket, false).await
            }
            Reply::Busy => Err(io::Error::other("desktop already has a viewer")),
            _ => Err(broken()),
        }
    }
}

struct Native {
    viewer: Child,
    stream: Child,
    relay: tokio::task::JoinHandle<()>,
}

impl Drop for Native {
    fn drop(&mut self) {
        self.relay.abort();
    }
}

impl Native {
    async fn open(
        control: &mut Control,
        host: &str,
        ticket: Ticket,
        human: bool,
    ) -> io::Result<Self> {
        let mut stream = ssh(host, true)?;
        let mut to_server = stream.stdin.take().ok_or_else(broken)?;
        let mut from_server = stream.stdout.take().ok_or_else(broken)?;
        view::write(&mut to_server, &ticket).await?;
        let mut greeting = [0; 12];
        timeout(
            Duration::from_secs(8),
            from_server.read_exact(&mut greeting),
        )
        .await??;
        if !greeting.starts_with(b"RFB ") {
            return Err(broken());
        }
        let dir = tempfile::Builder::new()
            .prefix("hb-view-")
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in("/tmp")?;
        let path = dir.path().join("vnc");
        let listener = UnixListener::bind(&path)?;
        let program = which::which("xtigervncviewer")
            .or_else(|_| which::which("vncviewer"))
            .map_err(|_| io::Error::other("install TigerVNC Viewer on this computer"))?;
        let mut viewer = Command::new(program)
            .args([
                "-SecurityTypes",
                "None",
                "-ViewOnly=0",
                "-SendClipboard=0",
                "-AcceptClipboard=0",
            ])
            .arg(&path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let (mut local, _) = tokio::select! {
            accepted=timeout(Duration::from_secs(5),listener.accept())=>accepted??,
            _=viewer.wait()=>return Err(io::Error::other("TigerVNC Viewer did not connect")),
        };
        drop(listener);
        dir.close()?;
        local.write_all(&greeting).await?;
        control.confirm(Request::Pulse).await?;
        let relay = tokio::spawn(async move {
            let (mut input, mut output) = local.split();
            tokio::select! {
                _=tokio::io::copy(&mut input,&mut to_server)=>{}
                _=tokio::io::copy(&mut from_server,&mut output)=>{}
            }
        });
        println!(
            "{host} {} {}",
            ticket.id,
            if human { "human control" } else { "view only" }
        );
        Ok(Self {
            viewer,
            stream,
            relay,
        })
    }

    async fn stop(&mut self) -> io::Result<()> {
        self.relay.abort();
        self.viewer.start_kill()?;
        self.stream.start_kill()?;
        timeout(Duration::from_secs(3), async {
            tokio::try_join!(self.viewer.wait(), self.stream.wait())
        })
        .await??;
        Ok(())
    }
}

async fn watch(control: &mut Control, host: &str, name: &str) -> io::Result<()> {
    let mut id = select(&control.rows().await?, name)?;
    let mut native = control.watch(host, id).await?;
    eprintln!("take | release | switch ID | quit");
    let (tx, mut lines) = tokio::sync::mpsc::channel(8);
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines().map_while(Result::ok) {
            if tx.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let mut heartbeat = tokio::time::interval(Duration::from_secs(2));
    loop {
        let line = tokio::select! {
            _=heartbeat.tick()=>{control.confirm(Request::Pulse).await?;continue}
            _=native.viewer.wait()=>return Err(broken()),
            _=&mut native.relay=>return Err(broken()),
            line=lines.recv()=>line,
        };
        let Some(line) = line else {
            return Err(broken());
        };
        let parts: Vec<_> = line.split_whitespace().collect();
        match parts.as_slice() {
            ["quit"] => {
                control.confirm(Request::Detach).await?;
                return native.stop().await;
            }
            ["switch", name] => {
                let next = match select(&control.rows().await?, name) {
                    Ok(id) => id,
                    Err(error) => {
                        eprintln!("{error}");
                        continue;
                    }
                };
                control.confirm(Request::Detach).await?;
                native.stop().await?;
                native = control.watch(host, next).await?;
                id = next;
            }
            [op @ ("take" | "release")] => {
                let human = *op == "take";
                match control
                    .call(if human {
                        Request::Take
                    } else {
                        Request::Release
                    })
                    .await?
                {
                    Reply::Stream(ticket) if ticket.id == id => {
                        native.stop().await?;
                        native = Native::open(control, host, ticket, human).await?;
                    }
                    Reply::Automation => eprintln!("automation is running"),
                    Reply::Busy => eprintln!("control change refused"),
                    _ => return Err(broken()),
                }
            }
            _ => eprintln!("take | release | switch ID | quit"),
        }
    }
}

fn operator_only() -> Result<(), AppError> {
    if crate::domain::THREAD_ENV_VARS
        .into_iter()
        .chain([crate::thread_ref::T3_THREAD_ENV, crate::run_env::TASK_ID])
        .any(|name| std::env::var_os(name).is_some())
    {
        return Err(AppError::Usage {
            message: "run this command from an operator terminal".into(),
        });
    }
    Ok(())
}

pub(super) async fn run(ctx: &Ctx, command: DesktopCommand) -> Result<ExitCode, AppError> {
    let (host, target) = match command {
        #[cfg(target_os = "linux")]
        DesktopCommand::Local(local) => return local::run(ctx, local).await,
        DesktopCommand::List { host } => (host, None),
        DesktopCommand::Watch { host, id } => (host, Some(id)),
    };
    operator_only()?;
    let mut control = Control(ssh(&host, false)?);
    match target {
        None => list(ctx, &control.rows().await?)?,
        Some(id) => {
            use tokio::signal::unix::{SignalKind, signal};
            let mut terminate = signal(SignalKind::terminate())?;
            let mut hangup = signal(SignalKind::hangup())?;
            tokio::select! {
                result=watch(&mut control,&host,&id)=>result?,
                _=tokio::signal::ctrl_c()=>return Err(broken().into()),
                _=terminate.recv()=>return Err(broken().into()),
                _=hangup.recv()=>return Err(broken().into()),
            }
        }
    }
    control.0.kill().await?;
    Ok(ExitCode::SUCCESS)
}

#[cfg(target_os = "linux")]
pub(super) fn bridge(ctx: &Ctx, stream: bool) -> Result<ExitCode, AppError> {
    use std::{
        io::Write,
        net::Shutdown,
        os::{fd::AsFd, unix::net::UnixStream},
    };
    operator_only()?;
    let mut socket = UnixStream::connect(ctx.home.sock_path())?;
    let protocol = if stream {
        "homebased-vnc"
    } else {
        "homebased-control"
    };
    write!(
        socket,
        "POST /v1/desktop/view HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: {protocol}\r\nContent-Length: 0\r\n\r\n"
    )?;
    let mut reader = io::BufReader::new(socket.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    if !line.starts_with("HTTP/1.1 101 ") {
        return Err(io::Error::other("desktop transport unavailable").into());
    }
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Err(broken().into());
        }
        if line == "\r\n" {
            break;
        }
    }
    std::thread::spawn(move || {
        let _ = relay(io::stdin().lock(), &mut socket);
        let _ = socket.shutdown(Shutdown::Both);
    });
    let output = std::fs::File::from(io::stdout().as_fd().try_clone_to_owned()?);
    relay(reader, output)?;
    Ok(ExitCode::SUCCESS)
}

#[cfg(target_os = "linux")]
fn relay(mut input: impl io::Read, mut output: impl io::Write) -> io::Result<()> {
    // send even a short binary handshake immediately, without line or pipe buffering
    let mut buf = [0; 32768];
    loop {
        let n = match input.read(&mut buf) {
            Ok(0) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => other?,
        };
        output.write_all(&buf[..n])?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::desktop::view::{Control as Mode, OwnerLabel};

    #[test]
    fn unique_suffix_full_id_and_occupied_desktop() {
        let row = |id| Listing {
            id: Uuid::from_u128(id),
            project: "/shared".into(),
            owner: OwnerLabel::Manual,
            seconds_left: 30,
            availability: Availability::Ready {
                control: Mode::Agent,
                occupied: false,
                automation: false,
            },
        };
        let mut rows = [row(0x1_12345678), row(0x2_12345678)];
        assert!(select(&rows, "12345678").is_err());
        assert_eq!(short_id(&rows[0], &rows), "112345678");
        assert_eq!(select(&rows, "212345678").unwrap(), rows[1].id);
        assert_eq!(select(&rows, &rows[0].id.to_string()).unwrap(), rows[0].id);
        rows[1].availability = Availability::Ready {
            control: Mode::Transferring,
            occupied: true,
            automation: false,
        };
        assert!(select(&rows, "212345678").is_err());
        rows[1].availability = Availability::Unavailable;
        assert!(select(&rows, "212345678").is_err());
        assert!(select(&rows, "12345678").is_err());
        assert_eq!(select(&rows, "112345678").unwrap(), rows[0].id);
        assert!(select(&rows, "").is_err());
    }

    #[test]
    fn ssh_destination_cannot_add_options_or_commands() {
        for bad in ["-oProxyCommand=bad", "a;whoami", "foo bar", "", "a\nb"] {
            assert!(host(bad).is_err());
        }
        assert_eq!(host("operator@dev-lab").unwrap(), "operator@dev-lab");
    }
}
