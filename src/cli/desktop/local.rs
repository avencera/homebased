//! Send operations over the state directory socket. The daemon identifies its peer

use base64::{Engine, engine::general_purpose::STANDARD};
use clap::{Args, Subcommand};
use serde_json::json;
use std::{
    fs::OpenOptions,
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};
use uuid::Uuid;

use super::{AppError, Ctx, OutputMode};
use crate::{client::Client, desktop::linux::protocol::*};

/// Actions on the calling session
#[derive(Debug, Subcommand)]
pub enum Local {
    /// Open a desktop for this project or return the existing one
    Open,
    /// Start an application in the current project. Use -- before the program
    Run {
        /// Block takeover while this foreground driver runs
        #[arg(long)]
        automation: bool,
        /// chromium, electron, playwright or a local executable, followed by arguments
        #[arg(last=true,required=true,num_args=1..)]
        argv: Vec<String>,
    },
    /// Inspect the desktop without opening or renewing it
    Status,
    /// List managed window handles
    Windows,
    /// Activate a window on this desktop
    Focus {
        /// DESKTOP_UUID:XID or the JSON window handle
        #[arg(value_parser=window)]
        window: Window,
    },
    /// Capture a fresh frame and return its ID, size and active window
    Screenshot {
        /// Write the image to a new private PNG file
        #[arg(long)]
        png: Option<PathBuf>,
    },
    /// Click within the active window
    Click {
        #[command(flatten)]
        target: Target,
        x: u16,
        y: u16,
        #[arg(long, value_enum, default_value = "left")]
        button: Button,
    },
    /// Scroll one step at this position
    Scroll {
        #[command(flatten)]
        target: Target,
        x: u16,
        y: u16,
        #[arg(value_enum)]
        direction: Direction,
    },
    /// Send one key chord, such as ctrl+a
    Key {
        #[command(flatten)]
        target: Target,
        chord: String,
    },
    /// Type up to 1024 UTF-8 bytes from standard input
    Type {
        #[command(flatten)]
        target: Target,
    },
    /// Extend the idle deadline within the lifetime limit
    Keepalive { seconds: u32 },
    /// Close this desktop and remove its private files
    Close,
    /// Test a live window and cleanup in a temporary manual session
    SelfTest,
}

/// One input attempt against the captured foreground window
#[derive(Debug, Args)]
pub struct Target {
    #[arg(long)]
    frame: Uuid,
    /// DESKTOP_UUID:XID or the JSON window handle
    #[arg(long,value_parser=window)]
    window: Window,
}

fn window(value: &str) -> Result<Window, String> {
    let invalid = || "expected DESKTOP_UUID:XID or a JSON window handle".to_owned();
    if value.starts_with('{') {
        return serde_json::from_str(value).map_err(|_| invalid());
    }
    let (id, xid) = value.split_once(':').ok_or_else(invalid)?;
    Ok(Window {
        desktop: id.parse().map_err(|_| invalid())?,
        xid: xid.parse().map_err(|_| invalid())?,
    })
}

impl Target {
    fn input(self, event: Input) -> Action {
        Action::Input {
            window: self.window,
            frame: self.frame,
            event,
        }
    }
}

fn usage(message: &str) -> AppError {
    AppError::Usage {
        message: message.into(),
    }
}

impl Local {
    fn operation(self) -> Result<(AgentCommand, Option<PathBuf>), AppError> {
        let mut image = None;
        let action = match self {
            Self::Open => return Ok((AgentCommand::Open, None)),
            Self::Status => return Ok((AgentCommand::Status, None)),
            Self::Close => return Ok((AgentCommand::Close, None)),
            Self::Keepalive { seconds } => return Ok((AgentCommand::Keepalive { seconds }, None)),
            Self::Run { automation, argv } => {
                let mut args = argv.into_iter();
                let name = args.next().ok_or_else(|| usage("expected a program"))?;
                let program = match name.as_str() {
                    "chromium" => Program::Chromium,
                    "electron" => Program::Electron,
                    "playwright" if automation => Program::Playwright,
                    "playwright" => return Err(usage("use --automation for Playwright")),
                    _ if name.contains('/') => Program::Executable(std::path::absolute(name)?),
                    _ => Program::Executable(
                        which::which(name).map_err(|_| usage("executable unavailable"))?,
                    ),
                };
                Action::Launch {
                    mode: if automation {
                        LaunchMode::Automation
                    } else {
                        LaunchMode::Interactive
                    },
                    program,
                    args: args.collect(),
                }
            }
            Self::Windows => Action::Windows,
            Self::Focus { window } => Action::Focus { window },
            Self::Screenshot { png } => {
                image = png;
                Action::Screenshot
            }
            Self::Click {
                target,
                x,
                y,
                button,
            } => target.input(Input::Click { x, y, button }),
            Self::Scroll {
                target,
                x,
                y,
                direction,
            } => target.input(Input::Scroll { x, y, direction }),
            Self::Key { target, chord } => target.input(Input::Key { chord }),
            Self::Type { target } => {
                let invalid = || usage("expected 1 to 1024 UTF-8 bytes without NUL");
                let mut bytes = Vec::new();
                io::stdin().lock().take(1025).read_to_end(&mut bytes)?;
                if bytes.is_empty() || bytes.len() > 1024 || bytes.contains(&0) {
                    return Err(invalid());
                }
                let text = String::from_utf8(bytes).map_err(|_| invalid())?;
                target.input(Input::Type { text })
            }
            Self::SelfTest => unreachable!("separate operator test"),
        };
        Ok((AgentCommand::Act { action }, image))
    }
}

async fn call(client: &Client, request: Request) -> Result<Response, AppError> {
    client.post_json("/v1/desktop", &request).await
}

pub(super) async fn run(ctx: &Ctx, local: Local) -> Result<ExitCode, AppError> {
    let client = Client::new(ctx.home.sock_path());
    if matches!(local, Local::SelfTest) {
        super::operator_only()?;
        return self_test(ctx, &client).await;
    }
    let (command, image) = local.operation()?;
    let response = call(&client, Request::Agent { command }).await?;
    let success = matches!(response, Response::Ready { .. } | Response::Absent);
    let mut value = serde_json::to_value(response)?;
    if let Some(output) = value
        .get_mut("output")
        .and_then(serde_json::Value::as_object_mut)
        && let Some(png) = output.remove("png")
        && let Some(path) = image
    {
        let data = STANDARD
            .decode(
                png.as_str()
                    .ok_or_else(|| io::Error::other("missing image"))?,
            )
            .map_err(|_| io::Error::other("invalid image"))?;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?
            .write_all(&data)?;
    }
    match ctx.output {
        OutputMode::Quiet if success => println!("{}", value["id"].as_str().unwrap_or("absent")),
        OutputMode::Human | OutputMode::Quiet if !success => {
            let code = value["error"].as_str().unwrap_or("stopping");
            eprintln!("desktop {code}");
            if matches!(code, "lookup" | "session") {
                eprintln!(
                    "Automatic attachment unavailable. Check the launcher and current session."
                )
            }
        }
        _ => ctx.print_json(value)?,
    }
    Ok(if success {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

struct TestSession<'a> {
    client: &'a Client,
    token: Token,
    id: Uuid,
}

impl TestSession<'_> {
    async fn act(&self, action: Action) -> Result<Output, Failure> {
        match call(
            self.client,
            Request::Act {
                token: self.token.clone(),
                id: self.id,
                action,
            },
        )
        .await
        .map_err(|_| Failure::Helper)?
        {
            Response::Action { output } => Ok(output),
            Response::Error { error } => Err(error),
            _ => Err(Failure::Helper),
        }
    }

    async fn exercise(&self) -> Result<(), Failure> {
        let launched = self
            .act(Action::Launch {
                mode: LaunchMode::Interactive,
                program: Program::Executable("/usr/bin/xmessage".into()),
                args: [
                    "-center",
                    "-buttons",
                    "OK:0",
                    "-default",
                    "OK",
                    "Homebased desktop test",
                ]
                .map(String::from)
                .into(),
            })
            .await?;
        if !matches!(launched, Output::Launched { .. }) {
            return Err(Failure::Launch);
        }
        let mut window = None;
        for _ in 0..50 {
            if let Output::Windows {
                active: Some(w),
                windows,
            } = self.act(Action::Windows).await?
                && w.desktop == self.id
                && windows == [w]
            {
                window = Some(w);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let window = window.ok_or(Failure::Target)?;
        let Output::Frame {
            frame,
            width: 1600,
            height: 900,
            active: Some(active),
            png,
        } = self.act(Action::Screenshot).await?
        else {
            return Err(Failure::Frame);
        };
        if active != window || !png.starts_with("iVBOR") {
            return Err(Failure::Frame);
        }
        if !matches!(
            self.act(Action::Input {
                frame,
                window,
                event: Input::Key {
                    chord: "Return".into()
                }
            })
            .await?,
            Output::Done
        ) {
            return Err(Failure::Input);
        }
        for _ in 0..50 {
            if let Output::Windows { windows, .. } = self.act(Action::Windows).await?
                && windows.is_empty()
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(Failure::Input)
    }
}

async fn check(client: &Client) -> Result<Uuid, Failure> {
    let send = async |request| call(client, request).await.map_err(|_| Failure::Helper);
    let token = match send(Request::Create {
        project: std::env::current_dir()?,
    })
    .await?
    {
        Response::Created { token } => token,
        Response::Error { error } => return Err(error),
        _ => return Err(Failure::Session),
    };
    let exercise = async {
        let id = match send(Request::Open {
            token: token.clone(),
        })
        .await?
        {
            Response::Ready { id, .. } => id,
            Response::Error { error } => return Err(error),
            _ => return Err(Failure::Launch),
        };
        TestSession {
            client,
            token: token.clone(),
            id,
        }
        .exercise()
        .await?;
        Ok(id)
    }
    .await;
    if !matches!(send(Request::End { token }).await?, Response::Absent) {
        return Err(Failure::Stopping);
    }
    let id = exercise?;
    match send(Request::Inventory).await? {
        Response::Inventory {
            entries,
            claims_mib,
        } if !entries.iter().any(|e| e.id == id) && !claims_mib.contains_key(&id) => Ok(id),
        _ => Err(Failure::Stopping),
    }
}

async fn self_test(ctx: &Ctx, client: &Client) -> Result<ExitCode, AppError> {
    let result = check(client).await;
    let value = match result {
        Ok(id) => {
            json!({"check":"desktop-self-test","status":"passed","reason":"A live window closed on Return. The desktop and its memory claim were removed.","id":id})
        }
        Err(Failure::Disabled) => {
            json!({"check":"desktop-self-test","status":"disabled","reason":"Desktop policy is disabled"})
        }
        Err(error) => {
            json!({"check":"desktop-self-test","status":"failed","reason":format!("Desktop test failed ({error:?})")})
        }
    };
    ctx.print_json(value)?;
    Ok(if result.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
