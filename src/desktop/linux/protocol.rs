//! Session capabilities terminate at the daemon. The helper receives only scoped operations
use super::identity::Session;
pub(super) use crate::desktop::view::{Control, Ticket};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::{
    fs,
    io::{self, Read},
};
use uuid::Uuid;

pub(super) type Result<T> = std::result::Result<T, Failure>;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Failure {
    Disabled,
    Caller,
    Session,
    Lookup,
    Project,
    Invalid,
    Busy,
    Capacity,
    Memory,
    Storage,
    Space,
    Journal,
    Unit,
    Limits,
    Timeout,
    Display,
    Cookie,
    Bus,
    WindowManager,
    Frame,
    Helper,
    Expired,
    Stale,
    Target,
    Bounds,
    Launch,
    Input,
    Paused,
    Automation,
    Stopping,
}

impl From<io::Error> for Failure {
    fn from(_: io::Error) -> Self {
        Self::Storage
    }
}

pub(super) fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes)
}

#[derive(Deserialize, Serialize, Clone)]
pub(crate) struct Token(String);

impl Token {
    pub(super) fn issue() -> Result<Self> {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        Ok(Self(URL_SAFE_NO_PAD.encode(random::<32>()?)))
    }

    pub(super) fn key(&self) -> Session {
        Session::Manual(Sha256::digest(self.0.as_bytes()).into())
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Request {
    Agent {
        command: AgentCommand,
    },
    Inventory,
    Create {
        project: PathBuf,
    },
    Open {
        token: Token,
    },
    End {
        token: Token,
    },
    Status {
        token: Token,
    },
    Close {
        token: Token,
        id: Uuid,
    },
    Keepalive {
        token: Token,
        id: Uuid,
        seconds: u32,
    },
    Act {
        token: Token,
        id: Uuid,
        action: Action,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    Launch {
        mode: LaunchMode,
        program: Program,
        args: Vec<String>,
    },
    Windows,
    Screenshot,
    Focus {
        window: Window,
    },
    Input {
        frame: Uuid,
        window: Window,
        event: Input,
    },
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LaunchMode {
    Interactive,
    Automation,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Program {
    Chromium,
    Electron,
    Playwright,
    Executable(PathBuf),
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Input {
    Click {
        x: u16,
        y: u16,
        button: Button,
    },
    Scroll {
        x: u16,
        y: u16,
        direction: Direction,
    },
    Key {
        chord: String,
    },
    Type {
        text: String,
    },
}

#[derive(Serialize, Deserialize, Clone, Debug, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Button {
    Left,
    Middle,
    Right,
}

#[derive(Serialize, Deserialize, Clone, Debug, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Up,
    Down,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub desktop: Uuid,
    pub xid: u32,
}

#[derive(Serialize, Deserialize, Clone, Copy)]
pub(crate) struct Access {
    pub control: Control,
    pub automation: bool,
    /// Only the helper can attest that a viewer is still connected
    pub viewer: Option<Uuid>,
}

impl Access {
    pub(super) fn permit(self) -> Result<()> {
        match self.control {
            Control::Agent => Ok(()),
            _ => Err(Failure::Paused),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) enum Command {
    Probe,
    Act(Action),
    Control(Uuid, Operation),
    Stream(Ticket),
    Disconnected(Ticket),
    Recover,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Output {
    Stream {
        ticket: Ticket,
    },
    Live {
        id: Uuid,
        access: Access,
        occupied: bool,
    },
    Frame {
        frame: Uuid,
        width: u16,
        height: u16,
        active: Option<Window>,
        png: String,
    },
    Windows {
        active: Option<Window>,
        windows: Vec<Window>,
    },
    Launched {
        pid: u32,
    },
    Done,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Entry {
    pub id: Uuid,
    pub unit: String,
    pub project: PathBuf,
    pub expires: i64,
    pub state: Condition,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Condition {
    Starting,
    Ready,
    Stopping,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum Response {
    Inventory {
        entries: Vec<Entry>,
        claims_mib: std::collections::BTreeMap<Uuid, u64>,
    },
    Created {
        token: Token,
    },
    Absent,
    Ready {
        id: Uuid,
        expires: i64,
        warning: bool,
        access: Access,
        launch_blocked: Option<Failure>,
        #[serde(flatten)]
        agent: Option<Details>,
        #[serde(skip_serializing_if = "Option::is_none")]
        output: Option<Output>,
    },
    Stopping {
        id: Uuid,
    },
    Action {
        output: Output,
    },
    Error {
        error: Failure,
    },
}

#[derive(Serialize, Deserialize, Clone, Copy)]
pub(super) enum Operation {
    Watch,
    Take,
    Release,
    Pulse,
    Detach,
    Lost,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum AgentCommand {
    Open,
    Status,
    Close,
    Keepalive { seconds: u32 },
    Act { action: Action },
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Details {
    pub owner: crate::desktop::view::OwnerLabel,
    pub label: String,
    pub watch: String,
}
