//! Start a new top-level T3 thread on this machine, as T3's own
//! `t3_thread_launch` MCP tool does
//!
//! - `orchestration.launchThread` (`OrchestrationV2ThreadLaunchInput` in
//!   `packages/contracts/src/orchestrationV2.ts`) creates the thread, prepares
//!   its workspace, runs the project setup script, and starts the first
//!   message in one call. It needs the `orchestration:operate` scope. A repeated
//!   `commandId` returns the first thread with `resumed: true` instead of
//!   launching again. A workspace that cannot be prepared, such as a `baseRef`
//!   that does not resolve, fails the run inside the new thread, not the call;
//!   the MCP tool checks those up front, the RPC does not
//! - The MCP endpoint itself accepts only the credential T3 issues each of its
//!   own threads, so a bearer session cannot call `t3_thread_launch`
//! - Projects come from `projection_projects` in `statev2.sqlite`. The default
//!   model comes from `settings.json`: the project's entry under
//!   `projectSettingsOverrides`, then the project's
//!   `default_model_selection_json`, then `defaultModelSelection`. That order is
//!   homebased's choice; T3 documents none
//! - `server.getConfig` (scope `orchestration:read`, which an issued session
//!   has) returns `providers`, one snapshot per provider instance with its
//!   `instanceId`, `driver`, and `enabled`. Which instances are enabled is
//!   T3's own rule, per project and per build, so homebased asks rather than
//!   reading settings. `launchThread` refuses a disabled or unknown instance
//!   at call time; homebased adds the enabled ones to that refusal
//! - `t3 project add` creates a project through the running server's
//!   `orchestration.dispatch` HTTP route, or in the state database when no
//!   server answers (`apps/server/src/cli/project.ts`). It refuses a root that
//!   already is a project and prints only a human summary, so homebased checks
//!   for an existing project first and reads the new one back from the table
//! - `environment-id` in the user data names this T3 environment, which the
//!   `t3code://threads/<environment>/<thread>` link needs to open a thread on
//!   another machine
//! - T3 `0.1.11` checks a worktree base inside `launchThread` and refuses the
//!   call, while earlier releases fail the new thread's run instead; homebased
//!   checks the base itself first, see [`super::git`], so a missing base fails
//!   the same way on every release and names what to push

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::client::{
    ClientHandle, IssueError, T3Cli, load_runtime, with_client_async, with_client_blocking,
};
use super::git::{BaseProblem, CLONE_TIMEOUT, Git, RepoKey, RepoSelector};
use super::rpc::Exit;
use super::{ApiFailure, T3Env, deterministic_id, state_connection, state_path};

const LAUNCH_METHOD: &str = "orchestration.launchThread";
const LAUNCH_ERROR: &str = "OrchestrationV2ThreadLaunchError";
// the call returns once the thread exists; workspace preparation runs after it
const LAUNCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest first message in UTF-8 bytes, below T3's 120,000-character limit
pub const MESSAGE_MAX_BYTES: usize = 100 * 1024;
const TITLE_MAX_CHARS: usize = 80;
const PROJECTS_SQL: &str = "
    SELECT project_id, title, workspace_root, default_model_selection_json
    FROM projection_projects
    WHERE deleted_at IS NULL
    ORDER BY title, project_id";
// projects listed in a not-found error, enough to spot the intended one
const LISTED_PROJECTS: usize = 50;
const PROJECT_MUTATE_PATH: &str = "/api/projects/mutate";
const PROJECT_UPDATE_TIMEOUT: Duration = Duration::from_secs(30);
// enough of T3's schema error to name the bad field
const REFUSAL_DETAIL_CHARS: usize = 500;
const CONFIG_METHOD: &str = "server.getConfig";
const CONFIG_TIMEOUT: Duration = Duration::from_secs(10);

/// Where a launched thread works
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Workspace {
    /// The project checkout
    #[default]
    Root,
    /// A new git worktree that T3 creates and runs the project setup in
    Worktree {
        /// Branch or commit the worktree starts from
        base_ref: String,
        /// Branch to create; T3 names one from the first message when omitted
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch: Option<String>,
        /// Fetch `base_ref` from origin before creating the worktree
        #[serde(default)]
        start_from_origin: bool,
    },
    /// One of the project's existing git worktrees
    ExistingWorktree {
        /// Absolute path, or a path starting with `~/`, on the launching machine
        path: String,
        /// Branch to record for the thread
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch: Option<String>,
    },
}

/// Permission mode of a launched thread, as T3 names it
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum RuntimeMode {
    /// Every action that needs approval waits for a person
    ApprovalRequired,
    /// Edits run, other actions wait for approval
    AutoAcceptEdits,
    /// The provider decides what needs approval
    Auto,
    /// Nothing waits for approval; a thread on another machine has nobody to approve it
    #[default]
    FullAccess,
}

/// Whether a launched thread plans before it acts
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum InteractionMode {
    /// Act on the message
    #[default]
    Default,
    /// Plan first
    Plan,
}

/// Provider instance and model for a launched thread
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelChoice {
    /// T3 provider instance id, such as `claude` or `codex`; instances are
    /// named per machine, so a driver name such as `claudeAgent` may be disabled
    pub provider: String,
    /// Model id, such as `claude-opus-5-5`
    pub model: String,
}

/// One model option, such as `effort` for Claude or `reasoningEffort` for Codex
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelOption {
    /// Option id the provider advertises
    pub id: String,
    /// Selected value
    pub value: OptionValue,
}

/// Value of a model option; T3 options are strings or booleans
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum OptionValue {
    /// Boolean option, such as `fastMode`
    Flag(bool),
    /// Select option, such as an effort level
    Text(String),
}

/// What to launch, independent of the machine that launches it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LaunchSpec {
    /// Caller retry identity; a repeat returns the thread the first call made
    pub request_id: Uuid,
    /// T3 project id, its workspace root path, its exact title, or the
    /// repository its origin remote names, as `owner/repo` or a remote URL
    pub project: String,
    /// Clone the repository `project` names and add it as a project when no
    /// project matches; skipped when absent, so a peer that predates clones
    /// still takes other launches
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clone: Option<CloneSpec>,
    /// Thread title; derived from the message when omitted
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// First message; the thread starts idle without one
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Where the thread works
    #[serde(default)]
    pub workspace: Workspace,
    /// Provider and model; the T3 default for the project when omitted
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelChoice>,
    /// Model options, which replace default options with the same id
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub model_options: Vec<ModelOption>,
    /// Permission mode
    #[serde(default)]
    pub runtime_mode: RuntimeMode,
    /// Interaction mode
    #[serde(default)]
    pub interaction_mode: InteractionMode,
}

impl LaunchSpec {
    /// Check the fields that do not depend on the launching machine
    pub fn validate(&self) -> Result<(), String> {
        let blank = |value: &str| value.trim().is_empty();
        if self.request_id.is_nil() {
            return Err("request id must not be nil".into());
        }
        if blank(&self.project) {
            return Err("project must not be empty".into());
        }
        if let Some(clone) = &self.clone {
            clone.validate(&self.project)?;
        }
        if self.title.as_deref().is_some_and(blank) {
            return Err("title must not be blank".into());
        }
        if self.message.as_deref().is_some_and(blank) {
            return Err("message must not be blank".into());
        }
        if self.title.is_none() && self.message.is_none() {
            return Err("pass a title, a message, or both".into());
        }
        if self
            .message
            .as_ref()
            .is_some_and(|message| message.len() > MESSAGE_MAX_BYTES)
        {
            return Err(format!(
                "message is longer than {MESSAGE_MAX_BYTES} bytes; put the detail in a file and name it"
            ));
        }

        let branch = match &self.workspace {
            Workspace::Root => None,
            Workspace::Worktree {
                base_ref, branch, ..
            } => {
                if blank(base_ref) {
                    return Err("worktree base ref must not be empty".into());
                }
                branch.as_deref()
            }
            Workspace::ExistingWorktree { path, branch } => {
                if !(path.starts_with('/') || path.starts_with("~/")) {
                    return Err("existing worktree path must be absolute or start with ~/".into());
                }
                branch.as_deref()
            }
        };
        if branch.is_some_and(blank) {
            return Err("branch must not be blank".into());
        }

        if let Some(model) = &self.model
            && (blank(&model.provider) || blank(&model.model))
        {
            return Err("provider and model must not be empty".into());
        }
        if self.model_options.iter().any(|option| blank(&option.id)) {
            return Err("model option ids must not be empty".into());
        }
        Ok(())
    }
}

/// Where to clone a repository that no project on the launching machine checks out
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloneSpec {
    /// Directory for the clone: absolute, or starting with `~/` on the
    /// launching machine; `~/code/<repo>` when omitted
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub into: Option<String>,
}

impl CloneSpec {
    fn validate(&self, project: &str) -> Result<(), String> {
        if RepoSelector::parse(project).is_none() {
            return Err(format!(
                "--clone-if-missing needs --project to name a repository, as owner/repo or a remote URL, not {project:?}"
            ));
        }
        match &self.into {
            Some(path) if !(path.starts_with('/') || path.starts_with("~/")) => {
                Err("clone directory must be absolute or start with ~/".into())
            }
            _ => Ok(()),
        }
    }
}

/// A thread that T3 launched
///
/// Unknown fields are ignored, so a newer peer can add some without its
/// answer to a launch that already happened failing to decode
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchedThread {
    /// T3 thread id, fixed by the request id
    pub thread_id: String,
    /// T3 project id
    pub project_id: String,
    /// T3 project title
    pub project_title: String,
    /// Project checkout on the launching machine
    pub workspace_root: String,
    /// Model selection the thread runs, as T3 stores it
    pub model: Value,
    /// Driver of the provider instance the thread runs, such as `claudeAgent`
    /// or `codex`; absent when T3 could not say, or from a peer that predates it
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    /// Whether an earlier call with the same request id already launched it
    pub resumed: bool,
    /// Link that opens the thread in T3 Code on any machine connected to this
    /// environment
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
}

/// A T3 project on this machine
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct T3Project {
    /// T3 project id
    pub id: String,
    /// T3 project title
    pub title: String,
    /// Project checkout
    pub workspace_root: String,
    /// Model a launch uses when it names none; `None` means a launch must name one
    pub default_model: Option<Value>,
}

/// A provider instance T3 has enabled, which a launch names with `--provider`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderInstance {
    /// Instance id, such as `claude` or `codex`
    pub id: String,
    /// Driver the instance runs, such as `claudeAgent` or `codex`
    pub driver: String,
    /// Name T3 shows for the instance, when settings give one
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
}

/// A checkout to add as a T3 project, independent of the machine that adds it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectSpec {
    /// Existing directory: absolute, or starting with `~/` on the adding machine
    pub path: String,
    /// Project title; T3 uses the directory name when omitted
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Icon to set or clear on the project, whether added now or already there.
    /// Skipped when absent, so a peer that predates icons still takes plain adds
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<IconChange>,
    /// Refuse a directory that is not a project yet instead of adding it
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub existing_only: bool,
}

impl ProjectSpec {
    /// Check the fields that do not depend on the adding machine
    pub fn validate(&self) -> Result<(), String> {
        if !(self.path.starts_with('/') || self.path.starts_with("~/")) {
            return Err("project path must be absolute or start with ~/".into());
        }
        if self
            .title
            .as_deref()
            .is_some_and(|title| title.trim().is_empty())
        {
            return Err("title must not be blank".into());
        }
        if self.existing_only && self.icon.is_none() {
            return Err("an existing project needs an icon to set or clear".into());
        }
        match &self.icon {
            Some(IconChange::Set(icon)) => icon.validate(),
            Some(IconChange::Clear) | None => Ok(()),
        }
    }
}

/// Tile color of a Lucide or monogram project icon, as T3 names it
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum IconColor {
    Gray,
    Red,
    Orange,
    Amber,
    Yellow,
    Lime,
    Green,
    Emerald,
    Teal,
    Cyan,
    Sky,
    Blue,
    Indigo,
    Violet,
    Purple,
    Fuchsia,
    Pink,
    Rose,
}

/// Icon T3 shows for a project in place of its favicon, in T3's own JSON shape
/// (`ProjectIcon` in `packages/contracts/src/orchestration.ts`)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ProjectIcon {
    /// Lucide icon by its kebab-case name, such as `audio-waveform`
    Lucide { name: String, color: IconColor },
    /// One emoji
    Emoji { emoji: String },
    /// Letters on a colored tile
    Monogram { text: String, color: IconColor },
}

impl ProjectIcon {
    /// Check the limits T3 enforces, so a typo fails before a token is issued.
    /// T3 checks a Lucide name's shape but not that the icon exists
    fn validate(&self) -> Result<(), String> {
        // T3 counts JavaScript string length, which is UTF-16 code units
        let within = |text: &str, max: usize| {
            let trimmed = text.trim();
            !trimmed.is_empty() && trimmed == text && text.encode_utf16().count() <= max
        };
        match self {
            Self::Lucide { name, .. } => {
                let kebab = name.split('-').all(|part| {
                    !part.is_empty()
                        && part
                            .bytes()
                            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9'))
                });
                if within(name, 64) && kebab {
                    Ok(())
                } else {
                    Err(format!(
                        "Lucide icon name {name:?} must be kebab-case, such as audio-waveform"
                    ))
                }
            }
            Self::Emoji { emoji } if within(emoji, 32) => Ok(()),
            Self::Emoji { .. } => {
                Err("emoji must be 1 to 32 characters without spaces around it".into())
            }
            Self::Monogram { text, .. }
                if within(text, 32) && text.chars().next().is_some_and(char::is_alphanumeric) =>
            {
                Ok(())
            }
            Self::Monogram { .. } => Err(
                "monogram must start with a letter or digit and be at most 32 characters".into(),
            ),
        }
    }
}

/// What to do with a project's icon
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IconChange {
    /// Show this icon
    Set(ProjectIcon),
    /// Remove the icon, so T3 shows the project's favicon again
    Clear,
}

/// A project that [`add_project`] added, or found already there
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddedProject {
    /// The project as T3 stores it
    pub project: T3Project,
    /// Whether the directory already was a project, which T3 kept as it was
    pub existed: bool,
}

/// Why a launch did not happen, or may have happened
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaunchError {
    /// No project matches the selector
    ProjectNotFound {
        /// Project the caller named
        selector: String,
        /// Title and root of the projects T3 has, up to 50
        projects: Vec<String>,
        /// Whether the selector names a repository, which a launch can clone
        repository: bool,
    },
    /// The worktree base resolves to no commit in the project's repository
    BaseMissing {
        /// Branch or commit the worktree was to start from
        base_ref: String,
        /// Project checkout it was looked up in
        workspace_root: String,
        /// Whether its branch was fetched from the remote first
        fetched: bool,
        /// The project's repository, from its origin, when it has one
        repository: Option<String>,
    },
    /// The request cannot launch as given, or T3 refused it
    Refused(String),
    /// T3 is not installed or running, or a transport failed before the request left
    Unavailable(String),
    /// The request reached T3 but no reply came back; repeating the request id
    /// is safe because T3 launches once per command id
    Uncertain(String),
    /// A T3 response did not match the pinned contract
    Changed(String),
}

impl From<IssueError> for LaunchError {
    fn from(error: IssueError) -> Self {
        match error {
            IssueError::Unavailable(detail) => Self::Unavailable(detail),
            IssueError::Changed(detail) => Self::Changed(detail),
        }
    }
}

impl From<ApiFailure> for LaunchError {
    fn from(failure: ApiFailure) -> Self {
        match failure {
            ApiFailure::Delivery(failure) => Self::Unavailable(failure.to_string()),
            ApiFailure::Unavailable(detail) => Self::Unavailable(detail),
            ApiFailure::Refused(detail) => Self::Refused(detail),
            ApiFailure::Uncertain(detail) => Self::Uncertain(detail),
            ApiFailure::Changed(detail) => Self::Changed(detail),
        }
    }
}

/// Projects T3 has on this machine, each with the model a launch uses by default
///
/// Reads the state database and settings on disk, so the server need not run
pub fn projects(env: &T3Env) -> Result<Vec<T3Project>, LaunchError> {
    let userdata = env.userdata();
    let state = state_path(&userdata);
    if !state.is_file() {
        return Err(LaunchError::Unavailable(
            "T3 has no state database on this machine".into(),
        ));
    }
    let settings = read_json(&userdata.join("settings.json"));

    let db = state_connection(&state)
        .map_err(|_| LaunchError::Unavailable("statev2.sqlite cannot be read".into()))?;
    let mut statement = db
        .prepare(PROJECTS_SQL)
        .map_err(|_| LaunchError::Changed("T3 project table cannot be read".into()))?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })
        .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
        .map_err(|_| LaunchError::Changed("T3 project table cannot be read".into()))?;

    Ok(rows
        .into_iter()
        .map(|(id, title, workspace_root, own_default)| {
            let own_default = own_default.and_then(|text| serde_json::from_str(&text).ok());
            T3Project {
                default_model: default_model(&settings, &id, own_default),
                id,
                title,
                workspace_root,
            }
        })
        .collect())
}

/// Enabled provider instances of the running T3 on this machine, by id, or
/// `None` when T3 is not running or cannot say
pub fn providers(env: &T3Env) -> Option<Vec<ProviderInstance>> {
    with_client_blocking(
        env,
        |client| async move { enabled_providers(&client).await },
    )
    .ok()
    .flatten()
}

/// Async version of [`providers`] for daemon handlers
pub(crate) async fn providers_async(env: &T3Env) -> Option<Vec<ProviderInstance>> {
    with_client_async(
        env,
        |client| async move { enabled_providers(&client).await },
    )
    .await
}

/// Add a directory on this machine as a T3 project, then apply the spec's icon
///
/// A directory that already is a project returns that project, so a retry
/// after a lost reply adds nothing twice. The icon applies either way, which
/// makes a retry after a failed icon change finish the job
pub fn add_project(env: &T3Env, spec: &ProjectSpec) -> Result<AddedProject, LaunchError> {
    spec.validate().map_err(LaunchError::Refused)?;
    let root = expand_home(&spec.path, &env.home);
    if !root.is_dir() {
        return Err(LaunchError::Refused(format!(
            "{} is not a directory on this machine",
            root.display()
        )));
    }
    let wanted = comparable(&root);
    let at_root = |projects: Vec<T3Project>| {
        projects
            .into_iter()
            .find(|project| comparable(Path::new(&project.workspace_root)) == wanted)
    };
    if let Some(project) = at_root(projects(env)?) {
        if let Some(change) = &spec.icon {
            set_icon_blocking(env, &project.id, change)?;
        }
        return Ok(AddedProject {
            project,
            existed: true,
        });
    }
    if spec.existing_only {
        return Err(LaunchError::Refused(format!(
            "{} is not a T3 project; add it with `homebased t3 project add`",
            root.display()
        )));
    }

    let root_arg = root.to_string_lossy().into_owned();
    // `--title=` and `--` keep a title or root that starts with a dash from
    // reading as a flag
    let title_arg = spec
        .title
        .as_deref()
        .map(|title| format!("--title={}", title.trim()));
    let env_for_add = env.clone();
    let root_display = root.display().to_string();
    let output = with_client_blocking(env, move |client| async move {
        client.check_server().await.map_err(LaunchError::from)?;
        let runtime = load_runtime(&env_for_add.userdata()).map_err(LaunchError::Unavailable)?;
        let cli = T3Cli::resolve(&env_for_add, runtime.pid).map_err(LaunchError::Unavailable)?;
        let mut args = vec!["project", "add"];
        args.extend(title_arg.as_deref());
        args.extend(["--", &root_arg]);
        cli.run_async("t3 project add", &args)
            .await
            .map_err(LaunchError::Unavailable)
    })
    .map_err(LaunchError::Unavailable)??;
    if !output.success {
        return Err(LaunchError::Refused(format!(
            "t3 project add failed for {root_display}; run it on that machine to see why"
        )));
    }

    let project = at_root(projects(env)?).ok_or_else(|| {
        LaunchError::Changed(format!(
            "t3 project add succeeded, but T3 lists no project at {}",
            root.display()
        ))
    })?;
    if let Some(change) = &spec.icon {
        set_icon_blocking(env, &project.id, change)?;
    }
    Ok(AddedProject {
        project,
        existed: false,
    })
}

fn set_icon_blocking(
    env: &T3Env,
    project_id: &str,
    change: &IconChange,
) -> Result<(), LaunchError> {
    let project_id = project_id.to_owned();
    let change = change.clone();
    with_client_blocking(env, move |client| async move {
        set_icon(&client, &project_id, &change).await
    })
    .map_err(LaunchError::Unavailable)?
}

/// Set or clear a project's icon through `POST /api/projects/mutate`, the route
/// T3's web client uses, since the `t3` CLI has no icon command
async fn set_icon(
    client: &ClientHandle,
    project_id: &str,
    change: &IconChange,
) -> Result<(), LaunchError> {
    // `null` clears the icon; T3 leaves an absent field unchanged
    let icon = match change {
        IconChange::Set(icon) => json!(icon),
        IconChange::Clear => Value::Null,
    };
    let update = json!({
        "type": "project.update",
        "commandId": Uuid::now_v7().to_string(),
        "projectId": project_id,
        "projectIcon": icon,
    });
    let response = client
        .post_json_authed(PROJECT_MUTATE_PATH, &update, PROJECT_UPDATE_TIMEOUT)
        .await
        .map_err(LaunchError::from)?;

    match response.status {
        200..=299 => Ok(()),
        status @ (400 | 422) => {
            // T3 answers a schema failure with an empty body
            let detail: String = response.body.chars().take(REFUSAL_DETAIL_CHARS).collect();
            let detail = if detail.trim().is_empty() {
                format!("HTTP {status}")
            } else {
                detail
            };
            Err(LaunchError::Refused(format!(
                "T3 refused the icon: {detail}"
            )))
        }
        401 | 403 | 404 => Err(LaunchError::Changed(format!(
            "T3 project update returned HTTP {} with a fresh session token",
            response.status
        ))),
        status => Err(LaunchError::Unavailable(format!(
            "T3 project update returned HTTP {status}"
        ))),
    }
}

/// Launch a thread in T3 on this machine
///
/// Project and model resolve from disk before T3 is contacted, so a request
/// that cannot launch issues no token
pub fn launch_thread(env: &T3Env, spec: &LaunchSpec) -> Result<LaunchedThread, LaunchError> {
    spec.validate().map_err(LaunchError::Refused)?;
    let (projects, project) = resolve_project(env, spec)?;
    // a retry after a lost reply returns the thread already launched, even
    // when its base has gone since
    if !launched_before(env, spec.request_id) {
        check_workspace(env, spec, &project)?;
    }
    let model = model_selection(spec, &project)?;

    let userdata = env.userdata();
    let ids = LaunchIds::new(spec.request_id);
    let payload = launch_payload(spec, &project, &model, &ids, &env.home);
    let environment = super::read_environment_id(&userdata);

    with_client_blocking(env, move |client| async move {
        let reply = match client
            .call_rpc(LAUNCH_METHOD, &payload, LAUNCH_TIMEOUT)
            .await
        {
            Ok(Exit::Success(value)) => value,
            Ok(Exit::Failure(cause)) => {
                return Err(with_providers(launch_failure(&cause), &client).await);
            }
            Err(error) if error.sent => return Err(LaunchError::Uncertain(error.failure.detail())),
            Err(error) => return Err(error.failure.into()),
        };

        // the thread id is ours, so a reply for another thread is a changed contract
        if reply.get("threadId").and_then(Value::as_str) != Some(ids.thread.as_str()) {
            return Err(LaunchError::Changed(
                "thread launch replied for another thread".into(),
            ));
        }

        // a retry with the same request id returns the first launch, whose project
        // and model may differ from this request's, so report what T3 holds
        let launched = reply.pointer("/projection/thread");
        let project = launched
            .and_then(|thread| thread.get("projectId"))
            .and_then(Value::as_str)
            .and_then(|id| projects.iter().find(|project| project.id == id))
            .unwrap_or(&project);
        let model = launched
            .and_then(|thread| thread.get("modelSelection"))
            .filter(|selection| is_model_selection(selection))
            .cloned()
            .unwrap_or(model);
        // instance ids are user-named, such as `claudeGmail`, so only the driver
        // says which agent runs the thread
        let driver = match model.get("instanceId").and_then(Value::as_str) {
            Some(instance) => enabled_providers(&client)
                .await
                .and_then(|list| list.into_iter().find(|provider| provider.id == instance))
                .map(|provider| provider.driver),
            None => None,
        };

        Ok(LaunchedThread {
            link: environment
                .map(|environment| format!("t3code://threads/{environment}/{}", ids.thread)),
            thread_id: ids.thread,
            project_id: project.id.clone(),
            project_title: project.title.clone(),
            workspace_root: project.workspace_root.clone(),
            model,
            driver,
            resumed: reply
                .get("resumed")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        })
    })
    .map_err(LaunchError::Unavailable)?
}

/// T3 thread id a launch with request id `request` makes, known before it runs
#[must_use]
pub fn launch_thread_id(request: Uuid) -> String {
    LaunchIds::new(request).thread
}

/// T3 ids for one launch, all fixed by the request id so a retry repeats them
struct LaunchIds {
    command: String,
    thread: String,
    message: String,
}

impl LaunchIds {
    fn new(request: Uuid) -> Self {
        let request = request.to_string();
        Self {
            command: format!("homebased:{request}"),
            thread: deterministic_id("homebased-t3-launch-thread", &request, ""),
            message: deterministic_id("homebased-t3-launch-message", &request, ""),
        }
    }
}

fn launch_payload(
    spec: &LaunchSpec,
    project: &T3Project,
    model: &Value,
    ids: &LaunchIds,
    home: &Path,
) -> Value {
    let strategy = match &spec.workspace {
        Workspace::Root => json!({ "type": "root" }),
        Workspace::Worktree {
            base_ref,
            branch,
            start_from_origin,
        } => {
            let mut strategy = json!({
                "type": "worktree",
                "baseRef": base_ref,
                "startFromOrigin": start_from_origin,
            });
            if let Some(branch) = branch {
                strategy["branch"] = json!(branch);
            }
            strategy
        }
        Workspace::ExistingWorktree { path, branch } => {
            let mut strategy = json!({
                "type": "existing_worktree",
                "worktreePath": expand_home(path, home),
            });
            if let Some(branch) = branch {
                strategy["branch"] = json!(branch);
            }
            strategy
        }
    };
    let (title, generated) = match (&spec.title, &spec.message) {
        (Some(title), _) => (title.trim().to_owned(), false),
        (None, Some(message)) => (title_from(message), true),
        // validation requires a title or a message
        (None, None) => (String::new(), false),
    };

    let mut payload = json!({
        "commandId": ids.command,
        "creationSource": "server",
        "threadId": ids.thread,
        "projectId": project.id,
        "title": title,
        "modelSelection": model,
        "runtimeMode": spec.runtime_mode,
        "interactionMode": spec.interaction_mode,
        "workspaceStrategy": strategy,
    });
    // a placeholder title from the message, which T3 replaces with a generated one
    if generated {
        payload["generateTitle"] = json!(true);
    }
    if let Some(text) = &spec.message {
        payload["initialMessage"] = json!({
            "messageId": ids.message,
            "text": text,
            "attachments": [],
        });
    }
    payload
}

/// First non-blank line of the message, cut to a sidebar-sized title
fn title_from(message: &str) -> String {
    let line = message
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("New thread");
    let mut title: String = line.chars().take(TITLE_MAX_CHARS).collect();
    if line.chars().count() > TITLE_MAX_CHARS {
        title.push('…');
    }
    title
}

/// A typed launch refusal, an uncertain outcome for a defect, or a changed contract
fn launch_failure(cause: &[Value]) -> LaunchError {
    let Some(first) = cause.first() else {
        return LaunchError::Changed("thread launch failed with an empty cause".into());
    };
    match first.get("_tag").and_then(Value::as_str) {
        Some("Fail") => {
            let error = first.get("error");
            let tag = error
                .and_then(|error| error.get("_tag"))
                .and_then(Value::as_str)
                .unwrap_or("an untagged error");
            if tag != LAUNCH_ERROR {
                return LaunchError::Changed(format!("thread launch failed with {tag}"));
            }
            let message = error
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("no reason given");
            LaunchError::Refused(format!("T3 refused the launch: {message}"))
        }
        // a defect or interruption can stop a launch partway; T3 finishes it on a retry
        Some("Die" | "Interrupt") => LaunchError::Uncertain(
            "thread launch stopped before it finished; retry the same request id".into(),
        ),
        _ => LaunchError::Changed("thread launch failed with an unknown cause".into()),
    }
}

/// The project `spec` names, cloned and added first when it asks for that and
/// none matches, with every project T3 lists
fn resolve_project(
    env: &T3Env,
    spec: &LaunchSpec,
) -> Result<(Vec<T3Project>, T3Project), LaunchError> {
    let listed = projects(env)?;
    let git = Git::find(env);
    let origin = |root: &str| git.as_ref()?.origin_url(Path::new(root));
    let missing = match find_project(&listed, &spec.project, &env.home, origin) {
        Ok(project) => {
            let project = project.clone();
            return Ok((listed, project));
        }
        Err(error @ LaunchError::ProjectNotFound { .. }) => error,
        Err(error) => return Err(error),
    };
    let (Some(clone), Some(repo)) = (&spec.clone, RepoSelector::parse(&spec.project)) else {
        return Err(missing);
    };
    let git = git.ok_or_else(|| {
        LaunchError::Refused("git is not installed on that machine, so it cannot clone".into())
    })?;

    let root = clone_repository(env, &git, &listed, &repo, clone, spec.request_id)?;
    let added = add_project(
        env,
        &ProjectSpec {
            path: root.to_string_lossy().into_owned(),
            title: None,
            icon: None,
            existing_only: false,
        },
    )?;
    Ok((projects(env)?, added.project))
}

/// Clone `repo` for a launch, into the clone directory or `~/code/<repo>`, and
/// return the checkout
///
/// The clone lands in a staging directory named by the request and moves into
/// place when complete, so a clone cut short leaves no half checkout there,
/// and a retry finds the finished one
fn clone_repository(
    env: &T3Env,
    git: &Git<'_>,
    listed: &[T3Project],
    repo: &RepoSelector,
    clone: &CloneSpec,
    request: Uuid,
) -> Result<PathBuf, LaunchError> {
    let into = match &clone.into {
        Some(path) => expand_home(path, &env.home),
        None => env.home.join("code").join(repo.name()),
    };
    let is_clone = |dir: &Path| {
        git.origin_url(dir)
            .and_then(|url| RepoKey::from_remote(&url))
            .is_some_and(|key| repo.matches(&key))
    };
    if into.exists() {
        if is_clone(&into) {
            return Ok(into);
        }
        return Err(LaunchError::Refused(format!(
            "{} exists and is not a clone of {}; pass --clone-into with another directory",
            into.display(),
            repo.name()
        )));
    }

    let parent = into.parent().ok_or_else(|| {
        LaunchError::Refused(format!("{} has no parent directory", into.display()))
    })?;
    fs::create_dir_all(parent).map_err(|error| {
        LaunchError::Unavailable(format!("cannot create {}: {error}", parent.display()))
    })?;
    sweep_staging(parent, repo.name());
    // each attempt its own, so a retry never deletes a clone still running
    let staging = parent.join(format!(
        "{}{}-{}",
        staging_prefix(repo.name()),
        request,
        Uuid::now_v7()
    ));
    let known: Vec<String> = listed
        .iter()
        .filter_map(|project| git.origin_url(Path::new(&project.workspace_root)))
        .collect();
    let url = repo.clone_url(known.iter().map(String::as_str));
    if let Err(reason) = git.clone_into(&url, &staging) {
        let _ = fs::remove_dir_all(&staging);
        return Err(LaunchError::Refused(reason));
    }

    if let Err(error) = fs::rename(&staging, &into) {
        let _ = fs::remove_dir_all(&staging);
        // another launch cloned the same repository there first
        if is_clone(&into) {
            return Ok(into);
        }
        return Err(LaunchError::Unavailable(format!(
            "cannot move the clone to {}: {error}",
            into.display()
        )));
    }
    Ok(into)
}

fn staging_prefix(name: &str) -> String {
    format!(".{name}.homebased-clone-")
}

/// Whether `suffix` is the `<request>-<attempt>` pair of UUIDs a clone
/// attempt names its staging directory with, so the sweep removes only those
fn is_attempt_suffix(suffix: &str) -> bool {
    const UUID_LEN: usize = 36;
    suffix.len() == UUID_LEN * 2 + 1
        && suffix.is_char_boundary(UUID_LEN)
        && suffix[UUID_LEN..].starts_with('-')
        && Uuid::parse_str(&suffix[..UUID_LEN]).is_ok()
        && Uuid::parse_str(&suffix[UUID_LEN + 1..]).is_ok()
}

/// Remove the staging directories of clones that a timeout or restart cut
/// short: those older than any clone can run
fn sweep_staging(parent: &Path, name: &str) {
    let prefix = staging_prefix(name);
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let stale = entry
            .metadata()
            .and_then(|meta| meta.modified())
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age > CLONE_TIMEOUT * 2);
        let file_name = entry.file_name();
        let owned = file_name
            .to_string_lossy()
            .strip_prefix(&prefix)
            .is_some_and(is_attempt_suffix);
        if stale && owned {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

/// Whether T3 here already has the thread of launch `request`
fn launched_before(env: &T3Env, request: Uuid) -> bool {
    let state = state_path(&env.userdata());
    state_connection(&state)
        .and_then(|db| {
            db.query_row(
                "SELECT 1 FROM orchestration_v2_projection_threads WHERE thread_id = ?1",
                [launch_thread_id(request)],
                |_| Ok(()),
            )
            .optional()
        })
        .is_ok_and(|found| found.is_some())
}

/// Refuse a worktree whose base the project's repository lacks, before T3 is
/// contacted
fn check_workspace(env: &T3Env, spec: &LaunchSpec, project: &T3Project) -> Result<(), LaunchError> {
    let Workspace::Worktree {
        base_ref,
        start_from_origin,
        ..
    } = &spec.workspace
    else {
        return Ok(());
    };
    // without git here T3 decides, as it did before this check
    let Some(git) = Git::find(env) else {
        return Ok(());
    };
    let root = Path::new(&project.workspace_root);
    match git.check_base(root, base_ref, *start_from_origin) {
        Ok(()) => Ok(()),
        Err(BaseProblem::NotRepository) => Err(LaunchError::Refused(format!(
            "project {} ({}) is not a git repository, so it cannot start a worktree; launch it without --worktree",
            project.title, project.workspace_root
        ))),
        Err(BaseProblem::Missing { fetched }) => Err(LaunchError::BaseMissing {
            base_ref: base_ref.clone(),
            workspace_root: project.workspace_root.clone(),
            fetched,
            repository: git
                .origin_url(root)
                .and_then(|url| RepoKey::from_remote(&url))
                .map(|key| key.as_str().to_owned()),
        }),
    }
}

/// The one project `selector` names: an id, a workspace root, a title, or
/// the repository of its `origin`, which `origin` reads for a project root
fn find_project<'a>(
    projects: &'a [T3Project],
    selector: &str,
    home: &Path,
    origin: impl Fn(&str) -> Option<String>,
) -> Result<&'a T3Project, LaunchError> {
    if let Some(project) = projects.iter().find(|project| project.id == selector) {
        return Ok(project);
    }

    let repository = RepoSelector::parse(selector);
    let mut matches: Vec<&T3Project> = if selector.starts_with('/') || selector.starts_with("~/") {
        let wanted = comparable(&expand_home(selector, home));
        projects
            .iter()
            .filter(|project| comparable(Path::new(&project.workspace_root)) == wanted)
            .collect()
    } else {
        projects
            .iter()
            .filter(|project| project.title == selector)
            .collect()
    };
    // a title wins, so a project titled `owner/repo` keeps working; origins
    // are read only when it does not match, one git call per project
    if let (true, Some(repository)) = (matches.is_empty(), &repository) {
        matches = projects
            .iter()
            .filter(|project| {
                origin(&project.workspace_root)
                    .and_then(|url| RepoKey::from_remote(&url))
                    .is_some_and(|key| repository.matches(&key))
            })
            .collect();
    }
    match matches.as_slice() {
        [project] => Ok(project),
        [] => Err(LaunchError::ProjectNotFound {
            selector: selector.to_owned(),
            projects: projects
                .iter()
                .take(LISTED_PROJECTS)
                .map(|project| format!("{} ({})", project.title, project.workspace_root))
                .collect(),
            repository: repository.is_some(),
        }),
        several => Err(LaunchError::Refused(format!(
            "{} projects match {selector:?}; pass one of their ids: {}",
            several.len(),
            several
                .iter()
                .map(|project| project.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

/// A path as it compares to another: resolved when it exists, else without a trailing slash
fn comparable(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| {
        let text = path.to_string_lossy();
        PathBuf::from(text.trim_end_matches('/'))
    })
}

fn expand_home(path: &str, home: &Path) -> PathBuf {
    match path.strip_prefix("~/") {
        Some(relative) => home.join(relative),
        None => PathBuf::from(path),
    }
}

/// The explicit model, else the project default, with the caller's options applied
fn model_selection(spec: &LaunchSpec, project: &T3Project) -> Result<Value, LaunchError> {
    let mut selection = match &spec.model {
        Some(choice) => json!({ "instanceId": choice.provider, "model": choice.model }),
        None => project.default_model.clone().ok_or_else(|| {
            LaunchError::Refused(format!(
                "pass --provider and --model: T3 names no default model for project {} on this machine",
                project.title
            ))
        })?,
    };
    if spec.model_options.is_empty() {
        return Ok(selection);
    }

    // an explicit model starts without options, since another model's may not apply
    let mut options = match (&spec.model, selection.get("options")) {
        (None, Some(Value::Array(options))) => options.clone(),
        _ => Vec::new(),
    };
    for option in &spec.model_options {
        let value = json!({ "id": option.id, "value": option.value });
        match options
            .iter_mut()
            .find(|existing| existing.get("id").and_then(Value::as_str) == Some(&option.id))
        {
            Some(existing) => *existing = value,
            None => options.push(value),
        }
    }
    selection["options"] = Value::Array(options);
    Ok(selection)
}

/// A refusal with the enabled provider instances added, since the usual cause
/// is a `--provider` that is disabled there; any other error as it was
async fn with_providers(error: LaunchError, client: &ClientHandle) -> LaunchError {
    let LaunchError::Refused(detail) = error else {
        return error;
    };
    let Some(providers) = enabled_providers(client).await else {
        return LaunchError::Refused(detail);
    };
    let enabled = providers
        .iter()
        .map(|provider| format!("{} ({})", provider.id, provider.driver))
        .collect::<Vec<_>>()
        .join(", ");
    LaunchError::Refused(format!(
        "{detail}; provider instances enabled there: {enabled}"
    ))
}

/// Enabled instances from `server.getConfig`, or `None` when the call fails
/// or its answer has no provider list
async fn enabled_providers(client: &ClientHandle) -> Option<Vec<ProviderInstance>> {
    let Ok(Exit::Success(config)) = client
        .call_rpc(CONFIG_METHOD, &json!({}), CONFIG_TIMEOUT)
        .await
    else {
        return None;
    };
    let snapshots = config.get("providers")?.as_array()?;
    let text = |snapshot: &Value, key| {
        snapshot
            .get(key)
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
            .map(str::to_owned)
    };

    let mut providers: Vec<ProviderInstance> = snapshots
        .iter()
        .filter(|snapshot| snapshot.get("enabled").and_then(Value::as_bool) == Some(true))
        .filter_map(|snapshot| {
            Some(ProviderInstance {
                id: text(snapshot, "instanceId")?,
                driver: text(snapshot, "driver")?,
                display_name: text(snapshot, "displayName"),
            })
        })
        .collect();
    providers.sort_by(|a, b| a.id.cmp(&b.id));
    Some(providers)
}

/// The first usable default model among the settings and the project's own
fn default_model(settings: &Value, project_id: &str, own: Option<Value>) -> Option<Value> {
    let escaped = project_id.replace('~', "~0").replace('/', "~1");
    let overridden = settings
        .pointer(&format!(
            "/projectSettingsOverrides/{escaped}/defaultModelSelection"
        ))
        .cloned();
    [
        overridden,
        own,
        settings.get("defaultModelSelection").cloned(),
    ]
    .into_iter()
    .flatten()
    .find(is_model_selection)
}

fn is_model_selection(value: &Value) -> bool {
    let named = |key| {
        value
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|text| !text.trim().is_empty())
    };
    named("instanceId") && named("model")
}

/// JSON in a file, or null when it is missing or invalid
fn read_json(path: &Path) -> Value {
    fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or(Value::Null)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde_json::{Value, json};
    use uuid::Uuid;

    use super::super::test_support::{
        FakeResponse, FakeT3Server, Fixture, TOKEN, live_pid, rpc_exit, ticket,
    };
    use super::{
        IconChange, IconColor, InteractionMode, LaunchError, LaunchIds, LaunchSpec, ModelChoice,
        ModelOption, OptionValue, ProjectIcon, ProjectSpec, RuntimeMode, Workspace, add_project,
        launch_thread, projects, providers,
    };

    fn spec(project: &str) -> LaunchSpec {
        LaunchSpec {
            request_id: Uuid::now_v7(),
            project: project.into(),
            clone: None,
            title: None,
            message: Some("Profile the release build\nthen report the hot paths".into()),
            workspace: Workspace::Root,
            model: None,
            model_options: Vec::new(),
            runtime_mode: RuntimeMode::FullAccess,
            interaction_mode: InteractionMode::Default,
        }
    }

    fn launched(thread: &str, resumed: bool, model: &Value) -> FakeResponse {
        FakeResponse::WebSocket(vec![rpc_exit(json!({
            "_tag": "Success",
            "value": {
                "threadId": thread,
                "projection": { "thread": { "projectId": "project-app", "modelSelection": model } },
                "resumed": resumed
            }
        }))])
    }

    fn write_settings(fixture: &Fixture, settings: &Value) {
        fs::write(
            fixture.userdata().join("settings.json"),
            settings.to_string(),
        )
        .unwrap();
    }

    /// A git repository at `root` with one commit on `main`, or `false`
    /// without git
    fn git_repository(root: &std::path::Path) -> bool {
        if which::which("git").is_err() {
            return false;
        }
        fs::create_dir_all(root).unwrap();
        let git = |args: &[&str]| {
            // the developer's own config, such as commit signing, stays out
            let status = std::process::Command::new("git")
                .args(["-c", "user.name=test", "-c", "user.email=test@example.com"])
                .args(["-c", "commit.gpgsign=false"])
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_CONFIG_SYSTEM", "/dev/null")
                .args(args)
                .current_dir(root)
                .output()
                .unwrap()
                .status;
            assert!(status.success(), "git {args:?}");
        };
        git(&["init", "--quiet", "--initial-branch=main"]);
        git(&["commit", "--quiet", "--allow-empty", "-m", "first"]);
        true
    }

    #[test]
    fn a_launch_sends_one_rpc_whose_retry_returns_the_same_thread() {
        let mut spec = spec("~/code/app");
        spec.workspace = Workspace::Worktree {
            base_ref: "main".into(),
            branch: Some("perf/release".into()),
            start_from_origin: true,
        };
        spec.model_options = vec![ModelOption {
            id: "effort".into(),
            value: OptionValue::Text("max".into()),
        }];
        let thread = LaunchIds::new(spec.request_id).thread;
        let first_model = json!({
            "instanceId": "claudeAgent",
            "model": "claude-opus-5-5",
            "options": [{ "id": "effort", "value": "max" }, { "id": "contextWindow", "value": "1m" }]
        });
        // instance ids are user-named, so the driver comes from T3's config
        let config = || {
            FakeResponse::WebSocket(vec![rpc_exit(json!({
                "_tag": "Success",
                "value": { "providers": [
                    { "instanceId": "codex", "driver": "codex", "enabled": true },
                    { "instanceId": "claudeAgent", "driver": "claudeAgent", "enabled": true }
                ] }
            }))])
        };
        let server = FakeT3Server::start(
            Some(2),
            vec![
                ticket(),
                launched(&thread, false, &first_model),
                ticket(),
                config(),
                ticket(),
                // T3 answers a repeated request with the thread the first one made
                launched(&thread, true, &first_model),
                ticket(),
                config(),
            ],
        );
        let fixture = Fixture::empty(Some(&server), live_pid());
        let root = fixture.dir.path().join("code/app");
        if !git_repository(&root) {
            return;
        }
        fixture
            .v2_state()
            .launch_project("project-app", "app", &root.to_string_lossy(), None);
        write_settings(
            &fixture,
            &json!({ "defaultModelSelection": {
                "instanceId": "claudeAgent",
                "model": "claude-opus-5-5",
                "options": [{ "id": "effort", "value": "high" }, { "id": "contextWindow", "value": "1m" }]
            }}),
        );
        fs::write(fixture.userdata().join("environment-id"), "env-1\n").unwrap();

        let first = launch_thread(&fixture.env, &spec).unwrap();
        let mut changed = spec.clone();
        changed.model = Some(ModelChoice {
            provider: "codex".into(),
            model: "gpt-6.1-sol".into(),
        });
        let retry = launch_thread(&fixture.env, &changed).unwrap();

        assert_eq!(first.thread_id, thread);
        assert!(!first.resumed);
        assert!(retry.resumed);
        assert_eq!(retry.thread_id, first.thread_id);
        // the retry reports the model T3 launched, not the one it asked for
        assert_eq!(retry.model, first_model);
        assert_eq!(first.driver.as_deref(), Some("claudeAgent"));
        assert_eq!(retry.driver.as_deref(), Some("claudeAgent"));
        assert_eq!(first.project_id, "project-app");
        assert_eq!(
            first.link.as_deref(),
            Some(format!("t3code://threads/env-1/{thread}").as_str())
        );
        let requests = server.requests();
        // each one-shot launch shares one ticket and WebSocket for launchThread + getConfig
        assert_eq!(requests.len(), 6, "{requests:?}");
        let rpc: Value = serde_json::from_str(&requests[1].body).unwrap();
        let retried: Value = serde_json::from_str(&requests[4].body).unwrap();
        assert_eq!(rpc["tag"], "orchestration.launchThread");
        assert_eq!(rpc["payload"]["commandId"], retried["payload"]["commandId"]);
        assert_eq!(rpc["payload"]["threadId"], retried["payload"]["threadId"]);
        assert_eq!(
            rpc["payload"]["initialMessage"]["messageId"],
            retried["payload"]["initialMessage"]["messageId"]
        );
        let payload = &rpc["payload"];
        assert_eq!(
            payload["commandId"],
            format!("homebased:{}", spec.request_id)
        );
        assert_eq!(payload["threadId"], thread);
        assert_eq!(payload["projectId"], "project-app");
        assert_eq!(payload["title"], "Profile the release build");
        assert_eq!(payload["generateTitle"], true);
        assert_eq!(payload["runtimeMode"], "full-access");
        assert_eq!(payload["interactionMode"], "default");
        assert_eq!(
            payload["workspaceStrategy"],
            json!({ "type": "worktree", "baseRef": "main", "branch": "perf/release", "startFromOrigin": true })
        );
        // the caller's effort replaces the default's, which keeps its other options
        assert_eq!(
            payload["modelSelection"],
            json!({
                "instanceId": "claudeAgent",
                "model": "claude-opus-5-5",
                "options": [{ "id": "effort", "value": "max" }, { "id": "contextWindow", "value": "1m" }]
            })
        );
        assert_eq!(
            payload["initialMessage"]["text"],
            "Profile the release build\nthen report the hot paths"
        );
        assert_eq!(fixture.revocations(), ["fake-session", "fake-session"]);
    }

    #[test]
    fn a_launch_that_cannot_resolve_contacts_no_t3_and_a_refusal_names_why() {
        let refusal = FakeResponse::WebSocket(vec![rpc_exit(json!({
            "_tag": "Failure",
            "cause": [{ "_tag": "Fail", "error": {
                "_tag": "OrchestrationV2ThreadLaunchError",
                "commandId": "homebased:x",
                "projectId": "project-app",
                "message": "Provider instance codex is disabled."
            }}]
        }))]);
        let server = FakeT3Server::start(Some(2), vec![ticket(), refusal]);
        let fixture = Fixture::empty(Some(&server), live_pid());
        fixture
            .v2_state()
            .launch_project("project-app", "app", "/srv/app", None);

        let no_model = launch_thread(&fixture.env, &spec("app"));
        let unknown = launch_thread(&fixture.env, &spec("/srv/missing"));
        assert!(server.requests().is_empty());
        assert!(fixture.revocations().is_empty());

        let mut explicit = spec("project-app");
        explicit.model = Some(ModelChoice {
            provider: "codex".into(),
            model: "gpt-6.1-sol".into(),
        });
        let refused = launch_thread(&fixture.env, &explicit);

        assert!(
            matches!(&no_model, Err(LaunchError::Refused(detail)) if detail.contains("--provider and --model")),
            "{no_model:?}"
        );
        assert_eq!(
            unknown,
            Err(LaunchError::ProjectNotFound {
                selector: "/srv/missing".into(),
                projects: vec!["app (/srv/app)".into()],
                repository: false,
            })
        );
        assert_eq!(
            refused,
            Err(LaunchError::Refused(
                "T3 refused the launch: Provider instance codex is disabled.".into()
            ))
        );
        let rpc: Value = serde_json::from_str(&server.requests()[1].body).unwrap();
        assert_eq!(
            rpc["payload"]["modelSelection"],
            json!({ "instanceId": "codex", "model": "gpt-6.1-sol" })
        );
        assert_eq!(fixture.revocations(), ["fake-session"]);
    }

    #[test]
    fn a_provider_refusal_lists_the_instances_t3_has_enabled() {
        let refusal = FakeResponse::WebSocket(vec![rpc_exit(json!({
            "_tag": "Failure",
            "cause": [{ "_tag": "Fail", "error": {
                "_tag": "OrchestrationV2ThreadLaunchError",
                "commandId": "homebased:x",
                "projectId": "project-app",
                "message": "Provider instance \"claudeAgent\" is disabled for project project-app."
            }}]
        }))]);
        // T3 decides which instances are enabled, whatever settings.json says
        let config = || {
            FakeResponse::WebSocket(vec![rpc_exit(json!({
                "_tag": "Success",
                "value": { "providers": [
                    { "instanceId": "codex", "driver": "codex", "enabled": true, "status": "ready" },
                    { "instanceId": "claudeAgent", "driver": "claudeAgent", "enabled": false, "status": "disabled" },
                    { "instanceId": "claude", "driver": "claudeAgent", "displayName": "Claude", "enabled": true, "status": "ready" },
                    { "instanceId": "cursor", "driver": "cursor", "enabled": false, "status": "disabled" }
                ] }
            }))])
        };
        let server = FakeT3Server::start(
            Some(2),
            vec![ticket(), refusal, ticket(), config(), ticket(), config()],
        );
        let fixture = Fixture::empty(Some(&server), live_pid());
        fixture
            .v2_state()
            .launch_project("project-app", "app", "/srv/app", None);

        let mut explicit = spec("app");
        explicit.model = Some(ModelChoice {
            provider: "claudeAgent".into(),
            model: "claude-opus-5-5".into(),
        });
        let refused = launch_thread(&fixture.env, &explicit);
        let listed = providers(&fixture.env).unwrap();

        assert_eq!(
            refused,
            Err(LaunchError::Refused(
                "T3 refused the launch: Provider instance \"claudeAgent\" is disabled for project \
                 project-app.; provider instances enabled there: claude (claudeAgent), codex (codex)"
                    .into()
            ))
        );
        let ids: Vec<(&str, Option<&str>)> = listed
            .iter()
            .map(|provider| (provider.id.as_str(), provider.display_name.as_deref()))
            .collect();
        assert_eq!(ids, [("claude", Some("Claude")), ("codex", None)]);
        // refusal + getConfig share the launch WebSocket, then providers() opens its own
        let config_request: Value = serde_json::from_str(&server.requests()[2].body).unwrap();
        assert_eq!(config_request["tag"], "server.getConfig");
        // the refusal's lookup reuses the launch session, then each session is revoked
        assert_eq!(fixture.revocations(), ["fake-session", "fake-session"]);
    }

    #[test]
    fn a_project_default_model_prefers_its_settings_override_then_its_own_then_the_global() {
        let fixture = Fixture::empty(None, live_pid());
        let model = |name: &str| json!({ "instanceId": "codex", "model": name });
        fixture
            .v2_state()
            .launch_project("overridden", "a", "/srv/a", Some(&model("own-a")))
            .launch_project("own", "b", "/srv/b", Some(&model("own-b")))
            .launch_project("plain", "c", "/srv/c", None)
            .launch_project(
                "broken",
                "d",
                "/srv/d",
                Some(&json!({ "model": "no-instance" })),
            );
        write_settings(
            &fixture,
            &json!({
                "defaultModelSelection": model("global"),
                "projectSettingsOverrides": {
                    "overridden": { "defaultModelSelection": model("override-a") }
                }
            }),
        );

        let defaults: Vec<(String, Option<Value>)> = projects(&fixture.env)
            .unwrap()
            .into_iter()
            .map(|project| (project.id, project.default_model))
            .collect();

        assert_eq!(
            defaults,
            [
                ("overridden".into(), Some(model("override-a"))),
                ("own".into(), Some(model("own-b"))),
                ("plain".into(), Some(model("global"))),
                ("broken".into(), Some(model("global"))),
            ]
        );
    }

    #[test]
    fn adding_a_project_runs_t3_once_and_a_repeat_reports_the_existing_one() {
        let Ok(sqlite) = which::which("sqlite3") else {
            return;
        };
        let server = FakeT3Server::start(Some(2), Vec::new());
        let fixture = Fixture::empty(Some(&server), live_pid());
        let state = fixture.userdata().join("statev2.sqlite");
        fixture.v2_state();
        fs::create_dir_all(fixture.dir.path().join("code/app")).unwrap();
        // stands in for `t3 project add`, which writes the project row
        let log = fixture.dir.path().join("t3.log");
        let script = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\n[ \"$1 $2 $4\" = 'project add --' ] || exit 3\n'{}' '{}' \"INSERT INTO projection_projects (project_id, title, workspace_root) VALUES ('project-new', 'App', '$5')\"\n",
            log.display(),
            sqlite.display(),
            state.display()
        );
        fs::write(fixture.dir.path().join("bin/t3"), script).unwrap();
        let spec = |path: &str| ProjectSpec {
            path: path.into(),
            title: Some(" App ".into()),
            icon: None,
            existing_only: false,
        };

        let missing = add_project(&fixture.env, &spec("~/code/missing"));
        let added = add_project(&fixture.env, &spec("~/code/app")).unwrap();
        let repeated = add_project(&fixture.env, &spec("~/code/app/")).unwrap();

        assert!(
            matches!(&missing, Err(LaunchError::Refused(detail)) if detail.contains("not a directory")),
            "{missing:?}"
        );
        let root = fixture.dir.path().join("code/app");
        assert!(!added.existed);
        assert_eq!(added.project.id, "project-new");
        assert_eq!(added.project.workspace_root, root.to_string_lossy());
        assert!(repeated.existed);
        assert_eq!(repeated.project, added.project);
        // only the first add reaches t3, with the title trimmed and the home expanded
        assert_eq!(
            fs::read_to_string(&log).unwrap(),
            format!("project add --title=App -- {}\n", root.display())
        );
    }

    #[test]
    fn an_icon_change_reaches_t3_only_for_an_existing_project_and_reports_a_refusal() {
        let server = FakeT3Server::start(
            Some(2),
            vec![
                FakeResponse::http(200, &json!({ "id": "project" })),
                FakeResponse::http(400, &json!({ "message": "Expected a project icon" })),
            ],
        );
        let fixture = Fixture::empty(Some(&server), live_pid());
        let root = fixture.dir.path().join("code/app");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(fixture.dir.path().join("code/other")).unwrap();
        fixture.v2_state().project("App", &root.to_string_lossy());
        let lucide = IconChange::Set(ProjectIcon::Lucide {
            name: "captions".into(),
            color: IconColor::Sky,
        });
        let spec = |path: &str, icon: IconChange| ProjectSpec {
            path: path.into(),
            title: None,
            icon: Some(icon),
            existing_only: true,
        };

        let set = add_project(&fixture.env, &spec("~/code/app", lucide.clone())).unwrap();
        let refused = add_project(&fixture.env, &spec("~/code/app", IconChange::Clear));
        let not_project = add_project(&fixture.env, &spec("~/code/other", lucide));

        assert!(set.existed);
        assert!(
            matches!(&refused, Err(LaunchError::Refused(detail)) if detail.contains("Expected a project icon")),
            "{refused:?}"
        );
        assert!(
            matches!(&not_project, Err(LaunchError::Refused(detail)) if detail.contains("not a T3 project")),
            "{not_project:?}"
        );
        // the directory that is not a project reaches T3 neither as an add nor an update
        let updates = server.requests();
        assert_eq!(updates.len(), 2, "{updates:?}");
        let bodies: Vec<Value> = updates
            .iter()
            .map(|request| {
                assert_eq!(request.path, "/api/projects/mutate");
                assert!(request.headers.contains(&format!("Bearer {TOKEN}")));
                serde_json::from_str(&request.body).unwrap()
            })
            .collect();
        assert_eq!(bodies[0]["type"], "project.update");
        assert_eq!(bodies[0]["projectId"], "project");
        assert_eq!(
            bodies[0]["projectIcon"],
            json!({ "kind": "lucide", "name": "captions", "color": "sky" })
        );
        assert_eq!(bodies[1]["projectIcon"], Value::Null);
        assert_eq!(fixture.revocations().len(), 2);
    }

    #[test]
    fn icon_validation_matches_the_limits_t3_enforces() {
        let check = |icon: ProjectIcon| {
            ProjectSpec {
                path: "~/code/app".into(),
                title: None,
                icon: Some(IconChange::Set(icon)),
                existing_only: true,
            }
            .validate()
        };
        let lucide = |name: &str| ProjectIcon::Lucide {
            name: name.into(),
            color: IconColor::Violet,
        };

        assert!(check(lucide("audio-waveform")).is_ok());
        assert!(check(lucide("Audio")).is_err());
        assert!(check(lucide("audio--waveform")).is_err());
        assert!(check(lucide("-audio")).is_err());
        assert!(
            check(ProjectIcon::Emoji {
                emoji: "🎙️".into()
            })
            .is_ok()
        );
        assert!(
            check(ProjectIcon::Emoji {
                emoji: " 🎙️".into()
            })
            .is_err()
        );
        assert!(
            check(ProjectIcon::Monogram {
                text: "SR".into(),
                color: IconColor::Teal
            })
            .is_ok()
        );
        assert!(
            check(ProjectIcon::Monogram {
                text: "-S".into(),
                color: IconColor::Teal
            })
            .is_err()
        );
        let no_icon = ProjectSpec {
            path: "~/code/app".into(),
            title: None,
            icon: None,
            existing_only: true,
        };
        assert!(no_icon.validate().is_err());
    }
}
