//! Submit spec: serde, schemars, and prompt resolution

use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::agents::{AgentExtraArgsError, validate_agent_extra_args};
use crate::container::ContainerWorkload;
use crate::container::spec::container_workload_schema;
use crate::dependency::{Dependencies, DependencyId, DependencyListError, MAX_DEPENDENCIES};
use crate::domain::{API_VERSION, AgentKind, DEFAULT_TIMEOUT, MIN_TIMEOUT, TaskName, ThreadId};
use crate::envrc::EnvrcPolicy;
use crate::error::AppError;
use crate::invocation::CommandLine;
use crate::machine::MachineName;
use crate::machine_wait::{CoalesceKey, MachineWait};
use crate::memory::MemPeak;
use crate::queue::Priority;

mod host;
#[cfg(test)]
mod tests;

pub use host::{
    CwdProblem, HostInputError, HostInputRejection, check_cwd, check_spec_host, cwd_problem,
};

/// Default output-inactivity timeout
#[must_use]
pub fn default_timeout() -> Duration {
    DEFAULT_TIMEOUT
}

/// `api_version` is a constant, not just an integer: `check_api_version`
/// rejects every other value, so the published schema says so too
fn api_version_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "integer",
        "const": API_VERSION,
        "description": "Must be 1."
    })
}

fn timeout_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "string",
        "default": "1h",
        "description": "Output-inactivity timer as a humantime duration. Default 1h. Minimum 30m. Does not kill the child."
    })
}

pub(crate) fn after_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "array",
        "items": { "type": "string", "format": "uuid" },
        "minItems": 1,
        "maxItems": MAX_DEPENDENCIES,
        "uniqueItems": true
    })
}

fn coalesce_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "string",
        "pattern": "^[A-Za-z0-9._:-]+$",
        "minLength": 1,
        "maxLength": crate::machine_wait::MAX_COALESCE_KEY_LEN
    })
}

/// Rules between top-level fields, which the derived per-field schema cannot state
///
/// Each mirrors a check in `validate_spec`, so the schema and the parser agree.
/// The schema describes the spec file, before submit fills in an omitted
/// `thread`, so it states no rule that needs one
fn cross_field_rules() -> Value {
    json!([
        {
            "if": { "properties": { "wait_for_machine": { "const": true } }, "required": ["wait_for_machine"] },
            "then": { "required": ["machine"] }
        },
        {
            "if": { "required": ["coalesce"] },
            "then": {
                "properties": { "wait_for_machine": { "const": true } },
                "required": ["wait_for_machine"]
            }
        }
    ])
}

fn default_true() -> bool {
    true
}

/// Wire agent workload. `prompt` and `prompt_file` stay as two keys because
/// that is the documented JSON; validation collapses them into one source
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitAgentWorkload {
    /// Agent CLI
    pub agent: AgentKind,
    /// Optional model id. OpenCode accepts `provider/model#variant`; empty becomes unset
    #[serde(default)]
    pub model: Option<String>,
    /// Inline prompt. Mutually exclusive with `prompt_file`
    #[serde(default)]
    pub prompt: Option<String>,
    /// Prompt file. Relative paths resolve against `cwd`
    #[serde(default)]
    pub prompt_file: Option<PathBuf>,
    /// Extra argv appended after the unattended flags
    #[serde(default)]
    pub extra_args: Vec<String>,
    /// Append the reporting trailer to the child feed
    #[serde(default = "default_true")]
    pub report_trailer: bool,
    /// Resume this worker thread: a Codex thread, or a Claude session saved
    /// by `persist_session`
    #[serde(default)]
    pub resume_thread: Option<ThreadId>,
    /// Save the Claude session so a finished worker can take `task followup`
    #[serde(default)]
    pub persist_session: bool,
}

/// Wire task workload: argv only. Command is validated after deserialize so
/// JSON pointers land on `/workload/command/N`
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitTaskWorkload {
    /// Argv array. Index 0 is the program
    pub command: Vec<String>,
    /// Whether the command loads its directory's allowed `.envrc`
    #[serde(default)]
    pub envrc: EnvrcPolicy,
}

/// Wire shape of `task submit --spec`
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "SubmitSpec")]
struct SubmitSpecWire {
    /// Must be 1
    #[schemars(schema_with = "api_version_schema")]
    api_version: u32,
    /// Codex thread or Claude Code session that receives `HOMEBASED_EVENT`.
    /// Omit it: submit fills in the calling session, or a worker's parent task
    /// thread. `null` submits a `task` or `container` without one, whose events
    /// are recorded and shown but reach no session
    #[serde(default)]
    thread: Option<ThreadId>,
    /// Human-readable name. Non-unique
    name: TaskName,
    /// Existing host directory on the machine that runs the task. For a
    /// container this is a host path, not a path inside the container; set
    /// `workload.workdir` for that
    cwd: PathBuf,
    #[serde(default)]
    #[schemars(with = "Option<String>")]
    machine: Option<MachineName>,
    /// Output-inactivity timer. Default 1h, minimum 30m
    #[serde(default = "default_timeout", with = "humantime_serde")]
    #[schemars(schema_with = "timeout_schema")]
    timeout: Duration,
    /// Task or GPU queue job UUIDs that must succeed before this task starts.
    /// Each must be a task or job this daemon is the origin for; a job
    /// succeeds at `JOB_SUCCEEDED`, and a run task UUID is refused. Omit for
    /// no dependencies
    // parsed from `Value` so each list error gets its own pointer
    #[serde(default)]
    #[schemars(schema_with = "after_schema")]
    after: Option<Value>,
    /// While `machine` is unreachable, hold the task on this daemon and send
    /// it once the machine answers, instead of failing the submit
    #[serde(default)]
    wait_for_machine: bool,
    /// With `wait_for_machine`: once this task is accepted, cancel every older
    /// task with the same key and machine that still waits on this daemon
    #[serde(default)]
    #[schemars(schema_with = "coalesce_schema")]
    coalesce: Option<String>,
    /// Whether a host workload's child sees this machine's GPUs. Default
    /// `hidden` sets `CUDA_VISIBLE_DEVICES` empty, so CUDA finds no device;
    /// GPU work belongs in the GPU queue
    #[serde(default)]
    gpu: GpuAccess,
    /// Peak host memory of the task in GiB. The task is held on this daemon
    /// until the machine's memory in use, plus the room promised to work
    /// started or waiting ahead of it, plus this peak, stays under its memory
    /// bar (default 40 GiB). Only for a task that runs on this machine. Omit
    /// for no memory check
    #[serde(default)]
    mem_peak: Option<MemPeak>,
    /// Level at this machine's memory gate: `high`, `medium` (default) or
    /// `low`. Higher levels are admitted first, then submit order. Without
    /// `mem_peak` the task is held only while a GPU job at its level or
    /// higher waits for memory on a free GPU. Only for a task that runs on
    /// this machine; `homebased task priority` changes it while the task waits
    #[serde(default)]
    priority: Option<Priority>,
    /// Workload variant. Parsed from `Value` after the envelope so nested
    /// JSON pointers stay accurate under the internally tagged enum
    #[schemars(schema_with = "workload_schema")]
    workload: Value,
}

/// Version 1 workload schema, written out rather than derived
///
/// A derived internally tagged enum emits optional `prompt`/`prompt_file` and
/// an unbounded `command`, which would accept specs the parser rejects. The
/// outer `oneOf` separates the variants (each branch closed, so cross-variant
/// fields fail both), and the inner `oneOf` on the agent branch is what makes
/// the two prompt keys exactly-one rather than either-or. The agent kind and
/// the command shape are pulled from their owning types so they cannot drift
fn workload_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    let agent_kind = subschema::<AgentKind>(generator);
    let resume_thread = subschema::<Option<ThreadId>>(generator);
    let command = subschema::<CommandLine>(generator);
    let container = container_workload_schema();
    schemars::json_schema!({
        "description": "Workload variant. Exactly one of agent, task, or container.",
        "oneOf": [
            {
                "title": "agent",
                "description": "Agent CLI with exactly one prompt source.",
                "type": "object",
                "properties": {
                    "type": { "const": "agent" },
                    "agent": agent_kind,
                    "model": { "type": ["string", "null"] },
                    "prompt": { "type": "string" },
                    "prompt_file": { "type": "string" },
                    "extra_args": { "type": "array", "items": { "type": "string" } },
                    "report_trailer": { "type": "boolean", "default": true },
                    "resume_thread": resume_thread,
                    "persist_session": { "type": "boolean", "default": false }
                },
                "required": ["type", "agent"],
                "additionalProperties": false,
                "oneOf": [
                    { "required": ["prompt"] },
                    { "required": ["prompt_file"] }
                ]
            },
            {
                "title": "task",
                "description": "Arbitrary non-interactive command. No shell, no quoting.",
                "type": "object",
                "properties": {
                    "type": { "const": "task" },
                    "command": command,
                    "envrc": envrc_schema()
                },
                "required": ["type", "command"],
                "additionalProperties": false
            },
            container
        ]
    })
}

/// Schema of a command workload's `envrc` key
fn envrc_schema() -> Value {
    json!({
        "type": "string",
        "enum": ["load", "ignore"],
        "default": "load",
        "description": "load (default) adds the environment of the .envrc that direnv already allows for cwd, as a terminal opened there would have; ignore runs the command without it. Homebased never runs `direnv allow`."
    })
}

/// Inline another type's schema as a plain value, so it can be embedded in a
/// hand-written schema without a `$ref` into a definitions map
fn subschema<T: JsonSchema>(generator: &mut schemars::SchemaGenerator) -> Value {
    <T as JsonSchema>::json_schema(generator).as_value().clone()
}

/// Where the prompt text comes from. Exactly one of the two wire keys
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromptSource {
    /// `prompt`: the text itself
    Inline(String),
    /// `prompt_file`: a path, resolved against `cwd` when relative
    File(PathBuf),
}

impl PromptSource {
    /// Pick the source from the two mutually exclusive wire keys
    fn from_wire(
        prompt: Option<String>,
        prompt_file: Option<PathBuf>,
        raw_workload: &Value,
    ) -> Result<Self, AppError> {
        for key in ["prompt", "prompt_file"] {
            if raw_workload.get(key).is_some_and(Value::is_null) {
                return Err(AppError::InvalidSpec {
                    pointer: format!("/workload/{key}"),
                    value: Value::Null,
                    message: format!("{key} must be a string"),
                });
            }
        }
        match (prompt, prompt_file) {
            (Some(text), None) => Ok(Self::Inline(text)),
            (None, Some(path)) => Ok(Self::File(path)),
            (Some(_), Some(_)) => Err(exactly_one_prompt(
                raw_workload
                    .pointer("/prompt")
                    .cloned()
                    .unwrap_or(Value::Null),
            )),
            (None, None) => Err(exactly_one_prompt(Value::Null)),
        }
    }

    /// Read the prompt text, resolving a relative file against `cwd`
    ///
    /// A blank prompt is refused: the agent would start with only the report
    /// trailer and no task
    fn read(&self, cwd: &Path) -> Result<String, AppError> {
        let (text, pointer, value) = match self {
            Self::Inline(text) => (text.clone(), "/workload/prompt", json!(text)),
            Self::File(path) => {
                let resolved = if path.is_absolute() {
                    path.clone()
                } else {
                    cwd.join(path)
                };
                let text = fs::read_to_string(&resolved).map_err(|err| AppError::InvalidSpec {
                    pointer: "/workload/prompt_file".into(),
                    value: json!(path),
                    message: format!("failed to read prompt_file {}: {err}", resolved.display()),
                })?;
                (text, "/workload/prompt_file", json!(path))
            }
        };
        if text.trim().is_empty() {
            return Err(AppError::InvalidSpec {
                pointer: pointer.into(),
                value,
                message: "the prompt is empty; write the task for the agent".into(),
            });
        }
        Ok(text)
    }
}

fn exactly_one_prompt(value: Value) -> AppError {
    AppError::InvalidSpec {
        pointer: "/workload/prompt".into(),
        value,
        message: "exactly one of prompt or prompt_file is required".into(),
    }
}

/// Validated agent submit workload before prompt resolution
#[derive(Debug, Clone)]
pub struct SubmitAgent {
    /// Agent CLI
    pub agent: AgentKind,
    /// Optional model id. OpenCode accepts `provider/model#variant`
    pub model: Option<String>,
    /// Prompt source
    pub prompt: PromptSource,
    /// Extra argv
    pub extra_args: Vec<String>,
    /// Trailer flag
    pub report_trailer: bool,
    /// Worker thread to resume, for Codex or Claude
    pub resume_thread: Option<ThreadId>,
    /// Save the Claude session for later follow-ups
    pub persist_session: bool,
}

/// Validated submit workload before prompt resolution
#[derive(Debug, Clone)]
pub enum SubmitWorkloadValidated {
    /// Agent with unresolved prompt source
    Agent(SubmitAgent),
    /// Task command
    Task {
        /// Validated argv
        command: CommandLine,
        /// Whether the command loads its directory's allowed `.envrc`
        envrc: EnvrcPolicy,
    },
    /// Docker container
    Container(Box<ContainerWorkload>),
}

/// Validated submit spec
#[derive(Debug, Clone)]
pub struct SubmitSpec {
    /// Must be 1
    pub api_version: u32,
    /// Codex thread that receives `HOMEBASED_EVENT`, or [`ThreadId::DETACHED`]
    pub thread: ThreadId,
    /// Human-readable name
    pub name: TaskName,
    /// Working directory for the child
    pub cwd: PathBuf,
    /// Execution machine name, or local when absent
    pub machine: Option<MachineName>,
    /// Output-inactivity timeout
    pub timeout: Duration,
    /// Tasks and jobs that must succeed before this task starts
    ///
    /// Origin-only: it travels beside the normalized spec, never inside it, so
    /// an executor cannot receive it
    pub after: Option<Dependencies>,
    /// Hold the task on its origin while its machine is unreachable
    ///
    /// Origin-only, like `after`: it travels beside the normalized spec
    pub machine_wait: Option<MachineWait>,
    /// Whether the child sees this machine's GPUs
    pub gpu: GpuAccess,
    /// Hold the task until its peak fits under the memory bar
    ///
    /// Origin-only, like `after`: it travels beside the normalized spec
    pub mem_peak: Option<MemPeak>,
    /// Level at this machine's memory gate, when the spec named one
    ///
    /// Origin-only, like `mem_peak`
    pub priority: Option<Priority>,
    /// Workload variant
    pub workload: SubmitWorkloadValidated,
}

/// Normalized agent workload with inline prompt
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedAgentWorkload {
    /// Agent CLI
    pub agent: AgentKind,
    /// Optional model
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Prompt bytes as text
    pub prompt: String,
    /// Extra argv
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_args: Vec<String>,
    /// Trailer flag
    pub report_trailer: bool,
    /// Worker thread to resume, for Codex or Claude
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_thread: Option<ThreadId>,
    /// Save the Claude session for later follow-ups
    // omitted when false so executors that predate the field still accept the spec
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub persist_session: bool,
}

/// Normalized task workload
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedTaskWorkload {
    /// Validated argv
    pub command: CommandLine,
    /// Whether the command loads its directory's allowed `.envrc`
    #[serde(default, skip_serializing_if = "EnvrcPolicy::is_default")]
    pub envrc: EnvrcPolicy,
}

/// Daemon-socket workload: agent prompt is always inline
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum NormalizedWorkload {
    /// Agent with inline prompt
    Agent(NormalizedAgentWorkload),
    /// Arbitrary command
    Task(NormalizedTaskWorkload),
    /// Docker container that Homebased starts, watches, and removes
    Container(Box<ContainerWorkload>),
}

/// Spec with prompt inlined and `prompt_file` removed. This is the only shape
/// the daemon socket accepts
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedSpec {
    /// Schema version
    pub api_version: u32,
    /// Codex thread
    pub thread: ThreadId,
    /// Human-readable name
    pub name: TaskName,
    /// Working directory
    pub cwd: PathBuf,
    /// Execution machine name, or local when absent
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<MachineName>,
    /// Output-inactivity timeout
    #[serde(with = "humantime_serde")]
    pub timeout: Duration,
    /// Whether the child sees this machine's GPUs
    // omitted when hidden so executors that predate the field still accept the spec
    #[serde(default, skip_serializing_if = "GpuAccess::is_hidden")]
    pub gpu: GpuAccess,
    /// Workload variant
    pub workload: NormalizedWorkload,
}

/// Whether a task's child sees the GPUs of the machine that runs it
///
/// A plain task is CPU work: a GPU it can see lets a library such as PyTorch
/// open a CUDA context on it, which takes device memory from GPU queue jobs.
/// GPU queue runs never read this; their resource decides what they see
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum GpuAccess {
    /// `CUDA_VISIBLE_DEVICES` is set empty
    #[default]
    Hidden,
    /// `CUDA_VISIBLE_DEVICES` is unset, so the child sees every GPU
    Visible,
}

impl GpuAccess {
    /// Whether the child is kept from every GPU
    #[must_use]
    pub fn is_hidden(&self) -> bool {
        matches!(self, Self::Hidden)
    }
}

/// Read a spec from a file path, or stdin for `-`, as JSON
pub fn read_spec_value(path: &str) -> Result<Value, AppError> {
    let bytes = if path == "-" {
        let mut buf = Vec::new();
        io::stdin()
            .read_to_end(&mut buf)
            .map_err(|err| AppError::Internal {
                message: format!("failed to read spec from stdin: {err}"),
            })?;
        buf
    } else {
        fs::read(path).map_err(|err| AppError::Internal {
            message: format!("failed to read spec {path}: {err}"),
        })?
    };
    decode_spec_json(&bytes)
}

/// Set `thread` on a spec that leaves it out
///
/// The submitting CLI fills in the calling session, so agents do not have to
/// look up their own thread id. An explicit `null` still means no thread
pub fn fill_missing_thread(spec: &mut Value, thread: ThreadId) {
    if let Some(object) = spec.as_object_mut()
        && !object.contains_key("thread")
    {
        object.insert("thread".into(), json!(thread));
    }
}

fn decode_spec_json(bytes: &[u8]) -> Result<Value, AppError> {
    serde_json::from_slice(bytes).map_err(|err| AppError::InvalidSpec {
        pointer: String::new(),
        value: Value::Null,
        message: format!("invalid JSON: {err}"),
    })
}

/// Parse spec bytes, attaching a JSON pointer on failure
pub fn parse_spec_bytes(bytes: &[u8]) -> Result<SubmitSpec, AppError> {
    parse_spec_value(&decode_spec_json(bytes)?)
}

/// Parse a decoded spec, attaching a JSON pointer on failure
pub fn parse_spec_value(value: &Value) -> Result<SubmitSpec, AppError> {
    let wire: SubmitSpecWire =
        serde_path_to_error::deserialize(value).map_err(|err| invalid_spec_from_de(value, &err))?;
    validate_spec(wire, value)
}

/// Envelope used to parse common normalized fields before the workload enum
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct NormalizedSpecEnvelope {
    api_version: u32,
    thread: ThreadId,
    name: TaskName,
    cwd: PathBuf,
    #[serde(default)]
    machine: Option<MachineName>,
    #[serde(with = "humantime_serde")]
    timeout: Duration,
    #[serde(default)]
    gpu: GpuAccess,
    workload: Value,
}

/// Parse a normalized socket body, attaching a JSON pointer on failure
pub fn parse_normalized_value(value: &Value) -> Result<NormalizedSpec, AppError> {
    let envelope: NormalizedSpecEnvelope =
        serde_path_to_error::deserialize(value).map_err(|err| invalid_spec_from_de(value, &err))?;
    check_api_version(envelope.api_version, "/api_version")?;
    check_timeout(envelope.timeout, "/timeout")?;
    let workload = parse_normalized_workload(&envelope.workload)?;
    if envelope.thread.is_detached() && matches!(workload, NormalizedWorkload::Agent(_)) {
        return Err(AppError::InvalidSpec {
            pointer: "/thread".into(),
            value: json!(envelope.thread),
            message: "an agent workload needs a thread to report to".into(),
        });
    }
    Ok(NormalizedSpec {
        api_version: envelope.api_version,
        thread: envelope.thread,
        name: envelope.name,
        cwd: envelope.cwd,
        machine: envelope.machine,
        timeout: envelope.timeout,
        gpu: envelope.gpu,
        workload,
    })
}

fn parse_normalized_workload(workload_raw: &Value) -> Result<NormalizedWorkload, AppError> {
    let kind = workload_raw
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::InvalidSpec {
            pointer: "/workload/type".into(),
            value: workload_raw.get("type").cloned().unwrap_or(Value::Null),
            message: WORKLOAD_TYPE_MESSAGE.into(),
        })?;
    let content = workload_content(workload_raw);
    validate_agent_session_fields(kind, &content)?;
    match kind {
        "agent" => {
            let agent: NormalizedAgentWorkload = deserialize_under(&content, "/workload")?;
            validate_agent_extra_args(agent.agent, &agent.extra_args)
                .map_err(|err| invalid_agent_extra_args(&content, err))?;
            Ok(NormalizedWorkload::Agent(agent))
        }
        "task" => {
            let task: SubmitTaskWorkload = deserialize_under(&content, "/workload")?;
            let command = CommandLine::try_from_argv(task.command.clone())
                .map_err(|err| err.into_invalid_spec(json!(task.command)))?;
            Ok(NormalizedWorkload::Task(NormalizedTaskWorkload {
                command,
                envrc: task.envrc,
            }))
        }
        "container" => Ok(NormalizedWorkload::Container(parse_container(&content)?)),
        other => Err(AppError::InvalidSpec {
            pointer: "/workload/type".into(),
            value: json!(other),
            message: WORKLOAD_TYPE_MESSAGE.into(),
        }),
    }
}

const WORKLOAD_TYPE_MESSAGE: &str = "workload.type must be \"agent\", \"task\", or \"container\"";

fn parse_container(content: &Value) -> Result<Box<ContainerWorkload>, AppError> {
    ContainerWorkload::from_value(content)
        .map(Box::new)
        .map_err(|err| err.into_invalid_spec("/workload"))
}

/// Map a serde failure onto `invalid_spec`, including missing required fields
///
/// `serde_path_to_error` leaves the path empty when a required field is
/// absent, so the missing name is recovered from the inner serde message
pub(crate) fn invalid_spec_from_de(
    value: &Value,
    err: &serde_path_to_error::Error<serde_json::Error>,
) -> AppError {
    let mut pointer = json_pointer(err.path());
    if pointer.is_empty()
        && let Some(name) = missing_field_name(err.inner())
    {
        pointer = format!("/{}", escape_token(&name));
    }
    let field_value = value.pointer(&pointer).cloned().unwrap_or(Value::Null);
    AppError::InvalidSpec {
        pointer,
        value: field_value,
        message: err.to_string(),
    }
}

fn missing_field_name(err: &serde_json::Error) -> Option<String> {
    let message = err.to_string();
    let rest = message.strip_prefix("missing field `")?;
    let name = rest.split('`').next()?;
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

/// Render a `serde_path_to_error` path as an RFC 6901 JSON pointer
pub(crate) fn json_pointer(path: &serde_path_to_error::Path) -> String {
    use serde_path_to_error::Segment;

    let mut pointer = String::new();
    for segment in path.iter() {
        pointer.push('/');
        match segment {
            Segment::Seq { index } => pointer.push_str(&index.to_string()),
            Segment::Map { key } => pointer.push_str(&escape_token(key)),
            Segment::Enum { variant } => pointer.push_str(&escape_token(variant)),
            Segment::Unknown => pointer.push('?'),
        }
    }
    pointer
}

/// RFC 6901 §3: `~` becomes `~0` and `/` becomes `~1`, in that order
pub(crate) fn escape_token(token: &str) -> String {
    token.replace('~', "~0").replace('/', "~1")
}

fn check_api_version(version: u32, pointer: &str) -> Result<(), AppError> {
    if version == API_VERSION {
        Ok(())
    } else {
        Err(AppError::InvalidSpec {
            pointer: pointer.into(),
            value: json!(version),
            message: format!("api_version must be {API_VERSION}"),
        })
    }
}

fn check_timeout(timeout: Duration, pointer: &str) -> Result<(), AppError> {
    if timeout >= MIN_TIMEOUT {
        Ok(())
    } else {
        Err(AppError::InvalidSpec {
            pointer: pointer.into(),
            value: json!(humantime::format_duration(timeout).to_string()),
            message: format!(
                "timeout must be at least {}",
                humantime::format_duration(MIN_TIMEOUT)
            ),
        })
    }
}

fn validate_spec(wire: SubmitSpecWire, _raw: &Value) -> Result<SubmitSpec, AppError> {
    check_api_version(wire.api_version, "/api_version")?;
    check_timeout(wire.timeout, "/timeout")?;
    let after = wire.after.as_ref().map(parse_after).transpose()?;
    let workload = parse_submit_workload(&wire.workload)?;
    // a container's GPUs come from its own `gpus` field
    if !wire.gpu.is_hidden() && matches!(workload, SubmitWorkloadValidated::Container(_)) {
        return Err(AppError::InvalidSpec {
            pointer: "/gpu".into(),
            value: json!(wire.gpu),
            message: "gpu applies to task and agent workloads; a container sets workload.gpus"
                .into(),
        });
    }
    let agent = matches!(workload, SubmitWorkloadValidated::Agent(_));
    let thread = submit_thread(wire.thread, agent)?;
    let machine_wait =
        parse_machine_wait(wire.wait_for_machine, wire.coalesce, wire.machine.is_some())?;
    // the daemon refuses it too, for a client that skips this parser
    if wire.priority.is_some() && wire.machine.is_some() {
        return Err(AppError::InvalidSpec {
            pointer: "/priority".into(),
            value: json!(wire.priority),
            message: "priority orders tasks at this machine's memory gate, so it needs a task \
                      that runs here"
                .into(),
        });
    }
    Ok(SubmitSpec {
        api_version: wire.api_version,
        thread,
        name: wire.name,
        cwd: wire.cwd,
        machine: wire.machine,
        timeout: wire.timeout,
        after,
        machine_wait,
        gpu: wire.gpu,
        mem_peak: wire.mem_peak,
        priority: wire.priority,
        workload,
    })
}

/// The spec thread, or [`ThreadId::DETACHED`] for a task submitted without one
///
/// An agent must report to a session, so it needs a thread. The nil UUID is
/// the detached spelling, so a spec may not name it
fn submit_thread(thread: Option<ThreadId>, agent: bool) -> Result<ThreadId, AppError> {
    match thread {
        Some(thread) if thread.is_detached() => Err(AppError::InvalidSpec {
            pointer: "/thread".into(),
            value: json!(thread),
            message: "thread must not be the nil UUID; omit it to submit without a thread".into(),
        }),
        Some(thread) => Ok(thread),
        None if agent => Err(AppError::InvalidSpec {
            pointer: "/thread".into(),
            value: Value::Null,
            message: "an agent workload needs a thread to report to".into(),
        }),
        None => Ok(ThreadId::DETACHED),
    }
}

/// Parse `wait_for_machine` and `coalesce`, with pointers at the top level
///
/// The submit spec and the daemon socket envelope both carry them there, so
/// both report the same pointers
pub fn parse_machine_wait(
    wait_for_machine: bool,
    coalesce: Option<String>,
    remote: bool,
) -> Result<Option<MachineWait>, AppError> {
    let coalesce = coalesce
        .map(|key| {
            CoalesceKey::new(key.clone()).map_err(|error| AppError::InvalidSpec {
                pointer: "/coalesce".into(),
                value: json!(key),
                message: error.to_string(),
            })
        })
        .transpose()?;
    if !wait_for_machine {
        return match coalesce {
            Some(key) => Err(AppError::InvalidSpec {
                pointer: "/coalesce".into(),
                value: json!(key),
                message: "coalesce needs wait_for_machine".into(),
            }),
            None => Ok(None),
        };
    }
    if !remote {
        return Err(AppError::InvalidSpec {
            pointer: "/wait_for_machine".into(),
            value: json!(true),
            message: "wait_for_machine needs machine".into(),
        });
    }
    Ok(Some(MachineWait { coalesce }))
}

/// Parse a top-level `after` value, with pointers under `/after`
///
/// The submit spec and the daemon socket envelope both carry `after` at the
/// top level, so both report the same pointers
pub fn parse_after(value: &Value) -> Result<Dependencies, AppError> {
    let ids: Vec<DependencyId> = deserialize_under(value, "/after")?;
    Dependencies::new(ids).map_err(|error| {
        let (pointer, value) = match error {
            DependencyListError::Duplicate { index, id } => (format!("/after/{index}"), json!(id)),
            DependencyListError::Empty | DependencyListError::TooMany { .. } => {
                ("/after".to_owned(), value.clone())
            }
        };
        AppError::InvalidSpec {
            pointer,
            value,
            message: error.to_string(),
        }
    })
}

fn parse_submit_workload(workload_raw: &Value) -> Result<SubmitWorkloadValidated, AppError> {
    let kind = workload_raw
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::InvalidSpec {
            pointer: "/workload/type".into(),
            value: workload_raw.get("type").cloned().unwrap_or(Value::Null),
            message: WORKLOAD_TYPE_MESSAGE.into(),
        })?;
    let content = workload_content(workload_raw);
    validate_agent_session_fields(kind, &content)?;
    match kind {
        "agent" => {
            let agent: SubmitAgentWorkload = deserialize_under(&content, "/workload")?;
            validate_agent_extra_args(agent.agent, &agent.extra_args)
                .map_err(|err| invalid_agent_extra_args(&content, err))?;
            let prompt = PromptSource::from_wire(agent.prompt, agent.prompt_file, workload_raw)?;
            Ok(SubmitWorkloadValidated::Agent(SubmitAgent {
                agent: agent.agent,
                model: agent.model,
                prompt,
                extra_args: agent.extra_args,
                report_trailer: agent.report_trailer,
                resume_thread: agent.resume_thread,
                persist_session: agent.persist_session,
            }))
        }
        "task" => {
            let task: SubmitTaskWorkload = deserialize_under(&content, "/workload")?;
            let command = CommandLine::try_from_argv(task.command.clone())
                .map_err(|err| err.into_invalid_spec(json!(task.command)))?;
            Ok(SubmitWorkloadValidated::Task {
                command,
                envrc: task.envrc,
            })
        }
        "container" => Ok(SubmitWorkloadValidated::Container(parse_container(
            &content,
        )?)),
        other => Err(AppError::InvalidSpec {
            pointer: "/workload/type".into(),
            value: json!(other),
            message: WORKLOAD_TYPE_MESSAGE.into(),
        }),
    }
}

/// Codex always keeps its threads, so it can resume any of them. Claude keeps
/// a session only under `persist_session`, which no other agent supports
fn validate_agent_session_fields(kind: &str, workload: &Value) -> Result<(), AppError> {
    let agent = if kind == "agent" {
        workload.get("agent").and_then(Value::as_str)
    } else {
        None
    };
    if let Some(resume_thread) = workload
        .get("resume_thread")
        .filter(|value| !value.is_null())
        && !matches!(agent, Some("codex" | "claude"))
    {
        return Err(AppError::InvalidSpec {
            pointer: "/workload/resume_thread".into(),
            value: resume_thread.clone(),
            message: "resume_thread is only valid with agent: codex or claude".into(),
        });
    }
    if let Some(persist_session) = workload
        .get("persist_session")
        .filter(|value| value.as_bool() == Some(true))
        && agent != Some("claude")
    {
        return Err(AppError::InvalidSpec {
            pointer: "/workload/persist_session".into(),
            value: persist_session.clone(),
            message: "persist_session is only valid with agent: claude".into(),
        });
    }
    Ok(())
}

fn invalid_agent_extra_args(workload: &Value, error: AgentExtraArgsError) -> AppError {
    let value = workload
        .get("extra_args")
        .and_then(Value::as_array)
        .and_then(|args| args.get(error.index))
        .cloned()
        .unwrap_or(Value::Null);
    AppError::InvalidSpec {
        pointer: format!("/workload/extra_args/{}", error.index),
        value,
        message: error.to_string(),
    }
}

/// Drop the discriminant so content structs with `deny_unknown_fields` accept the body
pub(crate) fn workload_content(workload_raw: &Value) -> Value {
    match workload_raw {
        Value::Object(map) => {
            let mut content = map.clone();
            content.remove("type");
            Value::Object(content)
        }
        other => other.clone(),
    }
}

fn deserialize_under<T: for<'de> Deserialize<'de>>(
    value: &Value,
    prefix: &str,
) -> Result<T, AppError> {
    serde_path_to_error::deserialize(value).map_err(|err| {
        let mut error = invalid_spec_from_de(value, &err);
        if let AppError::InvalidSpec { pointer, .. } = &mut error {
            *pointer = format!("{prefix}{pointer}");
        }
        error
    })
}

/// Resolve prompt bytes and produce a normalized spec
pub fn normalize(spec: &SubmitSpec) -> Result<NormalizedSpec, AppError> {
    if spec.machine.is_some()
        && let SubmitWorkloadValidated::Agent(agent) = &spec.workload
        && let PromptSource::File(path) = &agent.prompt
        && !path.is_absolute()
    {
        return Err(AppError::InvalidSpec {
            pointer: "/workload/prompt_file".into(),
            value: json!(path),
            message: "remote prompt_file must be an absolute origin path".into(),
        });
    }
    let workload = match &spec.workload {
        SubmitWorkloadValidated::Agent(agent) => {
            let prompt = agent.prompt.read(&spec.cwd)?;
            let model = crate::domain::Agent::new(agent.agent, agent.model.clone()).model;
            NormalizedWorkload::Agent(NormalizedAgentWorkload {
                agent: agent.agent,
                model,
                prompt,
                extra_args: agent.extra_args.clone(),
                report_trailer: agent.report_trailer,
                resume_thread: agent.resume_thread,
                persist_session: agent.persist_session,
            })
        }
        SubmitWorkloadValidated::Task { command, envrc } => {
            NormalizedWorkload::Task(NormalizedTaskWorkload {
                command: command.clone(),
                envrc: *envrc,
            })
        }
        SubmitWorkloadValidated::Container(container) => {
            NormalizedWorkload::Container(container.clone())
        }
    };
    Ok(NormalizedSpec {
        api_version: API_VERSION,
        thread: spec.thread,
        name: spec.name.clone(),
        cwd: spec.cwd.clone(),
        machine: spec.machine.clone(),
        timeout: spec.timeout,
        gpu: spec.gpu,
        workload,
    })
}

/// JSON Schema for the submit spec
pub fn schema_json() -> Result<Value, AppError> {
    let schema = schemars::schema_for!(SubmitSpecWire);
    let mut schema = serde_json::to_value(&schema)?;
    schema["allOf"] = cross_field_rules();
    Ok(schema)
}
