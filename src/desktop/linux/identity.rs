//! Only the local socket peer and its launcher supply identity. No HTTP field can select a session

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use nix::unistd::{Pid, Uid};
use ractor::ActorRef;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::protocol::{Failure, Result};
use crate::cleanup::{self, Environment, ProcessIdentity, ProcessSource, Read, SystemProcesses};
use crate::daemon::actors::{StoreMsg, call};
use crate::desktop::view::OwnerLabel;
use crate::domain::{AgentKind, ProcessStatus, THREAD_ENV_VARS, TaskId, ThreadId};
use crate::invocation::resolve_agent_binary;
use crate::run_env::TASK_ID;
use crate::t3::{self, DesktopMapping, ProviderThread, T3Env};
use crate::thread_ref::{Caller, T3_THREAD_ENV};

#[derive(Clone, Copy, Serialize, Deserialize, Hash, PartialEq, Eq, Debug)]
pub(super) enum Native {
    Codex(ThreadId),
    Claude(ThreadId),
}

impl Native {
    fn provider(self) -> ProviderThread {
        match self {
            Self::Codex(id) => ProviderThread::Codex(id),
            Self::Claude(id) => ProviderThread::Claude(id),
        }
    }
}

#[derive(Clone, Serialize, Deserialize, Hash, PartialEq, Eq)]
pub(super) enum Session {
    Manual([u8; 32]),
    Standalone(Native),
    T3 {
        environment: Uuid,
        thread: String,
        instance: String,
        native: Native,
    },
    Task(TaskId),
}

/// Serialize replacement with the previous session's open and cleanup
#[derive(Clone, Hash, PartialEq, Eq)]
pub(super) enum Scope {
    Local(Session),
    Thread(String),
}

impl Session {
    pub(super) fn scope(&self) -> Scope {
        match self {
            Self::T3 { thread, .. } => Scope::Thread(thread.clone()),
            other => Scope::Local(other.clone()),
        }
    }

    pub(super) fn label(&self) -> OwnerLabel {
        match self {
            Self::Manual(_) => OwnerLabel::Manual,
            Self::Task(task) => OwnerLabel::Task(task.0),
            Self::Standalone(native) | Self::T3 { native, .. } => {
                let thread = match self {
                    Self::T3 { thread, .. } => Some(thread.clone()),
                    _ => None,
                };
                match native {
                    Native::Claude(id) => OwnerLabel::Claude {
                        session: id.0,
                        thread,
                    },
                    Native::Codex(id) => OwnerLabel::Codex {
                        session: id.0,
                        thread,
                    },
                }
            }
        }
    }

    pub(super) async fn ended(&self, store: &ActorRef<StoreMsg>) -> bool {
        match self {
            Self::Task(id) => matches!(running(store, *id).await, Ok(None)),
            Self::T3 {
                environment,
                thread,
                instance,
                native,
            } => match mapping(thread).await {
                Ok((env, answer)) if env == *environment => match answer {
                    DesktopMapping::Closed => true,
                    DesktopMapping::Current {
                        provider,
                        instance: current,
                    } => provider != native.provider() || current != *instance,
                },
                _ => false,
            },
            _ => false,
        }
    }
}

async fn running(store: &ActorRef<StoreMsg>, id: TaskId) -> Result<Option<ProcessIdentity>> {
    let row = call(store, |reply| StoreMsg::GetTask { id, reply })
        .await
        .map_err(|_| Failure::Lookup)?;
    let Some(row) = row else { return Ok(None) };
    if row.status() != ProcessStatus::Running || row.cancel_requested_at.is_some() {
        return Ok(None);
    }
    row.child.map(Some).ok_or(Failure::Session)
}

async fn mapping(thread: &str) -> Result<(Uuid, DesktopMapping)> {
    let thread = thread.to_owned();
    tokio::task::spawn_blocking(move || t3::desktop_mapping(&T3Env::from_env(), &thread))
        .await
        .map_err(|_| Failure::Lookup)?
        .ok_or(Failure::Lookup)
}

fn value<'a>(env: &'a Environment, key: &str) -> Result<Option<&'a str>> {
    let mut values = env
        .entries()
        .filter_map(|entry| entry.strip_prefix(key.as_bytes())?.strip_prefix(b"="));
    let Some(raw) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() || raw.is_empty() {
        return Err(Failure::Session);
    }
    std::str::from_utf8(raw)
        .map(Some)
        .map_err(|_| Failure::Session)
}

fn uuid(raw: &str) -> Result<Uuid> {
    raw.parse::<Uuid>()
        .ok()
        .filter(|v| !v.is_nil())
        .ok_or(Failure::Session)
}

const ENVIRONMENT: &str = "T3CODE_ENVIRONMENT_ID";

#[derive(Debug, PartialEq, Eq)]
enum Claim {
    Task(TaskId),
    Provider {
        native: Native,
        thread: Option<String>,
        environment: Option<Uuid>,
    },
}

impl Claim {
    fn parse(env: &Environment) -> Result<Self> {
        if let Some(task) = value(env, TASK_ID)? {
            return Ok(Self::Task(TaskId(uuid(task)?)));
        }
        let [codex, session, claude, other] = THREAD_ENV_VARS;
        let id = |key| value(env, key)?.map(uuid).transpose();
        let native = match (id(codex)?, id(session)?, id(claude)?, value(env, other)?) {
            (Some(a), Some(b), None, None) if a == b => Native::Codex(ThreadId(a)),
            (Some(a), None, None, None) | (None, Some(a), None, None) => Native::Codex(ThreadId(a)),
            (None, None, Some(a), None) => Native::Claude(ThreadId(a)),
            _ => return Err(Failure::Session),
        };
        let caller = Caller::explicit(value(env, T3_THREAD_ENV)?, native.provider().id())
            .ok_or(Failure::Session)?;
        let environment = id(ENVIRONMENT)?;
        if environment.is_some() && caller.t3_thread.is_none() {
            return Err(Failure::Session);
        }
        Ok(Self::Provider {
            native,
            thread: caller.t3_thread,
            environment,
        })
    }

    fn scope(&self) -> Scope {
        match self {
            Self::Task(id) => Session::Task(*id).scope(),
            Self::Provider {
                thread: Some(thread),
                ..
            } => Scope::Thread(thread.clone()),
            Self::Provider {
                thread: None,
                native,
                ..
            } => Session::Standalone(*native).scope(),
        }
    }
}

// Resolve from daemon settings only. A client-controlled PATH or argv[0] cannot attest a launcher
enum Launcher {
    Native(PathBuf),
    Node {
        interpreter: PathBuf,
        script: PathBuf,
    },
}

impl Launcher {
    fn resolve(native: Native) -> Result<Self> {
        let kind = match native {
            Native::Codex(_) => AgentKind::Codex,
            Native::Claude(_) => AgentKind::Claude,
        };
        let path = std::env::var("PATH").map_err(|_| Failure::Session)?;
        let entry = resolve_agent_binary(kind, &path, Path::new("/"))
            .ok()
            .filter(|path| path.is_absolute())
            .and_then(|path| path.canonicalize().ok())
            .ok_or(Failure::Session)?;
        if matches!(
            entry.extension().and_then(OsStr::to_str),
            Some("js" | "mjs" | "cjs")
        ) {
            let interpreter = which::which("node")
                .ok()
                .and_then(|path| path.canonicalize().ok())
                .ok_or(Failure::Session)?;
            return Ok(Self::Node {
                interpreter,
                script: entry,
            });
        }
        Ok(Self::Native(entry))
    }

    fn matches(&self, pid: Pid, executable: &Path) -> Result<bool> {
        match self {
            Self::Native(entry) => Ok(executable == entry),
            Self::Node {
                interpreter,
                script,
            } if executable == interpreter => {
                let args =
                    std::fs::read(format!("/proc/{pid}/cmdline")).map_err(|_| Failure::Session)?;
                let entry = args
                    .split(|byte| *byte == 0)
                    .nth(1)
                    .ok_or(Failure::Session)?;
                let path = Path::new(OsStr::from_bytes(entry));
                Ok(path.is_absolute() && path.canonicalize().as_ref().ok() == Some(script))
            }
            Self::Node { .. } => Ok(false),
        }
    }
}

pub(super) struct CallerProof {
    peer: ProcessIdentity,
    claim: Claim,
}

fn environment(pid: Pid, processes: &mut SystemProcesses) -> Result<Environment> {
    match processes.environment(pid) {
        Read::Found(env) => Ok(env),
        _ => Err(Failure::Session),
    }
}

impl CallerProof {
    pub(super) fn read(pid: Pid) -> Result<Self> {
        let peer = cleanup::process_identity(pid).map_err(|_| Failure::Session)?;
        let claim = Claim::parse(&environment(pid, &mut SystemProcesses::new()?)?)?;
        Ok(Self { peer, claim })
    }

    pub(super) fn scope(&self) -> Scope {
        self.claim.scope()
    }

    // a nested provider that inherited its parent's markers must supply a new native ID
    fn verify_lineage(&self, child: Option<ProcessIdentity>) -> Result<()> {
        let mut processes = SystemProcesses::new()?;
        let launcher = match self.claim {
            Claim::Task(_) => None,
            Claim::Provider { native, .. } => Some(Launcher::resolve(native)?),
        };
        let mut expect_wrapper = false;
        let mut pid = self.peer.pid;
        for _ in 0..64 {
            let Read::Found(info) = processes.info(pid) else {
                return Err(Failure::Session);
            };
            if info.uid != Uid::effective().as_raw() || pid.as_raw() <= 1 {
                return Err(Failure::Session);
            }
            let current = ProcessIdentity {
                pid,
                start: info.start,
            };
            if pid == self.peer.pid && current != self.peer {
                return Err(Failure::Session);
            }
            if Some(current) == child {
                return Ok(());
            }
            if let Claim::Provider {
                native,
                thread,
                environment: env_id,
            } = &self.claim
            {
                let exe =
                    std::fs::read_link(format!("/proc/{pid}/exe")).map_err(|_| Failure::Session)?;
                let launcher = launcher.as_ref().ok_or(Failure::Session)?;
                let verified = launcher.matches(pid, &exe)?;
                if expect_wrapper && !verified {
                    return Err(Failure::Session);
                }
                let env = environment(pid, &mut processes)?;
                // the npm Codex launcher can keep a native child between Node and the shell
                let wrapped = matches!(launcher, Launcher::Node { .. })
                    && matches!(native, Native::Codex(_))
                    && exe.file_name() == Some(OsStr::new("codex"));
                if verified || wrapped {
                    if value(&env, TASK_ID)?.is_some()
                        || value(&env, T3_THREAD_ENV)?.is_some_and(|v| Some(v) != thread.as_deref())
                        || value(&env, ENVIRONMENT)?
                            .map(uuid)
                            .transpose()?
                            .is_some_and(|v| Some(v) != *env_id)
                    {
                        return Err(Failure::Session);
                    }
                    for name in THREAD_ENV_VARS {
                        if value(&env, name)?.map(uuid).transpose()?
                            == Some(native.provider().id().0)
                        {
                            return Err(Failure::Session);
                        }
                    }
                    if verified {
                        return Ok(());
                    }
                    expect_wrapper = true;
                } else if matches!(
                    exe.file_name().and_then(OsStr::to_str),
                    Some("codex" | "claude")
                ) || Claim::parse(&env)? != self.claim
                {
                    return Err(Failure::Session);
                }
            }
            pid = info.ppid;
        }
        Err(Failure::Session)
    }

    pub(super) async fn verify(
        &self,
        store: &ActorRef<StoreMsg>,
        t3_enabled: bool,
    ) -> Result<Session> {
        match &self.claim {
            Claim::Task(id) => {
                let child = running(store, *id).await?.ok_or(Failure::Session)?;
                self.verify_lineage(Some(child))?;
                Ok(Session::Task(*id))
            }
            Claim::Provider {
                native,
                thread,
                environment,
            } => {
                self.verify_lineage(None)?;
                let Some(thread) = thread else {
                    let native = *native;
                    return match tokio::task::spawn_blocking(move || {
                        t3::desktop_standalone(&T3Env::from_env(), native.provider())
                    })
                    .await
                    {
                        Ok(Some(true)) => Ok(Session::Standalone(native)),
                        Ok(Some(false)) => Err(Failure::Session),
                        _ => Err(Failure::Lookup),
                    };
                };
                if !t3_enabled {
                    return Err(Failure::Disabled);
                }
                let (local, active) = mapping(thread).await?;
                let DesktopMapping::Current { provider, instance } = active else {
                    return Err(Failure::Session);
                };
                if provider != native.provider()
                    || environment.is_some_and(|expected| expected != local)
                {
                    return Err(Failure::Session);
                }
                Ok(Session::T3 {
                    environment: local,
                    thread: thread.clone(),
                    instance,
                    native: *native,
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NATIVE: &str = "11111111-1111-4111-8111-111111111111";
    const OTHER: &str = "22222222-2222-4222-8222-222222222222";

    fn claim(pairs: &str) -> Result<Claim> {
        Claim::parse(&Environment::from_block(
            pairs.replace(' ', "\0").into_bytes(),
        ))
    }

    #[test]
    fn only_unambiguous_native_claims_and_task_precedence() {
        let id = ThreadId(NATIVE.parse().unwrap());
        assert_eq!(
            claim(&format!(
                "CODEX_THREAD_ID={NATIVE} CODEX_SESSION_ID={NATIVE} T3CODE_THREAD_ID=first"
            )),
            Ok(Claim::Provider {
                native: Native::Codex(id),
                thread: Some("first".into()),
                environment: None
            })
        );
        assert_eq!(
            claim(&format!("CLAUDE_CODE_SESSION_ID={NATIVE}")),
            Ok(Claim::Provider {
                native: Native::Claude(id),
                thread: None,
                environment: None
            })
        );
        let parent = format!(
            "T3CODE_THREAD_ID=first CLAUDE_CODE_SESSION_ID={NATIVE} CODEX_THREAD_ID={OTHER}"
        );
        assert_eq!(
            claim(&format!("{parent} HOMEBASED_TASK_ID={OTHER}")),
            Ok(Claim::Task(TaskId(OTHER.parse().unwrap())))
        );
        for bad in [
            String::new(),
            parent,
            "T3CODE_THREAD_ID=first".into(),
            "CODEX_THREAD_ID=00000000-0000-0000-0000-000000000000".into(),
            format!("CODEX_THREAD_ID={NATIVE} T3CODE_THREAD_ID="),
            format!("CODEX_THREAD_ID={NATIVE} T3CODE_THREAD_ID=first\nsecond"),
            format!("CODEX_THREAD_ID={NATIVE} T3CODE_ENVIRONMENT_ID={OTHER}"),
            format!("CODEX_THREAD_ID={NATIVE} HOMEBASED_TASK_ID=bad"),
            format!("CODEX_THREAD_ID={NATIVE} ANTIGRAVITY_CONVERSATION_ID={OTHER}"),
            format!("CODEX_THREAD_ID={NATIVE} CODEX_THREAD_ID={NATIVE}"),
            format!("CODEX_THREAD_ID={NATIVE} CODEX_SESSION_ID={OTHER}"),
        ] {
            assert_eq!(claim(&bad), Err(Failure::Session), "{bad:?}");
        }
    }

    #[test]
    fn desktop_mapping_distinguishes_pending_missing_and_closed() {
        let root = tempfile::tempdir().unwrap();
        let env = T3Env::new(root.path().into(), Default::default());
        let data = env.userdata();
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(data.join("environment-id"), OTHER).unwrap();
        let lookup = || t3::desktop_mapping(&env, "first");
        let standalone = || {
            t3::desktop_standalone(
                &env,
                ProviderThread::Codex(ThreadId(NATIVE.parse().unwrap())),
            )
        };
        assert_eq!(standalone(), None);
        assert_eq!(lookup(), None);
        let db = rusqlite::Connection::open(data.join("statev2.sqlite")).unwrap();
        db.execute_batch(include_str!("../../t3/testdata/statev2_schema.sql"))
            .unwrap();
        assert_eq!(lookup(), None);
        db.execute_batch(&format!("INSERT INTO orchestration_v2_projection_threads
          (thread_id,project_id,title,default_provider,runtime_mode,interaction_mode,active_provider_thread_id,created_at,updated_at,payload_json)
          VALUES ('first','test','first','proxy','test','test','a','1','1','{{}}');
          INSERT INTO orchestration_v2_projection_provider_threads
          (provider_thread_id,thread_id,provider,driver,status,updated_at,payload_json)
          VALUES ('a','first','proxy','codex','idle','1','{{\"nativeThreadRef\":{{\"nativeId\":\"{NATIVE}\"}}}}');")).unwrap();
        db.execute_batch(r#"INSERT INTO orchestration_v2_projection_threads
          (thread_id,project_id,title,default_provider,runtime_mode,interaction_mode,active_provider_thread_id,created_at,updated_at,payload_json)
          VALUES ('other','test','second','codex','test','test','b','1','1','{}');
          INSERT INTO orchestration_v2_projection_provider_threads
          (provider_thread_id,thread_id,provider,driver,status,updated_at,payload_json)
          VALUES ('b','other','codex','codex','idle','1','{');"#).unwrap();
        let current = lookup().unwrap();
        assert_eq!(t3::desktop_mapping(&env, "other"), None);
        assert_eq!(standalone(), Some(false));
        db.execute_batch(
            r#"UPDATE orchestration_v2_projection_provider_threads
          SET payload_json='{"nativeThreadRef":{"nativeId":42}}' WHERE provider_thread_id='b'"#,
        )
        .unwrap();
        assert_eq!(lookup(), Some(current));
        assert_eq!(t3::desktop_mapping(&env, "other"), None);
        assert_eq!(standalone(), Some(false));
        assert_eq!(
            t3::desktop_standalone(
                &env,
                ProviderThread::Claude(ThreadId(NATIVE.parse().unwrap()))
            ),
            Some(true)
        );
        let local = OTHER.parse().unwrap();
        assert_eq!(
            lookup(),
            Some((
                local,
                DesktopMapping::Current {
                    provider: ProviderThread::Codex(ThreadId(NATIVE.parse().unwrap())),
                    instance: "proxy".into()
                }
            ))
        );
        db.execute_batch("UPDATE orchestration_v2_projection_threads SET default_provider='other'")
            .unwrap();
        assert_eq!(lookup(), None);
        for column in ["archived_at", "deleted_at"] {
            db.execute_batch(&format!("UPDATE orchestration_v2_projection_threads SET archived_at=NULL,deleted_at=NULL;UPDATE orchestration_v2_projection_threads SET {column}='2'")).unwrap();
            assert_eq!(lookup(), Some((local, DesktopMapping::Closed)));
        }
        db.execute_batch("DELETE FROM orchestration_v2_projection_threads")
            .unwrap();
        assert_eq!(lookup(), None);
    }
}
