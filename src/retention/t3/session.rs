//! One authenticated T3 client session that a retention pass deletes threads over
//!
//! Reuses the unified [`crate::t3::T3Client`]: inside the daemon it shares the
//! daemon-scoped cached session and persistent multiplexed WebSocket; outside
//! the daemon (CLI `homebased gc` and unit tests) it opens one pass-scoped
//! session and revokes it when the pass ends
//!
//! T3 `0.1.12` or later is required because `0.1.11` speaks protocol 2 but only
//! marks a deleted thread without purging its history
//!
//! T3 keeps a receipt of every command id it has seen and answers a repeated
//! id with that receipt, a refusal included, so each pass sends its deletes
//! under ids of its own: a delete T3 refused once is judged again next pass

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::{Builder, Uuid};

use crate::t3::{
    Exit, ServerDescriptor, SessionMode, T3Client, T3Env, open_scoped_client, run_on_client_runtime,
};

/// First T3 whose `thread.delete` purges the thread's history; `0.1.11`
/// speaks protocol 2 but only marks the thread deleted, which frees nothing
const PURGING_SERVER: (u64, u64, u64) = (0, 1, 12);

/// Longest one HTTP request or RPC call may take
const CALL_TIMEOUT: Duration = Duration::from_secs(15);

const DISPATCH_METHOD: &str = "orchestration.dispatchCommand";
const DISPATCH_ERROR: &str = "OrchestrationV2DispatchCommandError";

/// Why one `thread.delete` did not succeed
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum DeleteError {
    /// T3 answered with its typed dispatch refusal, so it did not act
    Refused(String),
    /// The socket failed or T3 answered with something unexpected; T3 may
    /// have acted, and later calls on this session cannot be trusted
    Broken(String),
}

impl DeleteError {
    pub(super) fn detail(&self) -> &str {
        match self {
            Self::Refused(detail) | Self::Broken(detail) => detail,
        }
    }
}

/// Authenticated T3 handle for one retention pass
pub(super) struct Session {
    client: Arc<T3Client>,
    env: T3Env,
    /// Scopes this pass's command ids
    pass: Uuid,
    closed: bool,
}

impl Session {
    /// Verify the running T3 server purges deleted threads and ensure its
    /// authenticated WebSocket is connected
    pub(super) fn open(env: &T3Env) -> Result<Self, String> {
        let client = open_scoped_client(env);
        let setup_client = Arc::clone(&client);
        let setup_env = env.clone();
        let opened = run_on_client_runtime(&client, async move {
            setup_client
                .connect_ws_verified(CALL_TIMEOUT, Some(require_purging_server), Some(&setup_env))
                .await
                .map_err(|failure| failure.detail())?;
            Ok::<(), String>(())
        })?;
        if let Err(error) = opened {
            if client.mode() == SessionMode::Scoped {
                let shutdown_client = Arc::clone(&client);
                let _ = run_on_client_runtime(&client, async move {
                    shutdown_client.shutdown().await;
                });
            }
            return Err(error);
        }
        Ok(Self {
            client,
            env: env.clone(),
            pass: Uuid::now_v7(),
            closed: false,
        })
    }

    /// Soft-delete one thread with T3's own `thread.delete`
    ///
    /// The command id derives from the pass and the thread, so the same delete
    /// sent twice in one pass is one command to T3
    pub(super) fn delete_thread(&mut self, thread: &str) -> Result<(), DeleteError> {
        let payload = json!({
            "type": "thread.delete",
            "commandId": command_id(self.pass, thread),
            "threadId": thread,
        });
        let client = Arc::clone(&self.client);
        let caller_env = self.env.clone();
        let exit = run_on_client_runtime(&self.client, async move {
            client
                .call_rpc_verified(
                    DISPATCH_METHOD,
                    &payload,
                    CALL_TIMEOUT,
                    require_purging_server,
                    Some(&caller_env),
                )
                .await
        })
        .map_err(DeleteError::Broken)?
        .map_err(|error| DeleteError::Broken(error.failure.detail()))?;

        match exit {
            Exit::Success(_) => Ok(()),
            Exit::Failure(cause) => Err(dispatch_failure(&cause)),
        }
    }

    /// Close a pass-scoped session and revoke its bearer token; a shared
    /// daemon client stays open for other daemon callers
    pub(super) fn close(mut self) {
        self.finish_scoped();
    }

    fn finish_scoped(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if self.client.mode() == SessionMode::Scoped {
            let client = Arc::clone(&self.client);
            let _ = run_on_client_runtime(&self.client, async move {
                client.shutdown().await;
            });
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.finish_scoped();
    }
}

/// `commandId` of the delete of `thread` in `pass`
pub(super) fn command_id(pass: Uuid, thread: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"homebased-t3-retention-delete");
    hasher.update([0]);
    hasher.update(pass.as_bytes());
    hasher.update(thread.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Builder::from_custom_bytes(bytes).into_uuid().to_string()
}

/// Require a server whose `thread.delete` purges deleted thread history
fn require_purging_server(descriptor: &ServerDescriptor) -> Result<(), String> {
    let (major, minor, patch) = PURGING_SERVER;
    match descriptor.server_version.as_deref() {
        Some(version) if purges(version) => Ok(()),
        Some(version) => Err(format!(
            "T3 {version} does not purge a deleted thread; {major}.{minor}.{patch} or later does"
        )),
        None => Err(format!(
            "T3 reports no server version; {major}.{minor}.{patch} or later purges a deleted thread"
        )),
    }
}

/// Whether the T3 release `version` is [`PURGING_SERVER`] or later
///
/// A pre-release of that very release may predate the purge, and a version
/// that does not parse proves nothing, so neither counts
fn purges(version: &str) -> bool {
    let core = version.split_once('+').map_or(version, |(core, _)| core);
    let (release, pre) = match core.split_once('-') {
        Some((release, pre)) => (release, Some(pre)),
        None => (core, None),
    };
    let parts: Vec<Option<u64>> = release
        .split('.')
        .map(|part| {
            part.bytes()
                .all(|byte| byte.is_ascii_digit())
                .then(|| part.parse().ok())
                .flatten()
        })
        .collect();
    let [Some(major), Some(minor), Some(patch)] = parts[..] else {
        return false;
    };
    match (major, minor, patch).cmp(&PURGING_SERVER) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Equal => pre.is_none(),
        std::cmp::Ordering::Less => false,
    }
}

/// Only T3's typed dispatch error proves it did not act
fn dispatch_failure(cause: &[Value]) -> DeleteError {
    let first = cause.first();
    let tag = first
        .filter(|cause| cause.get("_tag").and_then(Value::as_str) == Some("Fail"))
        .and_then(|cause| cause.get("error"))
        .and_then(|error| error.get("_tag"))
        .and_then(Value::as_str);
    match tag {
        Some(DISPATCH_ERROR) => {
            let message = first
                .and_then(|cause| cause.get("error"))
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("no detail");
            DeleteError::Refused(format!("T3 refused the delete: {message}"))
        }
        Some(tag) => DeleteError::Broken(format!("thread.delete failed with {tag}")),
        None => DeleteError::Broken("thread.delete failed with a defect or interrupt".into()),
    }
}
