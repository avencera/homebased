//! Async multiplexed client for T3's Effect-RPC WebSocket
//!
//! T3 serves Effect RPC (`effect` `4.0.0-rc.115`, `RpcSerialization.layerJson`)
//! on `/ws`. Each text frame holds one JSON message or an array of them. A call
//! sends `{"_tag":"Request","id","tag","payload","headers":[]}` and waits for
//! `{"_tag":"Exit","requestId","exit"}`, where `exit` is
//! `{"_tag":"Success","value"}` or `{"_tag":"Failure","cause":[...]}` and each
//! cause is `Fail` with `error`, `Die` with `defect`, or `Interrupt`
//!
//! The socket needs a ticket from `POST /api/auth/websocket-ticket` with the
//! bearer token, passed as `wsTicket`, and `orchestrationProtocol=2`; without
//! the protocol the upgrade returns HTTP 426

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use http::Uri;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::time;
use tokio_websockets::{ClientBuilder, Error as WsError, Message, WebSocketStream, upgrade};

use super::{ApiFailure, ORCHESTRATION_PROTOCOL, percent_encode};
use crate::callback::send_check::SendCheck;

const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const WS_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);

static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

/// Decoded `Exit` of one RPC call
#[derive(Debug)]
pub(crate) enum Exit {
    /// The handler succeeded with this value
    Success(Value),
    /// The handler failed; each item is one encoded cause
    Failure(Vec<Value>),
}

/// A failed call, and whether any request bytes may have reached T3
#[derive(Debug)]
pub(crate) struct CallError {
    pub(crate) failure: ApiFailure,
    /// After a send starts, a failure no longer proves that T3 did not act
    pub(crate) sent: bool,
}

impl From<ApiFailure> for CallError {
    fn from(failure: ApiFailure) -> Self {
        Self {
            failure,
            sent: false,
        }
    }
}

/// Failure connecting or upgrading the WebSocket
#[derive(Debug)]
pub(super) enum UpgradeError {
    /// Server rejected the HTTP upgrade with this status code
    Http(u16),
    /// Transport, DNS/address, or protocol handshake failure
    Unavailable(String),
}

/// Persistent multiplexed Effect-RPC WebSocket connection
#[derive(Clone)]
pub(super) struct WsConnection {
    id: u64,
    cmd_tx: mpsc::UnboundedSender<MuxCommand>,
    alive: Arc<AtomicBool>,
    in_flight: Arc<AtomicUsize>,
    next_request: Arc<AtomicU64>,
}

enum MuxCommand {
    Request {
        id: String,
        frame: String,
        deadline: Instant,
        before_send: Option<SendCheck>,
        reply: oneshot::Sender<Result<Exit, CallError>>,
    },
    Cancel {
        id: String,
        close_if_idle: bool,
    },
    Drain {
        done: oneshot::Sender<()>,
    },
    Close {
        done: oneshot::Sender<()>,
    },
}

impl WsConnection {
    /// Connect to `origin/ws` with `ticket` before `deadline` and spawn the multiplexer task
    pub(super) async fn connect(
        origin: &str,
        ticket: &str,
        deadline: Instant,
    ) -> Result<Self, UpgradeError> {
        let authority = origin
            .strip_prefix("http://")
            .ok_or_else(|| UpgradeError::Unavailable("T3 origin is not http".into()))?;
        // avoid blocking DNS lookups; T3 writes a numeric origin or localhost
        let address = authority
            .replacen("localhost:", "127.0.0.1:", 1)
            .parse::<SocketAddr>()
            .map_err(|_| {
                UpgradeError::Unavailable(format!("T3 origin {authority} is not an IP address"))
            })?;

        let stream = time::timeout(remaining_connect(deadline)?, TcpStream::connect(&address))
            .await
            .map_err(|_| UpgradeError::Unavailable("T3 WebSocket connect timed out".into()))?
            .map_err(|error| {
                UpgradeError::Unavailable(format!("connect to T3 WebSocket: {error}"))
            })?;
        let _ = stream.set_nodelay(true);

        let url = format!(
            "ws://{authority}/ws?wsTicket={}&orchestrationProtocol={ORCHESTRATION_PROTOCOL}",
            percent_encode(ticket)
        );
        let uri: Uri = url.parse().map_err(|error| {
            UpgradeError::Unavailable(format!("invalid T3 WebSocket URI: {error}"))
        })?;
        let builder = ClientBuilder::from_uri(uri);
        let (socket, _) = time::timeout(remaining_connect(deadline)?, builder.connect_on(stream))
            .await
            .map_err(|_| UpgradeError::Unavailable("T3 WebSocket upgrade timed out".into()))?
            .map_err(|error| match error {
                WsError::Upgrade(upgrade::Error::DidNotSwitchProtocols(status)) => {
                    UpgradeError::Http(status)
                }
                other => UpgradeError::Unavailable(format!("T3 WebSocket upgrade failed: {other}")),
            })?;

        let id = NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed);
        let alive = Arc::new(AtomicBool::new(true));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        tokio::spawn(run_mux(
            socket,
            cmd_rx,
            Arc::clone(&alive),
            Arc::clone(&in_flight),
        ));

        Ok(Self {
            id,
            cmd_tx,
            alive,
            in_flight,
            next_request: Arc::new(AtomicU64::new(1)),
        })
    }

    pub(super) fn id(&self) -> u64 {
        self.id
    }

    pub(super) fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire) && !self.cmd_tx.is_closed()
    }

    /// Whether any RPC has been written on this socket and still awaits its `Exit`
    pub(super) fn has_in_flight(&self) -> bool {
        self.in_flight.load(Ordering::Acquire) > 0
    }

    /// Stop accepting new requests on this socket immediately
    pub(super) fn mark_draining(&self) {
        self.alive.store(false, Ordering::Release);
    }

    /// Send one Effect-RPC request and await its matching `Exit` before `deadline`
    ///
    /// When `before_send` is set, the multiplexer runs it on a blocking thread
    /// immediately before writing request bytes onto the WebSocket, so a
    /// blocking eligibility check never panics on Tokio and never races behind
    /// earlier queued writes
    pub(super) async fn call_checked(
        &self,
        tag: &str,
        payload: &Value,
        deadline: Instant,
        before_send: Option<SendCheck>,
    ) -> Result<Exit, CallError> {
        if !self.is_alive() {
            return Err(CallError {
                failure: ApiFailure::Unavailable("T3 WebSocket is closed".into()),
                sent: false,
            });
        }
        let Some(wait) = remaining_call(deadline) else {
            return Err(CallError {
                failure: ApiFailure::Unavailable("T3 RPC timed out".into()),
                sent: false,
            });
        };
        let id = self
            .next_request
            .fetch_add(1, Ordering::Relaxed)
            .to_string();
        let frame = json!({
            "_tag": "Request",
            "id": id,
            "tag": tag,
            "payload": payload,
            "headers": []
        })
        .to_string();
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(MuxCommand::Request {
                id: id.clone(),
                frame,
                deadline,
                before_send,
                reply: reply_tx,
            })
            .is_err()
        {
            return Err(CallError {
                failure: ApiFailure::Unavailable("T3 WebSocket is closed".into()),
                sent: false,
            });
        }

        // clean up the pending entry if the caller cancels this future mid-flight
        let mut cancel_guard = CancelOnDrop {
            cmd_tx: self.cmd_tx.clone(),
            id: Some(id.clone()),
        };

        match time::timeout(wait, reply_rx).await {
            Ok(Ok(result)) => {
                cancel_guard.disarm();
                result
            }
            Ok(Err(_)) => {
                cancel_guard.disarm();
                Err(CallError {
                    failure: ApiFailure::Unavailable(
                        "T3 closed the WebSocket before the RPC reply".into(),
                    ),
                    sent: true,
                })
            }
            Err(_) => {
                cancel_guard.disarm();
                // close an idle wedged/trickling socket so the next call reconnects cleanly
                let _ = self.cmd_tx.send(MuxCommand::Cancel {
                    id,
                    close_if_idle: true,
                });
                Err(CallError {
                    failure: ApiFailure::Unavailable("T3 RPC reply timed out".into()),
                    sent: true,
                })
            }
        }
    }

    /// Stop accepting new calls, let all already-sent RPCs finish, then close
    pub(super) async fn drain(&self) {
        self.alive.store(false, Ordering::Release);
        let (done_tx, done_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(MuxCommand::Drain { done: done_tx })
            .is_ok()
        {
            let _ = done_rx.await;
        }
    }

    /// Close the WebSocket immediately within a bounded timeout (for shutdown)
    pub(super) async fn close(&self) {
        self.alive.store(false, Ordering::Release);
        let (done_tx, done_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(MuxCommand::Close { done: done_tx })
            .is_ok()
        {
            let _ = time::timeout(WS_CLOSE_TIMEOUT + Duration::from_millis(100), done_rx).await;
        }
    }
}

struct CancelOnDrop {
    cmd_tx: mpsc::UnboundedSender<MuxCommand>,
    id: Option<String>,
}

impl CancelOnDrop {
    fn disarm(&mut self) {
        self.id = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            let _ = self.cmd_tx.send(MuxCommand::Cancel {
                id,
                close_if_idle: false,
            });
        }
    }
}

async fn run_mux(
    mut socket: WebSocketStream<TcpStream>,
    mut cmd_rx: mpsc::UnboundedReceiver<MuxCommand>,
    alive: Arc<AtomicBool>,
    in_flight: Arc<AtomicUsize>,
) {
    let mut pending: HashMap<String, oneshot::Sender<Result<Exit, CallError>>> = HashMap::new();
    let mut draining = false;
    let mut drain_done: Vec<oneshot::Sender<()>> = Vec::new();
    let mut close_done: Option<oneshot::Sender<()>> = None;
    let mut failure: Option<ApiFailure> = None;

    loop {
        if draining && pending.is_empty() {
            let _ = time::timeout(WS_CLOSE_TIMEOUT, socket.close()).await;
            break;
        }

        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(MuxCommand::Request { id, frame, deadline, before_send, reply }) => {
                        if reply.is_closed() {
                            continue;
                        }
                        if draining {
                            let _ = reply.send(Err(CallError {
                                failure: ApiFailure::Unavailable("T3 WebSocket is draining".into()),
                                sent: false,
                            }));
                            continue;
                        }
                        if let Some(check) = before_send {
                            let Some(left) = remaining_call(deadline) else {
                                let _ = reply.send(Err(CallError {
                                    failure: ApiFailure::Unavailable("T3 RPC timed out".into()),
                                    sent: false,
                                }));
                                continue;
                            };
                            // run on a blocking thread because production SendCheck calls Handle::block_on
                            let check_result = time::timeout(
                                left,
                                tokio::task::spawn_blocking(move || check()),
                            )
                            .await;
                            match check_result {
                                Ok(Ok(Ok(()))) => {}
                                Ok(Ok(Err(send_failure))) => {
                                    let _ = reply.send(Err(CallError {
                                        failure: ApiFailure::Delivery(send_failure),
                                        sent: false,
                                    }));
                                    continue;
                                }
                                Ok(Err(join_err)) => {
                                    let _ = reply.send(Err(CallError {
                                        failure: ApiFailure::Unavailable(format!(
                                            "eligibility check worker failed: {join_err}"
                                        )),
                                        sent: false,
                                    }));
                                    continue;
                                }
                                Err(_) => {
                                    let _ = reply.send(Err(CallError {
                                        failure: ApiFailure::Unavailable(
                                            "T3 eligibility check timed out".into(),
                                        ),
                                        sent: false,
                                    }));
                                    continue;
                                }
                            }
                        }
                        let Some(left) = remaining_call(deadline) else {
                            let _ = reply.send(Err(CallError {
                                failure: ApiFailure::Unavailable("T3 RPC timed out".into()),
                                sent: false,
                            }));
                            continue;
                        };
                        let write_limit = left.min(WS_WRITE_TIMEOUT);
                        match time::timeout(write_limit, socket.send(Message::text(frame))).await {
                            Ok(Ok(())) => {
                                pending.insert(id, reply);
                                in_flight.store(pending.len(), Ordering::Release);
                            }
                            Ok(Err(error)) => {
                                let detail = format!("send RPC: {error}");
                                let _ = reply.send(Err(CallError {
                                    failure: ApiFailure::Unavailable(detail.clone()),
                                    sent: true,
                                }));
                                failure = Some(ApiFailure::Unavailable(detail));
                                break;
                            }
                            Err(_) => {
                                let detail = "send RPC timed out".to_string();
                                let _ = reply.send(Err(CallError {
                                    failure: ApiFailure::Unavailable(detail.clone()),
                                    sent: true,
                                }));
                                failure = Some(ApiFailure::Unavailable(detail));
                                break;
                            }
                        }
                    }
                    Some(MuxCommand::Cancel { id, close_if_idle }) => {
                        pending.remove(&id);
                        in_flight.store(pending.len(), Ordering::Release);
                        if close_if_idle && pending.is_empty() {
                            break;
                        }
                    }
                    Some(MuxCommand::Drain { done }) => {
                        draining = true;
                        alive.store(false, Ordering::Release);
                        drain_done.push(done);
                    }
                    Some(MuxCommand::Close { done }) => {
                        close_done = Some(done);
                        let _ = time::timeout(WS_CLOSE_TIMEOUT, socket.close()).await;
                        failure = Some(ApiFailure::Unavailable(
                            "T3 WebSocket closed".into(),
                        ));
                        break;
                    }
                    None => {
                        let _ = time::timeout(Duration::from_millis(200), socket.close()).await;
                        break;
                    }
                }
            }
            incoming = socket.next() => {
                match incoming {
                    Some(Ok(message)) => {
                        if message.is_text() {
                            let Some(text) = message.as_text() else {
                                continue;
                            };
                            let Ok(value) = serde_json::from_str::<Value>(text) else {
                                failure = Some(ApiFailure::Changed(
                                    "T3 RPC frame is not valid JSON".into(),
                                ));
                                break;
                            };
                            let messages = match value {
                                Value::Array(messages) => messages,
                                single => vec![single],
                            };
                            let mut fatal: Option<ApiFailure> = None;
                            for entry in &messages {
                                match entry.get("_tag").and_then(Value::as_str) {
                                    Some("Exit") => {
                                        if let Some(req_id) = request_id_string(entry.get("requestId"))
                                            && let Some(reply) = pending.remove(&req_id)
                                        {
                                            in_flight.store(pending.len(), Ordering::Release);
                                            let outcome = decode_exit(entry.get("exit")).map_err(
                                                |error| CallError {
                                                    failure: error,
                                                    sent: true,
                                                },
                                            );
                                            let _ = reply.send(outcome);
                                        }
                                    }
                                    Some("Ping") => {
                                        let pong = json!({ "_tag": "Pong" }).to_string();
                                        match time::timeout(
                                            WS_WRITE_TIMEOUT,
                                            socket.send(Message::text(pong)),
                                        )
                                        .await
                                        {
                                            Ok(Ok(())) => {}
                                            Ok(Err(error)) => {
                                                fatal = Some(ApiFailure::Unavailable(format!(
                                                    "answer RPC ping: {error}"
                                                )));
                                                break;
                                            }
                                            Err(_) => {
                                                fatal = Some(ApiFailure::Unavailable(
                                                    "answer RPC ping timed out".into(),
                                                ));
                                                break;
                                            }
                                        }
                                    }
                                    Some("Defect" | "ClientProtocolError") => {
                                        fatal = Some(ApiFailure::Changed(
                                            "T3 RPC reported a protocol error".into(),
                                        ));
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                            if let Some(error) = fatal {
                                failure = Some(error);
                                break;
                            }
                        } else if message.is_close() {
                            failure = Some(ApiFailure::Unavailable(
                                "T3 closed the WebSocket before the RPC reply".into(),
                            ));
                            break;
                        } else if message.is_ping() {
                            // tokio-websockets already queued a Pong frame; flush it promptly
                            let _ = time::timeout(WS_WRITE_TIMEOUT, socket.flush()).await;
                        }
                    }
                    Some(Err(error)) => {
                        failure = Some(ApiFailure::Unavailable(format!(
                            "read T3 RPC reply: {error}"
                        )));
                        break;
                    }
                    None => {
                        failure = Some(ApiFailure::Unavailable(
                            "T3 closed the WebSocket before the RPC reply".into(),
                        ));
                        break;
                    }
                }
            }
        }
    }

    alive.store(false, Ordering::Release);
    cmd_rx.close();

    // in-flight requests were already written to the socket (`sent: true`)
    let sent_detail = failure.as_ref().map_or_else(
        || "T3 closed the WebSocket before the RPC reply".to_string(),
        ApiFailure::detail,
    );
    for (_, reply) in pending.drain() {
        let error = match &failure {
            Some(ApiFailure::Changed(detail)) => ApiFailure::Changed(detail.clone()),
            _ => ApiFailure::Unavailable(sent_detail.clone()),
        };
        let _ = reply.send(Err(CallError {
            failure: error,
            sent: true,
        }));
    }
    in_flight.store(0, Ordering::Release);

    // queued requests never touched the socket (`sent: false`), so callers can safely reconnect
    while let Ok(cmd) = cmd_rx.try_recv() {
        match cmd {
            MuxCommand::Request { reply, .. } => {
                let _ = reply.send(Err(CallError {
                    failure: ApiFailure::Unavailable("T3 WebSocket closed".into()),
                    sent: false,
                }));
            }
            MuxCommand::Drain { done } | MuxCommand::Close { done } => {
                let _ = done.send(());
            }
            MuxCommand::Cancel { .. } => {}
        }
    }

    for done in drain_done {
        let _ = done.send(());
    }
    if let Some(done) = close_done {
        let _ = done.send(());
    }
}

fn request_id_string(id: Option<&Value>) -> Option<String> {
    match id {
        Some(Value::String(id)) => Some(id.clone()),
        Some(Value::Number(id)) => Some(id.to_string()),
        _ => None,
    }
}

fn decode_exit(exit: Option<&Value>) -> Result<Exit, ApiFailure> {
    let exit = exit.ok_or_else(|| ApiFailure::Changed("T3 RPC Exit has no exit".into()))?;
    match exit.get("_tag").and_then(Value::as_str) {
        Some("Success") => Ok(Exit::Success(
            exit.get("value").cloned().unwrap_or(Value::Null),
        )),
        Some("Failure") => exit
            .get("cause")
            .and_then(Value::as_array)
            .map(|cause| Exit::Failure(cause.clone()))
            .ok_or_else(|| ApiFailure::Changed("T3 RPC failure has no cause array".into())),
        _ => Err(ApiFailure::Changed(
            "T3 RPC exit has an unknown _tag".into(),
        )),
    }
}

fn remaining_connect(deadline: Instant) -> Result<Duration, UpgradeError> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| UpgradeError::Unavailable("T3 WebSocket connect timed out".into()))
}

fn remaining_call(deadline: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio_websockets::{Message, ServerBuilder};

    use super::{ApiFailure, Exit, WsConnection};

    #[tokio::test]
    async fn a_trickling_reply_cannot_outlast_the_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (_, mut socket) = ServerBuilder::new().accept(stream).await.unwrap();
            let _ = socket.next().await;
            // a text frame that promises 100 bytes, then trickles one byte at a time
            let stream = socket.get_mut();
            let _ = stream.write_all(&[0x81, 100]).await;
            for _ in 0..40 {
                if stream.write_all(b"x").await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });

        let started = Instant::now();
        let conn = WsConnection::connect(&origin, "ticket", started + Duration::from_secs(2))
            .await
            .unwrap();
        let result = conn
            .call_checked(
                "test.trickle",
                &json!({}),
                Instant::now() + Duration::from_millis(300),
                None,
            )
            .await;

        assert!(
            matches!(
                result,
                Err(super::CallError {
                    failure: ApiFailure::Unavailable(_),
                    sent: true
                })
            ),
            "{result:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(1));
        conn.close().await;
        let _ = server.await;
    }

    #[tokio::test]
    async fn multiplexes_concurrent_requests_out_of_order_with_sequential_ids() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (_, mut socket) = ServerBuilder::new().accept(stream).await.unwrap();
            let first = socket.next().await.unwrap().unwrap();
            let second = socket.next().await.unwrap().unwrap();
            let req1: Value = serde_json::from_str(first.as_text().unwrap()).unwrap();
            let req2: Value = serde_json::from_str(second.as_text().unwrap()).unwrap();
            let mut ids = vec![
                req1["id"].as_str().unwrap().to_owned(),
                req2["id"].as_str().unwrap().to_owned(),
            ];
            ids.sort();
            assert_eq!(ids, ["1", "2"]);

            // reply in reverse order to prove requestId demultiplexing
            for req in [req2, req1] {
                let reply = json!({
                    "_tag": "Exit",
                    "requestId": req["id"],
                    "exit": { "_tag": "Success", "value": req["payload"] }
                });
                socket.send(Message::text(reply.to_string())).await.unwrap();
            }
            while socket.next().await.is_some() {}
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        let conn = WsConnection::connect(&origin, "ticket", deadline)
            .await
            .unwrap();
        let p1 = json!({ "n": 1 });
        let p2 = json!({ "n": 2 });
        let (first, second) = tokio::join!(
            conn.call_checked("rpc.one", &p1, deadline, None),
            conn.call_checked("rpc.two", &p2, deadline, None),
        );
        assert!(matches!(first, Ok(Exit::Success(val)) if val == json!({ "n": 1 })));
        assert!(matches!(second, Ok(Exit::Success(val)) if val == json!({ "n": 2 })));
        conn.close().await;
        let _ = server.await;
    }
}
