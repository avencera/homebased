//! Minimal HTTP/1 client for daemon-to-daemon requests over TCP

use std::collections::HashMap;
use std::error::Error as StdError;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::{OnceLock, PoisonError, RwLock};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::{HeaderMap, Method, Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::{Client as LegacyClient, Error as LegacyError};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use serde::Serialize;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tower_service::Service;

use crate::fleet::address::MachineAddress;

/// Default time limit for one request, connect through body
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Default upper bound on a JSON response body
pub const DEFAULT_MAX_BODY: usize = 1024 * 1024;

/// Upper bound on a bounded task-log JSON response body (covers up to
/// [`crate::home::MAX_TAIL_BYTES`] even under worst-case JSON control-byte escaping)
pub const LOG_MAX_BODY: usize = 8 * 1024 * 1024;

/// Time limit for each connect attempt except the last, so an address that
/// silently drops packets cannot use the whole request budget
const CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(1);

const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const POOL_MAX_IDLE_PER_HOST: usize = 8;
const RUNTIME_POOL_CACHE_LIMIT: usize = 64;

type PooledHttp = LegacyClient<FleetConnector, Full<Bytes>>;

/// Client for `/v1/cluster/*` routes on peer daemons
///
/// Requests share a runtime-scoped pooled HTTP/1.1 keep-alive client so
/// creating or cloning a `ClusterClient` is free and reuses open peer sockets
#[derive(Debug, Clone, Copy)]
pub struct ClusterClient {
    timeout: Duration,
    max_body: usize,
}

impl Default for ClusterClient {
    fn default() -> Self {
        Self::new(DEFAULT_REQUEST_TIMEOUT, DEFAULT_MAX_BODY)
    }
}

/// Status and body of a completed request
#[derive(Debug, Clone)]
pub struct ClusterResponse {
    /// HTTP status
    pub status: StatusCode,
    /// Full body, at most the client's body limit
    pub body: Bytes,
}

/// A streamed GET: the answer's status and headers, and for a success the
/// body written to the caller's sink
#[derive(Debug, Clone)]
pub struct Download {
    /// HTTP status
    pub status: StatusCode,
    /// Response headers
    pub headers: HeaderMap,
    /// Bytes written to the sink; none for an answer that is not a success
    pub written: u64,
    /// Body of an answer that is not a success, at most the client's body
    /// limit; empty for a success
    pub body: Bytes,
}

/// Why a request produced no response
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransportError {
    /// The host refused the TCP connection, so it is reachable but nothing
    /// listens at that port
    #[error("connect {address}: connection refused")]
    Refused {
        /// Destination
        address: MachineAddress,
    },
    /// TCP connect failed for another reason, such as an unreachable host
    #[error("connect {address}: {message}")]
    Connect {
        /// Destination
        address: MachineAddress,
        /// OS error text
        message: String,
    },
    /// HTTP exchange failed after connect
    #[error("http {address}: {message}")]
    Http {
        /// Destination
        address: MachineAddress,
        /// Protocol error text
        message: String,
    },
    /// No complete response within the time limit
    #[error("timed out after {timeout:?} waiting for {address}")]
    Timeout {
        /// Destination
        address: MachineAddress,
        /// Limit that elapsed
        timeout: Duration,
    },
    /// Body exceeded the limit
    #[error("response from {address} exceeds {limit} bytes")]
    BodyTooLarge {
        /// Destination
        address: MachineAddress,
        /// Byte limit
        limit: usize,
    },
}

impl ClusterClient {
    /// Client with a custom time limit and body limit
    #[must_use]
    pub fn new(timeout: Duration, max_body: usize) -> Self {
        Self { timeout, max_body }
    }

    /// Reuse this client's timeout and shared pool with a different response body limit
    #[must_use]
    pub fn with_max_body(self, max_body: usize) -> Self {
        Self {
            timeout: self.timeout,
            max_body,
        }
    }

    /// Time limit for one request
    #[must_use]
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// GET `path` on `address`
    pub async fn get(
        &self,
        address: &MachineAddress,
        path: &str,
    ) -> Result<ClusterResponse, TransportError> {
        self.send(address, Method::GET, path, None).await
    }

    /// POST a JSON body to `path` on `address`
    pub async fn post_json<T: Serialize>(
        &self,
        address: &MachineAddress,
        path: &str,
        body: &T,
    ) -> Result<ClusterResponse, TransportError> {
        let bytes = serde_json::to_vec(body).map_err(|err| TransportError::Http {
            address: address.clone(),
            message: format!("encode body: {err}"),
        })?;
        self.send(address, Method::POST, path, Some(Bytes::from(bytes)))
            .await
    }

    async fn send(
        &self,
        address: &MachineAddress,
        method: Method,
        path: &str,
        body: Option<Bytes>,
    ) -> Result<ClusterResponse, TransportError> {
        let exchange = self.exchange(address, method, path, body);
        tokio::time::timeout(self.timeout, exchange)
            .await
            .map_err(|_| TransportError::Timeout {
                address: address.clone(),
                timeout: self.timeout,
            })?
    }

    /// GET `path` on `address`, writing a successful answer's body to `sink`
    /// as it arrives
    ///
    /// The client's time limit covers connect through the response head; each
    /// part of the body then has `idle` to arrive, so a large body takes as
    /// long as it needs while a stalled one fails. An answer that is not a
    /// success is read like any other, into [`Download::body`]
    pub async fn download<W: AsyncWrite + Unpin>(
        &self,
        address: &MachineAddress,
        path: &str,
        idle: Duration,
        sink: &mut W,
    ) -> Result<Download, TransportError> {
        let timeout = |timeout| TransportError::Timeout {
            address: address.clone(),
            timeout,
        };
        let http_err = |message: String| TransportError::Http {
            address: address.clone(),
            message,
        };
        let response =
            tokio::time::timeout(self.timeout, self.open(address, Method::GET, path, None))
                .await
                .map_err(|_| timeout(self.timeout))??;
        let status = response.status();
        let headers = response.headers().clone();
        if !status.is_success() {
            let body = tokio::time::timeout(self.timeout, self.read_body(address, response))
                .await
                .map_err(|_| timeout(self.timeout))??;
            return Ok(Download {
                status,
                headers,
                written: 0,
                body,
            });
        }

        let mut body = response.into_body();
        let mut written = 0_u64;
        while let Some(frame) = tokio::time::timeout(idle, body.frame())
            .await
            .map_err(|_| timeout(idle))?
        {
            let frame = frame.map_err(|err| http_err(format!("read body: {err}")))?;
            // a trailers frame carries no bytes of the body
            let Ok(data) = frame.into_data() else {
                continue;
            };
            sink.write_all(&data)
                .await
                .map_err(|err| http_err(format!("write body: {err}")))?;
            written += data.len() as u64;
        }
        sink.flush()
            .await
            .map_err(|err| http_err(format!("write body: {err}")))?;
        Ok(Download {
            status,
            headers,
            written,
            body: Bytes::new(),
        })
    }

    async fn exchange(
        &self,
        address: &MachineAddress,
        method: Method,
        path: &str,
        body: Option<Bytes>,
    ) -> Result<ClusterResponse, TransportError> {
        let response = self.open(address, method, path, body).await?;
        let status = response.status();
        let body = self.read_body(address, response).await?;
        Ok(ClusterResponse { status, body })
    }

    /// Send one request and wait for the response head
    async fn open(
        &self,
        address: &MachineAddress,
        method: Method,
        path: &str,
        body: Option<Bytes>,
    ) -> Result<Response<Incoming>, TransportError> {
        let authority = address.authority();
        let uri = address.url(path);
        let mut builder = Request::builder()
            .method(method)
            .uri(&uri)
            .header(hyper::header::HOST, &authority);
        if body.is_some() {
            builder = builder.header(hyper::header::CONTENT_TYPE, "application/json");
        }
        if path == crate::daemon::pools::JOIN_PATH {
            // enrollment runs synchronously on FleetLink until the stream closes,
            // and later requests must open a fresh stream with Grant::PoolMember
            builder = builder.header(hyper::header::CONNECTION, "close");
        }
        let request = builder
            .body(Full::new(body.unwrap_or_default()))
            .map_err(|err| TransportError::Http {
                address: address.clone(),
                message: format!("build request: {err}"),
            })?;
        let pool = current_runtime_pool();
        pool.request(request)
            .await
            .map_err(|err| map_legacy_error(address, &err))
    }

    /// The whole body of `response`, at most the client's body limit
    async fn read_body(
        &self,
        address: &MachineAddress,
        response: Response<Incoming>,
    ) -> Result<Bytes, TransportError> {
        Ok(Limited::new(response.into_body(), self.max_body)
            .collect()
            .await
            .map_err(|err| {
                if err.is::<http_body_util::LengthLimitError>() {
                    TransportError::BodyTooLarge {
                        address: address.clone(),
                        limit: self.max_body,
                    }
                } else {
                    TransportError::Http {
                        address: address.clone(),
                        message: format!("read body: {err}"),
                    }
                }
            })?
            .to_bytes())
    }
}

/// Connector that preserves IPv4-first address ranking and per-attempt connect bounds
#[derive(Debug, Clone, Default)]
struct FleetConnector;

impl Service<Uri> for FleetConnector {
    type Response = TokioIo<TcpStream>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let authority = match uri.authority() {
            Some(authority) if authority.port().is_some() => Ok(authority.as_str().to_owned()),
            Some(authority) => Ok(format!("{}:80", authority.host())),
            None => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "missing request authority",
            )),
        };
        Box::pin(async move {
            let authority = authority?;
            let stream = connect(&authority).await?;
            let _ = stream.set_nodelay(true);
            Ok(TokioIo::new(stream))
        })
    }
}

fn build_pool() -> PooledHttp {
    LegacyClient::builder(TokioExecutor::new())
        .pool_timer(TokioTimer::new())
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .pool_max_idle_per_host(POOL_MAX_IDLE_PER_HOST)
        .build(FleetConnector)
}

/// Shared pool scoped to the active Tokio runtime so daemon requests share one
/// keep-alive pool while isolated `#[tokio::test]` runtimes keep separate pools
fn current_runtime_pool() -> PooledHttp {
    static PRIMARY: OnceLock<(tokio::runtime::Id, PooledHttp)> = OnceLock::new();
    static OVERFLOW: OnceLock<RwLock<HashMap<tokio::runtime::Id, PooledHttp>>> = OnceLock::new();

    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return build_pool();
    };
    let id = handle.id();
    let (primary_id, primary_pool) = PRIMARY.get_or_init(|| (id, build_pool()));
    if *primary_id == id {
        return primary_pool.clone();
    }
    let map = OVERFLOW.get_or_init(|| RwLock::new(HashMap::new()));
    {
        let guard = map.read().unwrap_or_else(PoisonError::into_inner);
        if let Some(pool) = guard.get(&id) {
            return pool.clone();
        }
    }
    let pool = build_pool();
    let mut guard = map.write().unwrap_or_else(PoisonError::into_inner);
    if guard.len() >= RUNTIME_POOL_CACHE_LIMIT {
        guard.clear();
    }
    guard.entry(id).or_insert(pool).clone()
}

fn map_legacy_error(address: &MachineAddress, err: &LegacyError) -> TransportError {
    if err.is_connect() {
        if let Some(io_err) = find_io_error(err) {
            return match io_err.kind() {
                io::ErrorKind::ConnectionRefused => TransportError::Refused {
                    address: address.clone(),
                },
                _ => TransportError::Connect {
                    address: address.clone(),
                    message: io_err.to_string(),
                },
            };
        }
        return TransportError::Connect {
            address: address.clone(),
            message: format_error_chain(err),
        };
    }
    TransportError::Http {
        address: address.clone(),
        message: format!("send: {}", format_error_chain(err)),
    }
}

fn find_io_error<'a>(err: &'a (dyn StdError + 'static)) -> Option<&'a io::Error> {
    let mut current = err.source();
    while let Some(source) = current {
        if let Some(io_err) = source.downcast_ref::<io::Error>() {
            return Some(io_err);
        }
        current = source.source();
    }
    None
}

fn format_error_chain(err: &(dyn StdError + 'static)) -> String {
    let mut message = err.to_string();
    let mut current = err.source();
    while let Some(source) = current {
        message.push_str(": ");
        message.push_str(&source.to_string());
        current = source.source();
    }
    message
}

/// Connect to the first answering address of `authority`
///
/// A `.local` name can resolve to several link-local IPv6 addresses before its
/// IPv4 address, and daemons listen on IPv4 by default, so IPv4 is tried first
/// and link-local IPv6 last
async fn connect(authority: &str) -> io::Result<TcpStream> {
    let mut addrs: Vec<SocketAddr> = tokio::net::lookup_host(authority).await?.collect();
    addrs.sort_by_key(|addr| connect_rank(addr.ip()));
    connect_any(&addrs).await
}

fn connect_rank(ip: IpAddr) -> u8 {
    match ip {
        IpAddr::V4(_) => 0,
        IpAddr::V6(v6) if (v6.segments()[0] & 0xffc0) == 0xfe80 => 2,
        IpAddr::V6(_) => 1,
    }
}

/// Try `addrs` in order. The last attempt is bounded only by the request timeout
///
/// The result is `ConnectionRefused` only when every address refused, because
/// callers read a refusal as "reachable, but nothing listens"
async fn connect_any(addrs: &[SocketAddr]) -> io::Result<TcpStream> {
    let mut first_other_error = None;
    let mut refused = None;
    for (index, addr) in addrs.iter().enumerate() {
        let attempt = TcpStream::connect(addr);
        let result = if index + 1 == addrs.len() {
            attempt.await
        } else {
            tokio::time::timeout(CONNECT_ATTEMPT_TIMEOUT, attempt)
                .await
                .unwrap_or_else(|_| {
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("connect {addr} timed out"),
                    ))
                })
        };
        match result {
            Ok(stream) => return Ok(stream),
            Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => refused = Some(err),
            Err(err) => {
                first_other_error.get_or_insert(err);
            }
        }
    }
    Err(first_other_error
        .or(refused)
        .unwrap_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no address resolved")))
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::service::service_fn;
    use hyper::{Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    use super::{ClusterClient, TransportError, connect_any};
    use crate::fleet::address::MachineAddress;

    async fn closed_addr() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    }

    #[tokio::test]
    async fn connect_moves_past_a_refusing_address() {
        let refused = closed_addr().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let open = listener.local_addr().unwrap();

        let stream = connect_any(&[refused, open]).await.unwrap();

        assert_eq!(stream.peer_addr().unwrap(), open);
    }

    #[tokio::test]
    async fn connect_reports_refused_only_when_every_address_refuses() {
        let error = connect_any(&[closed_addr().await, closed_addr().await])
            .await
            .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    }

    #[tokio::test]
    async fn cluster_client_reuses_keep_alive_connection_across_requests() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_server = Arc::clone(&accepts);

        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                accepts_server.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(|req| async move {
                                Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from(
                                    req.uri().path().to_owned(),
                                ))))
                            }),
                        )
                        .await;
                });
            }
        });

        let target = MachineAddress::from_socket(addr);
        let client = ClusterClient::default();
        for i in 0..4 {
            let path = format!("/v1/ping/{i}");
            let res = client.get(&target, &path).await.unwrap();
            assert_eq!(res.status, StatusCode::OK);
            assert_eq!(res.body.as_ref(), path.as_bytes());
        }
        // a newly constructed ClusterClient on the same runtime shares the pool
        let res = ClusterClient::new(Duration::from_secs(5), 1024)
            .get(&target, "/v1/ping/shared")
            .await
            .unwrap();
        assert_eq!(res.status, StatusCode::OK);
        assert_eq!(res.body.as_ref(), b"/v1/ping/shared");

        assert_eq!(
            accepts.load(Ordering::SeqCst),
            1,
            "all five requests should reuse one keep-alive TCP connection"
        );

        // pool enrollment must close its stream so FleetLink transitions to member_routes
        let join = client
            .post_json(
                &target,
                crate::daemon::pools::JOIN_PATH,
                &serde_json::json!({}),
            )
            .await
            .unwrap();
        assert_eq!(join.status, StatusCode::OK);
        let after = client.get(&target, "/v1/ping/after-join").await.unwrap();
        assert_eq!(after.status, StatusCode::OK);
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            2,
            "enrollment must close its connection so the next request opens a fresh stream"
        );
        server.abort();
    }

    #[tokio::test]
    async fn cluster_client_classifies_refused_and_body_too_large() {
        let refused = MachineAddress::from_socket(closed_addr().await);
        let err = ClusterClient::default()
            .get(&refused, "/v1/status")
            .await
            .unwrap_err();
        assert!(
            matches!(err, TransportError::Refused { .. }),
            "expected Refused, got {err:?}"
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(|_| async move {
                        Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from(vec![
                            b'x';
                            2048
                        ]))))
                    }),
                )
                .await;
        });

        let target = MachineAddress::from_socket(addr);
        let err = ClusterClient::new(Duration::from_secs(5), 512)
            .get(&target, "/big")
            .await
            .unwrap_err();
        assert!(
            matches!(err, TransportError::BodyTooLarge { limit: 512, .. }),
            "expected BodyTooLarge, got {err:?}"
        );
        server.abort();
    }
}
