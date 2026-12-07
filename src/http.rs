//! Pooled native HTTP/HTTPS requests over `reqwest` and `rustls`

use std::collections::HashMap;
use std::error::Error as StdError;
use std::fmt::Write as _;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::{OnceLock, PoisonError, RwLock, mpsc};
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::redirect::Policy;
use reqwest::{NoProxy, Proxy};
use tokio::io::AsyncWriteExt;

/// Maximum response body captured by [`send`] and [`send_async`]
pub(crate) const BODY_LIMIT: usize = 1024 * 1024;

/// Cap pre-allocation from `Content-Length` so a lying header cannot force a 1 MiB allocation
const INITIAL_CAPACITY_CAP: usize = 64 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const POOL_MAX_IDLE_PER_HOST: usize = 8;
const MAX_REDIRECTS: usize = 10;
const RUNTIME_CACHE_LIMIT: usize = 64;
const USER_AGENT: &str = concat!("homebased/", env!("CARGO_PKG_VERSION"));

/// HTTP method used by a request
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HttpMethod {
    /// Send a GET request
    Get,
    /// Send a POST request
    Post,
}

/// Input for one HTTP request
pub(crate) struct HttpRequest<'a> {
    /// HTTP method
    pub(crate) method: HttpMethod,
    /// Full request URL
    pub(crate) url: &'a str,
    /// Optional bearer token
    pub(crate) bearer: Option<&'a str>,
    /// Optional JSON request body
    pub(crate) json_body: Option<&'a serde_json::Value>,
    /// Maximum request time, connect through response body
    pub(crate) timeout: Duration,
}

/// Result from one HTTP request
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HttpResponse {
    /// HTTP response status
    pub(crate) status: u16,
    /// Response body, limited to the first 1 MiB
    pub(crate) body: String,
}

/// Failure from a redirect lookup or streamed file download
#[derive(Debug)]
pub(crate) enum DownloadError {
    /// Server reported the resource does not exist (404/410)
    NotFound,
    /// Server answered with another non-success HTTP status
    HttpStatus(String),
    /// Transport, TLS, URL, or timeout failure
    Transport(String),
    /// Local filesystem I/O failure
    Io(std::io::Error),
    /// Response exceeded the caller's byte limit
    TooLarge {
        /// Maximum allowed bytes
        limit: u64,
    },
}

/// Owned inputs for crossing into the blocking bridge runtime
struct OwnedRequest {
    method: HttpMethod,
    url: String,
    bearer: Option<String>,
    json_bytes: Option<Vec<u8>>,
    timeout: Duration,
}

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Shared background single-thread Tokio runtime for sync callers
///
/// Running blocking HTTP calls on a dedicated thread avoids panicking when a
/// sync API is invoked from inside an async Tokio worker (both multi-thread and
/// current-thread runtimes) while letting concurrent sync calls share one pool
struct BlockingBridge {
    sender: tokio::sync::mpsc::UnboundedSender<BoxFuture>,
}

impl BlockingBridge {
    fn get() -> Result<&'static Self, String> {
        static BRIDGE: OnceLock<Result<BlockingBridge, String>> = OnceLock::new();
        BRIDGE
            .get_or_init(Self::spawn)
            .as_ref()
            .map_err(Clone::clone)
    }

    fn spawn() -> Result<Self, String> {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<BoxFuture>();
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), String>>(1);

        std::thread::Builder::new()
            .name("hb-http".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => {
                        let _ = ready_tx.send(Ok(()));
                        runtime
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(format!(
                            "could not start HTTP background runtime: {error}"
                        )));
                        return;
                    }
                };
                runtime.block_on(async move {
                    while let Some(job) = receiver.recv().await {
                        tokio::spawn(job);
                    }
                });
            })
            .map_err(|error| format!("could not spawn HTTP background thread: {error}"))?;

        ready_rx
            .recv()
            .map_err(|_| "HTTP background thread exited before startup".to_string())??;
        Ok(Self { sender })
    }

    fn run<T, F>(&self, future: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        let task: BoxFuture = Box::pin(async move {
            let value = future.await;
            let _ = reply_tx.send(value);
        });
        self.sender
            .send(task)
            .map_err(|_| "HTTP background runtime stopped".to_string())?;
        reply_rx
            .recv()
            .map_err(|_| "HTTP background request dropped before completing".to_string())
    }
}

/// Proxy behavior for a pooled client
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProxyMode {
    /// Follow curl-compatible environment proxy variables (ignoring uppercase `HTTP_PROXY`)
    Env,
    /// Connect directly without any proxy (for local daemons such as T3)
    Direct,
}

/// Per-runtime pool cache so production keeps one lock-free shared client and
/// parallel `#[tokio::test]` runtimes never share idle pools across dropped reactors
struct ClientCache {
    primary: OnceLock<(tokio::runtime::Id, reqwest::Client)>,
    overflow: RwLock<HashMap<tokio::runtime::Id, reqwest::Client>>,
    follow_redirects: bool,
    proxy_mode: ProxyMode,
}

impl ClientCache {
    fn new(follow_redirects: bool, proxy_mode: ProxyMode) -> Self {
        Self {
            primary: OnceLock::new(),
            overflow: RwLock::new(HashMap::new()),
            follow_redirects,
            proxy_mode,
        }
    }

    fn client(&self) -> Result<reqwest::Client, String> {
        let Some(id) = tokio::runtime::Handle::try_current()
            .ok()
            .map(|handle| handle.id())
        else {
            return build_client(self.follow_redirects, self.proxy_mode);
        };

        if let Some((primary_id, primary_client)) = self.primary.get() {
            if *primary_id == id {
                return Ok(primary_client.clone());
            }
        } else {
            let client = build_client(self.follow_redirects, self.proxy_mode)?;
            let (primary_id, primary_client) = self.primary.get_or_init(|| (id, client));
            if *primary_id == id {
                return Ok(primary_client.clone());
            }
        }

        {
            let guard = self.overflow.read().unwrap_or_else(PoisonError::into_inner);
            if let Some(client) = guard.get(&id) {
                return Ok(client.clone());
            }
        }

        let client = build_client(self.follow_redirects, self.proxy_mode)?;
        let mut guard = self
            .overflow
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.len() >= RUNTIME_CACHE_LIMIT {
            guard.clear();
        }
        Ok(guard.entry(id).or_insert(client).clone())
    }
}

fn api_client() -> Result<reqwest::Client, String> {
    static CACHE: OnceLock<ClientCache> = OnceLock::new();
    CACHE
        .get_or_init(|| ClientCache::new(false, ProxyMode::Env))
        .client()
}

fn direct_api_client() -> Result<reqwest::Client, String> {
    static CACHE: OnceLock<ClientCache> = OnceLock::new();
    CACHE
        .get_or_init(|| ClientCache::new(false, ProxyMode::Direct))
        .client()
}

fn redirect_client() -> Result<reqwest::Client, String> {
    static CACHE: OnceLock<ClientCache> = OnceLock::new();
    CACHE
        .get_or_init(|| ClientCache::new(true, ProxyMode::Env))
        .client()
}

fn ensure_rustls_provider() {
    // iroh and reqwest share rustls with ring; ignore Err when another caller installed it first
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn build_client(follow_redirects: bool, proxy_mode: ProxyMode) -> Result<reqwest::Client, String> {
    build_client_with_env(follow_redirects, proxy_mode, |key| std::env::var(key).ok())
}

fn build_client_with_env(
    follow_redirects: bool,
    proxy_mode: ProxyMode,
    env: impl Fn(&str) -> Option<String>,
) -> Result<reqwest::Client, String> {
    ensure_rustls_provider();
    let policy = if follow_redirects {
        Policy::limited(MAX_REDIRECTS)
    } else {
        // API calls carry bearer tokens and must not silently follow redirects
        Policy::none()
    };
    let mut builder = reqwest::Client::builder()
        // disable reqwest's default env matcher so uppercase HTTP_PROXY cannot hijack plain HTTP
        .no_proxy()
        .connect_timeout(CONNECT_TIMEOUT)
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .pool_max_idle_per_host(POOL_MAX_IDLE_PER_HOST)
        .redirect(policy)
        .user_agent(USER_AGENT);
    if proxy_mode == ProxyMode::Env {
        builder = configure_curl_proxies(builder, env);
    }
    builder
        .build()
        .map_err(|error| format!("could not initialize HTTP client: {error}"))
}

/// Apply curl's environment proxy rules: lowercase `http_proxy` only (ignoring
/// CGI `HTTP_PROXY`), `https_proxy`/`HTTPS_PROXY`, `all_proxy`/`ALL_PROXY`, and
/// `no_proxy`/`NO_PROXY`
fn configure_curl_proxies(
    mut builder: reqwest::ClientBuilder,
    env: impl Fn(&str) -> Option<String>,
) -> reqwest::ClientBuilder {
    let read = |key: &str| {
        env(key)
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
    };
    let no_proxy_raw = read("no_proxy").or_else(|| read("NO_PROXY"));
    if no_proxy_raw.as_deref().is_some_and(|raw| raw.trim() == "*") {
        // reqwest's NoProxy `*` only matches hostnames, not IP literals; curl
        // treats exact `*` as bypassing proxies for every host and IP address
        return builder;
    }
    // strip standalone `*` from mixed lists because curl only treats `*` as a
    // wildcard when it is the entire NO_PROXY value
    let no_proxy = no_proxy_raw
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|entry| !entry.is_empty() && *entry != "*")
                .collect::<Vec<_>>()
                .join(",")
        })
        .filter(|cleaned| !cleaned.is_empty())
        .and_then(|value| NoProxy::from_string(&value));

    if let Some(url) = read("http_proxy").map(normalize_proxy_url)
        && let Ok(proxy) = Proxy::http(url)
    {
        builder = builder.proxy(proxy.no_proxy(no_proxy.clone()));
    }
    if let Some(url) = read("https_proxy")
        .or_else(|| read("HTTPS_PROXY"))
        .map(normalize_proxy_url)
        && let Ok(proxy) = Proxy::https(url)
    {
        builder = builder.proxy(proxy.no_proxy(no_proxy.clone()));
    }
    if let Some(url) = read("all_proxy")
        .or_else(|| read("ALL_PROXY"))
        .map(normalize_proxy_url)
        && let Ok(proxy) = Proxy::all(url)
    {
        builder = builder.proxy(proxy.no_proxy(no_proxy));
    }
    builder
}

fn normalize_proxy_url(raw: String) -> String {
    if raw.contains("://") {
        raw
    } else {
        format!("http://{raw}")
    }
}

/// Send an async HTTP request using the shared pooled `reqwest::Client`
pub(crate) async fn send_async(request: &HttpRequest<'_>) -> Result<HttpResponse, String> {
    let owned = own_request(request)?;
    let client = api_client()?;
    execute_request(&client, &owned).await
}

/// Send a blocking HTTP request backed by the shared pooled `reqwest::Client`
pub(crate) fn send(request: &HttpRequest<'_>) -> Result<HttpResponse, String> {
    send_blocking(request, ProxyMode::Env)
}

/// Send a blocking HTTP request directly, bypassing all proxy environment variables
pub(crate) fn send_direct(request: &HttpRequest<'_>) -> Result<HttpResponse, String> {
    send_blocking(request, ProxyMode::Direct)
}

fn send_blocking(request: &HttpRequest<'_>, proxy_mode: ProxyMode) -> Result<HttpResponse, String> {
    let owned = own_request(request)?;
    let bridge = BlockingBridge::get()?;
    bridge.run(async move {
        let client = match proxy_mode {
            ProxyMode::Env => api_client()?,
            ProxyMode::Direct => direct_api_client()?,
        };
        execute_request(&client, &owned).await
    })?
}

fn own_request(request: &HttpRequest<'_>) -> Result<OwnedRequest, String> {
    let json_bytes = request
        .json_body
        .map(serde_json::to_vec)
        .transpose()
        .map_err(|error| format!("could not encode JSON request body: {error}"))?;
    Ok(OwnedRequest {
        method: request.method,
        url: request.url.to_owned(),
        bearer: request.bearer.map(str::to_owned),
        json_bytes,
        timeout: request.timeout,
    })
}

/// Follow redirects on `url` and return the final effective URL
pub(crate) async fn resolve_redirect_url_async(
    url: &str,
    timeout: Duration,
) -> Result<String, DownloadError> {
    let client = redirect_client().map_err(DownloadError::Transport)?;
    let response = tokio::time::timeout(timeout, client.get(url).send())
        .await
        .map_err(|_| DownloadError::Transport(format!("HTTP request to {url} timed out")))?
        .map_err(|error| {
            DownloadError::Transport(format_reqwest_error("HTTP request", &error, None))
        })?;
    let status = response.status();
    if matches!(status.as_u16(), 404 | 410) {
        return Err(DownloadError::NotFound);
    }
    if !status.is_success() {
        return Err(DownloadError::HttpStatus(format!(
            "HTTP {status} for {url}"
        )));
    }
    Ok(response.url().as_str().to_owned())
}

/// Blocking wrapper around [`resolve_redirect_url_async`]
pub(crate) fn resolve_redirect_url(url: &str, timeout: Duration) -> Result<String, DownloadError> {
    let url = url.to_owned();
    let bridge = BlockingBridge::get().map_err(DownloadError::Transport)?;
    bridge
        .run(async move { resolve_redirect_url_async(&url, timeout).await })
        .map_err(DownloadError::Transport)?
}

/// Stream a GET response (following redirects) directly to `dest` on disk
pub(crate) async fn download_to_file_async(
    url: &str,
    dest: &Path,
    max_bytes: u64,
    head_timeout: Duration,
    chunk_timeout: Duration,
) -> Result<u64, DownloadError> {
    let client = redirect_client().map_err(DownloadError::Transport)?;
    let mut response = tokio::time::timeout(head_timeout, client.get(url).send())
        .await
        .map_err(|_| DownloadError::Transport(format!("download {url} timed out")))?
        .map_err(|error| {
            DownloadError::Transport(format_reqwest_error("download", &error, None))
        })?;
    let status = response.status();
    if matches!(status.as_u16(), 404 | 410) {
        return Err(DownloadError::NotFound);
    }
    if !status.is_success() {
        return Err(DownloadError::HttpStatus(format!(
            "HTTP {status} downloading {url}"
        )));
    }
    if let Some(length) = response.content_length()
        && length > max_bytes
    {
        return Err(DownloadError::TooLarge { limit: max_bytes });
    }

    let mut file = tokio::fs::File::create(dest)
        .await
        .map_err(DownloadError::Io)?;
    let result = stream_body_to_file(&mut response, &mut file, url, max_bytes, chunk_timeout).await;
    if result.is_err() {
        drop(file);
        let _ = tokio::fs::remove_file(dest).await;
    }
    result
}

/// Blocking wrapper around [`download_to_file_async`]
pub(crate) fn download_to_file(
    url: &str,
    dest: &Path,
    max_bytes: u64,
    head_timeout: Duration,
    chunk_timeout: Duration,
) -> Result<u64, DownloadError> {
    let url = url.to_owned();
    let dest = dest.to_path_buf();
    let bridge = BlockingBridge::get().map_err(DownloadError::Transport)?;
    bridge
        .run(async move {
            download_to_file_async(&url, &dest, max_bytes, head_timeout, chunk_timeout).await
        })
        .map_err(DownloadError::Transport)?
}

async fn stream_body_to_file(
    response: &mut reqwest::Response,
    file: &mut tokio::fs::File,
    url: &str,
    max_bytes: u64,
    chunk_timeout: Duration,
) -> Result<u64, DownloadError> {
    let mut written = 0_u64;
    while let Some(chunk) = tokio::time::timeout(chunk_timeout, response.chunk())
        .await
        .map_err(|_| DownloadError::Transport(format!("download {url} stalled")))?
        .map_err(|error| {
            DownloadError::Transport(format_reqwest_error("read download", &error, None))
        })?
    {
        let next = written.saturating_add(chunk.len() as u64);
        if next > max_bytes {
            return Err(DownloadError::TooLarge { limit: max_bytes });
        }
        file.write_all(&chunk).await.map_err(DownloadError::Io)?;
        written = next;
    }
    file.flush().await.map_err(DownloadError::Io)?;
    file.sync_all().await.map_err(DownloadError::Io)?;
    Ok(written)
}

async fn execute_request(
    client: &reqwest::Client,
    request: &OwnedRequest,
) -> Result<HttpResponse, String> {
    let bearer = request.bearer.as_deref();
    let method = match request.method {
        HttpMethod::Get => reqwest::Method::GET,
        HttpMethod::Post => reqwest::Method::POST,
    };
    let mut builder = client
        .request(method, &request.url)
        .timeout(request.timeout);

    if let Some(token) = bearer {
        let value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| "invalid Authorization bearer token".to_string())?;
        builder = builder.header(AUTHORIZATION, value);
    }
    if let Some(bytes) = &request.json_bytes {
        builder = builder
            .header(CONTENT_TYPE, "application/json")
            .body(bytes.clone());
    }

    let mut response = builder
        .send()
        .await
        .map_err(|error| format_reqwest_error("HTTP request", &error, bearer))?;
    let status = response.status().as_u16();
    let body = read_bounded_body(&mut response, BODY_LIMIT, bearer).await?;
    Ok(HttpResponse {
        status,
        body: String::from_utf8_lossy(&body).into_owned(),
    })
}

async fn read_bounded_body(
    response: &mut reqwest::Response,
    limit: usize,
    bearer: Option<&str>,
) -> Result<Vec<u8>, String> {
    let initial_capacity = response
        .content_length()
        .and_then(|len| usize::try_from(len).ok())
        .map_or(0, |len| len.min(limit).min(INITIAL_CAPACITY_CAP));
    let mut body = Vec::with_capacity(initial_capacity);

    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| format_reqwest_error("read HTTP response", &error, bearer))?
    {
        let remaining = limit.saturating_sub(body.len());
        if remaining == 0 {
            break;
        }
        let take = remaining.min(chunk.len());
        body.extend_from_slice(&chunk[..take]);
        if body.len() >= limit {
            break;
        }
    }

    Ok(body)
}

fn format_reqwest_error(context: &str, error: &reqwest::Error, bearer: Option<&str>) -> String {
    if error.is_timeout() {
        return redact_bearer(format!("{context} timed out"), bearer);
    }
    let mut message = format!("{context}: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        let _ = write!(message, ": {cause}");
        source = cause.source();
    }
    let redacted = redact_bearer(message, bearer);
    redacted.chars().take(512).collect()
}

fn redact_bearer(message: String, bearer: Option<&str>) -> String {
    match bearer.filter(|token| !token.is_empty()) {
        Some(token) => message.replace(token, "[redacted]"),
        None => message,
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    use serde_json::{Value, json};

    use super::{
        BODY_LIMIT, HttpMethod, HttpRequest, format_reqwest_error, redact_bearer, send, send_async,
    };

    #[tokio::test]
    async fn post_json_sends_bearer_and_returns_non_2xx_body() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            verify_post_request(stream);
        });

        let body = json!({"title": "test \"quoted\"", "message": "line one\nline two"});
        let url = format!("http://{address}/notify?source=unit");
        let response = send_async(&HttpRequest {
            method: HttpMethod::Post,
            url: &url,
            bearer: Some("unit-test-token"),
            json_body: Some(&body),
            timeout: Duration::from_secs(5),
        })
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(response.status, 418);
        assert_eq!(response.body, "teapot");
    }

    #[test]
    fn blocking_get_round_trip_works_outside_tokio() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(&stream);
            let mut request_line = String::new();
            reader.read_line(&mut request_line).unwrap();
            assert_eq!(request_line.trim_end(), "GET /health HTTP/1.1");
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .unwrap();
        });

        let url = format!("http://{address}/health");
        let response = send(&HttpRequest {
            method: HttpMethod::Get,
            url: &url,
            bearer: None,
            json_body: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();

        server.join().unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, "ok");
    }

    #[tokio::test]
    async fn blocking_send_also_works_when_called_from_an_async_task() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            stream
                .write_all(
                    b"HTTP/1.1 201 Created\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndone",
                )
                .unwrap();
        });

        let url = format!("http://{address}/sync-in-async");
        let response = send(&HttpRequest {
            method: HttpMethod::Get,
            url: &url,
            bearer: None,
            json_body: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();

        server.join().unwrap();
        assert_eq!(response.status, 201);
        assert_eq!(response.body, "done");
    }

    #[tokio::test]
    async fn response_body_is_capped_at_one_mib() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let oversize = BODY_LIMIT + 64 * 1024;
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {oversize}\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(header.as_bytes());
            let chunk = vec![b'a'; 16 * 1024];
            let mut remaining = oversize;
            while remaining > 0 {
                let n = remaining.min(chunk.len());
                if stream.write_all(&chunk[..n]).is_err() {
                    break;
                }
                remaining -= n;
            }
        });

        let url = format!("http://{address}/big");
        let response = send_async(&HttpRequest {
            method: HttpMethod::Get,
            url: &url,
            bearer: None,
            json_body: None,
            timeout: Duration::from_secs(5),
        })
        .await
        .unwrap();

        let _ = server.join();
        assert_eq!(response.status, 200);
        assert_eq!(response.body.len(), BODY_LIMIT);
    }

    #[tokio::test]
    async fn request_timeout_cuts_off_stalled_server() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            thread::sleep(Duration::from_secs(2));
        });

        let started = Instant::now();
        let url = format!("http://{address}/slow");
        let error = send_async(&HttpRequest {
            method: HttpMethod::Get,
            url: &url,
            bearer: Some("secret-token-value"),
            json_body: None,
            timeout: Duration::from_millis(150),
        })
        .await
        .unwrap_err();

        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(error.contains("timed out"), "{error}");
        assert!(!error.contains("secret-token-value"), "{error}");
        drop(server);
    }

    #[tokio::test]
    async fn bearer_is_redacted_in_errors_and_invalid_header_values_rejected() {
        let closed = closed_addr();
        let token = "super-secret-token-12345";
        assert_eq!(
            redact_bearer(format!("request failed with {token} in URL"), Some(token)),
            "request failed with [redacted] in URL"
        );

        let url = format!("http://{closed}/path?leak={token}");
        let error = send_async(&HttpRequest {
            method: HttpMethod::Get,
            url: &url,
            bearer: Some(token),
            json_body: None,
            timeout: Duration::from_secs(2),
        })
        .await
        .unwrap_err();
        assert!(!error.contains(token), "{error}");

        let invalid_url = format!("http://{closed}/");
        let invalid = send_async(&HttpRequest {
            method: HttpMethod::Get,
            url: &invalid_url,
            bearer: Some("bad\r\ntoken"),
            json_body: None,
            timeout: Duration::from_secs(2),
        })
        .await
        .unwrap_err();
        assert!(!invalid.contains("bad\r\ntoken"), "{invalid}");
        assert!(invalid.contains("invalid Authorization"), "{invalid}");
    }

    #[tokio::test]
    async fn api_client_does_not_follow_redirects() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&accepts);
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            seen.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            stream
                .write_all(
                    b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/elsewhere\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .unwrap();
        });

        let url = format!("http://{address}/redirect");
        let response = send_async(&HttpRequest {
            method: HttpMethod::Get,
            url: &url,
            bearer: Some("never-forward-me"),
            json_body: None,
            timeout: Duration::from_secs(5),
        })
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(response.status, 302);
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn format_reqwest_error_redacts_token_when_present() {
        let closed = closed_addr();
        let client = super::build_client(false, super::ProxyMode::Direct).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let err = rt
            .block_on(client.get(format!("http://{closed}/tok_secret_99")).send())
            .unwrap_err();
        let formatted = format_reqwest_error("HTTP request", &err, Some("tok_secret_99"));
        assert!(!formatted.contains("tok_secret_99"), "{formatted}");
        assert!(formatted.contains("[redacted]"), "{formatted}");
    }

    #[tokio::test]
    async fn env_proxy_ignores_uppercase_http_proxy_and_honors_lowercase_and_no_proxy() {
        let origin_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin_addr = origin_listener.local_addr().unwrap();
        let origin_hits = Arc::new(AtomicUsize::new(0));
        let origin_hits_srv = Arc::clone(&origin_hits);
        let origin_server = thread::spawn(move || {
            for _ in 0..4 {
                let (mut stream, _) = origin_listener.accept().unwrap();
                origin_hits_srv.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\norigin",
                    )
                    .unwrap();
            }
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let proxy_hits = Arc::new(AtomicUsize::new(0));
        let proxy_hits_srv = Arc::clone(&proxy_hits);
        let proxy_server = thread::spawn(move || {
            for _ in 0..3 {
                let (mut stream, _) = proxy_listener.accept().unwrap();
                proxy_hits_srv.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nproxy",
                    )
                    .unwrap();
            }
        });

        let proxy_url = format!("http://{proxy_addr}");
        let origin_url = format!("http://{origin_addr}/check");
        let make_req = |url: &str| super::OwnedRequest {
            method: HttpMethod::Get,
            url: url.to_owned(),
            bearer: Some("bearer-secret".into()),
            json_bytes: None,
            timeout: Duration::from_secs(5),
        };

        // uppercase HTTP_PROXY must be ignored for plain HTTP (matches curl)
        let upper_client =
            super::build_client_with_env(false, super::ProxyMode::Env, |key| match key {
                "HTTP_PROXY" => Some(proxy_url.clone()),
                _ => None,
            })
            .unwrap();
        let res = super::execute_request(&upper_client, &make_req(&origin_url))
            .await
            .unwrap();
        assert_eq!(res.body, "origin");

        // Direct mode ignores even lowercase http_proxy and ALL_PROXY
        let direct_client =
            super::build_client_with_env(false, super::ProxyMode::Direct, |key| match key {
                "http_proxy" | "ALL_PROXY" => Some(proxy_url.clone()),
                _ => None,
            })
            .unwrap();
        let res = super::execute_request(&direct_client, &make_req(&origin_url))
            .await
            .unwrap();
        assert_eq!(res.body, "origin");

        // lowercase http_proxy with matching no_proxy bypasses the proxy
        let no_proxy_client =
            super::build_client_with_env(false, super::ProxyMode::Env, |key| match key {
                "http_proxy" => Some(proxy_url.clone()),
                "no_proxy" => Some("127.0.0.1".into()),
                _ => None,
            })
            .unwrap();
        let res = super::execute_request(&no_proxy_client, &make_req(&origin_url))
            .await
            .unwrap();
        assert_eq!(res.body, "origin");

        // NO_PROXY=* must bypass proxies for IPv4/IPv6 literals as well as hostnames
        let wildcard_no_proxy_client =
            super::build_client_with_env(false, super::ProxyMode::Env, |key| match key {
                "http_proxy" => Some(proxy_url.clone()),
                "NO_PROXY" => Some("*".into()),
                _ => None,
            })
            .unwrap();
        let res = super::execute_request(&wildcard_no_proxy_client, &make_req(&origin_url))
            .await
            .unwrap();
        assert_eq!(res.body, "origin");

        // NO_PROXY=*,localhost must not disable proxies for unmatched IPs or hostnames
        let list_wildcard_client =
            super::build_client_with_env(false, super::ProxyMode::Env, |key| match key {
                "http_proxy" => Some(proxy_url.clone()),
                "NO_PROXY" => Some("*,localhost".into()),
                _ => None,
            })
            .unwrap();
        let res = super::execute_request(&list_wildcard_client, &make_req(&origin_url))
            .await
            .unwrap();
        assert_eq!(res.body, "proxy");
        let res = super::execute_request(
            &list_wildcard_client,
            &make_req("http://example.test/check"),
        )
        .await
        .unwrap();
        assert_eq!(res.body, "proxy");

        // lowercase http_proxy without no_proxy routes through the proxy
        let lower_client =
            super::build_client_with_env(false, super::ProxyMode::Env, |key| match key {
                "http_proxy" => Some(proxy_url.clone()),
                _ => None,
            })
            .unwrap();
        let res = super::execute_request(&lower_client, &make_req(&origin_url))
            .await
            .unwrap();
        assert_eq!(res.body, "proxy");

        origin_server.join().unwrap();
        proxy_server.join().unwrap();
        assert_eq!(origin_hits.load(Ordering::SeqCst), 4);
        assert_eq!(proxy_hits.load(Ordering::SeqCst), 3);
    }

    fn closed_addr() -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    }

    fn verify_post_request(stream: TcpStream) {
        let mut reader = BufReader::new(stream);
        let mut request_line = String::new();
        reader.read_line(&mut request_line).unwrap();
        assert_eq!(request_line.trim_end(), "POST /notify?source=unit HTTP/1.1");

        let mut authorization = None;
        let mut content_type = None;
        let mut content_length = 0;
        loop {
            let mut header = String::new();
            reader.read_line(&mut header).unwrap();
            if header == "\r\n" {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                if name.eq_ignore_ascii_case("authorization") {
                    authorization = Some(value.trim().to_string());
                }
                if name.eq_ignore_ascii_case("content-type") {
                    content_type = Some(value.trim().to_string());
                }
                if name.eq_ignore_ascii_case("content-length") {
                    content_length = value.trim().parse::<usize>().unwrap();
                }
            }
        }
        assert_eq!(authorization.as_deref(), Some("Bearer unit-test-token"));
        assert_eq!(content_type.as_deref(), Some("application/json"));

        let mut request_body = vec![0; content_length];
        reader.read_exact(&mut request_body).unwrap();
        let request_body: Value = serde_json::from_slice(&request_body).unwrap();
        assert_eq!(request_body["title"], "test \"quoted\"");
        assert_eq!(request_body["message"], "line one\nline two");

        let stream = reader.get_mut();
        stream
            .write_all(
                b"HTTP/1.1 418 I'm a teapot\r\nContent-Length: 6\r\nConnection: close\r\n\r\nteapot",
            )
            .unwrap();
    }
}
