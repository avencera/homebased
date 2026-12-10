//! A proxy in front of a daemon that answers `daemon_busy` for chosen requests
//!
//! It listens on a Unix socket, in front of a daemon's own socket for the CLI,
//! or on TCP, in front of a Fleet peer. A request to a path with a fault queued
//! gets a 503 `daemon_busy` either before the daemon sees it, as when the call
//! timed out before it ran, or after the daemon handled it, as when the call
//! finished after the caller stopped waiting. Every other request passes
//! through. The proxy records each request body by path, so a test can check
//! that every attempt asked for the same thing

// each test binary that includes this uses only part of it
#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use homebased::error::AppError;
use serde_json::Value;

/// When the proxy answers `daemon_busy`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Busy {
    /// Without passing the request on, so the daemon never saw it
    Before,
    /// After the daemon handled the request, in place of its answer
    After,
}

/// Faults still queued for one path
#[derive(Debug, Default)]
struct Faults {
    queued: VecDeque<Busy>,
    always: Option<Busy>,
}

impl Faults {
    fn next(&mut self) -> Option<Busy> {
        self.queued.pop_front().or(self.always)
    }
}

#[derive(Default)]
struct Shared {
    faults: Mutex<HashMap<String, Faults>>,
    bodies: Mutex<Vec<(String, Vec<u8>)>>,
}

/// Where the proxy sends requests on
#[derive(Clone)]
enum Upstream {
    Unix(PathBuf),
    Tcp(String),
}

trait Stream: Read + Write + Send {}
impl Stream for UnixStream {}
impl Stream for TcpStream {}

impl Upstream {
    fn connect(&self) -> Option<Box<dyn Stream>> {
        match self {
            Self::Unix(path) => UnixStream::connect(path)
                .ok()
                .map(|stream| Box::new(stream) as Box<dyn Stream>),
            Self::Tcp(address) => TcpStream::connect(address)
                .ok()
                .map(|stream| Box::new(stream) as Box<dyn Stream>),
        }
    }

    fn host(&self) -> &str {
        match self {
            Self::Unix(_) => "localhost",
            Self::Tcp(address) => address,
        }
    }
}

/// A running proxy, stopped on drop
pub struct BusyProxy {
    shared: Arc<Shared>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    tcp_address: Option<String>,
}

impl BusyProxy {
    /// Listen on the Unix socket `listen` in front of the daemon socket `upstream`
    pub fn unix(listen: &Path, upstream: &Path) -> Self {
        let listener = UnixListener::bind(listen).unwrap();
        listener.set_nonblocking(true).unwrap();
        Self::serve(
            move || listener.accept().map(|(stream, _)| stream),
            Upstream::Unix(upstream.to_owned()),
            None,
        )
    }

    /// Listen on a free local TCP port in front of the HTTP address `upstream`
    pub fn tcp(upstream: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap().to_string();
        Self::serve(
            move || listener.accept().map(|(stream, _)| stream),
            Upstream::Tcp(upstream.to_owned()),
            Some(address),
        )
    }

    fn serve<S>(
        mut accept: impl FnMut() -> std::io::Result<S> + Send + 'static,
        upstream: Upstream,
        tcp_address: Option<String>,
    ) -> Self
    where
        S: Stream + Blocking + 'static,
    {
        let shared = Arc::new(Shared::default());
        let stop = Arc::new(AtomicBool::new(false));
        let thread_shared = shared.clone();
        let thread_stop = stop.clone();
        let thread = thread::spawn(move || {
            while !thread_stop.load(Ordering::Relaxed) {
                match accept() {
                    Ok(stream) => {
                        stream.blocking();
                        let shared = thread_shared.clone();
                        let upstream = upstream.clone();
                        thread::spawn(move || handle(stream, &upstream, &shared));
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            shared,
            stop,
            thread: Some(thread),
            tcp_address,
        }
    }

    /// The `http://` address of a TCP proxy
    pub fn address(&self) -> String {
        format!("http://{}", self.tcp_address.as_ref().unwrap())
    }

    /// Answer the next requests to `path` busy, one fault each, in order
    pub fn busy(&self, path: &str, faults: &[Busy]) {
        let mut all = self.shared.faults.lock().unwrap();
        all.entry(path.to_owned())
            .or_default()
            .queued
            .extend(faults.iter().copied());
    }

    /// Answer every request to `path` busy until [`Self::clear`]
    pub fn always_busy(&self, path: &str, busy: Busy) {
        let mut all = self.shared.faults.lock().unwrap();
        all.entry(path.to_owned()).or_default().always = Some(busy);
    }

    /// Pass every request to `path` through again
    pub fn clear(&self, path: &str) {
        self.shared.faults.lock().unwrap().remove(path);
    }

    /// JSON bodies of the requests to `path`, in the order they came
    pub fn bodies(&self, path: &str) -> Vec<Value> {
        self.shared
            .bodies
            .lock()
            .unwrap()
            .iter()
            .filter(|(seen, _)| seen == path)
            .filter_map(|(_, body)| serde_json::from_slice(body).ok())
            .collect()
    }
}

impl Drop for BusyProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A socket the accept loop hands to a handler thread in blocking mode
trait Blocking {
    fn blocking(&self);
}

impl Blocking for UnixStream {
    fn blocking(&self) {
        self.set_nonblocking(false).unwrap();
    }
}

impl Blocking for TcpStream {
    fn blocking(&self) {
        self.set_nonblocking(false).unwrap();
    }
}

/// Answer one request, then close, so a pooled client opens a new
/// connection for the next one
fn handle(mut client: impl Stream, upstream: &Upstream, shared: &Shared) {
    let Some((request, path, header_end)) = read_request(&mut client) else {
        return;
    };
    let body = request[header_end + 4..].to_vec();
    shared.bodies.lock().unwrap().push((path.clone(), body));
    let fault = shared
        .faults
        .lock()
        .unwrap()
        .get_mut(&path)
        .and_then(Faults::next);
    if fault == Some(Busy::Before) {
        let _ = client.write_all(&busy_response());
        return;
    }
    let Some(response) = forward(&request, header_end, upstream) else {
        return;
    };
    let response = if fault == Some(Busy::After) {
        busy_response()
    } else {
        response
    };
    let _ = client.write_all(&response);
}

/// Pass `request` on as the only request of a new connection, and return
/// the whole answer
fn forward(request: &[u8], header_end: usize, upstream: &Upstream) -> Option<Vec<u8>> {
    let header = String::from_utf8_lossy(&request[..header_end]);
    let header = header
        .lines()
        .filter(|line| {
            let line = line.to_ascii_lowercase();
            !line.starts_with("host:") && !line.starts_with("connection:")
        })
        .collect::<Vec<_>>()
        .join("\r\n");
    let outgoing = format!(
        "{header}\r\nHost: {}\r\nConnection: close\r\n\r\n",
        upstream.host()
    );
    let mut stream = upstream.connect()?;
    stream.write_all(outgoing.as_bytes()).ok()?;
    stream.write_all(&request[header_end + 4..]).ok()?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).ok()?;
    Some(response)
}

fn busy_response() -> Vec<u8> {
    let body = AppError::DaemonBusy.to_json().to_string();
    format!(
        "HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// One whole request: its bytes, path, and where its header ends
fn read_request(stream: &mut impl Read) -> Option<(Vec<u8>, String, usize)> {
    let mut request = Vec::new();
    let mut chunk = [0; 4096];
    let header_end = loop {
        let count = stream.read(&mut chunk).ok()?;
        if count == 0 {
            return None;
        }
        request.extend_from_slice(&chunk[..count]);
        if let Some(index) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            break index;
        }
    };
    let header = std::str::from_utf8(&request[..header_end]).ok()?;
    let path = header
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .split('?')
        .next()?
        .to_owned();
    let content_length = header
        .lines()
        .find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .and_then(|value| value.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let request_end = header_end + 4 + content_length;
    while request.len() < request_end {
        let count = stream.read(&mut chunk).ok()?;
        if count == 0 {
            return None;
        }
        request.extend_from_slice(&chunk[..count]);
    }
    request.truncate(request_end);
    Some((request, path, header_end))
}
