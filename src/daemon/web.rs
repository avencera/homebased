//! Optional TCP listener: dashboard assets, the read-only API, and, when the
//! fleet is enabled, the `/v1/cluster/*` routes
//!
//! Off unless `--web-listen` / `HOMEBASED_WEB_LISTEN` is a host:port. A TCP port
//! is reachable from web pages. Task submit, job submit, and resource
//! registration stay on the Unix socket and require [`SocketCaller`]. With fleet
//! enabled, `/v1/cluster/*` accepts task executions, queue requests, and job
//! events from peers within the trusted LAN/tailnet or authenticated iroh link,
//! requiring non-browser JSON on mutating TCP routes. Task cancel and the queue
//! controls that move, cancel, or release accepted jobs require same-origin JSON

use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;

use axum::extract::{FromRequestParts, Request};
use axum::http::request::Parts;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use rust_embed::RustEmbed;
use tokio::net::TcpListener;
use tracing::warn;

use crate::daemon::AppState;
use crate::daemon::fleet_link::{Grant, LinkPeer};
use crate::daemon::{api, cluster};
use crate::domain::API_VERSION;
use crate::error::AppError;
use crate::files::{HostPolicy, host_guard};
use crate::machine::MachineId;
use serde_json::json;

/// Authenticated trust boundary of an incoming daemon HTTP request
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Caller {
    /// Local user connected over the mode-0600 Unix domain socket
    LocalSocket,
    /// Client connected over the TCP listener (browser or plain LAN HTTP peer)
    Browser,
    /// Authenticated Fleet peer connected over the iroh Fleet link
    FleetPeer(iroh::EndpointId),
    /// Authenticated temporary pool member connected over the iroh Fleet link
    PoolMember {
        /// Authenticated iroh endpoint ID of the temporary machine
        endpoint: iroh::EndpointId,
        /// Machine UUID bound to this pool member
        machine: MachineId,
    },
}

impl Caller {
    fn from_link_peer(peer: LinkPeer) -> Option<Self> {
        match peer.grant {
            Some(Grant::Peer) => Some(Self::FleetPeer(peer.endpoint)),
            Some(Grant::PoolMember { machine }) => Some(Self::PoolMember {
                endpoint: peer.endpoint,
                machine,
            }),
            None => None,
        }
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Caller {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        if let Some(caller) = parts.extensions.get::<Self>().copied() {
            return Ok(caller);
        }
        if let Some(peer) = parts.extensions.get::<LinkPeer>().copied()
            && let Some(caller) = Self::from_link_peer(peer)
        {
            return Ok(caller);
        }
        Err(AppError::Permission {
            message: "request caller trust boundary is missing".into(),
        })
    }
}

/// Extractor that admits only local Unix socket callers
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SocketCaller;

impl<S: Send + Sync> FromRequestParts<S> for SocketCaller {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Caller::from_request_parts(parts, state).await? {
            Caller::LocalSocket => Ok(Self),
            _ => Err(AppError::Permission {
                message: "route requires local Unix socket access".into(),
            }),
        }
    }
}

/// Extractor for control routes reachable by local socket, dashboard, or Fleet peer,
/// never by a restricted temporary pool member
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlCaller(pub Caller);

impl<S: Send + Sync> FromRequestParts<S> for ControlCaller {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let caller = Caller::from_request_parts(parts, state).await?;
        match caller {
            Caller::LocalSocket | Caller::Browser | Caller::FleetPeer(_) => Ok(Self(caller)),
            Caller::PoolMember { .. } => Err(AppError::Permission {
                message: "pool members cannot call control routes".into(),
            }),
        }
    }
}

/// Extractor for Fleet cluster routes reachable by Fleet peers, LAN HTTP peers,
/// or local socket callers, never by a restricted temporary pool member
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterCaller(pub Caller);

impl<S: Send + Sync> FromRequestParts<S> for ClusterCaller {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let caller = Caller::from_request_parts(parts, state).await?;
        match caller {
            Caller::LocalSocket | Caller::Browser | Caller::FleetPeer(_) => Ok(Self(caller)),
            Caller::PoolMember { .. } => Err(AppError::Permission {
                message: "pool members cannot call general cluster routes".into(),
            }),
        }
    }
}

/// Extractor that admits only an authenticated temporary pool member over the Fleet link
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolMemberCaller {
    /// Authenticated iroh endpoint ID of the temporary machine
    pub endpoint: iroh::EndpointId,
    /// Machine UUID bound to this pool member
    pub machine: MachineId,
}

impl PoolMemberCaller {
    /// Refuse unless this pool member owns `machine`
    pub fn require_machine(&self, machine: MachineId) -> Result<(), AppError> {
        if self.machine == machine {
            return Ok(());
        }
        Err(AppError::Permission {
            message: format!(
                "link peer {} may only reach its own work",
                self.endpoint.fmt_short()
            ),
        })
    }
}

impl<S: Send + Sync> FromRequestParts<S> for PoolMemberCaller {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Caller::from_request_parts(parts, state).await? {
            Caller::PoolMember { endpoint, machine } => Ok(Self { endpoint, machine }),
            _ => Err(AppError::Permission {
                message: "route requires an authenticated pool member".into(),
            }),
        }
    }
}

/// Whether `headers` carries a `Content-Type` whose media type is `application/json`
pub(super) fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
        })
}

/// Usual dashboard port when an operator opts in
pub const DEFAULT_PORT: u16 = 7677;

/// Where the dashboard listens
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WebListen {
    /// No TCP listener
    #[default]
    Off,
    /// Bind this address. Port `0` picks a free port
    Addr(SocketAddr),
}

impl FromStr for WebListen {
    type Err = AppError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed.eq_ignore_ascii_case("off") {
            return Ok(Self::Off);
        }
        trimmed
            .parse::<SocketAddr>()
            .map(Self::Addr)
            .map_err(|_| AppError::Usage {
                message: format!("invalid --web-listen {s:?}: expected `off` or host:port"),
            })
    }
}

impl fmt::Display for WebListen {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Off => f.write_str("off"),
            Self::Addr(addr) => addr.fmt(f),
        }
    }
}

/// Bind the dashboard listener. A failure is logged and swallowed: the
/// supervisor must keep running when the port is busy
pub async fn bind(listen: WebListen) -> Option<TcpListener> {
    let WebListen::Addr(addr) = listen else {
        return None;
    };
    match TcpListener::bind(addr).await {
        Ok(listener) => Some(listener),
        Err(err) => {
            warn!(%addr, "dashboard bind failed, continuing without web UI: {err}");
            None
        }
    }
}

/// Base URL for a bound address
#[must_use]
pub fn url_for(addr: SocketAddr) -> String {
    format!("http://{addr}")
}

/// Read API, guarded task, queue, and compaction controls, and the embedded single-page app
pub fn router(state: AppState, bind: SocketAddr) -> Router {
    let policy = HostPolicy { bind };
    let routes = match state.fleet.handle() {
        Some(fleet) => api::read_routes().merge(cluster::routes(fleet.clone())),
        None => api::read_routes(),
    };
    routes
        .merge(super::fleet_api::sync_routes())
        .merge(
            api::control_routes()
                .merge(super::queue_api::control_routes())
                .merge(super::context_threads::control_routes())
                .route_layer(middleware::from_fn(browser_write_guard)),
        )
        .fallback(asset)
        .layer(middleware::from_fn(inject_web_caller))
        .layer(middleware::from_fn(move |request: Request, next: Next| {
            let policy = policy.clone();
            async move { host_guard(policy, request, next).await }
        }))
        .with_state(state)
}

/// Tag each request entering the TCP or FleetLink peer router with its [`Caller`]
async fn inject_web_caller(mut request: Request, next: Next) -> Response {
    let caller = match request.extensions().get::<LinkPeer>().copied() {
        Some(peer) => Caller::from_link_peer(peer),
        None => Some(Caller::Browser),
    };
    if let Some(caller) = caller {
        request.extensions_mut().insert(caller);
    }
    next.run(request).await
}

fn is_safe_method(method: &Method) -> bool {
    matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
}

fn forbidden_json(message: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "api_version": API_VERSION,
            "error": {
                "code": "permission",
                "message": message,
                "retryable": false,
                "input": {}
            }
        })),
    )
        .into_response()
}

/// Reject browser writes from another origin; non-browser JSON clients have no Origin.
/// Safe read methods (`GET`, `HEAD`, `OPTIONS`) pass through unchanged.
pub(super) async fn browser_write_guard(request: Request, next: Next) -> Response {
    if is_safe_method(request.method()) {
        return next.run(request).await;
    }
    let headers = request.headers();
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok());
    let origin = headers.get(header::ORIGIN);
    let fetch_site = headers.get("sec-fetch-site");
    // an HTTPS proxy in front, such as Tailscale Serve, keeps the Host it answered on, so the
    // page's https origin names the same authority as a direct http one
    let same_origin = |origin: &str| {
        host.is_some_and(|host| {
            ["http://", "https://"]
                .iter()
                .any(|scheme| origin.strip_prefix(scheme) == Some(host))
        })
    };
    let fetch_site_ok = fetch_site.is_none_or(|value| {
        value.to_str().is_ok_and(|site| {
            site.eq_ignore_ascii_case("same-origin") || site.eq_ignore_ascii_case("none")
        })
    });
    let allowed = fetch_site_ok
        && origin.is_none_or(|origin| origin.to_str().is_ok_and(same_origin))
        && is_json_content_type(headers);
    if allowed {
        return next.run(request).await;
    }
    forbidden_json("write requires same-origin JSON")
}

/// Reject browser requests and non-JSON payloads on mutating `/v1/cluster/*` routes.
/// Safe read methods pass through unchanged; authenticated FleetLink peers still require
/// JSON content type, and TCP requests must carry neither `Origin` nor `Sec-Fetch-Site`.
pub(super) async fn cluster_write_guard(request: Request, next: Next) -> Response {
    if is_safe_method(request.method()) {
        return next.run(request).await;
    }
    let headers = request.headers();
    let authenticated_peer = matches!(
        request.extensions().get::<Caller>(),
        Some(Caller::FleetPeer(_))
    );
    let allowed = if authenticated_peer {
        is_json_content_type(headers)
    } else {
        headers.get(header::ORIGIN).is_none()
            && headers.get("sec-fetch-site").is_none()
            && is_json_content_type(headers)
    };
    if allowed {
        return next.run(request).await;
    }
    forbidden_json("cluster write requires non-browser JSON")
}

/// Output of `npm run build` in `web/`. Empty until the dashboard is built;
/// `build.rs` creates the directory so the crate always compiles
#[derive(RustEmbed)]
#[folder = "web/build/"]
struct Assets;

const INDEX: &str = "index.html";

/// SvelteKit writes fingerprinted files here, so they can be cached forever
const IMMUTABLE_PREFIX: &str = "_app/immutable/";

async fn asset(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    if path.starts_with("v1/") {
        return api_not_found();
    }
    let path = if path.is_empty() { INDEX } else { path };
    if let Some(file) = Assets::get(path) {
        return file_response(path, &file);
    }
    // client-side routes such as /tasks/<id> resolve to the app shell
    match Assets::get(INDEX) {
        Some(index) => file_response(INDEX, &index),
        None => not_built(),
    }
}

fn file_response(path: &str, file: &rust_embed::EmbeddedFile) -> Response {
    let cache = if path.starts_with(IMMUTABLE_PREFIX) {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    (
        [
            (header::CONTENT_TYPE, file.metadata.mimetype().to_string()),
            (header::CACHE_CONTROL, cache.to_string()),
        ],
        file.data.to_vec(),
    )
        .into_response()
}

fn api_not_found() -> Response {
    // same envelope shape as `AppError::to_json`, for a route that has no error variant
    let body = json!({
        "api_version": API_VERSION,
        "error": {
            "code": "not_found",
            "message": "no such route",
            "retryable": false,
            "input": {},
        }
    });
    (StatusCode::NOT_FOUND, Json(body)).into_response()
}

fn not_built() -> Response {
    const BODY: &str = "<!doctype html><meta charset=utf-8><title>homebased</title>\
        <body style=\"font-family:system-ui;margin:3rem\">\
        <h1>homebased dashboard is not built</h1>\
        <p>Run <code>just web-build</code>, rebuild the binary, then \
        <code>homebased daemon restart</code>.</p>\
        <p>The read-only API is still available under <code>/v1/</code>.</p>";
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        BODY,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::{DEFAULT_PORT, WebListen, bind};
    use crate::error::AppError;
    use std::net::{Ipv4Addr, SocketAddr};

    #[test]
    fn parses_off_and_addresses() {
        assert_eq!("off".parse::<WebListen>().unwrap(), WebListen::Off);
        assert_eq!(" OFF ".parse::<WebListen>().unwrap(), WebListen::Off);
        assert_eq!(
            "127.0.0.1:0".parse::<WebListen>().unwrap(),
            WebListen::Addr("127.0.0.1:0".parse().unwrap())
        );
        assert_eq!(
            "[::1]:7677".parse::<WebListen>().unwrap(),
            WebListen::Addr("[::1]:7677".parse().unwrap())
        );
    }

    #[test]
    fn rejects_garbage_as_usage() {
        let err = "localhost".parse::<WebListen>().unwrap_err();
        assert!(matches!(err, AppError::Usage { .. }), "{err:?}");
        let err = "7677".parse::<WebListen>().unwrap_err();
        assert!(matches!(err, AppError::Usage { .. }), "{err:?}");
    }

    #[test]
    fn default_is_off_and_round_trips() {
        let listen = WebListen::default();
        assert_eq!(listen, WebListen::Off);
        assert_eq!(listen.to_string(), "off");
        assert_eq!(listen.to_string().parse::<WebListen>().unwrap(), listen);
        let loopback = WebListen::Addr(SocketAddr::from((Ipv4Addr::LOCALHOST, DEFAULT_PORT)));
        assert_eq!(loopback.to_string(), "127.0.0.1:7677");
        assert_eq!(loopback.to_string().parse::<WebListen>().unwrap(), loopback);
    }

    #[tokio::test]
    async fn off_does_not_bind() {
        assert!(bind(WebListen::Off).await.is_none());
    }

    #[tokio::test]
    async fn caller_extractors_enforce_trust_boundaries() {
        use axum::body::Body;
        use axum::extract::FromRequestParts;
        use axum::http::Request as HttpRequest;

        use super::{Caller, ClusterCaller, ControlCaller, PoolMemberCaller, SocketCaller};
        use crate::daemon::fleet_link::{Grant, LinkPeer};
        use crate::machine::MachineId;

        let peer_id = iroh::SecretKey::generate().public();
        let member_id = iroh::SecretKey::generate().public();
        let member_machine = MachineId::new();
        let other_machine = MachineId::new();

        let make_parts = |caller: Option<Caller>, link_peer: Option<LinkPeer>| {
            let mut req = HttpRequest::builder()
                .uri("/v1/test")
                .body(Body::empty())
                .unwrap();
            if let Some(caller) = caller {
                req.extensions_mut().insert(caller);
            }
            if let Some(link_peer) = link_peer {
                req.extensions_mut().insert(link_peer);
            }
            req.into_parts().0
        };

        // missing caller fails closed
        let mut missing = make_parts(None, None);
        assert!(Caller::from_request_parts(&mut missing, &()).await.is_err());

        // SocketCaller admits only LocalSocket
        let mut local = make_parts(Some(Caller::LocalSocket), None);
        assert!(
            SocketCaller::from_request_parts(&mut local, &())
                .await
                .is_ok()
        );
        for denied in [
            Caller::Browser,
            Caller::FleetPeer(peer_id),
            Caller::PoolMember {
                endpoint: member_id,
                machine: member_machine,
            },
        ] {
            let mut parts = make_parts(Some(denied), None);
            assert!(
                SocketCaller::from_request_parts(&mut parts, &())
                    .await
                    .is_err(),
                "{denied:?} must not satisfy SocketCaller"
            );
        }

        // ControlCaller and ClusterCaller reject PoolMember
        let mut pool_parts = make_parts(
            None,
            Some(LinkPeer {
                endpoint: member_id,
                grant: Some(Grant::PoolMember {
                    machine: member_machine,
                }),
            }),
        );
        assert!(
            ControlCaller::from_request_parts(&mut pool_parts, &())
                .await
                .is_err()
        );
        assert!(
            ClusterCaller::from_request_parts(&mut pool_parts, &())
                .await
                .is_err()
        );

        // PoolMemberCaller admits only PoolMember and enforces machine ownership
        let member = PoolMemberCaller::from_request_parts(&mut pool_parts, &())
            .await
            .unwrap();
        assert!(member.require_machine(member_machine).is_ok());
        assert!(member.require_machine(other_machine).is_err());

        let mut peer_parts = make_parts(
            None,
            Some(LinkPeer {
                endpoint: peer_id,
                grant: Some(Grant::Peer),
            }),
        );
        assert!(
            PoolMemberCaller::from_request_parts(&mut peer_parts, &())
                .await
                .is_err()
        );
        assert_eq!(
            ClusterCaller::from_request_parts(&mut peer_parts, &())
                .await
                .unwrap()
                .0,
            Caller::FleetPeer(peer_id)
        );
    }

    #[tokio::test]
    async fn cluster_write_guard_blocks_browser_headers_and_text_plain_on_tcp() {
        use axum::Router;
        use axum::body::Body;
        use axum::http::{Request as HttpRequest, StatusCode};
        use axum::middleware;
        use axum::routing::post;
        use tower_service::Service;

        use super::{Caller, cluster_write_guard};

        let mut app = Router::new()
            .route("/v1/cluster/queue", post(|| async { StatusCode::OK }))
            .route_layer(middleware::from_fn(cluster_write_guard));

        let send = |app: &mut Router, req: HttpRequest<Body>| {
            let fut = app.call(req);
            async move { fut.await.unwrap().status() }
        };

        // text/plain CORS simple POST is rejected on TCP
        let text_plain = HttpRequest::builder()
            .method("POST")
            .uri("/v1/cluster/queue")
            .header("host", "127.0.0.1:7677")
            .header("content-type", "text/plain")
            .body(Body::from("{}"))
            .unwrap();
        assert_eq!(send(&mut app, text_plain).await, StatusCode::FORBIDDEN);

        // any Origin header is rejected on cluster writes over TCP
        let with_origin = HttpRequest::builder()
            .method("POST")
            .uri("/v1/cluster/queue")
            .header("host", "127.0.0.1:7677")
            .header("origin", "http://127.0.0.1:7677")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        assert_eq!(send(&mut app, with_origin).await, StatusCode::FORBIDDEN);

        // Sec-Fetch-Site is rejected on cluster writes over TCP
        let with_fetch_site = HttpRequest::builder()
            .method("POST")
            .uri("/v1/cluster/queue")
            .header("host", "127.0.0.1:7677")
            .header("sec-fetch-site", "cross-site")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        assert_eq!(send(&mut app, with_fetch_site).await, StatusCode::FORBIDDEN);

        // non-browser LAN JSON client passes
        let lan_peer = HttpRequest::builder()
            .method("POST")
            .uri("/v1/cluster/queue")
            .header("host", "127.0.0.1:7677")
            .header("content-type", "application/json; charset=utf-8")
            .body(Body::from("{}"))
            .unwrap();
        assert_eq!(send(&mut app, lan_peer).await, StatusCode::OK);

        // authenticated FleetLink peer with JSON passes
        let mut link_peer = HttpRequest::builder()
            .method("POST")
            .uri("/v1/cluster/queue")
            .header("host", "127.0.0.1:7677")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        link_peer
            .extensions_mut()
            .insert(Caller::FleetPeer(iroh::SecretKey::generate().public()));
        assert_eq!(send(&mut app, link_peer).await, StatusCode::OK);
    }
}
