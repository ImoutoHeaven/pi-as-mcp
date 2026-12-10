//! Streamable HTTP transport (`/mcp`, `/healthz`, Bearer auth, remote guard) (`docs/design.md` §6.1).

use super::PiMcpServer;
use super::events::accepts_event_stream;
use bytes::Bytes;
use futures_core::Stream;
use http::header::HeaderName;
use http::{HeaderMap, Method, Request, Response, StatusCode, Version, header};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use rmcp::model::{ClientJsonRpcMessage, ServerJsonRpcMessage};
use rmcp::transport::streamable_http_server::session::local::{
    LocalSessionManager, LocalSessionManagerError, SessionConfig,
};
use rmcp::transport::streamable_http_server::session::{
    ServerSseMessage, SessionId, SessionManager as RmcpSessionManager,
};
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use sha2::{Digest, Sha256};
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Semaphore};
use tokio_util::sync::CancellationToken;

const MAX_BODY_BYTES: usize = 4 << 20;
const MAX_CONNECTIONS: usize = 128;
const MAX_HTTP_SESSIONS: usize = 256;
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP2_MAX_CONCURRENT_STREAMS: u32 = 64;
const HTTP2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);
const MIN_TOKEN_LEN: usize = 16;
const BUSY_503: &[u8] =
    b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";

tokio::task_local! {
    static HTTP_REQ_LEGACY: bool;
}

/// Authenticated HTTP bearer token index attached to request extensions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HttpPrincipal(pub(crate) usize);

type Reply = Response<BoxBody<Bytes, std::io::Error>>;

/// Validate `PI_MCP_HTTP_TOKEN` entries (`>= 16` visible ASCII bytes each) and return their
/// SHA-256 digests.
pub(crate) fn validate_http_tokens(tokens: &[String]) -> Result<Vec<[u8; 32]>, String> {
    if tokens.is_empty() {
        return Err(
            "PI_MCP_HTTP_TOKEN must be set with at least one bearer token (>= 16 visible ASCII bytes)"
                .to_string(),
        );
    }
    let mut digests = Vec::with_capacity(tokens.len());
    for (idx, token) in tokens.iter().enumerate() {
        if token.len() < MIN_TOKEN_LEN || !token.bytes().all(|b| (0x21..=0x7E).contains(&b)) {
            return Err(format!(
                "PI_MCP_HTTP_TOKEN[{idx}] must be at least {MIN_TOKEN_LEN} visible ASCII characters"
            ));
        }
        digests.push(Sha256::digest(token.as_bytes()).into());
    }
    Ok(digests)
}

/// Parse and validate the `--http <addr>` bind address, rejecting non-loopback addresses unless
/// `PI_MCP_HTTP_ALLOW_REMOTE=1`.
pub(crate) fn validate_listen_addr(addr: &str, allow_remote: bool) -> Result<SocketAddr, String> {
    let parsed: SocketAddr = addr
        .parse()
        .map_err(|err| format!("invalid --http listen address {addr:?}: {err}"))?;
    if !allow_remote && !parsed.ip().is_loopback() {
        return Err(format!(
            "refusing to bind non-loopback address {parsed} without PI_MCP_HTTP_ALLOW_REMOTE=1"
        ));
    }
    Ok(parsed)
}

/// Serve `/mcp` and `/healthz` over HTTP/1.1 + HTTP/2 until `stopped` is cancelled.
pub(crate) async fn serve_http(
    listener: TcpListener,
    base_server: PiMcpServer,
    digests: Vec<[u8; 32]>,
    allow_remote: bool,
    stateless: bool,
    stopped: CancellationToken,
) {
    let bound = listener
        .local_addr()
        .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], 0)));

    let pi_sessions = Arc::clone(&base_server.sessions);
    let factory = move || {
        let is_legacy = HTTP_REQ_LEGACY.try_with(|v| *v).unwrap_or(false);
        Ok(base_server.for_http_request(is_legacy))
    };

    let mut config = StreamableHttpServerConfig::default();
    config.legacy_session_mode = !stateless;
    config.stateless_protocol_metadata_required = false;
    config.json_response = true;
    config.sse_keep_alive = Some(Duration::from_secs(15));
    config.sse_retry = None;
    config.cancellation_token = stopped.child_token();
    config.allowed_hosts = allowed_hosts(bound, allow_remote);
    config.allowed_origins = allowed_origins(bound);

    let mut session_config = SessionConfig::default();
    session_config.channel_capacity = 16;
    session_config.keep_alive = Some(Duration::from_secs(3600));
    session_config.sse_retry = None;
    session_config.completed_cache_ttl = Duration::from_secs(60);
    session_config.init_timeout = Some(Duration::from_secs(60));

    let sessions = BoundedHttpSessions::new(session_config, MAX_HTTP_SESSIONS, pi_sessions);
    let inner = StreamableHttpService::new(factory, Arc::new(sessions), config);
    let layer = HttpFrontDoor {
        digests: digests.into(),
        inner,
    };

    serve_connections(listener, layer, stopped).await;
}

fn allowed_hosts(bound: SocketAddr, remote: bool) -> Vec<String> {
    if remote {
        return Vec::new();
    }
    let mut hosts = StreamableHttpServerConfig::default().allowed_hosts;
    if !bound.ip().is_unspecified() {
        let host = bound.ip().to_string();
        if !hosts.contains(&host) {
            hosts.push(host);
        }
    }
    hosts
}

fn allowed_origins(bound: SocketAddr) -> Vec<String> {
    let port = bound.port();
    let mut origins = vec![
        format!("http://127.0.0.1:{port}"),
        format!("http://localhost:{port}"),
        format!("http://[::1]:{port}"),
    ];
    if !bound.ip().is_unspecified() {
        origins.push(format!("http://{bound}"));
    }
    origins
}

#[derive(Clone)]
struct HttpFrontDoor {
    digests: Arc<[[u8; 32]]>,
    inner: StreamableHttpService<PiMcpServer, BoundedHttpSessions>,
}

impl tower_service::Service<Request<Incoming>> for HttpFrontDoor {
    type Response = Reply;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Reply, Infallible>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Incoming>) -> Self::Future {
        let mut inner = self.inner.clone();
        let digests = Arc::clone(&self.digests);
        Box::pin(async move {
            let version = request.version();
            let path = request.uri().path();

            if path == "/healthz" {
                if request.method() != Method::GET && request.method() != Method::HEAD {
                    return Ok(refusal(version, StatusCode::METHOD_NOT_ALLOWED, ""));
                }
                return Ok(healthz_response());
            }

            let Some(principal) = authorized(request.headers(), &digests) else {
                return Ok(refusal(version, StatusCode::UNAUTHORIZED, "Bearer"));
            };

            if path != "/mcp" {
                return Ok(refusal(version, StatusCode::NOT_FOUND, ""));
            }

            if declared_length(request.headers()).is_some_and(|len| len > MAX_BODY_BYTES as u64) {
                return Ok(refusal(version, StatusCode::PAYLOAD_TOO_LARGE, ""));
            }

            if is_events_stream_without_sse_accept(request.headers()) {
                return Ok(refusal(version, StatusCode::NOT_ACCEPTABLE, ""));
            }

            let (mut parts, body) = request.into_parts();
            let is_legacy = is_legacy_http_request(&parts.headers);
            parts.extensions.insert(HttpPrincipal(principal));
            let request = Request::from_parts(parts, Limited::new(body, MAX_BODY_BYTES));

            let answer = HTTP_REQ_LEGACY
                .scope(is_legacy, async move {
                    inner
                        .call(request)
                        .await
                        .unwrap_or_else(|never| match never {})
                })
                .await;

            let (mut parts, body) = answer.into_parts();
            parts.headers.insert(
                HeaderName::from_static("x-accel-buffering"),
                "no".parse().expect("valid header value"),
            );
            Ok(Response::from_parts(
                parts,
                body.map_err(|never: Infallible| match never {}).boxed(),
            ))
        })
    }
}

fn is_events_stream_without_sse_accept(headers: &HeaderMap) -> bool {
    let is_stream = headers
        .get("mcp-method")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|m| m.trim() == "events/stream");
    is_stream && !accepts_event_stream(headers)
}

fn is_legacy_http_request(headers: &HeaderMap) -> bool {
    match headers
        .get("mcp-protocol-version")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
    {
        Some(version) => version < "2026-07-28",
        None => true,
    }
}

fn declared_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// Constant-time SHA-256 Bearer token check returning the matched token index.
pub(crate) fn authorized(headers: &HeaderMap, digests: &[[u8; 32]]) -> Option<usize> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return None;
    }
    let given: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    digests
        .iter()
        .enumerate()
        .fold(0usize, |matched, (index, digest)| {
            let difference = given
                .iter()
                .zip(digest)
                .fold(0u8, |acc, (a, b)| acc | (a ^ b));
            let mask = 0usize.wrapping_sub(usize::from(difference == 0));
            (matched & !mask) | ((index + 1) & mask)
        })
        .checked_sub(1)
}

fn healthz_response() -> Reply {
    let body = Bytes::from_static(br#"{"status":"ok"}"#);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, body.len())
        .body(Full::new(body).map_err(|never| match never {}).boxed())
        .expect("valid healthz response")
}

fn refusal(version: Version, status: StatusCode, challenge: &str) -> Reply {
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_LENGTH, 0);
    if version < Version::HTTP_2 {
        builder = builder.header(header::CONNECTION, "close");
    }
    if !challenge.is_empty() {
        builder = builder.header(header::WWW_AUTHENTICATE, challenge);
    }
    builder
        .body(
            Full::new(Bytes::new())
                .map_err(|never| match never {})
                .boxed(),
        )
        .expect("valid refusal response")
}

async fn serve_connections<S>(listener: TcpListener, service: S, stopped: CancellationToken)
where
    S: tower_service::Service<Request<Incoming>, Response = Reply, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        tokio::select! {
            _ = stopped.cancelled() => break,
            accepted = listener.accept() => {
                let (mut stream, _peer) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        eprintln!("pi-mcp: HTTP accept error: {err}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
                    tokio::spawn(async move {
                        let _ = tokio::time::timeout(Duration::from_millis(500), async {
                            let _ = stream.write_all(BUSY_503).await;
                            let _ = stream.shutdown().await;
                            let mut sink = [0u8; 256];
                            let _ = stream.read(&mut sink).await;
                        })
                        .await;
                    });
                    continue;
                };
                let service = service.clone();
                let stopped = stopped.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let hyper_service = TowerToHyperService::new(service);
                    let mut builder = auto::Builder::new(TokioExecutor::new());
                    builder
                        .http1()
                        .timer(TokioTimer::new())
                        .header_read_timeout(HEADER_TIMEOUT);
                    builder
                        .http2()
                        .timer(TokioTimer::new())
                        .max_concurrent_streams(HTTP2_MAX_CONCURRENT_STREAMS)
                        .keep_alive_interval(HTTP2_KEEP_ALIVE_INTERVAL);
                    let conn = builder.serve_connection(TokioIo::new(stream), hyper_service);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = stopped.cancelled() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = tokio::time::timeout(Duration::from_secs(2), &mut conn).await;
                        }
                        _ = &mut conn => {}
                    }
                });
            }
        }
    }
}

struct BoundedHttpSessions {
    inner: LocalSessionManager,
    admission: Mutex<()>,
    limit: usize,
    pi_sessions: Arc<crate::session::SessionManager>,
}

impl BoundedHttpSessions {
    fn new(
        session_config: SessionConfig,
        limit: usize,
        pi_sessions: Arc<crate::session::SessionManager>,
    ) -> Self {
        let mut inner = LocalSessionManager::default();
        inner.session_config = session_config;
        Self {
            inner,
            admission: Mutex::new(()),
            limit,
            pi_sessions,
        }
    }
}

#[derive(Debug)]
enum BoundedSessionError {
    Full,
    Local(LocalSessionManagerError),
}

impl std::fmt::Display for BoundedSessionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full => f.write_str("too many retained HTTP sessions"),
            Self::Local(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for BoundedSessionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Local(err) => Some(err),
            Self::Full => None,
        }
    }
}

impl RmcpSessionManager for BoundedHttpSessions {
    type Error = BoundedSessionError;
    type Transport = <LocalSessionManager as RmcpSessionManager>::Transport;

    async fn create_session(&self) -> Result<(SessionId, Self::Transport), Self::Error> {
        let _guard = self.admission.lock().await;
        if self.inner.sessions.read().await.len() >= self.limit {
            return Err(BoundedSessionError::Full);
        }
        self.inner
            .create_session()
            .await
            .map_err(BoundedSessionError::Local)
    }

    async fn initialize_session(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<ServerJsonRpcMessage, Self::Error> {
        self.inner
            .initialize_session(id, message)
            .await
            .map_err(BoundedSessionError::Local)
    }

    async fn has_session(&self, id: &SessionId) -> Result<bool, Self::Error> {
        self.inner
            .has_session(id)
            .await
            .map_err(BoundedSessionError::Local)
    }

    async fn close_session(&self, id: &SessionId) -> Result<(), Self::Error> {
        let result = self.inner.close_session(id).await;
        self.pi_sessions
            .release_default_reader(&format!("http-s-{id}"));
        result.map_err(BoundedSessionError::Local)
    }

    async fn create_stream(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        self.inner
            .create_stream(id, message)
            .await
            .map_err(BoundedSessionError::Local)
    }

    async fn accept_message(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<(), Self::Error> {
        self.inner
            .accept_message(id, message)
            .await
            .map_err(BoundedSessionError::Local)
    }

    async fn create_standalone_stream(
        &self,
        id: &SessionId,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        self.inner
            .create_standalone_stream(id)
            .await
            .map_err(BoundedSessionError::Local)
    }

    async fn resume(
        &self,
        id: &SessionId,
        last_event_id: String,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        self.inner
            .resume(id, last_event_id)
            .await
            .map_err(BoundedSessionError::Local)
    }
}
