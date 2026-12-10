//! MCP server frontend, tool/resource/event routing, HTTP/daemon transports, and CLI entry point
//! (`docs/design.md` §§1.4, 2, 3, 5.2, 6.1).
//!
//! All `rmcp` dependencies are strictly isolated inside `crate::mcp`.

mod daemon;
mod events;
mod http;
mod render;
mod resources;
mod tools;

#[cfg(test)]
mod tests;

use crate::docs::Discovery;
use crate::runtime::{EnvConfig, PiCommand};
use crate::session::SessionManager;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::model::{
    CacheScope, CustomRequest, CustomResult, DiscoverResult, ErrorCode, Implementation,
    InitializeRequestParams, InitializeResult, ListResourceTemplatesResult, ListResourcesResult,
    ListToolsResult, PaginatedRequestParams, ProtocolVersion, ReadResourceRequestParams,
    ReadResourceResponse, ResultType, ServerCapabilities, ServerConfig,
};
use rmcp::service::{RequestContext, RxJsonRpcMessage, TxJsonRpcMessage};
use rmcp::{ErrorData, RoleServer, ServerHandler, ServiceExt, tool_handler};
use std::ffi::OsString;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

pub(crate) const STDIO_MAX_LINE_BYTES: usize = 16 << 20;

/// Result of reading one `\n`-delimited line with a strict upper byte bound.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BoundedLine {
    Line(String),
    Oversized(usize),
    InvalidUtf8,
    Eof,
}

/// Read a single `\n`-delimited line from `reader` without buffering more than `max_bytes + 1`
/// bytes in memory.
pub(crate) async fn read_bounded_line<R>(
    reader: &mut BufReader<R>,
    max_bytes: usize,
) -> io::Result<BoundedLine>
where
    R: AsyncRead + Unpin,
{
    let cap = (max_bytes as u64).saturating_add(1);
    let mut buf = Vec::new();
    let n = reader.take(cap).read_until(b'\n', &mut buf).await?;
    if n == 0 {
        return Ok(BoundedLine::Eof);
    }
    if buf.len() > max_bytes {
        return Ok(BoundedLine::Oversized(buf.len()));
    }
    match String::from_utf8(buf) {
        Ok(s) => Ok(BoundedLine::Line(s)),
        Err(_) => Ok(BoundedLine::InvalidUtf8),
    }
}

const SERVER_INSTRUCTIONS: &str = "\
pi-mcp exposes the Pi coding agent (`pi --mode rpc` and non-interactive CLI) as an operator-controlled MCP service.\n\
Tools: `pi_session` (start/list/close/kill), `pi_rpc` (prompt/poll/steer/follow_up/abort/clear_queue/ui_respond/get_state/get_messages/set_model/compact/bash/abort_bash/raw_rpc), `pi_cli` (harness CLI + docs fallback + graceful update), `pi_config` (agentDir files).\n\
Resources: `pi://help`, `pi://version`, `pi://models`, `pi://extensions`, `pi://mcp`, `pi://docs`, `pi://docs/{name}`.";

/// Core `pi-mcp` server state implementing `rmcp::ServerHandler`.
#[derive(Clone)]
pub struct PiMcpServer {
    pub(crate) config: Arc<EnvConfig>,
    pub(crate) docs: Arc<Discovery>,
    pub(crate) sessions: Arc<SessionManager>,
    pub(crate) router: Arc<ToolRouter<PiMcpServer>>,
    pub(crate) instructions: Arc<str>,
    pub(crate) daemon_mode: bool,
    pub(crate) legacy_session: Arc<AtomicBool>,
    pub(crate) mcp_session_id: Arc<str>,
    pub(crate) cli_command_override: Option<PiCommand>,
}

impl PiMcpServer {
    /// Construct a new `PiMcpServer` backed by shared `EnvConfig`, `Discovery`, and
    /// `SessionManager`.
    pub fn new(
        config: Arc<EnvConfig>,
        docs: Arc<Discovery>,
        sessions: Arc<SessionManager>,
        daemon_mode: bool,
        mcp_session_id: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            config,
            docs,
            sessions,
            router: Arc::new(Self::build_tool_router()),
            instructions: Arc::from(SERVER_INSTRUCTIONS),
            daemon_mode,
            legacy_session: Arc::new(AtomicBool::new(false)),
            mcp_session_id: mcp_session_id.into(),
            cli_command_override: None,
        }
    }

    pub(crate) fn with_mcp_session_id(&self, id: impl Into<Arc<str>>) -> Self {
        let mut cloned = self.clone();
        cloned.mcp_session_id = id.into();
        cloned.legacy_session = Arc::new(AtomicBool::new(false));
        cloned
    }

    pub(crate) fn for_http_request(&self, is_legacy: bool) -> Self {
        let mut cloned = self.clone();
        cloned.legacy_session = Arc::new(AtomicBool::new(is_legacy));
        cloned
    }

    pub(crate) fn resolve_mcp_session_id(&self, context: &RequestContext<RoleServer>) -> String {
        if let Some(parts) = context.extensions.get::<::http::request::Parts>() {
            if let Some(sid) = parts
                .headers
                .get("mcp-session-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return format!("http-s-{sid}");
            }
            if let Some(principal) = parts.extensions.get::<http::HttpPrincipal>() {
                return format!("http-t{}", principal.0 + 1);
            }
        }
        self.mcp_session_id.to_string()
    }
}

#[tool_handler(router = self.router)]
impl ServerHandler for PiMcpServer {
    async fn initialize(
        &self,
        request: InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<InitializeResult, ErrorData> {
        let mut result = self
            .negotiate_initialize(&request)?
            .with_instructions(self.instructions.as_ref());

        let is_legacy = result.protocol_version < ProtocolVersion::V_2026_07_28;
        self.legacy_session.store(is_legacy, Ordering::Release);

        if is_legacy {
            // Strict version isolation: <= 2025-11-25 clients see zero 2026-07-28 capability fingerprint.
            if let Some(extensions) = result.capabilities.extensions.as_mut() {
                extensions.remove("io.modelcontextprotocol/events");
                if extensions.is_empty() {
                    result.capabilities.extensions = None;
                }
            }
        } else {
            attach_events_capability(&mut result.capabilities);
        }

        let mut peer = request;
        peer.protocol_version = result.protocol_version.clone();
        context.peer.set_peer_info(peer);
        Ok(result)
    }

    async fn discover(
        &self,
        context: RequestContext<RoleServer>,
    ) -> Result<DiscoverResult, ErrorData> {
        let mut info = self.get_info();
        if context
            .protocol_version()
            .is_some_and(|version| version >= ProtocolVersion::V_2026_07_28)
        {
            attach_events_capability(&mut info.capabilities);
        }
        Ok(DiscoverResult::from_server_info(
            self.supported_protocol_versions().into_owned(),
            info.with_instructions(self.instructions.as_ref()),
        ))
    }

    async fn on_custom_request(
        &self,
        request: CustomRequest,
        context: RequestContext<RoleServer>,
    ) -> Result<CustomResult, ErrorData> {
        let supports_events = !self.legacy_session.load(Ordering::Acquire)
            && context
                .protocol_version()
                .is_some_and(|v| v >= ProtocolVersion::V_2026_07_28);
        if !supports_events {
            return Err(ErrorData::new(
                ErrorCode::METHOD_NOT_FOUND,
                request.method,
                None,
            ));
        }

        let bus = self.sessions.event_bus();
        match request.method.as_str() {
            "events/list" => events::handle_events_list(&bus, request.params, context).await,
            "events/poll" => events::handle_events_poll(&bus, request.params, context).await,
            "events/stream" => events::handle_events_stream(&bus, request.params, context).await,
            "events/subscribe" | "events/unsubscribe" => Err(ErrorData::new(
                ErrorCode::METHOD_NOT_FOUND,
                request.method,
                None,
            )),
            _ => Err(ErrorData::new(
                ErrorCode::METHOD_NOT_FOUND,
                request.method,
                None,
            )),
        }
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let v2026 = context
            .protocol_version()
            .is_some_and(|v| v >= ProtocolVersion::V_2026_07_28);
        Ok(ListToolsResult {
            result_type: v2026.then_some(ResultType::COMPLETE),
            tools: self.router.list_all(),
            ttl_ms: v2026.then_some(0),
            cache_scope: v2026.then_some(CacheScope::Public),
            ..Default::default()
        })
    }

    async fn list_resources(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        resources::list_resources(request, &context)
    }

    async fn list_resource_templates(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        resources::list_resource_templates(request, &context)
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        resources::read_resource(&self.docs, request, &context).await
    }

    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_resources()
            .build();
        ServerConfig::new(capabilities)
            .with_server_info(Implementation::new("pi-mcp", env!("CARGO_PKG_VERSION")))
    }
}

fn attach_events_capability(capabilities: &mut ServerCapabilities) {
    let mut extensions = capabilities.extensions.take().unwrap_or_default();
    let mut events_cap = serde_json::Map::new();
    events_cap.insert("listChanged".to_owned(), serde_json::Value::Bool(false));
    extensions.insert("io.modelcontextprotocol/events".to_owned(), events_cap);
    capabilities.extensions = Some(extensions);
}

/// Line-delimited JSON-RPC transport over any `AsyncRead + AsyncWrite` pair (stdio or daemon
/// socket/named pipe).
pub(crate) struct JsonRpcStreamTransport<R, W> {
    read: BufReader<R>,
    prefetched: Option<String>,
    pending_line: Vec<u8>,
    discarding_line: bool,
    write: Arc<Mutex<W>>,
    closed: CancellationToken,
}

impl<R, W> JsonRpcStreamTransport<R, W>
where
    R: AsyncRead + Unpin,
{
    pub(crate) fn new(read: R, write: W) -> Self {
        Self {
            read: BufReader::new(read),
            prefetched: None,
            pending_line: Vec::new(),
            discarding_line: false,
            write: Arc::new(Mutex::new(write)),
            closed: CancellationToken::new(),
        }
    }

    pub(crate) fn with_prefetched(
        read: BufReader<R>,
        write: W,
        prefetched: Option<String>,
    ) -> Self {
        Self {
            read,
            prefetched,
            pending_line: Vec::new(),
            discarding_line: false,
            write: Arc::new(Mutex::new(write)),
            closed: CancellationToken::new(),
        }
    }

    async fn read_line(&mut self) -> io::Result<BoundedLine> {
        loop {
            let available = self.read.fill_buf().await?;
            if available.is_empty() {
                if self.pending_line.is_empty() || self.discarding_line {
                    return Ok(BoundedLine::Eof);
                }
                return Ok(String::from_utf8(std::mem::take(&mut self.pending_line))
                    .map(BoundedLine::Line)
                    .unwrap_or(BoundedLine::InvalidUtf8));
            }
            let newline = available.iter().position(|&byte| byte == b'\n');
            let take = newline.map_or(available.len(), |index| index + 1);
            if self.discarding_line {
                self.read.consume(take);
                self.discarding_line = newline.is_none();
                continue;
            }
            let bytes = self.pending_line.len().saturating_add(take);
            if bytes > STDIO_MAX_LINE_BYTES {
                self.pending_line.clear();
                self.read.consume(take);
                self.discarding_line = newline.is_none();
                return Ok(BoundedLine::Oversized(bytes));
            }
            self.pending_line.extend_from_slice(&available[..take]);
            self.read.consume(take);
            if newline.is_some() {
                return Ok(String::from_utf8(std::mem::take(&mut self.pending_line))
                    .map(BoundedLine::Line)
                    .unwrap_or(BoundedLine::InvalidUtf8));
            }
        }
    }
}

impl<R, W> rmcp::transport::Transport<RoleServer> for JsonRpcStreamTransport<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    type Error = io::Error;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleServer>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        let write = Arc::clone(&self.write);
        let closed = self.closed.clone();
        async move {
            let mut line = serde_json::to_string(&item)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
            line.push('\n');
            tokio::select! {
                biased;
                _ = closed.cancelled() => Err(io::Error::new(
                    io::ErrorKind::BrokenPipe, "JSON-RPC transport closed",
                )),
                result = async {
                    let mut guard = write.lock().await;
                    guard.write_all(line.as_bytes()).await?;
                    guard.flush().await
                } => result,
            }
        }
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleServer>> {
        loop {
            let line = if let Some(first) = self.prefetched.take() {
                first
            } else {
                match self.read_line().await {
                    Ok(BoundedLine::Line(s)) => s,
                    Ok(BoundedLine::Oversized(bytes)) => {
                        eprintln!("pi-mcp: ignoring oversized JSON-RPC line (>={bytes} bytes)");
                        continue;
                    }
                    Ok(BoundedLine::InvalidUtf8) => {
                        eprintln!("pi-mcp: ignoring non-UTF-8 JSON-RPC line");
                        continue;
                    }
                    Ok(BoundedLine::Eof) | Err(_) => return None,
                }
            };

            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            match serde_json::from_str::<RxJsonRpcMessage<RoleServer>>(trimmed) {
                Ok(msg) => return Some(msg),
                Err(err) => {
                    eprintln!("pi-mcp: ignoring malformed JSON-RPC frame: {err}");
                }
            }
        }
    }

    fn close(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.closed.cancel();
        std::future::ready(Ok(()))
    }
}

/// CLI entry point for the `pi-mcp` binary (`docs/design.md` §6.1).
pub fn run_cli() -> Result<(), Box<dyn std::error::Error>> {
    const CLI_USAGE: &str = "\
usage: pi-mcp [--help | --version]
       pi-mcp daemon start [--http <addr>]
       pi-mcp daemon run [--http <addr>]
       pi-mcp daemon status
       pi-mcp daemon stop

With no arguments, pi-mcp serves MCP over stdio (set PI_MCP_DAEMON=on to bridge to a shared local daemon).";

    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let config = EnvConfig::from_env();

    if args.first().is_some_and(|arg| arg == "daemon") {
        let code = daemon::daemon_cli(&args[1..], config);
        std::process::exit(code);
    }

    match args.as_slice() {
        [] => {
            let rt = tokio::runtime::Runtime::new()?;
            let res = rt.block_on(serve_stdio(config));
            // Tokio's standard-input/output workers cannot cancel an OS pipe read or write.
            rt.shutdown_timeout(Duration::from_secs(1));
            res?;
            Ok(())
        }
        [arg] if arg == "--version" || arg == "-V" => {
            println!("pi-mcp {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        [arg] if arg == "--help" || arg == "-h" => {
            println!("{CLI_USAGE}");
            Ok(())
        }
        [unknown, ..] => {
            eprintln!(
                "pi-mcp: unknown argument {}\n{CLI_USAGE}",
                unknown.to_string_lossy()
            );
            std::process::exit(2);
        }
    }
}

async fn serve_stdio(config: EnvConfig) -> Result<(), Box<dyn std::error::Error>> {
    if config.daemon {
        daemon::bridge_stdio_to_daemon(&config).await?;
        return Ok(());
    }

    let agent_dir = config.resolved_agent_dir(None);
    let config = Arc::new(config);
    let docs = Arc::new(Discovery::new(agent_dir));
    let sessions = Arc::new(SessionManager::new((*config).clone()));
    let server = PiMcpServer::new(
        Arc::clone(&config),
        Arc::clone(&docs),
        Arc::clone(&sessions),
        false,
        "stdio",
    );

    let transport = JsonRpcStreamTransport::new(tokio::io::stdin(), tokio::io::stdout());
    match server.serve(transport).await {
        Ok(running) => {
            let _ = running.waiting().await;
        }
        Err(err) => {
            eprintln!("pi-mcp: stdio MCP server error: {err}");
        }
    }

    // Default session-scoped stdio mode cleans up all spawned Pi child process trees on exit.
    sessions.shutdown_all().await;
    Ok(())
}
