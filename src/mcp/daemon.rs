//! Local persistent daemon (Unix domain socket / Windows owner-only named pipe), stdio bridge,
//! and `pi-mcp daemon start | status | stop | run [--http <addr>]` control plane (`docs/design.md` §6.1).

use super::http::{serve_http, validate_http_tokens, validate_listen_addr};
use super::{
    BoundedLine, JsonRpcStreamTransport, PiMcpServer, STDIO_MAX_LINE_BYTES, read_bounded_line,
};
use crate::docs::Discovery;
use crate::runtime::EnvConfig;
use crate::session::{SessionManager, SessionStateFilter};
use rmcp::ServiceExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::ffi::{OsStr, OsString};
use std::io;
#[cfg(unix)]
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const DAEMON_START_TIMEOUT: Duration = Duration::from_secs(5);
const DAEMON_POLL_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Debug, Serialize, Deserialize)]
struct ControlRequest {
    pi_mcp_control: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct DaemonStatusResponse {
    pub(crate) ok: bool,
    pub(crate) pid: u32,
    pub(crate) namespace: String,
    pub(crate) active_sessions: usize,
    pub(crate) suspended_sessions: usize,
    pub(crate) exited_sessions: usize,
    pub(crate) http: Option<String>,
}

/// Compute the short deterministic namespace key from `sha256(exe + "\0" + PI_MCP_NAMESPACE)`.
pub(crate) fn namespace_key(config: &EnvConfig) -> String {
    let exe = std::env::current_exe()
        .ok()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|| "pi-mcp".to_string());
    let mut hasher = Sha256::new();
    hasher.update(exe.as_bytes());
    hasher.update(b"\0");
    if let Some(ns) = &config.namespace {
        hasher.update(ns.as_bytes());
    }
    let digest = hasher.finalize();
    format!(
        "{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7]
    )
}

/// Compute the local daemon endpoint name (Unix socket path or Windows named pipe).
pub(crate) fn endpoint_name(namespace: &str) -> io::Result<OsString> {
    #[cfg(unix)]
    {
        let dir = if let Some(xdg) = std::env::var_os("XDG_RUNTIME_DIR").filter(|v| !v.is_empty()) {
            let base = PathBuf::from(xdg);
            let dir = base.join("pi-mcp");
            ensure_owned_private_dir(&dir)?;
            dir
        } else {
            // SAFETY: `geteuid` is always safe and side-effect free.
            let uid = unsafe { libc::geteuid() };
            let base = PathBuf::from(format!("/tmp/pi-mcp-{uid}"));
            ensure_owned_private_dir(&base)?;
            let dir = base.join("pi-mcp");
            ensure_owned_private_dir(&dir)?;
            dir
        };
        Ok(dir.join(format!("{namespace}.sock")).into_os_string())
    }
    #[cfg(windows)]
    {
        let sid = transport::user_sid()?;
        Ok(OsString::from(format!(
            r"\\.\pipe\pi-mcp-{sid}-{namespace}"
        )))
    }
}

#[cfg(unix)]
pub(crate) fn ensure_owned_private_dir(dir: &std::path::Path) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    match std::fs::create_dir(dir) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err),
    }

    let meta = std::fs::symlink_metadata(dir)?;
    // SAFETY: `geteuid` is always safe and side-effect free.
    let euid = unsafe { libc::geteuid() };
    if meta.file_type().is_symlink() || !meta.is_dir() || meta.uid() != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing unsafe runtime directory {}: must be a non-symlink directory owned by uid {euid}",
                dir.display()
            ),
        ));
    }

    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    Ok(())
}

/// Run the `pi-mcp daemon <subcommand>` CLI entry point.
pub(crate) fn daemon_cli(args: &[OsString], config: EnvConfig) -> i32 {
    const USAGE: &str =
        "usage: pi-mcp daemon start [--http <addr>] | run [--http <addr>] | status | stop";

    let Some((sub, rest)) = args.split_first() else {
        eprintln!("pi-mcp: missing daemon subcommand\n{USAGE}");
        return 2;
    };
    let sub = sub.to_string_lossy();
    let mut http_addr: Option<String> = None;

    let mut iter = rest.iter();
    while let Some(arg) = iter.next() {
        match arg.to_str() {
            Some("--http") if matches!(sub.as_ref(), "start" | "run") && http_addr.is_none() => {
                let Some(val) = iter.next() else {
                    eprintln!("pi-mcp: --http requires an address (host:port)\n{USAGE}");
                    return 2;
                };
                http_addr = Some(val.to_string_lossy().into_owned());
            }
            _ => {
                eprintln!(
                    "pi-mcp: unknown argument {}\n{USAGE}",
                    arg.to_string_lossy()
                );
                return 2;
            }
        }
    }

    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("pi-mcp: failed to start async runtime: {err}");
            return 1;
        }
    };

    let result = match sub.as_ref() {
        "run" => rt.block_on(cmd_run(config, http_addr)),
        "start" => rt.block_on(cmd_start(config, http_addr)),
        "status" => rt.block_on(cmd_status(config)),
        "stop" => rt.block_on(cmd_stop(config)),
        _ => {
            eprintln!("pi-mcp: unknown daemon subcommand `{sub}`\n{USAGE}");
            2
        }
    };
    rt.shutdown_timeout(Duration::from_secs(1));
    result
}

async fn cmd_run(config: EnvConfig, http_addr: Option<String>) -> i32 {
    let ns = namespace_key(&config);
    let endpoint = match endpoint_name(&ns) {
        Ok(ep) => ep,
        Err(err) => {
            eprintln!("pi-mcp: cannot prepare daemon endpoint: {err}");
            return 1;
        }
    };

    // Keep startup, stale-socket recovery, and final unlink under one process owner.
    #[cfg(unix)]
    let _daemon_lock = match acquire_unix_daemon_lock(&endpoint) {
        Ok(lock) => lock,
        Err(err) => {
            eprintln!("pi-mcp: cannot acquire daemon endpoint ownership: {err}");
            return 1;
        }
    };

    let http_setup = if let Some(addr_str) = http_addr {
        let digests = match validate_http_tokens(&config.http_tokens) {
            Ok(d) => d,
            Err(err) => {
                eprintln!("pi-mcp: {err}");
                return 2;
            }
        };
        let sock_addr = match validate_listen_addr(&addr_str, config.http_allow_remote) {
            Ok(a) => a,
            Err(err) => {
                eprintln!("pi-mcp: {err}");
                return 2;
            }
        };
        let listener = match TcpListener::bind(sock_addr).await {
            Ok(l) => l,
            Err(err) => {
                eprintln!("pi-mcp: failed to bind HTTP listener on {sock_addr}: {err}");
                return 1;
            }
        };
        let bound = listener
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or(addr_str);
        Some((listener, digests, bound))
    } else {
        None
    };

    #[cfg(unix)]
    cleanup_stale_unix_socket(&endpoint).await;

    let mut listener = match transport::Listener::bind(&endpoint) {
        Ok(l) => l,
        Err(err) => {
            eprintln!("pi-mcp: failed to bind daemon endpoint: {err}");
            return 1;
        }
    };

    let agent_dir = config.resolved_agent_dir(None);
    let config = Arc::new(config);
    let docs = Arc::new(Discovery::new(agent_dir));
    let sessions = Arc::new(SessionManager::new((*config).clone()));
    let base_server = PiMcpServer::new(
        Arc::clone(&config),
        Arc::clone(&docs),
        Arc::clone(&sessions),
        true,
        "daemon",
    );

    let stopped = CancellationToken::new();
    let http_label = http_setup.as_ref().map(|(_, _, b)| b.clone());

    let http_task = if let Some((http_listener, digests, bound)) = http_setup {
        eprintln!("pi-mcp: daemon listening on HTTP http://{bound}/mcp (namespace={ns})");
        let server_clone = base_server.clone();
        let allow_remote = config.http_allow_remote;
        let stateless = config.http_stateless;
        let http_stopped = stopped.clone();
        Some(tokio::spawn(async move {
            serve_http(
                http_listener,
                server_clone,
                digests,
                allow_remote,
                stateless,
                http_stopped,
            )
            .await;
        }))
    } else {
        eprintln!("pi-mcp: daemon running (namespace={ns})");
        None
    };

    let signal_stop = stopped.clone();
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        signal_stop.cancel();
    });

    let mut conn_seq: u64 = 1;

    loop {
        tokio::select! {
            _ = stopped.cancelled() => break,
            accepted = listener.accept() => {
                let conn = match accepted {
                    Ok(c) => c,
                    Err(err) => {
                        eprintln!("pi-mcp: daemon accept error: {err}");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let seq = conn_seq;
                conn_seq = conn_seq.wrapping_add(1);
                let server = base_server.with_mcp_session_id(format!("daemon-c{seq}"));
                let sessions_ref = Arc::clone(&sessions);
                let ns_clone = ns.clone();
                let http_clone = http_label.clone();
                let stop_clone = stopped.clone();
                tokio::spawn(async move {
                    handle_daemon_connection(
                        conn,
                        server,
                        sessions_ref,
                        ns_clone,
                        http_clone,
                        stop_clone,
                    )
                    .await;
                });
            }
        }
    }

    if let Some(task) = http_task {
        let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
    }
    sessions.shutdown_all().await;

    #[cfg(unix)]
    {
        let _ = std::fs::remove_file(PathBuf::from(&endpoint));
    }

    0
}

async fn handle_daemon_connection(
    conn: transport::Conn,
    server: PiMcpServer,
    sessions: Arc<SessionManager>,
    namespace: String,
    http_addr: Option<String>,
    stopped: CancellationToken,
) {
    handle_daemon_stream(
        conn,
        server,
        sessions,
        namespace,
        http_addr,
        stopped,
        STDIO_MAX_LINE_BYTES,
    )
    .await;
}

pub(crate) async fn handle_daemon_stream<S>(
    conn: S,
    server: PiMcpServer,
    sessions: Arc<SessionManager>,
    namespace: String,
    http_addr: Option<String>,
    stopped: CancellationToken,
    max_first_line_bytes: usize,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (read_half, mut write_half) = tokio::io::split(conn);
    let mut reader = BufReader::new(read_half);
    let first_line = match read_bounded_line(&mut reader, max_first_line_bytes).await {
        Ok(BoundedLine::Line(line)) => line,
        Ok(BoundedLine::Oversized(_)) => {
            let _ = write_half
                .write_all(b"{\"ok\":false,\"error\":\"line exceeds 16 MiB limit\"}\n")
                .await;
            let _ = write_half.flush().await;
            return;
        }
        Ok(BoundedLine::InvalidUtf8 | BoundedLine::Eof) | Err(_) => return,
    };

    if let Ok(ctrl) = serde_json::from_str::<ControlRequest>(first_line.trim()) {
        match ctrl.pi_mcp_control.as_str() {
            "status" => {
                let active = sessions
                    .list_sessions(SessionStateFilter::Active, Some(500))
                    .len();
                let suspended = sessions
                    .list_sessions(SessionStateFilter::Suspended, Some(500))
                    .len();
                let exited = sessions
                    .list_sessions(SessionStateFilter::Exited, Some(500))
                    .len();
                let resp = DaemonStatusResponse {
                    ok: true,
                    pid: std::process::id(),
                    namespace,
                    active_sessions: active,
                    suspended_sessions: suspended,
                    exited_sessions: exited,
                    http: http_addr,
                };
                if let Ok(mut line) = serde_json::to_string(&resp) {
                    line.push('\n');
                    let _ = write_half.write_all(line.as_bytes()).await;
                    let _ = write_half.flush().await;
                }
                return;
            }
            "stop" => {
                let _ = write_half.write_all(b"{\"ok\":true}\n").await;
                let _ = write_half.flush().await;
                stopped.cancel();
                return;
            }
            _ => {
                let _ = write_half
                    .write_all(b"{\"ok\":false,\"error\":\"unknown control command\"}\n")
                    .await;
                return;
            }
        }
    }

    let mcp_session_id = Arc::clone(&server.mcp_session_id);
    let transport = JsonRpcStreamTransport::with_prefetched(reader, write_half, Some(first_line));
    if let Ok(running) = server.serve(transport).await {
        let ct = running.cancellation_token();
        let waiting = running.waiting();
        tokio::pin!(waiting);
        tokio::select! {
            _ = stopped.cancelled() => {
                ct.cancel();
                let _ = tokio::time::timeout(Duration::from_secs(2), &mut waiting).await;
            }
            _ = &mut waiting => {}
        }
    }
    sessions.release_default_reader(&mcp_session_id);
}

async fn cmd_start(config: EnvConfig, http_addr: Option<String>) -> i32 {
    let ns = namespace_key(&config);
    let endpoint = match endpoint_name(&ns) {
        Ok(ep) => ep,
        Err(err) => {
            eprintln!("pi-mcp: cannot resolve daemon endpoint: {err}");
            return 1;
        }
    };

    if let Some(addr_str) = &http_addr {
        if let Err(err) = validate_http_tokens(&config.http_tokens) {
            eprintln!("pi-mcp: {err}");
            return 2;
        }
        if let Err(err) = validate_listen_addr(addr_str, config.http_allow_remote) {
            eprintln!("pi-mcp: {err}");
            return 2;
        }
    }

    if let Ok(status) = query_status(&endpoint).await {
        println!(
            "pi-mcp daemon already running (pid={}, namespace={}, active={})",
            status.pid, status.namespace, status.active_sessions
        );
        return 0;
    }

    if let Err(err) = spawn_detached_daemon(http_addr.as_deref()) {
        eprintln!("pi-mcp: failed to spawn daemon: {err}");
        return 1;
    }

    let deadline = Instant::now() + DAEMON_START_TIMEOUT;
    while Instant::now() < deadline {
        if let Ok(status) = query_status(&endpoint).await {
            println!(
                "pi-mcp daemon started (pid={}, namespace={}, http={})",
                status.pid,
                status.namespace,
                status.http.as_deref().unwrap_or("none")
            );
            return 0;
        }
        tokio::time::sleep(DAEMON_POLL_INTERVAL).await;
    }

    eprintln!("pi-mcp: timed out waiting for daemon to become ready");
    1
}

async fn cmd_status(config: EnvConfig) -> i32 {
    let ns = namespace_key(&config);
    let endpoint = match endpoint_name(&ns) {
        Ok(ep) => ep,
        Err(err) => {
            eprintln!("pi-mcp: cannot resolve daemon endpoint: {err}");
            return 1;
        }
    };
    match query_status(&endpoint).await {
        Ok(status) => {
            println!(
                "running pid={} namespace={} active={} suspended={} exited={} http={}",
                status.pid,
                status.namespace,
                status.active_sessions,
                status.suspended_sessions,
                status.exited_sessions,
                status.http.as_deref().unwrap_or("none")
            );
            0
        }
        Err(_) => {
            println!("stopped namespace={ns}");
            1
        }
    }
}

async fn cmd_stop(config: EnvConfig) -> i32 {
    let ns = namespace_key(&config);
    let endpoint = match endpoint_name(&ns) {
        Ok(ep) => ep,
        Err(err) => {
            eprintln!("pi-mcp: cannot resolve daemon endpoint: {err}");
            return 1;
        }
    };
    match send_control(&endpoint, "stop").await {
        Ok(_) => {
            let deadline = Instant::now() + DAEMON_START_TIMEOUT;
            while Instant::now() < deadline {
                if query_status(&endpoint).await.is_err() {
                    println!("pi-mcp daemon stopped (namespace={ns})");
                    return 0;
                }
                tokio::time::sleep(DAEMON_POLL_INTERVAL).await;
            }
            println!("pi-mcp daemon stop requested (namespace={ns})");
            0
        }
        Err(_) => {
            println!("pi-mcp daemon is not running (namespace={ns})");
            0
        }
    }
}

/// Bridge stdio JSON-RPC to the local shared daemon (auto-spawning if needed).
pub(crate) async fn bridge_stdio_to_daemon(config: &EnvConfig) -> io::Result<()> {
    let ns = namespace_key(config);
    let endpoint = endpoint_name(&ns)?;

    let mut conn = match transport::connect(&endpoint).await {
        Ok(c) => c,
        Err(_) => {
            spawn_detached_daemon(None)?;
            let deadline = Instant::now() + DAEMON_START_TIMEOUT;
            loop {
                match transport::connect(&endpoint).await {
                    Ok(c) => break c,
                    Err(err) if Instant::now() >= deadline => return Err(err),
                    Err(_) => tokio::time::sleep(DAEMON_POLL_INTERVAL).await,
                }
            }
        }
    };

    let (mut daemon_read, mut daemon_write) = tokio::io::split(&mut conn);
    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();

    let to_daemon = async {
        let res = tokio::io::copy(&mut stdin, &mut daemon_write).await;
        let _ = daemon_write.shutdown().await;
        res
    };
    let from_daemon = tokio::io::copy(&mut daemon_read, &mut stdout);
    tokio::pin!(to_daemon);
    tokio::pin!(from_daemon);

    tokio::select! {
        res = &mut to_daemon => {
            let _ = res?;
            let _ = tokio::time::timeout(Duration::from_secs(2), &mut from_daemon).await;
        }
        res = &mut from_daemon => {
            let _ = res?;
        }
    }
    Ok(())
}

async fn query_status(endpoint: &OsStr) -> io::Result<DaemonStatusResponse> {
    let raw = send_control(endpoint, "status").await?;
    serde_json::from_str(&raw).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

async fn send_control(endpoint: &OsStr, cmd: &str) -> io::Result<String> {
    let mut client = transport::connect(endpoint).await?;
    let payload = format!("{{\"pi_mcp_control\":\"{cmd}\"}}\n");
    client.write_all(payload.as_bytes()).await?;
    client.flush().await?;
    let mut reader = BufReader::new(client);
    match read_bounded_line(&mut reader, STDIO_MAX_LINE_BYTES).await? {
        BoundedLine::Line(line) => Ok(line),
        BoundedLine::Oversized(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "daemon control response exceeds 16 MiB limit",
        )),
        BoundedLine::InvalidUtf8 => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "daemon control response is not valid UTF-8",
        )),
        BoundedLine::Eof => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "daemon closed connection without response",
        )),
    }
}

fn spawn_detached_daemon(http_addr: Option<&str>) -> io::Result<()> {
    let exe = std::env::current_exe()?;
    let mut cmd = std::process::Command::new(exe);
    cmd.arg("daemon").arg("run");
    if let Some(addr) = http_addr {
        cmd.arg("--http").arg(addr);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: `setsid` is async-signal-safe and detaches the daemon into its own session.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }

    let _child = cmd.spawn()?;
    Ok(())
}

/// The lock file stays in place: unlinking it would let another process lock a new inode.
#[cfg(unix)]
fn acquire_unix_daemon_lock(endpoint: &OsStr) -> io::Result<std::fs::File> {
    use std::os::fd::AsRawFd;

    let path = PathBuf::from(endpoint).with_extension("lock");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    loop {
        // SAFETY: the live File owns this descriptor; flock does not retain a pointer.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            return Ok(file);
        }
        let err = io::Error::last_os_error();
        match err.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock => {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    "another daemon owns this endpoint",
                ));
            }
            _ => return Err(err),
        }
    }
}

#[cfg(unix)]
async fn cleanup_stale_unix_socket(endpoint: &OsStr) {
    let path = PathBuf::from(endpoint);
    if !path.exists() {
        return;
    }
    if transport::connect(endpoint).await.is_err() {
        let _ = std::fs::remove_file(&path);
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(s) = &mut sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

mod transport {
    use std::ffi::OsStr;
    use std::io;

    #[cfg(windows)]
    pub(super) type Conn = tokio::net::windows::named_pipe::NamedPipeServer;
    #[cfg(unix)]
    pub(super) type Conn = tokio::net::UnixStream;

    #[cfg(windows)]
    pub(super) type Client = tokio::net::windows::named_pipe::NamedPipeClient;
    #[cfg(unix)]
    pub(super) type Client = tokio::net::UnixStream;

    #[cfg(windows)]
    const CONNECT_WAIT: std::time::Duration = std::time::Duration::from_secs(2);
    #[cfg(windows)]
    const CONNECT_PAUSE: std::time::Duration = std::time::Duration::from_millis(50);

    pub(super) struct Listener {
        #[cfg(windows)]
        name: std::ffi::OsString,
        #[cfg(windows)]
        attributes: SecurityAttributes,
        #[cfg(windows)]
        identity: ProcessIdentity,
        #[cfg(windows)]
        current: Conn,
        #[cfg(unix)]
        inner: tokio::net::UnixListener,
    }

    impl Listener {
        pub(super) fn bind(name: &OsStr) -> io::Result<Self> {
            #[cfg(windows)]
            {
                let identity = ProcessIdentity::current()?;
                let attributes = SecurityAttributes::build(&identity.sid, identity.elevated)?;
                let options = server_options(true);
                let current = attributes.with_raw(|raw| {
                    // SAFETY: `raw` points to valid SECURITY_ATTRIBUTES for this call.
                    unsafe { options.create_with_security_attributes_raw(name, raw) }
                })?;
                Ok(Self {
                    name: name.to_os_string(),
                    attributes,
                    identity,
                    current,
                })
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let inner = tokio::net::UnixListener::bind(name)?;
                std::fs::set_permissions(name, std::fs::Permissions::from_mode(0o600))?;
                Ok(Self { inner })
            }
        }

        pub(super) async fn accept(&mut self) -> io::Result<Conn> {
            #[cfg(windows)]
            {
                use std::os::windows::io::AsRawHandle;
                use windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId;

                self.current.connect().await?;
                let options = server_options(false);
                let next = self.attributes.with_raw(|raw| {
                    // SAFETY: `raw` points to valid SECURITY_ATTRIBUTES for this call.
                    unsafe { options.create_with_security_attributes_raw(&self.name, raw) }
                })?;
                let conn = std::mem::replace(&mut self.current, next);
                self.identity
                    .verify_peer(conn.as_raw_handle(), GetNamedPipeClientProcessId)?;
                Ok(conn)
            }
            #[cfg(unix)]
            {
                let (stream, _) = self.inner.accept().await?;
                Ok(stream)
            }
        }
    }

    pub(super) async fn connect(name: &OsStr) -> io::Result<Client> {
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::Storage::FileSystem::{
                SECURITY_ANONYMOUS, SECURITY_SQOS_PRESENT,
            };
            use windows_sys::Win32::System::Pipes::GetNamedPipeServerProcessId;

            let identity = ProcessIdentity::current()?;
            let deadline = std::time::Instant::now() + CONNECT_WAIT;
            let client = loop {
                let mut options = tokio::net::windows::named_pipe::ClientOptions::new();
                options.security_qos_flags(SECURITY_SQOS_PRESENT | SECURITY_ANONYMOUS);
                match options.open(name) {
                    Ok(c) => break c,
                    Err(err)
                        if err.raw_os_error()
                            == Some(windows_sys::Win32::Foundation::ERROR_PIPE_BUSY as i32)
                            && std::time::Instant::now() < deadline =>
                    {
                        tokio::time::sleep(CONNECT_PAUSE).await;
                    }
                    Err(err) => return Err(err),
                }
            };
            identity.verify_peer(client.as_raw_handle(), GetNamedPipeServerProcessId)?;
            Ok(client)
        }
        #[cfg(unix)]
        {
            tokio::net::UnixStream::connect(name).await
        }
    }

    #[cfg(windows)]
    fn server_options(first: bool) -> tokio::net::windows::named_pipe::ServerOptions {
        let mut options = tokio::net::windows::named_pipe::ServerOptions::new();
        options
            .first_pipe_instance(first)
            .reject_remote_clients(true);
        options
    }

    #[cfg(windows)]
    struct SecurityAttributes {
        descriptor: usize,
    }

    #[cfg(windows)]
    impl SecurityAttributes {
        fn build(sid: &str, high_integrity: bool) -> io::Result<Self> {
            const SDDL_REVISION_1: u32 = 1;
            let sddl = if high_integrity {
                format!("D:P(A;;GA;;;{sid})S:(ML;;NWNR;;;HI)")
            } else {
                format!("D:P(A;;GA;;;{sid})")
            };
            let wide: Vec<u16> = sddl.encode_utf16().chain(Some(0)).collect();
            let mut descriptor = std::ptr::null_mut();
            // SAFETY: `wide` is NUL-terminated and `descriptor` receives the allocated SD.
            let ok = unsafe {
                windows_sys::Win32::Security::Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    wide.as_ptr(),
                    SDDL_REVISION_1,
                    &mut descriptor,
                    std::ptr::null_mut(),
                )
            };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(Self {
                descriptor: descriptor as usize,
            })
        }

        fn with_raw<T>(&self, create: impl FnOnce(*mut std::ffi::c_void) -> T) -> T {
            let mut raw = windows_sys::Win32::Security::SECURITY_ATTRIBUTES {
                nLength: std::mem::size_of::<windows_sys::Win32::Security::SECURITY_ATTRIBUTES>()
                    as u32,
                lpSecurityDescriptor: self.descriptor
                    as windows_sys::Win32::Security::PSECURITY_DESCRIPTOR,
                bInheritHandle: 0,
            };
            create((&mut raw as *mut windows_sys::Win32::Security::SECURITY_ATTRIBUTES).cast())
        }
    }

    #[cfg(windows)]
    impl Drop for SecurityAttributes {
        fn drop(&mut self) {
            // SAFETY: descriptor was allocated by ConvertStringSecurityDescriptorToSecurityDescriptorW.
            unsafe {
                windows_sys::Win32::Foundation::LocalFree(
                    self.descriptor as windows_sys::Win32::Foundation::HLOCAL,
                );
            }
        }
    }

    #[cfg(windows)]
    #[derive(PartialEq, Eq)]
    struct ProcessIdentity {
        sid: String,
        elevated: bool,
    }

    #[cfg(windows)]
    impl ProcessIdentity {
        fn current() -> io::Result<Self> {
            use windows_sys::Win32::System::Threading::GetCurrentProcess;
            // SAFETY: GetCurrentProcess returns a valid pseudo-handle.
            with_process_token(unsafe { GetCurrentProcess() }, Self::from_token)
        }

        fn from_token(token: windows_sys::Win32::Foundation::HANDLE) -> io::Result<Self> {
            Ok(Self {
                sid: token_user_sid(token)?,
                elevated: token_is_elevated(token)?,
            })
        }

        fn verify_peer(
            &self,
            pipe: std::os::windows::io::RawHandle,
            get_pid: unsafe extern "system" fn(
                windows_sys::Win32::Foundation::HANDLE,
                *mut u32,
            ) -> i32,
        ) -> io::Result<()> {
            use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
            use windows_sys::Win32::System::Threading::{
                OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
            };

            let mut pid = 0u32;
            // SAFETY: `pipe` is an active named pipe handle and `pid` is writable.
            if unsafe { get_pid(pipe as windows_sys::Win32::Foundation::HANDLE, &mut pid) } == 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: opening peer process with limited query access to verify SID.
            let proc_raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
            if proc_raw.is_null() {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: OpenProcess returned a valid handle.
            let proc_handle = unsafe { OwnedHandle::from_raw_handle(proc_raw) };
            let peer = with_process_token(proc_handle.as_raw_handle(), Self::from_token)?;
            if peer.sid != self.sid || (self.elevated && !peer.elevated) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "named pipe peer identity mismatch",
                ));
            }
            Ok(())
        }
    }

    #[cfg(windows)]
    pub(super) fn user_sid() -> io::Result<String> {
        use windows_sys::Win32::System::Threading::GetCurrentProcess;
        // SAFETY: GetCurrentProcess returns a valid pseudo-handle.
        with_process_token(unsafe { GetCurrentProcess() }, token_user_sid)
    }

    #[cfg(windows)]
    fn with_process_token<T>(
        process: windows_sys::Win32::Foundation::HANDLE,
        f: impl FnOnce(windows_sys::Win32::Foundation::HANDLE) -> io::Result<T>,
    ) -> io::Result<T> {
        use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
        use windows_sys::Win32::Foundation::HANDLE;
        use windows_sys::Win32::Security::TOKEN_QUERY;
        use windows_sys::Win32::System::Threading::OpenProcessToken;

        let mut raw_token: HANDLE = std::ptr::null_mut();
        // SAFETY: `process` is valid and `raw_token` receives the opened token handle.
        if unsafe { OpenProcessToken(process, TOKEN_QUERY, &mut raw_token) } == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: OpenProcessToken succeeded.
        let token = unsafe { OwnedHandle::from_raw_handle(raw_token) };
        f(token.as_raw_handle())
    }

    #[cfg(windows)]
    fn token_is_elevated(token: windows_sys::Win32::Foundation::HANDLE) -> io::Result<bool> {
        use windows_sys::Win32::Security::{GetTokenInformation, TOKEN_ELEVATION, TokenElevation};

        let mut elevation = TOKEN_ELEVATION::default();
        let mut needed = 0u32;
        // SAFETY: `elevation` is writable with matching byte size.
        let ok = unsafe {
            GetTokenInformation(
                token,
                TokenElevation,
                std::ptr::addr_of_mut!(elevation).cast::<std::ffi::c_void>(),
                std::mem::size_of::<TOKEN_ELEVATION>() as u32,
                &mut needed,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(elevation.TokenIsElevated != 0)
    }

    #[cfg(windows)]
    fn token_user_sid(token: windows_sys::Win32::Foundation::HANDLE) -> io::Result<String> {
        use windows_sys::Win32::Foundation::{ERROR_INSUFFICIENT_BUFFER, LocalFree};
        use windows_sys::Win32::Security::Authorization::ConvertSidToStringSidW;
        use windows_sys::Win32::Security::{GetTokenInformation, TOKEN_USER, TokenUser};

        let mut needed = 0u32;
        // SAFETY: probing required buffer size for TokenUser.
        let _ =
            unsafe { GetTokenInformation(token, TokenUser, std::ptr::null_mut(), 0, &mut needed) };
        let err = io::Error::last_os_error();
        if needed == 0 && err.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(err);
        }
        let word_len = (needed as usize)
            .max(std::mem::size_of::<TOKEN_USER>())
            .div_ceil(std::mem::size_of::<usize>());
        let mut buf = vec![0usize; word_len];
        let buf_bytes = (word_len * std::mem::size_of::<usize>()) as u32;
        // SAFETY: `buf` is pointer-aligned and holds `buf_bytes` writable bytes.
        let ok = unsafe {
            GetTokenInformation(
                token,
                TokenUser,
                buf.as_mut_ptr().cast::<std::ffi::c_void>(),
                buf_bytes,
                &mut needed,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `buf` is usize-aligned and begins with a valid TOKEN_USER written by GetTokenInformation.
        let sid = unsafe {
            std::ptr::read_unaligned(buf.as_ptr().cast::<TOKEN_USER>())
                .User
                .Sid
        };
        let mut wide_ptr: *mut u16 = std::ptr::null_mut();
        // SAFETY: `sid` is valid for the lifetime of `buf`.
        if unsafe { ConvertSidToStringSidW(sid, &mut wide_ptr) } == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `wide_ptr` is NUL-terminated UTF-16 allocated by ConvertSidToStringSidW.
        let s = unsafe {
            let mut len = 0usize;
            while *wide_ptr.add(len) != 0 {
                len += 1;
            }
            let slice = std::slice::from_raw_parts(wide_ptr, len);
            let s = String::from_utf16_lossy(slice);
            LocalFree(wide_ptr.cast());
            s
        };
        Ok(s)
    }
}

#[cfg(all(test, windows))]
pub(crate) fn current_user_sid() -> io::Result<String> {
    transport::user_sid()
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    struct SocketDir(PathBuf);

    impl Drop for SocketDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn unix_daemon_lock_serializes_stale_socket_recovery() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let dir = SocketDir(
            std::env::temp_dir().join(format!("pi-mcp-o-{:x}-{nonce:x}", std::process::id())),
        );
        std::fs::create_dir(&dir.0).expect("test directory");
        let endpoint = dir.0.join("daemon.sock").into_os_string();
        let stale = std::os::unix::net::UnixListener::bind(&endpoint).expect("old socket");
        drop(stale);

        let owner = acquire_unix_daemon_lock(&endpoint).expect("first startup owns endpoint");
        cleanup_stale_unix_socket(&endpoint).await;
        let mut listener = transport::Listener::bind(&endpoint).expect("replacement socket");
        let socket_inode = std::fs::metadata(&endpoint).expect("socket metadata").ino();

        let competing_endpoint = endpoint.clone();
        let competing = std::thread::spawn(move || acquire_unix_daemon_lock(&competing_endpoint))
            .join()
            .expect("competing startup")
            .expect_err("second startup must stop before removing a live socket");
        assert_eq!(competing.kind(), io::ErrorKind::AddrInUse);
        assert_eq!(
            std::fs::metadata(&endpoint).expect("same socket").ino(),
            socket_inode
        );
        let client = transport::connect(&endpoint)
            .await
            .expect("first daemon reachable");
        let accepted = listener.accept().await.expect("first daemon accepts");
        drop((client, accepted, listener, owner));

        // A crashed owner also closes its descriptor; the next owner can recover its socket.
        let next_owner = acquire_unix_daemon_lock(&endpoint).expect("ownership released");
        cleanup_stale_unix_socket(&endpoint).await;
        let recovered = transport::Listener::bind(&endpoint).expect("next startup recovers");
        drop((recovered, next_owner));
        assert!(PathBuf::from(&endpoint).with_extension("lock").exists());
    }
}
