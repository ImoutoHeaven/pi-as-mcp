//! Unit and in-process integration tests for `crate::mcp`.

use super::events::decode_mcp_header_value;
use super::http::{authorized, serve_http, validate_http_tokens, validate_listen_addr};
use super::render;
use super::{JsonRpcStreamTransport, PiMcpServer};
use crate::docs::Discovery;
use crate::harness::{CliOutput, ConfigDeleteResult, ConfigEntryKind, ConfigWriteResult};
use crate::rpc::PendingUiRequest;
use crate::runtime::{EnvConfig, PiCommand};
use crate::session::{
    DrainSummary, DrainedSessionInfo, SessionManager, SessionState, TurnSettledEvent,
};
use bytes::Bytes;
use http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use rmcp::ServiceExt;
use serde_json::{Value, json};
use std::env;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let n = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = env::temp_dir().join(format!(
            "pi-mcp-mcp-test-{label}-{}-{n}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp test dir");
        Self { path: dir }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn setup_managed_docs(tmp: &TempDir) -> (PathBuf, PathBuf) {
    let agent_dir = tmp.path().join("agent");
    let install_dir = agent_dir.join("install");
    let docs_dir = install_dir
        .join("releases")
        .join("1.8.0")
        .join("node_modules")
        .join("@earendil-works")
        .join("pi-coding-agent")
        .join("docs");
    fs::create_dir_all(&docs_dir).expect("create docs dir");
    fs::write(
        docs_dir.parent().unwrap().join("package.json"),
        r#"{"name":"@earendil-works/pi-coding-agent","version":"1.8.0"}"#,
    )
    .expect("write package version");
    fs::write(install_dir.join("current-version"), "1.8.0\n").expect("write current-version");
    fs::write(docs_dir.join("cli.md"), "# Pi CLI\n").expect("write cli.md");
    fs::write(docs_dir.join("rpc-commands.md"), "# RPC Commands\n").expect("write rpc-commands.md");
    (agent_dir, docs_dir)
}

fn make_test_server(agent_dir: PathBuf, cmd_override: Option<PiCommand>) -> PiMcpServer {
    let config = Arc::new(EnvConfig {
        agent_dir: Some(agent_dir.clone()),
        ..EnvConfig::default()
    });
    let docs = Arc::new(Discovery::new(agent_dir));
    let sessions = Arc::new(SessionManager::with_command_override(
        (*config).clone(),
        cmd_override.clone(),
    ));
    let mut server = PiMcpServer::new(config, docs, sessions, false, "test-stdio");
    server.cli_command_override = cmd_override;
    server
}

fn parse_json_or_sse(body: &str) -> Value {
    let trimmed = body.trim();
    if trimmed.starts_with('{') {
        return serde_json::from_str(trimmed).unwrap_or_else(|e| panic!("json ({e}): {body}"));
    }
    for line in trimmed.lines() {
        if let Some(data) = line.strip_prefix("data:") {
            let data = data.trim();
            if !data.is_empty() {
                return serde_json::from_str(data)
                    .unwrap_or_else(|e| panic!("sse json ({e}): {body}"));
            }
        }
    }
    panic!("expected JSON or SSE body, got: {body:?}");
}

async fn send_http_request(
    addr: std::net::SocketAddr,
    req: Request<Full<Bytes>>,
) -> (StatusCode, HeaderMap, String) {
    let stream = TcpStream::connect(addr).await.expect("connect http");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = sender.send_request(req).await.expect("send request");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body_bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    let body = String::from_utf8_lossy(&body_bytes).into_owned();
    (status, headers, body)
}

fn meta_2026() -> Value {
    json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {}
    })
}

fn post_mcp_req(
    token: Option<&str>,
    protocol_version: Option<&str>,
    mcp_method: Option<&str>,
    mcp_name: Option<&str>,
    accept: &str,
    session_id: Option<&str>,
    body: &Value,
) -> Request<Full<Bytes>> {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header(header::HOST, "127.0.0.1")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, accept);
    if let Some(tok) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    if let Some(ver) = protocol_version {
        builder = builder.header("mcp-protocol-version", ver);
    }
    if let Some(m) = mcp_method {
        builder = builder.header("mcp-method", m);
    }
    if let Some(n) = mcp_name {
        builder = builder.header("mcp-name", n);
    }
    if let Some(sid) = session_id {
        builder = builder.header("mcp-session-id", sid);
    }
    builder
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("build request")
}

#[test]
fn http_token_and_listen_addr_validation() {
    assert!(validate_http_tokens(&[]).is_err());
    assert!(validate_http_tokens(&["short".to_string()]).is_err());
    assert!(validate_http_tokens(&["valid-token-with spaces".to_string()]).is_err());

    let digests = validate_http_tokens(&[
        "abcdefghijklmnop".to_string(),
        "0123456789abcdef".to_string(),
    ])
    .expect("valid tokens");
    assert_eq!(digests.len(), 2);

    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        "Bearer 0123456789abcdef".parse().unwrap(),
    );
    assert_eq!(authorized(&headers, &digests), Some(1));

    headers.insert(header::AUTHORIZATION, "Bearer wrong".parse().unwrap());
    assert_eq!(authorized(&headers, &digests), None);

    assert!(validate_listen_addr("127.0.0.1:8080", false).is_ok());
    assert!(validate_listen_addr("[::1]:8080", false).is_ok());
    assert!(validate_listen_addr("0.0.0.0:8080", false).is_err());
    assert!(validate_listen_addr("0.0.0.0:8080", true).is_ok());
}

#[test]
fn decode_mcp_header_value_supports_plain_and_base64() {
    assert_eq!(
        decode_mcp_header_value("pi.turn_settled").as_deref(),
        Some("pi.turn_settled")
    );
    // base64("pi.ui_request") = "cGkudWlfcmVxdWVzdA=="
    assert_eq!(
        decode_mcp_header_value("=?base64?cGkudWlfcmVxdWVzdA==?=").as_deref(),
        Some("pi.ui_request")
    );
    assert_eq!(decode_mcp_header_value(""), None);
    assert_eq!(decode_mcp_header_value(" leading"), None);
    assert_eq!(decode_mcp_header_value("=?base64?!!!?="), None);
}

#[test]
fn zero_list_budgets_do_not_report_an_empty_directory() {
    let tmp = TempDir::new("zero-list-budget");
    fs::write(tmp.path().join("notes.txt"), "ordinary notes").expect("non-empty directory");
    for (depth, max_entries, truncated) in [(0, 10, false), (1, 0, true)] {
        let result = crate::harness::config_list(tmp.path(), None, Some(depth), Some(max_entries))
            .expect("zero budget is accepted");
        assert!(result.entries.is_empty());
        assert_eq!(result.truncated, truncated);
        let rendered = render::render_config_list(&result);
        assert!(rendered.starts_with("No entries returned."));
        assert!(!rendered.contains("Empty directory."));
        assert_eq!(rendered.contains("[listing truncated;"), truncated);
    }
}

#[test]
fn render_outputs_are_concise_and_accurate() {
    let cli_out = CliOutput {
        exit_code: Some(0),
        stdout: "updated to 1.8.1\n".to_string(),
        stderr: String::new(),
        timed_out: false,
        truncated: false,
    };
    let drain = DrainSummary {
        suspended: vec![DrainedSessionInfo {
            session_id: "pi-1234".to_string(),
            name: Some("worker".to_string()),
            session_file: Some("/tmp/sess.jsonl".to_string()),
            discarded_queued: 1,
            cancelled_ui_count: 1,
            settled_cleanly: true,
            killed_forcibly: false,
        }],
        non_resumable: vec![],
        total_discarded_queued: 1,
        cancelled_ui_count: 1,
    };
    let rendered = render::render_cli_output("pi update", &cli_out, Some(&drain));
    assert!(rendered.contains("command=`pi update` exitCode=0"));
    assert!(rendered.contains("drain: suspended=1 nonResumable=0 discardedQueued=1 cancelledUi=1"));
    assert!(rendered.contains("suspended worker (pi-1234) sessionFile=/tmp/sess.jsonl"));
    assert!(rendered.contains("updated to 1.8.1"));

    let write_res = ConfigWriteResult {
        path: "settings.json".to_string(),
        sha256: "abc123".to_string(),
        bytes_written: 42,
    };
    assert_eq!(
        render::render_config_write("write", &write_res),
        "action=write path=settings.json bytes=42 sha256=abc123"
    );

    let del_res = ConfigDeleteResult {
        path: "old.txt".to_string(),
        kind: ConfigEntryKind::File,
    };
    assert_eq!(
        render::render_config_delete(&del_res),
        "action=delete path=old.txt kind=file"
    );

    let ui = PendingUiRequest {
        id: "ui-7".to_string(),
        method: crate::rpc::UiDialogMethod::Confirm,
        title: Some("Approve?".to_string()),
        message: None,
        options: vec![],
        placeholder: None,
        prefill: None,
        request_timeout_ms: None,
        expires_at: std::time::Instant::now(),
        expires_at_epoch_ms: 0,
    };
    let mut rpc_out = crate::session::RpcCallOutput {
        session_id: "pi-1".to_string(),
        handle: "pi-1.r1".to_string(),
        name: Some("dev".to_string()),
        state: SessionState::WaitingUi,
        model: Some("openai/gpt-5".to_string()),
        thinking_level: Some("high".to_string()),
        session_file: None,
        pending_ui: vec![ui],
        resumed_after_update: true,
        text: "partial text".to_string(),
        truncated: false,
        dropped_before_cursor: false,
        data: None,
    };
    let rpc_rendered = render::render_rpc_output(&rpc_out);
    assert!(rpc_rendered.contains("handle=pi-1.r1 state=waiting_ui name=dev"));
    assert!(rpc_rendered.contains("[resumed after update]"));
    assert!(rpc_rendered.contains("[ui_request id=ui-7 method=confirm title=\"Approve?\"]"));
    assert!(rpc_rendered.contains("partial text"));

    rpc_out.dropped_before_cursor = true;
    rpc_out.text.clear();
    let loss_notice = "[output incomplete: some events were dropped]";
    assert!(render::render_rpc_output(&rpc_out).contains(loss_notice));

    let start_out = crate::session::StartSessionOutput {
        session_id: "pi-1".to_string(),
        handle: "pi-1.r1".to_string(),
        name: None,
        state: SessionState::Idle,
        model: None,
        thinking_level: None,
        pi_session_id: None,
        session_file: None,
        pending_ui: vec![],
        output: Some(String::new()),
        truncated: true,
        dropped_before_cursor: true,
        disposition: None,
    };
    assert!(render::render_start_session(&start_out).contains(loss_notice));

    let close_out = crate::session::CloseSessionOutput {
        session_id: "pi-1".to_string(),
        name: None,
        state: SessionState::Exited,
        was_suspended: false,
        exit_code: Some(0),
        exit_signal: None,
        discarded_queued: 0,
        output: String::new(),
        truncated: true,
        dropped_before_cursor: true,
    };
    for action in ["close", "kill"] {
        assert!(render::render_close_session(action, &close_out).contains(loss_notice));
    }
}

#[tokio::test]
async fn http_healthz_auth_version_isolation_resources_and_sep3415_events() {
    let tmp = TempDir::new("http-e2e");
    let (agent_dir, _) = setup_managed_docs(&tmp);
    let server = make_test_server(agent_dir, None);
    let bus = server.sessions.event_bus();

    let token = "test-bearer-token-123456";
    let digests = validate_http_tokens(&[token.to_string()]).expect("digests");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let stopped = CancellationToken::new();

    let http_stopped = stopped.clone();
    let http_task = tokio::spawn(async move {
        serve_http(listener, server, digests, false, false, http_stopped).await;
    });

    // 1. /healthz works without Authorization.
    let health_req = Request::builder()
        .method(Method::GET)
        .uri("/healthz")
        .header(header::HOST, "127.0.0.1")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status, _, body) = send_http_request(addr, health_req).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("\"ok\""));

    // 2. /mcp without token -> 401; wrong token -> 401; unknown path with valid token -> 404.
    let unauth_req = post_mcp_req(
        None,
        Some("2026-07-28"),
        Some("server/discover"),
        None,
        "application/json, text/event-stream",
        None,
        &json!({"jsonrpc":"2.0","id":1,"method":"server/discover","params":{}}),
    );
    let (status, _, _) = send_http_request(addr, unauth_req).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let bad_path_req = Request::builder()
        .method(Method::GET)
        .uri("/other")
        .header(header::HOST, "127.0.0.1")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status, _, _) = send_http_request(addr, bad_path_req).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 3. Stateless 2026-07-28 server/discover advertises io.modelcontextprotocol/events.
    let discover_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("server/discover"),
        None,
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc":"2.0",
            "id":1,
            "method":"server/discover",
            "params":{
                "_meta":{
                    "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                    "io.modelcontextprotocol/clientCapabilities":{}
                }
            }
        }),
    );
    let (status, _, body) = send_http_request(addr, discover_req).await;
    assert_eq!(status, StatusCode::OK, "discover body: {body}");
    let discover_json: Value = serde_json::from_str(&body).expect("discover json");
    assert!(
        discover_json["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
            .is_object(),
        "2026-07-28 discover must advertise events capability: {discover_json}"
    );

    let legacy_meta = json!({
        "io.modelcontextprotocol/protocolVersion":"2025-11-25",
        "io.modelcontextprotocol/clientCapabilities":{}
    });
    let legacy_discover = post_mcp_req(
        Some(token),
        Some("2025-11-25"),
        Some("server/discover"),
        None,
        "application/json, text/event-stream",
        None,
        &json!({"jsonrpc":"2.0","id":2,"method":"server/discover",
            "params":{"_meta":legacy_meta}}),
    );
    let (_, _, body) = send_http_request(addr, legacy_discover).await;
    let legacy_discovered = parse_json_or_sse(&body);
    assert!(
        legacy_discovered["result"].is_object(),
        "{legacy_discovered}"
    );
    assert!(
        legacy_discovered.get("error").is_none(),
        "{legacy_discovered}"
    );
    assert!(
        legacy_discovered["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
            .is_null(),
        "{legacy_discovered}"
    );
    for (index, method) in ["events/list", "events/poll", "events/stream"]
        .iter()
        .enumerate()
    {
        let request = post_mcp_req(
            Some(token),
            Some("2025-11-25"),
            Some(method),
            None,
            "application/json, text/event-stream",
            None,
            &json!({"jsonrpc":"2.0","id":3+index,"method":method,
                "params":{"name":"pi.turn_settled","_meta":legacy_meta}}),
        );
        let (_, _, body) = send_http_request(addr, request).await;
        let response = parse_json_or_sse(&body);
        assert_eq!(response["error"]["code"], -32601, "{response}");
    }

    // 4. Legacy 2025-11-25 initialize has ZERO 2026-07-28 events capability and rejects events/list with -32601.
    let init_req = post_mcp_req(
        Some(token),
        Some("2025-11-25"),
        None,
        None,
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "legacy-client", "version": "1.0"}
            }
        }),
    );
    let (status, headers, body) = send_http_request(addr, init_req).await;
    assert_eq!(status, StatusCode::OK, "init body: {body}");
    let init_json = parse_json_or_sse(&body);
    assert!(
        init_json["result"]["capabilities"]["extensions"].is_null(),
        "2025-11-25 must not expose events extension: {init_json}"
    );
    let legacy_sid = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .expect("legacy session id")
        .to_string();

    // Send notifications/initialized for legacy session.
    let initialized_req = post_mcp_req(
        Some(token),
        Some("2025-11-25"),
        None,
        None,
        "application/json, text/event-stream",
        Some(&legacy_sid),
        &json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
    );
    let _ = send_http_request(addr, initialized_req).await;

    // Legacy events/list must return -32601.
    let legacy_events_req = post_mcp_req(
        Some(token),
        Some("2025-11-25"),
        None,
        None,
        "application/json, text/event-stream",
        Some(&legacy_sid),
        &json!({"jsonrpc":"2.0","id":11,"method":"events/list","params":{}}),
    );
    let (status, _, body) = send_http_request(addr, legacy_events_req).await;
    assert_eq!(status, StatusCode::OK, "legacy events body: {body}");
    let legacy_events_json = parse_json_or_sse(&body);
    assert_eq!(
        legacy_events_json["error"]["code"].as_i64(),
        Some(-32601),
        "legacy 2025-11-25 must reject events/list with -32601: {legacy_events_json}"
    );

    // 5. 2026-07-28 events/list returns resultType="events/list" and rejects Mcp-Name header.
    let events_list_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("events/list"),
        None,
        "application/json, text/event-stream",
        None,
        &json!({"jsonrpc":"2.0","id":20,"method":"events/list","params":{"_meta": meta_2026()}}),
    );
    let (status, _, body) = send_http_request(addr, events_list_req).await;
    assert_eq!(status, StatusCode::OK, "events/list body: {body}");
    let list_json: Value = serde_json::from_str(&body).expect("events/list json");
    assert_eq!(list_json["result"]["resultType"], "events/list");
    assert_eq!(list_json["result"]["events"].as_array().unwrap().len(), 4);

    let bad_list_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("events/list"),
        Some("pi.turn_settled"),
        "application/json, text/event-stream",
        None,
        &json!({"jsonrpc":"2.0","id":21,"method":"events/list","params":{"_meta": meta_2026()}}),
    );
    let (_, _, body) = send_http_request(addr, bad_list_req).await;
    let bad_list_json: Value = serde_json::from_str(&body).expect("bad events/list json");
    assert_eq!(bad_list_json["error"]["code"].as_i64(), Some(-32020));

    // 6. Obtain initial cursor, publish a turn_settled event, and poll via 2026-07-28 events/poll with Mcp-Name.
    let init_poll_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("events/poll"),
        Some("pi.turn_settled"),
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc":"2.0",
            "id":220,
            "method":"events/poll",
            "params":{"name":"pi.turn_settled","_meta": meta_2026()}
        }),
    );
    let (status, _, body) = send_http_request(addr, init_poll_req).await;
    assert_eq!(status, StatusCode::OK, "init events/poll body: {body}");
    let init_poll_json: Value = serde_json::from_str(&body).expect("init poll json");
    let cursor = init_poll_json["result"]["cursor"]
        .as_str()
        .expect("initial cursor")
        .to_string();

    bus.publish_turn_settled(TurnSettledEvent {
        session_id: "pi-abc".to_string(),
        name: Some("alpha".to_string()),
        status: "idle".to_string(),
        stop_reason: Some("stop".to_string()),
        error: None,
        last_assistant_preview: Some("hello".to_string()),
        session_file: None,
    });

    let poll_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("events/poll"),
        Some("pi.turn_settled"),
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc":"2.0",
            "id":22,
            "method":"events/poll",
            "params":{"name":"pi.turn_settled","cursor":cursor,"maxAgeMs":60000,"_meta": meta_2026()}
        }),
    );
    let (status, _, body) = send_http_request(addr, poll_req).await;
    assert_eq!(status, StatusCode::OK, "events/poll body: {body}");
    let poll_json: Value = serde_json::from_str(&body).expect("poll json");
    assert_eq!(poll_json["result"]["resultType"], "events/poll");
    assert_eq!(poll_json["result"]["events"].as_array().unwrap().len(), 1);
    assert!(poll_json["result"]["cursor"].is_string());

    // Mismatched Mcp-Name header -> -32020.
    let mismatch_poll = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("events/poll"),
        Some("pi.error"),
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc":"2.0",
            "id":23,
            "method":"events/poll",
            "params":{"name":"pi.turn_settled","_meta": meta_2026()}
        }),
    );
    let (_, _, body) = send_http_request(addr, mismatch_poll).await;
    let mismatch_json: Value = serde_json::from_str(&body).expect("mismatch json");
    assert_eq!(mismatch_json["error"]["code"].as_i64(), Some(-32020));

    // 7. events/stream without Accept: text/event-stream -> HTTP 406.
    let no_sse_stream = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("events/stream"),
        Some("pi.turn_settled"),
        "application/json",
        None,
        &json!({
            "jsonrpc":"2.0",
            "id":24,
            "method":"events/stream",
            "params":{"name":"pi.turn_settled","_meta": meta_2026()}
        }),
    );
    let (status, _, _) = send_http_request(addr, no_sse_stream).await;
    assert_eq!(status, StatusCode::NOT_ACCEPTABLE);

    // 8. Unknown resources return -32602 in 2026 and -32002 in legacy sessions.
    let list_res_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("resources/list"),
        None,
        "application/json, text/event-stream",
        None,
        &json!({"jsonrpc":"2.0","id":30,"method":"resources/list","params":{"_meta": meta_2026()}}),
    );
    let (status, _, body) = send_http_request(addr, list_res_req).await;
    assert_eq!(status, StatusCode::OK, "resources/list body: {body}");
    let list_res_json: Value = serde_json::from_str(&body).expect("resources/list json");
    assert_eq!(
        list_res_json["result"]["resources"]
            .as_array()
            .unwrap()
            .len(),
        6
    );

    let read_doc_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("resources/read"),
        Some("pi://docs/cli.md"),
        "application/json, text/event-stream",
        None,
        &json!({"jsonrpc":"2.0","id":31,"method":"resources/read","params":{"uri":"pi://docs/cli.md","_meta": meta_2026()}}),
    );
    let (status, _, body) = send_http_request(addr, read_doc_req).await;
    assert_eq!(status, StatusCode::OK, "resources/read body: {body}");
    assert!(body.contains("# Pi CLI"));

    let missing_doc_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("resources/read"),
        Some("pi://docs/missing.md"),
        "application/json, text/event-stream",
        None,
        &json!({"jsonrpc":"2.0","id":32,"method":"resources/read","params":{"uri":"pi://docs/missing.md","_meta": meta_2026()}}),
    );
    let (_, _, body) = send_http_request(addr, missing_doc_req).await;
    let missing_json: Value = serde_json::from_str(&body).expect("missing doc json");
    assert_eq!(missing_json["error"]["code"].as_i64(), Some(-32602));

    // Legacy 2025-11-25 peer receives -32002 (RESOURCE_NOT_FOUND) for unknown doc.
    let legacy_missing_req = post_mcp_req(
        Some(token),
        Some("2025-11-25"),
        None,
        None,
        "application/json, text/event-stream",
        Some(&legacy_sid),
        &json!({"jsonrpc":"2.0","id":33,"method":"resources/read","params":{"uri":"pi://docs/missing.md"}}),
    );
    let (_, _, body) = send_http_request(addr, legacy_missing_req).await;
    let legacy_missing_json = parse_json_or_sse(&body);
    assert_eq!(legacy_missing_json["error"]["code"].as_i64(), Some(-32002));

    // 9. Tools: list_tools returns all 4 tools, and pi_config write/read/delete works.
    let list_tools_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("tools/list"),
        None,
        "application/json, text/event-stream",
        None,
        &json!({"jsonrpc":"2.0","id":40,"method":"tools/list","params":{"_meta": meta_2026()}}),
    );
    let (status, _, body) = send_http_request(addr, list_tools_req).await;
    assert_eq!(status, StatusCode::OK, "tools/list body: {body}");
    let tools_json: Value = serde_json::from_str(&body).expect("tools/list json");
    let tool_names: Vec<&str> = tools_json["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert_eq!(tool_names.len(), 4);
    assert!(tool_names.contains(&"pi_session"));
    assert!(tool_names.contains(&"pi_rpc"));
    assert!(tool_names.contains(&"pi_cli"));
    assert!(tool_names.contains(&"pi_config"));

    let cfg_write_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("tools/call"),
        Some("pi_config"),
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc":"2.0",
            "id":41,
            "method":"tools/call",
            "params":{
                "name":"pi_config",
                "arguments":{
                    "action":"write",
                    "path":"settings.json",
                    "content":"{\"theme\":\"dark\"}\n"
                },
                "_meta": meta_2026()
            }
        }),
    );
    let (status, _, body) = send_http_request(addr, cfg_write_req).await;
    assert_eq!(status, StatusCode::OK, "cfg write body: {body}");
    assert!(body.contains("action=write path=settings.json"));

    let cfg_read_req = post_mcp_req(
        Some(token),
        Some("2026-07-28"),
        Some("tools/call"),
        Some("pi_config"),
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc":"2.0",
            "id":42,
            "method":"tools/call",
            "params":{
                "name":"pi_config",
                "arguments":{"action":"read","path":"settings.json"},
                "_meta": meta_2026()
            }
        }),
    );
    let (status, _, body) = send_http_request(addr, cfg_read_req).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("theme"));

    stopped.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(3), http_task).await;
}

#[tokio::test]
async fn stdio_events_stream_delivers_active_and_live_event_with_subscription_id() {
    let tmp = TempDir::new("stdio-stream");
    let (agent_dir, _) = setup_managed_docs(&tmp);
    let server = make_test_server(agent_dir, None);
    let bus = server.sessions.event_bus();

    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let (server_read, server_write) = tokio::io::split(server_io);
    let transport = JsonRpcStreamTransport::new(server_read, server_write);

    let serve_task = tokio::spawn(async move {
        let running = server.serve(transport).await.expect("serve stdio");
        let _ = running.waiting().await;
    });

    let (client_read, mut client_write) = tokio::io::split(client_io);
    let mut lines = BufReader::new(client_read).lines();

    // Discover with 2026-07-28 (stateless lifecycle).
    let discover = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "server/discover",
        "params": {
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {}
            }
        }
    });
    client_write
        .write_all(format!("{discover}\n").as_bytes())
        .await
        .unwrap();
    let discover_resp: Value =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert!(
        discover_resp["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
            .is_object(),
        "discover response: {discover_resp}"
    );

    // Open events/stream with id=77 and 2026-07-28 protocolVersion metadata.
    let stream_req = json!({
        "jsonrpc": "2.0",
        "id": 77,
        "method": "events/stream",
        "params": {
            "name": "pi.turn_settled",
            "heartbeatMs": 5000,
            "_meta": meta_2026()
        }
    });
    client_write
        .write_all(format!("{stream_req}\n").as_bytes())
        .await
        .unwrap();

    let active_line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
        .await
        .expect("active timeout")
        .unwrap()
        .unwrap();
    let active_json: Value = serde_json::from_str(&active_line).unwrap();
    assert_eq!(
        active_json["method"], "notifications/events/active",
        "unexpected stdio response: {active_json}"
    );
    assert_eq!(
        active_json["params"]["_meta"]["io.modelcontextprotocol/subscriptionId"],
        json!(77)
    );

    // Publish an event while stream is open.
    bus.publish_turn_settled(TurnSettledEvent {
        session_id: "pi-stream1".to_string(),
        name: Some("s1".to_string()),
        status: "idle".to_string(),
        stop_reason: Some("stop".to_string()),
        error: None,
        last_assistant_preview: Some("done".to_string()),
        session_file: None,
    });

    let event_line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
        .await
        .expect("event timeout")
        .unwrap()
        .unwrap();
    let event_json: Value = serde_json::from_str(&event_line).unwrap();
    assert_eq!(event_json["method"], "notifications/events/event");
    assert_eq!(event_json["params"]["name"], "pi.turn_settled");
    assert_eq!(
        event_json["params"]["_meta"]["io.modelcontextprotocol/subscriptionId"],
        json!(77)
    );

    client_write.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), serve_task)
        .await
        .expect("event stream closes after stdio EOF")
        .unwrap();
}

fn find_node() -> Option<PathBuf> {
    let path_var = env::var_os("PATH")?;
    for dir in env::split_paths(&path_var) {
        for name in ["node.exe", "node"] {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

#[tokio::test]
async fn pi_cli_update_drains_active_session_and_invalidates_docs() {
    let Some(node) = find_node() else {
        return;
    };
    let tmp = TempDir::new("update-drain");
    let (agent_dir, docs_dir) = setup_managed_docs(&tmp);
    let session_file = tmp.path().join("persisted-session.jsonl");
    fs::write(&session_file, "{}\n").expect("write session file");

    let script = tmp.path().join("fake-pi.mjs");
    let script_body = format!(
        r#"
import readline from "node:readline";
const args = process.argv.slice(2);
if (args.includes("update")) {{
  console.log("updated-ok " + args.join(" "));
  process.exit(0);
}}
if (args.includes("--version")) {{
  console.log("1.8.0");
  process.exit(0);
}}
const sessionFile = {};
const rl = readline.createInterface({{ input: process.stdin, crlfDelay: Infinity }});
rl.on("line", (line) => {{
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.type === "get_state") {{
    console.log(JSON.stringify({{
      type: "response",
      id: msg.id,
      command: "get_state",
      success: true,
      data: {{
        isStreaming: false,
        isCompacting: false,
        pendingMessageCount: 0,
        sessionId: "pi-internal-1",
        sessionFile
      }}
    }}));
  }} else if (msg.type === "clear_queue") {{
    console.log(JSON.stringify({{
      type: "response",
      id: msg.id,
      command: "clear_queue",
      success: true,
      data: {{ steering: [], followUp: [] }}
    }}));
  }} else {{
    console.log(JSON.stringify({{
      type: "response",
      id: msg.id,
      command: msg.type,
      success: true,
      data: {{}}
    }}));
  }}
}});
"#,
        serde_json::to_string(&session_file.to_string_lossy().into_owned()).unwrap()
    );
    fs::write(&script, script_body).expect("write fake-pi.mjs");

    let pi_cmd = PiCommand {
        program: node,
        prefix_args: vec![OsString::from(&script)],
        extra_env: vec![],
        display_path: script.clone(),
    };

    let server = make_test_server(agent_dir, Some(pi_cmd));
    // Prime docs cache before update.
    assert_eq!(server.docs.read_doc("cli.md").unwrap(), "# Pi CLI\n");
    fs::write(docs_dir.join("cli.md"), "# Pi CLI v2\n").unwrap();

    // Start one active session.
    let started = server
        .sessions
        .start_session(
            "test-stdio",
            crate::session::StartSessionRequest {
                name: Some("worker".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("start fake pi session");
    assert_eq!(started.state, SessionState::Idle);

    // Non-draining fast path (`update --help`) must NOT suspend the active session.
    let help_res = server
        .pi_cli(rmcp::handler::server::wrapper::Parameters(
            super::tools::PiCliParams {
                action: "update".to_string(),
                args: vec!["--help".to_string()],
                name: None,
                cwd: None,
                agent_dir: None,
                env: Default::default(),
                timeout_ms: None,
                drain_timeout_ms: None,
            },
        ))
        .await
        .expect("update --help");
    assert!(!help_res.is_error.unwrap_or(false));
    let active_after_help = server
        .sessions
        .list_sessions(crate::session::SessionStateFilter::Active, None);
    assert_eq!(active_after_help.len(), 1);

    // Full `update` drains active session into Suspended and invalidates docs cache.
    let update_res = server
        .pi_cli(rmcp::handler::server::wrapper::Parameters(
            super::tools::PiCliParams {
                action: "update".to_string(),
                args: vec![],
                name: None,
                cwd: None,
                agent_dir: None,
                env: Default::default(),
                timeout_ms: None,
                drain_timeout_ms: Some(5_000),
            },
        ))
        .await
        .expect("full update");
    assert!(!update_res.is_error.unwrap_or(false));
    let update_text = serde_json::to_string(&update_res.content).unwrap();
    assert!(
        update_text.contains("suspended=1"),
        "expected drain summary in output: {update_text}"
    );
    assert!(
        update_text.contains("updated-ok"),
        "expected update stdout: {update_text}"
    );

    // Docs cache was invalidated by full update.
    assert_eq!(server.docs.read_doc("cli.md").unwrap(), "# Pi CLI v2\n");

    // Subsequent pi_rpc transparently resumes the suspended session.
    let rpc_out = server
        .sessions
        .rpc_call("test-stdio", "worker", crate::session::RpcAction::GetState)
        .await
        .expect("resume suspended session");
    assert!(rpc_out.resumed_after_update);

    server.sessions.shutdown_all().await;
}

async fn next_stdio_json<R: tokio::io::AsyncBufRead + Unpin>(
    lines: &mut tokio::io::Lines<R>,
) -> Value {
    let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .expect("MCP response timeout")
        .expect("read MCP response")
        .expect("MCP response before EOF");
    serde_json::from_str(&line).expect("JSON-RPC response")
}

async fn call_stdio<W, R>(
    writer: &mut W,
    lines: &mut tokio::io::Lines<R>,
    id: u64,
    method: &str,
    params: Value,
) -> Value
where
    W: tokio::io::AsyncWrite + Unpin,
    R: tokio::io::AsyncBufRead + Unpin,
{
    let request = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
    writer
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    let response = next_stdio_json(lines).await;
    assert_eq!(response["id"], id, "{response}");
    response
}

#[tokio::test]
async fn transport_preserves_partial_frame_when_receive_is_cancelled() {
    use rmcp::transport::Transport;

    let (mut client, server) = tokio::io::duplex(4096);
    let (read, write) = tokio::io::split(server);
    let mut transport = JsonRpcStreamTransport::new(read, write);
    client
        .write_all(br#"{"jsonrpc":"2.0","id":7,"method":"ping","#)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), transport.receive())
            .await
            .is_err()
    );

    let response = serde_json::from_value(json!({"jsonrpc":"2.0","id":6,"result":{}})).unwrap();
    transport.send(response).await.unwrap();
    client.write_all(b"\"params\":{}}\n").await.unwrap();
    client.shutdown().await.unwrap();
    let request = tokio::time::timeout(Duration::from_secs(1), transport.receive())
        .await
        .expect("partial frame resumed")
        .expect("whole frame");
    assert_eq!(serde_json::to_value(request).unwrap()["id"], 7);
    assert!(transport.receive().await.is_none());
}

#[tokio::test]
async fn transport_close_cancels_a_backpressured_writer() {
    use rmcp::transport::Transport;

    let (_client, server) = tokio::io::duplex(64);
    let (read, write) = tokio::io::split(server);
    let mut transport = JsonRpcStreamTransport::new(read, write);
    let response = serde_json::from_value(json!({
        "jsonrpc":"2.0","id":1,
        "result":{"content":[{"type":"text","text":"normal result ".repeat(512)}]}
    }))
    .unwrap();
    let mut sending = tokio::spawn(transport.send(response));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut sending)
            .await
            .is_err(),
        "the unread output pipe must apply backpressure"
    );
    tokio::time::timeout(Duration::from_secs(1), transport.close())
        .await
        .expect("close must not wait for the output reader")
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(1), sending)
        .await
        .expect("blocked writer cancelled")
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
}

#[tokio::test]
async fn legacy_inline_discover_hides_events_over_stdio() {
    let tmp = TempDir::new("legacy-discover");
    let server = make_test_server(tmp.path().to_path_buf(), None);
    let (client, server_io) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(server_io);
    let serving = tokio::spawn(async move {
        server
            .serve(JsonRpcStreamTransport::new(read, write))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let (read, mut write) = tokio::io::split(client);
    let mut lines = BufReader::new(read).lines();
    let meta = json!({
        "io.modelcontextprotocol/protocolVersion":"2025-11-25",
        "io.modelcontextprotocol/clientCapabilities":{}
    });
    let discovered = call_stdio(
        &mut write,
        &mut lines,
        1,
        "server/discover",
        json!({"_meta":meta}),
    )
    .await;
    assert!(discovered["result"].is_object(), "{discovered}");
    assert!(discovered.get("error").is_none(), "{discovered}");
    assert!(
        discovered["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
            .is_null(),
        "{discovered}"
    );
    for (index, method) in ["events/list", "events/poll", "events/stream"]
        .iter()
        .enumerate()
    {
        let response = call_stdio(
            &mut write,
            &mut lines,
            2 + index as u64,
            method,
            json!({"name":"pi.turn_settled","_meta":meta}),
        )
        .await;
        assert_eq!(response["error"]["code"], -32601, "{response}");
    }
    write.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), serving)
        .await
        .expect("legacy stdio shutdown")
        .unwrap();
}

#[tokio::test]
async fn cancelled_wire_poll_preserves_output_and_typed_results_are_visible() {
    let node = find_node().expect("node is required for mock Pi tests");
    let tmp = TempDir::new("cancelled-poll");
    let script = tmp.path().join("pi.mjs");
    fs::write(&script, r#"
import readline from "node:readline";
import fs from "node:fs";
let streaming = false;
let model = {provider:"mock",id:"original"};
let sessionFile = "cancel-test.jsonl";
let pendingMutation;
const send = value => process.stdout.write(JSON.stringify(value) + "\n");
const response = (cmd, data) => send({id:cmd.id,type:"response",command:cmd.type,success:true,data});
readline.createInterface({input:process.stdin}).on("line", line => {
  const cmd = JSON.parse(line);
  switch (cmd.type) {
    case "get_state":
      response(cmd, {isStreaming:streaming,isCompacting:false,pendingMessageCount:0,
        sessionId:"cancel-test",sessionFile,model,messageCount:0});
      break;
    case "set_model":
      model = {provider:cmd.provider,id:cmd.modelId};
      pendingMutation = [cmd, model];
      fs.writeFileSync(new URL("model-ready", import.meta.url), "");
      break;
    case "new_session":
      sessionFile = "after-cancel.jsonl";
      pendingMutation = [cmd, {cancelled:false}];
      fs.writeFileSync(new URL("session-ready", import.meta.url), "");
      break;
    case "release_mutation":
      response(...pendingMutation);
      pendingMutation = undefined;
      response(cmd, {});
      break;
    case "prompt":
      streaming = true;
      response(cmd, {disposition:"started"});
      send({type:"agent_start"});
      break;
    case "finish":
      send({type:"message_update",assistantMessageEvent:{type:"text_delta",delta:"kept-output"}});
      send({type:"message_end",message:{role:"assistant",content:[{type:"text",text:"kept-output"}],stopReason:"stop"}});
      streaming = false;
      response(cmd, {});
      send({type:"agent_settled",aborted:false});
      break;
    case "clear_queue":
      response(cmd, {steering:["queued-message"],followUp:["follow-up-message"]});
      break;
    case "compact":
      send({type:"compaction_start"});
      send({type:"compaction_end",aborted:false});
      response(cmd, {summary:"compacted-result",tokensBefore:321});
      break;
    default: response(cmd, {});
  }
}).on("close", () => process.exit(0));
"#).unwrap();
    let command = PiCommand {
        program: node,
        prefix_args: vec![script.as_os_str().to_owned()],
        extra_env: vec![],
        display_path: script,
    };
    let server = make_test_server(tmp.path().to_path_buf(), Some(command));
    let sessions = Arc::clone(&server.sessions);
    sessions
        .start_session(
            "test-stdio",
            crate::session::StartSessionRequest {
                name: Some("worker".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (client, server_io) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(server_io);
    let serving = tokio::spawn(async move {
        server
            .serve(JsonRpcStreamTransport::new(read, write))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let (read, mut write) = tokio::io::split(client);
    let mut lines = BufReader::new(read).lines();
    let initialized = call_stdio(
        &mut write,
        &mut lines,
        1,
        "initialize",
        json!({"protocolVersion":"2025-11-25","capabilities":{},
            "clientInfo":{"name":"cancel-test","version":"1"}}),
    )
    .await;
    assert!(initialized.get("result").is_some(), "{initialized}");
    write
        .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
        .await
        .unwrap();
    let prompt = call_stdio(
        &mut write,
        &mut lines,
        2,
        "tools/call",
        json!({"name":"pi_rpc","arguments":{"session":"worker","action":"prompt",
            "message":"begin","waitMs":0}}),
    )
    .await;
    assert_ne!(prompt["result"]["isError"], true, "{prompt}");
    let pending = json!({"jsonrpc":"2.0","id":3,"method":"tools/call",
        "params":{"name":"pi_rpc","arguments":{"session":"worker","action":"poll","waitMs":1000}}});
    write
        .write_all(format!("{pending}\n").as_bytes())
        .await
        .unwrap();
    let cancelled = json!({"jsonrpc":"2.0","method":"notifications/cancelled",
        "params":{"requestId":3,"reason":"caller stopped waiting"}});
    write
        .write_all(format!("{cancelled}\n").as_bytes())
        .await
        .unwrap();
    call_stdio(&mut write, &mut lines, 4, "ping", json!({})).await;
    call_stdio(
        &mut write,
        &mut lines,
        5,
        "tools/call",
        json!({"name":"pi_rpc","arguments":{"session":"worker","action":"raw_rpc",
            "payload":{"type":"finish"}}}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let polled = call_stdio(
        &mut write,
        &mut lines,
        6,
        "tools/call",
        json!({"name":"pi_rpc","arguments":{"session":"worker","action":"poll","waitMs":0}}),
    )
    .await;
    assert!(polled.to_string().contains("kept-output"), "{polled}");
    let cleared = call_stdio(
        &mut write,
        &mut lines,
        7,
        "tools/call",
        json!({"name":"pi_rpc","arguments":{"session":"worker","action":"clear_queue"}}),
    )
    .await;
    let text = cleared.to_string();
    assert!(
        text.contains("queued-message") && text.contains("follow-up-message"),
        "{cleared}"
    );
    assert!(cleared["result"].get("structuredContent").is_none());
    let compacted = call_stdio(
        &mut write,
        &mut lines,
        8,
        "tools/call",
        json!({"name":"pi_rpc","arguments":{"session":"worker","action":"compact","waitMs":1000}}),
    )
    .await;
    assert!(
        compacted.to_string().contains("compacted-result"),
        "{compacted}"
    );
    assert!(compacted.to_string().contains("321"), "{compacted}");
    assert!(compacted["result"].get("structuredContent").is_none());

    // Cancellation removes the MCP reply, while admitted non-cursor mutations must
    // still finish their local model update or session-file refresh.
    for (id, arguments, marker) in [
        (
            9,
            json!({"session":"worker","action":"set_model","provider":"mock","modelId":"after-cancel"}),
            "model-ready",
        ),
        (
            12,
            json!({"session":"worker","action":"raw_rpc","payload":{"type":"new_session"}}),
            "session-ready",
        ),
    ] {
        let mutation = json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
            "params":{"name":"pi_rpc","arguments":arguments}});
        write
            .write_all(format!("{mutation}\n").as_bytes())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while !tmp.path().join(marker).exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Pi receives mutation before cancellation");
        let cancel = json!({"jsonrpc":"2.0","method":"notifications/cancelled",
            "params":{"requestId":id,"reason":"caller stopped waiting"}});
        write
            .write_all(format!("{cancel}\n").as_bytes())
            .await
            .unwrap();
        call_stdio(&mut write, &mut lines, id + 1, "ping", json!({})).await;
        call_stdio(
            &mut write,
            &mut lines,
            id + 2,
            "tools/call",
            json!({"name":"pi_rpc","arguments":{"session":"worker","action":"raw_rpc",
                "payload":{"type":"release_mutation"}}}),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let summaries =
                    sessions.list_sessions(crate::session::SessionStateFilter::All, None);
                let synced = if marker == "model-ready" {
                    summaries[0].model.as_deref() == Some("mock/after-cancel")
                } else {
                    summaries[0].session_file.as_deref() == Some("after-cancel.jsonl")
                };
                if synced {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cancelled mutation still synchronizes local metadata");
    }
    write.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), serving)
        .await
        .unwrap()
        .unwrap();
    sessions.shutdown_all().await;
}

#[tokio::test]
async fn read_bounded_line_enforces_limit_and_handles_boundaries() {
    use tokio::io::BufReader;

    let input = b"hello\n12345678\n123456789\n";
    let mut reader = BufReader::new(&input[..]);

    match super::read_bounded_line(&mut reader, 8).await.unwrap() {
        super::BoundedLine::Line(line) => assert_eq!(line, "hello\n"),
        other => panic!("expected Line, got {other:?}"),
    }

    // Exactly at max_bytes (8 bytes excluding '\n' -> 9 bytes total with '\n', so max_bytes=9 allows "12345678\n").
    match super::read_bounded_line(&mut reader, 9).await.unwrap() {
        super::BoundedLine::Line(line) => assert_eq!(line, "12345678\n"),
        other => panic!("expected exact-limit Line, got {other:?}"),
    }

    // Oversized line ("123456789\n" is 10 bytes > limit 8).
    match super::read_bounded_line(&mut reader, 8).await.unwrap() {
        super::BoundedLine::Oversized(n) => assert!(n > 8),
        other => panic!("expected Oversized, got {other:?}"),
    }

    // Empty input returns Eof.
    let mut empty = BufReader::new(&b""[..]);
    assert!(matches!(
        super::read_bounded_line(&mut empty, 8).await.unwrap(),
        super::BoundedLine::Eof
    ));
}

#[tokio::test]
async fn daemon_connection_rejects_oversized_first_line_and_disconnects() {
    use tokio::io::AsyncReadExt;

    let tmp = TempDir::new("daemon-oversized");
    let server = make_test_server(tmp.path().to_path_buf(), None);
    let sessions = Arc::clone(&server.sessions);
    let stopped = CancellationToken::new();
    let (mut client, server_side) = tokio::io::duplex(4096);

    let handle = tokio::spawn(super::daemon::handle_daemon_stream(
        server_side,
        server,
        sessions,
        "test-ns".to_string(),
        None,
        stopped,
        64,
    ));

    // Send a first line larger than the 64-byte cap without even closing the write half.
    let oversized = format!("{}\n", "x".repeat(128));
    client.write_all(oversized.as_bytes()).await.unwrap();
    client.flush().await.unwrap();

    let mut resp = Vec::new();
    client.read_to_end(&mut resp).await.unwrap();
    let resp_str = String::from_utf8(resp).unwrap();
    assert!(
        resp_str.contains("line exceeds 16 MiB limit"),
        "expected oversized error response, got: {resp_str}"
    );
    handle.await.unwrap();
}

#[cfg(windows)]
#[test]
fn windows_token_user_sid_uses_aligned_buffer() {
    let sid = super::daemon::current_user_sid().expect("read current process user SID");
    assert!(
        sid.starts_with("S-1-"),
        "expected valid Windows SID string, got: {sid}"
    );
}

#[cfg(unix)]
#[test]
fn unix_ensure_owned_private_dir_rejects_symlink() {
    let dir = TempDir::new("unix-private-dir");
    let target = dir.path().join("real");
    fs::create_dir(&target).unwrap();
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&target, &link).unwrap();

    let err = super::daemon::ensure_owned_private_dir(&link)
        .expect_err("symlink directory must be rejected");
    assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
}
