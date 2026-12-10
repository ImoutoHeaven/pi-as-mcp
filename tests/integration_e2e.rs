//! Black-box end-to-end integration tests launching the compiled `pi-mcp` binary across
//! stdio, persistent daemon, and Streamable HTTP + SEP-3415 transports.

use bytes::Bytes;
use http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::env;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

const BIN_PATH: &str = env!("CARGO_BIN_EXE_pi-mcp");
const TEST_HTTP_TOKEN: &str = "pi-mcp-e2e-bearer-token-0123456789";

const MOCK_PI_LAUNCHER_JS: &str = r#"
import fs from "node:fs";
import readline from "node:readline";

const argv = process.argv.slice(2);

if (argv.includes("--version") || argv.includes("-v")) {
  process.stdout.write("1.8.0\n");
  process.exit(0);
}

if (argv.includes("update")) {
  process.stdout.write("updated-ok " + argv.join(" ") + "\n");
  process.exit(0);
}

if (process.env.PI_MOCK_PID_FILE) {
  fs.appendFileSync(process.env.PI_MOCK_PID_FILE, String(process.pid) + "\n");
}

const sessionIdx = argv.indexOf("--session");
const resumedSession = sessionIdx >= 0 ? argv[sessionIdx + 1] : null;
const defaultSessionFile = process.env.PI_MOCK_SESSION_FILE || "/tmp/mock-pi-e2e.jsonl";
if (!resumedSession && process.env.PI_MOCK_SESSION_FILE && !fs.existsSync(defaultSessionFile)) {
  fs.writeFileSync(defaultSessionFile, "{}\n");
}

const state = {
  model: { id: "mock-model", provider: "mock-provider" },
  thinkingLevel: "medium",
  isStreaming: false,
  isCompacting: false,
  sessionFile: resumedSession || defaultSessionFile,
  sessionId: resumedSession ? "resumed-sid" : "initial-sid",
  sessionName: "mock-e2e",
  messageCount: 0,
  pendingMessageCount: 0,
};

const send = (obj) => process.stdout.write(JSON.stringify(obj) + "\n");

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  if (!line.trim()) return;
  const cmd = JSON.parse(line);
  switch (cmd.type) {
    case "get_state":
      send({ id: cmd.id, type: "response", command: "get_state", success: true, data: state });
      return;
    case "clear_queue":
      send({
        id: cmd.id,
        type: "response",
        command: "clear_queue",
        success: true,
        data: { steering: [], followUp: [] },
      });
      return;
    case "abort":
      state.isStreaming = false;
      send({ id: cmd.id, type: "response", command: "abort", success: true });
      send({ type: "agent_settled", aborted: true });
      return;
    case "prompt": {
      send({
        id: cmd.id,
        type: "response",
        command: "prompt",
        success: true,
        data: { disposition: "started" },
      });
      state.isStreaming = true;
      send({ type: "agent_start" });
      if (cmd.message === "slow-hello") {
        send({
          type: "message_update",
          assistantMessageEvent: { type: "text_delta", delta: "chunk1" },
        });
        setTimeout(() => {
          send({
            type: "message_update",
            assistantMessageEvent: { type: "text_delta", delta: "-chunk2" },
          });
          send({
            type: "message_end",
            message: {
              role: "assistant",
              content: [{ type: "text", text: "chunk1-chunk2" }],
              stopReason: "stop",
            },
          });
          state.isStreaming = false;
          state.messageCount += 1;
          send({ type: "agent_settled", aborted: false });
        }, 120);
      } else {
        const reply = resumedSession ? `resumed:${cmd.message}` : `reply:${cmd.message}`;
        send({
          type: "message_update",
          assistantMessageEvent: { type: "text_delta", delta: reply },
        });
        send({
          type: "message_end",
          message: {
            role: "assistant",
            content: [{ type: "text", text: reply }],
            stopReason: "stop",
          },
        });
        state.isStreaming = false;
        state.messageCount += 1;
        send({ type: "agent_settled", aborted: false });
      }
      return;
    }
    default:
      send({ id: cmd.id, type: "response", command: cmd.type, success: true, data: {} });
  }
});

rl.on("close", () => {
  setTimeout(() => process.exit(0), 10);
});
"#;

struct TestEnv {
    root: PathBuf,
    agent_dir: PathBuf,
    pi_bin: PathBuf,
    session_file: PathBuf,
    pid_file: PathBuf,
    namespace: String,
}

impl TestEnv {
    fn new(label: &str) -> Self {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let namespace = format!("pi-mcp-e2e-{label}-{pid}-{seq}");
        let root = env::temp_dir().join(&namespace);
        let agent_dir = root.join("agent");
        let bin_dir = root.join("bin");
        let docs_dir = agent_dir
            .join("install")
            .join("releases")
            .join("1.8.0")
            .join("node_modules")
            .join("@earendil-works")
            .join("pi-coding-agent")
            .join("docs");

        fs::create_dir_all(&docs_dir).expect("create docs dir");
        fs::create_dir_all(&bin_dir).expect("create bin dir");

        fs::write(agent_dir.join("install").join("current-version"), "1.8.0\n")
            .expect("write current-version");
        fs::write(docs_dir.join("cli.md"), "# Pi CLI Reference\n").expect("write cli.md");
        fs::write(docs_dir.join("rpc-commands.md"), "# RPC Commands\n")
            .expect("write rpc-commands.md");

        let pi_bin = bin_dir.join("pi-launcher.js");
        fs::write(&pi_bin, MOCK_PI_LAUNCHER_JS).expect("write mock pi-launcher.js");

        let session_file = root.join("persisted-session.jsonl");
        let pid_file = root.join("mock-pi-pids.txt");

        Self {
            root,
            agent_dir,
            pi_bin,
            session_file,
            pid_file,
            namespace,
        }
    }

    fn apply_env(&self, cmd: &mut Command) {
        cmd.env("PI_MCP_BIN", &self.pi_bin)
            .env("PI_CODING_AGENT_DIR", &self.agent_dir)
            .env("PI_MCP_AGENT_DIR", &self.agent_dir)
            .env("PI_MCP_NAMESPACE", &self.namespace)
            .env("PI_MOCK_SESSION_FILE", &self.session_file)
            .env("PI_MOCK_PID_FILE", &self.pid_file);
    }

    fn apply_std_env(&self, cmd: &mut std::process::Command) {
        cmd.env("PI_MCP_BIN", &self.pi_bin)
            .env("PI_CODING_AGENT_DIR", &self.agent_dir)
            .env("PI_MCP_AGENT_DIR", &self.agent_dir)
            .env("PI_MCP_NAMESPACE", &self.namespace)
            .env("PI_MOCK_SESSION_FILE", &self.session_file)
            .env("PI_MOCK_PID_FILE", &self.pid_file);
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct DaemonStopGuard {
    namespace: String,
    agent_dir: PathBuf,
    pi_bin: PathBuf,
}

impl DaemonStopGuard {
    fn new(env: &TestEnv) -> Self {
        Self {
            namespace: env.namespace.clone(),
            agent_dir: env.agent_dir.clone(),
            pi_bin: env.pi_bin.clone(),
        }
    }
}

impl Drop for DaemonStopGuard {
    fn drop(&mut self) {
        let _ = std::process::Command::new(BIN_PATH)
            .args(["daemon", "stop"])
            .env("PI_MCP_NAMESPACE", &self.namespace)
            .env("PI_CODING_AGENT_DIR", &self.agent_dir)
            .env("PI_MCP_AGENT_DIR", &self.agent_dir)
            .env("PI_MCP_BIN", &self.pi_bin)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

struct StdioMcpClient {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl StdioMcpClient {
    fn spawn(env: &TestEnv, daemon_on: bool) -> Self {
        let mut cmd = Command::new(BIN_PATH);
        env.apply_env(&mut cmd);
        cmd.env("PI_MCP_DAEMON", if daemon_on { "on" } else { "off" })
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = cmd.spawn().expect("spawn pi-mcp stdio");
        let stdin = child.stdin.take().expect("take stdin");
        let stdout = BufReader::new(child.stdout.take().expect("take stdout"));
        Self {
            child,
            stdin: Some(stdin),
            stdout,
            next_id: 1,
        }
    }

    async fn send_raw(&mut self, msg: &Value) {
        let stdin = self.stdin.as_mut().expect("stdin still open");
        let mut line = serde_json::to_string(msg).expect("serialize json-rpc");
        line.push('\n');
        stdin.write_all(line.as_bytes()).await.expect("write stdin");
        stdin.flush().await.expect("flush stdin");
    }

    async fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        });
        self.send_raw(&req).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let mut line = String::new();
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for response to {method}"
            );
            let n = tokio::time::timeout(remaining, self.stdout.read_line(&mut line))
                .await
                .unwrap_or_else(|_| panic!("timeout reading response for {method}"))
                .expect("read stdout");
            assert!(n > 0, "unexpected EOF while waiting for {method}");
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let parsed: Value = serde_json::from_str(trimmed)
                .unwrap_or_else(|e| panic!("invalid JSON from server ({e}): {trimmed}"));
            if parsed.get("id") == Some(&json!(id)) {
                return parsed;
            }
        }
    }

    async fn notify(&mut self, method: &str, params: Option<Value>) {
        let mut msg = json!({
            "jsonrpc": "2.0",
            "method": method
        });
        if let Some(p) = params {
            msg["params"] = p;
        }
        self.send_raw(&msg).await;
    }

    async fn initialize(&mut self, protocol_version: &str) -> Value {
        let resp = self
            .request(
                "initialize",
                json!({
                    "protocolVersion": protocol_version,
                    "capabilities": {},
                    "clientInfo": { "name": "e2e-test", "version": "0.1.0" }
                }),
            )
            .await;
        self.notify("notifications/initialized", None).await;
        resp
    }

    async fn discover_2026(&mut self) -> Value {
        self.request(
            "server/discover",
            json!({
                "_meta": meta_2026()
            }),
        )
        .await
    }

    async fn call_tool(&mut self, name: &str, arguments: Value) -> String {
        let resp = self
            .request(
                "tools/call",
                json!({
                    "name": name,
                    "arguments": arguments,
                    "_meta": meta_2026()
                }),
            )
            .await;
        assert!(
            resp.get("error").is_none(),
            "tool {name} returned JSON-RPC error: {resp}"
        );
        let result = &resp["result"];
        assert_ne!(
            result.get("isError").and_then(Value::as_bool),
            Some(true),
            "tool {name} returned isError=true: {resp}"
        );
        result["content"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("missing text block in tool {name} result: {resp}"))
            .to_string()
    }

    async fn close_and_wait(mut self) {
        self.stdin.take();
        let status = tokio::time::timeout(Duration::from_secs(10), self.child.wait())
            .await
            .expect("pi-mcp stdio exit timeout")
            .expect("wait pi-mcp stdio");
        assert!(status.success(), "pi-mcp stdio exited with {status}");
    }
}

fn is_pid_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        // SAFETY: `kill(pid, 0)` only checks process existence without sending a signal.
        unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
    }
    #[cfg(windows)]
    {
        let out = std::process::Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/NH", "/FO", "CSV"])
            .output();
        match out {
            Ok(o) => {
                let s = String::from_utf8_lossy(&o.stdout);
                s.contains(&format!("\"{pid}\""))
            }
            Err(_) => false,
        }
    }
}

async fn wait_for_pids_dead(pid_file: &Path) {
    let raw = fs::read_to_string(pid_file).expect("read mock pid file");
    let pids: Vec<u32> = raw
        .lines()
        .filter_map(|l| l.trim().parse::<u32>().ok())
        .collect();
    assert!(
        !pids.is_empty(),
        "expected at least one mock-pi PID recorded"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if pids.iter().all(|&pid| !is_pid_alive(pid)) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "mock-pi child processes still alive after stdio close: {pids:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn meta_2026() -> Value {
    json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {}
    })
}

fn parse_json_or_sse(body: &str) -> Value {
    let trimmed = body.trim();
    if trimmed.starts_with('{') {
        return serde_json::from_str(trimmed)
            .unwrap_or_else(|e| panic!("invalid JSON body ({e}): {body}"));
    }
    for line in trimmed.lines() {
        if let Some(data) = line.strip_prefix("data:") {
            let data = data.trim();
            if !data.is_empty() {
                return serde_json::from_str(data)
                    .unwrap_or_else(|e| panic!("invalid SSE JSON ({e}): {body}"));
            }
        }
    }
    panic!("expected JSON or SSE body, got: {body:?}");
}

async fn send_http_request(
    addr: SocketAddr,
    req: Request<Full<Bytes>>,
) -> (StatusCode, HeaderMap, String) {
    let stream = TcpStream::connect(addr).await.expect("connect http");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = sender.send_request(req).await.expect("send http request");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body_bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect http body")
        .to_bytes();
    (
        status,
        headers,
        String::from_utf8_lossy(&body_bytes).into_owned(),
    )
}

fn build_mcp_http_post(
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
    if let Some(method) = mcp_method {
        builder = builder.header("mcp-method", method);
    }
    if let Some(name) = mcp_name {
        builder = builder.header("mcp-name", name);
    }
    if let Some(sid) = session_id {
        builder = builder.header("mcp-session-id", sid);
    }
    builder
        .body(Full::new(Bytes::from(
            serde_json::to_vec(body).expect("serialize body"),
        )))
        .expect("build http request")
}

#[tokio::test]
async fn stdio_full_lifecycle_tools_resources_config_update_and_cleanup() {
    let env = TestEnv::new("stdio");

    // 1. Version 2025-11-25 isolation check over stdio.
    {
        let mut legacy = StdioMcpClient::spawn(&env, false);
        let init = legacy.initialize("2025-11-25").await;
        assert_eq!(init["result"]["protocolVersion"], "2025-11-25");
        assert!(
            init["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
                .is_null(),
            "2025-11-25 must not advertise SEP-3415 events capability: {init}"
        );
        let ev_err = legacy.request("events/list", json!({})).await;
        assert_eq!(ev_err["error"]["code"], -32601);
        legacy.close_and_wait().await;
    }

    // 2. Version 2026-07-28 full stdio workflow (stateless lifecycle via server/discover).
    let mut client = StdioMcpClient::spawn(&env, false);
    let discover = client.discover_2026().await;
    assert!(
        discover["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
            .is_object(),
        "2026-07-28 must advertise SEP-3415 events capability: {discover}"
    );

    // tools/list -> exact 4 tools.
    let tools_resp = client
        .request("tools/list", json!({ "_meta": meta_2026() }))
        .await;
    let mut tool_names: Vec<String> = tools_resp["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|t| t["name"].as_str().map(str::to_string))
        .collect();
    tool_names.sort();
    assert_eq!(
        tool_names,
        vec!["pi_cli", "pi_config", "pi_rpc", "pi_session"]
    );

    // resources/list + resources/read (`pi://version`, `pi://docs`, `pi://docs/cli.md`).
    let res_list = client
        .request("resources/list", json!({ "_meta": meta_2026() }))
        .await;
    let uris: Vec<&str> = res_list["result"]["resources"]
        .as_array()
        .expect("resources array")
        .iter()
        .filter_map(|r| r["uri"].as_str())
        .collect();
    assert!(uris.contains(&"pi://version"));
    assert!(uris.contains(&"pi://docs"));

    let ver_res = client
        .request(
            "resources/read",
            json!({ "uri": "pi://version", "_meta": meta_2026() }),
        )
        .await;
    let ver_text = ver_res["result"]["contents"][0]["text"]
        .as_str()
        .expect("version text");
    assert!(ver_text.contains("1.8.0"), "unexpected version: {ver_text}");

    let docs_res = client
        .request(
            "resources/read",
            json!({ "uri": "pi://docs", "_meta": meta_2026() }),
        )
        .await;
    let docs_text = docs_res["result"]["contents"][0]["text"]
        .as_str()
        .expect("docs index text");
    assert!(docs_text.contains("cli.md"));
    assert!(docs_text.contains("rpc-commands.md"));

    let cli_doc = client
        .request(
            "resources/read",
            json!({ "uri": "pi://docs/cli.md", "_meta": meta_2026() }),
        )
        .await;
    let cli_doc_text = cli_doc["result"]["contents"][0]["text"]
        .as_str()
        .expect("cli.md text");
    assert!(cli_doc_text.contains("# Pi CLI Reference"));

    // pi_session(start) -> pi_rpc(prompt / poll / get_state).
    let start_out = client
        .call_tool(
            "pi_session",
            json!({
                "action": "start",
                "name": "worker-1"
            }),
        )
        .await;
    assert!(
        start_out.contains("worker-1"),
        "expected worker-1 in start output: {start_out}"
    );

    let _prompt_out = client
        .call_tool(
            "pi_rpc",
            json!({
                "session": "worker-1",
                "action": "prompt",
                "message": "slow-hello",
                "waitMs": 0
            }),
        )
        .await;
    let poll_out = client
        .call_tool(
            "pi_rpc",
            json!({
                "session": "worker-1",
                "action": "poll",
                "waitMs": 5000
            }),
        )
        .await;
    assert!(
        poll_out.contains("chunk2") || poll_out.contains("chunk1-chunk2"),
        "expected streamed chunks in poll output: {poll_out}"
    );

    let state_out = client
        .call_tool(
            "pi_rpc",
            json!({
                "session": "worker-1",
                "action": "get_state"
            }),
        )
        .await;
    assert!(
        state_out.contains("mock-model"),
        "expected mock-model in get_state output: {state_out}"
    );

    // pi_config(write / list / read / edit / delete).
    let _write_out = client
        .call_tool(
            "pi_config",
            json!({
                "action": "write",
                "path": "notes/e2e.txt",
                "content": "hello world\n"
            }),
        )
        .await;
    let list_out = client
        .call_tool(
            "pi_config",
            json!({
                "action": "list",
                "path": "notes"
            }),
        )
        .await;
    assert!(list_out.contains("e2e.txt"), "list output: {list_out}");

    let read_out = client
        .call_tool(
            "pi_config",
            json!({
                "action": "read",
                "path": "notes/e2e.txt"
            }),
        )
        .await;
    assert!(read_out.contains("hello world"), "read output: {read_out}");

    let _edit_out = client
        .call_tool(
            "pi_config",
            json!({
                "action": "edit",
                "path": "notes/e2e.txt",
                "edits": [{ "oldText": "world", "newText": "pi-mcp" }]
            }),
        )
        .await;
    let read_after_edit = client
        .call_tool(
            "pi_config",
            json!({
                "action": "read",
                "path": "notes/e2e.txt"
            }),
        )
        .await;
    assert!(
        read_after_edit.contains("hello pi-mcp"),
        "read after edit: {read_after_edit}"
    );

    let _del_out = client
        .call_tool(
            "pi_config",
            json!({
                "action": "delete",
                "path": "notes/e2e.txt"
            }),
        )
        .await;
    assert!(!env.agent_dir.join("notes").join("e2e.txt").exists());

    // pi_cli(update) drain + lazy recovery.
    let update_out = client
        .call_tool(
            "pi_cli",
            json!({
                "action": "update"
            }),
        )
        .await;
    assert!(
        update_out.contains("updated-ok"),
        "expected updated-ok in pi_cli update: {update_out}"
    );

    let list_susp = client
        .call_tool(
            "pi_session",
            json!({
                "action": "list",
                "state": "suspended"
            }),
        )
        .await;
    assert!(
        list_susp.contains("worker-1"),
        "expected worker-1 suspended after update drain: {list_susp}"
    );

    let resumed_out = client
        .call_tool(
            "pi_rpc",
            json!({
                "session": "worker-1",
                "action": "prompt",
                "message": "after-update",
                "waitMs": 5000
            }),
        )
        .await;
    assert!(
        resumed_out.contains("resumed:after-update"),
        "expected lazy respawn with resumed session: {resumed_out}"
    );

    // Close stdio and verify all spawned mock-Pi child processes are cleaned up.
    client.close_and_wait().await;
    wait_for_pids_dead(&env.pid_file).await;
}

#[tokio::test]
async fn daemon_start_status_bridge_session_reuse_and_stop() {
    let env = TestEnv::new("daemon");
    let _guard = DaemonStopGuard::new(&env);

    // 1. pi-mcp daemon start (use status() with Stdio::null() so a detached daemon child
    //    cannot hold test-harness pipe handles open on Windows).
    let mut start_cmd = std::process::Command::new(BIN_PATH);
    env.apply_std_env(&mut start_cmd);
    let start_status = start_cmd
        .args(["daemon", "start"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("run daemon start");
    assert!(
        start_status.success(),
        "daemon start failed with status {start_status}"
    );

    // 2. pi-mcp daemon status
    let mut status_cmd = std::process::Command::new(BIN_PATH);
    env.apply_std_env(&mut status_cmd);
    let status_out = status_cmd
        .args(["daemon", "status"])
        .output()
        .expect("run daemon status");
    assert!(
        status_out.status.success(),
        "daemon status failed: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );

    // 3. First stdio bridge connection starts a named session.
    {
        let mut conn1 = StdioMcpClient::spawn(&env, true);
        let disc1 = conn1.discover_2026().await;
        assert!(
            disc1["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
                .is_object(),
            "conn1 discover: {disc1}"
        );

        let started = conn1
            .call_tool(
                "pi_session",
                json!({
                    "action": "start",
                    "name": "shared-worker",
                    "prompt": "first-turn",
                    "waitMs": 5000
                }),
            )
            .await;
        assert!(
            started.contains("reply:first-turn"),
            "conn1 start: {started}"
        );
        conn1.close_and_wait().await;
    }

    // 4. Second stdio bridge connection reuses the exact same daemon session.
    {
        let mut conn2 = StdioMcpClient::spawn(&env, true);
        let disc2 = conn2.discover_2026().await;
        assert!(
            disc2["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
                .is_object(),
            "conn2 discover: {disc2}"
        );

        let listed = conn2
            .call_tool("pi_session", json!({ "action": "list", "state": "active" }))
            .await;
        assert!(
            listed.contains("shared-worker"),
            "expected shared-worker to survive across bridge reconnect: {listed}"
        );

        let reply2 = conn2
            .call_tool(
                "pi_rpc",
                json!({
                    "session": "shared-worker",
                    "action": "prompt",
                    "message": "second-turn",
                    "waitMs": 5000
                }),
            )
            .await;
        assert!(
            reply2.contains("reply:second-turn"),
            "conn2 prompt: {reply2}"
        );
        conn2.close_and_wait().await;
    }

    // Keep the bridge's stdin open when the daemon closes its socket.
    let mut held_bridge = StdioMcpClient::spawn(&env, true);
    held_bridge.discover_2026().await;

    // 5. pi-mcp daemon stop
    let mut stop_cmd = std::process::Command::new(BIN_PATH);
    env.apply_std_env(&mut stop_cmd);
    let stop_out = stop_cmd
        .args(["daemon", "stop"])
        .output()
        .expect("run daemon stop");
    assert!(
        stop_out.status.success(),
        "daemon stop failed: {}",
        String::from_utf8_lossy(&stop_out.stderr)
    );

    let bridge_status =
        tokio::time::timeout(Duration::from_secs(8), held_bridge.child.wait()).await;
    if bridge_status.is_err() {
        held_bridge
            .child
            .kill()
            .await
            .expect("clean up stuck bridge");
    }
    assert!(
        bridge_status
            .expect("bridge must exit while caller keeps stdin open")
            .expect("wait for bridge")
            .success()
    );

    // Confirm daemon is stopped and mock-Pi child is cleaned up.
    let mut status_after = std::process::Command::new(BIN_PATH);
    env.apply_std_env(&mut status_after);
    let status_after_out = status_after
        .args(["daemon", "status"])
        .output()
        .expect("run daemon status after stop");
    assert!(
        !status_after_out.status.success(),
        "daemon status should fail after stop"
    );
    wait_for_pids_dead(&env.pid_file).await;
}

#[tokio::test]
async fn http_and_sep3415_events_and_version_isolation() {
    let env = TestEnv::new("http");
    let _guard = DaemonStopGuard::new(&env);

    let mut cmd = Command::new(BIN_PATH);
    env.apply_env(&mut cmd);
    cmd.env("PI_MCP_HTTP_TOKEN", TEST_HTTP_TOKEN)
        .args(["daemon", "run", "--http", "127.0.0.1:0"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn().expect("spawn daemon run --http");
    let stderr = child.stderr.take().expect("take stderr");
    let mut stderr_reader = BufReader::new(stderr);

    // Wait for `pi-mcp: daemon listening on HTTP http://127.0.0.1:<port>/mcp ...`
    let bound_addr: SocketAddr = tokio::time::timeout(Duration::from_secs(10), async {
        let mut line = String::new();
        loop {
            line.clear();
            let n = stderr_reader
                .read_line(&mut line)
                .await
                .expect("read stderr");
            assert!(
                n > 0,
                "daemon run exited before printing HTTP listen address"
            );
            if let Some(pos) = line.find("http://") {
                let rest = &line[pos + "http://".len()..];
                if let Some(end) = rest.find('/')
                    && let Ok(addr) = rest[..end].parse::<SocketAddr>()
                {
                    return addr;
                }
            }
        }
    })
    .await
    .expect("timeout waiting for daemon HTTP listen address");

    // Keep draining stderr in background so daemon never blocks on stderr pipe.
    let _stderr_drain = tokio::spawn(async move {
        let mut sink = String::new();
        while stderr_reader.read_line(&mut sink).await.unwrap_or(0) > 0 {
            sink.clear();
        }
    });

    // 1. /healthz requires no auth.
    let health_req = Request::builder()
        .method(Method::GET)
        .uri("/healthz")
        .header(header::HOST, "127.0.0.1")
        .body(Full::new(Bytes::new()))
        .expect("build healthz");
    let (status, _, health_body) = send_http_request(bound_addr, health_req).await;
    assert_eq!(status, StatusCode::OK, "healthz body: {health_body}");

    // 2. /mcp without bearer token returns 401.
    let unauth_req = build_mcp_http_post(
        None,
        None,
        Some("initialize"),
        None,
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2026-07-28",
                "capabilities": {},
                "clientInfo": { "name": "unauth", "version": "0.1" }
            }
        }),
    );
    let (status, _, _) = send_http_request(bound_addr, unauth_req).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // 3. 2026-07-28 server/discover with Bearer token.
    let discover_req = build_mcp_http_post(
        Some(TEST_HTTP_TOKEN),
        Some("2026-07-28"),
        Some("server/discover"),
        None,
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "server/discover",
            "params": { "_meta": meta_2026() }
        }),
    );
    let (status, _headers, body) = send_http_request(bound_addr, discover_req).await;
    assert_eq!(status, StatusCode::OK, "2026 discover failed: {body}");
    let discover_json = parse_json_or_sse(&body);
    assert!(
        discover_json["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
            .is_object(),
        "expected SEP-3415 events capability: {discover_json}"
    );

    // 4. events/list
    let list_req = build_mcp_http_post(
        Some(TEST_HTTP_TOKEN),
        Some("2026-07-28"),
        Some("events/list"),
        None,
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "events/list",
            "params": { "_meta": meta_2026() }
        }),
    );
    let (status, _, body) = send_http_request(bound_addr, list_req).await;
    assert_eq!(status, StatusCode::OK, "events/list body: {body}");
    let list_json = parse_json_or_sse(&body);
    let ev_names: Vec<&str> = list_json["result"]["events"]
        .as_array()
        .expect("events array")
        .iter()
        .filter_map(|e| e["name"].as_str())
        .collect();
    assert!(
        ev_names.contains(&"pi.turn_settled"),
        "expected pi.turn_settled in events/list: {list_json}"
    );

    // 5. Obtain initial cursor, trigger a real turn over HTTP, and verify events/poll receives pi.turn_settled.
    let init_poll_req = build_mcp_http_post(
        Some(TEST_HTTP_TOKEN),
        Some("2026-07-28"),
        Some("events/poll"),
        Some("pi.turn_settled"),
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "events/poll",
            "params": {
                "name": "pi.turn_settled",
                "_meta": meta_2026()
            }
        }),
    );
    let (status, _, body) = send_http_request(bound_addr, init_poll_req).await;
    assert_eq!(status, StatusCode::OK, "init events/poll body: {body}");
    let init_poll_json = parse_json_or_sse(&body);
    let initial_cursor = init_poll_json["result"]["cursor"]
        .as_str()
        .expect("initial cursor")
        .to_string();

    let call_req = build_mcp_http_post(
        Some(TEST_HTTP_TOKEN),
        Some("2026-07-28"),
        Some("tools/call"),
        Some("pi_session"),
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "pi_session",
                "arguments": {
                    "action": "start",
                    "name": "http-worker",
                    "prompt": "hello-http",
                    "waitMs": 5000
                },
                "_meta": meta_2026()
            }
        }),
    );
    let (status, _, body) = send_http_request(bound_addr, call_req).await;
    assert_eq!(status, StatusCode::OK, "pi_session start body: {body}");
    let call_json = parse_json_or_sse(&body);
    let call_text = call_json["result"]["content"][0]["text"]
        .as_str()
        .expect("pi_session text");
    assert!(
        call_text.contains("reply:hello-http"),
        "expected reply:hello-http: {call_text}"
    );

    let poll_req = build_mcp_http_post(
        Some(TEST_HTTP_TOKEN),
        Some("2026-07-28"),
        Some("events/poll"),
        Some("pi.turn_settled"),
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "events/poll",
            "params": {
                "name": "pi.turn_settled",
                "cursor": initial_cursor,
                "maxAgeMs": 60000,
                "_meta": meta_2026()
            }
        }),
    );
    let (status, _, body) = send_http_request(bound_addr, poll_req).await;
    assert_eq!(status, StatusCode::OK, "events/poll body: {body}");
    let poll_json = parse_json_or_sse(&body);
    let events = poll_json["result"]["events"]
        .as_array()
        .expect("polled events array");
    assert!(
        !events.is_empty(),
        "expected at least one pi.turn_settled event in poll: {poll_json}"
    );
    let next_cursor = poll_json["result"]["cursor"]
        .as_str()
        .expect("next cursor")
        .to_string();

    // 6. Open events/stream (`Accept: text/event-stream`), verify `notifications/events/active`
    //    and live delivery of `notifications/events/event` when a second prompt settles.
    let stream_tcp = TcpStream::connect(bound_addr).await.expect("connect sse");
    let (mut sse_sender, sse_conn) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream_tcp))
            .await
            .expect("sse http1 handshake");
    tokio::spawn(async move {
        let _ = sse_conn.await;
    });

    let stream_req = build_mcp_http_post(
        Some(TEST_HTTP_TOKEN),
        Some("2026-07-28"),
        Some("events/stream"),
        Some("pi.turn_settled"),
        "application/json, text/event-stream",
        None,
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "events/stream",
            "params": {
                "name": "pi.turn_settled",
                "cursor": next_cursor,
                "heartbeatMs": 5000,
                "_meta": meta_2026()
            }
        }),
    );
    let sse_resp = sse_sender
        .send_request(stream_req)
        .await
        .expect("send events/stream");
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let content_type = sse_resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        content_type.contains("text/event-stream"),
        "expected text/event-stream, got {content_type:?}"
    );

    let mut sse_body = sse_resp.into_body();
    let mut sse_buf = String::new();
    let mut saw_active = false;
    let mut saw_event = false;
    let mut triggered_prompt = false;

    let sse_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !saw_event {
        let remaining = sse_deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for SSE events (saw_active={saw_active}, buf={sse_buf:?})"
        );
        let frame = tokio::time::timeout(remaining, sse_body.frame())
            .await
            .expect("sse frame timeout")
            .expect("sse stream ended early")
            .expect("sse frame error");
        if let Ok(data) = frame.into_data() {
            sse_buf.push_str(&String::from_utf8_lossy(&data));
            while let Some(idx) = sse_buf.find("\n\n") {
                let block = sse_buf[..idx].to_string();
                sse_buf.drain(..idx + 2);
                for line in block.lines() {
                    if let Some(payload) = line.strip_prefix("data:") {
                        let payload = payload.trim();
                        if payload.is_empty() {
                            continue;
                        }
                        if let Ok(msg) = serde_json::from_str::<Value>(payload) {
                            if msg["method"] == "notifications/events/active" {
                                saw_active = true;
                            } else if msg["method"] == "notifications/events/event"
                                && msg["params"]["name"] == "pi.turn_settled"
                            {
                                saw_event = true;
                            }
                        }
                    }
                }
            }
        }
        if saw_active && !triggered_prompt {
            triggered_prompt = true;
            let prompt_req = build_mcp_http_post(
                Some(TEST_HTTP_TOKEN),
                Some("2026-07-28"),
                Some("tools/call"),
                Some("pi_rpc"),
                "application/json, text/event-stream",
                None,
                &json!({
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {
                        "name": "pi_rpc",
                        "arguments": {
                            "session": "http-worker",
                            "action": "prompt",
                            "message": "trigger-sse",
                            "waitMs": 5000
                        },
                        "_meta": meta_2026()
                    }
                }),
            );
            let (st, _, b) = send_http_request(bound_addr, prompt_req).await;
            assert_eq!(st, StatusCode::OK, "trigger-sse prompt failed: {b}");
        }
    }
    assert!(saw_active && saw_event);
    drop(sse_body);

    // 7. 2025-11-25 version isolation assertion over HTTP.
    let legacy_init_req = build_mcp_http_post(
        Some(TEST_HTTP_TOKEN),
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
                "clientInfo": { "name": "legacy-http", "version": "0.1" }
            }
        }),
    );
    let (status, legacy_headers, body) = send_http_request(bound_addr, legacy_init_req).await;
    assert_eq!(status, StatusCode::OK, "legacy init failed: {body}");
    let legacy_init = parse_json_or_sse(&body);
    assert_eq!(legacy_init["result"]["protocolVersion"], "2025-11-25");
    assert!(
        legacy_init["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/events"]
            .is_null(),
        "2025-11-25 HTTP init must not advertise SEP-3415 events: {legacy_init}"
    );
    let legacy_sid = legacy_headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let legacy_initialized = build_mcp_http_post(
        Some(TEST_HTTP_TOKEN),
        Some("2025-11-25"),
        None,
        None,
        "application/json, text/event-stream",
        legacy_sid.as_deref(),
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }),
    );
    let (status, _, _) = send_http_request(bound_addr, legacy_initialized).await;
    assert!(status.is_success());

    let legacy_events = build_mcp_http_post(
        Some(TEST_HTTP_TOKEN),
        Some("2025-11-25"),
        None,
        None,
        "application/json, text/event-stream",
        legacy_sid.as_deref(),
        &json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "events/list",
            "params": {}
        }),
    );
    let (status, _, body) = send_http_request(bound_addr, legacy_events).await;
    assert_eq!(status, StatusCode::OK, "legacy events/list body: {body}");
    let legacy_ev_json = parse_json_or_sse(&body);
    assert_eq!(
        legacy_ev_json["error"]["code"], -32601,
        "expected -32601 for 2025-11-25 events/list: {legacy_ev_json}"
    );

    // 8. Clean shutdown via `pi-mcp daemon stop`.
    let mut stop_cmd = std::process::Command::new(BIN_PATH);
    env.apply_std_env(&mut stop_cmd);
    let stop_out = stop_cmd
        .args(["daemon", "stop"])
        .output()
        .expect("run daemon stop");
    assert!(
        stop_out.status.success(),
        "daemon stop failed: {}",
        String::from_utf8_lossy(&stop_out.stderr)
    );

    let exit_status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("daemon run clean exit timeout")
        .expect("wait daemon run");
    assert!(
        exit_status.success(),
        "daemon run exited with {exit_status}"
    );
    wait_for_pids_dead(&env.pid_file).await;
}
