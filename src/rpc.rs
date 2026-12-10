//! Wire-faithful `pi --mode rpc` JSONL client (`docs/design.md` §§2, 3.1–3.3, 4.1–4.3).
//!
//! Depends strictly on `crate::runtime` (zero `rmcp` imports).

pub mod framing;
pub mod state;
pub mod types;

pub use framing::{DIAGNOSTIC_RING_CAP, DiagnosticRing, FramedRecord, JsonlFramer};
pub use state::{RpcState, SettleProbeOutcome, UiRequestClassification};
pub use types::{
    ClearQueueResult, DEFAULT_COMMAND_TIMEOUT, DEFAULT_START_TIMEOUT, DrainReport, ImageInput,
    PendingUiRequest, PiState, PromptDisposition, PromptResponse, RpcError, RpcEvent, RpcResponse,
    RpcSnapshot, RpcSpawnOptions, StreamingBehavior, UiDialogMethod, UiNotice, UiResponsePayload,
};

use crate::runtime::{ManagedProcess, RuntimeError, resolve_pi_command, spawn_pi_piped};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, broadcast, mpsc, oneshot, watch};

const EVENT_BROADCAST_CAPACITY: usize = 512;
const EXIT_IO_DRAIN_WAIT: Duration = Duration::from_millis(500);
const GATE_ABORT_WAIT: Duration = Duration::from_secs(1);
const DRAIN_AUX_CMD_TIMEOUT: Duration = Duration::from_secs(2);

enum ProcControl {
    Kill {
        grace: Duration,
        reply: oneshot::Sender<Result<Option<ExitStatus>, RuntimeError>>,
    },
}

struct RpcShared {
    state: Mutex<RpcState>,
    pending_responses: Mutex<HashMap<String, oneshot::Sender<RpcResponse>>>,
    diagnostics: Mutex<DiagnosticRing>,
    next_id: AtomicU64,
    stdin_tx: Mutex<Option<mpsc::UnboundedSender<String>>>,
    events_tx: broadcast::Sender<RpcEvent>,
    state_notify: Notify,
    exit_tx: watch::Sender<Option<Option<ExitStatus>>>,
}

impl RpcShared {
    fn new(ui_timeout: Duration, stdin_tx: mpsc::UnboundedSender<String>) -> Self {
        let (events_tx, _) = broadcast::channel(EVENT_BROADCAST_CAPACITY);
        let (exit_tx, _) = watch::channel(None);
        Self {
            state: Mutex::new(RpcState::new(PiState::default(), ui_timeout)),
            pending_responses: Mutex::new(HashMap::new()),
            diagnostics: Mutex::new(DiagnosticRing::default()),
            next_id: AtomicU64::new(1),
            stdin_tx: Mutex::new(Some(stdin_tx)),
            events_tx,
            state_notify: Notify::new(),
            exit_tx,
        }
    }

    fn next_command_id(&self) -> String {
        let seq = self.next_id.fetch_add(1, Ordering::Relaxed);
        format!("rpc-{seq}")
    }

    fn diagnostics_text(&self) -> String {
        self.diagnostics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_text()
    }

    fn push_diagnostic_bytes(&self, bytes: &[u8]) {
        self.diagnostics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_bytes(bytes);
    }

    fn push_diagnostic_line(&self, line: &str) {
        self.diagnostics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_line(line);
    }

    fn write_json(&self, record: &Value) -> Result<(), RpcError> {
        let serialized = serde_json::to_string(record)
            .map_err(|err| RpcError::InvalidPayload(err.to_string()))?;
        let guard = self.stdin_tx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tx) = guard.as_ref() else {
            return Err(RpcError::WriteFailed("stdin already closed".to_string()));
        };
        tx.send(serialized)
            .map_err(|_| RpcError::WriteFailed("stdin writer task closed".to_string()))
    }

    fn close_stdin(&self) {
        let tx = self
            .stdin_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        drop(tx);
    }

    fn process_exited_error(&self) -> RpcError {
        let (exit_code, signal) = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            (st.exit_code, st.exit_signal)
        };
        RpcError::ProcessExited {
            exit_code,
            signal,
            diagnostics: self.diagnostics_text(),
        }
    }

    fn mark_exited(&self, status: Option<ExitStatus>) {
        let exit_code = status.and_then(|s| s.code());
        let signal = exit_signal(status);
        let pruned_ui_ids = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.exited {
                return;
            }
            st.mark_exited(exit_code, signal)
        };

        self.close_stdin();

        // Fail any pending RPC response waiters by dropping their senders.
        {
            let mut pending = self
                .pending_responses
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            pending.clear();
        }

        for id in pruned_ui_ids {
            let _ = self.events_tx.send(RpcEvent::UiResolved {
                id,
                cancelled: true,
                timed_out: false,
            });
        }

        let _ = self.events_tx.send(RpcEvent::Exited {
            exit_code,
            signal,
            diagnostics: self.diagnostics_text(),
        });
        let _ = self.exit_tx.send(Some(status));
        self.state_notify.notify_waiters();
    }

    fn register_pending(&self, id: String) -> oneshot::Receiver<RpcResponse> {
        let (tx, rx) = oneshot::channel();
        self.pending_responses
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, tx);
        rx
    }

    fn unregister_pending(&self, id: &str) {
        self.pending_responses
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }

    async fn send_command_raw(&self, mut obj: Map<String, Value>) -> Result<RpcResponse, RpcError> {
        {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.exited {
                return Err(self.process_exited_error());
            }
        }

        let id = self.next_command_id();
        obj.insert("id".to_string(), Value::String(id.clone()));
        let rx = self.register_pending(id.clone());

        if let Err(err) = self.write_json(&Value::Object(obj)) {
            self.unregister_pending(&id);
            return Err(err);
        }

        match rx.await {
            Ok(resp) => Ok(resp),
            Err(_) => Err(self.process_exited_error()),
        }
    }

    fn send_command_fire_and_forget(
        &self,
        mut obj: Map<String, Value>,
    ) -> Result<String, RpcError> {
        let id = self.next_command_id();
        obj.insert("id".to_string(), Value::String(id.clone()));
        self.write_json(&Value::Object(obj))?;
        Ok(id)
    }
}

/// One live `pi --mode rpc` child process managed over strict `\n` JSONL stdin/stdout.
pub struct RpcClient {
    shared: Arc<RpcShared>,
    proc_ctrl: mpsc::UnboundedSender<ProcControl>,
}

impl RpcClient {
    /// Resolve `pi` fresh via `runtime::resolve_pi_command` (unless `command_override` is set),
    /// spawn `pi --mode rpc`, and complete the initial `get_state` handshake within
    /// `opts.start_timeout`.
    pub async fn spawn(opts: RpcSpawnOptions) -> Result<Self, RpcError> {
        let pi_cmd = match opts.command_override {
            Some(cmd) => cmd,
            None => resolve_pi_command(&opts.agent_dir)?,
        };

        let mut spawn_args = opts.args;
        if !has_mode_flag(&spawn_args) {
            spawn_args.push("--mode".to_string());
            spawn_args.push("rpc".to_string());
        }

        let mut proc = spawn_pi_piped(
            &pi_cmd,
            &opts.agent_dir,
            &spawn_args,
            opts.cwd.as_deref(),
            &opts.env,
        )?;

        let stdin = proc
            .take_stdin()
            .ok_or_else(|| RpcError::WriteFailed("child stdin pipe unavailable".to_string()))?;
        let stdout = proc
            .take_stdout()
            .ok_or_else(|| RpcError::WriteFailed("child stdout pipe unavailable".to_string()))?;
        let stderr = proc
            .take_stderr()
            .ok_or_else(|| RpcError::WriteFailed("child stderr pipe unavailable".to_string()))?;

        let (stdin_tx, stdin_rx) = mpsc::unbounded_channel::<String>();
        let shared = Arc::new(RpcShared::new(opts.ui_timeout, stdin_tx));
        let (proc_ctrl, proc_ctrl_rx) = mpsc::unbounded_channel::<ProcControl>();

        let (stdout_done_tx, stdout_done_rx) = oneshot::channel::<()>();
        let (stderr_done_tx, stderr_done_rx) = oneshot::channel::<()>();

        tokio::spawn(run_stdin_writer(stdin, stdin_rx));
        tokio::spawn(run_stderr_reader(
            stderr,
            Arc::clone(&shared),
            stderr_done_tx,
        ));
        tokio::spawn(run_stdout_reader(
            stdout,
            Arc::clone(&shared),
            stdout_done_tx,
        ));
        tokio::spawn(run_process_supervisor(
            proc,
            proc_ctrl_rx,
            Arc::clone(&shared),
            stdout_done_rx,
            stderr_done_rx,
        ));

        let client = Self { shared, proc_ctrl };

        // Initial `get_state` handshake within `opts.start_timeout`.
        match tokio::time::timeout(opts.start_timeout, client.get_state()).await {
            Ok(Ok(initial_state)) => {
                let mut st = client
                    .shared
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                st.apply_handshake_state(initial_state);
                drop(st);
                Ok(client)
            }
            Ok(Err(RpcError::ProcessExited { diagnostics, .. })) => {
                let status = client.current_exit_status();
                let _ = client.kill().await;
                Err(RpcError::StartupExited {
                    status,
                    diagnostics,
                })
            }
            Ok(Err(err)) => {
                let _ = client.kill().await;
                Err(err)
            }
            Err(_) => {
                let diagnostics = client.diagnostics();
                let _ = client.kill().await;
                Err(RpcError::StartupTimeout {
                    timeout: opts.start_timeout,
                    diagnostics,
                })
            }
        }
    }

    /// Subscribe to the structured [`RpcEvent`] broadcast stream.
    pub fn subscribe(&self) -> broadcast::Receiver<RpcEvent> {
        self.shared.events_tx.subscribe()
    }

    /// Snapshot the current [`RpcState`].
    pub fn snapshot(&self) -> RpcSnapshot {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot()
    }

    /// Return the latest tracked [`PiState`].
    pub fn pi_state(&self) -> PiState {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pi_state
            .clone()
    }

    /// Return all currently pending blocking `extension_ui_request` entries.
    pub fn pending_ui_requests(&self) -> Vec<PendingUiRequest> {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending_ui
            .values()
            .cloned()
            .collect()
    }

    /// Return the bounded 4 KiB stderr + non-JSON diagnostic tail.
    pub fn diagnostics(&self) -> String {
        self.shared.diagnostics_text()
    }

    /// Whether the Pi child process has exited.
    pub fn is_exited(&self) -> bool {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .exited
    }

    /// Return the OS exit status if the child process has exited.
    pub fn current_exit_status(&self) -> Option<ExitStatus> {
        self.shared.exit_tx.borrow().flatten()
    }

    /// Wait until any state change (settle, UI request, bash completion, exit) occurs.
    pub fn state_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.shared.state_notify.notified()
    }

    /// Wait up to `timeout` for the session to become settled (or exit).
    /// Returns `true` if settled or exited before `timeout`, `false` if timed out.
    pub async fn wait_for_settle(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.shared.state_notify.notified();
            {
                let st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
                if st.is_settled() {
                    return true;
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                let st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
                return st.is_settled();
            }
        }
    }

    /// Send `prompt` with optional base64 images (normalized to `ImageContent`) and optional
    /// `streamingBehavior`.
    pub async fn prompt(
        &self,
        message: &str,
        images: &[ImageInput],
        streaming_behavior: Option<StreamingBehavior>,
    ) -> Result<PromptResponse, RpcError> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("prompt".to_string()));
        obj.insert("message".to_string(), Value::String(message.to_string()));
        if !images.is_empty() {
            obj.insert(
                "images".to_string(),
                Value::Array(images.iter().map(ImageInput::to_wire_value).collect()),
            );
        }
        if let Some(behavior) = streaming_behavior {
            obj.insert(
                "streamingBehavior".to_string(),
                Value::String(behavior.as_str().to_string()),
            );
        }

        let resp = self.shared.send_command_raw(obj).await?;
        parse_prompt_response("prompt", resp)
    }

    /// Send `steer` with optional base64 images (normalized to `ImageContent`).
    pub async fn steer(
        &self,
        message: &str,
        images: &[ImageInput],
    ) -> Result<PromptResponse, RpcError> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("steer".to_string()));
        obj.insert("message".to_string(), Value::String(message.to_string()));
        if !images.is_empty() {
            obj.insert(
                "images".to_string(),
                Value::Array(images.iter().map(ImageInput::to_wire_value).collect()),
            );
        }

        let resp = self.shared.send_command_raw(obj).await?;
        parse_prompt_response("steer", resp)
    }

    /// Send `follow_up` with optional base64 images (normalized to `ImageContent`).
    pub async fn follow_up(
        &self,
        message: &str,
        images: &[ImageInput],
    ) -> Result<PromptResponse, RpcError> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("follow_up".to_string()));
        obj.insert("message".to_string(), Value::String(message.to_string()));
        if !images.is_empty() {
            obj.insert(
                "images".to_string(),
                Value::Array(images.iter().map(ImageInput::to_wire_value).collect()),
            );
        }

        let resp = self.shared.send_command_raw(obj).await?;
        parse_prompt_response("follow_up", resp)
    }

    /// Send `abort` to abort the current streaming turn or compaction.
    pub async fn abort(&self) -> Result<(), RpcError> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("abort".to_string()));
        let resp = self.shared.send_command_raw(obj).await?;
        ensure_success("abort", &resp)?;
        Ok(())
    }

    /// Send `clear_queue` and return discarded steering and follow-up messages.
    pub async fn clear_queue(&self) -> Result<ClearQueueResult, RpcError> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("clear_queue".to_string()));
        let resp = self.shared.send_command_raw(obj).await?;
        ensure_success("clear_queue", &resp)?;

        let data = resp.data.as_ref();
        let steering = extract_string_array(data.and_then(|d| d.get("steering")));
        let follow_up = extract_string_array(data.and_then(|d| d.get("followUp")));
        Ok(ClearQueueResult {
            steering,
            follow_up,
        })
    }

    /// Send `get_state` and update tracked [`PiState`].
    pub async fn get_state(&self) -> Result<PiState, RpcError> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("get_state".to_string()));
        let resp = self.shared.send_command_raw(obj).await?;
        ensure_success("get_state", &resp)?;
        let data = resp
            .data
            .as_ref()
            .ok_or_else(|| RpcError::InvalidResponse {
                command: "get_state".to_string(),
                reason: "missing `data` field".to_string(),
            })?;
        let state = PiState::from_data(data)?;
        {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.update_pi_state(state.clone());
        }
        let _ = self
            .shared
            .events_tx
            .send(RpcEvent::StateUpdated(state.clone()));
        Ok(state)
    }

    /// Send `get_messages` and return the `data` payload (`{"messages": [...]}`).
    pub async fn get_messages(&self) -> Result<Value, RpcError> {
        let mut obj = Map::new();
        obj.insert(
            "type".to_string(),
            Value::String("get_messages".to_string()),
        );
        let resp = self.shared.send_command_raw(obj).await?;
        ensure_success("get_messages", &resp)?;
        Ok(resp.data.unwrap_or_else(|| json!({"messages": []})))
    }

    /// Send `set_model`, optionally followed by `set_thinking_level` when `thinking_level` is
    /// provided. Updates tracked `pi_state` with the returned model and thinking level.
    pub async fn set_model(
        &self,
        provider: &str,
        model_id: &str,
        thinking_level: Option<&str>,
    ) -> Result<Value, RpcError> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("set_model".to_string()));
        obj.insert("provider".to_string(), Value::String(provider.to_string()));
        obj.insert("modelId".to_string(), Value::String(model_id.to_string()));
        let resp = self.shared.send_command_raw(obj).await?;
        ensure_success("set_model", &resp)?;

        let model_val = resp.data.unwrap_or(Value::Null);
        if !model_val.is_null() {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.pi_state.model = Some(model_val.clone());
        }

        if let Some(level) = thinking_level {
            self.set_thinking_level(level).await?;
        }
        Ok(model_val)
    }

    /// Send `set_thinking_level` and update tracked `thinking_level`.
    pub async fn set_thinking_level(&self, level: &str) -> Result<(), RpcError> {
        let mut obj = Map::new();
        obj.insert(
            "type".to_string(),
            Value::String("set_thinking_level".to_string()),
        );
        obj.insert("level".to_string(), Value::String(level.to_string()));
        let resp = self.shared.send_command_raw(obj).await?;
        ensure_success("set_thinking_level", &resp)?;
        {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.pi_state.thinking_level = Some(level.to_string());
        }
        Ok(())
    }

    /// Send `compact` with optional `customInstructions`.
    pub async fn compact(&self, custom_instructions: Option<&str>) -> Result<Value, RpcError> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("compact".to_string()));
        if let Some(instr) = custom_instructions {
            obj.insert(
                "customInstructions".to_string(),
                Value::String(instr.to_string()),
            );
        }
        let resp = self.shared.send_command_raw(obj).await?;
        ensure_success("compact", &resp)?;
        Ok(resp.data.unwrap_or(Value::Null))
    }

    /// Send `bash` with `excludeFromContext`, tracking `bash_active` until Pi's `bash` response
    /// arrives (even if the caller drops the future on a `waitMs` timeout).
    pub async fn bash(&self, command: &str, exclude_from_context: bool) -> Result<Value, RpcError> {
        {
            let st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.exited {
                return Err(self.shared.process_exited_error());
            }
        }

        let id = self.shared.next_command_id();
        let mut obj = Map::new();
        obj.insert("id".to_string(), Value::String(id.clone()));
        obj.insert("type".to_string(), Value::String("bash".to_string()));
        obj.insert("command".to_string(), Value::String(command.to_string()));
        if exclude_from_context {
            obj.insert("excludeFromContext".to_string(), Value::Bool(true));
        }

        let rx = self.shared.register_pending(id.clone());
        {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_bash_started(id.clone());
        }

        if let Err(err) = self.shared.write_json(&Value::Object(obj)) {
            self.shared.unregister_pending(&id);
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_bash_finished(&id);
            return Err(err);
        }

        let resp = rx.await.map_err(|_| self.shared.process_exited_error())?;
        ensure_success("bash", &resp)?;
        Ok(resp.data.unwrap_or(Value::Null))
    }

    /// Send `abort_bash` to abort an in-flight RPC `bash` execution.
    pub async fn abort_bash(&self) -> Result<(), RpcError> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("abort_bash".to_string()));
        let resp = self.shared.send_command_raw(obj).await?;
        ensure_success("abort_bash", &resp)?;
        Ok(())
    }

    /// Atomically answer a pending blocking `extension_ui_request` (§4.3).
    ///
    /// Competes with the per-request deadline timer via atomic `pending_ui.remove(&id)`.
    /// Only the single winner writes `extension_ui_response` to Pi's stdin; a losing call
    /// returns [`RpcError::UiRequestExpiredOrAnswered`].
    pub fn ui_respond(&self, id: &str, response: UiResponsePayload) -> Result<(), RpcError> {
        let wire = {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.exited {
                return Err(self.shared.process_exited_error());
            }
            let (_req, wire) = st.claim_ui_for_response(id, &response)?;
            wire
        };

        self.shared.write_json(&wire)?;
        let cancelled = matches!(response, UiResponsePayload::Cancelled);
        let _ = self.shared.events_tx.send(RpcEvent::UiResolved {
            id: id.to_string(),
            cancelled,
            timed_out: false,
        });
        self.shared.state_notify.notify_waiters();
        Ok(())
    }

    /// Universal forward-compatible RPC passthrough (§3.2).
    ///
    /// Injects a unique monotonic `id`, correlates the matching `"type": "response"` record, and
    /// triggers a `get_state` refresh whenever a session-mutating command (`new_session`,
    /// `switch_session`, `fork`, `clone`) succeeds without cancellation.
    pub async fn raw_rpc(&self, payload: Value) -> Result<RpcResponse, RpcError> {
        let Value::Object(obj) = payload else {
            return Err(RpcError::InvalidPayload(
                "raw_rpc payload must be a JSON object".to_string(),
            ));
        };
        let cmd_type = obj
            .get("type")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                RpcError::InvalidPayload(
                    "raw_rpc payload must contain a non-empty string `type`".to_string(),
                )
            })?
            .to_string();

        let resp = self.shared.send_command_raw(obj).await?;

        if resp.success
            && matches!(
                cmd_type.as_str(),
                "new_session" | "switch_session" | "fork" | "clone"
            )
            && !is_cancelled_response(&resp)
        {
            let _ = tokio::time::timeout(DRAIN_AUX_CMD_TIMEOUT, self.get_state()).await;
        }

        Ok(resp)
    }

    /// Deterministic single-session graceful drain (`docs/design.md` §§3.1, 3.3):
    ///
    /// 1. Atomically cancel all `pending_ui` dialogs (`cancelled: true`).
    /// 2. Send `clear_queue` (recording discarded steering/follow-up messages).
    /// 3. If `gate == true`, wait up to 1 s for `agent_start` (or exit).
    /// 4. Send `abort` (if streaming/compacting/gate) and `abort_bash` (if bash active).
    /// 5. Wait up to `drain_timeout` for clean settle.
    /// 6. Send `get_state` to capture latest `session_file`, `model`, `thinking_level`.
    /// 7. Close stdin, wait up to `grace` for clean exit, then terminate process tree if alive.
    pub async fn drain(&self, drain_timeout: Duration, grace: Duration) -> DrainReport {
        // 1. Atomically cancel all pending UI dialogs.
        let claimed_ui = {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.claim_all_pending_ui()
        };
        let mut cancelled_ui_ids = Vec::with_capacity(claimed_ui.len());
        for req in claimed_ui {
            let _ = self.shared.write_json(&json!({
                "type": "extension_ui_response",
                "id": req.id,
                "cancelled": true,
            }));
            let _ = self.shared.events_tx.send(RpcEvent::UiResolved {
                id: req.id.clone(),
                cancelled: true,
                timed_out: false,
            });
            cancelled_ui_ids.push(req.id);
        }
        if !cancelled_ui_ids.is_empty() {
            self.shared.state_notify.notify_waiters();
        }

        // 2. Send `clear_queue` (best-effort within short timeout).
        let mut discarded_steering = Vec::new();
        let mut discarded_follow_up = Vec::new();
        if !self.is_exited()
            && let Ok(Ok(cleared)) =
                tokio::time::timeout(DRAIN_AUX_CMD_TIMEOUT, self.clear_queue()).await
        {
            discarded_steering = cleared.steering;
            discarded_follow_up = cleared.follow_up;
        }

        // 3. If `gate == true`, wait up to 1s for `agent_start` before aborting.
        self.wait_for_gate_clear(GATE_ABORT_WAIT).await;

        // 4. Send `abort` (if streaming/compacting/gate) and `abort_bash` (if bash active).
        let (need_abort, need_abort_bash) = {
            let st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.exited {
                (false, false)
            } else {
                (
                    st.busy || st.compacting || st.gate || st.needs_settle_probe,
                    st.bash_active(),
                )
            }
        };
        if need_abort {
            let mut obj = Map::new();
            obj.insert("type".to_string(), Value::String("abort".to_string()));
            let _ = self.shared.send_command_fire_and_forget(obj);
        }
        if need_abort_bash {
            let mut obj = Map::new();
            obj.insert("type".to_string(), Value::String("abort_bash".to_string()));
            let _ = self.shared.send_command_fire_and_forget(obj);
        }

        // 5. Wait up to `drain_timeout` for settle.
        let settled_cleanly = self.wait_for_settle(drain_timeout).await;

        // 6. Send `get_state` to capture latest `session_file`, `model`, `thinking_level`.
        let latest_state = if !self.is_exited() {
            match tokio::time::timeout(DRAIN_AUX_CMD_TIMEOUT, self.get_state()).await {
                Ok(Ok(state)) => Some(state),
                _ => Some(self.pi_state()),
            }
        } else {
            Some(self.pi_state())
        };

        // 7. Close stdin, wait up to `grace` for clean exit, then `kill_tree`.
        self.shared.close_stdin();

        let mut exit_rx = self.shared.exit_tx.subscribe();
        let clean_exit = if exit_rx.borrow().is_some() {
            true
        } else {
            tokio::time::timeout(grace, async {
                loop {
                    if exit_rx.borrow().is_some() {
                        return;
                    }
                    if exit_rx.changed().await.is_err() {
                        return;
                    }
                }
            })
            .await
            .is_ok()
        };

        let mut killed_forcibly = false;
        let exit_status = if clean_exit {
            self.current_exit_status()
        } else {
            killed_forcibly = true;
            self.kill().await.ok().flatten()
        };

        DrainReport {
            cancelled_ui_ids,
            discarded_steering,
            discarded_follow_up,
            settled_cleanly,
            latest_state,
            exit_status,
            killed_forcibly,
            diagnostics: self.diagnostics(),
        }
    }

    /// Immediately terminate the Pi child process tree and reap the child.
    pub async fn kill(&self) -> Result<Option<ExitStatus>, RpcError> {
        self.shared.close_stdin();
        if let Some(status) = *self.shared.exit_tx.borrow() {
            return Ok(status);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .proc_ctrl
            .send(ProcControl::Kill {
                grace: Duration::from_millis(500),
                reply: reply_tx,
            })
            .is_err()
        {
            return Ok(self.current_exit_status());
        }
        match reply_rx.await {
            Ok(Ok(status)) => Ok(status),
            Ok(Err(err)) => Err(RpcError::Runtime(err)),
            Err(_) => Ok(self.current_exit_status()),
        }
    }

    async fn wait_for_gate_clear(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.shared.state_notify.notified();
            {
                let st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
                if !st.gate || st.exited {
                    return;
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return;
            }
        }
    }
}

impl Drop for RpcClient {
    fn drop(&mut self) {
        // Closing stdin and dropping `proc_ctrl` signals the process supervisor task to
        // terminate any still-running child process tree cleanly.
        self.shared.close_stdin();
    }
}

async fn run_stdin_writer(
    mut stdin: tokio::process::ChildStdin,
    mut rx: mpsc::UnboundedReceiver<String>,
) {
    while let Some(mut line) = rx.recv().await {
        line.push('\n');
        if stdin.write_all(line.as_bytes()).await.is_err() {
            break;
        }
        if stdin.flush().await.is_err() {
            break;
        }
    }
    let _ = stdin.shutdown().await;
}

async fn run_stderr_reader(
    mut stderr: tokio::process::ChildStderr,
    shared: Arc<RpcShared>,
    done: oneshot::Sender<()>,
) {
    let mut buf = [0u8; 4096];
    loop {
        match stderr.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                shared.push_diagnostic_bytes(&buf[..n]);
            }
        }
    }
    let _ = done.send(());
}

async fn run_stdout_reader(
    mut stdout: tokio::process::ChildStdout,
    shared: Arc<RpcShared>,
    done: oneshot::Sender<()>,
) {
    let mut framer = JsonlFramer::new();
    let mut buf = [0u8; 8192];
    loop {
        match stdout.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                for rec in framer.push_bytes(&buf[..n]) {
                    handle_framed_record(&shared, rec);
                }
            }
        }
    }
    if let Some(rec) = framer.finish() {
        handle_framed_record(&shared, rec);
    }
    let _ = done.send(());
}

fn handle_framed_record(shared: &Arc<RpcShared>, rec: FramedRecord) {
    match rec {
        FramedRecord::NonJson(line) => {
            shared.push_diagnostic_line(&line);
        }
        FramedRecord::Json(value) => {
            handle_json_record(shared, value);
        }
    }
}

fn handle_json_record(shared: &Arc<RpcShared>, record: Value) {
    let Some(kind) = record.get("type").and_then(Value::as_str) else {
        shared.push_diagnostic_line(&record.to_string());
        return;
    };

    match kind {
        "response" => handle_response_record(shared, record),
        "extension_ui_request" => handle_extension_ui_record(shared, record),
        _ => handle_session_event_record(shared, record),
    }
}

fn handle_response_record(shared: &Arc<RpcShared>, record: Value) {
    let resp = RpcResponse::from_value(record);

    // Update prompt/bash state synchronously in wire arrival order before waking callers.
    if let Some(id) = resp.id.as_deref() {
        let bash_finished = {
            let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if resp.command.as_deref() == Some("prompt") {
                let disp = PromptDisposition::from_wire(
                    resp.data
                        .as_ref()
                        .and_then(|d| d.get("disposition"))
                        .and_then(Value::as_str),
                );
                st.on_prompt_response(resp.success, &disp);
            }
            st.on_bash_finished(id)
        };

        if bash_finished {
            let _ = shared.events_tx.send(RpcEvent::BashCompleted {
                id: id.to_string(),
                success: resp.success,
                data: resp.data.clone(),
                error: resp.error.clone(),
            });
            shared.state_notify.notify_waiters();
        }

        // 1. Direct pending command correlation by `id`.
        let waiter = {
            shared
                .pending_responses
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(id)
        };
        if let Some(tx) = waiter {
            let _ = tx.send(resp);
            return;
        }

        // 2. Authoritative settle probe `get_state` correlation.
        let probe_result = if resp.success {
            resp.data
                .as_ref()
                .ok_or(())
                .and_then(|d| PiState::from_data(d).map_err(|_| ()))
        } else {
            Err(())
        };

        let outcome = {
            let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_settle_probe_response(id, probe_result)
        };

        match outcome {
            SettleProbeOutcome::Settled {
                aborted,
                stop_reason,
                error,
                state,
                pruned_ui_ids,
            } => {
                for pruned_id in pruned_ui_ids {
                    let _ = shared.events_tx.send(RpcEvent::UiResolved {
                        id: pruned_id,
                        cancelled: true,
                        timed_out: false,
                    });
                }
                let _ = shared.events_tx.send(RpcEvent::StateUpdated(state.clone()));
                let _ = shared.events_tx.send(RpcEvent::TurnSettled {
                    aborted,
                    stop_reason,
                    error,
                    state,
                });
                shared.state_notify.notify_waiters();
            }
            SettleProbeOutcome::StillActive(state) => {
                let _ = shared.events_tx.send(RpcEvent::StateUpdated(state));
                shared.state_notify.notify_waiters();
            }
            SettleProbeOutcome::Stale | SettleProbeOutcome::Failed => {}
        }
    } else if !resp.success {
        // Uncorrelated error response (e.g. `command: "parse"`).
        if let Some(err) = resp.error {
            shared.push_diagnostic_line(&format!("rpc error: {err}"));
        }
    }
}

fn handle_extension_ui_record(shared: &Arc<RpcShared>, record: Value) {
    let classification = {
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        st.on_extension_ui_request(&record, Instant::now(), SystemTime::now())
    };

    match classification {
        UiRequestClassification::BlockingDialog {
            request,
            effective_timeout,
        } => {
            let req_id = request.id.clone();
            let _ = shared.events_tx.send(RpcEvent::UiRequest(request));
            shared.state_notify.notify_waiters();

            let shared_clone = Arc::clone(shared);
            tokio::spawn(async move {
                tokio::time::sleep(effective_timeout).await;
                let won = {
                    let mut st = shared_clone.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.claim_ui_for_cancel(&req_id).is_some()
                };
                if won {
                    let _ = shared_clone.write_json(&json!({
                        "type": "extension_ui_response",
                        "id": req_id,
                        "cancelled": true,
                    }));
                    let _ = shared_clone.events_tx.send(RpcEvent::UiResolved {
                        id: req_id,
                        cancelled: true,
                        timed_out: true,
                    });
                    shared_clone.state_notify.notify_waiters();
                }
            });
        }
        UiRequestClassification::FireAndForget(notice) => {
            let _ = shared.events_tx.send(RpcEvent::UiNotice(notice));
        }
        UiRequestClassification::Ignored => {}
    }
}

fn handle_session_event_record(shared: &Arc<RpcShared>, record: Value) {
    let probe_id = {
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        let should_probe = st.on_session_event(&record);
        if should_probe {
            let id = shared.next_command_id();
            st.mark_probe_in_flight(id.clone());
            Some(id)
        } else {
            None
        }
    };

    let _ = shared.events_tx.send(RpcEvent::SessionEvent(record));

    if let Some(id) = probe_id
        && shared
            .write_json(&json!({
                "id": id,
                "type": "get_state",
            }))
            .is_err()
    {
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.probe_in_flight.as_deref() == Some(id.as_str()) {
            st.probe_in_flight = None;
        }
    }

    shared.state_notify.notify_waiters();
}

async fn run_process_supervisor(
    mut proc: ManagedProcess,
    mut ctrl_rx: mpsc::UnboundedReceiver<ProcControl>,
    shared: Arc<RpcShared>,
    stdout_done: oneshot::Receiver<()>,
    stderr_done: oneshot::Receiver<()>,
) {
    let status = tokio::select! {
        res = proc.wait() => res.ok(),
        cmd = ctrl_rx.recv() => {
            match cmd {
                Some(ProcControl::Kill { grace, reply }) => {
                    let kill_res = proc.kill_tree(grace).await;
                    let status = kill_res.as_ref().ok().copied().flatten();
                    drain_io_briefly(stdout_done, stderr_done).await;
                    shared.mark_exited(status);
                    let _ = reply.send(kill_res);
                    return;
                }
                None => {
                    let status = proc.kill_tree(Duration::from_millis(200)).await.ok().flatten();
                    drain_io_briefly(stdout_done, stderr_done).await;
                    shared.mark_exited(status);
                    return;
                }
            }
        }
    };

    drain_io_briefly(stdout_done, stderr_done).await;
    shared.mark_exited(status);
}

async fn drain_io_briefly(stdout_done: oneshot::Receiver<()>, stderr_done: oneshot::Receiver<()>) {
    let _ = tokio::time::timeout(EXIT_IO_DRAIN_WAIT, async {
        let _ = stdout_done.await;
        let _ = stderr_done.await;
    })
    .await;
}

fn has_mode_flag(args: &[String]) -> bool {
    args.iter()
        .any(|a| a == "--mode" || a.starts_with("--mode="))
}

fn ensure_success(command: &str, resp: &RpcResponse) -> Result<(), RpcError> {
    if resp.success {
        return Ok(());
    }
    Err(RpcError::RpcRejected {
        command: resp.command.clone().unwrap_or_else(|| command.to_string()),
        error: resp
            .error
            .clone()
            .unwrap_or_else(|| "unknown RPC error".to_string()),
    })
}

fn parse_prompt_response(command: &str, resp: RpcResponse) -> Result<PromptResponse, RpcError> {
    ensure_success(command, &resp)?;
    let disposition = PromptDisposition::from_wire(
        resp.data
            .as_ref()
            .and_then(|d| d.get("disposition"))
            .and_then(Value::as_str),
    );
    Ok(PromptResponse {
        disposition,
        raw: resp.raw,
    })
}

fn extract_string_array(val: Option<&Value>) -> Vec<String> {
    val.and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn is_cancelled_response(resp: &RpcResponse) -> bool {
    resp.data
        .as_ref()
        .and_then(|d| d.get("cancelled"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

#[cfg(unix)]
fn exit_signal(status: Option<ExitStatus>) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt;
    status.and_then(|s| s.signal())
}

#[cfg(not(unix))]
fn exit_signal(_status: Option<ExitStatus>) -> Option<i32> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::PiCommand;
    use std::env;
    use std::ffi::OsString;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let n = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir = env::temp_dir().join(format!(
                "pi-mcp-rpc-test-{label}-{}-{n}",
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

    fn node_mock_command(script_path: &Path) -> PiCommand {
        let program = if cfg!(windows) {
            PathBuf::from("node.exe")
        } else {
            PathBuf::from("node")
        };
        PiCommand {
            program,
            prefix_args: vec![OsString::from(script_path)],
            extra_env: Vec::new(),
            display_path: script_path.to_path_buf(),
        }
    }

    fn write_mock_pi_script(dir: &Path, body: &str) -> PathBuf {
        let script = dir.join("mock-pi.mjs");
        fs::write(&script, body).expect("write mock pi script");
        script
    }

    const MOCK_PI_SCRIPT: &str = r#"
import { StringDecoder } from "node:string_decoder";

let state = {
  model: { id: "mock-1", provider: "mock-provider" },
  thinkingLevel: "medium",
  isStreaming: false,
  isCompacting: false,
  steeringMode: "one-at-a-time",
  followUpMode: "one-at-a-time",
  sessionFile: "/tmp/mock-session-1.jsonl",
  sessionId: "mock-sid-1",
  sessionName: "initial",
  autoCompactionEnabled: true,
  messageCount: 0,
  pendingMessageCount: 0,
};

let queuedSteering = [];
let queuedFollowUp = [];
let activeBashTimer = null;
let activeBashId = null;
let activePromptTimer = null;
let uiResponses = [];

const send = (obj) => {
  process.stdout.write(JSON.stringify(obj) + "\n");
};

const decoder = new StringDecoder("utf8");
let buf = "";

process.stdin.on("data", (chunk) => {
  buf += decoder.write(chunk);
  let idx;
  while ((idx = buf.indexOf("\n")) !== -1) {
    const line = buf.slice(0, idx).replace(/\r$/, "");
    buf = buf.slice(idx + 1);
    if (!line.trim()) continue;
    let cmd;
    try {
      cmd = JSON.parse(line);
    } catch (err) {
      send({ type: "response", command: "parse", success: false, error: String(err) });
      continue;
    }
    handle(cmd);
  }
});

process.stdin.on("end", () => {
  setTimeout(() => process.exit(0), 20);
});

function handle(cmd) {
  switch (cmd.type) {
    case "get_state":
      send({ id: cmd.id, type: "response", command: "get_state", success: true, data: state });
      return;
    case "get_messages":
      send({ id: cmd.id, type: "response", command: "get_messages", success: true, data: { messages: [] } });
      return;
    case "set_model":
      state.model = { id: cmd.modelId, provider: cmd.provider };
      send({ id: cmd.id, type: "response", command: "set_model", success: true, data: state.model });
      return;
    case "set_thinking_level":
      state.thinkingLevel = cmd.level;
      send({ id: cmd.id, type: "response", command: "set_thinking_level", success: true });
      return;
    case "new_session":
      state.sessionFile = "/tmp/mock-session-2.jsonl";
      state.sessionId = "mock-sid-2";
      send({ id: cmd.id, type: "response", command: "new_session", success: true, data: { cancelled: false } });
      return;
    case "prompt": {
      if (cmd.message === "/handled") {
        send({ id: cmd.id, type: "response", command: "prompt", success: true, data: { disposition: "handled" } });
        return;
      }
      if (cmd.message === "ui-test") {
        send({ id: cmd.id, type: "response", command: "prompt", success: true, data: { disposition: "started" } });
        state.isStreaming = true;
        send({ type: "agent_start" });
        send({ type: "extension_ui_request", id: "ui-notify-1", method: "notify", message: "hello" });
        send({
          type: "extension_ui_request",
          id: "ui-confirm-1",
          method: "confirm",
          title: "Confirm?",
          message: "Allow action",
          timeout: 5000,
        });
        return;
      }
      if (cmd.message === "ui-timeout-test") {
        send({ id: cmd.id, type: "response", command: "prompt", success: true, data: { disposition: "started" } });
        state.isStreaming = true;
        send({ type: "agent_start" });
        send({
          type: "extension_ui_request",
          id: "ui-timeout-1",
          method: "input",
          title: "Fast timeout",
          timeout: 80,
        });
        return;
      }
      if (cmd.message === "long-run") {
        send({ id: cmd.id, type: "response", command: "prompt", success: true, data: { disposition: "started" } });
        state.isStreaming = true;
        send({ type: "agent_start" });
        activePromptTimer = setTimeout(() => {
          state.isStreaming = false;
          send({ type: "agent_settled", aborted: false });
        }, 10000);
        return;
      }
      if (cmd.message === "echo-images") {
        send({ id: cmd.id, type: "response", command: "prompt", success: true, data: { disposition: "handled", images: cmd.images } });
        return;
      }
      send({ id: cmd.id, type: "response", command: "prompt", success: true, data: { disposition: "started" } });
      state.isStreaming = true;
      send({ type: "agent_start" });
      send({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "hi\u2028there" } });
      send({ type: "message_end", message: { role: "assistant", stopReason: "stop" } });
      state.isStreaming = false;
      send({ type: "agent_settled", aborted: false });
      return;
    }
    case "steer":
      queuedSteering.push(cmd.message);
      send({ id: cmd.id, type: "response", command: "steer", success: true, data: { disposition: "queued" } });
      return;
    case "follow_up":
      queuedFollowUp.push(cmd.message);
      send({ id: cmd.id, type: "response", command: "follow_up", success: true, data: { disposition: "queued" } });
      return;
    case "clear_queue": {
      const out = { steering: queuedSteering, followUp: queuedFollowUp };
      queuedSteering = [];
      queuedFollowUp = [];
      send({ id: cmd.id, type: "response", command: "clear_queue", success: true, data: out });
      return;
    }
    case "abort":
      if (activePromptTimer) {
        clearTimeout(activePromptTimer);
        activePromptTimer = null;
      }
      if (state.isStreaming) {
        state.isStreaming = false;
        send({ type: "agent_settled", aborted: true });
      }
      send({ id: cmd.id, type: "response", command: "abort", success: true });
      return;
    case "bash":
      activeBashId = cmd.id;
      send({ type: "bash_execution_update", id: cmd.id, delta: "running...\n" });
      activeBashTimer = setTimeout(() => {
        activeBashTimer = null;
        activeBashId = null;
        send({
          id: cmd.id,
          type: "response",
          command: "bash",
          success: true,
          data: { output: "ok", exitCode: 0, cancelled: false, truncated: false },
        });
      }, 2000);
      return;
    case "abort_bash":
      if (activeBashTimer && activeBashId) {
        clearTimeout(activeBashTimer);
        const bid = activeBashId;
        activeBashTimer = null;
        activeBashId = null;
        send({
          id: bid,
          type: "response",
          command: "bash",
          success: true,
          data: { output: "", exitCode: 130, cancelled: true, truncated: false },
        });
      }
      send({ id: cmd.id, type: "response", command: "abort_bash", success: true });
      return;
    case "extension_ui_response":
      uiResponses.push(cmd);
      if (state.isStreaming) {
        state.isStreaming = false;
        send({ type: "message_end", message: { role: "assistant", stopReason: "stop" } });
        send({ type: "agent_settled", aborted: Boolean(cmd.cancelled) });
      }
      return;
    case "get_ui_responses":
      send({ id: cmd.id, type: "response", command: "get_ui_responses", success: true, data: { responses: uiResponses } });
      return;
    default:
      send({ id: cmd.id, type: "response", command: cmd.type, success: false, error: `unknown command ${cmd.type}` });
  }
}
"#;

    #[tokio::test]
    async fn mock_pi_handshake_prompt_images_raw_rpc_sync_and_ui_race() {
        let tmp = TempDir::new("mock-e2e");
        let script = write_mock_pi_script(tmp.path(), MOCK_PI_SCRIPT);

        let mut opts = RpcSpawnOptions::new(tmp.path().to_path_buf());
        opts.command_override = Some(node_mock_command(&script));
        opts.start_timeout = Duration::from_secs(5);
        opts.ui_timeout = Duration::from_secs(5);

        let client = RpcClient::spawn(opts).await.expect("spawn mock pi");
        let mut events = client.subscribe();

        // 1. Handshake populated initial PiState.
        let initial = client.pi_state();
        assert_eq!(initial.session_id.as_deref(), Some("mock-sid-1"));
        assert_eq!(
            initial.session_file.as_deref(),
            Some("/tmp/mock-session-1.jsonl")
        );
        assert_eq!(
            initial.model_display().as_deref(),
            Some("mock-provider/mock-1")
        );

        // 2. Handled prompt completes immediately.
        let handled = client
            .prompt("/handled", &[], None)
            .await
            .expect("handled prompt");
        assert_eq!(handled.disposition, PromptDisposition::Handled);
        assert!(client.snapshot().is_idle());

        // 3. Images are normalized to {"type":"image","data":...,"mimeType":...}.
        let img_resp = client
            .prompt(
                "echo-images",
                &[ImageInput {
                    data: "AQID".to_string(),
                    mime_type: "image/png".to_string(),
                }],
                None,
            )
            .await
            .expect("image prompt");
        assert_eq!(
            img_resp.raw["data"]["images"],
            json!([{"type": "image", "data": "AQID", "mimeType": "image/png"}])
        );

        // 4. Normal started prompt settles via authoritative get_state probe.
        let started = client
            .prompt("hello", &[], None)
            .await
            .expect("started prompt");
        assert_eq!(started.disposition, PromptDisposition::Started);
        assert!(client.wait_for_settle(Duration::from_secs(3)).await);

        // 5. raw_rpc for new_session triggers automatic get_state refresh.
        let raw_resp = client
            .raw_rpc(json!({"type": "new_session"}))
            .await
            .expect("raw_rpc new_session");
        assert!(raw_resp.success);
        assert_eq!(
            client.pi_state().session_file.as_deref(),
            Some("/tmp/mock-session-2.jsonl")
        );

        // 6. Blocking UI dialog answered via ui_respond; second answer fails atomically.
        client.prompt("ui-test", &[], None).await.expect("ui-test");
        let mut saw_notice = false;
        let mut saw_dialog = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !(saw_notice && saw_dialog) {
            let ev = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("wait ui event")
                .expect("broadcast ok");
            match ev {
                RpcEvent::UiNotice(n) if n.method == "notify" => saw_notice = true,
                RpcEvent::UiRequest(r) if r.id == "ui-confirm-1" => saw_dialog = true,
                _ => {}
            }
        }
        client
            .ui_respond("ui-confirm-1", UiResponsePayload::Confirmed(true))
            .expect("first ui_respond wins");
        let dup = client.ui_respond("ui-confirm-1", UiResponsePayload::Confirmed(false));
        assert!(matches!(
            dup,
            Err(RpcError::UiRequestExpiredOrAnswered { .. })
        ));
        assert!(client.wait_for_settle(Duration::from_secs(3)).await);

        // 7. Blocking UI dialog timeout auto-cancels and rejects late ui_respond.
        client
            .prompt("ui-timeout-test", &[], None)
            .await
            .expect("ui-timeout-test");
        assert!(client.wait_for_settle(Duration::from_secs(3)).await);
        let late = client.ui_respond("ui-timeout-1", UiResponsePayload::Value("late".into()));
        assert!(matches!(
            late,
            Err(RpcError::UiRequestExpiredOrAnswered { .. })
        ));

        // Verify mock Pi received exactly 2 UI responses (no duplicates).
        let recorded = client
            .raw_rpc(json!({"type": "get_ui_responses"}))
            .await
            .expect("get_ui_responses");
        let responses = recorded.data.unwrap()["responses"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(responses.len(), 2);
        assert_eq!(responses[0]["id"], "ui-confirm-1");
        assert_eq!(responses[0]["confirmed"], true);
        assert_eq!(responses[1]["id"], "ui-timeout-1");
        assert_eq!(responses[1]["cancelled"], true);

        let report = client
            .drain(Duration::from_secs(3), Duration::from_secs(2))
            .await;
        assert!(report.settled_cleanly);
        assert!(!report.killed_forcibly);
    }

    #[tokio::test]
    async fn mock_pi_drain_cancels_ui_clears_queue_aborts_run_and_bash() {
        let tmp = TempDir::new("mock-drain");
        let script = write_mock_pi_script(tmp.path(), MOCK_PI_SCRIPT);

        let mut opts = RpcSpawnOptions::new(tmp.path().to_path_buf());
        opts.command_override = Some(node_mock_command(&script));
        opts.start_timeout = Duration::from_secs(5);

        let client = RpcClient::spawn(opts).await.expect("spawn mock pi");
        client
            .set_model("anthropic", "claude-test", Some("high"))
            .await
            .expect("set_model");
        assert_eq!(client.pi_state().thinking_level.as_deref(), Some("high"));

        // Start a long run, queue steer + follow_up, and start a background bash command.
        client
            .prompt("long-run", &[], None)
            .await
            .expect("start long-run");
        client.steer("steer-1", &[]).await.expect("steer");
        client.follow_up("follow-1", &[]).await.expect("follow_up");

        // Start bash and immediately drop its future on a tiny timeout so `bash_active` stays true.
        let bash_res =
            tokio::time::timeout(Duration::from_millis(50), client.bash("sleep 2", true)).await;
        assert!(bash_res.is_err(), "bash should still be running");
        assert!(client.snapshot().bash_active);

        // Drain must clear queue, abort run + bash, settle cleanly, capture state, and exit.
        let report = client
            .drain(Duration::from_secs(3), Duration::from_secs(2))
            .await;
        assert_eq!(report.discarded_steering, vec!["steer-1"]);
        assert_eq!(report.discarded_follow_up, vec!["follow-1"]);
        assert!(report.settled_cleanly);
        assert!(!report.killed_forcibly);
        assert_eq!(
            report
                .latest_state
                .as_ref()
                .and_then(|s| s.session_file.as_deref()),
            Some("/tmp/mock-session-1.jsonl")
        );
        assert!(client.is_exited());
    }

    #[tokio::test]
    async fn startup_failure_returns_stderr_diagnostics_and_exits_cleanly() {
        let tmp = TempDir::new("mock-fail");
        let script = write_mock_pi_script(
            tmp.path(),
            r#"
process.stderr.write("fatal: bad model config\n");
process.exit(2);
"#,
        );

        let mut opts = RpcSpawnOptions::new(tmp.path().to_path_buf());
        opts.command_override = Some(node_mock_command(&script));
        opts.start_timeout = Duration::from_secs(5);

        let err = RpcClient::spawn(opts)
            .await
            .err()
            .expect("startup should fail");
        let msg = err.to_string();
        assert!(
            msg.contains("fatal: bad model config"),
            "expected stderr in startup error, got: {msg}"
        );
    }
}
