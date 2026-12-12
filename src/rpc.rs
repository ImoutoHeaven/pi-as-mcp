//! Wire-faithful `pi --mode rpc` JSONL client (`docs/design.md` §§2, 3.1–3.3, 4.1–4.3).
//!
//! Depends strictly on `crate::runtime` (zero `rmcp` imports).

pub mod framing;
pub mod state;
pub mod types;

pub use framing::{DIAGNOSTIC_RING_CAP, DiagnosticRing, FramedRecord, JsonlFramer};
pub use state::{RpcState, SettleProbeOutcome, UiRequestClassification};
pub use types::{
    ClearQueueResult, DEFAULT_START_TIMEOUT, DrainReport, ImageInput, PendingUiRequest, PiState,
    PromptDisposition, PromptResponse, RpcError, RpcEvent, RpcResponse, RpcSnapshot,
    RpcSpawnOptions, StreamingBehavior, UiDialogMethod, UiNotice, UiResponsePayload,
};

use crate::runtime::{ManagedProcess, RuntimeError, resolve_pi_command, spawn_pi_piped};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, OwnedSemaphorePermit, broadcast, mpsc, oneshot, watch};

const EVENT_BROADCAST_CAPACITY: usize = 512;
const SETTLE_PROBE_ID_PREFIX: &str = "probe-";
const EXIT_IO_DRAIN_WAIT: Duration = Duration::from_millis(500);
const GATE_ABORT_WAIT: Duration = Duration::from_secs(1);
const DRAIN_AUX_CMD_TIMEOUT: Duration = Duration::from_secs(2);

enum ProcControl {
    Kill {
        grace: Duration,
        reply: oneshot::Sender<Result<Option<ExitStatus>, RuntimeError>>,
    },
}

enum MetadataUpdate {
    GetState,
    SetModel,
    CycleModel,
}

impl MetadataUpdate {
    fn apply(self, state: &mut RpcState, response: &RpcResponse) -> Option<PiState> {
        if !response.success {
            return None;
        }
        let data = response.data.as_ref().filter(|v| v.is_object())?;
        match self {
            Self::GetState => {
                state.update_pi_state(PiState::from_data(data).ok()?);
            }
            Self::SetModel => state.pi_state.model = Some(data.clone()),
            Self::CycleModel => {
                let model = data.get("model").filter(|v| v.is_object())?;
                let level = data.get("thinkingLevel")?.as_str()?;
                state.pi_state.model = Some(model.clone());
                state.pi_state.thinking_level = Some(level.to_string());
            }
        }
        Some(state.pi_state.clone())
    }
}

struct PendingCommand {
    response: Option<oneshot::Sender<RpcResponse>>,
    metadata: Option<MetadataUpdate>,
}

struct RpcShared {
    state: Mutex<RpcState>,
    pending_commands: Mutex<HashMap<String, PendingCommand>>,
    diagnostics: Mutex<DiagnosticRing>,
    next_id: AtomicU64,
    stdin_tx: Mutex<Option<mpsc::UnboundedSender<String>>>,
    events_tx: broadcast::Sender<RpcEvent>,
    state_notify: Arc<Notify>,
    exit_tx: watch::Sender<Option<Option<ExitStatus>>>,
}

impl RpcShared {
    fn new(ui_timeout: Duration, stdin_tx: mpsc::UnboundedSender<String>) -> Self {
        let (events_tx, _) = broadcast::channel(EVENT_BROADCAST_CAPACITY);
        let (exit_tx, _) = watch::channel(None);
        Self {
            state: Mutex::new(RpcState::new(PiState::default(), ui_timeout)),
            pending_commands: Mutex::new(HashMap::new()),
            diagnostics: Mutex::new(DiagnosticRing::default()),
            next_id: AtomicU64::new(1),
            stdin_tx: Mutex::new(Some(stdin_tx)),
            events_tx,
            state_notify: Arc::new(Notify::new()),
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
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.exited {
            return;
        }
        let pruned_ui_ids = st.mark_exited(exit_code, signal);

        // Persist status before waking command waiters, even without watch receivers.
        let _ = self.exit_tx.send_replace(Some(status));
        self.close_stdin();
        self.pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();

        for id in pruned_ui_ids {
            self.publish_event(
                &st,
                RpcEvent::UiResolved {
                    id,
                    cancelled: true,
                    timed_out: false,
                },
            );
        }
        self.publish_event(
            &st,
            RpcEvent::Exited {
                exit_code,
                signal,
                diagnostics: self.diagnostics_text(),
            },
        );
    }

    // The state guard makes state changes and their events atomic to snapshot/flush callers.
    fn publish_event(&self, _state: &MutexGuard<'_, RpcState>, event: RpcEvent) {
        let _ = self.events_tx.send(event);
        self.state_notify.notify_waiters();
    }

    fn register_pending(
        &self,
        id: String,
        metadata: Option<MetadataUpdate>,
    ) -> oneshot::Receiver<RpcResponse> {
        let (response, received) = oneshot::channel();
        self.pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                id,
                PendingCommand {
                    response: Some(response),
                    metadata,
                },
            );
        received
    }

    fn unregister_pending(&self, id: &str) {
        self.pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }

    fn abandon_waiter(&self, id: &str) {
        let mut pending = self
            .pending_commands
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(command) = pending.get_mut(id) {
            if command.metadata.is_some() {
                // Pi still applies admitted mutations; retain their metadata until the wire response.
                command.response = None;
            } else {
                pending.remove(id);
            }
        }
    }

    fn send_command_raw(
        self: &Arc<Self>,
        mut obj: Map<String, Value>,
    ) -> Result<PendingResponse, RpcError> {
        let id = self.next_command_id();
        obj.insert("id".to_string(), Value::String(id.clone()));
        let command = obj.get("type").and_then(Value::as_str).unwrap_or("");
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.exited {
            drop(st);
            return Err(self.process_exited_error());
        }
        let metadata = match command {
            "get_state" => Some(MetadataUpdate::GetState),
            "set_model" => Some(MetadataUpdate::SetModel),
            "cycle_model" => Some(MetadataUpdate::CycleModel),
            _ => None,
        };
        let response = self.register_pending(id.clone(), metadata);
        st.on_command_queued(id.clone(), command);
        if let Err(err) = self.write_json(&Value::Object(obj)) {
            self.unregister_pending(&id);
            let _ = st.on_command_finished(&id);
            drop(st);
            self.state_notify.notify_waiters();
            return Err(err);
        }
        drop(st);
        self.state_notify.notify_waiters();
        Ok(PendingResponse {
            shared: Arc::clone(self),
            id,
            response,
        })
    }

    fn send_settle_probe_if_needed(&self) {
        let probe_id = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.should_send_settle_probe() {
                let id = format!(
                    "{SETTLE_PROBE_ID_PREFIX}{}",
                    self.next_id.fetch_add(1, Ordering::Relaxed)
                );
                st.mark_probe_in_flight(id.clone());
                Some(id)
            } else {
                None
            }
        };
        if let Some(id) = probe_id
            && self
                .write_json(&json!({"id": id, "type": "get_state"}))
                .is_err()
        {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.probe_in_flight.as_deref() == Some(id.as_str()) {
                st.probe_in_flight = None;
            }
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

// Owns only response correlation. Work state is cleared by wire responses or exit,
// so cancellation removes an abandoned waiter without pretending the command stopped.
struct PendingResponse {
    shared: Arc<RpcShared>,
    id: String,
    response: oneshot::Receiver<RpcResponse>,
}

impl Future for PendingResponse {
    type Output = Result<RpcResponse, RpcError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match Pin::new(&mut this.response).poll(cx) {
            Poll::Ready(Ok(response)) => Poll::Ready(Ok(response)),
            Poll::Ready(Err(_)) => Poll::Ready(Err(this.shared.process_exited_error())),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for PendingResponse {
    fn drop(&mut self) {
        self.shared.abandon_waiter(&self.id);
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
        Self::spawn_inner(opts, None).await
    }

    /// Spawn while retaining a reserved process slot until process teardown completes.
    pub async fn spawn_with_permit(
        opts: RpcSpawnOptions,
        process_permit: OwnedSemaphorePermit,
    ) -> Result<Self, RpcError> {
        Self::spawn_inner(opts, Some(process_permit)).await
    }

    async fn spawn_inner(
        opts: RpcSpawnOptions,
        process_permit: Option<OwnedSemaphorePermit>,
    ) -> Result<Self, RpcError> {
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
            process_permit,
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

    /// Share the notification used by event pumps without retaining this process client.
    pub fn event_signal(&self) -> Arc<Notify> {
        Arc::clone(&self.shared.state_notify)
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

    /// Enqueue prompt synchronously; the returned owned future only waits for its response.
    pub fn prompt(
        &self,
        message: &str,
        images: &[ImageInput],
        streaming_behavior: Option<StreamingBehavior>,
    ) -> impl Future<Output = Result<PromptResponse, RpcError>> + Send + 'static + use<> {
        self.message_command("prompt", message, images, streaming_behavior)
    }

    /// Enqueue a steering message with optional base64 images.
    pub fn steer(
        &self,
        message: &str,
        images: &[ImageInput],
    ) -> impl Future<Output = Result<PromptResponse, RpcError>> + Send + 'static + use<> {
        self.message_command("steer", message, images, None)
    }

    /// Enqueue a follow-up message with optional base64 images.
    pub fn follow_up(
        &self,
        message: &str,
        images: &[ImageInput],
    ) -> impl Future<Output = Result<PromptResponse, RpcError>> + Send + 'static + use<> {
        self.message_command("follow_up", message, images, None)
    }

    fn message_command(
        &self,
        command: &str,
        message: &str,
        images: &[ImageInput],
        streaming_behavior: Option<StreamingBehavior>,
    ) -> impl Future<Output = Result<PromptResponse, RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String(command.to_string()));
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
        let response = self.shared.send_command_raw(obj);
        let command = command.to_string();
        async move {
            let resp = response?.await?;
            parse_prompt_response(&command, resp)
        }
    }

    /// Enqueue abort for the current streaming turn or compaction.
    pub fn abort(&self) -> impl Future<Output = Result<(), RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("abort".to_string()));
        let response = self.shared.send_command_raw(obj);
        async move {
            let resp = response?.await?;
            ensure_success("abort", &resp)
        }
    }

    /// Enqueue clear_queue and return discarded steering and follow-up messages.
    pub fn clear_queue(
        &self,
    ) -> impl Future<Output = Result<ClearQueueResult, RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("clear_queue".to_string()));
        let response = self.shared.send_command_raw(obj);
        async move {
            let resp = response?.await?;
            ensure_success("clear_queue", &resp)?;
            let data = resp.data.as_ref();
            Ok(ClearQueueResult {
                steering: extract_string_array(data.and_then(|d| d.get("steering"))),
                follow_up: extract_string_array(data.and_then(|d| d.get("followUp"))),
            })
        }
    }

    /// Enqueue get_state; successful metadata is applied in wire arrival order.
    pub fn get_state(
        &self,
    ) -> impl Future<Output = Result<PiState, RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("get_state".to_string()));
        let response = self.shared.send_command_raw(obj);
        async move {
            let resp = response?.await?;
            ensure_success("get_state", &resp)?;
            let data = resp
                .data
                .as_ref()
                .ok_or_else(|| RpcError::InvalidResponse {
                    command: "get_state".to_string(),
                    reason: "missing data field".to_string(),
                })?;
            PiState::from_data(data)
        }
    }

    /// Enqueue get_messages and return its data payload.
    pub fn get_messages(
        &self,
    ) -> impl Future<Output = Result<Value, RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert(
            "type".to_string(),
            Value::String("get_messages".to_string()),
        );
        let response = self.shared.send_command_raw(obj);
        async move {
            let resp = response?.await?;
            ensure_success("get_messages", &resp)?;
            Ok(resp.data.unwrap_or_else(|| json!({"messages": []})))
        }
    }

    /// Enqueue one set_model command. A subsequent thinking-level change is a separate admission.
    pub fn set_model(
        &self,
        provider: &str,
        model_id: &str,
    ) -> impl Future<Output = Result<Value, RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("set_model".to_string()));
        obj.insert("provider".to_string(), Value::String(provider.to_string()));
        obj.insert("modelId".to_string(), Value::String(model_id.to_string()));
        let response = self.shared.send_command_raw(obj);
        async move {
            let resp = response?.await?;
            ensure_success("set_model", &resp)?;
            Ok(resp.data.unwrap_or(Value::Null))
        }
    }

    /// Pi acknowledges the request but only reports effective changes via thinking_level_changed.
    pub fn set_thinking_level(
        &self,
        level: &str,
    ) -> impl Future<Output = Result<(), RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert(
            "type".to_string(),
            Value::String("set_thinking_level".to_string()),
        );
        obj.insert("level".to_string(), Value::String(level.to_string()));
        let response = self.shared.send_command_raw(obj);
        async move {
            let resp = response?.await?;
            ensure_success("set_thinking_level", &resp)
        }
    }

    /// Enqueue compact with optional custom instructions, marking pending compaction immediately.
    pub fn compact(
        &self,
        custom_instructions: Option<&str>,
    ) -> impl Future<Output = Result<Value, RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("compact".to_string()));
        if let Some(instructions) = custom_instructions {
            obj.insert(
                "customInstructions".to_string(),
                Value::String(instructions.to_string()),
            );
        }
        let response = self.shared.send_command_raw(obj);
        async move {
            let resp = response?.await?;
            ensure_success("compact", &resp)?;
            Ok(resp.data.unwrap_or(Value::Null))
        }
    }

    /// Enqueue bash and keep it active until its response arrives, even if its waiter is dropped.
    pub fn bash(
        &self,
        command: &str,
        exclude_from_context: bool,
    ) -> impl Future<Output = Result<Value, RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("bash".to_string()));
        obj.insert("command".to_string(), Value::String(command.to_string()));
        if exclude_from_context {
            obj.insert("excludeFromContext".to_string(), Value::Bool(true));
        }
        let response = self.shared.send_command_raw(obj);
        async move {
            let resp = response?.await?;
            ensure_success("bash", &resp)?;
            Ok(resp.data.unwrap_or(Value::Null))
        }
    }

    /// Enqueue abort_bash for an in-flight bash execution.
    pub fn abort_bash(
        &self,
    ) -> impl Future<Output = Result<(), RpcError>> + Send + 'static + use<> {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String("abort_bash".to_string()));
        let response = self.shared.send_command_raw(obj);
        async move {
            let resp = response?.await?;
            ensure_success("abort_bash", &resp)
        }
    }

    /// Atomically answer a pending blocking `extension_ui_request` (§4.3).
    ///
    /// Competes with the per-request deadline timer via atomic `pending_ui.remove(&id)`.
    /// Only the single winner writes `extension_ui_response` to Pi's stdin; a losing call
    /// returns [`RpcError::UiRequestExpiredOrAnswered`].
    pub fn ui_respond(&self, id: &str, response: UiResponsePayload) -> Result<(), RpcError> {
        let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.exited {
            drop(st);
            return Err(self.shared.process_exited_error());
        }
        let (_req, wire) = st.claim_ui_for_response(id, &response)?;
        self.shared.write_json(&wire)?;
        self.shared.publish_event(
            &st,
            RpcEvent::UiResolved {
                id: id.to_string(),
                cancelled: matches!(response, UiResponsePayload::Cancelled),
                timed_out: false,
            },
        );
        Ok(())
    }

    /// Enqueue one forward-compatible RPC command and correlate its response.
    /// Session-mutating command refreshes are orchestrated by the session layer.
    pub fn raw_rpc(
        &self,
        payload: Value,
    ) -> impl Future<Output = Result<RpcResponse, RpcError>> + Send + 'static + use<> {
        let response = (|| {
            let Value::Object(obj) = payload else {
                return Err(RpcError::InvalidPayload(
                    "raw_rpc payload must be a JSON object".to_string(),
                ));
            };
            if obj
                .get("type")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            {
                return Err(RpcError::InvalidPayload(
                    "raw_rpc payload must contain a non-empty string type".to_string(),
                ));
            }
            self.shared.send_command_raw(obj)
        })();
        async move { response?.await }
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
        // 1. Atomically cancel all pending UI dialogs and publish their resolution.
        let cancelled_ui_ids = {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            let claimed = st.claim_all_pending_ui();
            let mut ids = Vec::with_capacity(claimed.len());
            for request in claimed {
                let _ = self.shared.write_json(&json!({
                    "type": "extension_ui_response",
                    "id": request.id,
                    "cancelled": true,
                }));
                self.shared.publish_event(
                    &st,
                    RpcEvent::UiResolved {
                        id: request.id.clone(),
                        cancelled: true,
                        timed_out: false,
                    },
                );
                ids.push(request.id);
            }
            ids
        };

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
                let snapshot = st.snapshot();
                (
                    snapshot.busy
                        || snapshot.compacting
                        || snapshot.gate
                        || snapshot.needs_settle_probe,
                    snapshot.bash_active,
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
                if !st.snapshot().gate || st.exited {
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
    let response = RpcResponse::from_value(record);
    let Some(id) = response.id.as_deref() else {
        if !response.success
            && let Some(error) = response.error
        {
            shared.push_diagnostic_line(&format!("rpc error: {error}"));
        }
        return;
    };

    let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
    let mut pending = shared
        .pending_commands
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(id);
    let is_settle_probe = id.starts_with(SETTLE_PROBE_ID_PREFIX);

    if let Some(metadata) = pending.as_mut().and_then(|command| command.metadata.take())
        && let Some(updated) = metadata.apply(&mut state, &response)
    {
        shared.publish_event(&state, RpcEvent::StateUpdated(updated));
    }

    let completion = state.on_command_finished(id);
    match completion {
        Some(state::CommandCompletion::Prompt { command }) => {
            let disposition = PromptDisposition::from_wire(
                response
                    .data
                    .as_ref()
                    .and_then(|data| data.get("disposition"))
                    .and_then(Value::as_str),
            );
            state.on_prompt_response(response.success, &disposition);
            if !response.success {
                shared.publish_event(
                    &state,
                    RpcEvent::PromptFailed {
                        command,
                        error: response
                            .error
                            .clone()
                            .unwrap_or_else(|| "unknown RPC error".to_string()),
                    },
                );
            }
        }
        Some(state::CommandCompletion::Bash) => shared.publish_event(
            &state,
            RpcEvent::BashCompleted {
                id: id.to_string(),
                success: response.success,
                data: response.data.clone(),
                error: response.error.clone(),
            },
        ),
        Some(state::CommandCompletion::Compact) => shared.publish_event(
            &state,
            RpcEvent::CompactionCompleted {
                id: id.to_string(),
                success: response.success,
                data: response.data.clone(),
                error: response.error.clone(),
            },
        ),
        _ => {}
    }

    // Probe IDs remain recognizable after invalidation and without a wire command label.
    // A probe response consumes its result without scheduling another probe.
    if is_settle_probe {
        let result = if response.success {
            response
                .data
                .as_ref()
                .ok_or(())
                .and_then(|data| PiState::from_data(data).map_err(|_| ()))
        } else {
            Err(())
        };
        match state.on_settle_probe_response(id, result) {
            SettleProbeOutcome::Settled {
                aborted,
                stop_reason,
                error,
                state: latest,
                pruned_ui_ids,
            } => {
                for id in pruned_ui_ids {
                    shared.publish_event(
                        &state,
                        RpcEvent::UiResolved {
                            id,
                            cancelled: true,
                            timed_out: false,
                        },
                    );
                }
                shared.publish_event(&state, RpcEvent::StateUpdated(latest.clone()));
                shared.publish_event(
                    &state,
                    RpcEvent::TurnSettled {
                        aborted,
                        stop_reason,
                        error,
                        state: latest,
                    },
                );
            }
            SettleProbeOutcome::StillActive(latest) => {
                shared.publish_event(&state, RpcEvent::StateUpdated(latest));
            }
            SettleProbeOutcome::Stale | SettleProbeOutcome::Failed => {}
        }
    }

    drop(state);
    if !is_settle_probe {
        shared.send_settle_probe_if_needed();
    }
    shared.state_notify.notify_waiters();
    if let Some(waiter) = pending.and_then(|command| command.response) {
        let _ = waiter.send(response);
    }
}

fn handle_extension_ui_record(shared: &Arc<RpcShared>, record: Value) {
    let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
    match state.on_extension_ui_request(&record, Instant::now(), SystemTime::now()) {
        UiRequestClassification::BlockingDialog {
            request,
            effective_timeout,
        } => {
            let id = request.id.clone();
            shared.publish_event(&state, RpcEvent::UiRequest(request));
            drop(state);
            let shared = Arc::clone(shared);
            tokio::spawn(async move {
                tokio::time::sleep(effective_timeout).await;
                let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.claim_ui_for_cancel(&id).is_some() {
                    let _ = shared.write_json(&json!({
                        "type": "extension_ui_response",
                        "id": id,
                        "cancelled": true,
                    }));
                    shared.publish_event(
                        &state,
                        RpcEvent::UiResolved {
                            id,
                            cancelled: true,
                            timed_out: true,
                        },
                    );
                }
            });
        }
        UiRequestClassification::FireAndForget(notice) => {
            shared.publish_event(&state, RpcEvent::UiNotice(notice));
        }
        UiRequestClassification::Ignored => {}
    }
}

fn handle_session_event_record(shared: &Arc<RpcShared>, record: Value) {
    {
        let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        state.on_session_event(&record);
        shared.publish_event(&state, RpcEvent::SessionEvent(record));
    }
    shared.send_settle_probe_if_needed();
}

async fn run_process_supervisor(
    mut proc: ManagedProcess,
    mut ctrl_rx: mpsc::UnboundedReceiver<ProcControl>,
    shared: Arc<RpcShared>,
    stdout_done: oneshot::Receiver<()>,
    stderr_done: oneshot::Receiver<()>,
    process_permit: Option<OwnedSemaphorePermit>,
) {
    let status = tokio::select! {
        res = proc.wait() => res.ok(),
        cmd = ctrl_rx.recv() => {
            match cmd {
                Some(ProcControl::Kill { grace, reply }) => {
                    let kill_res = proc.kill_tree(grace).await;
                    let status = kill_res.as_ref().ok().copied().flatten();
                    drain_io_briefly(stdout_done, stderr_done).await;
                    drop(proc);
                    drop(process_permit);
                    shared.mark_exited(status);
                    let _ = reply.send(kill_res);
                    return;
                }
                None => {
                    let status = proc.kill_tree(Duration::from_millis(200)).await.ok().flatten();
                    drain_io_briefly(stdout_done, stderr_done).await;
                    drop(proc);
                    drop(process_permit);
                    shared.mark_exited(status);
                    return;
                }
            }
        }
    };

    // A root may exit while launcher descendants still own its pipes. Finish the tree
    // before publishing the terminal state or releasing its admission permit.
    let _ = proc.kill_tree(Duration::ZERO).await;
    drain_io_briefly(stdout_done, stderr_done).await;
    drop(proc);
    drop(process_permit);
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
      if (state.thinkingLevel !== cmd.level) {
        state.thinkingLevel = cmd.level;
        send({ type: "thinking_level_changed", level: state.thinkingLevel });
      }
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

        // 5. Raw mutation is one admission; the session layer separately refreshes get_state.
        let raw_resp = client
            .raw_rpc(json!({"type": "new_session"}))
            .await
            .expect("raw_rpc new_session");
        assert!(raw_resp.success);
        client
            .get_state()
            .await
            .expect("refresh after raw mutation");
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
            .set_model("anthropic", "claude-test")
            .await
            .expect("set_model");
        client
            .set_thinking_level("high")
            .await
            .expect("set thinking level");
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

    fn client_without_process() -> (RpcClient, mpsc::UnboundedReceiver<String>) {
        let (stdin, received) = mpsc::unbounded_channel();
        let shared = Arc::new(RpcShared::new(Duration::from_secs(1), stdin));
        let (proc_ctrl, _) = mpsc::unbounded_channel();
        (RpcClient { shared, proc_ctrl }, received)
    }

    fn exit_status_two() -> ExitStatus {
        #[cfg(windows)]
        {
            use std::os::windows::process::ExitStatusExt;
            ExitStatus::from_raw(2)
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            ExitStatus::from_raw(2 << 8)
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelling_handshake_retains_process_slot_until_supervisor_cleanup() {
        let tmp = TempDir::new("cancel-handshake");
        let script = write_mock_pi_script(
            tmp.path(),
            "process.stdin.resume(); setInterval(() => {}, 1000);",
        );
        let mut opts = RpcSpawnOptions::new(tmp.path().to_path_buf());
        opts.command_override = Some(node_mock_command(&script));
        opts.start_timeout = Duration::from_secs(30);
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = Arc::clone(&slots)
            .try_acquire_owned()
            .expect("reserve slot");
        let mut spawn = Box::pin(RpcClient::spawn_with_permit(opts, permit));

        // One poll reaches the handshake without yielding to the newly spawned supervisor.
        let first_poll = std::future::poll_fn(|cx| Poll::Ready(spawn.as_mut().poll(cx))).await;
        assert!(matches!(first_poll, Poll::Pending));
        drop(spawn);
        assert_eq!(
            slots.available_permits(),
            0,
            "cancellation cannot release a still-owned process slot"
        );

        let permit = tokio::time::timeout(Duration::from_secs(5), slots.acquire())
            .await
            .expect("supervisor terminates the cancelled startup")
            .expect("process slot released");
        drop(permit);
        assert_eq!(slots.available_permits(), 1);
    }

    #[test]
    fn exited_command_admission_and_ui_response_do_not_relock_state() {
        let (client, _) = client_without_process();
        client.shared.mark_exited(Some(exit_status_two()));
        let (finished, received) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            // Constructing these futures executes admission immediately, before any poll.
            drop(client.raw_rpc(json!({"type": "get_state"})));
            drop(client.bash("echo done", false));
            assert!(matches!(
                client.ui_respond("finished-dialog", UiResponsePayload::Cancelled),
                Err(RpcError::ProcessExited {
                    exit_code: Some(2),
                    ..
                })
            ));
            finished.send(()).expect("report admission completed");
        });
        received
            .recv_timeout(Duration::from_secs(2))
            .expect("exited paths must not deadlock");
        worker.join().expect("admission worker");
    }

    #[tokio::test]
    async fn exit_status_is_retained_without_watch_subscribers_and_drain_is_immediate() {
        let (client, _) = client_without_process();
        client.shared.mark_exited(Some(exit_status_two()));
        assert_eq!(
            client
                .current_exit_status()
                .and_then(|status| status.code()),
            Some(2)
        );
        let report = tokio::time::timeout(
            Duration::from_millis(500),
            client.drain(Duration::from_secs(10), Duration::from_secs(10)),
        )
        .await
        .expect("already exited drain must not wait for grace");
        assert!(!report.killed_forcibly);
        assert_eq!(report.exit_status.and_then(|status| status.code()), Some(2));
        assert!(matches!(
            client.get_state().await,
            Err(RpcError::ProcessExited {
                exit_code: Some(2),
                ..
            })
        ));
    }

    #[tokio::test]
    async fn eager_dispatch_and_waiter_cancellation_preserve_real_work_state() {
        let (client, mut received) = client_without_process();
        let mut events = client.subscribe();

        let bash = client.bash("echo ready", false);
        assert!(client.snapshot().bash_active);
        let command: Value =
            serde_json::from_str(&received.try_recv().expect("bash already enqueued"))
                .expect("command JSON");
        assert_eq!(command["type"], "bash");
        assert_eq!(
            client
                .shared
                .pending_commands
                .lock()
                .expect("waiters")
                .len(),
            1
        );
        drop(bash);
        assert!(
            client
                .shared
                .pending_commands
                .lock()
                .expect("waiters")
                .is_empty()
        );
        assert!(
            client.snapshot().bash_active,
            "dropping a waiter does not stop Pi's work"
        );
        handle_json_record(
            &client.shared,
            json!({
                "id": command["id"], "type": "response", "command": "bash",
                "success": true, "data": { "exitCode": 0 }
            }),
        );
        assert!(!client.snapshot().bash_active);
        assert!(matches!(
            events.try_recv(),
            Ok(RpcEvent::BashCompleted { success: true, .. })
        ));

        let compact = client.compact(None);
        assert!(client.snapshot().compacting);
        let command: Value =
            serde_json::from_str(&received.try_recv().expect("compact already enqueued"))
                .expect("command JSON");
        drop(compact);
        assert!(client.snapshot().compacting);
        handle_json_record(
            &client.shared,
            json!({
                "id": command["id"], "type": "response", "command": "compact",
                "success": false, "error": "nothing to compact"
            }),
        );
        assert!(!client.snapshot().compacting);
        assert!(matches!(
            events.try_recv(),
            Ok(RpcEvent::CompactionCompleted { success: false, .. })
        ));

        let prompt = client.prompt("/handled", &[], None);
        assert!(client.snapshot().gate);
        let command: Value =
            serde_json::from_str(&received.try_recv().expect("prompt already enqueued"))
                .expect("command JSON");
        drop(prompt);
        assert!(client.snapshot().gate);
        handle_json_record(
            &client.shared,
            json!({
                "id": command["id"], "type": "response", "command": "prompt",
                "success": true, "data": { "disposition": "handled" }
            }),
        );
        assert!(client.snapshot().is_idle());
        assert!(
            client
                .shared
                .pending_commands
                .lock()
                .expect("waiters")
                .is_empty()
        );

        let raw = client.raw_rpc(json!({"type": "bash", "command": "echo raw"}));
        assert!(
            client.snapshot().bash_active,
            "raw bash shares command admission"
        );
        let command: Value = serde_json::from_str(&received.try_recv().expect("raw bash enqueued"))
            .expect("command JSON");
        handle_json_record(
            &client.shared,
            json!({
                "id": command["id"], "type": "response", "command": "bash", "success": true
            }),
        );
        assert!(raw.await.expect("raw response").success);
        assert!(client.snapshot().is_idle());
    }

    fn queued_command(received: &mut mpsc::UnboundedReceiver<String>) -> Value {
        serde_json::from_str(&received.try_recv().expect("command was enqueued"))
            .expect("command JSON")
    }

    fn complete_command(client: &RpcClient, command: &Value, data: Value) {
        handle_json_record(
            &client.shared,
            json!({
                "id": command["id"],
                "type": "response",
                "command": command["type"],
                "success": true,
                "data": data,
            }),
        );
    }

    #[tokio::test]
    async fn queued_messages_probe_once_then_resume_on_a_business_response() {
        for command in ["steer", "follow_up"] {
            let (client, mut received) = client_without_process();
            let queued = client.message_command(command, "next turn", &[], None);
            let request = queued_command(&mut received);
            complete_command(&client, &request, json!({"disposition": "queued"}));
            assert_eq!(
                queued.await.expect("message queued").disposition,
                PromptDisposition::Queued
            );

            let probe = queued_command(&mut received);
            assert_eq!(probe["type"], "get_state");
            // A probe is recognized by its ID even when the optional command label is absent.
            handle_json_record(
                &client.shared,
                json!({
                    "id": probe["id"], "type": "response", "success": true,
                    "data": {"isStreaming": false, "pendingMessageCount": 1}
                }),
            );
            assert!(matches!(
                received.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            let snapshot = client.snapshot();
            assert!(snapshot.needs_settle_probe);
            assert!(!snapshot.probe_in_flight);
            assert!(!snapshot.is_idle());

            let cleared = client.clear_queue();
            let request = queued_command(&mut received);
            let data = if command == "steer" {
                json!({"steering": ["next turn"], "followUp": []})
            } else {
                json!({"steering": [], "followUp": ["next turn"]})
            };
            complete_command(&client, &request, data);
            assert_eq!(cleared.await.expect("queue cleared").total_discarded(), 1);

            let probe = queued_command(&mut received);
            assert_eq!(probe["type"], "get_state");
            complete_command(
                &client,
                &probe,
                json!({"isStreaming": false, "pendingMessageCount": 0}),
            );
            assert!(client.snapshot().is_idle());
            assert!(matches!(
                received.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
        }
    }

    #[tokio::test]
    async fn stale_probes_do_not_restart_probing_or_replace_explicit_state() {
        let (client, mut received) = client_without_process();
        let mut events = client.subscribe();

        let first = client.prompt("first turn", &[], None);
        let request = queued_command(&mut received);
        complete_command(&client, &request, json!({"disposition": "started"}));
        first.await.expect("first prompt");
        handle_json_record(&client.shared, json!({"type": "agent_start"}));
        handle_json_record(&client.shared, json!({"type": "agent_settled"}));
        let old_probe = queued_command(&mut received);

        let next = client.follow_up("next turn", &[]);
        let request = queued_command(&mut received);
        complete_command(&client, &request, json!({"disposition": "queued"}));
        next.await.expect("follow-up queued after the run");
        let current_probe = queued_command(&mut received);
        complete_command(
            &client,
            &current_probe,
            json!({
                "isStreaming": false, "pendingMessageCount": 1,
                "sessionFile": "current-run.jsonl"
            }),
        );
        assert!(matches!(
            received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        handle_json_record(
            &client.shared,
            json!({
                "id": old_probe["id"], "type": "response", "success": true,
                "data": {
                    "isStreaming": false, "pendingMessageCount": 0,
                    "sessionFile": "old-run.jsonl"
                }
            }),
        );
        assert_eq!(
            client.pi_state().session_file.as_deref(),
            Some("current-run.jsonl")
        );
        assert!(!client.snapshot().is_idle());
        assert!(matches!(
            received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        let explicit = client.get_state();
        let request = queued_command(&mut received);
        handle_json_record(
            &client.shared,
            json!({
                "id": request["id"], "type": "response", "success": true,
                "data": {
                    "isStreaming": false, "pendingMessageCount": 1,
                    "sessionFile": "explicit-state.jsonl"
                }
            }),
        );
        assert_eq!(
            explicit
                .await
                .expect("explicit get_state")
                .session_file
                .as_deref(),
            Some("explicit-state.jsonl")
        );
        assert_eq!(
            client.pi_state().session_file.as_deref(),
            Some("explicit-state.jsonl")
        );

        let final_probe = queued_command(&mut received);
        complete_command(
            &client,
            &final_probe,
            json!({
                "isStreaming": false, "pendingMessageCount": 1,
                "sessionFile": "explicit-state.jsonl"
            }),
        );
        assert!(!client.snapshot().is_idle());
        assert!(matches!(
            received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let mut settled = 0;
        while let Ok(event) = events.try_recv() {
            if matches!(event, RpcEvent::TurnSettled { .. }) {
                settled += 1;
            }
        }
        assert_eq!(settled, 0, "queued work was never declared settled");
    }

    #[tokio::test]
    async fn failed_prompt_responses_remain_observable_after_waiters_are_dropped() {
        for command in ["prompt", "steer", "follow_up"] {
            for drop_waiter in [false, true] {
                let (client, mut received) = client_without_process();
                let mut events = client.subscribe();
                let mut waiter = Some(client.message_command(command, "next turn", &[], None));
                let request = queued_command(&mut received);
                assert!(client.snapshot().gate);
                if drop_waiter {
                    drop(waiter.take());
                }
                assert!(client.snapshot().gate);

                handle_json_record(
                    &client.shared,
                    json!({
                        "id": request["id"], "type": "response", "command": command,
                        "success": false, "error": "No model selected"
                    }),
                );
                assert!(client.snapshot().is_idle());
                assert!(matches!(
                    events.try_recv(),
                    Ok(RpcEvent::PromptFailed {
                        command: failed_command,
                        error,
                    }) if failed_command == command && error == "No model selected"
                ));
                assert!(matches!(
                    events.try_recv(),
                    Err(broadcast::error::TryRecvError::Empty)
                ));
                if let Some(waiter) = waiter {
                    assert!(matches!(
                        waiter.await,
                        Err(RpcError::RpcRejected {
                            command: failed_command,
                            error,
                        }) if failed_command == command && error == "No model selected"
                    ));
                }
            }
        }
    }

    #[tokio::test]
    async fn metadata_follows_wire_order_even_when_waiters_finish_in_reverse() {
        let (client, mut received) = client_without_process();

        let model_a = client.set_model("provider", "model-a");
        let command_a = queued_command(&mut received);
        let model_b = client.set_model("provider", "model-b");
        let command_b = queued_command(&mut received);
        complete_command(
            &client,
            &command_a,
            json!({"provider": "provider", "id": "model-a"}),
        );
        complete_command(
            &client,
            &command_b,
            json!({"provider": "provider", "id": "model-b"}),
        );
        model_b.await.expect("model B");
        model_a.await.expect("model A waiter finishes last");
        assert_eq!(
            client.pi_state().model_display().as_deref(),
            Some("provider/model-b")
        );

        let thinking_a = client.set_thinking_level("low");
        let command_a = queued_command(&mut received);
        let thinking_b = client.raw_rpc(json!({"type": "set_thinking_level", "level": "minimal"}));
        let command_b = queued_command(&mut received);
        handle_json_record(
            &client.shared,
            json!({"type": "thinking_level_changed", "level": "low"}),
        );
        complete_command(&client, &command_a, Value::Null);
        // Pi clamps minimal to the current level, so there is no second event.
        complete_command(&client, &command_b, Value::Null);
        thinking_b.await.expect("thinking B");
        thinking_a.await.expect("thinking A waiter finishes last");
        assert_eq!(client.pi_state().thinking_level.as_deref(), Some("low"));

        let state_a = client.get_state();
        let command_a = queued_command(&mut received);
        let state_b = client.get_state();
        let command_b = queued_command(&mut received);
        complete_command(
            &client,
            &command_a,
            json!({"sessionFile": "session-a.jsonl", "isStreaming": false}),
        );
        complete_command(
            &client,
            &command_b,
            json!({"sessionFile": "session-b.jsonl", "isStreaming": false}),
        );
        state_b.await.expect("state B");
        state_a.await.expect("state A waiter finishes last");
        assert_eq!(
            client.pi_state().session_file.as_deref(),
            Some("session-b.jsonl")
        );
    }

    #[tokio::test]
    async fn cycle_model_updates_state_after_waiter_drop_and_ignores_null() {
        let (client, mut received) = client_without_process();
        let abandoned = client.raw_rpc(json!({"type": "cycle_model"}));
        let command = queued_command(&mut received);
        drop(abandoned);
        complete_command(
            &client,
            &command,
            json!({"model": {"provider": "mock", "id": "next"}, "thinkingLevel": "medium"}),
        );

        let unchanged = client.raw_rpc(json!({"type": "cycle_model"}));
        complete_command(&client, &queued_command(&mut received), Value::Null);
        unchanged.await.expect("no other model");
        let state = client.pi_state();
        assert_eq!(state.model_display().as_deref(), Some("mock/next"));
        assert_eq!(state.thinking_level.as_deref(), Some("medium"));
        assert!(
            client
                .shared
                .pending_commands
                .lock()
                .expect("commands")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn failed_enqueue_rolls_back_pending_work_and_response_waiters() {
        let (client, received) = client_without_process();
        drop(received);
        assert!(matches!(
            client.compact(None).await,
            Err(RpcError::WriteFailed(_))
        ));
        assert!(matches!(
            client.bash("echo ready", false).await,
            Err(RpcError::WriteFailed(_))
        ));
        assert!(matches!(
            client.prompt("hello", &[], None).await,
            Err(RpcError::WriteFailed(_))
        ));
        assert!(client.snapshot().is_idle());
        assert!(
            client
                .shared
                .pending_commands
                .lock()
                .expect("waiters")
                .is_empty()
        );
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
        assert!(
            matches!(
                &err,
                RpcError::StartupExited { status: Some(status), .. } if status.code() == Some(2)
            ),
            "startup must retain the exit status: {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("fatal: bad model config"),
            "expected stderr in startup error, got: {msg}"
        );
    }
}
