//! Wire types, errors, options, and event structures for `pi --mode rpc`.

use crate::runtime::{DEFAULT_UI_TIMEOUT_MS, PiCommand, RuntimeError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::time::{Duration, Instant};

/// Default timeout for initial `pi --mode rpc` startup `get_state` handshake (30 s).
pub const DEFAULT_START_TIMEOUT: Duration = Duration::from_secs(30);

/// Errors produced by [`crate::rpc::RpcClient`].
#[derive(Debug)]
pub enum RpcError {
    /// Underlying runtime resolution or process error.
    Runtime(RuntimeError),
    /// Startup handshake timed out before initial `get_state` succeeded.
    StartupTimeout {
        timeout: Duration,
        diagnostics: String,
    },
    /// Child process exited before initial `get_state` handshake completed.
    StartupExited {
        status: Option<ExitStatus>,
        diagnostics: String,
    },
    /// Child process exited while an RPC command was in flight or before sending.
    ProcessExited {
        exit_code: Option<i32>,
        signal: Option<i32>,
        diagnostics: String,
    },
    /// Writing a command to Pi's stdin failed (stdin closed or broken pipe).
    WriteFailed(String),
    /// Pi returned a `response` with `success: false`.
    RpcRejected { command: String, error: String },
    /// Pi returned a `response` whose `data` did not match the expected wire schema.
    InvalidResponse { command: String, reason: String },
    /// Caller supplied an invalid payload (e.g. `raw_rpc` missing object `"type"`).
    InvalidPayload(String),
    /// Operation timed out waiting for Pi.
    Timeout {
        operation: String,
        timeout: Duration,
    },
    /// Blocking `extension_ui_request` was already answered or expired before `ui_respond`.
    UiRequestExpiredOrAnswered { id: String },
    /// `ui_respond` payload did not match the dialog method.
    InvalidUiResponse(String),
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Runtime(err) => write!(f, "{err}"),
            Self::StartupTimeout {
                timeout,
                diagnostics,
            } => {
                write!(
                    f,
                    "pi --mode rpc startup handshake timed out after {}ms",
                    timeout.as_millis()
                )?;
                if !diagnostics.trim().is_empty() {
                    write!(f, "\n{}", diagnostics.trim())?;
                }
                Ok(())
            }
            Self::StartupExited {
                status,
                diagnostics,
            } => {
                write!(f, "pi --mode rpc exited during startup ({status:?})")?;
                if !diagnostics.trim().is_empty() {
                    write!(f, "\n{}", diagnostics.trim())?;
                }
                Ok(())
            }
            Self::ProcessExited {
                exit_code,
                signal,
                diagnostics,
            } => {
                write!(
                    f,
                    "pi --mode rpc exited (code: {exit_code:?}, signal: {signal:?})"
                )?;
                if !diagnostics.trim().is_empty() {
                    write!(f, "\n{}", diagnostics.trim())?;
                }
                Ok(())
            }
            Self::WriteFailed(msg) => write!(f, "failed to write to pi stdin: {msg}"),
            Self::RpcRejected { command, error } => {
                write!(f, "pi RPC command `{command}` failed: {error}")
            }
            Self::InvalidResponse { command, reason } => {
                write!(f, "invalid pi RPC response for `{command}`: {reason}")
            }
            Self::InvalidPayload(msg) => write!(f, "invalid RPC payload: {msg}"),
            Self::Timeout { operation, timeout } => {
                write!(
                    f,
                    "pi RPC `{operation}` timed out after {}ms",
                    timeout.as_millis()
                )
            }
            Self::UiRequestExpiredOrAnswered { id } => {
                write!(
                    f,
                    "ui_request_expired_or_answered: UI request `{id}` was already answered or expired"
                )
            }
            Self::InvalidUiResponse(msg) => write!(f, "invalid UI response: {msg}"),
        }
    }
}

impl std::error::Error for RpcError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(err) => Some(err),
            _ => None,
        }
    }
}

impl From<RuntimeError> for RpcError {
    fn from(value: RuntimeError) -> Self {
        Self::Runtime(value)
    }
}

/// Options for spawning one live `pi --mode rpc` child process.
#[derive(Debug, Clone)]
pub struct RpcSpawnOptions {
    /// Resolved `agentDir` propagated via `--agent-dir` and `PI_CODING_AGENT_DIR`.
    pub agent_dir: PathBuf,
    /// Optional working directory for the Pi process.
    pub cwd: Option<PathBuf>,
    /// Raw Pi CLI flags passed verbatim before `--mode rpc`.
    pub args: Vec<String>,
    /// Per-session environment variable overrides.
    pub env: BTreeMap<String, String>,
    /// Startup timeout for initial `get_state` handshake (default 30 s).
    pub start_timeout: Duration,
    /// Maximum auto-cancel timeout for unanswered blocking `extension_ui_request` dialogs.
    pub ui_timeout: Duration,
    /// Optional pre-resolved command override (primarily for deterministic mock-process tests).
    /// When `None`, `RpcClient::spawn` resolves `pi` fresh via `runtime::resolve_pi_command`.
    pub command_override: Option<PiCommand>,
}

impl RpcSpawnOptions {
    /// Create spawn options for the given `agent_dir` with standard defaults.
    pub fn new(agent_dir: PathBuf) -> Self {
        Self {
            agent_dir,
            cwd: None,
            args: Vec::new(),
            env: BTreeMap::new(),
            start_timeout: DEFAULT_START_TIMEOUT,
            ui_timeout: Duration::from_millis(DEFAULT_UI_TIMEOUT_MS),
            command_override: None,
        }
    }
}

/// Base64 image input normalized to Pi's `ImageContent` wire format:
/// `{"type": "image", "data": "...", "mimeType": "..."}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageInput {
    pub data: String,
    pub mime_type: String,
}

impl ImageInput {
    /// Convert to Pi's `ImageContent` JSON object.
    pub fn to_wire_value(&self) -> Value {
        json!({
            "type": "image",
            "data": self.data,
            "mimeType": self.mime_type,
        })
    }
}

/// Streaming behavior when sending `prompt` while Pi is already streaming.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamingBehavior {
    Steer,
    FollowUp,
}

impl StreamingBehavior {
    /// Wire string expected by Pi's `prompt` command.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Steer => "steer",
            Self::FollowUp => "followUp",
        }
    }
}

/// Disposition reported by Pi's `prompt`, `steer`, or `follow_up` command response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromptDisposition {
    Started,
    Queued,
    Handled,
    Unknown(String),
}

impl PromptDisposition {
    /// Parse a disposition string from `response.data.disposition`.
    pub fn from_wire(raw: Option<&str>) -> Self {
        match raw {
            Some("started") => Self::Started,
            Some("queued") => Self::Queued,
            Some("handled") => Self::Handled,
            Some(other) => Self::Unknown(other.to_string()),
            None => Self::Unknown(String::new()),
        }
    }

    /// Wire string representation.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Started => "started",
            Self::Queued => "queued",
            Self::Handled => "handled",
            Self::Unknown(s) => s.as_str(),
        }
    }
}

/// Parsed response for `prompt`, `steer`, or `follow_up`.
#[derive(Debug, Clone, PartialEq)]
pub struct PromptResponse {
    pub disposition: PromptDisposition,
    pub raw: Value,
}

/// Parsed response for `clear_queue`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClearQueueResult {
    pub steering: Vec<String>,
    pub follow_up: Vec<String>,
}

impl ClearQueueResult {
    /// Total number of discarded queued messages.
    pub fn total_discarded(&self) -> usize {
        self.steering.len() + self.follow_up.len()
    }
}

/// Authoritative Pi state reported by `get_state`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PiState {
    pub model: Option<Value>,
    pub thinking_level: Option<String>,
    pub is_streaming: bool,
    pub is_compacting: bool,
    pub steering_mode: Option<String>,
    pub follow_up_mode: Option<String>,
    pub session_file: Option<String>,
    pub session_id: Option<String>,
    pub session_name: Option<String>,
    pub auto_compaction_enabled: Option<bool>,
    pub message_count: Option<u64>,
    pub pending_message_count: u64,
}

impl PiState {
    /// Parse `get_state`'s `data` object into [`PiState`].
    pub fn from_data(data: &Value) -> Result<Self, RpcError> {
        let obj = data.as_object().ok_or_else(|| RpcError::InvalidResponse {
            command: "get_state".to_string(),
            reason: "expected object in `data`".to_string(),
        })?;
        let is_streaming = obj
            .get("isStreaming")
            .and_then(Value::as_bool)
            .ok_or_else(|| RpcError::InvalidResponse {
                command: "get_state".to_string(),
                reason: "missing boolean `isStreaming`".to_string(),
            })?;
        let is_compacting = obj
            .get("isCompacting")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let pending_message_count = obj
            .get("pendingMessageCount")
            .and_then(Value::as_u64)
            .unwrap_or(0);

        Ok(Self {
            model: obj.get("model").filter(|v| !v.is_null()).cloned(),
            thinking_level: obj
                .get("thinkingLevel")
                .and_then(Value::as_str)
                .map(str::to_string),
            is_streaming,
            is_compacting,
            steering_mode: obj
                .get("steeringMode")
                .and_then(Value::as_str)
                .map(str::to_string),
            follow_up_mode: obj
                .get("followUpMode")
                .and_then(Value::as_str)
                .map(str::to_string),
            session_file: obj
                .get("sessionFile")
                .and_then(Value::as_str)
                .map(str::to_string),
            session_id: obj
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::to_string),
            session_name: obj
                .get("sessionName")
                .and_then(Value::as_str)
                .map(str::to_string),
            auto_compaction_enabled: obj.get("autoCompactionEnabled").and_then(Value::as_bool),
            message_count: obj.get("messageCount").and_then(Value::as_u64),
            pending_message_count,
        })
    }

    /// Format the active model as `provider/id` when available.
    pub fn model_display(&self) -> Option<String> {
        let model = self.model.as_ref()?.as_object()?;
        let id = model.get("id").and_then(Value::as_str)?;
        match model.get("provider").and_then(Value::as_str) {
            Some(provider) if !provider.is_empty() => Some(format!("{provider}/{id}")),
            _ => Some(id.to_string()),
        }
    }
}

/// Blocking dialog methods in Pi's `extension_ui_request` subprotocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UiDialogMethod {
    Select,
    Confirm,
    Input,
    Editor,
}

impl UiDialogMethod {
    /// Parse a blocking dialog method name. Returns `None` for non-dialog methods.
    pub fn from_wire(method: &str) -> Option<Self> {
        match method {
            "select" => Some(Self::Select),
            "confirm" => Some(Self::Confirm),
            "input" => Some(Self::Input),
            "editor" => Some(Self::Editor),
            _ => None,
        }
    }

    /// Wire method string.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Select => "select",
            Self::Confirm => "confirm",
            Self::Input => "input",
            Self::Editor => "editor",
        }
    }
}

/// Pending blocking `extension_ui_request` waiting for `ui_respond` or deadline expiry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingUiRequest {
    pub id: String,
    pub method: UiDialogMethod,
    pub title: Option<String>,
    pub message: Option<String>,
    pub options: Vec<String>,
    pub placeholder: Option<String>,
    pub prefill: Option<String>,
    pub request_timeout_ms: Option<u64>,
    pub expires_at: Instant,
    pub expires_at_epoch_ms: u64,
}

/// Caller-provided answer for a blocking `extension_ui_request`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UiResponsePayload {
    Value(String),
    Confirmed(bool),
    Cancelled,
}

impl UiResponsePayload {
    /// Validate compatibility with the dialog method and serialize to Pi's wire record.
    pub fn to_wire_record(&self, id: &str, method: UiDialogMethod) -> Result<Value, RpcError> {
        match (self, method) {
            (Self::Cancelled, _) => Ok(json!({
                "type": "extension_ui_response",
                "id": id,
                "cancelled": true,
            })),
            (Self::Confirmed(confirmed), UiDialogMethod::Confirm) => Ok(json!({
                "type": "extension_ui_response",
                "id": id,
                "confirmed": confirmed,
            })),
            (
                Self::Value(value),
                UiDialogMethod::Select | UiDialogMethod::Input | UiDialogMethod::Editor,
            ) => Ok(json!({
                "type": "extension_ui_response",
                "id": id,
                "value": value,
            })),
            (Self::Value(_), UiDialogMethod::Confirm) => Err(RpcError::InvalidUiResponse(
                "confirm dialog requires `confirmed: bool` or `cancelled: true`".to_string(),
            )),
            (Self::Confirmed(_), other) => Err(RpcError::InvalidUiResponse(format!(
                "{} dialog requires `value: string` or `cancelled: true`",
                other.as_str()
            ))),
        }
    }
}

/// Fire-and-forget `extension_ui_request` notification (`notify`, `setStatus`, `setWidget`,
/// `setTitle`, `set_editor_text`).
#[derive(Debug, Clone, PartialEq)]
pub struct UiNotice {
    pub id: Option<String>,
    pub method: String,
    pub raw: Value,
}

/// Generic correlated `"type": "response"` record from Pi.
#[derive(Debug, Clone, PartialEq)]
pub struct RpcResponse {
    pub id: Option<String>,
    pub command: Option<String>,
    pub success: bool,
    pub data: Option<Value>,
    pub error: Option<String>,
    pub raw: Value,
}

impl RpcResponse {
    /// Parse a `"type": "response"` JSON record.
    pub fn from_value(raw: Value) -> Self {
        let id = raw.get("id").and_then(Value::as_str).map(str::to_string);
        let command = raw
            .get("command")
            .and_then(Value::as_str)
            .map(str::to_string);
        let success = raw.get("success").and_then(Value::as_bool).unwrap_or(false);
        let data = raw.get("data").cloned();
        let error = raw.get("error").and_then(Value::as_str).map(str::to_string);
        Self {
            id,
            command,
            success,
            data,
            error,
            raw,
        }
    }
}

/// Structured events broadcast by [`crate::rpc::RpcClient`] for `session` consumption.
#[derive(Debug, Clone)]
pub enum RpcEvent {
    /// Raw Pi session event (`agent_start`, `message_update`, `message_end`, `tool_execution_*`,
    /// `compaction_*`, `bash_execution_update`, `agent_settled`, etc.).
    SessionEvent(Value),
    /// A prompt, steer, or follow_up command failed, even if its response waiter was dropped.
    PromptFailed { command: String, error: String },
    /// Authoritative settle confirmed via `get_state` probe.
    TurnSettled {
        aborted: bool,
        stop_reason: Option<String>,
        error: Option<String>,
        state: PiState,
    },
    /// Blocking `extension_ui_request` enqueued and awaiting `ui_respond`.
    UiRequest(PendingUiRequest),
    /// Blocking `extension_ui_request` resolved (answered, timed out, or pruned).
    UiResolved {
        id: String,
        cancelled: bool,
        timed_out: bool,
    },
    /// Fire-and-forget `extension_ui_request` (`notify`, `setStatus`, `setWidget`, `setTitle`,
    /// `set_editor_text`).
    UiNotice(UiNotice),
    /// Tracked `PiState` refreshed (via `get_state`, settle probe, or `raw_rpc` sync).
    StateUpdated(PiState),
    /// Tracked RPC `bash` command completed.
    BashCompleted {
        id: String,
        success: bool,
        data: Option<Value>,
        error: Option<String>,
    },
    /// Completion of an explicitly requested compaction, independent of its response waiter.
    CompactionCompleted {
        id: String,
        success: bool,
        data: Option<Value>,
        error: Option<String>,
    },
    /// Pi child process exited.
    Exited {
        exit_code: Option<i32>,
        signal: Option<i32>,
        diagnostics: String,
    },
}

/// Read-only snapshot of [`crate::rpc::RpcState`] for external inspection.
#[derive(Debug, Clone)]
pub struct RpcSnapshot {
    pub busy: bool,
    pub compacting: bool,
    pub gate: bool,
    pub bash_active: bool,
    pub probe_in_flight: bool,
    pub needs_settle_probe: bool,
    pub last_stop: Option<String>,
    pub last_error: Option<String>,
    pub settled_aborted: bool,
    pub exited: bool,
    pub exit_code: Option<i32>,
    pub exit_signal: Option<i32>,
    pub pi_state: PiState,
    pub pending_ui: Vec<PendingUiRequest>,
}

impl RpcSnapshot {
    /// Whether the session has no active run, compaction, gate, bash, settle probe, or UI dialog.
    pub fn is_idle(&self) -> bool {
        !self.exited
            && !self.busy
            && !self.compacting
            && !self.gate
            && !self.bash_active
            && !self.needs_settle_probe
            && self.pending_ui.is_empty()
    }
}

/// Summary returned by [`crate::rpc::RpcClient::drain`].
#[derive(Debug, Clone)]
pub struct DrainReport {
    pub cancelled_ui_ids: Vec<String>,
    pub discarded_steering: Vec<String>,
    pub discarded_follow_up: Vec<String>,
    pub settled_cleanly: bool,
    pub latest_state: Option<PiState>,
    pub exit_status: Option<ExitStatus>,
    pub killed_forcibly: bool,
    pub diagnostics: String,
}

impl DrainReport {
    /// Total queued messages discarded by `clear_queue` during drain.
    pub fn total_discarded_queued(&self) -> usize {
        self.discarded_steering.len() + self.discarded_follow_up.len()
    }
}
