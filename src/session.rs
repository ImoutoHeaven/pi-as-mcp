//! Session registry, bounded `CursorLog` delivery, SEP-3415 `EventBus`, exclusive `updating`
//! drain gate, and transparent lazy respawn (`docs/design.md` §§2, 3.1–3.3, 4.2–4.3, 5.1–5.2).
//!
//! Depends strictly on `crate::runtime` and `crate::rpc` (zero `rmcp` imports).

pub mod cursor;
pub mod events;
pub mod validate;

pub use cursor::{
    CURSOR_LOG_MAX_BYTES, CursorLog, DEFAULT_MAX_BYTES, MAX_MAX_BYTES, MIN_MAX_BYTES, PeekedSlice,
    ReadOptions, ReaderKey, TruncateMode, clamp_max_bytes, truncate_utf8,
};
pub use events::{
    ActiveNotice, DEFAULT_HEARTBEAT_MS, DEFAULT_MAX_BYTES as EVENT_BUS_MAX_BYTES,
    DEFAULT_MAX_EVENTS as EVENT_BUS_MAX_EVENTS, EVENT_ERROR, EVENT_SESSION_EXITED,
    EVENT_TURN_SETTLED, EVENT_UI_REQUEST, EventBus, EventBusError, EventRecord, EventStreamHandle,
    EventTypeDescriptor, EventsListResult, MAX_EVENT_STREAMS, MAX_HEARTBEAT_MS, MAX_POLL_EVENTS,
    MIN_HEARTBEAT_MS, POLL_NEXT_ACTIVE_MS, POLL_NEXT_IDLE_MS, PollEventsRequest,
    PollEventsResponse, PolledEvent, SessionErrorEvent, SessionExitedEvent, StreamEvent,
    StreamEventsRequest, StreamGuard, StreamItem, TurnSettledEvent, UiRequestEvent,
    format_rfc3339_ms,
};
pub use validate::{
    DEFAULT_START_TIMEOUT_MS, DEFAULT_WAIT_MS, MAX_START_TIMEOUT_MS, MAX_WAIT_MS,
    MIN_START_TIMEOUT_MS, StartSessionRequest, ValidatedStartArgs, ValidationError,
    has_no_session_flag, sanitize_args_for_resume, validate_alias_name, validate_and_build_args,
    validate_and_resolve_args,
};

use crate::rpc::{
    DEFAULT_START_TIMEOUT, ImageInput, PendingUiRequest, PiState, PromptDisposition, RpcClient,
    RpcError, RpcEvent, RpcSnapshot, RpcSpawnOptions, StreamingBehavior, UiResponsePayload,
};
use crate::runtime::{EnvConfig, PiCommand};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, broadcast};
use tokio::task::JoinSet;

/// Default grace period for `close_session` and `begin_update_drain` (5 s).
pub const DEFAULT_GRACE_MS: u64 = 5_000;
/// Default drain timeout for `begin_update_drain` and waiting on the `updating` gate (10 s).
pub const DEFAULT_DRAIN_TIMEOUT_MS: u64 = 10_000;
/// Default `list_sessions` limit.
pub const DEFAULT_LIST_LIMIT: usize = 50;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Lifecycle state of a managed Pi session (§§3.1–3.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    Idle,
    Running,
    Compacting,
    RunningBash,
    WaitingUi,
    Draining,
    Suspended,
    Exited,
}

impl SessionState {
    /// Wire/display string for this state.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::Compacting => "compacting",
            Self::RunningBash => "running_bash",
            Self::WaitingUi => "waiting_ui",
            Self::Draining => "draining",
            Self::Suspended => "suspended",
            Self::Exited => "exited",
        }
    }

    /// Whether this state represents a live Pi child process.
    pub fn is_active(self) -> bool {
        !matches!(self, Self::Suspended | Self::Exited)
    }
}

/// Filter for [`SessionManager::list_sessions`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStateFilter {
    #[default]
    All,
    Active,
    Suspended,
    Exited,
}

/// Errors produced by [`SessionManager`].
#[derive(Debug)]
pub enum SessionError {
    Validation(ValidationError),
    Rpc(RpcError),
    NotFound(String),
    AliasInUse(String),
    MaxSessionsReached {
        max: usize,
    },
    UpdateInProgress,
    SessionExited {
        session_id: String,
        exit_code: Option<i32>,
        signal: Option<i32>,
    },
    InvalidAction(String),
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(err) => write!(f, "{err}"),
            Self::Rpc(err) => write!(f, "{err}"),
            Self::NotFound(target) => write!(f, "session not found: {target:?}"),
            Self::AliasInUse(name) => write!(
                f,
                "session alias {name:?} is already in use by an active or suspended session"
            ),
            Self::MaxSessionsReached { max } => write!(
                f,
                "maximum concurrent active Pi sessions reached ({max}); close or kill an existing session first"
            ),
            Self::UpdateInProgress => write!(
                f,
                "pi update is currently in progress; retry shortly once the update completes"
            ),
            Self::SessionExited {
                session_id,
                exit_code,
                signal,
            } => write!(
                f,
                "session {session_id} has already exited (code: {exit_code:?}, signal: {signal:?})"
            ),
            Self::InvalidAction(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for SessionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Validation(err) => Some(err),
            Self::Rpc(err) => Some(err),
            _ => None,
        }
    }
}

impl From<ValidationError> for SessionError {
    fn from(value: ValidationError) -> Self {
        Self::Validation(value)
    }
}

impl From<RpcError> for SessionError {
    fn from(value: RpcError) -> Self {
        Self::Rpc(value)
    }
}

/// Concise session listing entry returned by [`SessionManager::list_sessions`].
#[derive(Debug, Clone)]
pub struct SessionSummary {
    pub session_id: String,
    pub handle: String,
    pub name: Option<String>,
    pub state: SessionState,
    pub model: Option<String>,
    pub thinking_level: Option<String>,
    pub cwd: Option<PathBuf>,
    pub pending_ui_count: usize,
    pub pending_ui: Vec<PendingUiRequest>,
    pub session_file: Option<String>,
    pub pi_session_id: Option<String>,
    pub exit_code: Option<i32>,
    pub exit_signal: Option<i32>,
}

/// Result of [`SessionManager::start_session`].
#[derive(Debug, Clone)]
pub struct StartSessionOutput {
    pub session_id: String,
    pub handle: String,
    pub name: Option<String>,
    pub state: SessionState,
    pub model: Option<String>,
    pub thinking_level: Option<String>,
    pub pi_session_id: Option<String>,
    pub session_file: Option<String>,
    pub pending_ui: Vec<PendingUiRequest>,
    pub output: Option<String>,
    pub truncated: bool,
    pub disposition: Option<PromptDisposition>,
}

/// Result of [`SessionManager::close_session`] or [`SessionManager::kill_session`].
#[derive(Debug, Clone)]
pub struct CloseSessionOutput {
    pub session_id: String,
    pub name: Option<String>,
    pub state: SessionState,
    pub was_suspended: bool,
    pub exit_code: Option<i32>,
    pub exit_signal: Option<i32>,
    pub discarded_queued: usize,
    pub output: String,
    pub truncated: bool,
}

/// All 13 typed `pi_rpc` actions plus `raw_rpc` passthrough (§3.2).
#[derive(Debug, Clone)]
pub enum RpcAction {
    Prompt {
        message: String,
        images: Vec<ImageInput>,
        streaming_behavior: Option<StreamingBehavior>,
        wait_ms: Option<u64>,
        max_bytes: Option<usize>,
        truncate: TruncateMode,
        include_thinking: bool,
    },
    Steer {
        message: String,
        images: Vec<ImageInput>,
    },
    FollowUp {
        message: String,
        images: Vec<ImageInput>,
    },
    Abort,
    ClearQueue,
    Poll {
        wait_ms: Option<u64>,
        from_start: bool,
        max_bytes: Option<usize>,
        truncate: TruncateMode,
        include_thinking: bool,
    },
    UiRespond {
        ui_request_id: String,
        payload: UiResponsePayload,
        wait_ms: Option<u64>,
        max_bytes: Option<usize>,
        truncate: TruncateMode,
        include_thinking: bool,
    },
    GetState,
    GetMessages {
        max_bytes: Option<usize>,
        truncate: TruncateMode,
    },
    SetModel {
        provider: String,
        model_id: String,
        thinking_level: Option<String>,
    },
    Compact {
        custom_instructions: Option<String>,
        wait_ms: Option<u64>,
        max_bytes: Option<usize>,
        truncate: TruncateMode,
        include_thinking: bool,
    },
    Bash {
        command: String,
        exclude_from_context: bool,
        wait_ms: Option<u64>,
        max_bytes: Option<usize>,
        truncate: TruncateMode,
        include_thinking: bool,
    },
    AbortBash,
    RawRpc {
        payload: Value,
    },
}

/// Result of [`SessionManager::rpc_call`].
#[derive(Debug, Clone)]
pub struct RpcCallOutput {
    pub session_id: String,
    pub handle: String,
    pub name: Option<String>,
    pub state: SessionState,
    pub model: Option<String>,
    pub thinking_level: Option<String>,
    pub session_file: Option<String>,
    pub pending_ui: Vec<PendingUiRequest>,
    pub resumed_after_update: bool,
    pub text: String,
    pub truncated: bool,
    pub dropped_before_cursor: bool,
    pub data: Option<Value>,
}

/// Per-session drain outcome included in [`DrainSummary`].
#[derive(Debug, Clone)]
pub struct DrainedSessionInfo {
    pub session_id: String,
    pub name: Option<String>,
    pub session_file: Option<String>,
    pub discarded_queued: usize,
    pub cancelled_ui_count: usize,
    pub settled_cleanly: bool,
    pub killed_forcibly: bool,
}

/// Summary returned by [`SessionManager::begin_update_drain`].
#[derive(Debug, Clone, Default)]
pub struct DrainSummary {
    pub suspended: Vec<DrainedSessionInfo>,
    pub non_resumable: Vec<DrainedSessionInfo>,
    pub total_discarded_queued: usize,
    pub cancelled_ui_count: usize,
}

/// RAII guard holding the exclusive `updating` gate. Dropping this guard releases the gate
/// automatically even if `pi update` fails or unwinds.
pub struct UpdateGateGuard {
    gate: Arc<UpdateGate>,
    write_guard: Option<OwnedRwLockWriteGuard<()>>,
}

impl Drop for UpdateGateGuard {
    fn drop(&mut self) {
        // Release the exclusive write lock first so blocked readers can resume immediately,
        // then clear `updating` so a subsequent `begin_update_drain` may acquire the gate.
        drop(self.write_guard.take());
        self.gate.updating.store(false, Ordering::Release);
    }
}

struct UpdatingFlagGuard {
    gate: Arc<UpdateGate>,
    armed: bool,
}

impl Drop for UpdatingFlagGuard {
    fn drop(&mut self) {
        if self.armed {
            self.gate.updating.store(false, Ordering::Release);
        }
    }
}

/// Async read-write gate synchronizing `start_session` / lazy respawn (shared readers) against
/// `begin_update_drain` (exclusive writer).
///
/// Lock order across the entire module is strictly:
/// `update_gate` -> `entry.respawn_lock` -> `registry` -> `entry.lifecycle` -> `entry.log`.
struct UpdateGate {
    updating: AtomicBool,
    rwlock: Arc<RwLock<()>>,
}

impl UpdateGate {
    fn new() -> Self {
        Self {
            updating: AtomicBool::new(false),
            rwlock: Arc::new(RwLock::new(())),
        }
    }

    async fn acquire_exclusive(self: &Arc<Self>) -> Result<UpdateGateGuard, SessionError> {
        if self
            .updating
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(SessionError::UpdateInProgress);
        }
        let mut flag_guard = UpdatingFlagGuard {
            gate: Arc::clone(self),
            armed: true,
        };
        let write_guard = Arc::clone(&self.rwlock).write_owned().await;
        flag_guard.armed = false;
        Ok(UpdateGateGuard {
            gate: Arc::clone(self),
            write_guard: Some(write_guard),
        })
    }

    async fn read_with_timeout(
        self: &Arc<Self>,
        timeout: Duration,
    ) -> Result<OwnedRwLockReadGuard<()>, SessionError> {
        tokio::time::timeout(timeout, Arc::clone(&self.rwlock).read_owned())
            .await
            .map_err(|_| SessionError::UpdateInProgress)
    }

    async fn wait_until_clear(self: &Arc<Self>, timeout: Duration) -> Result<(), SessionError> {
        let _guard = self.read_with_timeout(timeout).await?;
        Ok(())
    }
}

/// In-memory suspended session metadata (never written to disk, §3.3).
#[derive(Debug, Clone)]
struct SuspendedSession {
    cwd: Option<PathBuf>,
    session_file: String,
    sanitized_args: Vec<String>,
    env: BTreeMap<String, String>,
    agent_dir: PathBuf,
    approve: Option<bool>,
    last_pi_state: PiState,
}

/// Live Pi process metadata inside a [`SessionEntry`].
struct ActiveSession {
    client: Arc<RpcClient>,
    cwd: Option<PathBuf>,
    raw_args: Vec<String>,
    env: BTreeMap<String, String>,
    agent_dir: PathBuf,
    approve: Option<bool>,
    no_session: bool,
    draining: bool,
    draining_for_update: bool,
}

struct ExitedSession {
    cwd: Option<PathBuf>,
    last_pi_state: PiState,
    exit_code: Option<i32>,
    exit_signal: Option<i32>,
}

enum SessionLifecycle {
    Active(ActiveSession),
    Suspended(SuspendedSession),
    Exited(ExitedSession),
}

struct SessionEntry {
    session_id: String,
    default_handle: String,
    name: Option<String>,
    lifecycle: Mutex<SessionLifecycle>,
    log: Mutex<CursorLog>,
    pump_notify: Notify,
    turn_settled_count: AtomicU64,
    ui_event_count: AtomicU64,
    bash_completed_count: AtomicU64,
    pump_exited: AtomicBool,
    exit_emitted: AtomicBool,
    respawn_lock: tokio::sync::Mutex<()>,
}

struct ExitTransition<'a> {
    latest_state: Option<PiState>,
    exit_code: Option<i32>,
    signal: Option<i32>,
    reason: &'a str,
    unexpected_diagnostics: Option<&'a str>,
}

impl SessionEntry {
    fn mark_exited_and_emit_once(
        &self,
        registry: &Mutex<Registry>,
        event_bus: &EventBus,
        transition: ExitTransition<'_>,
    ) {
        let (session_file, was_draining, skip) = {
            let mut lc = lock(&self.lifecycle);
            match &*lc {
                SessionLifecycle::Active(active) => {
                    if active.draining_for_update && transition.reason != "update_drain_ephemeral" {
                        // Update drain owns the transition to Suspended or ephemeral Exited.
                        (None, active.draining, true)
                    } else {
                        let was_draining = active.draining;
                        let last_pi_state = transition
                            .latest_state
                            .unwrap_or_else(|| active.client.pi_state());
                        let file = last_pi_state.session_file.clone();
                        let cwd = active.cwd.clone();
                        *lc = SessionLifecycle::Exited(ExitedSession {
                            cwd,
                            last_pi_state,
                            exit_code: transition.exit_code,
                            exit_signal: transition.signal,
                        });
                        (file, was_draining, false)
                    }
                }
                SessionLifecycle::Suspended(_) => (None, false, true),
                SessionLifecycle::Exited(ex) => {
                    (ex.last_pi_state.session_file.clone(), false, false)
                }
            }
        };

        if skip {
            return;
        }
        if self.exit_emitted.swap(true, Ordering::AcqRel) {
            return;
        }

        lock(registry).release_alias(&self.session_id, self.name.as_deref());

        if !was_draining
            && let Some(diagnostics) = transition.unexpected_diagnostics
            && (transition.exit_code.is_some_and(|c| c != 0) || transition.signal.is_some())
        {
            let msg = if diagnostics.trim().is_empty() {
                format!(
                    "pi exited unexpectedly (code: {:?}, signal: {:?})",
                    transition.exit_code, transition.signal
                )
            } else {
                diagnostics.trim().to_string()
            };
            event_bus.publish_error(SessionErrorEvent {
                session_id: self.session_id.clone(),
                name: self.name.clone(),
                kind: "process_exit".to_string(),
                message: msg,
            });
        }

        event_bus.publish_session_exited(SessionExitedEvent {
            session_id: self.session_id.clone(),
            name: self.name.clone(),
            exit_code: transition.exit_code,
            signal: transition.signal,
            reason: transition.reason.to_string(),
            session_file,
        });
    }
    fn summary(&self) -> SessionSummary {
        let lc = lock(&self.lifecycle);
        match &*lc {
            SessionLifecycle::Active(active) => {
                let snap = active.client.snapshot();
                let state = state_from_snapshot(active.draining, &snap);
                SessionSummary {
                    session_id: self.session_id.clone(),
                    handle: self.default_handle.clone(),
                    name: self.name.clone(),
                    state,
                    model: snap.pi_state.model_display(),
                    thinking_level: snap.pi_state.thinking_level.clone(),
                    cwd: active.cwd.clone(),
                    pending_ui_count: snap.pending_ui.len(),
                    pending_ui: snap.pending_ui,
                    session_file: snap.pi_state.session_file,
                    pi_session_id: snap.pi_state.session_id,
                    exit_code: snap.exit_code,
                    exit_signal: snap.exit_signal,
                }
            }
            SessionLifecycle::Suspended(susp) => SessionSummary {
                session_id: self.session_id.clone(),
                handle: self.default_handle.clone(),
                name: self.name.clone(),
                state: SessionState::Suspended,
                model: susp.last_pi_state.model_display(),
                thinking_level: susp.last_pi_state.thinking_level.clone(),
                cwd: susp.cwd.clone(),
                pending_ui_count: 0,
                pending_ui: Vec::new(),
                session_file: Some(susp.session_file.clone()),
                pi_session_id: susp.last_pi_state.session_id.clone(),
                exit_code: None,
                exit_signal: None,
            },
            SessionLifecycle::Exited(ex) => SessionSummary {
                session_id: self.session_id.clone(),
                handle: self.default_handle.clone(),
                name: self.name.clone(),
                state: SessionState::Exited,
                model: ex.last_pi_state.model_display(),
                thinking_level: ex.last_pi_state.thinking_level.clone(),
                cwd: ex.cwd.clone(),
                pending_ui_count: 0,
                pending_ui: Vec::new(),
                session_file: ex.last_pi_state.session_file.clone(),
                pi_session_id: ex.last_pi_state.session_id.clone(),
                exit_code: ex.exit_code,
                exit_signal: ex.exit_signal,
            },
        }
    }

    fn is_active_process(&self) -> bool {
        let lc = lock(&self.lifecycle);
        match &*lc {
            SessionLifecycle::Active(active) => !active.client.is_exited(),
            SessionLifecycle::Suspended(_) | SessionLifecycle::Exited(_) => false,
        }
    }

    fn is_active_or_suspended(&self) -> bool {
        let lc = lock(&self.lifecycle);
        match &*lc {
            SessionLifecycle::Active(active) => !active.client.is_exited(),
            SessionLifecycle::Suspended(_) => true,
            SessionLifecycle::Exited(_) => false,
        }
    }
}

struct Registry {
    sessions: HashMap<String, Arc<SessionEntry>>,
    order: Vec<String>,
    aliases: HashMap<String, String>,
}

impl Registry {
    fn new() -> Self {
        Self {
            sessions: HashMap::new(),
            order: Vec::new(),
            aliases: HashMap::new(),
        }
    }

    fn active_count(&self) -> usize {
        self.sessions
            .values()
            .filter(|e| e.is_active_process())
            .count()
    }

    fn release_alias(&mut self, session_id: &str, name: Option<&str>) {
        if let Some(alias) = name
            && self.aliases.get(alias).map(String::as_str) == Some(session_id)
        {
            self.aliases.remove(alias);
        }
    }

    fn resolve_target(
        &self,
        mcp_session_id: &str,
        target: &str,
    ) -> Result<(Arc<SessionEntry>, ReaderKey, String), SessionError> {
        // 1. Exact session_id match -> default per-(mcp_session, pi_session) cursor.
        if let Some(entry) = self.sessions.get(target) {
            return Ok((
                Arc::clone(entry),
                ReaderKey::Default {
                    mcp_session: mcp_session_id.to_string(),
                },
                entry.default_handle.clone(),
            ));
        }

        // 2. Exact active/suspended alias match -> default cursor.
        if let Some(sid) = self.aliases.get(target)
            && let Some(entry) = self.sessions.get(sid)
        {
            return Ok((
                Arc::clone(entry),
                ReaderKey::Default {
                    mcp_session: mcp_session_id.to_string(),
                },
                entry.default_handle.clone(),
            ));
        }

        // 3. Explicit `<sessionId>.<reader>` handle.
        if let Some((left, right)) = target.split_once('.')
            && !right.is_empty()
            && let Some(entry) = self.sessions.get(left)
        {
            return Ok((
                Arc::clone(entry),
                ReaderKey::Explicit {
                    reader_id: right.to_string(),
                },
                target.to_string(),
            ));
        }

        Err(SessionError::NotFound(target.to_string()))
    }
}

/// Manages the pool of Pi RPC sessions, their `CursorLog`s, the SEP-3415 `EventBus`,
/// the exclusive `updating` drain gate, and transparent lazy respawn.
pub struct SessionManager {
    config: EnvConfig,
    command_override: Option<PiCommand>,
    registry: Arc<Mutex<Registry>>,
    event_bus: Arc<EventBus>,
    update_gate: Arc<UpdateGate>,
    drain_wait_timeout: Duration,
}

impl SessionManager {
    /// Create a new [`SessionManager`] configured from `EnvConfig`.
    pub fn new(config: EnvConfig) -> Self {
        Self::with_command_override(config, None)
    }

    /// Create a [`SessionManager`] with an optional `PiCommand` override (for deterministic
    /// mock-Pi tests; production callers pass `None` so `pi` is resolved fresh per spawn).
    pub fn with_command_override(config: EnvConfig, command_override: Option<PiCommand>) -> Self {
        Self {
            config,
            command_override,
            registry: Arc::new(Mutex::new(Registry::new())),
            event_bus: Arc::new(EventBus::new()),
            update_gate: Arc::new(UpdateGate::new()),
            drain_wait_timeout: Duration::from_millis(DEFAULT_DRAIN_TIMEOUT_MS),
        }
    }

    /// Shared SEP-3415 [`EventBus`] handle for `mcp` `events/list`, `events/poll`, and
    /// `events/stream`.
    pub fn event_bus(&self) -> Arc<EventBus> {
        Arc::clone(&self.event_bus)
    }

    /// Effective runtime configuration.
    pub fn config(&self) -> &EnvConfig {
        &self.config
    }

    /// Start a new Pi RPC session (`docs/design.md` §3.1), optionally sending an initial
    /// `prompt` and waiting up to `wait_ms` in a single round-trip.
    pub async fn start_session(
        &self,
        mcp_session_id: &str,
        req: StartSessionRequest,
    ) -> Result<StartSessionOutput, SessionError> {
        let validated = validate_and_resolve_args(&req)?;
        let assembled_args = validated.args;
        let no_session = has_no_session_flag(&assembled_args);
        let agent_dir = self
            .config
            .resolved_agent_dir(validated.agent_dir.as_deref());
        let start_timeout =
            Duration::from_millis(req.start_timeout_ms.unwrap_or(DEFAULT_START_TIMEOUT_MS));

        // Hold the shared update-gate read lock across spawn + registry installation so
        // `begin_update_drain` waits for in-flight spawns and never misses a new child process.
        let spawn_guard = self
            .update_gate
            .read_with_timeout(self.drain_wait_timeout)
            .await?;

        // Pre-check alias uniqueness and max_sessions before spawning.
        {
            let reg = lock(&self.registry);
            if let Some(name) = &req.name
                && let Some(existing_sid) = reg.aliases.get(name)
                && reg
                    .sessions
                    .get(existing_sid)
                    .is_some_and(|e| e.is_active_or_suspended())
            {
                return Err(SessionError::AliasInUse(name.clone()));
            }
            if reg.active_count() >= self.config.max_sessions {
                return Err(SessionError::MaxSessionsReached {
                    max: self.config.max_sessions,
                });
            }
        }

        let spawn_opts = RpcSpawnOptions {
            agent_dir: agent_dir.clone(),
            cwd: req.cwd.clone(),
            args: assembled_args.clone(),
            env: req.env.clone(),
            start_timeout,
            ui_timeout: self.config.ui_timeout(),
            command_override: self.command_override.clone(),
        };

        let client = Arc::new(RpcClient::spawn(spawn_opts).await?);
        let events_rx = client.subscribe();

        // Insert into registry (re-checking alias & max_sessions atomically without holding the
        // mutex across any `.await`).
        let insert_res: Result<Arc<SessionEntry>, SessionError> = {
            let mut reg = lock(&self.registry);
            if let Some(name) = &req.name
                && let Some(existing_sid) = reg.aliases.get(name)
                && reg
                    .sessions
                    .get(existing_sid)
                    .is_some_and(|e| e.is_active_or_suspended())
            {
                Err(SessionError::AliasInUse(name.clone()))
            } else if reg.active_count() >= self.config.max_sessions {
                Err(SessionError::MaxSessionsReached {
                    max: self.config.max_sessions,
                })
            } else {
                let session_id = generate_unique_session_id(&reg);
                let default_handle = format!("{session_id}.r1");
                let mut log = CursorLog::default();
                log.ensure_reader_at_start(ReaderKey::Default {
                    mcp_session: mcp_session_id.to_string(),
                });
                log.ensure_reader_at_start(ReaderKey::Explicit {
                    reader_id: "r1".to_string(),
                });

                let entry = Arc::new(SessionEntry {
                    session_id: session_id.clone(),
                    default_handle,
                    name: req.name.clone(),
                    lifecycle: Mutex::new(SessionLifecycle::Active(ActiveSession {
                        client: Arc::clone(&client),
                        cwd: req.cwd.clone(),
                        raw_args: assembled_args,
                        env: req.env,
                        agent_dir,
                        approve: req.approve,
                        no_session,
                        draining: false,
                        draining_for_update: false,
                    })),
                    log: Mutex::new(log),
                    pump_notify: Notify::new(),
                    turn_settled_count: AtomicU64::new(0),
                    ui_event_count: AtomicU64::new(0),
                    bash_completed_count: AtomicU64::new(0),
                    pump_exited: AtomicBool::new(false),
                    exit_emitted: AtomicBool::new(false),
                    respawn_lock: tokio::sync::Mutex::new(()),
                });

                if let Some(name) = &req.name {
                    reg.aliases.insert(name.clone(), session_id.clone());
                }
                reg.order.push(session_id.clone());
                reg.sessions.insert(session_id, Arc::clone(&entry));
                Ok(entry)
            }
        };

        let entry = match insert_res {
            Ok(entry) => entry,
            Err(err) => {
                let _ = client.kill().await;
                return Err(err);
            }
        };

        spawn_event_pump(
            Arc::clone(&entry),
            Arc::clone(&self.registry),
            Arc::clone(&self.event_bus),
            events_rx,
        );

        // Session is now visible in `registry` so `begin_update_drain` can drain it; release the
        // update-gate read lock before any optional initial prompt wait.
        drop(spawn_guard);

        let mut output = None;
        let mut truncated = false;
        let mut disposition = None;

        if let Some(prompt_msg) = req.prompt {
            let wait_ms = req.wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
            let reader_key = ReaderKey::Default {
                mcp_session: mcp_session_id.to_string(),
            };
            let before_settled = entry.turn_settled_count.load(Ordering::Acquire);
            let before_ui = entry.ui_event_count.load(Ordering::Acquire);

            let resp = client.prompt(&prompt_msg, &req.images, None).await?;
            disposition = Some(resp.disposition.clone());

            if resp.disposition != PromptDisposition::Handled && wait_ms > 0 {
                wait_for_turn_or_ui(
                    &entry,
                    &client,
                    before_settled,
                    before_ui,
                    Duration::from_millis(wait_ms),
                )
                .await;
            }

            let read_opts = ReadOptions {
                from_start: false,
                max_bytes: req.max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                truncate: req.truncate,
                include_thinking: req.include_thinking,
            };
            let peeked = {
                let mut log = lock(&entry.log);
                let slice = log.peek_slice(&reader_key, read_opts);
                log.commit_cursor(reader_key, slice.next_seq);
                // Keep initial `.r1` handle synchronized with start_session one-call output.
                log.commit_cursor(
                    ReaderKey::Explicit {
                        reader_id: "r1".to_string(),
                    },
                    slice.next_seq,
                );
                slice
            };
            output = Some(peeked.text);
            truncated = peeked.truncated;
        }

        let summary = entry.summary();
        Ok(StartSessionOutput {
            session_id: summary.session_id,
            handle: summary.handle,
            name: summary.name,
            state: summary.state,
            model: summary.model,
            thinking_level: summary.thinking_level,
            pi_session_id: summary.pi_session_id,
            session_file: summary.session_file,
            pending_ui: summary.pending_ui,
            output,
            truncated,
            disposition,
        })
    }

    /// List managed sessions filtered by [`SessionStateFilter`] (newest first, up to `limit`).
    pub fn list_sessions(
        &self,
        state_filter: SessionStateFilter,
        limit: Option<usize>,
    ) -> Vec<SessionSummary> {
        let cap = limit.unwrap_or(DEFAULT_LIST_LIMIT).clamp(1, 500);
        let entries: Vec<Arc<SessionEntry>> = {
            let reg = lock(&self.registry);
            reg.order
                .iter()
                .rev()
                .filter_map(|id| reg.sessions.get(id).cloned())
                .collect()
        };

        let mut out = Vec::new();
        for entry in entries {
            let summary = entry.summary();
            let keep = match state_filter {
                SessionStateFilter::All => true,
                SessionStateFilter::Active => summary.state.is_active(),
                SessionStateFilter::Suspended => summary.state == SessionState::Suspended,
                SessionStateFilter::Exited => summary.state == SessionState::Exited,
            };
            if keep {
                out.push(summary);
                if out.len() >= cap {
                    break;
                }
            }
        }
        out
    }

    /// Close a session cleanly (`docs/design.md` §3.1).
    ///
    /// On a `Suspended` session, removes the suspended entry cleanly without respawning Pi.
    pub async fn close_session(
        &self,
        mcp_session_id: &str,
        target: &str,
        grace_ms: Option<u64>,
    ) -> Result<CloseSessionOutput, SessionError> {
        let grace = Duration::from_millis(grace_ms.unwrap_or(DEFAULT_GRACE_MS));
        self.terminate_session(mcp_session_id, target, TerminateMode::Close { grace })
            .await
    }

    /// Immediately terminate a session's Pi process tree (`docs/design.md` §3.1).
    ///
    /// On a `Suspended` session, removes the suspended entry cleanly without respawning Pi.
    pub async fn kill_session(
        &self,
        mcp_session_id: &str,
        target: &str,
    ) -> Result<CloseSessionOutput, SessionError> {
        self.terminate_session(mcp_session_id, target, TerminateMode::Kill)
            .await
    }

    async fn terminate_session(
        &self,
        mcp_session_id: &str,
        target: &str,
        mode: TerminateMode,
    ) -> Result<CloseSessionOutput, SessionError> {
        let (entry, reader_key, _) = {
            let reg = lock(&self.registry);
            reg.resolve_target(mcp_session_id, target)?
        };

        let client = {
            let mut lc = lock(&entry.lifecycle);
            match &mut *lc {
                SessionLifecycle::Suspended(susp) => {
                    let last_pi_state = susp.last_pi_state.clone();
                    let cwd = susp.cwd.clone();
                    *lc = SessionLifecycle::Exited(ExitedSession {
                        cwd,
                        last_pi_state,
                        exit_code: None,
                        exit_signal: None,
                    });
                    drop(lc);
                    let mut reg = lock(&self.registry);
                    reg.release_alias(&entry.session_id, entry.name.as_deref());
                    reg.sessions.remove(&entry.session_id);
                    reg.order.retain(|id| id != &entry.session_id);
                    return Ok(CloseSessionOutput {
                        session_id: entry.session_id.clone(),
                        name: entry.name.clone(),
                        state: SessionState::Exited,
                        was_suspended: true,
                        exit_code: None,
                        exit_signal: None,
                        discarded_queued: 0,
                        output: String::new(),
                        truncated: false,
                    });
                }
                SessionLifecycle::Exited(ex) => {
                    let code = ex.exit_code;
                    let sig = ex.exit_signal;
                    drop(lc);
                    let peeked = peek_and_commit(&entry, &reader_key, ReadOptions::default());
                    return Ok(CloseSessionOutput {
                        session_id: entry.session_id.clone(),
                        name: entry.name.clone(),
                        state: SessionState::Exited,
                        was_suspended: false,
                        exit_code: code,
                        exit_signal: sig,
                        discarded_queued: 0,
                        output: peeked.text,
                        truncated: peeked.truncated,
                    });
                }
                SessionLifecycle::Active(active) => {
                    active.draining = true;
                    Arc::clone(&active.client)
                }
            }
        };

        let (exit_code, exit_sig, latest_state, discarded_queued, reason) = match mode {
            TerminateMode::Close { grace } => {
                let report = client
                    .drain(Duration::from_millis(DEFAULT_DRAIN_TIMEOUT_MS), grace)
                    .await;
                let code = report.exit_status.and_then(|s| s.code());
                let sig = exit_signal_from_status(report.exit_status);
                let discarded = report.total_discarded_queued();
                (code, sig, report.latest_state, discarded, "closed")
            }
            TerminateMode::Kill => {
                let status = client.kill().await.ok().flatten();
                let code = status.and_then(|s| s.code());
                let sig = exit_signal_from_status(status);
                (code, sig, None, 0, "killed")
            }
        };

        entry.mark_exited_and_emit_once(
            &self.registry,
            &self.event_bus,
            ExitTransition {
                latest_state,
                exit_code,
                signal: exit_sig,
                reason,
                unexpected_diagnostics: None,
            },
        );

        let peeked = peek_and_commit(&entry, &reader_key, ReadOptions::default());
        Ok(CloseSessionOutput {
            session_id: entry.session_id.clone(),
            name: entry.name.clone(),
            state: SessionState::Exited,
            was_suspended: false,
            exit_code,
            exit_signal: exit_sig,
            discarded_queued,
            output: peeked.text,
            truncated: peeked.truncated,
        })
    }

    /// Execute any of the 13 typed `pi_rpc` actions or `raw_rpc` on `target`, transparently
    /// respawning `Suspended` sessions on the freshly resolved `pi` binary (§§3.2, 3.3, 5.1).
    pub async fn rpc_call(
        &self,
        mcp_session_id: &str,
        target: &str,
        action: RpcAction,
    ) -> Result<RpcCallOutput, SessionError> {
        self.update_gate
            .wait_until_clear(self.drain_wait_timeout)
            .await?;

        let (entry, reader_key, handle) = {
            let reg = lock(&self.registry);
            reg.resolve_target(mcp_session_id, target)?
        };

        // Allow `poll` on an already-exited session to drain remaining buffered output without
        // failing.
        if let RpcAction::Poll {
            from_start,
            max_bytes,
            truncate,
            include_thinking,
            ..
        } = &action
        {
            let is_exited = matches!(&*lock(&entry.lifecycle), SessionLifecycle::Exited(_));
            if is_exited {
                let opts = ReadOptions {
                    from_start: *from_start,
                    max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                    truncate: *truncate,
                    include_thinking: *include_thinking,
                };
                let peeked = peek_and_commit(&entry, &reader_key, opts);
                return Ok(build_rpc_output(&entry, handle, false, peeked, None));
            }
        }

        let (client, resumed_after_update) = self.ensure_active_client(&entry).await?;

        match action {
            RpcAction::Prompt {
                message,
                images,
                streaming_behavior,
                wait_ms,
                max_bytes,
                truncate,
                include_thinking,
            } => {
                // Anchor default cursor to the prompt boundary (§5.1).
                if matches!(reader_key, ReaderKey::Default { .. }) {
                    lock(&entry.log).anchor_reader_at_latest(reader_key.clone());
                }
                let before_settled = entry.turn_settled_count.load(Ordering::Acquire);
                let before_ui = entry.ui_event_count.load(Ordering::Acquire);

                let resp = client.prompt(&message, &images, streaming_behavior).await?;

                let wait = wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
                if resp.disposition != PromptDisposition::Handled && wait > 0 {
                    wait_for_turn_or_ui(
                        &entry,
                        &client,
                        before_settled,
                        before_ui,
                        Duration::from_millis(wait),
                    )
                    .await;
                }

                let opts = ReadOptions {
                    from_start: false,
                    max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                    truncate,
                    include_thinking,
                };
                let peeked = peek_and_commit(&entry, &reader_key, opts);
                let data = Some(json!({ "disposition": resp.disposition.as_str() }));
                Ok(build_rpc_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    peeked,
                    data,
                ))
            }
            RpcAction::Steer { message, images } => {
                let resp = client.steer(&message, &images).await?;
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    format!("steer {}", resp.disposition.as_str()),
                    false,
                    Some(resp.raw),
                ))
            }
            RpcAction::FollowUp { message, images } => {
                let resp = client.follow_up(&message, &images).await?;
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    format!("follow_up {}", resp.disposition.as_str()),
                    false,
                    Some(resp.raw),
                ))
            }
            RpcAction::Abort => {
                client.abort().await?;
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    "abort sent".to_string(),
                    false,
                    None,
                ))
            }
            RpcAction::ClearQueue => {
                let cleared = client.clear_queue().await?;
                let data = json!({
                    "steering": cleared.steering,
                    "followUp": cleared.follow_up,
                    "totalDiscarded": cleared.total_discarded(),
                });
                let text = format!("cleared {} queued message(s)", cleared.total_discarded());
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    text,
                    false,
                    Some(data),
                ))
            }
            RpcAction::Poll {
                wait_ms,
                from_start,
                max_bytes,
                truncate,
                include_thinking,
            } => {
                let wait = wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
                if wait > 0 {
                    let snap = client.snapshot();
                    if !snap.is_idle() && snap.pending_ui.is_empty() && !snap.exited {
                        let before_settled = entry.turn_settled_count.load(Ordering::Acquire);
                        let before_ui = entry.ui_event_count.load(Ordering::Acquire);
                        wait_for_turn_or_ui(
                            &entry,
                            &client,
                            before_settled,
                            before_ui,
                            Duration::from_millis(wait),
                        )
                        .await;
                    }
                }
                let opts = ReadOptions {
                    from_start,
                    max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                    truncate,
                    include_thinking,
                };
                let peeked = peek_and_commit(&entry, &reader_key, opts);
                Ok(build_rpc_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    peeked,
                    None,
                ))
            }
            RpcAction::UiRespond {
                ui_request_id,
                payload,
                wait_ms,
                max_bytes,
                truncate,
                include_thinking,
            } => {
                let before_settled = entry.turn_settled_count.load(Ordering::Acquire);
                let before_ui = entry.ui_event_count.load(Ordering::Acquire);

                client.ui_respond(&ui_request_id, payload)?;

                if let Some(wait) = wait_ms.filter(|&ms| ms > 0) {
                    let clamped = wait.min(MAX_WAIT_MS);
                    wait_for_turn_or_ui(
                        &entry,
                        &client,
                        before_settled,
                        before_ui,
                        Duration::from_millis(clamped),
                    )
                    .await;
                    let opts = ReadOptions {
                        from_start: false,
                        max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                        truncate,
                        include_thinking,
                    };
                    let peeked = peek_and_commit(&entry, &reader_key, opts);
                    return Ok(build_rpc_output(
                        &entry,
                        handle,
                        resumed_after_update,
                        peeked,
                        Some(json!({"uiRequestId": ui_request_id, "answered": true})),
                    ));
                }

                // Non-streaming ui_respond without wait_ms never allocates or advances a cursor (§5.1).
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    format!("answered UI request {ui_request_id}"),
                    false,
                    Some(json!({"uiRequestId": ui_request_id, "answered": true})),
                ))
            }
            RpcAction::GetState => {
                let st = client.get_state().await?;
                let data = json!({
                    "model": st.model,
                    "thinkingLevel": st.thinking_level,
                    "isStreaming": st.is_streaming,
                    "isCompacting": st.is_compacting,
                    "sessionId": st.session_id,
                    "sessionFile": st.session_file,
                    "sessionName": st.session_name,
                    "messageCount": st.message_count,
                    "pendingMessageCount": st.pending_message_count,
                });
                let text = serde_json::to_string_pretty(&data).unwrap_or_default();
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    text,
                    false,
                    Some(data),
                ))
            }
            RpcAction::GetMessages {
                max_bytes,
                truncate,
            } => {
                let val = client.get_messages().await?;
                let raw = serde_json::to_string_pretty(&val).unwrap_or_default();
                let (text, truncated) =
                    truncate_utf8(&raw, max_bytes.unwrap_or(DEFAULT_MAX_BYTES), truncate);
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    text,
                    truncated,
                    Some(val),
                ))
            }
            RpcAction::SetModel {
                provider,
                model_id,
                thinking_level,
            } => {
                let model_val = client
                    .set_model(&provider, &model_id, thinking_level.as_deref())
                    .await?;
                let text = match &thinking_level {
                    Some(lvl) => format!("model set to {provider}/{model_id} (thinking: {lvl})"),
                    None => format!("model set to {provider}/{model_id}"),
                };
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    text,
                    false,
                    Some(model_val),
                ))
            }
            RpcAction::Compact {
                custom_instructions,
                wait_ms,
                max_bytes,
                truncate,
                include_thinking,
            } => {
                let wait = wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
                let client_clone = Arc::clone(&client);
                let instr = custom_instructions.clone();
                let mut compact_task =
                    tokio::spawn(async move { client_clone.compact(instr.as_deref()).await });

                let completed_data = if wait > 0 {
                    match tokio::time::timeout(Duration::from_millis(wait), &mut compact_task).await
                    {
                        Ok(Ok(Ok(val))) => Some(val),
                        Ok(Ok(Err(err))) => return Err(SessionError::Rpc(err)),
                        Ok(Err(join_err)) => {
                            return Err(SessionError::InvalidAction(format!(
                                "compact task failed: {join_err}"
                            )));
                        }
                        Err(_) => {
                            // Keep compact_task running in background; caller continues with poll/abort.
                            None
                        }
                    }
                } else {
                    None
                };

                let opts = ReadOptions {
                    from_start: false,
                    max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                    truncate,
                    include_thinking,
                };
                let peeked = peek_and_commit(&entry, &reader_key, opts);
                Ok(build_rpc_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    peeked,
                    completed_data,
                ))
            }
            RpcAction::Bash {
                command,
                exclude_from_context,
                wait_ms,
                max_bytes,
                truncate,
                include_thinking,
            } => {
                let wait = wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
                let before_bash = entry.bash_completed_count.load(Ordering::Acquire);
                let client_clone = Arc::clone(&client);
                let cmd = command.clone();
                let mut bash_task =
                    tokio::spawn(
                        async move { client_clone.bash(&cmd, exclude_from_context).await },
                    );

                let completed_data = if wait > 0 {
                    match tokio::time::timeout(Duration::from_millis(wait), &mut bash_task).await {
                        Ok(Ok(Ok(val))) => {
                            // Wait briefly for pump to flush final bash_execution_update / BashCompleted.
                            wait_for_bash_pump(&entry, before_bash, Duration::from_millis(200))
                                .await;
                            Some(val)
                        }
                        Ok(Ok(Err(err))) => return Err(SessionError::Rpc(err)),
                        Ok(Err(join_err)) => {
                            return Err(SessionError::InvalidAction(format!(
                                "bash task failed: {join_err}"
                            )));
                        }
                        Err(_) => {
                            // Still running; caller continues with poll or abort_bash.
                            None
                        }
                    }
                } else {
                    None
                };

                let opts = ReadOptions {
                    from_start: false,
                    max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                    truncate,
                    include_thinking,
                };
                let peeked = peek_and_commit(&entry, &reader_key, opts);
                Ok(build_rpc_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    peeked,
                    completed_data,
                ))
            }
            RpcAction::AbortBash => {
                client.abort_bash().await?;
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    "abort_bash sent".to_string(),
                    false,
                    None,
                ))
            }
            RpcAction::RawRpc { payload } => {
                let resp = client.raw_rpc(payload).await?;
                let text = serde_json::to_string_pretty(&resp.raw).unwrap_or_default();
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    text,
                    false,
                    Some(resp.raw),
                ))
            }
        }
    }

    /// Acquire the exclusive `updating` gate and drain every active session (§3.3).
    ///
    /// Persisted sessions transition in-memory to `Suspended` (never written to disk) with
    /// sanitized resume args. Ephemeral `--no-session` sessions are closed and reported as
    /// non-resumable. The returned [`UpdateGateGuard`] releases the gate automatically on drop.
    pub async fn begin_update_drain(
        &self,
        drain_timeout: Duration,
    ) -> Result<(UpdateGateGuard, DrainSummary), SessionError> {
        // Acquire exclusive write lock: blocks new spawns/respawns and waits for any in-flight
        // spawn/respawn to finish installing into `registry` before we snapshot active sessions.
        let guard = self.update_gate.acquire_exclusive().await?;

        let active_entries: Vec<(Arc<SessionEntry>, Arc<RpcClient>)> = {
            let reg = lock(&self.registry);
            let mut list = Vec::new();
            for entry in reg.sessions.values() {
                let mut lc = lock(&entry.lifecycle);
                if let SessionLifecycle::Active(active) = &mut *lc
                    && !active.client.is_exited()
                {
                    active.draining = true;
                    active.draining_for_update = true;
                    list.push((Arc::clone(entry), Arc::clone(&active.client)));
                }
            }
            list
        };

        let grace = Duration::from_millis(DEFAULT_GRACE_MS);
        let mut join_set = JoinSet::new();
        for (entry, client) in active_entries {
            join_set.spawn(async move {
                let report = client.drain(drain_timeout, grace).await;
                (entry, report)
            });
        }

        let mut summary = DrainSummary::default();

        while let Some(res) = join_set.join_next().await {
            let Ok((entry, report)) = res else {
                continue;
            };
            let discarded_queued = report.total_discarded_queued();
            let cancelled_ui_count = report.cancelled_ui_ids.len();
            summary.total_discarded_queued += discarded_queued;
            summary.cancelled_ui_count += cancelled_ui_count;

            let mut lc = lock(&entry.lifecycle);
            let SessionLifecycle::Active(active) = &*lc else {
                continue;
            };
            let latest_state = report
                .latest_state
                .clone()
                .unwrap_or_else(|| active.client.pi_state());
            let session_file = latest_state
                .session_file
                .clone()
                .filter(|s| !s.trim().is_empty());

            if !active.no_session
                && let Some(file) = session_file
            {
                let sanitized = sanitize_args_for_resume(&active.raw_args);
                let suspended = SuspendedSession {
                    cwd: active.cwd.clone(),
                    session_file: file.clone(),
                    sanitized_args: sanitized,
                    env: active.env.clone(),
                    agent_dir: active.agent_dir.clone(),
                    approve: active.approve,
                    last_pi_state: latest_state,
                };
                *lc = SessionLifecycle::Suspended(suspended);
                drop(lc);

                summary.suspended.push(DrainedSessionInfo {
                    session_id: entry.session_id.clone(),
                    name: entry.name.clone(),
                    session_file: Some(file),
                    discarded_queued,
                    cancelled_ui_count,
                    settled_cleanly: report.settled_cleanly,
                    killed_forcibly: report.killed_forcibly,
                });
            } else {
                let exit_code = report.exit_status.and_then(|s| s.code());
                let exit_sig = exit_signal_from_status(report.exit_status);
                drop(lc);

                entry.mark_exited_and_emit_once(
                    &self.registry,
                    &self.event_bus,
                    ExitTransition {
                        latest_state: Some(latest_state),
                        exit_code,
                        signal: exit_sig,
                        reason: "update_drain_ephemeral",
                        unexpected_diagnostics: None,
                    },
                );

                summary.non_resumable.push(DrainedSessionInfo {
                    session_id: entry.session_id.clone(),
                    name: entry.name.clone(),
                    session_file: None,
                    discarded_queued,
                    cancelled_ui_count,
                    settled_cleanly: report.settled_cleanly,
                    killed_forcibly: report.killed_forcibly,
                });
            }
        }

        Ok((guard, summary))
    }

    /// Cleanly terminate all active Pi child processes (called on server/daemon shutdown).
    pub async fn shutdown_all(&self) {
        let clients: Vec<(Arc<SessionEntry>, Arc<RpcClient>)> = {
            let reg = lock(&self.registry);
            let mut list = Vec::new();
            for entry in reg.sessions.values() {
                let mut lc = lock(&entry.lifecycle);
                if let SessionLifecycle::Active(active) = &mut *lc {
                    active.draining = true;
                    list.push((Arc::clone(entry), Arc::clone(&active.client)));
                }
            }
            list
        };

        let mut join_set = JoinSet::new();
        for (entry, client) in clients {
            let registry = Arc::clone(&self.registry);
            let event_bus = Arc::clone(&self.event_bus);
            join_set.spawn(async move {
                let status = client.kill().await.ok().flatten();
                entry.mark_exited_and_emit_once(
                    &registry,
                    &event_bus,
                    ExitTransition {
                        latest_state: None,
                        exit_code: status.and_then(|s| s.code()),
                        signal: exit_signal_from_status(status),
                        reason: "shutdown",
                        unexpected_diagnostics: None,
                    },
                );
            });
        }
        while join_set.join_next().await.is_some() {}
    }

    async fn ensure_active_client(
        &self,
        entry: &Arc<SessionEntry>,
    ) -> Result<(Arc<RpcClient>, bool), SessionError> {
        // Fast path: already active or exited.
        {
            let lc = lock(&entry.lifecycle);
            match &*lc {
                SessionLifecycle::Active(active) => {
                    return Ok((Arc::clone(&active.client), false));
                }
                SessionLifecycle::Exited(ex) => {
                    return Err(SessionError::SessionExited {
                        session_id: entry.session_id.clone(),
                        exit_code: ex.exit_code,
                        signal: ex.exit_signal,
                    });
                }
                SessionLifecycle::Suspended(_) => {}
            }
        }

        // Fixed lock order: `update_gate` (shared read) -> `entry.respawn_lock` -> `registry` /
        // `entry.lifecycle`. Holding the read lock across spawn + install ensures
        // `begin_update_drain` waits for any in-flight respawn and drains it before `pi update`.
        let _spawn_guard = self
            .update_gate
            .read_with_timeout(self.drain_wait_timeout)
            .await?;

        // Serialize transparent lazy respawn for this session.
        let _respawn_guard = entry.respawn_lock.lock().await;

        let suspended = {
            let lc = lock(&entry.lifecycle);
            match &*lc {
                SessionLifecycle::Active(active) => {
                    return Ok((Arc::clone(&active.client), false));
                }
                SessionLifecycle::Exited(ex) => {
                    return Err(SessionError::SessionExited {
                        session_id: entry.session_id.clone(),
                        exit_code: ex.exit_code,
                        signal: ex.exit_signal,
                    });
                }
                SessionLifecycle::Suspended(susp) => susp.clone(),
            }
        };

        if lock(&self.registry).active_count() >= self.config.max_sessions {
            return Err(SessionError::MaxSessionsReached {
                max: self.config.max_sessions,
            });
        }

        let mut resume_args = suspended.sanitized_args.clone();
        resume_args.push("--session".to_string());
        resume_args.push(suspended.session_file.clone());

        let spawn_opts = RpcSpawnOptions {
            agent_dir: suspended.agent_dir.clone(),
            cwd: suspended.cwd.clone(),
            args: resume_args.clone(),
            env: suspended.env.clone(),
            start_timeout: DEFAULT_START_TIMEOUT,
            ui_timeout: self.config.ui_timeout(),
            command_override: self.command_override.clone(),
        };

        let client = Arc::new(RpcClient::spawn(spawn_opts).await?);
        let events_rx = client.subscribe();

        entry.pump_exited.store(false, Ordering::Release);
        entry.exit_emitted.store(false, Ordering::Release);
        {
            let mut lc = lock(&entry.lifecycle);
            *lc = SessionLifecycle::Active(ActiveSession {
                client: Arc::clone(&client),
                cwd: suspended.cwd,
                raw_args: resume_args,
                env: suspended.env,
                agent_dir: suspended.agent_dir,
                approve: suspended.approve,
                no_session: false,
                draining: false,
                draining_for_update: false,
            });
        }

        spawn_event_pump(
            Arc::clone(entry),
            Arc::clone(&self.registry),
            Arc::clone(&self.event_bus),
            events_rx,
        );

        Ok((client, true))
    }
}

enum TerminateMode {
    Close { grace: Duration },
    Kill,
}

fn spawn_event_pump(
    entry: Arc<SessionEntry>,
    registry: Arc<Mutex<Registry>>,
    event_bus: Arc<EventBus>,
    mut rx: broadcast::Receiver<RpcEvent>,
) {
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(event) => match event {
                    RpcEvent::SessionEvent(val) => {
                        lock(&entry.log).push_session_event(&val);
                        entry.pump_notify.notify_waiters();
                    }
                    RpcEvent::UiNotice(notice) => {
                        lock(&entry.log).push_ui_notice(&notice);
                        entry.pump_notify.notify_waiters();
                    }
                    RpcEvent::UiRequest(req) => {
                        lock(&entry.log).push_ui_request(&req);
                        event_bus.publish_ui_request(UiRequestEvent {
                            session_id: entry.session_id.clone(),
                            name: entry.name.clone(),
                            ui_request_id: req.id.clone(),
                            method: req.method.as_str().to_string(),
                            title: req.title.clone(),
                            message: req.message.clone(),
                            options: req.options.clone(),
                            expires_at: format_rfc3339_ms(req.expires_at_epoch_ms),
                        });
                        entry.ui_event_count.fetch_add(1, Ordering::AcqRel);
                        entry.pump_notify.notify_waiters();
                    }
                    RpcEvent::UiResolved { .. } => {
                        entry.pump_notify.notify_waiters();
                    }
                    RpcEvent::StateUpdated(_) => {
                        entry.pump_notify.notify_waiters();
                    }
                    RpcEvent::TurnSettled {
                        aborted,
                        stop_reason,
                        error,
                        state,
                    } => {
                        let preview = lock(&entry.log)
                            .last_assistant_preview()
                            .map(str::to_string);
                        let status = if aborted {
                            "aborted"
                        } else if error.is_some() {
                            "error"
                        } else {
                            "idle"
                        };
                        if let Some(err_msg) = &error {
                            event_bus.publish_error(SessionErrorEvent {
                                session_id: entry.session_id.clone(),
                                name: entry.name.clone(),
                                kind: "assistant_error".to_string(),
                                message: err_msg.clone(),
                            });
                        }
                        event_bus.publish_turn_settled(TurnSettledEvent {
                            session_id: entry.session_id.clone(),
                            name: entry.name.clone(),
                            status: status.to_string(),
                            stop_reason,
                            error,
                            last_assistant_preview: preview,
                            session_file: state.session_file,
                        });
                        entry.turn_settled_count.fetch_add(1, Ordering::AcqRel);
                        entry.pump_notify.notify_waiters();
                    }
                    RpcEvent::BashCompleted {
                        success,
                        data,
                        error,
                        ..
                    } => {
                        lock(&entry.log).push_bash_completed(
                            success,
                            data.as_ref(),
                            error.as_deref(),
                        );
                        if let Some(err_msg) = error {
                            event_bus.publish_error(SessionErrorEvent {
                                session_id: entry.session_id.clone(),
                                name: entry.name.clone(),
                                kind: "bash_error".to_string(),
                                message: err_msg,
                            });
                        }
                        entry.bash_completed_count.fetch_add(1, Ordering::AcqRel);
                        entry.pump_notify.notify_waiters();
                    }
                    RpcEvent::Exited {
                        exit_code,
                        signal,
                        diagnostics,
                    } => {
                        entry.mark_exited_and_emit_once(
                            &registry,
                            &event_bus,
                            ExitTransition {
                                latest_state: None,
                                exit_code,
                                signal,
                                reason: "process_exited",
                                unexpected_diagnostics: Some(&diagnostics),
                            },
                        );
                        entry.pump_exited.store(true, Ordering::Release);
                        entry.pump_notify.notify_waiters();
                        break;
                    }
                },
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });
}

async fn wait_for_turn_or_ui(
    entry: &SessionEntry,
    client: &RpcClient,
    before_settled: u64,
    before_ui: u64,
    timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let pump_notified = entry.pump_notify.notified();
        let rpc_notified = client.state_notified();

        let settled_now = entry.turn_settled_count.load(Ordering::Acquire) > before_settled;
        let ui_arrived = entry.ui_event_count.load(Ordering::Acquire) > before_ui;
        let exited = entry.pump_exited.load(Ordering::Acquire);
        let snap = client.snapshot();

        if settled_now || ui_arrived || exited || !snap.pending_ui.is_empty() {
            return;
        }
        if snap.is_idle() && !snap.exited {
            // Give the pump a tiny turn to flush any remaining broadcast frames if `is_idle()`
            // became true synchronously before `TurnSettled` reached the pump.
            tokio::task::yield_now().await;
            return;
        }

        let wait_fut = async {
            tokio::select! {
                _ = pump_notified => {}
                _ = rpc_notified => {}
            }
        };
        if tokio::time::timeout_at(deadline, wait_fut).await.is_err() {
            return;
        }
    }
}

async fn wait_for_bash_pump(entry: &SessionEntry, before_bash: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let notified = entry.pump_notify.notified();
        if entry.bash_completed_count.load(Ordering::Acquire) > before_bash
            || entry.pump_exited.load(Ordering::Acquire)
        {
            return;
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            return;
        }
    }
}

fn peek_and_commit(entry: &SessionEntry, reader: &ReaderKey, opts: ReadOptions) -> PeekedSlice {
    let mut log = lock(&entry.log);
    let slice = log.peek_slice(reader, opts);
    log.commit_cursor(reader.clone(), slice.next_seq);
    slice
}

fn build_rpc_call_output(
    entry: &SessionEntry,
    handle: String,
    resumed_after_update: bool,
    text: String,
    truncated: bool,
    dropped_before_cursor: bool,
    data: Option<Value>,
) -> RpcCallOutput {
    let summary = entry.summary();
    RpcCallOutput {
        session_id: summary.session_id,
        handle,
        name: summary.name,
        state: summary.state,
        model: summary.model,
        thinking_level: summary.thinking_level,
        session_file: summary.session_file,
        pending_ui: summary.pending_ui,
        resumed_after_update,
        text,
        truncated,
        dropped_before_cursor,
        data,
    }
}

fn build_rpc_output(
    entry: &SessionEntry,
    handle: String,
    resumed_after_update: bool,
    peeked: PeekedSlice,
    data: Option<Value>,
) -> RpcCallOutput {
    build_rpc_call_output(
        entry,
        handle,
        resumed_after_update,
        peeked.text,
        peeked.truncated,
        peeked.dropped_before_cursor,
        data,
    )
}

fn build_non_streaming_output(
    entry: &SessionEntry,
    handle: String,
    resumed_after_update: bool,
    text: String,
    truncated: bool,
    data: Option<Value>,
) -> RpcCallOutput {
    build_rpc_call_output(
        entry,
        handle,
        resumed_after_update,
        text,
        truncated,
        false,
        data,
    )
}

fn state_from_snapshot(draining: bool, snap: &RpcSnapshot) -> SessionState {
    if snap.exited {
        return SessionState::Exited;
    }
    if draining {
        return SessionState::Draining;
    }
    if !snap.pending_ui.is_empty() {
        return SessionState::WaitingUi;
    }
    if snap.compacting {
        return SessionState::Compacting;
    }
    if snap.bash_active {
        return SessionState::RunningBash;
    }
    if snap.busy || snap.gate || snap.needs_settle_probe {
        return SessionState::Running;
    }
    SessionState::Idle
}

fn generate_unique_session_id(reg: &Registry) -> String {
    for _ in 0..16 {
        let mut bytes = [0u8; 3];
        if getrandom::fill(&mut bytes).is_err() {
            let n = reg.order.len() as u32 + 1;
            bytes = [(n >> 16) as u8, (n >> 8) as u8, n as u8];
        }
        let candidate = format!("pi-{:02x}{:02x}{:02x}", bytes[0], bytes[1], bytes[2]);
        if !reg.sessions.contains_key(&candidate) {
            return candidate;
        }
    }
    format!("pi-{}", reg.order.len() + 1)
}

#[cfg(unix)]
fn exit_signal_from_status(status: Option<std::process::ExitStatus>) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt;
    status.and_then(|s| s.signal())
}

#[cfg(not(unix))]
fn exit_signal_from_status(_status: Option<std::process::ExitStatus>) -> Option<i32> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;
    use std::ffi::OsString;
    use std::fs;
    use std::path::Path;
    use std::sync::atomic::AtomicU64;

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let n = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir = env::temp_dir().join(format!(
                "pi-mcp-session-test-{label}-{}-{n}",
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

    const MOCK_SESSION_PI: &str = r#"
import { StringDecoder } from "node:string_decoder";

const argv = process.argv.slice(2);
const hasNoSession = argv.includes("--no-session");
const sessionIdx = argv.indexOf("--session");
const resumedSession = sessionIdx >= 0 ? argv[sessionIdx + 1] : null;

let state = {
  model: { id: "mock-model", provider: "mock-provider" },
  thinkingLevel: "medium",
  isStreaming: false,
  isCompacting: false,
  sessionFile: hasNoSession ? null : (resumedSession || "/tmp/mock-pi-session.jsonl"),
  sessionId: resumedSession ? "resumed-sid" : "initial-sid",
  sessionName: "mock",
  messageCount: 0,
  pendingMessageCount: 0,
};

const send = (obj) => process.stdout.write(JSON.stringify(obj) + "\n");
const decoder = new StringDecoder("utf8");
let buf = "";

process.stdin.on("data", (chunk) => {
  buf += decoder.write(chunk);
  let idx;
  while ((idx = buf.indexOf("\n")) !== -1) {
    const line = buf.slice(0, idx).replace(/\r$/, "");
    buf = buf.slice(idx + 1);
    if (!line.trim()) continue;
    handle(JSON.parse(line));
  }
});

process.stdin.on("end", () => {
  setTimeout(() => process.exit(0), 10);
});

function handle(cmd) {
  switch (cmd.type) {
    case "get_state":
      send({ id: cmd.id, type: "response", command: "get_state", success: true, data: state });
      return;
    case "clear_queue":
      send({ id: cmd.id, type: "response", command: "clear_queue", success: true, data: { steering: [], followUp: [] } });
      return;
    case "abort":
      send({ id: cmd.id, type: "response", command: "abort", success: true });
      return;
    case "prompt": {
      send({ id: cmd.id, type: "response", command: "prompt", success: true, data: { disposition: "started" } });
      state.isStreaming = true;
      send({ type: "agent_start" });
      const reply = resumedSession ? `resumed:${cmd.message}` : `reply:${cmd.message}`;
      send({ type: "message_update", assistantMessageEvent: { type: "text_delta", delta: reply.slice(0, 4) } });
      send({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: reply }], stopReason: "stop" } });
      state.isStreaming = false;
      state.messageCount += 1;
      send({ type: "agent_settled", aborted: false });
      return;
    }
    case "get_argv":
      send({ id: cmd.id, type: "response", command: "get_argv", success: true, data: { argv, piCodingAgentDir: process.env.PI_CODING_AGENT_DIR || null } });
      return;
    default:
      send({ id: cmd.id, type: "response", command: cmd.type, success: true, data: {} });
  }
}
"#;

    const MOCK_DELAYED_AND_STREAMING_PI: &str = r#"
import { StringDecoder } from "node:string_decoder";

const argv = process.argv.slice(2);
const startDelayMs = Number(process.env.MOCK_START_DELAY_MS || "0");
const sessionIdx = argv.indexOf("--session");
const resumedSession = sessionIdx >= 0 ? argv[sessionIdx + 1] : null;

let state = {
  model: { id: "mock-model", provider: "mock-provider" },
  thinkingLevel: "medium",
  isStreaming: false,
  isCompacting: false,
  sessionFile: resumedSession || "/tmp/mock-delayed-session.jsonl",
  sessionId: resumedSession ? "resumed-sid" : "initial-sid",
  sessionName: "mock",
  messageCount: 0,
  pendingMessageCount: 0,
};

const send = (obj) => process.stdout.write(JSON.stringify(obj) + "\n");
const decoder = new StringDecoder("utf8");
let buf = "";

process.stdin.on("data", (chunk) => {
  buf += decoder.write(chunk);
  let idx;
  while ((idx = buf.indexOf("\n")) !== -1) {
    const line = buf.slice(0, idx).replace(/\r$/, "");
    buf = buf.slice(idx + 1);
    if (!line.trim()) continue;
    handle(JSON.parse(line));
  }
});

process.stdin.on("end", () => {
  setTimeout(() => process.exit(0), 10);
});

let firstGetState = true;

function handle(cmd) {
  switch (cmd.type) {
    case "get_state": {
      const delay = firstGetState ? startDelayMs : 0;
      firstGetState = false;
      setTimeout(() => {
        send({ id: cmd.id, type: "response", command: "get_state", success: true, data: state });
      }, delay);
      return;
    }
    case "clear_queue":
      send({ id: cmd.id, type: "response", command: "clear_queue", success: true, data: { steering: [], followUp: [] } });
      return;
    case "abort":
      state.isStreaming = false;
      send({ id: cmd.id, type: "response", command: "abort", success: true });
      send({ type: "agent_settled", aborted: true });
      return;
    case "prompt": {
      send({ id: cmd.id, type: "response", command: "prompt", success: true, data: { disposition: "started" } });
      state.isStreaming = true;
      send({ type: "agent_start" });
      if (cmd.message === "thinking-then-text") {
        send({ type: "message_update", assistantMessageEvent: { type: "thinking_delta", delta: "internal reasoning..." } });
        setTimeout(() => {
          send({ type: "message_update", assistantMessageEvent: { type: "text_delta", delta: "final answer" } });
          send({ type: "message_end", message: { role: "assistant", content: [{ type: "thinking", thinking: "internal reasoning..." }, { type: "text", text: "final answer" }], stopReason: "stop" } });
          state.isStreaming = false;
          state.messageCount += 1;
          send({ type: "agent_settled", aborted: false });
        }, 250);
      } else if (cmd.message === "slow-chunks") {
        send({ type: "message_update", assistantMessageEvent: { type: "text_delta", delta: "part1" } });
        setTimeout(() => {
          send({ type: "message_update", assistantMessageEvent: { type: "text_delta", delta: "-part2" } });
          send({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "part1-part2" }], stopReason: "stop" } });
          state.isStreaming = false;
          state.messageCount += 1;
          send({ type: "agent_settled", aborted: false });
        }, 700);
      } else {
        send({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "ok" }], stopReason: "stop" } });
        state.isStreaming = false;
        send({ type: "agent_settled", aborted: false });
      }
      return;
    }
    default:
      send({ id: cmd.id, type: "response", command: cmd.type, success: true, data: {} });
  }
}
"#;

    #[tokio::test]
    async fn start_prompt_update_drain_lazy_respawn_and_close_suspended() {
        let tmp = TempDir::new("lifecycle");
        let script = tmp.path().join("mock-pi.mjs");
        fs::write(&script, MOCK_SESSION_PI).expect("write mock pi");

        let cfg = EnvConfig {
            agent_dir: Some(tmp.path().to_path_buf()),
            max_sessions: 4,
            ..EnvConfig::default()
        };
        let mgr = SessionManager::with_command_override(cfg, Some(node_mock_command(&script)));

        // 1. Start persisted session with one-call prompt and startup `--model` override.
        let started = mgr
            .start_session(
                "mcp-a",
                StartSessionRequest {
                    name: Some("worker-1".to_string()),
                    model: Some("openai/gpt-5".to_string()),
                    prompt: Some("hello".to_string()),
                    wait_ms: Some(5_000),
                    ..Default::default()
                },
            )
            .await
            .expect("start session 1");
        assert_eq!(started.state, SessionState::Idle);
        assert_eq!(started.output.as_deref(), Some("reply:hello"));
        assert_eq!(
            started.session_file.as_deref(),
            Some("/tmp/mock-pi-session.jsonl")
        );

        // 2. Start a second persisted session that we will close while suspended.
        let started2 = mgr
            .start_session(
                "mcp-a",
                StartSessionRequest {
                    name: Some("worker-2".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("start session 2");

        // 3. Start an ephemeral `--no-session` session (should be non-resumable on drain).
        let _ephemeral = mgr
            .start_session(
                "mcp-a",
                StartSessionRequest {
                    name: Some("ephemeral-1".to_string()),
                    no_session: true,
                    ..Default::default()
                },
            )
            .await
            .expect("start ephemeral");

        // 4. Begin update drain -> acquires exclusive gate, suspends persisted, closes ephemeral.
        let (gate_guard, drain_summary) = mgr
            .begin_update_drain(Duration::from_secs(5))
            .await
            .expect("begin_update_drain");
        assert_eq!(drain_summary.suspended.len(), 2);
        assert_eq!(drain_summary.non_resumable.len(), 1);

        // Concurrent begin_update_drain while gate is held must fail with UpdateInProgress.
        assert!(matches!(
            mgr.begin_update_drain(Duration::from_secs(1)).await,
            Err(SessionError::UpdateInProgress)
        ));

        // Release update gate (simulating `pi update` completion).
        drop(gate_guard);

        // Verify suspended state in list_sessions.
        let suspended_list = mgr.list_sessions(SessionStateFilter::Suspended, None);
        assert_eq!(suspended_list.len(), 2);

        // 5. Transparent lazy respawn on next rpc_call targeting alias "worker-1".
        let resumed_out = mgr
            .rpc_call(
                "mcp-a",
                "worker-1",
                RpcAction::Prompt {
                    message: "after-update".to_string(),
                    images: Vec::new(),
                    streaming_behavior: None,
                    wait_ms: Some(5_000),
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("lazy respawn prompt");
        assert!(resumed_out.resumed_after_update);
        assert_eq!(resumed_out.session_id, started.session_id);
        assert_eq!(resumed_out.name.as_deref(), Some("worker-1"));
        assert_eq!(resumed_out.text, "resumed:after-update");

        // Verify sanitized args stripped `--model` and injected `--session /tmp/mock-pi-session.jsonl`.
        let raw_argv = mgr
            .rpc_call(
                "mcp-a",
                "worker-1",
                RpcAction::RawRpc {
                    payload: json!({"type": "get_argv"}),
                },
            )
            .await
            .expect("get_argv");
        let argv_list = raw_argv
            .data
            .as_ref()
            .and_then(|d| d.get("data"))
            .and_then(|d| d.get("argv"))
            .and_then(Value::as_array)
            .expect("argv array");
        let argv_strs: Vec<&str> = argv_list.iter().filter_map(Value::as_str).collect();
        assert!(!argv_strs.contains(&"--model"));
        assert!(argv_strs.contains(&"--session"));
        assert!(argv_strs.contains(&"/tmp/mock-pi-session.jsonl"));

        // 6. Close a Suspended session ("worker-2") without respawning Pi.
        let closed_susp = mgr
            .close_session("mcp-a", &started2.session_id, None)
            .await
            .expect("close suspended");
        assert!(closed_susp.was_suspended);
        assert_eq!(closed_susp.state, SessionState::Exited);
        assert!(
            mgr.list_sessions(SessionStateFilter::Suspended, None)
                .is_empty()
        );

        // 7. Verify SEP-3415 event bus received `pi.turn_settled` events.
        let bus = mgr.event_bus();
        let polled = bus
            .poll_events(PollEventsRequest {
                name: EVENT_TURN_SETTLED.to_string(),
                cursor: Some(format!("{}:0", bus.boot_epoch())),
                ..Default::default()
            })
            .expect("poll turn_settled");
        assert!(polled.events.len() >= 2);

        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn update_gate_serializes_in_flight_spawn_and_lazy_respawn() {
        let tmp = TempDir::new("update-gate-race");
        let script = tmp.path().join("mock-delayed-pi.mjs");
        fs::write(&script, MOCK_DELAYED_AND_STREAMING_PI).expect("write delayed mock pi");

        let cfg = EnvConfig {
            agent_dir: Some(tmp.path().to_path_buf()),
            max_sessions: 4,
            ..EnvConfig::default()
        };
        let mgr = Arc::new(SessionManager::with_command_override(
            cfg,
            Some(node_mock_command(&script)),
        ));

        // 1. Race `start_session` (250 ms handshake delay) against `begin_update_drain`.
        let mgr_start = Arc::clone(&mgr);
        let start_handle = tokio::spawn(async move {
            let mut env = BTreeMap::new();
            env.insert("MOCK_START_DELAY_MS".to_string(), "250".to_string());
            mgr_start
                .start_session(
                    "mcp-race",
                    StartSessionRequest {
                        name: Some("racer".to_string()),
                        env,
                        ..Default::default()
                    },
                )
                .await
        });

        // Give `start_session` time to acquire the read lock and enter `RpcClient::spawn`.
        tokio::time::sleep(Duration::from_millis(60)).await;

        let (gate_guard, drain_summary) = mgr
            .begin_update_drain(Duration::from_secs(5))
            .await
            .expect("begin_update_drain waits for in-flight spawn");

        let started = start_handle
            .await
            .expect("join start_session")
            .expect("start_session succeeds before drain");
        assert_eq!(drain_summary.suspended.len(), 1);
        assert_eq!(drain_summary.suspended[0].session_id, started.session_id);
        assert!(
            mgr.list_sessions(SessionStateFilter::Active, None)
                .is_empty(),
            "no active pi process may survive while UpdateGateGuard is held"
        );
        drop(gate_guard);

        // 2. Race lazy respawn (`ensure_active_client`) against a second `begin_update_drain`.
        let mgr_respawn = Arc::clone(&mgr);
        let respawn_handle = tokio::spawn(async move {
            mgr_respawn
                .rpc_call("mcp-race", "racer", RpcAction::GetState)
                .await
        });

        tokio::time::sleep(Duration::from_millis(60)).await;

        let (gate_guard2, drain_summary2) = mgr
            .begin_update_drain(Duration::from_secs(5))
            .await
            .expect("second begin_update_drain waits for in-flight lazy respawn");

        let _ = respawn_handle.await.expect("join respawn rpc_call");
        assert_eq!(drain_summary2.suspended.len(), 1);
        assert_eq!(drain_summary2.suspended[0].session_id, started.session_id);
        assert!(
            mgr.list_sessions(SessionStateFilter::Active, None)
                .is_empty(),
            "no active pi process may survive after respawn vs update drain race"
        );
        drop(gate_guard2);

        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn poll_waits_for_settle_even_when_unseen_deltas_exist() {
        let tmp = TempDir::new("poll-wait");
        let script = tmp.path().join("mock-streaming-pi.mjs");
        fs::write(&script, MOCK_DELAYED_AND_STREAMING_PI).expect("write streaming mock pi");

        let cfg = EnvConfig {
            agent_dir: Some(tmp.path().to_path_buf()),
            max_sessions: 4,
            ..EnvConfig::default()
        };
        let mgr = SessionManager::with_command_override(cfg, Some(node_mock_command(&script)));

        let started = mgr
            .start_session("mcp-poll", StartSessionRequest::default())
            .await
            .expect("start session");

        // Case 1: thinking_delta arrives immediately (making `has_unseen == true`), while
        // `include_thinking == false` and final text arrives 250 ms later.
        let p1 = mgr
            .rpc_call(
                "mcp-poll",
                &started.session_id,
                RpcAction::Prompt {
                    message: "thinking-then-text".to_string(),
                    images: Vec::new(),
                    streaming_behavior: None,
                    wait_ms: Some(0),
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("prompt 1");
        assert_eq!(p1.state, SessionState::Running);

        // Wait so thinking_delta is buffered in CursorLog while turn is still streaming.
        tokio::time::sleep(Duration::from_millis(60)).await;

        let poll1 = mgr
            .rpc_call(
                "mcp-poll",
                &started.session_id,
                RpcAction::Poll {
                    wait_ms: Some(5_000),
                    from_start: false,
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("poll 1");
        assert_eq!(poll1.state, SessionState::Idle);
        assert_eq!(poll1.text, "final answer");

        // Case 2: text_delta ("part1") arrives immediately, "-part2" arrives 700 ms later.
        // Attach a dedicated reader cursor ("mcp-poll-c2") positioned at the end of Case 1 so
        // waiting for "part1" on "mcp-poll" never consumes "part1" from "mcp-poll-c2".
        let _sync_c2 = mgr
            .rpc_call(
                "mcp-poll-c2",
                &started.session_id,
                RpcAction::Poll {
                    wait_ms: Some(0),
                    from_start: false,
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("sync reader cursor");

        let p2 = mgr
            .rpc_call(
                "mcp-poll",
                &started.session_id,
                RpcAction::Prompt {
                    message: "slow-chunks".to_string(),
                    images: Vec::new(),
                    streaming_behavior: None,
                    wait_ms: Some(0),
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("prompt 2");

        // Deterministically wait until "part1" has landed in CursorLog before testing wait_ms=100.
        let mut seen = p2.text;
        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !seen.contains("part1") {
            assert!(
                tokio::time::Instant::now() < wait_deadline,
                "timed out waiting for part1 in CursorLog (seen={seen:?})"
            );
            let probe = mgr
                .rpc_call(
                    "mcp-poll",
                    &started.session_id,
                    RpcAction::Poll {
                        wait_ms: Some(20),
                        from_start: false,
                        max_bytes: None,
                        truncate: TruncateMode::HeadTail,
                        include_thinking: false,
                    },
                )
                .await
                .expect("probe part1");
            seen.push_str(&probe.text);
        }

        // Poll with short wait_ms=100 must actually wait (~100ms) rather than returning in 0ms,
        // and subsequent poll with wait_ms=5000 must wait until settle and deliver "-part2".
        let t0 = tokio::time::Instant::now();
        let partial = mgr
            .rpc_call(
                "mcp-poll-c2",
                &started.session_id,
                RpcAction::Poll {
                    wait_ms: Some(100),
                    from_start: false,
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("partial poll");
        assert!(
            t0.elapsed() >= Duration::from_millis(75),
            "poll with waitMs=100 returned too early ({:?})",
            t0.elapsed()
        );
        assert_eq!(partial.state, SessionState::Running);
        assert_eq!(partial.text, "part1");

        let final_poll = mgr
            .rpc_call(
                "mcp-poll-c2",
                &started.session_id,
                RpcAction::Poll {
                    wait_ms: Some(5_000),
                    from_start: false,
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("final poll");
        assert_eq!(final_poll.state, SessionState::Idle);
        assert_eq!(final_poll.text, "-part2");

        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn close_and_kill_emit_session_exited_exactly_once() {
        let tmp = TempDir::new("exit-once");
        let script = tmp.path().join("mock-pi.mjs");
        fs::write(&script, MOCK_SESSION_PI).expect("write mock pi");

        let cfg = EnvConfig {
            agent_dir: Some(tmp.path().to_path_buf()),
            max_sessions: 4,
            ..EnvConfig::default()
        };
        let mgr = SessionManager::with_command_override(cfg, Some(node_mock_command(&script)));
        let bus = mgr.event_bus();
        let start_cursor = format!("{}:0", bus.boot_epoch());

        let s_close = mgr
            .start_session(
                "mcp-exit",
                StartSessionRequest {
                    name: Some("close-me".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("start close-me");

        let s_kill = mgr
            .start_session(
                "mcp-exit",
                StartSessionRequest {
                    name: Some("kill-me".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("start kill-me");

        mgr.close_session("mcp-exit", &s_close.session_id, Some(2_000))
            .await
            .expect("close_session");
        mgr.kill_session("mcp-exit", &s_kill.session_id)
            .await
            .expect("kill_session");

        // Allow event pumps to finish observing process exit so any duplicate emission would show.
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Re-closing an already exited session must not emit another event.
        mgr.close_session("mcp-exit", &s_close.session_id, None)
            .await
            .expect("idempotent close_session");

        let polled = bus
            .poll_events(PollEventsRequest {
                name: EVENT_SESSION_EXITED.to_string(),
                cursor: Some(start_cursor),
                ..Default::default()
            })
            .expect("poll session_exited");

        let close_events: Vec<_> = polled
            .events
            .iter()
            .filter(|e| {
                e.data.get("sessionId").and_then(Value::as_str) == Some(s_close.session_id.as_str())
            })
            .collect();
        let kill_events: Vec<_> = polled
            .events
            .iter()
            .filter(|e| {
                e.data.get("sessionId").and_then(Value::as_str) == Some(s_kill.session_id.as_str())
            })
            .collect();

        assert_eq!(
            close_events.len(),
            1,
            "expected exactly 1 pi.session_exited for close_session, got {close_events:?}"
        );
        assert_eq!(
            kill_events.len(),
            1,
            "expected exactly 1 pi.session_exited for kill_session, got {kill_events:?}"
        );
    }

    #[tokio::test]
    async fn args_agent_dir_synchronizes_with_pi_coding_agent_dir_and_survives_respawn() {
        let tmp = TempDir::new("agent-dir-sync");
        let default_dir = tmp.path().join("default-agent");
        let custom_dir = tmp.path().join("custom-agent");
        fs::create_dir_all(&default_dir).expect("mkdir default");
        fs::create_dir_all(&custom_dir).expect("mkdir custom");
        let script = tmp.path().join("mock-pi.mjs");
        fs::write(&script, MOCK_SESSION_PI).expect("write mock pi");

        let cfg = EnvConfig {
            agent_dir: Some(default_dir),
            max_sessions: 4,
            ..EnvConfig::default()
        };
        let mgr = SessionManager::with_command_override(cfg, Some(node_mock_command(&script)));

        let custom_str = custom_dir.to_string_lossy().into_owned();
        let started = mgr
            .start_session(
                "mcp-agent-dir",
                StartSessionRequest {
                    name: Some("custom-agent-worker".to_string()),
                    args: vec!["--agent-dir".to_string(), custom_str.clone()],
                    ..Default::default()
                },
            )
            .await
            .expect("start with --agent-dir in args");

        let check_synced = |resp: &RpcCallOutput| {
            let data = resp
                .data
                .as_ref()
                .and_then(|d| d.get("data"))
                .expect("raw_rpc data");
            let env_dir = data
                .get("piCodingAgentDir")
                .and_then(Value::as_str)
                .expect("PI_CODING_AGENT_DIR");
            assert_eq!(env_dir, custom_str);

            let argv: Vec<&str> = data
                .get("argv")
                .and_then(Value::as_array)
                .expect("argv")
                .iter()
                .filter_map(Value::as_str)
                .collect();
            let flag_positions: Vec<usize> = argv
                .iter()
                .enumerate()
                .filter_map(|(i, tok)| (*tok == "--agent-dir").then_some(i))
                .collect();
            assert_eq!(
                flag_positions.len(),
                1,
                "expected exactly one --agent-dir in argv: {argv:?}"
            );
            assert_eq!(
                argv.get(flag_positions[0] + 1).copied(),
                Some(custom_str.as_str())
            );
        };

        let before = mgr
            .rpc_call(
                "mcp-agent-dir",
                &started.session_id,
                RpcAction::RawRpc {
                    payload: json!({"type": "get_argv"}),
                },
            )
            .await
            .expect("get_argv before update");
        check_synced(&before);

        // Drain + lazy respawn must preserve the exact same synchronized agentDir.
        let (guard, _) = mgr
            .begin_update_drain(Duration::from_secs(5))
            .await
            .expect("drain");
        drop(guard);

        let after = mgr
            .rpc_call(
                "mcp-agent-dir",
                &started.session_id,
                RpcAction::RawRpc {
                    payload: json!({"type": "get_argv"}),
                },
            )
            .await
            .expect("get_argv after lazy respawn");
        assert!(after.resumed_after_update);
        check_synced(&after);

        mgr.shutdown_all().await;
    }
}
