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
    DEFAULT_START_TIMEOUT, ImageInput, PendingUiRequest, PiState, PromptDisposition,
    PromptResponse, RpcClient, RpcError, RpcEvent, RpcSnapshot, RpcSpawnOptions, StreamingBehavior,
    UiResponsePayload,
};
use crate::runtime::{EnvConfig, PiCommand};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::{Future, poll_fn};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::{
    Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, OwnedSemaphorePermit, RwLock, Semaphore,
    broadcast,
};
use tokio::task::JoinSet;

/// Default grace period for `close_session` and `begin_update_drain` (5 s).
pub const DEFAULT_GRACE_MS: u64 = 5_000;
/// Default drain timeout for `begin_update_drain` and waiting on the `updating` gate (10 s).
pub const DEFAULT_DRAIN_TIMEOUT_MS: u64 = 10_000;
/// Default `list_sessions` limit.
pub const DEFAULT_LIST_LIMIT: usize = 50;
/// Fixed retained-session limit, raised to the configured active-process limit when larger.
pub const MAX_RETAINED_SESSIONS: usize = 64;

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
    AliasTargetCollision(String),
    MaxSessionsReached {
        max: usize,
    },
    RetainedSessionsFull {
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
            Self::AliasTargetCollision(name) => write!(
                f,
                "session alias {name:?} conflicts with an existing session ID or reader handle"
            ),
            Self::MaxSessionsReached { max } => write!(
                f,
                "maximum concurrent active Pi sessions reached ({max}); close or kill an existing session first"
            ),
            Self::RetainedSessionsFull { max } => write!(
                f,
                "maximum retained Pi sessions reached ({max}); close an unused suspended session before starting another"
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
    pub dropped_before_cursor: bool,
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
    pub dropped_before_cursor: bool,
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
    events: Arc<ProcessEvents>,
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

struct ProcessEvents {
    receiver: Mutex<broadcast::Receiver<RpcEvent>>,
    signal: Arc<Notify>,
    stopped: AtomicBool,
}

impl ProcessEvents {
    fn new(client: &RpcClient) -> Self {
        Self {
            receiver: Mutex::new(client.subscribe()),
            signal: client.event_signal(),
            stopped: AtomicBool::new(false),
        }
    }
}

struct SessionEntry {
    session_id: String,
    default_handle: String,
    name: Option<String>,
    lifecycle: Mutex<SessionLifecycle>,
    log: Mutex<CursorLog>,
    exit_emitted: AtomicBool,
    respawn_lock: tokio::sync::Mutex<()>,
}

/// Holds update and session lifecycle admission only until a command is enqueued.
struct CommandAdmission<'a> {
    _update_guard: OwnedRwLockReadGuard<()>,
    _session_guard: tokio::sync::MutexGuard<'a, ()>,
    client: Arc<RpcClient>,
    resumed_after_update: bool,
}

impl CommandAdmission<'_> {
    fn dispatch<T>(self, command: impl FnOnce(&RpcClient) -> T) -> T {
        command(&self.client)
    }
}

struct ExitTransition<'a> {
    source: Option<&'a Arc<ProcessEvents>>,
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
        let (session_file, was_draining) = {
            let mut lc = lock(&self.lifecycle);
            if let Some(source) = transition.source
                && !matches!(&*lc, SessionLifecycle::Active(active) if Arc::ptr_eq(&active.events, source))
            {
                return;
            }
            let (session_file, was_draining, skip) = match &*lc {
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
            };
            if skip || self.exit_emitted.swap(true, Ordering::AcqRel) {
                return;
            }
            (session_file, was_draining)
        };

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
        self.summary_and_events().0
    }

    fn summary_and_events(&self) -> (SessionSummary, Option<Arc<ProcessEvents>>) {
        let lc = lock(&self.lifecycle);
        let events = match &*lc {
            SessionLifecycle::Active(active) => Some(Arc::clone(&active.events)),
            _ => None,
        };
        let summary = match &*lc {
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
        };
        (summary, events)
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

    fn check_alias_available(&self, name: &str) -> Result<(), SessionError> {
        if self.sessions.keys().any(|id| {
            name == id
                || name
                    .strip_prefix(id.as_str())
                    .is_some_and(|suffix| suffix.starts_with('.'))
        }) {
            return Err(SessionError::AliasTargetCollision(name.to_string()));
        }
        if let Some(existing_id) = self.aliases.get(name)
            && self
                .sessions
                .get(existing_id)
                .is_some_and(|entry| entry.is_active_or_suspended())
        {
            return Err(SessionError::AliasInUse(name.to_string()));
        }
        Ok(())
    }

    fn session_id_available(&self, candidate: &str, new_alias: Option<&str>) -> bool {
        !self.sessions.contains_key(candidate)
            && !self
                .aliases
                .keys()
                .map(String::as_str)
                .chain(new_alias)
                .any(|alias| {
                    alias == candidate
                        || alias
                            .strip_prefix(candidate)
                            .is_some_and(|suffix| suffix.starts_with('.'))
                })
    }

    fn oldest_exited(&self) -> Option<String> {
        self.order.iter().find_map(|id| {
            let entry = self.sessions.get(id)?;
            matches!(&*lock(&entry.lifecycle), SessionLifecycle::Exited(_)).then(|| id.clone())
        })
    }

    fn make_room_for_new(&mut self, max: usize) -> Result<(), SessionError> {
        while self.sessions.len() >= max {
            let id = self
                .oldest_exited()
                .ok_or(SessionError::RetainedSessionsFull { max })?;
            if let Some(entry) = self.sessions.remove(&id) {
                self.release_alias(&id, entry.name.as_deref());
            }
            self.order.retain(|existing| existing != &id);
        }
        Ok(())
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
                entry.session_id.clone(),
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
                entry.session_id.clone(),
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
    process_slots: Arc<Semaphore>,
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
        let process_slots = Arc::new(Semaphore::new(
            config.max_sessions.min(Semaphore::MAX_PERMITS),
        ));
        Self {
            config,
            command_override,
            registry: Arc::new(Mutex::new(Registry::new())),
            event_bus: Arc::new(EventBus::new()),
            update_gate: Arc::new(UpdateGate::new()),
            process_slots,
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

    /// Release the default cursors belonging to a disconnected MCP client.
    pub fn release_default_reader(&self, mcp_session_id: &str) {
        let reg = lock(&self.registry);
        for entry in reg.sessions.values() {
            lock(&entry.log).release_default_reader(mcp_session_id);
        }
    }

    fn output_snapshot(&self, entry: &SessionEntry) -> SessionSummary {
        capture_output_snapshot(entry, &self.registry, &self.event_bus)
    }

    fn retained_session_limit(&self) -> usize {
        MAX_RETAINED_SESSIONS.max(self.config.max_sessions)
    }

    fn reserve_process_slot(&self) -> Result<OwnedSemaphorePermit, SessionError> {
        Arc::clone(&self.process_slots)
            .try_acquire_owned()
            .map_err(|_| SessionError::MaxSessionsReached {
                max: self.config.max_sessions,
            })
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

        // Check alias and retained-history capacity before reserving a process slot.
        {
            let reg = lock(&self.registry);
            if let Some(name) = &req.name {
                reg.check_alias_available(name)?;
            }
            if reg.sessions.len() >= self.retained_session_limit() && reg.oldest_exited().is_none()
            {
                return Err(SessionError::RetainedSessionsFull {
                    max: self.retained_session_limit(),
                });
            }
        }
        let process_permit = self.reserve_process_slot()?;

        let spawn_opts = RpcSpawnOptions {
            agent_dir: agent_dir.clone(),
            cwd: req.cwd.clone(),
            args: assembled_args.clone(),
            env: req.env.clone(),
            start_timeout,
            ui_timeout: self.config.ui_timeout(),
            command_override: self.command_override.clone(),
        };

        let client = Arc::new(RpcClient::spawn_with_permit(spawn_opts, process_permit).await?);
        let events = Arc::new(ProcessEvents::new(&client));

        // Re-check alias and retained capacity atomically after the handshake. The reserved
        // process permit already covers this in-flight child.
        let insert_res: Result<Arc<SessionEntry>, SessionError> = {
            let mut reg = lock(&self.registry);
            if let Some(name) = &req.name
                && let Err(error) = reg.check_alias_available(name)
            {
                Err(error)
            } else if let Err(err) = reg.make_room_for_new(self.retained_session_limit()) {
                Err(err)
            } else {
                let session_id = generate_unique_session_id(&reg, req.name.as_deref());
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
                        events: Arc::clone(&events),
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
            events,
        );

        // RPC methods enqueue synchronously. Admit the initial prompt before releasing the
        // spawn gate, then let updates proceed while its response/turn is awaited.
        let prompt_call = req.prompt.as_ref().map(|message| {
            let wait = req.wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
            let deadline = tokio::time::Instant::now() + Duration::from_millis(wait);
            (deadline, client.prompt(message, &req.images, None))
        });
        drop(spawn_guard);

        let mut output = None;
        let mut truncated = false;
        let mut dropped_before_cursor = false;
        let mut disposition = None;
        let mut output_summary = None;

        if let Some((deadline, prompt_call)) = prompt_call {
            let reader_key = ReaderKey::Default {
                mcp_session: mcp_session_id.to_string(),
            };
            disposition = wait_for_prompt_response(&client, prompt_call, deadline, true)
                .await?
                .map(|response| response.disposition);

            let read_opts = ReadOptions {
                from_start: false,
                max_bytes: req.max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                truncate: req.truncate,
                include_thinking: req.include_thinking,
            };
            output_summary = Some(self.output_snapshot(&entry));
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
            dropped_before_cursor = peeked.dropped_before_cursor;
        }

        let summary = output_summary.unwrap_or_else(|| entry.summary());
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
            dropped_before_cursor,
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

        // Serialize closing with updates and the entire lazy-spawn/install window.
        let _update_guard = self
            .update_gate
            .read_with_timeout(self.drain_wait_timeout)
            .await?;
        let _session_guard = entry.respawn_lock.lock().await;
        self.require_registered(&entry)?;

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
                        dropped_before_cursor: false,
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
                        dropped_before_cursor: peeked.dropped_before_cursor,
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

        self.output_snapshot(&entry);
        entry.mark_exited_and_emit_once(
            &self.registry,
            &self.event_bus,
            ExitTransition {
                source: None,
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
            dropped_before_cursor: peeked.dropped_before_cursor,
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
                let summary = self.output_snapshot(&entry);
                let peeked = peek_and_commit(&entry, &reader_key, opts);
                return Ok(build_rpc_output(summary, handle, false, peeked, None));
            }
        }

        let admission = self.admit_rpc(&entry).await?;
        let client = Arc::clone(&admission.client);
        let mut resumed_after_update = admission.resumed_after_update;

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
                // Keep the new-turn boundary local until a response is ready to deliver.
                // Rejection or cancellation must preserve the reader's prior unseen output.
                let boundary = if matches!(reader_key, ReaderKey::Default { .. }) {
                    self.output_snapshot(&entry);
                    Some(lock(&entry.log).latest_seq())
                } else {
                    None
                };
                let wait = wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
                let deadline = tokio::time::Instant::now() + Duration::from_millis(wait);
                let command = admission
                    .dispatch(|client| client.prompt(&message, &images, streaming_behavior));
                let response = wait_for_prompt_response(&client, command, deadline, true).await?;

                let opts = ReadOptions {
                    from_start: false,
                    max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                    truncate,
                    include_thinking,
                };
                let summary = self.output_snapshot(&entry);
                let peeked = peek_and_commit_from_seq(&entry, &reader_key, opts, boundary);
                let data = response
                    .map(|response| json!({ "disposition": response.disposition.as_str() }));
                Ok(build_rpc_output(
                    summary,
                    handle,
                    resumed_after_update,
                    peeked,
                    data,
                ))
            }
            RpcAction::Steer { message, images } => {
                let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_WAIT_MS);
                let command = admission.dispatch(|client| client.steer(&message, &images));
                let response = wait_for_prompt_response(&client, command, deadline, false).await?;
                let (text, data) = match response {
                    Some(response) => (
                        format!("steer {}", response.disposition.as_str()),
                        Some(response.raw),
                    ),
                    None => (
                        "steer submitted; awaiting Pi acknowledgement".to_string(),
                        None,
                    ),
                };
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    text,
                    false,
                    data,
                ))
            }
            RpcAction::FollowUp { message, images } => {
                let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_WAIT_MS);
                let command = admission.dispatch(|client| client.follow_up(&message, &images));
                let response = wait_for_prompt_response(&client, command, deadline, false).await?;
                let (text, data) = match response {
                    Some(response) => (
                        format!("follow_up {}", response.disposition.as_str()),
                        Some(response.raw),
                    ),
                    None => (
                        "follow_up submitted; awaiting Pi acknowledgement".to_string(),
                        None,
                    ),
                };
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    text,
                    false,
                    data,
                ))
            }
            RpcAction::Abort => {
                admission.dispatch(RpcClient::abort).await?;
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
                let cleared = admission.dispatch(RpcClient::clear_queue).await?;
                let data = json!({
                    "steering": cleared.steering,
                    "followUp": cleared.follow_up,
                    "totalDiscarded": cleared.total_discarded(),
                });
                let raw = format!(
                    "cleared {} queued message(s)\n{}",
                    cleared.total_discarded(),
                    serde_json::to_string_pretty(&data).unwrap_or_default()
                );
                let (text, truncated) =
                    truncate_utf8(&raw, DEFAULT_MAX_BYTES, TruncateMode::HeadTail);
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    text,
                    truncated,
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
                drop(admission);
                let wait = wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
                if wait > 0 {
                    let snap = client.snapshot();
                    if !snap.is_idle() && snap.pending_ui.is_empty() && !snap.exited {
                        wait_for_turn_or_ui(&client, Duration::from_millis(wait)).await;
                    }
                }
                let opts = ReadOptions {
                    from_start,
                    max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                    truncate,
                    include_thinking,
                };
                let summary = self.output_snapshot(&entry);
                let peeked = peek_and_commit(&entry, &reader_key, opts);
                Ok(build_rpc_output(
                    summary,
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
                admission.dispatch(|client| client.ui_respond(&ui_request_id, payload))?;

                if let Some(wait) = wait_ms.filter(|&ms| ms > 0) {
                    let clamped = wait.min(MAX_WAIT_MS);
                    wait_for_turn_or_ui(&client, Duration::from_millis(clamped)).await;
                    let opts = ReadOptions {
                        from_start: false,
                        max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                        truncate,
                        include_thinking,
                    };
                    let summary = self.output_snapshot(&entry);
                    let peeked = peek_and_commit(&entry, &reader_key, opts);
                    return Ok(build_rpc_output(
                        summary,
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
                let st = admission.dispatch(RpcClient::get_state).await?;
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
                let val = admission.dispatch(RpcClient::get_messages).await?;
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
                let model_val = admission
                    .dispatch(|client| client.set_model(&provider, &model_id))
                    .await?;
                if let Some(level) = &thinking_level {
                    let next = self.admit_rpc(&entry).await?;
                    resumed_after_update |= next.resumed_after_update;
                    next.dispatch(|client| client.set_thinking_level(level))
                        .await?;
                }
                Ok(build_non_streaming_output(
                    &entry,
                    handle,
                    resumed_after_update,
                    format!("model set to {provider}/{model_id}"),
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

                let command =
                    admission.dispatch(|client| client.compact(custom_instructions.as_deref()));
                let completed_data =
                    wait_for_command("compact", command, Duration::from_millis(wait)).await?;
                let opts = ReadOptions {
                    from_start: false,
                    max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                    truncate,
                    include_thinking,
                };
                let summary = self.output_snapshot(&entry);
                let peeked = peek_and_commit(&entry, &reader_key, opts);
                Ok(build_rpc_output(
                    summary,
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

                let command =
                    admission.dispatch(|client| client.bash(&command, exclude_from_context));
                let completed_data =
                    wait_for_command("bash", command, Duration::from_millis(wait)).await?;
                let opts = ReadOptions {
                    from_start: false,
                    max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
                    truncate,
                    include_thinking,
                };
                let summary = self.output_snapshot(&entry);
                let peeked = peek_and_commit(&entry, &reader_key, opts);
                Ok(build_rpc_output(
                    summary,
                    handle,
                    resumed_after_update,
                    peeked,
                    completed_data,
                ))
            }
            RpcAction::AbortBash => {
                admission.dispatch(RpcClient::abort_bash).await?;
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
                let refresh_state = matches!(
                    payload.get("type").and_then(Value::as_str),
                    Some("new_session" | "switch_session" | "fork" | "clone")
                );
                let resp = admission.dispatch(|client| client.raw_rpc(payload)).await?;
                let cancelled = resp
                    .data
                    .as_ref()
                    .and_then(|data| data.get("cancelled"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if refresh_state
                    && resp.success
                    && !cancelled
                    && let Ok(next) = self.admit_rpc(&entry).await
                {
                    resumed_after_update |= next.resumed_after_update;
                    let _ = tokio::time::timeout(
                        Duration::from_secs(2),
                        next.dispatch(RpcClient::get_state),
                    )
                    .await;
                }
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

            // Observe the terminal RPC snapshot and flush its entire ready batch before
            // handing this entry to the next process generation.
            self.output_snapshot(&entry);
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
                        source: None,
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
                capture_output_snapshot(&entry, &registry, &event_bus);
                entry.mark_exited_and_emit_once(
                    &registry,
                    &event_bus,
                    ExitTransition {
                        source: None,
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

    fn require_registered(&self, entry: &Arc<SessionEntry>) -> Result<(), SessionError> {
        let reg = lock(&self.registry);
        if reg
            .sessions
            .get(&entry.session_id)
            .is_some_and(|current| Arc::ptr_eq(current, entry))
        {
            Ok(())
        } else {
            Err(SessionError::NotFound(entry.session_id.clone()))
        }
    }

    async fn admit_rpc<'a>(
        &self,
        entry: &'a Arc<SessionEntry>,
    ) -> Result<CommandAdmission<'a>, SessionError> {
        let update_guard = self
            .update_gate
            .read_with_timeout(self.drain_wait_timeout)
            .await?;
        let session_guard = entry.respawn_lock.lock().await;
        self.require_registered(entry)?;
        let (client, resumed_after_update) = self.ensure_active_client(entry).await?;
        Ok(CommandAdmission {
            _update_guard: update_guard,
            _session_guard: session_guard,
            client,
            resumed_after_update,
        })
    }

    // The caller holds update_gate -> respawn_lock through this method and dispatch.
    async fn ensure_active_client(
        &self,
        entry: &Arc<SessionEntry>,
    ) -> Result<(Arc<RpcClient>, bool), SessionError> {
        let suspended = {
            let lc = lock(&entry.lifecycle);
            match &*lc {
                SessionLifecycle::Active(active) => {
                    if active.draining {
                        return Err(SessionError::InvalidAction(format!(
                            "session {} is closing",
                            entry.session_id
                        )));
                    }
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
        let process_permit = self.reserve_process_slot()?;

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

        let client = Arc::new(RpcClient::spawn_with_permit(spawn_opts, process_permit).await?);
        let events = Arc::new(ProcessEvents::new(&client));

        {
            let mut lc = lock(&entry.lifecycle);
            entry.exit_emitted.store(false, Ordering::Release);
            *lc = SessionLifecycle::Active(ActiveSession {
                client: Arc::clone(&client),
                events: Arc::clone(&events),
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
            events,
        );

        Ok((client, true))
    }
}

async fn wait_for_prompt_response(
    client: &RpcClient,
    command: impl Future<Output = Result<PromptResponse, RpcError>>,
    deadline: tokio::time::Instant,
    wait_for_turn: bool,
) -> Result<Option<PromptResponse>, SessionError> {
    let mut command = Box::pin(command);
    let response = loop {
        let notified = client.state_notified();
        // Even waitMs=0 observes immediate admission errors or an already-arrived ACK.
        if let Poll::Ready(result) = poll_fn(|cx| Poll::Ready(command.as_mut().poll(cx))).await {
            break result?;
        }
        let snapshot = client.snapshot();
        if !snapshot.pending_ui.is_empty()
            || snapshot.exited
            || tokio::time::Instant::now() >= deadline
        {
            // RPC retains admitted work and reports a later rejection through PromptFailed.
            return Ok(None);
        }
        tokio::select! {
            biased;
            result = command.as_mut() => break result?,
            _ = notified => {}
            _ = tokio::time::sleep_until(deadline) => return Ok(None),
        }
    };
    if wait_for_turn && response.disposition != PromptDisposition::Handled {
        wait_for_turn_or_ui_until(client, deadline).await;
    }
    Ok(Some(response))
}

async fn wait_for_command(
    operation: &'static str,
    command: impl Future<Output = Result<Value, RpcError>> + Send + 'static,
    wait: Duration,
) -> Result<Option<Value>, SessionError> {
    let mut command = Box::pin(command);
    // Poll once even for waitMs=0 so synchronous admission errors are returned immediately.
    if let Poll::Ready(result) = poll_fn(|cx| Poll::Ready(command.as_mut().poll(cx))).await {
        return result.map(Some).map_err(SessionError::Rpc);
    }
    let mut task = tokio::spawn(command);
    if wait.is_zero() {
        return Ok(None);
    }
    match tokio::time::timeout(wait, &mut task).await {
        Ok(Ok(result)) => result.map(Some).map_err(SessionError::Rpc),
        Ok(Err(err)) => Err(SessionError::InvalidAction(format!(
            "{operation} task failed: {err}"
        ))),
        // Dropping a JoinHandle leaves the admitted operation running for poll/abort.
        Err(_) => Ok(None),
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
    events: Arc<ProcessEvents>,
) {
    let entry = Arc::downgrade(&entry);
    let registry = Arc::downgrade(&registry);
    tokio::spawn(async move {
        loop {
            // A signal alone does not keep RpcClient alive. The receiver lock is held only
            // while applying a bounded ready batch, never while waiting for more events.
            let notified = events.signal.notified();
            let more = {
                let (Some(entry), Some(registry)) = (entry.upgrade(), registry.upgrade()) else {
                    return;
                };
                flush_events(&entry, &registry, &event_bus, &events)
            };
            if events.stopped.load(Ordering::Acquire) {
                return;
            }
            if more {
                tokio::task::yield_now().await;
            } else {
                notified.await;
            }
        }
    });
}

// The caller takes the RPC snapshot before flushing. Since RPC changes state and
// publishes the associated events under the same lock, this ready batch includes
// every event that precedes that snapshot. Newer events can wait for the next batch.
fn flush_events(
    entry: &SessionEntry,
    registry: &Mutex<Registry>,
    event_bus: &EventBus,
    events: &Arc<ProcessEvents>,
) -> bool {
    if events.stopped.load(Ordering::Acquire) {
        return false;
    }
    let mut receiver = lock(&events.receiver);
    {
        let lc = lock(&entry.lifecycle);
        if !matches!(&*lc, SessionLifecycle::Active(active) if Arc::ptr_eq(&active.events, events))
        {
            events.stopped.store(true, Ordering::Release);
            return false;
        }
    }
    let mut remaining = receiver.len();
    while remaining > 0 {
        match receiver.try_recv() {
            Ok(event) => {
                remaining -= 1;
                apply_event(entry, registry, event_bus, events, event);
                if events.stopped.load(Ordering::Acquire) {
                    return false;
                }
            }
            Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                let lc = lock(&entry.lifecycle);
                if !matches!(&*lc, SessionLifecycle::Active(active) if Arc::ptr_eq(&active.events, events))
                {
                    events.stopped.store(true, Ordering::Release);
                    return false;
                }
                lock(&entry.log).push_gap(skipped);
                remaining =
                    remaining.saturating_sub(usize::try_from(skipped).unwrap_or(usize::MAX));
            }
            Err(broadcast::error::TryRecvError::Empty) => break,
            Err(broadcast::error::TryRecvError::Closed) => {
                events.stopped.store(true, Ordering::Release);
                return false;
            }
        }
    }
    !receiver.is_empty()
}

fn apply_event(
    entry: &SessionEntry,
    registry: &Mutex<Registry>,
    event_bus: &EventBus,
    events: &Arc<ProcessEvents>,
    event: RpcEvent,
) {
    // Check the source and apply each event under the same lifecycle lock. A delayed
    // old process can never update the resumed process's log, notices, or exit flags.
    let lc = lock(&entry.lifecycle);
    if !matches!(&*lc, SessionLifecycle::Active(active) if Arc::ptr_eq(&active.events, events)) {
        events.stopped.store(true, Ordering::Release);
        return;
    }
    match event {
        RpcEvent::SessionEvent(val) => {
            lock(&entry.log).push_session_event(&val);
        }
        RpcEvent::UiNotice(notice) => {
            lock(&entry.log).push_ui_notice(&notice);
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
        }
        RpcEvent::UiResolved { .. } | RpcEvent::StateUpdated(_) => {}
        RpcEvent::PromptFailed { command, error } => {
            lock(&entry.log).push_prompt_failed(&command, &error);
            event_bus.publish_error(SessionErrorEvent {
                session_id: entry.session_id.clone(),
                name: entry.name.clone(),
                kind: format!("{command}_error"),
                message: error,
            });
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
        }
        RpcEvent::CompactionCompleted {
            success,
            data,
            error,
            ..
        } => {
            lock(&entry.log).push_compaction_completed(success, data.as_ref(), error.as_deref());
            if let Some(message) = error {
                event_bus.publish_error(SessionErrorEvent {
                    session_id: entry.session_id.clone(),
                    name: entry.name.clone(),
                    kind: "compaction_error".to_string(),
                    message,
                });
            }
        }
        RpcEvent::BashCompleted {
            success,
            data,
            error,
            ..
        } => {
            lock(&entry.log).push_bash_completed(success, data.as_ref(), error.as_deref());
            if let Some(message) = error {
                event_bus.publish_error(SessionErrorEvent {
                    session_id: entry.session_id.clone(),
                    name: entry.name.clone(),
                    kind: "bash_error".to_string(),
                    message,
                });
            }
        }
        RpcEvent::Exited {
            exit_code,
            signal,
            diagnostics,
        } => {
            drop(lc);
            entry.mark_exited_and_emit_once(
                registry,
                event_bus,
                ExitTransition {
                    source: Some(events),
                    latest_state: None,
                    exit_code,
                    signal,
                    reason: "process_exited",
                    unexpected_diagnostics: Some(&diagnostics),
                },
            );
            events.stopped.store(true, Ordering::Release);
        }
    }
}

async fn wait_for_turn_or_ui(client: &RpcClient, timeout: Duration) {
    wait_for_turn_or_ui_until(client, tokio::time::Instant::now() + timeout).await;
}

async fn wait_for_turn_or_ui_until(client: &RpcClient, deadline: tokio::time::Instant) {
    loop {
        let notified = client.state_notified();
        let snap = client.snapshot();
        if snap.is_idle() || snap.exited || !snap.pending_ui.is_empty() {
            return;
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            return;
        }
    }
}

fn capture_output_snapshot(
    entry: &SessionEntry,
    registry: &Mutex<Registry>,
    event_bus: &EventBus,
) -> SessionSummary {
    let (summary, events) = entry.summary_and_events();
    if let Some(events) = events {
        flush_events(entry, registry, event_bus, &events);
    }
    summary
}

fn peek_and_commit(entry: &SessionEntry, reader: &ReaderKey, opts: ReadOptions) -> PeekedSlice {
    peek_and_commit_from_seq(entry, reader, opts, None)
}

fn peek_and_commit_from_seq(
    entry: &SessionEntry,
    reader: &ReaderKey,
    opts: ReadOptions,
    boundary: Option<u64>,
) -> PeekedSlice {
    let mut log = lock(&entry.log);
    let slice = log.peek_slice_from_seq(reader, opts, boundary.unwrap_or(0));
    log.commit_cursor(reader.clone(), slice.next_seq);
    slice
}

fn build_rpc_call_output(
    summary: SessionSummary,
    handle: String,
    resumed_after_update: bool,
    text: String,
    truncated: bool,
    dropped_before_cursor: bool,
    data: Option<Value>,
) -> RpcCallOutput {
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
    summary: SessionSummary,
    handle: String,
    resumed_after_update: bool,
    peeked: PeekedSlice,
    data: Option<Value>,
) -> RpcCallOutput {
    build_rpc_call_output(
        summary,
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
        entry.summary(),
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

fn generate_unique_session_id(reg: &Registry, new_alias: Option<&str>) -> String {
    for _ in 0..16 {
        let mut bytes = [0u8; 3];
        if getrandom::fill(&mut bytes).is_err() {
            break;
        }
        let candidate = format!("pi-{:02x}{:02x}{:02x}", bytes[0], bytes[1], bytes[2]);
        if reg.session_id_available(&candidate, new_alias) {
            return candidate;
        }
    }
    fallback_session_id(reg, new_alias)
}

fn fallback_session_id(reg: &Registry, new_alias: Option<&str>) -> String {
    let mut sequence = 1_u64;
    loop {
        let candidate = format!("pi-{sequence}");
        if reg.session_id_available(&candidate, new_alias) {
            return candidate;
        }
        sequence += 1;
    }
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

    async fn is_pending<F: Future>(mut future: std::pin::Pin<&mut F>) -> bool {
        matches!(
            poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await,
            Poll::Pending
        )
    }

    fn poll_action(wait_ms: u64) -> RpcAction {
        RpcAction::Poll {
            wait_ms: Some(wait_ms),
            from_start: false,
            max_bytes: None,
            truncate: TruncateMode::HeadTail,
            include_thinking: false,
        }
    }

    fn test_manager(tmp: &TempDir, script: &str, max_sessions: usize) -> SessionManager {
        let path = tmp.path().join("mock-pi.mjs");
        fs::write(&path, script).expect("write mock");
        SessionManager::with_command_override(
            EnvConfig {
                agent_dir: Some(tmp.path().to_path_buf()),
                max_sessions,
                ..EnvConfig::default()
            },
            Some(node_mock_command(&path)),
        )
    }

    #[tokio::test]
    async fn close_and_kill_serialize_with_an_in_flight_resume() {
        for kill in [false, true] {
            let tmp = TempDir::new("close-resume");
            let mgr = test_manager(&tmp, MOCK_DELAYED_AND_STREAMING_PI, 1);
            let started = mgr
                .start_session("owner", StartSessionRequest::default())
                .await
                .expect("start");
            let (gate, _) = mgr
                .begin_update_drain(Duration::from_secs(2))
                .await
                .expect("suspend");
            drop(gate);

            let entry = lock(&mgr.registry).sessions[&started.session_id].clone();
            let mut resume =
                Box::pin(mgr.rpc_call("owner", &started.session_id, RpcAction::GetState));
            assert!(
                is_pending(resume.as_mut()).await,
                "resume enters its handshake"
            );
            assert_eq!(mgr.process_slots.available_permits(), 0);

            let mode = if kill {
                TerminateMode::Kill
            } else {
                TerminateMode::Close {
                    grace: Duration::from_secs(2),
                }
            };
            let mut close = Box::pin(mgr.terminate_session("owner", &started.session_id, mode));
            assert!(
                is_pending(close.as_mut()).await,
                "close waits for resume ownership"
            );
            let (_, closed) = tokio::join!(resume, close);
            assert_eq!(
                closed.expect("close after resume").state,
                SessionState::Exited
            );
            assert!(matches!(
                &*lock(&entry.lifecycle),
                SessionLifecycle::Exited(_)
            ));
            assert!(
                mgr.list_sessions(SessionStateFilter::Active, None)
                    .is_empty()
            );
            assert_eq!(mgr.process_slots.available_permits(), 1);
        }
    }

    #[tokio::test]
    async fn process_slots_cover_parallel_resume_and_start_handshakes() {
        let tmp = TempDir::new("process-slots");
        let mgr = test_manager(&tmp, MOCK_DELAYED_AND_STREAMING_PI, 2);
        let first = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("first");
        let second = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("second");
        let (gate, _) = mgr
            .begin_update_drain(Duration::from_secs(2))
            .await
            .expect("suspend");
        drop(gate);
        assert_eq!(mgr.process_slots.available_permits(), 2);

        let mut starting = Box::pin(mgr.start_session("owner", StartSessionRequest::default()));
        assert!(is_pending(starting.as_mut()).await);
        assert_eq!(mgr.process_slots.available_permits(), 1);
        let mut resuming = Box::pin(mgr.rpc_call("owner", &first.session_id, RpcAction::GetState));
        assert!(is_pending(resuming.as_mut()).await);
        assert_eq!(mgr.process_slots.available_permits(), 0);
        assert!(matches!(
            mgr.rpc_call("owner", &second.session_id, RpcAction::GetState)
                .await,
            Err(SessionError::MaxSessionsReached { max: 2 })
        ));
        let (started, resumed) = tokio::join!(starting, resuming);
        assert!(started.is_ok());
        assert!(resumed.expect("resume winner").resumed_after_update);
        assert_eq!(mgr.list_sessions(SessionStateFilter::Active, None).len(), 2);
        assert_eq!(
            mgr.list_sessions(SessionStateFilter::Suspended, None).len(),
            1
        );
        mgr.shutdown_all().await;
        assert_eq!(mgr.process_slots.available_permits(), 2);
    }

    #[tokio::test]
    async fn dispatch_admission_precedes_update_without_holding_long_waits() {
        let tmp = TempDir::new("dispatch-gate");
        let mgr = test_manager(&tmp, MOCK_DELAYED_AND_STREAMING_PI, 1);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        let entry = lock(&mgr.registry).sessions[&started.session_id].clone();

        let admission = mgr.admit_rpc(&entry).await.expect("admit command");
        let mut update = Box::pin(mgr.begin_update_drain(Duration::from_secs(2)));
        assert!(
            is_pending(update.as_mut()).await,
            "update cannot cross dispatch admission"
        );
        let command = admission.dispatch(|client| client.prompt("slow-chunks", &[], None));
        let (response, drained) = tokio::time::timeout(Duration::from_secs(4), async {
            tokio::join!(command, update)
        })
        .await
        .expect("command and drain complete without holding the gate across response wait");
        assert!(response.is_ok(), "admitted prompt precedes drain controls");
        let (gate, report) = drained.expect("drain");
        assert_eq!(report.suspended.len(), 1);
        drop(gate);

        let mut long_prompt = Box::pin(mgr.rpc_call(
            "owner",
            &started.session_id,
            RpcAction::Prompt {
                message: "slow-chunks".to_string(),
                images: Vec::new(),
                streaming_behavior: None,
                wait_ms: Some(MAX_WAIT_MS),
                max_bytes: None,
                truncate: TruncateMode::HeadTail,
                include_thinking: false,
            },
        ));
        assert!(is_pending(long_prompt.as_mut()).await);
        let (result, drained) = tokio::time::timeout(Duration::from_secs(4), async {
            tokio::join!(long_prompt, mgr.begin_update_drain(Duration::from_secs(2)))
        })
        .await
        .expect("update is not held behind the long prompt wait");
        assert!(result.is_ok());
        let (gate, _) = drained.expect("second drain");
        drop(gate);
        mgr.close_session("owner", &started.session_id, None)
            .await
            .expect("close suspended");
    }

    #[tokio::test]
    async fn alias_results_continue_the_same_default_reader() {
        let tmp = TempDir::new("default-handle");
        let mgr = test_manager(&tmp, MOCK_SESSION_PI, 1);
        let started = mgr
            .start_session(
                "owner",
                StartSessionRequest {
                    name: Some("worker".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("start");
        let reply = mgr
            .rpc_call(
                "owner",
                "worker",
                RpcAction::Prompt {
                    message: "one reply".to_string(),
                    images: Vec::new(),
                    streaming_behavior: None,
                    wait_ms: Some(5_000),
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("prompt by alias");
        assert_eq!(reply.handle, started.session_id);
        assert_eq!(reply.text, "reply:one reply");
        assert!(
            mgr.rpc_call("owner", &reply.handle, poll_action(0))
                .await
                .expect("continue")
                .text
                .is_empty()
        );
        assert_eq!(
            mgr.rpc_call("other", &reply.handle, poll_action(0))
                .await
                .expect("other default")
                .text,
            "reply:one reply"
        );
        assert_eq!(
            mgr.rpc_call("owner", &started.handle, poll_action(0))
                .await
                .expect("explicit reader")
                .text,
            "reply:one reply"
        );
        mgr.shutdown_all().await;
    }

    fn retained_entry(id: String, suspended: bool) -> Arc<SessionEntry> {
        let state = PiState {
            session_file: Some(format!("{id}.jsonl")),
            ..PiState::default()
        };
        let lifecycle = if suspended {
            SessionLifecycle::Suspended(SuspendedSession {
                cwd: None,
                session_file: format!("{id}.jsonl"),
                sanitized_args: Vec::new(),
                env: BTreeMap::new(),
                agent_dir: PathBuf::from("."),
                approve: None,
                last_pi_state: state,
            })
        } else {
            SessionLifecycle::Exited(ExitedSession {
                cwd: None,
                last_pi_state: state,
                exit_code: Some(0),
                exit_signal: None,
            })
        };
        Arc::new(SessionEntry {
            default_handle: format!("{id}.r1"),
            session_id: id,
            name: None,
            lifecycle: Mutex::new(lifecycle),
            log: Mutex::new(CursorLog::default()),

            exit_emitted: AtomicBool::new(!suspended),
            respawn_lock: tokio::sync::Mutex::new(()),
        })
    }

    #[tokio::test]
    async fn retained_history_evicts_old_exits_and_preserves_suspended_sessions() {
        let mgr = SessionManager::new(EnvConfig::default());
        let cap = mgr.retained_session_limit();
        let old = {
            let mut reg = lock(&mgr.registry);
            let entry = retained_entry("history-0".to_string(), false);
            let old = Arc::downgrade(&entry);
            reg.order.push(entry.session_id.clone());
            reg.sessions.insert(entry.session_id.clone(), entry);
            for index in 1..(cap + 8) {
                reg.make_room_for_new(cap).expect("evict exited history");
                let entry = retained_entry(format!("history-{index}"), false);
                reg.order.push(entry.session_id.clone());
                reg.sessions.insert(entry.session_id.clone(), entry);
                assert!(reg.sessions.len() <= cap);
                assert_eq!(reg.order.len(), reg.sessions.len());
            }
            assert_eq!(reg.order.first().map(String::as_str), Some("history-8"));
            old
        };
        assert!(
            old.upgrade().is_none(),
            "eviction releases the retained log owner"
        );

        {
            let mut reg = lock(&mgr.registry);
            reg.sessions.clear();
            reg.order.clear();
            for index in 0..cap {
                let entry = retained_entry(format!("suspended-{index}"), true);
                reg.order.push(entry.session_id.clone());
                reg.sessions.insert(entry.session_id.clone(), entry);
            }
        }
        let err = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect_err("full history");
        assert!(matches!(err, SessionError::RetainedSessionsFull { max } if max == cap));
        assert_eq!(
            mgr.list_sessions(SessionStateFilter::Suspended, Some(cap))
                .len(),
            cap
        );
        mgr.close_session("owner", "suspended-0", None)
            .await
            .expect("free one suspended slot");
        assert_eq!(lock(&mgr.registry).sessions.len(), cap - 1);
    }

    fn preflight_mock() -> String {
        MOCK_SESSION_PI.replace(
            "const decoder = new StringDecoder(\"utf8\");",
            "let pendingPreflight = null;\nconst decoder = new StringDecoder(\"utf8\");",
        ).replace(
            "    case \"prompt\": {",
            r#"    case "steer":
    case "follow_up":
    case "prompt": {
      if (cmd.message === "ask") {
        pendingPreflight = cmd;
        send({ type: "extension_ui_request", id: "preflight-confirm", method: "confirm", title: "Continue?", message: "Waiting before the prompt ACK" });
        return;
      }
      if (cmd.message === "pending-ack") {
        pendingPreflight = cmd;
        return;
      }
      if (cmd.message === "reject-later") {
        setTimeout(() => send({ id: cmd.id, type: "response", command: cmd.type, success: false, error: "preflight rejected" }), 40);
        return;
      }
      if (state.isStreaming && !cmd.streamingBehavior) {
        send({ id: cmd.id, type: "response", command: cmd.type, success: false, error: "streamingBehavior is required while streaming" });
        return;
      }
      if (cmd.message === "hold") {
        state.isStreaming = true;
        send({ id: cmd.id, type: "response", command: cmd.type, success: true, data: { disposition: "started" } });
        send({ type: "agent_start" });
        send({ type: "message_update", assistantMessageEvent: { type: "text_delta", delta: "prior unread output" } });
        return;
      }"#,
        ).replace(
            "    case \"get_argv\":",
            r#"    case "extension_ui_response":
    case "release_prompt": {
      const pending = pendingPreflight;
      pendingPreflight = null;
      if (pending) {
        send({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "preflight completed" }], stopReason: "stop" } });
        send({ id: pending.id, type: "response", command: pending.type, success: true, data: { disposition: "handled" } });
      }
      if (cmd.type === "release_prompt") send({ id: cmd.id, type: "response", command: cmd.type, success: true, data: {} });
      return;
    }
    case "get_argv":"#,
        )
    }

    fn prompt_action(message: &str, wait_ms: u64) -> RpcAction {
        RpcAction::Prompt {
            message: message.to_string(),
            images: Vec::new(),
            streaming_behavior: None,
            wait_ms: Some(wait_ms),
            max_bytes: None,
            truncate: TruncateMode::HeadTail,
            include_thinking: false,
        }
    }

    fn confirm_preflight() -> RpcAction {
        RpcAction::UiRespond {
            ui_request_id: "preflight-confirm".to_string(),
            payload: UiResponsePayload::Confirmed(true),
            wait_ms: Some(3_000),
            max_bytes: None,
            truncate: TruncateMode::HeadTail,
            include_thinking: false,
        }
    }

    #[tokio::test]
    async fn preflight_ui_is_deliverable_before_prompt_and_queue_command_acknowledgements() {
        let tmp = TempDir::new("preflight-ui");
        let mgr = test_manager(&tmp, &preflight_mock(), 1);
        let started = tokio::time::timeout(
            Duration::from_secs(3),
            mgr.start_session(
                "owner",
                StartSessionRequest {
                    prompt: Some("ask".to_string()),
                    wait_ms: Some(10_000),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("start returns the preflight dialog before its ACK")
        .expect("start");
        assert_eq!(started.state, SessionState::WaitingUi);
        assert_eq!(started.pending_ui.len(), 1);
        assert!(started.disposition.is_none());
        let completed = mgr
            .rpc_call("owner", &started.session_id, confirm_preflight())
            .await
            .expect("answer start preflight");
        assert_eq!(completed.state, SessionState::Idle);
        assert!(completed.text.contains("preflight completed"));

        for action in [
            prompt_action("ask", 10_000),
            RpcAction::Steer {
                message: "ask".to_string(),
                images: Vec::new(),
            },
            RpcAction::FollowUp {
                message: "ask".to_string(),
                images: Vec::new(),
            },
        ] {
            let waiting = tokio::time::timeout(
                Duration::from_secs(3),
                mgr.rpc_call("owner", &started.session_id, action),
            )
            .await
            .expect("preflight UI is returned before ACK")
            .expect("waiting UI");
            assert_eq!(waiting.state, SessionState::WaitingUi);
            assert_eq!(waiting.pending_ui.len(), 1);
            let completed = mgr
                .rpc_call("owner", &started.session_id, confirm_preflight())
                .await
                .expect("answer preflight");
            assert_eq!(completed.state, SessionState::Idle);
        }
        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn a_rejection_after_zero_wait_is_retained_for_poll() {
        let tmp = TempDir::new("late-prompt-rejection");
        let mgr = test_manager(&tmp, &preflight_mock(), 1);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        let submitted = mgr
            .rpc_call(
                "owner",
                &started.session_id,
                prompt_action("reject-later", 0),
            )
            .await
            .expect("submit without waiting for ACK");
        assert_eq!(submitted.state, SessionState::Running);
        assert!(submitted.data.is_none());
        let rejected = mgr
            .rpc_call("owner", &started.session_id, poll_action(3_000))
            .await
            .expect("poll late rejection");
        assert_eq!(rejected.state, SessionState::Idle);
        assert!(rejected.text.contains("[prompt error] preflight rejected"));
        assert!(
            mgr.rpc_call("owner", &started.session_id, poll_action(0))
                .await
                .expect("no replay")
                .text
                .is_empty()
        );
        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn rejected_and_cancelled_prompts_preserve_prior_unread_output() {
        let tmp = TempDir::new("prompt-reader-admission");
        let mgr = test_manager(&tmp, &preflight_mock(), 1);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        let (entry, client, _) = delay_event_pump(&mgr, &started.session_id);
        client
            .prompt("hold", &[], None)
            .await
            .expect("streaming turn");
        client
            .get_state()
            .await
            .expect("preceding event records reached RPC");
        let rejected = mgr
            .rpc_call("owner", &started.session_id, prompt_action("next", 3_000))
            .await
            .expect_err("Pi rejects prompt without streamingBehavior");
        assert!(rejected.to_string().contains("streamingBehavior"));
        let retained = mgr
            .rpc_call("owner", &started.session_id, poll_action(0))
            .await
            .expect("prior output still unread");
        assert!(retained.text.contains("prior unread output"));
        mgr.shutdown_all().await;
        drop(entry);
        drop(client);

        let tmp = TempDir::new("cancelled-prompt-reader");
        let mgr = test_manager(&tmp, &preflight_mock(), 1);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        let (_, client, _) = delay_event_pump(&mgr, &started.session_id);
        client
            .prompt("previous", &[], None)
            .await
            .expect("old prompt");
        wait_for_turn_or_ui(&client, Duration::from_secs(3)).await;
        let mut cancelled = Box::pin(mgr.rpc_call(
            "owner",
            &started.session_id,
            prompt_action("pending-ack", 10_000),
        ));
        assert!(is_pending(cancelled.as_mut()).await);
        drop(cancelled);
        let retained = mgr
            .rpc_call("owner", &started.session_id, poll_action(0))
            .await
            .expect("cancelled prompt did not commit its local boundary");
        assert!(retained.text.contains("reply:previous"));
        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn aliases_cannot_replace_session_ids_or_reader_handles() {
        let tmp = TempDir::new("alias-namespace");
        let mgr = test_manager(&tmp, MOCK_SESSION_PI, 2);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        for name in [
            started.session_id.clone(),
            started.handle.clone(),
            format!("{}.other", started.session_id),
        ] {
            let error = mgr
                .start_session(
                    "owner",
                    StartSessionRequest {
                        name: Some(name),
                        ..Default::default()
                    },
                )
                .await
                .expect_err("reserved session/reader namespace");
            assert!(matches!(error, SessionError::AliasTargetCollision(_)));
            assert_eq!(mgr.process_slots.available_permits(), 1);
        }
        let ordinary = mgr
            .start_session(
                "owner",
                StartSessionRequest {
                    name: Some("pi-worker".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("ordinary pi-prefixed aliases remain valid");
        assert_ne!(ordinary.session_id, started.session_id);
        let original = mgr
            .rpc_call("owner", &started.handle, poll_action(0))
            .await
            .expect("issued handle remains resolvable");
        assert_eq!(original.session_id, started.session_id);
        mgr.shutdown_all().await;
    }

    #[test]
    fn fallback_ids_avoid_aliases_and_prospective_reader_namespaces() {
        let mut registry = Registry::new();
        registry.sessions.insert(
            "pi-1".to_string(),
            retained_entry("pi-1".to_string(), false),
        );
        registry
            .aliases
            .insert("pi-2".to_string(), "pi-1".to_string());
        registry
            .aliases
            .insert("pi-3.r1".to_string(), "pi-1".to_string());
        assert!(!registry.session_id_available("pi-1", None));
        assert!(!registry.session_id_available("pi-2", None));
        assert!(!registry.session_id_available("pi-3", None));
        assert_eq!(fallback_session_id(&registry, None), "pi-4");
        assert_eq!(fallback_session_id(&registry, Some("pi-4.r1")), "pi-5");
        assert!(!registry.session_id_available("pi-abcdef", Some("pi-abcdef")));
        assert!(!registry.session_id_available("pi-abcdef", Some("pi-abcdef.reader")));
        assert!(registry.session_id_available("pi-abcdef", Some("pi-worker")));
    }

    #[tokio::test]
    async fn start_and_termination_outputs_preserve_loss_flags() {
        let tmp = TempDir::new("lifecycle-loss-flags");
        let mgr = test_manager(&tmp, &preflight_mock(), 1);
        let mut starting = Box::pin(mgr.start_session(
            "owner",
            StartSessionRequest {
                prompt: Some("pending-ack".to_string()),
                wait_ms: Some(5_000),
                max_bytes: Some(100),
                truncate: TruncateMode::Tail,
                ..Default::default()
            },
        ));
        let entry = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                assert!(
                    is_pending(starting.as_mut()).await,
                    "preflight remains unacknowledged"
                );
                if let Some(entry) = lock(&mgr.registry).sessions.values().next().cloned() {
                    break entry;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("session installed while waiting for ACK");
        let client = {
            let lc = lock(&entry.lifecycle);
            let SessionLifecycle::Active(active) = &*lc else {
                panic!("active");
            };
            Arc::clone(&active.client)
        };
        {
            let mut log = lock(&entry.log);
            log.push_gap(3);
            log.push_session_event(&json!({
                "type": "bash_execution_update",
                "output": "retained output ".repeat(100),
            }));
        }
        client
            .raw_rpc(json!({"type": "release_prompt"}))
            .await
            .expect("finish preflight");
        let started = starting.await.expect("start result");
        assert!(started.dropped_before_cursor);
        assert!(started.truncated);
        assert!(!started.output.as_deref().unwrap().contains("[output gap]"));

        lock(&entry.log).push_gap(2);
        let closed = mgr
            .close_session("owner", &started.session_id, Some(1_000))
            .await
            .expect("active close");
        assert!(closed.dropped_before_cursor);
        let exited = mgr
            .close_session("other-reader", &started.session_id, None)
            .await
            .expect("already exited close");
        assert!(exited.dropped_before_cursor);
        assert!(
            !mgr.close_session("owner", &started.session_id, None)
                .await
                .expect("consumed reader")
                .dropped_before_cursor
        );

        let killed = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start for kill");
        let killed_entry = lock(&mgr.registry).sessions[&killed.session_id].clone();
        lock(&killed_entry.log).push_gap(1);
        assert!(
            mgr.kill_session("owner", &killed.session_id)
                .await
                .expect("active kill")
                .dropped_before_cursor
        );

        let suspended = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start for suspension");
        let (gate, _) = mgr
            .begin_update_drain(Duration::from_secs(2))
            .await
            .expect("suspend");
        drop(gate);
        let closed = mgr
            .close_session("owner", &suspended.session_id, None)
            .await
            .expect("suspended close");
        assert!(closed.was_suspended);
        assert!(!closed.dropped_before_cursor);
    }

    fn completion_mock() -> String {
        MOCK_SESSION_PI.replace(
            "send({ id: cmd.id, type: \"response\", command: \"get_state\", success: true, data: state });",
            "setTimeout(() => send({ id: cmd.id, type: \"response\", command: \"get_state\", success: true, data: state }), 20);",
        ).replace(
            "    case \"clear_queue\":",
            r#"    case "compact":
      setTimeout(() => {
        state.isCompacting = true;
        send({ type: "compaction_start" });
        setTimeout(() => {
          state.isCompacting = false;
          send({ type: "compaction_end" });
          if (cmd.customInstructions === "unavailable provider") {
            send({ id: cmd.id, type: "response", command: "compact", success: false, error: "provider unavailable" });
          } else {
            send({ id: cmd.id, type: "response", command: "compact", success: true, data: { summary: "compacted result", details: "z".repeat(300) } });
          }
        }, 30);
      }, 50);
      return;
    case "bash":
      setTimeout(() => {
        send({ type: "bash_execution_update", command: cmd.command, output: "bash output\n" });
        send({ id: cmd.id, type: "response", command: "bash", success: true, data: { output: "bash output\n", exitCode: 0 } });
      }, 80);
      return;
    case "set_model":
      state.model = { provider: cmd.provider, id: cmd.modelId };
      send({ id: cmd.id, type: "response", command: "set_model", success: true, data: state.model });
      return;
    case "set_thinking_level":
      const level = cmd.level === "off" ? "low" : cmd.level;
      if (state.thinkingLevel !== level) {
        state.thinkingLevel = level;
        send({ type: "thinking_level_changed", level });
      }
      send({ id: cmd.id, type: "response", command: "set_thinking_level", success: true });
      return;
    case "new_session":
      state.sessionFile = "/tmp/new-pi-session.jsonl";
      send({ id: cmd.id, type: "response", command: "new_session", success: true, data: { cancelled: false } });
      return;
    case "clear_queue":"#,
        ).replace(
            "data: { steering: [], followUp: [] }",
            "data: { steering: [\"visible steering\"], followUp: [\"visible follow-up\"] }",
        )
    }

    fn compact_action(wait_ms: u64, max_bytes: Option<usize>) -> RpcAction {
        RpcAction::Compact {
            custom_instructions: None,
            wait_ms: Some(wait_ms),
            max_bytes,
            truncate: TruncateMode::HeadTail,
            include_thinking: false,
        }
    }

    #[tokio::test]
    async fn dropping_the_manager_releases_processes_without_a_pump_ownership_cycle() {
        let tmp = TempDir::new("manager-drop");
        let mgr = test_manager(&tmp, MOCK_SESSION_PI, 1);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        let entry = Arc::downgrade(&lock(&mgr.registry).sessions[&started.session_id]);
        let slots = Arc::clone(&mgr.process_slots);
        assert_eq!(slots.available_permits(), 0);
        drop(mgr);
        assert!(
            entry.upgrade().is_none(),
            "an idle pump must not retain the registry or session"
        );
        let permit = tokio::time::timeout(Duration::from_secs(3), slots.acquire())
            .await
            .expect("supervisor finishes process cleanup")
            .expect("process slot remains open");
        drop(permit);
        assert_eq!(slots.available_permits(), 1);
    }

    // Replace the subscribed consumer without scheduling its background task. This models
    // a normal event pump that has not yet been scheduled while RPC keeps reading Pi.
    fn delay_event_pump(
        mgr: &SessionManager,
        session_id: &str,
    ) -> (Arc<SessionEntry>, Arc<RpcClient>, Arc<ProcessEvents>) {
        let entry = lock(&mgr.registry).sessions[session_id].clone();
        let (client, events, old) = {
            let mut lc = lock(&entry.lifecycle);
            let SessionLifecycle::Active(active) = &mut *lc else {
                panic!("expected active session");
            };
            let client = Arc::clone(&active.client);
            let events = Arc::new(ProcessEvents::new(&client));
            let old = std::mem::replace(&mut active.events, Arc::clone(&events));
            (client, events, old)
        };
        old.signal.notify_waiters();
        (entry, client, events)
    }

    #[tokio::test]
    async fn a_normal_output_burst_reports_a_broadcast_gap_once() {
        let tmp = TempDir::new("broadcast-gap");
        let script = MOCK_SESSION_PI.replace(
            "    case \"clear_queue\":",
            r#"    case "bash":
      for (let index = 0; index < 600; index++) {
        send({ type: "bash_execution_update", command: cmd.command, output: "chunk " + index + "\n" });
      }
      send({ id: cmd.id, type: "response", command: "bash", success: true, data: { exitCode: 0 } });
      return;
    case "clear_queue":"#,
        );
        let mgr = test_manager(&tmp, &script, 1);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        let (_, client, _) = delay_event_pump(&mgr, &started.session_id);
        client
            .bash("ordinary output burst", true)
            .await
            .expect("bash");
        let result = mgr
            .rpc_call("owner", &started.session_id, poll_action(0))
            .await
            .expect("flush delayed output");
        assert_eq!(result.state, SessionState::Idle);
        assert!(result.dropped_before_cursor);
        assert!(result.text.contains("output may be incomplete"));
        assert!(result.text.contains("chunk 599"));
        assert!(result.text.contains("[bash exit 0]"));
        let next = mgr
            .rpc_call("owner", &started.session_id, poll_action(0))
            .await
            .expect("next poll");
        assert!(!next.dropped_before_cursor);
        assert!(next.text.is_empty());
        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn idle_poll_flushes_completed_output_before_the_background_pump_runs() {
        let tmp = TempDir::new("output-flush");
        let mgr = test_manager(&tmp, &completion_mock(), 1);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        let (entry, client, events) = delay_event_pump(&mgr, &started.session_id);

        client
            .prompt("queued tail", &[], None)
            .await
            .expect("prompt");
        wait_for_turn_or_ui(&client, Duration::from_secs(3)).await;
        assert!(client.snapshot().is_idle());
        assert!(
            lock(&entry.log)
                .peek_slice(
                    &ReaderKey::Default {
                        mcp_session: "owner".to_string()
                    },
                    ReadOptions::default(),
                )
                .text
                .is_empty(),
            "the background consumer has not applied the queued output"
        );
        assert!(!lock(&events.receiver).is_empty());
        let prompt = mgr
            .rpc_call("owner", &started.session_id, poll_action(0))
            .await
            .expect("idle poll");
        assert_eq!(prompt.state, SessionState::Idle);
        assert_eq!(prompt.text, "reply:queued tail");

        client.compact(None).await.expect("compact");
        wait_for_turn_or_ui(&client, Duration::from_secs(3)).await;
        let compact = mgr
            .rpc_call("owner", &started.session_id, poll_action(0))
            .await
            .expect("completed compact poll");
        assert_eq!(compact.state, SessionState::Idle);
        assert!(compact.text.contains("compacted result"));

        client.bash("printf output", true).await.expect("bash");
        wait_for_turn_or_ui(&client, Duration::from_secs(3)).await;
        let bash = mgr
            .rpc_call("owner", &started.session_id, poll_action(0))
            .await
            .expect("completed bash poll");
        assert_eq!(bash.state, SessionState::Idle);
        assert!(bash.text.contains("[bash exit 0]"));
        assert!(
            mgr.rpc_call("owner", &started.session_id, poll_action(0))
                .await
                .expect("no replay")
                .text
                .is_empty()
        );
        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn prompt_boundary_flushes_the_previous_turn_before_anchoring() {
        let tmp = TempDir::new("prompt-boundary-flush");
        let mgr = test_manager(&tmp, MOCK_SESSION_PI, 1);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        let (_, client, _) = delay_event_pump(&mgr, &started.session_id);
        client
            .prompt("previous turn", &[], None)
            .await
            .expect("previous prompt");
        wait_for_turn_or_ui(&client, Duration::from_secs(3)).await;
        let result = mgr
            .rpc_call(
                "owner",
                &started.session_id,
                RpcAction::Prompt {
                    message: "next turn".to_string(),
                    images: Vec::new(),
                    streaming_behavior: None,
                    wait_ms: Some(3_000),
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("next prompt");
        assert_eq!(result.state, SessionState::Idle);
        assert_eq!(result.text, "reply:next turn");
        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn late_old_process_events_cannot_change_the_resumed_generation() {
        let tmp = TempDir::new("old-process-events");
        let mgr = test_manager(&tmp, MOCK_SESSION_PI, 1);
        let started = mgr
            .start_session(
                "owner",
                StartSessionRequest {
                    name: Some("worker".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("start");
        let (entry, old_client, old_events) = delay_event_pump(&mgr, &started.session_id);
        old_client
            .prompt("old generation", &[], None)
            .await
            .expect("old prompt");
        wait_for_turn_or_ui(&old_client, Duration::from_secs(3)).await;
        {
            let mut lc = lock(&entry.lifecycle);
            let SessionLifecycle::Active(active) = &mut *lc else {
                panic!("active");
            };
            active.draining = true;
            active.draining_for_update = true;
        }
        let report = old_client
            .drain(Duration::from_secs(2), Duration::from_secs(2))
            .await;
        assert!(old_client.snapshot().exited);
        assert!(!lock(&old_events.receiver).is_empty());
        // Install the retained metadata before allowing this queued old consumer to run.
        // Production drains the queue first; the identity check also protects a late caller.
        {
            let mut lc = lock(&entry.lifecycle);
            let SessionLifecycle::Active(active) = &*lc else {
                panic!("old active");
            };
            let state = report.latest_state.unwrap_or_else(|| old_client.pi_state());
            *lc = SessionLifecycle::Suspended(SuspendedSession {
                cwd: active.cwd.clone(),
                session_file: state.session_file.clone().expect("persisted session"),
                sanitized_args: sanitize_args_for_resume(&active.raw_args),
                env: active.env.clone(),
                agent_dir: active.agent_dir.clone(),
                approve: active.approve,
                last_pi_state: state,
            });
        }
        let resumed = mgr
            .rpc_call("owner", "worker", poll_action(0))
            .await
            .expect("resume");
        assert!(resumed.resumed_after_update);
        assert_eq!(resumed.state, SessionState::Idle);
        assert!(!flush_events(
            &entry,
            &mgr.registry,
            &mgr.event_bus,
            &old_events
        ));
        apply_event(
            &entry,
            &mgr.registry,
            &mgr.event_bus,
            &old_events,
            RpcEvent::Exited {
                exit_code: Some(0),
                signal: None,
                diagnostics: String::new(),
            },
        );
        assert!(old_events.stopped.load(Ordering::Acquire));
        assert_eq!(entry.summary().state, SessionState::Idle);
        assert_eq!(
            entry.summary().pi_session_id.as_deref(),
            Some("resumed-sid")
        );
        assert!(!entry.exit_emitted.load(Ordering::Acquire));
        assert_eq!(
            lock(&mgr.registry).aliases.get("worker"),
            Some(&started.session_id)
        );
        assert!(
            mgr.rpc_call("owner", "worker", poll_action(0))
                .await
                .expect("current poll")
                .text
                .is_empty()
        );
        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn zero_wait_returns_before_ack_then_poll_delivers_handled_output_once() {
        let tmp = TempDir::new("zero-wait-before-ack");
        let mgr = test_manager(&tmp, &preflight_mock(), 1);
        let started = mgr
            .start_session(
                "owner",
                StartSessionRequest {
                    prompt: Some("pending-ack".to_string()),
                    wait_ms: Some(0),
                    ..Default::default()
                },
            )
            .await
            .expect("start returns before the withheld ACK");
        assert_eq!(started.state, SessionState::Running);
        assert!(started.disposition.is_none());
        assert_eq!(started.output.as_deref(), Some(""));
        let (_, client, _) = delay_event_pump(&mgr, &started.session_id);
        client
            .raw_rpc(json!({"type": "release_prompt"}))
            .await
            .expect("release start ACK");
        let completed = mgr
            .rpc_call("owner", &started.session_id, poll_action(0))
            .await
            .expect("flush handled output after ACK");
        assert_eq!(completed.state, SessionState::Idle);
        assert_eq!(completed.text, "preflight completed");
        assert!(
            mgr.rpc_call("owner", &started.session_id, poll_action(0))
                .await
                .expect("no start replay")
                .text
                .is_empty()
        );

        let submitted = mgr
            .rpc_call(
                "owner",
                &started.session_id,
                prompt_action("pending-ack", 0),
            )
            .await
            .expect("prompt returns before its withheld ACK");
        assert_eq!(submitted.state, SessionState::Running);
        assert!(submitted.data.is_none());
        assert!(submitted.text.is_empty());
        client
            .raw_rpc(json!({"type": "release_prompt"}))
            .await
            .expect("release prompt ACK");
        let completed = mgr
            .rpc_call("owner", &started.session_id, poll_action(0))
            .await
            .expect("flush next handled output after ACK");
        assert_eq!(completed.state, SessionState::Idle);
        assert_eq!(completed.text, "preflight completed");
        assert!(
            mgr.rpc_call("owner", &started.session_id, poll_action(0))
                .await
                .expect("no prompt replay")
                .text
                .is_empty()
        );
        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn handled_acknowledgements_flush_output_without_waiting_for_a_turn() {
        let tmp = TempDir::new("handled-prompt-flush");
        let script = MOCK_SESSION_PI.replace(
            "      send({ id: cmd.id, type: \"response\", command: \"prompt\", success: true, data: { disposition: \"started\" } });",
            r#"      send({ type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "handled:" + cmd.message }], stopReason: "stop" } });
      send({ id: cmd.id, type: "response", command: "prompt", success: true, data: { disposition: "handled" } });
      return;"#,
        );
        let mgr = test_manager(&tmp, &script, 1);
        let started = mgr
            .start_session(
                "owner",
                StartSessionRequest {
                    prompt: Some("start".to_string()),
                    wait_ms: Some(3_000),
                    ..Default::default()
                },
            )
            .await
            .expect("start handled prompt");
        assert_eq!(started.state, SessionState::Idle);
        assert_eq!(started.output.as_deref(), Some("handled:start"));
        let (_, _, _) = delay_event_pump(&mgr, &started.session_id);
        let result = mgr
            .rpc_call(
                "owner",
                &started.session_id,
                RpcAction::Prompt {
                    message: "next".to_string(),
                    images: Vec::new(),
                    streaming_behavior: None,
                    wait_ms: Some(3_000),
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("handled prompt");
        assert_eq!(result.state, SessionState::Idle);
        assert_eq!(result.text, "handled:next");
        assert!(
            mgr.rpc_call("owner", &started.session_id, poll_action(0))
                .await
                .expect("no handled replay")
                .text
                .is_empty()
        );
        mgr.shutdown_all().await;
    }

    #[tokio::test]
    async fn zero_wait_commands_show_pending_work_and_completed_results_are_text() {
        let tmp = TempDir::new("command-results");
        let mgr = test_manager(&tmp, &completion_mock(), 1);
        let started = mgr
            .start_session("owner", StartSessionRequest::default())
            .await
            .expect("start");
        let sid = &started.session_id;

        let compact = mgr
            .rpc_call("owner", sid, compact_action(0, None))
            .await
            .expect("compact");
        assert_eq!(compact.state, SessionState::Compacting);
        let completed = mgr
            .rpc_call("owner", sid, poll_action(5_000))
            .await
            .expect("poll compact");
        assert!(
            completed.text.contains("compacted result"),
            "{}",
            completed.text
        );
        assert!(
            mgr.rpc_call("owner", sid, poll_action(0))
                .await
                .expect("no replay")
                .text
                .is_empty()
        );

        let immediate = mgr
            .rpc_call("owner", sid, compact_action(5_000, None))
            .await
            .expect("completed compact");
        assert!(immediate.text.contains("compacted result"));
        assert!(
            mgr.rpc_call("owner", sid, poll_action(0))
                .await
                .expect("no duplicate completion")
                .text
                .is_empty()
        );
        let bounded = mgr
            .rpc_call("owner", sid, compact_action(5_000, Some(100)))
            .await
            .expect("bounded compact");
        assert!(bounded.truncated);
        assert!(bounded.text.len() <= 100);

        let bash = mgr
            .rpc_call(
                "owner",
                sid,
                RpcAction::Bash {
                    command: "printf output".to_string(),
                    exclude_from_context: true,
                    wait_ms: Some(0),
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("bash");
        assert_eq!(bash.state, SessionState::RunningBash);
        let completed = mgr
            .rpc_call("owner", sid, poll_action(5_000))
            .await
            .expect("poll bash");
        assert!(
            completed.text.contains("[bash exit 0]"),
            "state={:?}, text={:?}",
            completed.state,
            completed.text
        );

        let failed = mgr
            .rpc_call(
                "owner",
                sid,
                RpcAction::Compact {
                    custom_instructions: Some("unavailable provider".to_string()),
                    wait_ms: Some(0),
                    max_bytes: None,
                    truncate: TruncateMode::HeadTail,
                    include_thinking: false,
                },
            )
            .await
            .expect("background compaction admitted");
        assert_eq!(failed.state, SessionState::Compacting);
        let failed = mgr
            .rpc_call("owner", sid, poll_action(5_000))
            .await
            .expect("poll compaction failure");
        assert!(failed.text.contains("[compact error] provider unavailable"));

        let cleared = mgr
            .rpc_call("owner", sid, RpcAction::ClearQueue)
            .await
            .expect("clear queue");
        assert!(cleared.text.contains("visible steering"));
        assert!(cleared.text.contains("visible follow-up"));
        assert!(cleared.text.len() <= DEFAULT_MAX_BYTES);

        let changed = mgr
            .rpc_call(
                "owner",
                sid,
                RpcAction::SetModel {
                    provider: "mock-provider".to_string(),
                    model_id: "changed-model".to_string(),
                    thinking_level: Some("off".to_string()),
                },
            )
            .await
            .expect("set model and thinking");
        assert_eq!(changed.thinking_level.as_deref(), Some("low"));
        assert!(!changed.text.contains("off"), "{}", changed.text);
        let summary = mgr
            .list_sessions(SessionStateFilter::Active, None)
            .remove(0);
        assert_eq!(
            summary.model.as_deref(),
            Some("mock-provider/changed-model")
        );
        assert_eq!(summary.thinking_level.as_deref(), Some("low"));
        mgr.rpc_call(
            "owner",
            sid,
            RpcAction::RawRpc {
                payload: json!({"type": "new_session"}),
            },
        )
        .await
        .expect("raw session mutation refresh");
        assert_eq!(
            mgr.list_sessions(SessionStateFilter::Active, None)[0]
                .session_file
                .as_deref(),
            Some("/tmp/new-pi-session.jsonl")
        );
        mgr.shutdown_all().await;
    }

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
