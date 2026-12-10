//! Bounded in-memory SEP-3415 `EventBus` (`docs/design.md` §5.2).

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;

/// Emitted when a Pi turn/compaction settles authoritatively.
pub const EVENT_TURN_SETTLED: &str = "pi.turn_settled";
/// Emitted when a blocking `extension_ui_request` dialog arrives.
pub const EVENT_UI_REQUEST: &str = "pi.ui_request";
/// Emitted when a Pi child process exits (not emitted when transitioning to `Suspended`).
pub const EVENT_SESSION_EXITED: &str = "pi.session_exited";
/// Emitted on unexpected session or RPC errors.
pub const EVENT_ERROR: &str = "pi.error";

/// Default maximum retained events in the bus ring buffer.
pub const DEFAULT_MAX_EVENTS: usize = 4096;
/// Default maximum retained bytes in the bus ring buffer (8 MiB).
pub const DEFAULT_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Maximum concurrent active `events/stream` subscriptions.
pub const MAX_EVENT_STREAMS: usize = 64;
/// Maximum events returned per `events/poll` call.
pub const MAX_POLL_EVENTS: usize = 64;
/// Recommended poll interval when events are flowing.
pub const POLL_NEXT_ACTIVE_MS: u64 = 2_000;
/// Recommended poll interval when idle.
pub const POLL_NEXT_IDLE_MS: u64 = 5_000;
/// Default SSE heartbeat interval.
pub const DEFAULT_HEARTBEAT_MS: u64 = 30_000;
/// Minimum SSE heartbeat interval.
pub const MIN_HEARTBEAT_MS: u64 = 5_000;
/// Maximum SSE heartbeat interval.
pub const MAX_HEARTBEAT_MS: u64 = 30_000;

const DEFAULT_BROADCAST_CAPACITY: usize = 1024;
const ENTRY_FIXED_OVERHEAD: usize = 192;

struct EventSizeCounter {
    bytes: usize,
    limit: usize,
    exceeded: bool,
}

impl std::io::Write for EventSizeCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.len() > self.limit.saturating_sub(self.bytes) {
            self.exceeded = true;
            return Err(std::io::Error::other("event exceeds retained byte limit"));
        }
        self.bytes += buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn bounded_event_size(data: &Value, metadata_bytes: usize, max_bytes: usize) -> Option<usize> {
    let mut counter = EventSizeCounter {
        bytes: 0,
        limit: max_bytes.checked_sub(metadata_bytes)?,
        exceeded: false,
    };
    let serialized_len = match serde_json::to_writer(&mut counter, data) {
        Ok(()) => counter.bytes,
        Err(_) if counter.exceeded => return None,
        // Preserve the existing fallback for a serialization error unrelated to the byte cap.
        Err(_) => 256,
    };
    let bytes = metadata_bytes.saturating_add(serialized_len);
    (bytes <= max_bytes).then_some(bytes)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(crate) fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(u64::MAX as u128) as u64)
}

/// Format UTC epoch milliseconds as RFC 3339 (`YYYY-MM-DDTHH:MM:SS.mmmZ`).
pub fn format_rfc3339_ms(unix_ms: u64) -> String {
    let total_secs = unix_ms / 1000;
    let millis = unix_ms % 1000;
    let days = (total_secs / 86_400) as i64;
    let secs_of_day = total_secs % 86_400;
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant's civil-from-days algorithm avoids a datetime dependency.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

fn generate_boot_epoch() -> String {
    let mut bytes = [0u8; 4];
    if getrandom::fill(&mut bytes).is_err() {
        let fallback = now_unix_ms() ^ u64::from(std::process::id());
        bytes = (fallback as u32).to_be_bytes();
    }
    format!(
        "{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3]
    )
}

/// Errors produced by SEP-3415 `EventBus` operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventBusError {
    /// Malformed parameters (`-32602`).
    InvalidParams(String),
    /// Unknown event name (`-32023`).
    NotFound { kind: &'static str, message: String },
    /// Unknown or disallowed filter argument keys (`-32024`).
    Forbidden(String),
    /// Active stream limit exceeded (`-32025`).
    ResourceExhausted {
        limit: &'static str,
        max: usize,
        message: String,
    },
}

impl EventBusError {
    /// JSON-RPC / SEP-3415 numeric error code.
    pub fn code(&self) -> i32 {
        match self {
            Self::InvalidParams(_) => -32602,
            Self::NotFound { .. } => -32023,
            Self::Forbidden(_) => -32024,
            Self::ResourceExhausted { .. } => -32025,
        }
    }

    /// Optional structured error `data` field for JSON-RPC error responses.
    pub fn data(&self) -> Option<Value> {
        match self {
            Self::NotFound { kind, .. } => Some(json!({ "kind": kind })),
            Self::ResourceExhausted { limit, max, .. } => {
                Some(json!({ "limit": limit, "max": max }))
            }
            Self::InvalidParams(_) | Self::Forbidden(_) => None,
        }
    }
}

impl fmt::Display for EventBusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidParams(msg)
            | Self::NotFound { message: msg, .. }
            | Self::Forbidden(msg)
            | Self::ResourceExhausted { message: msg, .. } => f.write_str(msg),
        }
    }
}

impl std::error::Error for EventBusError {}

/// Catalog descriptor for one SEP-3415 event type.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EventTypeDescriptor {
    pub name: Cow<'static, str>,
    pub description: Cow<'static, str>,
    pub delivery: Vec<Cow<'static, str>>,
    pub input_schema: Value,
    pub payload_schema: Value,
}

/// Response for `events/list`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EventsListResult {
    pub result_type: Cow<'static, str>,
    pub events: Vec<EventTypeDescriptor>,
}

/// Request for `events/poll`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PollEventsRequest {
    pub name: String,
    #[serde(default)]
    pub arguments: Option<Value>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub max_age_ms: Option<u64>,
    #[serde(default)]
    pub max_events: Option<usize>,
}

/// Event item returned inside `events/poll` (`events[]` omits per-item `cursor`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PolledEvent {
    pub event_id: String,
    pub name: String,
    pub timestamp: String,
    pub data: Value,
}

/// Response for `events/poll`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PollEventsResponse {
    pub result_type: Cow<'static, str>,
    pub events: Vec<PolledEvent>,
    pub cursor: String,
    pub truncated: bool,
    pub has_more: bool,
    pub next_poll_ms: u64,
}

/// Request for `events/stream`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StreamEventsRequest {
    pub name: String,
    #[serde(default)]
    pub arguments: Option<Value>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub max_age_ms: Option<u64>,
    #[serde(default)]
    pub heartbeat_ms: Option<u64>,
}

/// `notifications/events/active` payload.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ActiveNotice {
    pub cursor: String,
    pub truncated: bool,
    pub heartbeat_ms: u64,
}

/// `notifications/events/event` payload.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StreamEvent {
    pub event_id: String,
    pub name: String,
    pub timestamp: String,
    pub data: Value,
    pub cursor: String,
}

/// Items yielded by [`EventStreamHandle::next`].
#[derive(Debug, Clone, PartialEq)]
pub enum StreamItem {
    Active(ActiveNotice),
    Event(StreamEvent),
}

/// Payload for `pi.turn_settled`.
#[derive(Debug, Clone)]
pub struct TurnSettledEvent {
    pub session_id: String,
    pub name: Option<String>,
    pub status: String,
    pub stop_reason: Option<String>,
    pub error: Option<String>,
    pub last_assistant_preview: Option<String>,
    pub session_file: Option<String>,
}

/// Payload for `pi.ui_request`.
#[derive(Debug, Clone)]
pub struct UiRequestEvent {
    pub session_id: String,
    pub name: Option<String>,
    pub ui_request_id: String,
    pub method: String,
    pub title: Option<String>,
    pub message: Option<String>,
    pub options: Vec<String>,
    pub expires_at: String,
}

/// Payload for `pi.session_exited`.
#[derive(Debug, Clone)]
pub struct SessionExitedEvent {
    pub session_id: String,
    pub name: Option<String>,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub reason: String,
    pub session_file: Option<String>,
}

/// Payload for `pi.error`.
#[derive(Debug, Clone)]
pub struct SessionErrorEvent {
    pub session_id: String,
    pub name: Option<String>,
    pub kind: String,
    pub message: String,
}

#[derive(Debug, Clone)]
struct EventFilter {
    event_name: &'static str,
    session_id: Option<String>,
    name: Option<String>,
}

impl EventFilter {
    fn parse(name: &str, arguments: Option<Value>) -> Result<Self, EventBusError> {
        let event_name = match name {
            EVENT_TURN_SETTLED => EVENT_TURN_SETTLED,
            EVENT_UI_REQUEST => EVENT_UI_REQUEST,
            EVENT_SESSION_EXITED => EVENT_SESSION_EXITED,
            EVENT_ERROR => EVENT_ERROR,
            other => {
                return Err(EventBusError::NotFound {
                    kind: "event",
                    message: format!("unknown event type {other:?}"),
                });
            }
        };

        let mut session_id = None;
        let mut alias_name = None;

        if let Some(args) = arguments
            && !args.is_null()
        {
            let Some(obj) = args.as_object() else {
                return Err(EventBusError::InvalidParams(
                    "arguments must be a JSON object".to_string(),
                ));
            };
            for (key, val) in obj {
                match key.as_str() {
                    "sessionId" => {
                        let Some(s) = val.as_str() else {
                            return Err(EventBusError::InvalidParams(
                                "arguments.sessionId must be a string".to_string(),
                            ));
                        };
                        session_id = Some(s.to_string());
                    }
                    "name" => {
                        let Some(s) = val.as_str() else {
                            return Err(EventBusError::InvalidParams(
                                "arguments.name must be a string".to_string(),
                            ));
                        };
                        alias_name = Some(s.to_string());
                    }
                    other => {
                        return Err(EventBusError::Forbidden(format!(
                            "disallowed filter argument {other:?}; only `sessionId` and `name` are permitted"
                        )));
                    }
                }
            }
        }

        Ok(Self {
            event_name,
            session_id,
            name: alias_name,
        })
    }

    fn matches(&self, record: &EventRecord) -> bool {
        if record.name != self.event_name {
            return false;
        }
        if let Some(want_sid) = &self.session_id
            && &record.session_id != want_sid
        {
            return false;
        }
        if let Some(want_name) = &self.name
            && record.session_name.as_deref() != Some(want_name.as_str())
        {
            return false;
        }
        true
    }
}

/// One stored event record inside [`EventBus`].
#[derive(Debug)]
pub struct EventRecord {
    pub seq: u64,
    pub event_id: String,
    pub name: &'static str,
    pub timestamp: String,
    pub emitted_ms: u64,
    pub session_id: String,
    pub session_name: Option<String>,
    pub data: Value,
    bytes: usize,
}

impl EventRecord {
    fn to_polled(&self) -> PolledEvent {
        PolledEvent {
            event_id: self.event_id.clone(),
            name: self.name.to_owned(),
            timestamp: self.timestamp.clone(),
            data: self.data.clone(),
        }
    }

    fn to_stream(&self, boot_epoch: &str) -> StreamEvent {
        StreamEvent {
            event_id: self.event_id.clone(),
            name: self.name.to_owned(),
            timestamp: self.timestamp.clone(),
            data: self.data.clone(),
            cursor: format_cursor(boot_epoch, self.seq),
        }
    }
}

#[derive(Clone)]
enum BusMessage {
    Event(Arc<EventRecord>),
    Gap(u64),
}

struct BusState {
    ring: VecDeque<Arc<EventRecord>>,
    next_seq: u64,
    ring_bytes: usize,
    last_gap_seq: u64,
}

impl BusState {
    fn new() -> Self {
        Self {
            ring: VecDeque::new(),
            next_seq: 1,
            ring_bytes: 0,
            last_gap_seq: 0,
        }
    }

    fn latest_seq(&self) -> u64 {
        self.next_seq.saturating_sub(1)
    }

    fn oldest_seq(&self) -> Option<u64> {
        self.ring.front().map(|e| e.seq)
    }

    fn evict_oldest(&mut self) -> bool {
        let Some(evicted) = self.ring.pop_front() else {
            return false;
        };
        self.ring_bytes = self.ring_bytes.saturating_sub(evicted.bytes);
        true
    }
}

/// RAII guard decrementing `active_streams` when an `events/stream` subscription drops.
pub struct StreamGuard {
    bus: Arc<EventBus>,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.bus.active_streams.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Active SEP-3415 stream handle holding its [`StreamGuard`] and broadcast subscription.
pub struct EventStreamHandle {
    _guard: StreamGuard,
    bus: Arc<EventBus>,
    filter: EventFilter,
    heartbeat_ms: u64,
    initial_seq: u64,
    initial_truncated: bool,
    backlog: VecDeque<Arc<EventRecord>>,
    rx: broadcast::Receiver<BusMessage>,
    last_sent_seq: u64,
    pending_active: Option<u64>,
}

impl EventStreamHandle {
    /// Initial `notifications/events/active` notice to emit when the stream opens.
    pub fn initial_active(&self) -> ActiveNotice {
        ActiveNotice {
            cursor: format_cursor(&self.bus.boot_epoch, self.initial_seq),
            truncated: self.initial_truncated,
            heartbeat_ms: self.heartbeat_ms,
        }
    }

    /// Effective heartbeat interval clamped to `5000..=30000` ms.
    pub fn heartbeat_ms(&self) -> u64 {
        self.heartbeat_ms
    }

    /// Current cursor position for heartbeat/termination notices.
    pub fn current_cursor(&self) -> String {
        format_cursor(&self.bus.boot_epoch, self.last_sent_seq)
    }

    /// Wait for the next matching event (or resync `Active` notice on an output gap).
    pub async fn next(&mut self) -> Option<StreamItem> {
        loop {
            if let Some(seq) = self.pending_active.take() {
                self.last_sent_seq = seq;
                return Some(StreamItem::Active(ActiveNotice {
                    cursor: format_cursor(&self.bus.boot_epoch, seq),
                    truncated: true,
                    heartbeat_ms: self.heartbeat_ms,
                }));
            }
            if let Some(rec) = self.backlog.pop_front() {
                self.last_sent_seq = self.last_sent_seq.max(rec.seq);
                return Some(StreamItem::Event(rec.to_stream(&self.bus.boot_epoch)));
            }

            match self.rx.recv().await {
                Ok(BusMessage::Event(rec)) => {
                    if rec.seq <= self.last_sent_seq {
                        continue;
                    }
                    if self.filter.matches(&rec) {
                        self.backlog.push_back(rec);
                    } else {
                        self.last_sent_seq = rec.seq;
                    }
                }
                Ok(BusMessage::Gap(seq)) => {
                    if seq > self.last_sent_seq {
                        self.pending_active = Some(seq);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    let (latest_seq, fresh_rx) = {
                        let state = lock(&self.bus.state);
                        (state.latest_seq(), self.bus.tx.subscribe())
                    };
                    self.rx = fresh_rx;
                    self.pending_active = Some(latest_seq);
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

/// Bounded in-memory SEP-3415 event bus shared across all Pi sessions.
pub struct EventBus {
    boot_epoch: String,
    max_events: usize,
    max_bytes: usize,
    max_streams: usize,
    active_streams: AtomicUsize,
    state: Mutex<BusState>,
    tx: broadcast::Sender<BusMessage>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl EventBus {
    /// Create a new [`EventBus`] with the standard §5.2 caps (`4096` events, `8 MiB`, `64` streams).
    pub fn new() -> Self {
        Self::with_config(
            generate_boot_epoch(),
            DEFAULT_MAX_EVENTS,
            DEFAULT_MAX_BYTES,
            MAX_EVENT_STREAMS,
        )
    }

    /// Create a new [`EventBus`] with explicit limits (useful in unit tests).
    pub fn with_config(
        boot_epoch: String,
        max_events: usize,
        max_bytes: usize,
        max_streams: usize,
    ) -> Self {
        let (tx, _) = broadcast::channel(DEFAULT_BROADCAST_CAPACITY);
        Self {
            boot_epoch,
            max_events: max_events.max(1),
            max_bytes: max_bytes.max(512),
            max_streams: max_streams.max(1),
            active_streams: AtomicUsize::new(0),
            state: Mutex::new(BusState::new()),
            tx,
        }
    }

    /// Current boot epoch prefix for cursors and event IDs.
    pub fn boot_epoch(&self) -> &str {
        &self.boot_epoch
    }

    /// Number of currently active `events/stream` subscriptions.
    pub fn active_streams(&self) -> usize {
        self.active_streams.load(Ordering::Acquire)
    }

    /// Return the SEP-3415 `events/list` catalog (§5.2).
    pub fn list_events(&self) -> EventsListResult {
        let common_input_schema = json!({
            "type": "object",
            "properties": {
                "sessionId": { "type": "string" },
                "name": { "type": "string" }
            },
            "additionalProperties": false
        });

        EventsListResult {
            result_type: Cow::Borrowed("events/list"),
            events: vec![
                EventTypeDescriptor {
                    name: Cow::Borrowed(EVENT_TURN_SETTLED),
                    description: Cow::Borrowed(
                        "Emitted when a Pi session turn or compaction settles authoritatively.",
                    ),
                    delivery: vec![Cow::Borrowed("push"), Cow::Borrowed("poll")],
                    input_schema: common_input_schema.clone(),
                    payload_schema: json!({
                        "type": "object",
                        "properties": {
                            "sessionId": { "type": "string" },
                            "name": { "type": ["string", "null"] },
                            "status": { "type": "string" },
                            "stopReason": { "type": ["string", "null"] },
                            "error": { "type": ["string", "null"] },
                            "lastAssistantPreview": { "type": ["string", "null"] },
                            "sessionFile": { "type": ["string", "null"] }
                        },
                        "required": ["sessionId", "status"],
                        "additionalProperties": false
                    }),
                },
                EventTypeDescriptor {
                    name: Cow::Borrowed(EVENT_UI_REQUEST),
                    description: Cow::Borrowed(
                        "Emitted when a Pi extension requests a blocking UI dialog.",
                    ),
                    delivery: vec![Cow::Borrowed("push"), Cow::Borrowed("poll")],
                    input_schema: common_input_schema.clone(),
                    payload_schema: json!({
                        "type": "object",
                        "properties": {
                            "sessionId": { "type": "string" },
                            "name": { "type": ["string", "null"] },
                            "uiRequestId": { "type": "string" },
                            "method": { "type": "string" },
                            "title": { "type": ["string", "null"] },
                            "message": { "type": ["string", "null"] },
                            "options": { "type": "array", "items": { "type": "string" } },
                            "expiresAt": { "type": "string" }
                        },
                        "required": ["sessionId", "uiRequestId", "method", "options", "expiresAt"],
                        "additionalProperties": false
                    }),
                },
                EventTypeDescriptor {
                    name: Cow::Borrowed(EVENT_SESSION_EXITED),
                    description: Cow::Borrowed("Emitted when a Pi session child process exits."),
                    delivery: vec![Cow::Borrowed("push"), Cow::Borrowed("poll")],
                    input_schema: common_input_schema.clone(),
                    payload_schema: json!({
                        "type": "object",
                        "properties": {
                            "sessionId": { "type": "string" },
                            "name": { "type": ["string", "null"] },
                            "exitCode": { "type": ["integer", "null"] },
                            "signal": { "type": ["integer", "null"] },
                            "reason": { "type": "string" },
                            "sessionFile": { "type": ["string", "null"] }
                        },
                        "required": ["sessionId", "reason"],
                        "additionalProperties": false
                    }),
                },
                EventTypeDescriptor {
                    name: Cow::Borrowed(EVENT_ERROR),
                    description: Cow::Borrowed(
                        "Emitted when a Pi session encounters an unexpected error.",
                    ),
                    delivery: vec![Cow::Borrowed("push"), Cow::Borrowed("poll")],
                    input_schema: common_input_schema,
                    payload_schema: json!({
                        "type": "object",
                        "properties": {
                            "sessionId": { "type": "string" },
                            "name": { "type": ["string", "null"] },
                            "kind": { "type": "string" },
                            "message": { "type": "string" }
                        },
                        "required": ["sessionId", "kind", "message"],
                        "additionalProperties": false
                    }),
                },
            ],
        }
    }

    /// Publish a `pi.turn_settled` event.
    pub fn publish_turn_settled(&self, ev: TurnSettledEvent) -> String {
        let data = json!({
            "sessionId": ev.session_id,
            "name": ev.name,
            "status": ev.status,
            "stopReason": ev.stop_reason,
            "error": ev.error,
            "lastAssistantPreview": ev.last_assistant_preview,
            "sessionFile": ev.session_file,
        });
        self.enqueue(
            EVENT_TURN_SETTLED,
            ev.session_id,
            ev.name,
            data,
            now_unix_ms(),
        )
    }

    /// Publish a `pi.ui_request` event.
    pub fn publish_ui_request(&self, ev: UiRequestEvent) -> String {
        let data = json!({
            "sessionId": ev.session_id,
            "name": ev.name,
            "uiRequestId": ev.ui_request_id,
            "method": ev.method,
            "title": ev.title,
            "message": ev.message,
            "options": ev.options,
            "expiresAt": ev.expires_at,
        });
        self.enqueue(
            EVENT_UI_REQUEST,
            ev.session_id,
            ev.name,
            data,
            now_unix_ms(),
        )
    }

    /// Publish a `pi.session_exited` event.
    pub fn publish_session_exited(&self, ev: SessionExitedEvent) -> String {
        let data = json!({
            "sessionId": ev.session_id,
            "name": ev.name,
            "exitCode": ev.exit_code,
            "signal": ev.signal,
            "reason": ev.reason,
            "sessionFile": ev.session_file,
        });
        self.enqueue(
            EVENT_SESSION_EXITED,
            ev.session_id,
            ev.name,
            data,
            now_unix_ms(),
        )
    }

    /// Publish a `pi.error` event.
    pub fn publish_error(&self, ev: SessionErrorEvent) -> String {
        let data = json!({
            "sessionId": ev.session_id,
            "name": ev.name,
            "kind": ev.kind,
            "message": ev.message,
        });
        self.enqueue(EVENT_ERROR, ev.session_id, ev.name, data, now_unix_ms())
    }

    /// Poll retained events matching `req` (`events/poll`, §5.2).
    pub fn poll_events(&self, req: PollEventsRequest) -> Result<PollEventsResponse, EventBusError> {
        self.poll_events_at(req, now_unix_ms())
    }

    fn poll_events_at(
        &self,
        req: PollEventsRequest,
        now_ms: u64,
    ) -> Result<PollEventsResponse, EventBusError> {
        let filter = EventFilter::parse(&req.name, req.arguments)?;
        let limit = match req.max_events {
            Some(0) => {
                return Err(EventBusError::InvalidParams(
                    "maxEvents must be at least 1".to_string(),
                ));
            }
            Some(n) => n.min(MAX_POLL_EVENTS),
            None => MAX_POLL_EVENTS,
        };

        let parsed_cursor = parse_optional_cursor(req.cursor.as_deref())?;
        let state = lock(&self.state);
        let latest_seq = state.latest_seq();

        let (cursor_seq, mut truncated) = match self.resolve_cursor(&state, parsed_cursor) {
            CursorPosition::Fresh => {
                return Ok(PollEventsResponse {
                    result_type: Cow::Borrowed("events/poll"),
                    events: Vec::new(),
                    cursor: format_cursor(&self.boot_epoch, latest_seq),
                    truncated: false,
                    has_more: false,
                    next_poll_ms: POLL_NEXT_IDLE_MS,
                });
            }
            CursorPosition::Reset { latest_seq } => {
                return Ok(PollEventsResponse {
                    result_type: Cow::Borrowed("events/poll"),
                    events: Vec::new(),
                    cursor: format_cursor(&self.boot_epoch, latest_seq),
                    truncated: true,
                    has_more: false,
                    next_poll_ms: POLL_NEXT_IDLE_MS,
                });
            }
            CursorPosition::Valid {
                cursor_seq,
                truncated,
            } => (cursor_seq, truncated),
        };

        let cutoff_ms = req.max_age_ms.map(|age| now_ms.saturating_sub(age));

        let mut events = Vec::new();
        let mut last_returned_seq = cursor_seq;
        let mut has_more = false;

        for rec in &state.ring {
            if rec.seq <= cursor_seq {
                continue;
            }
            if !filter.matches(rec) {
                continue;
            }
            if let Some(cutoff) = cutoff_ms
                && rec.emitted_ms < cutoff
            {
                truncated = true;
                continue;
            }
            if events.len() < limit {
                last_returned_seq = rec.seq;
                events.push(rec.to_polled());
            } else {
                has_more = true;
                break;
            }
        }

        let next_cursor_seq = if has_more {
            last_returned_seq
        } else {
            latest_seq
        };
        let next_poll_ms = if !events.is_empty() || has_more {
            POLL_NEXT_ACTIVE_MS
        } else {
            POLL_NEXT_IDLE_MS
        };

        Ok(PollEventsResponse {
            result_type: Cow::Borrowed("events/poll"),
            events,
            cursor: format_cursor(&self.boot_epoch, next_cursor_seq),
            truncated,
            has_more,
            next_poll_ms,
        })
    }

    /// Open a live SEP-3415 stream subscription (`events/stream`, §5.2), enforcing the
    /// `MAX_EVENT_STREAMS` (`64`) cap via RAII [`StreamGuard`].
    pub fn subscribe_stream(
        self: &Arc<Self>,
        req: StreamEventsRequest,
    ) -> Result<EventStreamHandle, EventBusError> {
        self.subscribe_stream_at(req, now_unix_ms())
    }

    fn subscribe_stream_at(
        self: &Arc<Self>,
        req: StreamEventsRequest,
        now_ms: u64,
    ) -> Result<EventStreamHandle, EventBusError> {
        let filter = EventFilter::parse(&req.name, req.arguments)?;
        let heartbeat_ms = req
            .heartbeat_ms
            .unwrap_or(DEFAULT_HEARTBEAT_MS)
            .clamp(MIN_HEARTBEAT_MS, MAX_HEARTBEAT_MS);

        // Validate cursor syntax before consuming a stream slot.
        let parsed_cursor = parse_optional_cursor(req.cursor.as_deref())?
            .map(|(epoch, seq)| (epoch.to_string(), seq));

        let guard = self.try_acquire_stream()?;

        let state = lock(&self.state);
        let rx = self.tx.subscribe();
        let latest_seq = state.latest_seq();

        let cursor_ref = parsed_cursor
            .as_ref()
            .map(|(epoch, seq)| (epoch.as_str(), *seq));
        let (initial_seq, initial_truncated, backlog) =
            match self.resolve_cursor(&state, cursor_ref) {
                CursorPosition::Fresh => (latest_seq, false, VecDeque::new()),
                CursorPosition::Reset { latest_seq } => (latest_seq, true, VecDeque::new()),
                CursorPosition::Valid {
                    cursor_seq,
                    mut truncated,
                } => {
                    let cutoff_ms = req.max_age_ms.map(|age| now_ms.saturating_sub(age));
                    let mut backlog = VecDeque::new();
                    for rec in &state.ring {
                        if rec.seq <= cursor_seq || !filter.matches(rec) {
                            continue;
                        }
                        if let Some(cutoff) = cutoff_ms
                            && rec.emitted_ms < cutoff
                        {
                            truncated = true;
                            continue;
                        }
                        backlog.push_back(Arc::clone(rec));
                    }
                    let start_seq = backlog
                        .front()
                        .map_or(latest_seq, |record| record.seq.saturating_sub(1));
                    (start_seq, truncated, backlog)
                }
            };

        Ok(EventStreamHandle {
            _guard: guard,
            bus: Arc::clone(self),
            filter,
            heartbeat_ms,
            initial_seq,
            initial_truncated,
            backlog,
            rx,
            last_sent_seq: initial_seq,
            pending_active: None,
        })
    }

    fn resolve_cursor(&self, state: &BusState, parsed: Option<(&str, u64)>) -> CursorPosition {
        let latest_seq = state.latest_seq();
        let Some((cursor_epoch, cursor_seq)) = parsed else {
            return CursorPosition::Fresh;
        };
        if cursor_epoch != self.boot_epoch
            || cursor_seq > latest_seq
            || cursor_seq < state.last_gap_seq
        {
            return CursorPosition::Reset { latest_seq };
        }
        let truncated = match state.oldest_seq() {
            Some(oldest) => cursor_seq.saturating_add(1) < oldest,
            None => cursor_seq < latest_seq,
        };
        CursorPosition::Valid {
            cursor_seq,
            truncated,
        }
    }

    fn try_acquire_stream(self: &Arc<Self>) -> Result<StreamGuard, EventBusError> {
        let mut current = self.active_streams.load(Ordering::Acquire);
        loop {
            if current >= self.max_streams {
                return Err(EventBusError::ResourceExhausted {
                    limit: "active_event_streams",
                    max: self.max_streams,
                    message: format!("active event streams reached limit ({})", self.max_streams),
                });
            }
            match self.active_streams.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(StreamGuard {
                        bus: Arc::clone(self),
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    fn enqueue(
        &self,
        name: &'static str,
        session_id: String,
        session_name: Option<String>,
        data: Value,
        now_ms: u64,
    ) -> String {
        let metadata_bytes = ENTRY_FIXED_OVERHEAD
            .saturating_add(name.len())
            .saturating_add(session_id.len())
            .saturating_add(session_name.as_ref().map_or(0, String::len));
        let entry_bytes = bounded_event_size(&data, metadata_bytes, self.max_bytes);

        let mut state = lock(&self.state);
        let seq = state.next_seq;
        state.next_seq = seq.saturating_add(1);
        let cursor = format_cursor(&self.boot_epoch, seq);

        // A single oversized event cannot fit even in an empty ring. Preserve the retained
        // history and signal the skipped sequence without retaining or broadcasting its payload.
        let Some(entry_bytes) = entry_bytes else {
            state.last_gap_seq = seq;
            let _ = self.tx.send(BusMessage::Gap(seq));
            return cursor;
        };

        while state.ring.len() >= self.max_events
            || state.ring_bytes.saturating_add(entry_bytes) > self.max_bytes
        {
            if !state.evict_oldest() {
                break;
            }
        }

        let event_id = format_event_id(&self.boot_epoch, seq);

        let record = Arc::new(EventRecord {
            seq,
            event_id,
            name,
            timestamp: format_rfc3339_ms(now_ms),
            emitted_ms: now_ms,
            session_id,
            session_name,
            data,
            bytes: entry_bytes,
        });

        state.ring_bytes = state.ring_bytes.saturating_add(entry_bytes);
        state.ring.push_back(Arc::clone(&record));
        let _ = self.tx.send(BusMessage::Event(record));
        cursor
    }
}

enum CursorPosition {
    Fresh,
    Reset { latest_seq: u64 },
    Valid { cursor_seq: u64, truncated: bool },
}

fn parse_optional_cursor(raw: Option<&str>) -> Result<Option<(&str, u64)>, EventBusError> {
    match raw {
        None => Ok(None),
        Some(cursor) => parse_cursor(cursor)
            .map(Some)
            .ok_or_else(|| EventBusError::InvalidParams(format!("invalid cursor {cursor:?}"))),
    }
}

fn format_cursor(boot_epoch: &str, seq: u64) -> String {
    format!("{boot_epoch}:{seq}")
}

fn format_event_id(boot_epoch: &str, seq: u64) -> String {
    format!("{boot_epoch}-{seq}")
}

fn parse_cursor(raw: &str) -> Option<(&str, u64)> {
    let (epoch, seq_str) = raw.split_once(':')?;
    if epoch.is_empty() || seq_str.is_empty() {
        return None;
    }
    let seq = seq_str.parse::<u64>().ok()?;
    Some((epoch, seq))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_contains_all_four_events() {
        let bus = EventBus::new();
        let list = bus.list_events();
        assert_eq!(list.result_type, "events/list");
        let names: Vec<&str> = list.events.iter().map(|e| e.name.as_ref()).collect();
        assert_eq!(
            names,
            vec![
                EVENT_TURN_SETTLED,
                EVENT_UI_REQUEST,
                EVENT_SESSION_EXITED,
                EVENT_ERROR,
            ]
        );
        for ev in &list.events {
            assert_eq!(ev.delivery, vec!["push", "poll"]);
        }
    }

    #[test]
    fn filter_validation_and_stream_cap_errors() {
        let bus = Arc::new(EventBus::with_config("ep1".to_string(), 64, 65_536, 2));

        // Unknown event -> NotFound (-32023).
        let err = bus
            .poll_events(PollEventsRequest {
                name: "pi.unknown".to_string(),
                ..Default::default()
            })
            .unwrap_err();
        assert_eq!(err.code(), -32023);
        assert!(matches!(err, EventBusError::NotFound { .. }));

        // Unknown filter key -> Forbidden (-32024).
        let err = bus
            .poll_events(PollEventsRequest {
                name: EVENT_TURN_SETTLED.to_string(),
                arguments: Some(json!({ "evilKey": "123" })),
                ..Default::default()
            })
            .unwrap_err();
        assert_eq!(err.code(), -32024);
        assert!(matches!(err, EventBusError::Forbidden(_)));

        // Stream cap -> ResourceExhausted (-32025).
        let s1 = bus
            .subscribe_stream(StreamEventsRequest {
                name: EVENT_TURN_SETTLED.to_string(),
                ..Default::default()
            })
            .expect("stream 1");
        let s2 = bus
            .subscribe_stream(StreamEventsRequest {
                name: EVENT_UI_REQUEST.to_string(),
                ..Default::default()
            })
            .expect("stream 2");
        assert_eq!(bus.active_streams(), 2);

        let err = bus
            .subscribe_stream(StreamEventsRequest {
                name: EVENT_ERROR.to_string(),
                ..Default::default()
            })
            .err()
            .expect("should hit cap");
        assert_eq!(err.code(), -32025);
        assert!(matches!(err, EventBusError::ResourceExhausted { .. }));

        // Dropping a stream releases its slot.
        drop(s1);
        assert_eq!(bus.active_streams(), 1);
        let _s3 = bus
            .subscribe_stream(StreamEventsRequest {
                name: EVENT_ERROR.to_string(),
                ..Default::default()
            })
            .expect("stream 3 after drop");
        drop(s2);
    }

    #[test]
    fn poll_pagination_max_age_and_ring_eviction() {
        let bus = EventBus::with_config("boot".to_string(), 3, 65_536, 4);

        // Initial poll without cursor returns current cursor and empty events.
        let init = bus
            .poll_events_at(
                PollEventsRequest {
                    name: EVENT_TURN_SETTLED.to_string(),
                    ..Default::default()
                },
                1_000,
            )
            .expect("init poll");
        assert_eq!(init.cursor, "boot:0");
        assert!(!init.truncated);
        assert!(!init.has_more);
        assert_eq!(init.next_poll_ms, POLL_NEXT_IDLE_MS);

        // Enqueue 3 events at t=1000, 2000, 3000.
        bus.enqueue(
            EVENT_TURN_SETTLED,
            "pi-1".to_string(),
            Some("w1".to_string()),
            json!({"sessionId": "pi-1", "status": "idle"}),
            1_000,
        );
        bus.enqueue(
            EVENT_TURN_SETTLED,
            "pi-2".to_string(),
            Some("w2".to_string()),
            json!({"sessionId": "pi-2", "status": "idle"}),
            2_000,
        );
        bus.enqueue(
            EVENT_TURN_SETTLED,
            "pi-1".to_string(),
            Some("w1".to_string()),
            json!({"sessionId": "pi-1", "status": "idle"}),
            3_000,
        );

        // Filter by sessionId="pi-1" with max_events=1 -> has_more=true.
        let page1 = bus
            .poll_events_at(
                PollEventsRequest {
                    name: EVENT_TURN_SETTLED.to_string(),
                    arguments: Some(json!({"sessionId": "pi-1"})),
                    cursor: Some(init.cursor.clone()),
                    max_events: Some(1),
                    ..Default::default()
                },
                3_500,
            )
            .expect("page 1");
        assert_eq!(page1.events.len(), 1);
        assert!(page1.has_more);
        assert_eq!(page1.next_poll_ms, POLL_NEXT_ACTIVE_MS);
        assert!(page1.events[0].timestamp.ends_with('Z'));

        // Page 2 with max_age_ms=1000 at t=3500 -> returns seq 3 only.
        let page2 = bus
            .poll_events_at(
                PollEventsRequest {
                    name: EVENT_TURN_SETTLED.to_string(),
                    arguments: Some(json!({"sessionId": "pi-1"})),
                    cursor: Some(page1.cursor),
                    max_age_ms: Some(1_000),
                    ..Default::default()
                },
                3_500,
            )
            .expect("page 2");
        assert_eq!(page2.events.len(), 1);
        assert!(!page2.has_more);

        // Push 2 more events to evict oldest (ring max_events=3 -> oldest becomes seq 3).
        bus.enqueue(
            EVENT_TURN_SETTLED,
            "pi-1".to_string(),
            None,
            json!({"sessionId": "pi-1", "status": "idle"}),
            4_000,
        );
        bus.enqueue(
            EVENT_TURN_SETTLED,
            "pi-1".to_string(),
            None,
            json!({"sessionId": "pi-1", "status": "idle"}),
            5_000,
        );

        let evicted_poll = bus
            .poll_events_at(
                PollEventsRequest {
                    name: EVENT_TURN_SETTLED.to_string(),
                    cursor: Some("boot:0".to_string()),
                    ..Default::default()
                },
                5_000,
            )
            .expect("evicted poll");
        assert!(evicted_poll.truncated);
        assert_eq!(evicted_poll.events.len(), 3);
    }

    fn ui_request(message: &str) -> UiRequestEvent {
        UiRequestEvent {
            session_id: "pi-1".to_string(),
            name: None,
            ui_request_id: "ui-1".to_string(),
            method: "confirm".to_string(),
            title: Some("Review".to_string()),
            message: Some(message.to_string()),
            options: Vec::new(),
            expires_at: "2026-01-01T00:00:00.000Z".to_string(),
        }
    }

    #[test]
    fn oversized_event_preserves_history_and_resets_old_poll_cursor() {
        let bus = EventBus::with_config("boot".to_string(), 2, 1_024, 4);
        bus.publish_ui_request(ui_request("Review the first change."));
        let before_gap = bus.publish_ui_request(ui_request("Review the next change."));
        let before_bytes = {
            let state = lock(&bus.state);
            assert_eq!(state.ring.len(), 2);
            state.ring_bytes
        };

        let gap_cursor = bus.publish_ui_request(ui_request(
            &"Please review this ordinary request. ".repeat(32),
        ));
        {
            let state = lock(&bus.state);
            let retained: Vec<u64> = state.ring.iter().map(|record| record.seq).collect();
            assert_eq!(retained, vec![1, 2]);
            assert_eq!(state.ring_bytes, before_bytes);
            assert!(state.ring_bytes <= bus.max_bytes);
            assert_eq!(state.last_gap_seq, 3);
            assert_eq!(state.latest_seq(), 3);
        }

        let reset = bus
            .poll_events(PollEventsRequest {
                name: EVENT_UI_REQUEST.to_string(),
                cursor: Some(before_gap),
                ..Default::default()
            })
            .expect("reset across skipped event");
        assert!(reset.events.is_empty());
        assert!(reset.truncated);
        assert!(!reset.has_more);
        assert_eq!(reset.cursor, gap_cursor);

        let caught_up = bus
            .poll_events(PollEventsRequest {
                name: EVENT_UI_REQUEST.to_string(),
                cursor: Some(reset.cursor.clone()),
                ..Default::default()
            })
            .expect("poll after reset");
        assert!(caught_up.events.is_empty());
        assert!(!caught_up.truncated);
        assert_eq!(caught_up.cursor, gap_cursor);

        let fresh = bus
            .poll_events(PollEventsRequest {
                name: EVENT_UI_REQUEST.to_string(),
                ..Default::default()
            })
            .expect("fresh poll starts after past gaps");
        assert!(!fresh.truncated);
        assert_eq!(fresh.cursor, gap_cursor);

        let next_cursor = bus.publish_ui_request(ui_request("Review the final change."));
        let next = bus
            .poll_events(PollEventsRequest {
                name: EVENT_UI_REQUEST.to_string(),
                cursor: Some(reset.cursor),
                ..Default::default()
            })
            .expect("normal events after reset");
        assert_eq!(next.events.len(), 1);
        assert_eq!(next.events[0].data["message"], "Review the final change.");
        assert!(!next.truncated);
        assert_eq!(next.cursor, next_cursor);
    }

    #[test]
    fn retained_events_obey_count_and_byte_limits() {
        for (max_events, max_bytes, expected_len) in [(2, 4_096, 2), (64, 512, 1)] {
            let bus = EventBus::with_config("boot".to_string(), max_events, max_bytes, 4);
            for _ in 0..8 {
                bus.publish_ui_request(ui_request("Confirm the next change."));
                let state = lock(&bus.state);
                assert!(state.ring.len() <= max_events);
                assert!(state.ring_bytes <= max_bytes);
                assert_eq!(
                    state.ring_bytes,
                    state.ring.iter().map(|record| record.bytes).sum::<usize>()
                );
                assert_eq!(state.last_gap_seq, 0);
            }
            assert_eq!(lock(&bus.state).ring.len(), expected_len);
        }
    }

    #[tokio::test]
    async fn oversized_event_notifies_live_stream_and_resets_reconnected_stream() {
        use std::time::Duration;
        use tokio::time::timeout;

        let bus = Arc::new(EventBus::with_config("boot".to_string(), 4, 1_024, 4));
        let mut stream = bus
            .subscribe_stream(StreamEventsRequest {
                name: EVENT_UI_REQUEST.to_string(),
                ..Default::default()
            })
            .expect("live stream");
        assert!(!stream.initial_active().truncated);
        let first_cursor = bus.publish_ui_request(ui_request("Review the first change."));
        let Some(StreamItem::Event(first)) = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("first event arrives")
        else {
            panic!("expected first UI event");
        };
        assert_eq!(first.cursor, first_cursor);

        let gap_cursor = bus.publish_ui_request(ui_request(
            &"Please review this ordinary request. ".repeat(32),
        ));
        let next_cursor = bus.publish_ui_request(ui_request("Review the next change."));
        let Some(StreamItem::Active(gap)) = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("gap wakes live stream")
        else {
            panic!("expected explicit gap notice");
        };
        assert!(gap.truncated);
        assert_eq!(gap.cursor, gap_cursor);
        let Some(StreamItem::Event(next)) = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("event after gap arrives")
        else {
            panic!("expected subsequent UI event");
        };
        assert_eq!(next.cursor, next_cursor);
        assert_eq!(next.data["message"], "Review the next change.");

        let mut reconnected = bus
            .subscribe_stream(StreamEventsRequest {
                name: EVENT_UI_REQUEST.to_string(),
                cursor: Some(first_cursor),
                ..Default::default()
            })
            .expect("reconnect with a cursor preceding the gap");
        let active = reconnected.initial_active();
        assert!(active.truncated);
        assert_eq!(active.cursor, next_cursor);
        assert!(reconnected.backlog.is_empty());

        let final_cursor = bus.publish_ui_request(ui_request("Review the final change."));
        let Some(StreamItem::Event(final_event)) =
            timeout(Duration::from_secs(1), reconnected.next())
                .await
                .expect("reconnected stream continues")
        else {
            panic!("expected UI event after reconnect reset");
        };
        assert_eq!(final_event.cursor, final_cursor);
    }

    #[tokio::test]
    async fn overwritten_gap_notice_still_resets_live_stream() {
        use std::time::Duration;
        use tokio::time::timeout;

        let mut bus = EventBus::with_config("boot".to_string(), 4, 512, 4);
        let (tx, _) = broadcast::channel(2);
        bus.tx = tx;
        let bus = Arc::new(bus);
        let mut stream = bus
            .subscribe_stream(StreamEventsRequest {
                name: EVENT_UI_REQUEST.to_string(),
                ..Default::default()
            })
            .expect("live stream");

        // Three ordinary UI messages exceed this deliberately small event budget. The first
        // Gap control item is overwritten in the two-item broadcast queue before it is read.
        let mut latest_cursor = String::new();
        for _ in 0..3 {
            latest_cursor = bus.publish_ui_request(ui_request(
                &"Please review this ordinary request. ".repeat(12),
            ));
        }
        {
            let state = lock(&bus.state);
            assert!(state.ring.is_empty());
            assert_eq!(state.ring_bytes, 0);
            assert_eq!(state.last_gap_seq, 3);
        }
        let Some(StreamItem::Active(reset)) = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("broadcast lag wakes stream")
        else {
            panic!("expected reset after overwritten gap notice");
        };
        assert!(reset.truncated);
        assert_eq!(reset.cursor, latest_cursor);

        let next_cursor = bus.publish_ui_request(ui_request("Review the next change."));
        let Some(StreamItem::Event(next)) = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("normal event after lag reset")
        else {
            panic!("expected UI event after lag reset");
        };
        assert_eq!(next.cursor, next_cursor);
    }

    #[test]
    fn rfc3339_formatting_matches_epoch() {
        assert_eq!(format_rfc3339_ms(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            format_rfc3339_ms(1_700_000_000_123),
            "2023-11-14T22:13:20.123Z"
        );
    }
}
