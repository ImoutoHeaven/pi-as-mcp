//! Turn, compaction, bash, and `extension_ui_request` state machine (`docs/design.md` §§4.2–4.3).

use super::types::{
    PendingUiRequest, PiState, PromptDisposition, RpcError, RpcSnapshot, UiDialogMethod, UiNotice,
    UiResponsePayload,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Result of classifying an incoming `extension_ui_request` record.
#[derive(Debug, Clone)]
pub enum UiRequestClassification {
    /// Blocking dialog enqueued into `pending_ui` with its effective auto-cancel timeout.
    BlockingDialog {
        request: PendingUiRequest,
        effective_timeout: Duration,
    },
    /// Fire-and-forget UI event (`notify`, `setStatus`, `setWidget`, `setTitle`, `set_editor_text`).
    FireAndForget(UiNotice),
    /// Unknown or malformed `extension_ui_request` that should be ignored safely.
    Ignored,
}

/// Outcome of processing a settle-probe `get_state` response.
#[derive(Debug, Clone)]
pub enum SettleProbeOutcome {
    /// Probe ID did not match `probe_in_flight` (a newer prompt/run invalidated it).
    Stale,
    /// Authoritative settle confirmed (`!busy && !compacting && !gate && !isStreaming && !isCompacting && pendingMessageCount == 0`).
    Settled {
        aborted: bool,
        stop_reason: Option<String>,
        error: Option<String>,
        state: PiState,
        pruned_ui_ids: Vec<String>,
    },
    /// Probe succeeded, but Pi or local state is still active or has pending messages.
    StillActive(PiState),
    /// Probe `get_state` failed or returned invalid data.
    Failed,
}

/// Work whose response completes its pending command admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandCompletion {
    Prompt { command: String },
    Compact,
    Bash,
}

/// Pure, synchronously testable RPC session state machine.
#[derive(Debug)]
pub struct RpcState {
    pub busy: bool,
    pub compacting: bool,
    pub gate: bool,
    pub active_bash_ids: BTreeSet<String>,
    pending_prompt_commands: BTreeMap<String, String>,
    pending_compact_ids: BTreeSet<String>,
    pub probe_in_flight: Option<String>,
    pub needs_settle_probe: bool,
    pub last_stop: Option<String>,
    pub last_error: Option<String>,
    pub settled_aborted: bool,
    pub exited: bool,
    pub exit_code: Option<i32>,
    pub exit_signal: Option<i32>,
    pub pi_state: PiState,
    pub pending_ui: BTreeMap<String, PendingUiRequest>,
    pub ui_timeout: Duration,
}

impl RpcState {
    /// Create a new state machine initialized with the handshake [`PiState`] and UI timeout.
    pub fn new(initial_state: PiState, ui_timeout: Duration) -> Self {
        Self {
            busy: initial_state.is_streaming,
            compacting: initial_state.is_compacting,
            gate: false,
            active_bash_ids: BTreeSet::new(),
            pending_prompt_commands: BTreeMap::new(),
            pending_compact_ids: BTreeSet::new(),
            probe_in_flight: None,
            needs_settle_probe: initial_state.is_streaming || initial_state.is_compacting,
            last_stop: None,
            last_error: None,
            settled_aborted: false,
            exited: false,
            exit_code: None,
            exit_signal: None,
            pi_state: initial_state,
            pending_ui: BTreeMap::new(),
            ui_timeout,
        }
    }

    /// Whether any RPC `bash` command is currently active.
    pub fn bash_active(&self) -> bool {
        !self.active_bash_ids.is_empty()
    }

    /// Whether the turn/compaction/bash cycle is completely settled (or the process exited).
    pub fn is_settled(&self) -> bool {
        self.exited
            || (!self.busy
                && !self.compacting
                && !self.gate
                && self.pending_prompt_commands.is_empty()
                && self.pending_compact_ids.is_empty()
                && !self.bash_active()
                && !self.needs_settle_probe)
    }

    /// Whether a settle probe (`get_state`) should be dispatched now.
    pub fn should_send_settle_probe(&self) -> bool {
        !self.exited
            && self.needs_settle_probe
            && !self.busy
            && !self.compacting
            && !self.gate
            && self.pending_prompt_commands.is_empty()
            && self.pending_compact_ids.is_empty()
            && self.probe_in_flight.is_none()
    }

    /// Mark a settle probe with `probe_id` as in flight.
    pub fn mark_probe_in_flight(&mut self, probe_id: String) {
        self.probe_in_flight = Some(probe_id);
    }

    /// Record a `prompt` command's `success` + `disposition` per §4.2.
    pub fn on_prompt_response(&mut self, success: bool, disposition: &PromptDisposition) {
        if !success {
            return;
        }
        match disposition {
            PromptDisposition::Started => {
                // If `agent_start` has not yet arrived, `gate = true` prevents premature settle.
                if !self.busy {
                    self.gate = true;
                }
                self.needs_settle_probe = true;
                self.last_stop = None;
                self.last_error = None;
                self.settled_aborted = false;
                self.probe_in_flight = None;
            }
            PromptDisposition::Queued => {
                self.needs_settle_probe = true;
                self.probe_in_flight = None;
            }
            PromptDisposition::Handled => {
                // Immediate completion; do not set `gate` or wait for `agent_settled`.
            }
            PromptDisposition::Unknown(_) => {}
        }
    }

    /// Register work before its command is enqueued, so callers can safely poll immediately.
    pub fn on_command_queued(&mut self, id: String, command: &str) {
        match command {
            "prompt" | "steer" | "follow_up" => {
                self.pending_prompt_commands.insert(id, command.to_string());
                self.probe_in_flight = None;
            }
            "compact" => {
                self.pending_compact_ids.insert(id);
                self.probe_in_flight = None;
            }
            "bash" => self.on_bash_started(id),
            _ => {}
        }
    }

    /// Clear command admission on its actual response, failed enqueue, or process exit.
    /// Dropping a response waiter does not call this: Pi may still be running the command.
    pub fn on_command_finished(&mut self, id: &str) -> Option<CommandCompletion> {
        if let Some(command) = self.pending_prompt_commands.remove(id) {
            Some(CommandCompletion::Prompt { command })
        } else if self.pending_compact_ids.remove(id) {
            Some(CommandCompletion::Compact)
        } else if self.on_bash_finished(id) {
            Some(CommandCompletion::Bash)
        } else {
            None
        }
    }

    /// Track an in-flight RPC `bash` command by its request ID.
    pub fn on_bash_started(&mut self, id: String) {
        self.active_bash_ids.insert(id);
    }

    /// Mark an in-flight RPC `bash` command finished when its response arrives or send fails.
    /// Returns `true` if `id` was tracked as an active bash command.
    pub fn on_bash_finished(&mut self, id: &str) -> bool {
        self.active_bash_ids.remove(id)
    }

    /// Apply a Pi session event (`agent_start`, `compaction_start`, `message_end`,
    /// `agent_settled`, `compaction_end`, `session_info_changed`, `thinking_level_changed`).
    ///
    /// Returns `true` if the state machine now requires sending a settle probe (`get_state`).
    pub fn on_session_event(&mut self, event: &Value) -> bool {
        let Some(kind) = event.get("type").and_then(Value::as_str) else {
            return false;
        };
        match kind {
            "agent_start" => {
                self.busy = true;
                self.gate = false;
                self.needs_settle_probe = true;
                self.last_stop = None;
                self.last_error = None;
                self.settled_aborted = false;
                self.probe_in_flight = None;
                false
            }
            "compaction_start" => {
                self.compacting = true;
                self.needs_settle_probe = true;
                self.probe_in_flight = None;
                false
            }
            "message_end" => {
                if let Some(msg) = event.get("message")
                    && msg.get("role").and_then(Value::as_str) == Some("assistant")
                {
                    let stop = msg
                        .get("stopReason")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    if stop.as_deref() == Some("error") {
                        self.last_error = msg
                            .get("errorMessage")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .or_else(|| Some("assistant error".to_string()));
                    }
                    self.last_stop = stop;
                }
                false
            }
            "agent_settled" => {
                self.busy = false;
                self.gate = false;
                self.settled_aborted = event
                    .get("aborted")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                self.should_send_settle_probe()
            }
            "compaction_end" => {
                self.compacting = false;
                self.should_send_settle_probe()
            }
            "session_info_changed" => {
                self.pi_state.session_name = event
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                false
            }
            "thinking_level_changed" => {
                if let Some(level) = event.get("level").and_then(Value::as_str) {
                    self.pi_state.thinking_level = Some(level.to_string());
                }
                false
            }
            _ => false,
        }
    }

    /// Process a settle-probe `get_state` response, rejecting stale probes when a new run
    /// started while the probe was in flight (§4.2).
    pub fn on_settle_probe_response(
        &mut self,
        probe_id: &str,
        result: Result<PiState, ()>,
    ) -> SettleProbeOutcome {
        if self.probe_in_flight.as_deref() != Some(probe_id) {
            return SettleProbeOutcome::Stale;
        }
        self.probe_in_flight = None;

        let Ok(state) = result else {
            return SettleProbeOutcome::Failed;
        };

        self.pi_state = state.clone();

        if !self.exited
            && !self.busy
            && !self.compacting
            && !self.gate
            && self.pending_prompt_commands.is_empty()
            && self.pending_compact_ids.is_empty()
            && !state.is_streaming
            && !state.is_compacting
            && state.pending_message_count == 0
        {
            self.needs_settle_probe = false;
            let pruned_ui_ids = self.prune_pending_ui();
            SettleProbeOutcome::Settled {
                aborted: self.settled_aborted,
                stop_reason: self.last_stop.clone(),
                error: self.last_error.clone(),
                state,
                pruned_ui_ids,
            }
        } else {
            SettleProbeOutcome::StillActive(state)
        }
    }

    /// Classify and enqueue an incoming `extension_ui_request` record (§4.3).
    pub fn on_extension_ui_request(
        &mut self,
        event: &Value,
        now: Instant,
        now_system: SystemTime,
    ) -> UiRequestClassification {
        let Some(method_str) = event.get("method").and_then(Value::as_str) else {
            return UiRequestClassification::Ignored;
        };

        if let Some(method) = UiDialogMethod::from_wire(method_str) {
            let Some(id) = event.get("id").and_then(Value::as_str) else {
                return UiRequestClassification::Ignored;
            };
            let request_timeout_ms = event
                .get("timeout")
                .and_then(Value::as_u64)
                .filter(|&ms| ms > 0);
            let effective_timeout = match request_timeout_ms {
                Some(ms) => Duration::from_millis(ms).min(self.ui_timeout),
                None => self.ui_timeout,
            };
            let expires_at = now + effective_timeout;
            let expires_at_epoch_ms = now_system
                .checked_add(effective_timeout)
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map_or(0, |d| d.as_millis() as u64);

            let options = event
                .get("options")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();

            let req = PendingUiRequest {
                id: id.to_string(),
                method,
                title: event
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                message: event
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                options,
                placeholder: event
                    .get("placeholder")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                prefill: event
                    .get("prefill")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                request_timeout_ms,
                expires_at,
                expires_at_epoch_ms,
            };
            self.pending_ui.insert(req.id.clone(), req.clone());
            return UiRequestClassification::BlockingDialog {
                request: req,
                effective_timeout,
            };
        }

        if matches!(
            method_str,
            "notify" | "setStatus" | "setWidget" | "setTitle" | "set_editor_text"
        ) {
            return UiRequestClassification::FireAndForget(UiNotice {
                id: event.get("id").and_then(Value::as_str).map(str::to_string),
                method: method_str.to_string(),
                raw: event.clone(),
            });
        }

        UiRequestClassification::Ignored
    }

    /// Atomically validate and claim ownership of a pending blocking UI request for `ui_respond`.
    ///
    /// Returns `Ok((request, wire_record))` only to the single winner. If the payload type does
    /// not match the dialog method, returns `Err(InvalidUiResponse)` without removing the entry.
    pub fn claim_ui_for_response(
        &mut self,
        id: &str,
        payload: &UiResponsePayload,
    ) -> Result<(PendingUiRequest, Value), RpcError> {
        let Some(existing) = self.pending_ui.get(id) else {
            return Err(RpcError::UiRequestExpiredOrAnswered { id: id.to_string() });
        };
        let wire = payload.to_wire_record(id, existing.method)?;
        let claimed = self
            .pending_ui
            .remove(id)
            .ok_or_else(|| RpcError::UiRequestExpiredOrAnswered { id: id.to_string() })?;
        Ok((claimed, wire))
    }

    /// Atomically claim ownership of a pending blocking UI request for timeout/auto-cancel.
    pub fn claim_ui_for_cancel(&mut self, id: &str) -> Option<PendingUiRequest> {
        self.pending_ui.remove(id)
    }

    /// Atomically claim all currently pending blocking UI requests (e.g. during graceful drain).
    pub fn claim_all_pending_ui(&mut self) -> Vec<PendingUiRequest> {
        let mut out = Vec::with_capacity(self.pending_ui.len());
        while let Some((_, req)) = self.pending_ui.pop_first() {
            out.push(req);
        }
        out
    }

    /// Prune all remaining `pending_ui` entries (called on turn settle or process exit).
    pub fn prune_pending_ui(&mut self) -> Vec<String> {
        let ids: Vec<String> = self.pending_ui.keys().cloned().collect();
        self.pending_ui.clear();
        ids
    }

    /// Apply the initial `get_state` handshake result to the state machine.
    pub fn apply_handshake_state(&mut self, state: PiState) {
        self.busy = state.is_streaming;
        self.compacting = state.is_compacting;
        self.needs_settle_probe = state.is_streaming || state.is_compacting;
        self.pi_state = state;
    }

    /// Update tracked [`PiState`] from an explicit `get_state` call.
    pub fn update_pi_state(&mut self, state: PiState) {
        self.pi_state = state;
    }

    /// Mark the Pi child process as exited and prune all active flags and pending UI requests.
    pub fn mark_exited(&mut self, exit_code: Option<i32>, exit_signal: Option<i32>) -> Vec<String> {
        self.exited = true;
        self.exit_code = exit_code;
        self.exit_signal = exit_signal;
        self.busy = false;
        self.compacting = false;
        self.gate = false;
        self.active_bash_ids.clear();
        self.pending_prompt_commands.clear();
        self.pending_compact_ids.clear();
        self.probe_in_flight = None;
        self.needs_settle_probe = false;
        self.prune_pending_ui()
    }

    /// Produce an immutable [`RpcSnapshot`] for callers.
    pub fn snapshot(&self) -> RpcSnapshot {
        RpcSnapshot {
            busy: self.busy,
            compacting: self.compacting || !self.pending_compact_ids.is_empty(),
            gate: self.gate || !self.pending_prompt_commands.is_empty(),
            bash_active: self.bash_active(),
            probe_in_flight: self.probe_in_flight.is_some(),
            needs_settle_probe: self.needs_settle_probe,
            last_stop: self.last_stop.clone(),
            last_error: self.last_error.clone(),
            settled_aborted: self.settled_aborted,
            exited: self.exited,
            exit_code: self.exit_code,
            exit_signal: self.exit_signal,
            pi_state: self.pi_state.clone(),
            pending_ui: self.pending_ui.values().cloned().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn idle_pi_state() -> PiState {
        PiState {
            is_streaming: false,
            is_compacting: false,
            pending_message_count: 0,
            session_id: Some("s1".to_string()),
            session_file: Some("/tmp/s1.jsonl".to_string()),
            ..PiState::default()
        }
    }

    #[test]
    fn prompt_dispositions_started_handled_and_queued() {
        let mut st = RpcState::new(idle_pi_state(), Duration::from_secs(120));

        // 1. "handled" completes immediately without setting gate or needing settle probe.
        st.on_prompt_response(true, &PromptDisposition::Handled);
        assert!(!st.gate);
        assert!(!st.needs_settle_probe);
        assert!(st.is_settled());

        // 2. "started" sets gate=true and needs_settle_probe=true.
        st.on_prompt_response(true, &PromptDisposition::Started);
        assert!(st.gate);
        assert!(st.needs_settle_probe);
        assert!(!st.is_settled());
        assert!(!st.should_send_settle_probe());

        // 3. agent_start clears gate and sets busy=true.
        assert!(!st.on_session_event(&json!({"type": "agent_start"})));
        assert!(st.busy);
        assert!(!st.gate);

        // 4. "queued" while busy keeps needs_settle_probe and invalidates any probe.
        st.on_prompt_response(true, &PromptDisposition::Queued);
        assert!(st.busy);
        assert!(st.needs_settle_probe);

        // 5. message_end captures assistant stopReason + errorMessage.
        st.on_session_event(&json!({
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "error",
                "errorMessage": "rate limit"
            }
        }));
        assert_eq!(st.last_stop.as_deref(), Some("error"));
        assert_eq!(st.last_error.as_deref(), Some("rate limit"));

        // 6. agent_settled triggers settle probe.
        assert!(st.on_session_event(&json!({"type": "agent_settled", "aborted": false})));
        assert!(!st.busy);
        assert!(!st.gate);
        st.mark_probe_in_flight("rpc-9".to_string());

        // 7. Authoritative get_state settles the turn.
        let outcome = st.on_settle_probe_response("rpc-9", Ok(idle_pi_state()));
        assert!(matches!(
            outcome,
            SettleProbeOutcome::Settled {
                aborted: false,
                stop_reason: Some(ref sr),
                error: Some(ref err),
                ..
            } if sr == "error" && err == "rate limit"
        ));
        assert!(st.is_settled());
    }

    #[test]
    fn stale_settle_probe_rejected_when_new_prompt_starts() {
        let mut st = RpcState::new(idle_pi_state(), Duration::from_secs(120));

        st.on_prompt_response(true, &PromptDisposition::Started);
        st.on_session_event(&json!({"type": "agent_start"}));
        assert!(st.on_session_event(&json!({"type": "agent_settled", "aborted": false})));
        st.mark_probe_in_flight("rpc-probe-1".to_string());

        // Before rpc-probe-1 responds, a new prompt starts!
        st.on_prompt_response(true, &PromptDisposition::Started);
        assert!(st.gate);
        assert!(st.probe_in_flight.is_none());

        // Now the stale rpc-probe-1 response arrives: must be rejected as Stale!
        let outcome = st.on_settle_probe_response("rpc-probe-1", Ok(idle_pi_state()));
        assert!(matches!(outcome, SettleProbeOutcome::Stale));
        assert!(!st.is_settled());
    }

    #[test]
    fn settle_probe_rejects_when_pending_messages_remain() {
        let mut st = RpcState::new(idle_pi_state(), Duration::from_secs(120));
        st.on_prompt_response(true, &PromptDisposition::Started);
        st.on_session_event(&json!({"type": "agent_start"}));
        assert!(st.on_session_event(&json!({"type": "agent_settled", "aborted": false})));
        st.mark_probe_in_flight("rpc-probe-2".to_string());

        let mut busy_state = idle_pi_state();
        busy_state.pending_message_count = 1;
        let outcome = st.on_settle_probe_response("rpc-probe-2", Ok(busy_state));
        assert!(matches!(outcome, SettleProbeOutcome::StillActive(_)));
        assert!(!st.is_settled());
    }

    #[test]
    fn ui_request_deadline_uses_min_timeout_and_atomic_race_ownership() {
        let ui_timeout = Duration::from_secs(120);
        let mut st = RpcState::new(idle_pi_state(), ui_timeout);
        let now = Instant::now();
        let sys = SystemTime::now();

        // Request timeout 5s < ui_timeout 120s -> effective 5s.
        let cls = st.on_extension_ui_request(
            &json!({
                "type": "extension_ui_request",
                "id": "ui-1",
                "method": "confirm",
                "title": "Proceed?",
                "timeout": 5000
            }),
            now,
            sys,
        );
        let UiRequestClassification::BlockingDialog {
            effective_timeout, ..
        } = cls
        else {
            panic!("expected blocking dialog");
        };
        assert_eq!(effective_timeout, Duration::from_secs(5));

        // Request timeout 300s > ui_timeout 120s -> clamped to 120s.
        let cls2 = st.on_extension_ui_request(
            &json!({
                "type": "extension_ui_request",
                "id": "ui-2",
                "method": "input",
                "title": "Name",
                "timeout": 300000
            }),
            now,
            sys,
        );
        let UiRequestClassification::BlockingDialog {
            effective_timeout: t2,
            ..
        } = cls2
        else {
            panic!("expected blocking dialog");
        };
        assert_eq!(t2, Duration::from_secs(120));

        // Invalid payload type on ui-1 does not consume ui-1.
        let bad = st.claim_ui_for_response("ui-1", &UiResponsePayload::Value("yes".into()));
        assert!(matches!(bad, Err(RpcError::InvalidUiResponse(_))));
        assert!(st.pending_ui.contains_key("ui-1"));

        // Timeout wins ui-1 via claim_ui_for_cancel -> subsequent ui_respond loses with UiRequestExpiredOrAnswered.
        assert!(st.claim_ui_for_cancel("ui-1").is_some());
        let late = st.claim_ui_for_response("ui-1", &UiResponsePayload::Confirmed(true));
        assert!(matches!(
            late,
            Err(RpcError::UiRequestExpiredOrAnswered { ref id }) if id == "ui-1"
        ));

        // ui_respond wins ui-2 -> subsequent timeout cancel loses (returns None).
        let won = st
            .claim_ui_for_response("ui-2", &UiResponsePayload::Value("alice".into()))
            .expect("ui_respond wins");
        assert_eq!(
            won.1,
            json!({"type": "extension_ui_response", "id": "ui-2", "value": "alice"})
        );
        assert!(st.claim_ui_for_cancel("ui-2").is_none());

        // Fire-and-forget notify does not enqueue into pending_ui.
        let ff = st.on_extension_ui_request(
            &json!({
                "type": "extension_ui_request",
                "id": "ui-3",
                "method": "notify",
                "message": "done"
            }),
            now,
            sys,
        );
        assert!(matches!(ff, UiRequestClassification::FireAndForget(_)));
        assert!(st.pending_ui.is_empty());
    }
}
