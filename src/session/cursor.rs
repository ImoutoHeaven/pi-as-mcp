//! Per-session bounded `CursorLog` ring buffer, delta deduplication, and UTF-8 truncation
//! (`docs/design.md` §5.1).

use crate::rpc::{PendingUiRequest, UiNotice};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};

/// Fixed per-session in-memory ring buffer cap (16 MiB, §5.1).
pub const CURSOR_LOG_MAX_BYTES: usize = 16 * 1024 * 1024;
/// Minimum response body byte budget.
pub const MIN_MAX_BYTES: usize = 100;
/// Maximum response body byte budget (4 MiB).
pub const MAX_MAX_BYTES: usize = 4_194_304;
/// Default response body byte budget (16 KiB).
pub const DEFAULT_MAX_BYTES: usize = 16_384;

const ENTRY_OVERHEAD_BYTES: usize = 48;
const MAX_ASSISTANT_PREVIEW_BYTES: usize = 240;
const MAX_TOOL_SUMMARY_BYTES: usize = 200;

/// Truncation mode for byte-budgeted response bodies.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TruncateMode {
    #[default]
    HeadTail,
    Head,
    Tail,
}

/// Identifies a reader cursor within a session's [`CursorLog`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ReaderKey {
    /// Default per-`(mcp_session, pi_session)` cursor used when addressed by bare `sessionId` or
    /// `name` alias.
    Default { mcp_session: String },
    /// Explicit `<sessionId>.<reader>` handle for independent multi-reader consumers.
    Explicit { reader_id: String },
}

/// Options for reading a slice from [`CursorLog`].
#[derive(Debug, Clone, Copy)]
pub struct ReadOptions {
    pub from_start: bool,
    pub max_bytes: usize,
    pub truncate: TruncateMode,
    pub include_thinking: bool,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            from_start: false,
            max_bytes: DEFAULT_MAX_BYTES,
            truncate: TruncateMode::HeadTail,
            include_thinking: false,
        }
    }
}

/// Formatted slice prepared by [`CursorLog::peek_slice`] before admission-first cursor commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeekedSlice {
    pub text: String,
    pub truncated: bool,
    pub dropped_before_cursor: bool,
    pub next_seq: u64,
    pub raw_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogEntryKind {
    AssistantText,
    Thinking,
    ToolSummary,
    BashOutput,
    UiNotice,
    SystemNotice,
    OutputGap,
}

#[derive(Debug, Clone)]
struct LogEntry {
    seq: u64,
    kind: LogEntryKind,
    text: String,
    bytes: usize,
    truncated: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct ReaderCursor {
    last_seq: u64,
}

/// Bounded in-memory event log for one Pi session with delta-vs-`message_end` deduplication
/// and per-reader admission-first cursors.
#[derive(Debug)]
pub struct CursorLog {
    max_bytes: usize,
    entries: VecDeque<LogEntry>,
    total_bytes: usize,
    next_seq: u64,
    readers: HashMap<ReaderKey, ReaderCursor>,
    active_assistant_chars: usize,
    active_thinking_chars: usize,
    active_assistant_preview: String,
    preview_pending_space: bool,
    last_assistant_preview: Option<String>,
}

impl Default for CursorLog {
    fn default() -> Self {
        Self::new(CURSOR_LOG_MAX_BYTES)
    }
}

impl CursorLog {
    /// Create a new [`CursorLog`] with the given ring buffer byte cap.
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes: max_bytes.max(256),
            entries: VecDeque::new(),
            total_bytes: 0,
            next_seq: 1,
            readers: HashMap::new(),
            active_assistant_chars: 0,
            active_thinking_chars: 0,
            active_assistant_preview: String::with_capacity(MAX_ASSISTANT_PREVIEW_BYTES + 5),
            preview_pending_space: false,
            last_assistant_preview: None,
        }
    }

    /// Current highest sequence number stored (0 if empty).
    pub fn latest_seq(&self) -> u64 {
        self.next_seq.saturating_sub(1)
    }

    /// Oldest sequence number currently retained in the ring buffer.
    pub fn oldest_seq(&self) -> Option<u64> {
        self.entries.front().map(|e| e.seq)
    }

    /// Total bytes currently accounted in the ring buffer.
    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    /// Preview of the most recent assistant message (for `pi.turn_settled` events).
    pub fn last_assistant_preview(&self) -> Option<&str> {
        self.last_assistant_preview.as_deref()
    }

    /// Initialize or advance a reader cursor to the current `latest_seq` (e.g. at session creation
    /// or prompt boundary).
    pub fn anchor_reader_at_latest(&mut self, reader: ReaderKey) {
        let latest = self.latest_seq();
        let cursor = self.readers.entry(reader).or_default();
        if latest > cursor.last_seq {
            cursor.last_seq = latest;
        }
    }

    /// Ensure a reader exists starting at `0` (used at session creation so the creator's default
    /// cursor sees everything from creation).
    pub fn ensure_reader_at_start(&mut self, reader: ReaderKey) {
        self.readers.entry(reader).or_default();
    }

    /// Release a disconnected MCP client's default cursor, preserving explicit readers.
    pub fn release_default_reader(&mut self, mcp_session_id: &str) {
        self.readers.remove(&ReaderKey::Default {
            mcp_session: mcp_session_id.to_string(),
        });
    }

    /// Returns whether `reader` has any unseen entries in the ring buffer.
    pub fn has_unseen(&self, reader: &ReaderKey) -> bool {
        let last_seq = self.readers.get(reader).map_or(0, |c| c.last_seq);
        self.latest_seq() > last_seq
    }

    /// Ingest a raw Pi session event (`message_update`, `message_end`, `tool_execution_*`,
    /// `bash_execution_update`, `compaction_*`).
    pub fn push_session_event(&mut self, event: &Value) {
        let Some(kind) = event.get("type").and_then(Value::as_str) else {
            return;
        };
        match kind {
            "message_start" => {
                if event
                    .get("message")
                    .and_then(|m| m.get("role"))
                    .and_then(Value::as_str)
                    == Some("assistant")
                {
                    self.active_assistant_chars = 0;
                    self.active_thinking_chars = 0;
                    self.active_assistant_preview.clear();
                    self.preview_pending_space = false;
                }
            }
            "message_update" => {
                if let Some(ame) = event.get("assistantMessageEvent") {
                    let sub_type = ame.get("type").and_then(Value::as_str).unwrap_or("");
                    match sub_type {
                        "text_delta" => {
                            if let Some(delta) = ame.get("delta").and_then(Value::as_str)
                                && !delta.is_empty()
                            {
                                self.active_assistant_chars += delta.chars().count();
                                push_preview_chunk(
                                    &mut self.active_assistant_preview,
                                    &mut self.preview_pending_space,
                                    delta,
                                    MAX_ASSISTANT_PREVIEW_BYTES,
                                );
                                self.push_entry(LogEntryKind::AssistantText, delta.to_string());
                            }
                        }
                        "thinking_delta" => {
                            if let Some(delta) = ame.get("delta").and_then(Value::as_str)
                                && !delta.is_empty()
                            {
                                self.active_thinking_chars += delta.chars().count();
                                self.push_entry(LogEntryKind::Thinking, delta.to_string());
                            }
                        }
                        "toolcall_delta" => {
                            // Coalesced silently; tool calls are rendered concisely on
                            // `tool_execution_start`/`tool_execution_end`.
                        }
                        _ => {}
                    }
                }
            }
            "message_end" => {
                if let Some(msg) = event.get("message")
                    && msg.get("role").and_then(Value::as_str) == Some("assistant")
                {
                    let (full_text, full_thinking) = extract_assistant_content(msg);

                    // Deduplicate assistant text against streamed `text_delta` chunks.
                    if let Some(suffix) = unemitted_suffix(&full_text, self.active_assistant_chars)
                    {
                        self.push_entry(LogEntryKind::AssistantText, suffix.to_string());
                    }

                    // Deduplicate thinking text against streamed `thinking_delta` chunks.
                    if let Some(suffix) =
                        unemitted_suffix(&full_thinking, self.active_thinking_chars)
                    {
                        self.push_entry(LogEntryKind::Thinking, suffix.to_string());
                    }

                    let preview_source = if !full_text.is_empty() {
                        full_text.as_str()
                    } else {
                        self.active_assistant_preview.as_str()
                    };
                    let trimmed = preview_source.trim();
                    if !trimmed.is_empty() {
                        self.last_assistant_preview =
                            Some(compact_preview(trimmed, MAX_ASSISTANT_PREVIEW_BYTES));
                    }

                    self.active_assistant_chars = 0;
                    self.active_thinking_chars = 0;
                    self.active_assistant_preview.clear();
                    self.preview_pending_space = false;
                }
            }
            "tool_execution_start" => {
                let name = event
                    .get("toolName")
                    .and_then(Value::as_str)
                    .unwrap_or("tool");
                let summary = match event.get("args") {
                    Some(args) if !args.is_null() => {
                        let s = compact_json_summary(args, MAX_TOOL_SUMMARY_BYTES);
                        format!("[tool start] {name}: {s}")
                    }
                    _ => format!("[tool start] {name}"),
                };
                self.push_entry(LogEntryKind::ToolSummary, summary);
            }
            "tool_execution_end" => {
                let name = event
                    .get("toolName")
                    .and_then(Value::as_str)
                    .unwrap_or("tool");
                let is_err = event
                    .get("isError")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let status = if is_err { "error" } else { "ok" };
                let detail = event
                    .get("result")
                    .map(|r| compact_tool_result(r, MAX_TOOL_SUMMARY_BYTES))
                    .filter(|s| !s.is_empty());
                let summary = match detail {
                    Some(d) => format!("[tool {status}] {name}: {d}"),
                    None => format!("[tool {status}] {name}"),
                };
                self.push_entry(LogEntryKind::ToolSummary, summary);
            }
            "bash_execution_update" => {
                let chunk = event
                    .get("delta")
                    .or_else(|| event.get("output"))
                    .or_else(|| event.get("chunk"))
                    .and_then(Value::as_str);
                if let Some(text) = chunk
                    && !text.is_empty()
                {
                    self.push_entry(LogEntryKind::BashOutput, text.to_string());
                }
            }
            "compaction_start" => {
                self.push_entry(
                    LogEntryKind::SystemNotice,
                    "[compaction] started".to_string(),
                );
            }
            "compaction_end" => {
                let aborted = event
                    .get("aborted")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let msg = if aborted {
                    "[compaction] aborted"
                } else {
                    "[compaction] completed"
                };
                self.push_entry(LogEntryKind::SystemNotice, msg.to_string());
            }
            _ => {}
        }
    }

    /// Record a fire-and-forget UI notice (`notify`, `setStatus`, `setWidget`, `setTitle`,
    /// `set_editor_text`).
    pub fn push_ui_notice(&mut self, notice: &UiNotice) {
        let msg = notice
            .raw
            .get("message")
            .or_else(|| notice.raw.get("text"))
            .or_else(|| notice.raw.get("title"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let line = if msg.is_empty() {
            format!("[ui {}]", notice.method)
        } else {
            format!("[ui {}] {msg}", notice.method)
        };
        self.push_entry(LogEntryKind::UiNotice, line);
    }

    /// Record a blocking `extension_ui_request` notice in the log.
    pub fn push_ui_request(&mut self, req: &PendingUiRequest) {
        let mut line = format!("[ui request {}] {}", req.id, req.method.as_str());
        if let Some(title) = &req.title {
            line.push_str(": ");
            line.push_str(title);
        }
        if let Some(msg) = &req.message {
            line.push_str(" - ");
            line.push_str(msg);
        }
        if !req.options.is_empty() {
            line.push_str(" [options: ");
            line.push_str(&req.options.join(", "));
            line.push(']');
        }
        self.push_entry(LogEntryKind::UiNotice, line);
    }

    /// Record completion of an RPC `bash` execution.
    pub fn push_bash_completed(
        &mut self,
        success: bool,
        data: Option<&Value>,
        error: Option<&str>,
    ) {
        if let Some(err) = error {
            self.push_entry(LogEntryKind::SystemNotice, format!("[bash error] {err}"));
            return;
        }
        if let Some(code) = data.and_then(|d| d.get("exitCode")).and_then(Value::as_i64) {
            self.push_entry(LogEntryKind::SystemNotice, format!("[bash exit {code}]"));
        } else if !success {
            self.push_entry(LogEntryKind::SystemNotice, "[bash failed]".to_string());
        }
    }

    /// Record the final compact result so callers that timed out can retrieve it with `poll`.
    pub fn push_compaction_completed(
        &mut self,
        success: bool,
        data: Option<&Value>,
        error: Option<&str>,
    ) {
        let text = if let Some(error) = error {
            format!("[compact error] {error}")
        } else if !success {
            "[compact error] operation failed".to_string()
        } else if let Some(data) = data {
            let detail = serde_json::to_string_pretty(data).unwrap_or_else(|_| data.to_string());
            format!("[compact completed]\n{detail}")
        } else {
            "[compact completed]".to_string()
        };
        self.push_entry(LogEntryKind::SystemNotice, text);
    }

    /// Record events lost before reaching this bounded log, preserving a per-reader gap marker.
    pub fn push_gap(&mut self, skipped_events: u64) {
        if skipped_events == 0 {
            return;
        }
        self.push_entry(
            LogEntryKind::OutputGap,
            format!(
                "[output gap] {skipped_events} Pi events were skipped before buffering; output may be incomplete."
            ),
        );
    }

    /// Preserve a rejected prompt-like command for callers that returned before its ACK.
    pub fn push_prompt_failed(&mut self, command: &str, error: &str) {
        self.push_entry(
            LogEntryKind::SystemNotice,
            format!("[{command} error] {error}"),
        );
    }

    /// Phase 1 of admission-first delivery: format the unseen slice for `reader` without
    /// advancing the reader's cursor. Call [`Self::commit_cursor`] only once the response is
    /// ready to return.
    pub fn peek_slice(&self, reader: &ReaderKey, opts: ReadOptions) -> PeekedSlice {
        self.peek_slice_from_seq(reader, opts, 0)
    }

    /// Read after a local prompt boundary without committing the shared reader. A concurrent
    /// reader advance remains authoritative, so previously delivered entries are not replayed.
    pub fn peek_slice_from_seq(
        &self,
        reader: &ReaderKey,
        opts: ReadOptions,
        boundary: u64,
    ) -> PeekedSlice {
        let start_after = if opts.from_start {
            0
        } else {
            self.readers.get(reader).map_or(0, |c| c.last_seq)
        }
        .max(boundary);

        let mut dropped_before_cursor = match self.oldest_seq() {
            Some(oldest) => start_after.saturating_add(1) < oldest,
            None => false,
        };

        let mut rendered = String::new();
        let mut entry_truncated = false;
        let mut prev_kind: Option<LogEntryKind> = None;
        let mut next_seq = start_after;

        let idx = self.entries.partition_point(|e| e.seq <= start_after);
        for entry in self.entries.range(idx..) {
            next_seq = entry.seq;
            dropped_before_cursor |= entry.kind == LogEntryKind::OutputGap;
            if entry.kind == LogEntryKind::Thinking && !opts.include_thinking {
                continue;
            }

            entry_truncated |= entry.truncated;

            // Seamless concatenation for contiguous streaming chunks of the same stream kind;
            // newline separation between distinct blocks.
            let same_stream = matches!(
                (prev_kind, entry.kind),
                (
                    Some(LogEntryKind::AssistantText),
                    LogEntryKind::AssistantText
                ) | (Some(LogEntryKind::Thinking), LogEntryKind::Thinking)
                    | (Some(LogEntryKind::BashOutput), LogEntryKind::BashOutput)
            );
            if !rendered.is_empty() && !same_stream && !rendered.ends_with('\n') {
                rendered.push('\n');
            }
            if entry.kind == LogEntryKind::Thinking && prev_kind != Some(LogEntryKind::Thinking) {
                rendered.push_str("[thinking] ");
            }
            rendered.push_str(&entry.text);
            prev_kind = Some(entry.kind);
        }

        // Advance to latest_seq even if tail entries were thinking-only and filtered out.
        next_seq = next_seq.max(self.latest_seq());

        let raw_bytes = rendered.len();
        let budget = clamp_max_bytes(opts.max_bytes);
        let (text, truncated) = truncate_utf8(&rendered, budget, opts.truncate);

        PeekedSlice {
            text,
            truncated: truncated || entry_truncated,
            dropped_before_cursor,
            next_seq,
            raw_bytes,
        }
    }

    /// Phase 2 of admission-first delivery: commit the reader's cursor after formatting succeeds.
    pub fn commit_cursor(&mut self, reader: ReaderKey, next_seq: u64) {
        let cursor = self.readers.entry(reader).or_default();
        if next_seq > cursor.last_seq {
            cursor.last_seq = next_seq;
        }
    }

    fn push_entry(&mut self, kind: LogEntryKind, text: String) {
        if text.is_empty() {
            return;
        }
        let mut text = text;
        let max_payload = self.max_bytes.saturating_sub(ENTRY_OVERHEAD_BYTES).max(64);
        let truncated = text.len() > max_payload;
        if truncated {
            let cut = text.floor_char_boundary(max_payload);
            // Release the original allocation instead of retaining it behind a shorter length.
            text = text[..cut].to_owned();
        }
        let bytes = text.len().saturating_add(ENTRY_OVERHEAD_BYTES);
        while self.total_bytes.saturating_add(bytes) > self.max_bytes {
            let Some(evicted) = self.entries.pop_front() else {
                break;
            };
            self.total_bytes = self.total_bytes.saturating_sub(evicted.bytes);
        }

        let seq = self.next_seq;
        self.next_seq = seq.saturating_add(1);
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        self.entries.push_back(LogEntry {
            seq,
            kind,
            text,
            bytes,
            truncated,
        });
    }
}

/// Clamp `max_bytes` into `MIN_MAX_BYTES..=MAX_MAX_BYTES` (`100..=4_194_304`).
pub fn clamp_max_bytes(max_bytes: usize) -> usize {
    max_bytes.clamp(MIN_MAX_BYTES, MAX_MAX_BYTES)
}

/// Truncate UTF-8 text to at most `max_bytes` bytes using `floor_char_boundary` /
/// `ceil_char_boundary` so output is always valid UTF-8 and within budget.
pub fn truncate_utf8(text: &str, max_bytes: usize, mode: TruncateMode) -> (String, bool) {
    let budget = clamp_max_bytes(max_bytes);
    if text.len() <= budget {
        return (text.to_string(), false);
    }

    match mode {
        TruncateMode::Head => {
            const MARKER: &str = "\n... [truncated]";
            let keep = budget.saturating_sub(MARKER.len());
            let end = text.floor_char_boundary(keep);
            let mut out = String::with_capacity(end + MARKER.len());
            out.push_str(&text[..end]);
            out.push_str(MARKER);
            (out, true)
        }
        TruncateMode::Tail => {
            const MARKER: &str = "[truncated] ...\n";
            let keep = budget.saturating_sub(MARKER.len());
            let raw_start = text.len().saturating_sub(keep);
            let start = text.ceil_char_boundary(raw_start);
            let mut out = String::with_capacity(MARKER.len() + (text.len() - start));
            out.push_str(MARKER);
            out.push_str(&text[start..]);
            (out, true)
        }
        TruncateMode::HeadTail => {
            const MARKER: &str = "\n... [truncated] ...\n";
            let keep = budget.saturating_sub(MARKER.len());
            let head_keep = keep / 2;
            let tail_keep = keep - head_keep;
            let head_end = text.floor_char_boundary(head_keep);
            let raw_tail_start = text.len().saturating_sub(tail_keep);
            let tail_start = text.ceil_char_boundary(raw_tail_start);
            let mut out = String::with_capacity(
                head_end + MARKER.len() + text.len().saturating_sub(tail_start),
            );
            out.push_str(&text[..head_end]);
            out.push_str(MARKER);
            if tail_start >= head_end {
                out.push_str(&text[tail_start..]);
            }
            (out, true)
        }
    }
}

fn unemitted_suffix(full: &str, emitted_chars: usize) -> Option<&str> {
    let (offset, _) = full.char_indices().nth(emitted_chars)?;
    Some(&full[offset..])
}

fn extract_assistant_content(msg: &Value) -> (String, String) {
    let Some(content) = msg.get("content") else {
        return (String::new(), String::new());
    };
    if let Some(s) = content.as_str() {
        return (s.to_string(), String::new());
    }
    let Some(arr) = content.as_array() else {
        return (String::new(), String::new());
    };
    let mut text = String::new();
    let mut thinking = String::new();
    for block in arr {
        let block_type = block.get("type").and_then(Value::as_str).unwrap_or("");
        match block_type {
            "text" => {
                if let Some(t) = block.get("text").and_then(Value::as_str) {
                    text.push_str(t);
                }
            }
            "thinking" => {
                if let Some(t) = block
                    .get("thinking")
                    .or_else(|| block.get("text"))
                    .and_then(Value::as_str)
                {
                    thinking.push_str(t);
                }
            }
            _ => {}
        }
    }
    (text, thinking)
}

fn push_preview_chunk(
    preview: &mut String,
    pending_space: &mut bool,
    text: &str,
    max_bytes: usize,
) {
    // Keep at most one separator and one UTF-8 scalar past the budget to detect truncation.
    for ch in text.chars() {
        if preview.len() > max_bytes {
            break;
        }
        if ch.is_whitespace() {
            *pending_space = !preview.is_empty();
        } else {
            if *pending_space {
                preview.push(' ');
                *pending_space = false;
            }
            preview.push(ch);
        }
    }
}

fn compact_preview(text: &str, max_bytes: usize) -> String {
    let mut preview = String::with_capacity(max_bytes.saturating_add(5));
    let mut pending_space = false;
    push_preview_chunk(&mut preview, &mut pending_space, text, max_bytes);
    if preview.len() > max_bytes {
        preview.truncate(preview.floor_char_boundary(max_bytes.saturating_sub(3)));
        preview.push_str("...");
    }
    preview
}

fn compact_json_summary(val: &Value, max_bytes: usize) -> String {
    let raw = val.to_string();
    if raw.len() <= max_bytes {
        return raw;
    }
    let cut = raw.floor_char_boundary(max_bytes.saturating_sub(3));
    format!("{}...", &raw[..cut])
}

fn compact_tool_result(val: &Value, max_bytes: usize) -> String {
    if let Some(s) = val.as_str() {
        return compact_preview(s, max_bytes);
    }
    if let Some(arr) = val.get("content").and_then(Value::as_array) {
        let mut combined = String::new();
        for item in arr {
            if let Some(t) = item.get("text").and_then(Value::as_str) {
                if !combined.is_empty() {
                    combined.push(' ');
                }
                combined.push_str(t);
            }
        }
        if !combined.is_empty() {
            return compact_preview(&combined, max_bytes);
        }
    }
    compact_json_summary(val, max_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn delta_vs_message_end_deduplication_and_thinking_filter() {
        let mut log = CursorLog::default();
        let reader = ReaderKey::Default {
            mcp_session: "mcp-1".to_string(),
        };
        log.ensure_reader_at_start(reader.clone());

        log.push_session_event(&json!({
            "type": "message_update",
            "assistantMessageEvent": {"type": "thinking_delta", "delta": "secret reasoning"}
        }));
        log.push_session_event(&json!({
            "type": "message_update",
            "assistantMessageEvent": {"type": "text_delta", "delta": "Hello "}
        }));

        // Mid-turn poll delivers only unseen text (omits thinking by default).
        let mid = log.peek_slice(&reader, ReadOptions::default());
        assert_eq!(mid.text, "Hello ");
        log.commit_cursor(reader.clone(), mid.next_seq);

        log.push_session_event(&json!({
            "type": "message_update",
            "assistantMessageEvent": {"type": "text_delta", "delta": "world"}
        }));
        log.push_session_event(&json!({
            "type": "message_end",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "secret reasoning"},
                    {"type": "text", "text": "Hello world!"}
                ],
                "stopReason": "stop"
            }
        }));

        // Second poll gets only "world!" (no duplicate "Hello ").
        let rest = log.peek_slice(&reader, ReadOptions::default());
        assert_eq!(rest.text, "world!");
        log.commit_cursor(reader.clone(), rest.next_seq);
        assert_eq!(log.last_assistant_preview(), Some("Hello world!"));

        // Explicit reader with include_thinking: true sees thinking + full text without duplicates.
        let reader_with_thinking = ReaderKey::Explicit {
            reader_id: "r2".to_string(),
        };
        let full = log.peek_slice(
            &reader_with_thinking,
            ReadOptions {
                include_thinking: true,
                ..Default::default()
            },
        );
        assert!(full.text.contains("[thinking] secret reasoning"));
        assert!(full.text.contains("Hello world!"));
        assert_eq!(full.text.matches("Hello").count(), 1);
    }

    #[test]
    fn default_cursor_vs_from_start_vs_explicit_reader_and_admission_first_commit() {
        let mut log = CursorLog::default();
        let default_r = ReaderKey::Default {
            mcp_session: "mcp-1".to_string(),
        };
        let explicit_r = ReaderKey::Explicit {
            reader_id: "watcher".to_string(),
        };

        log.push_session_event(&json!({
            "type": "bash_execution_update",
            "delta": "line1\n"
        }));

        // Peek without commit leaves unseen data intact (admission-first invariant).
        let p1 = log.peek_slice(&default_r, ReadOptions::default());
        assert_eq!(p1.text, "line1\n");
        let p2 = log.peek_slice(&default_r, ReadOptions::default());
        assert_eq!(p2.text, "line1\n");
        log.commit_cursor(default_r.clone(), p2.next_seq);

        // After commit, next default poll is empty.
        let p3 = log.peek_slice(&default_r, ReadOptions::default());
        assert_eq!(p3.text, "");

        // `from_start: true` replays retained entries.
        let replay = log.peek_slice(
            &default_r,
            ReadOptions {
                from_start: true,
                ..Default::default()
            },
        );
        assert_eq!(replay.text, "line1\n");

        // Independent explicit reader still sees line1.
        let exp = log.peek_slice(&explicit_r, ReadOptions::default());
        assert_eq!(exp.text, "line1\n");
    }

    #[test]
    fn unicode_deltas_deduplicate_by_character_count_and_reset_each_message() {
        let mut log = CursorLog::default();
        let reader = ReaderKey::Explicit {
            reader_id: "unicode".to_string(),
        };
        let options = ReadOptions {
            include_thinking: true,
            ..Default::default()
        };
        for (kind, delta) in [("thinking_delta", "想🧠"), ("text_delta", "你🙂")] {
            log.push_session_event(&json!({
                "type": "message_update",
                "assistantMessageEvent": {"type": kind, "delta": delta}
            }));
        }
        let first = log.peek_slice(&reader, options);
        assert_eq!(first.text, "[thinking] 想🧠\n你🙂");
        log.commit_cursor(reader.clone(), first.next_seq);

        log.push_session_event(&json!({
            "type": "message_end",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "你🙂好!"},
                    {"type": "thinking", "thinking": "想🧠明"}
                ]
            }
        }));
        let suffix = log.peek_slice(&reader, options);
        assert_eq!(suffix.text, "好!\n[thinking] 明");
        log.commit_cursor(reader.clone(), suffix.next_seq);
        assert_eq!(log.last_assistant_preview(), Some("你🙂好!"));

        log.push_session_event(&json!({
            "type": "message_update",
            "assistantMessageEvent": {"type": "text_delta", "delta": "下🙂"}
        }));
        log.push_session_event(&json!({
            "type": "message_end",
            "message": {"role": "assistant", "content": [{"type": "text", "text": "下🙂次"}]}
        }));
        assert_eq!(log.peek_slice(&reader, options).text, "下🙂次");
    }

    #[test]
    fn long_stream_keeps_only_bounded_preview_and_character_counts() {
        let mut log = CursorLog::new(512);
        let preview_capacity = log.active_assistant_preview.capacity();
        let chunk = "文字🙂 \n".repeat(16);
        for _ in 0..512 {
            for kind in ["text_delta", "thinking_delta"] {
                log.push_session_event(&json!({
                    "type": "message_update",
                    "assistantMessageEvent": {"type": kind, "delta": chunk}
                }));
            }
        }
        assert_eq!(log.active_assistant_chars, chunk.chars().count() * 512);
        assert_eq!(log.active_thinking_chars, chunk.chars().count() * 512);
        assert!(log.total_bytes() <= 512);
        assert!(log.active_assistant_preview.len() <= MAX_ASSISTANT_PREVIEW_BYTES + 5);
        assert_eq!(log.active_assistant_preview.capacity(), preview_capacity);

        // A final event without text still has the bounded streaming preview.
        log.push_session_event(&json!({
            "type": "message_end",
            "message": {"role": "assistant", "content": []}
        }));
        let preview = log.last_assistant_preview().unwrap();
        assert!(preview.starts_with("文字🙂 文字🙂 "));
        assert!(preview.ends_with("..."));
        assert!(preview.len() <= MAX_ASSISTANT_PREVIEW_BYTES);
        assert!(!preview.contains('\n'));
        assert_eq!(log.active_assistant_chars, 0);
        assert_eq!(log.active_thinking_chars, 0);
        assert!(log.active_assistant_preview.is_empty());
        assert_eq!(log.active_assistant_preview.capacity(), preview_capacity);
    }

    #[test]
    fn release_default_reader_preserves_other_clients_and_explicit_readers() {
        let mut log = CursorLog::default();
        log.push_session_event(&json!({
            "type": "bash_execution_update",
            "delta": "output"
        }));
        let active_client = ReaderKey::Default {
            mcp_session: "active".to_string(),
        };
        let explicit = ReaderKey::Explicit {
            reader_id: "persistent".to_string(),
        };
        log.anchor_reader_at_latest(active_client.clone());
        log.anchor_reader_at_latest(explicit.clone());

        for connection in 0..64 {
            let id = format!("daemon-c{connection}");
            log.anchor_reader_at_latest(ReaderKey::Default {
                mcp_session: id.clone(),
            });
            log.release_default_reader(&id);
        }
        log.release_default_reader("already-disconnected");
        assert_eq!(log.readers.len(), 2);
        assert!(
            log.peek_slice(&active_client, ReadOptions::default())
                .text
                .is_empty()
        );
        assert!(
            log.peek_slice(&explicit, ReadOptions::default())
                .text
                .is_empty()
        );
        let disconnected = ReaderKey::Default {
            mcp_session: "daemon-c0".to_string(),
        };
        assert_eq!(
            log.peek_slice(&disconnected, ReadOptions::default()).text,
            "output"
        );
    }

    #[test]
    fn a_local_prompt_boundary_does_not_commit_or_rewind_the_shared_reader() {
        let mut log = CursorLog::default();
        let reader = ReaderKey::Default {
            mcp_session: "prompt".to_string(),
        };
        log.push_session_event(&json!({"type": "bash_execution_update", "output": "old"}));
        let boundary = log.latest_seq();
        log.push_session_event(&json!({"type": "bash_execution_update", "output": "new"}));
        let local = log.peek_slice_from_seq(&reader, ReadOptions::default(), boundary);
        assert_eq!(local.text, "new");
        let uncommitted = log.peek_slice(&reader, ReadOptions::default());
        assert_eq!(uncommitted.text, "oldnew");

        // A concurrent delivered poll advances the shared reader while the prompt awaits ACK.
        log.commit_cursor(reader.clone(), uncommitted.next_seq);
        log.push_session_event(&json!({"type": "bash_execution_update", "output": "later"}));
        let local = log.peek_slice_from_seq(&reader, ReadOptions::default(), boundary);
        assert_eq!(local.text, "later");
        log.commit_cursor(reader.clone(), local.next_seq);
        assert!(
            log.peek_slice(&reader, ReadOptions::default())
                .text
                .is_empty()
        );
    }

    #[test]
    fn compaction_results_survive_async_delivery_and_commit_once() {
        let mut log = CursorLog::new(512);
        let reader = ReaderKey::Default {
            mcp_session: "compact-client".to_string(),
        };
        let data = json!({"tokensBefore": 1800, "summary": "Earlier work"});
        log.push_compaction_completed(true, Some(&data), None);
        let completed = log.peek_slice(&reader, ReadOptions::default());
        let detail = completed
            .text
            .strip_prefix("[compact completed]\n")
            .unwrap();
        assert_eq!(serde_json::from_str::<Value>(detail).unwrap(), data);
        log.commit_cursor(reader.clone(), completed.next_seq);
        assert!(
            log.peek_slice(&reader, ReadOptions::default())
                .text
                .is_empty()
        );

        log.push_compaction_completed(false, None, Some("No model selected"));
        let failed = log.peek_slice(&reader, ReadOptions::default());
        assert_eq!(failed.text, "[compact error] No model selected");
        log.commit_cursor(reader.clone(), failed.next_seq);
        assert!(
            log.peek_slice(&reader, ReadOptions::default())
                .text
                .is_empty()
        );

        log.push_compaction_completed(true, Some(&json!({"summary": "x".repeat(2048)})), None);
        assert!(log.total_bytes() <= 512);
        let clipped = log.peek_slice(&reader, ReadOptions::default());
        assert!(
            clipped.truncated,
            "ring-level entry clipping must remain visible"
        );
        log.commit_cursor(reader.clone(), clipped.next_seq);
        let next = log.peek_slice(&reader, ReadOptions::default());
        assert!(next.text.is_empty());
        assert!(!next.truncated);
    }

    #[test]
    fn oversized_bash_chunk_retains_only_bounded_utf8_allocation() {
        const BUDGET: usize = 256;
        let mut log = CursorLog::new(BUDGET);
        let reader = ReaderKey::Default {
            mcp_session: "bounded-bash".to_string(),
        };
        let chunk = format!("x{}", "🙂".repeat(512));
        log.push_session_event(&json!({
            "type": "bash_execution_update",
            "output": chunk.as_str(),
        }));

        assert_eq!(log.entries.len(), 1);
        let entry = log.entries.front().expect("retained bash chunk");
        assert!(
            entry.text.capacity() + ENTRY_OVERHEAD_BYTES <= BUDGET,
            "retained allocation must fit the ring budget, not only its text length"
        );
        assert!(chunk.starts_with(entry.text.as_str()));
        assert!(entry.text.ends_with('🙂'));
        assert!(entry.text.len() < BUDGET - ENTRY_OVERHEAD_BYTES);
        let retained = entry.text.clone();
        assert!(log.total_bytes() <= BUDGET);

        let first = log.peek_slice(&reader, ReadOptions::default());
        assert_eq!(first.text, retained);
        assert!(first.truncated);
        assert!(!first.dropped_before_cursor);
        log.commit_cursor(reader.clone(), first.next_seq);
        let next = log.peek_slice(&reader, ReadOptions::default());
        assert!(next.text.is_empty());
        assert!(!next.truncated);
    }

    #[test]
    fn event_gap_is_reported_once_per_reader_with_skipped_count() {
        let mut log = CursorLog::new(512);
        let reader = ReaderKey::Default {
            mcp_session: "gap-client".to_string(),
        };
        let observer = ReaderKey::Explicit {
            reader_id: "observer".to_string(),
        };
        log.push_gap(7);
        log.push_session_event(&json!({
            "type": "bash_execution_update",
            "delta": "remaining output"
        }));

        let first = log.peek_slice(&reader, ReadOptions::default());
        assert!(first.dropped_before_cursor);
        assert!(
            first
                .text
                .contains("7 Pi events were skipped before buffering")
        );
        assert!(first.text.contains("remaining output"));
        assert!(log.total_bytes() <= 512);
        log.commit_cursor(reader.clone(), first.next_seq);

        let next = log.peek_slice(&reader, ReadOptions::default());
        assert!(!next.dropped_before_cursor);
        assert!(next.text.is_empty());

        let independent = log.peek_slice(&observer, ReadOptions::default());
        assert!(independent.dropped_before_cursor);
        assert!(independent.text.contains("[output gap]"));
        log.commit_cursor(observer.clone(), independent.next_seq);
        assert!(
            !log.peek_slice(&observer, ReadOptions::default())
                .dropped_before_cursor
        );
    }

    #[test]
    fn event_gap_flag_survives_body_truncation_and_ring_eviction_still_reports_loss() {
        let mut log = CursorLog::new(1024);
        let reader = ReaderKey::Explicit {
            reader_id: "small-response".to_string(),
        };
        log.push_gap(3);
        log.push_session_event(&json!({
            "type": "bash_execution_update",
            "delta": "recent output\n".repeat(24)
        }));
        let tail = log.peek_slice(
            &reader,
            ReadOptions {
                max_bytes: 100,
                truncate: TruncateMode::Tail,
                ..Default::default()
            },
        );
        assert!(tail.truncated);
        assert!(tail.dropped_before_cursor);
        assert!(!tail.text.contains("[output gap]"));
        assert!(tail.text.len() <= 100);
        log.commit_cursor(reader.clone(), tail.next_seq);
        assert!(
            !log.peek_slice(&reader, ReadOptions::default())
                .dropped_before_cursor
        );

        // The existing ring-overwrite signal still applies after the gap was consumed.
        for index in 0..30 {
            log.push_session_event(&json!({
                "type": "bash_execution_update",
                "delta": format!("line {index}: ordinary command output\n")
            }));
        }
        assert!(log.total_bytes() <= 1024);
        let retained = log.peek_slice(&reader, ReadOptions::default());
        assert!(retained.dropped_before_cursor);
        assert!(!retained.text.contains("[output gap]"));
    }

    #[test]
    fn first_read_and_replay_report_a_gap_evicted_from_the_ring() {
        let mut log = CursorLog::new(256);
        let reader = ReaderKey::Default {
            mcp_session: "late-first-read".to_string(),
        };
        log.push_gap(4);
        for index in 0..4 {
            log.push_session_event(&json!({
                "type": "bash_execution_update",
                "delta": format!("retained output {index}\n").repeat(3)
            }));
        }

        let first = log.peek_slice(&reader, ReadOptions::default());
        assert!(first.dropped_before_cursor);
        assert!(!first.text.contains("[output gap]"));
        assert!(log.total_bytes() <= 256);
        log.commit_cursor(reader.clone(), first.next_seq);
        assert!(
            !log.peek_slice(&reader, ReadOptions::default())
                .dropped_before_cursor
        );

        let replay = log.peek_slice(
            &reader,
            ReadOptions {
                from_start: true,
                ..Default::default()
            },
        );
        assert!(replay.dropped_before_cursor);
        assert_eq!(replay.text, first.text);
    }

    #[test]
    fn head_tail_utf8_truncation_respects_char_boundaries_and_budget() {
        let text = "你好世界🌍".repeat(60); // multi-byte UTF-8
        let (out, truncated) = truncate_utf8(&text, 120, TruncateMode::HeadTail);
        assert!(truncated);
        assert!(out.len() <= 120);
        assert!(out.contains("[truncated]"));

        let (head, t_head) = truncate_utf8(&text, 100, TruncateMode::Head);
        assert!(t_head);
        assert!(head.len() <= 100);
        assert!(head.ends_with("[truncated]"));

        let (tail, t_tail) = truncate_utf8(&text, 100, TruncateMode::Tail);
        assert!(t_tail);
        assert!(tail.len() <= 100);
        assert!(tail.starts_with("[truncated]"));
    }

    #[test]
    fn ring_buffer_evicts_oldest_in_o1_within_byte_cap() {
        let mut log = CursorLog::new(512);
        let reader = ReaderKey::Default {
            mcp_session: "mcp-1".to_string(),
        };
        log.ensure_reader_at_start(reader.clone());

        for i in 0..30 {
            log.push_session_event(&json!({
                "type": "bash_execution_update",
                "delta": format!("chunk-{i:02}-01234567890123456789\n")
            }));
        }
        assert!(log.total_bytes() <= 512);
        assert!(log.oldest_seq().unwrap() > 1);
    }
}
