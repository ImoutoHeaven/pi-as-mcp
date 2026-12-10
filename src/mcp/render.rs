//! Concise plain-text rendering for MCP tool responses (`docs/design.md` §3).

use crate::harness::{
    CliOutput, ConfigDeleteResult, ConfigEntryKind, ConfigInfo, ConfigListResult, ConfigReadResult,
    ConfigWriteResult,
};
use crate::rpc::PendingUiRequest;
use crate::session::{
    CloseSessionOutput, DrainSummary, RpcCallOutput, SessionSummary, StartSessionOutput,
};
use std::fmt::Write as _;

/// Render `pi_session(action="start")` output.
pub(crate) fn render_start_session(out: &StartSessionOutput) -> String {
    let mut buf = String::new();
    let _ = write!(buf, "handle={} state={}", out.handle, out.state.as_str());
    if let Some(name) = &out.name {
        let _ = write!(buf, " name={name}");
    }
    if let Some(model) = &out.model {
        let _ = write!(buf, " model={model}");
    }
    if let Some(thinking) = &out.thinking_level {
        let _ = write!(buf, " thinking={thinking}");
    }
    if let Some(disp) = &out.disposition {
        let _ = write!(buf, " disposition={}", disp.as_str());
    }
    if let Some(pi_sid) = &out.pi_session_id {
        let _ = write!(buf, "\npiSessionId={pi_sid}");
    }
    if let Some(file) = &out.session_file {
        let _ = write!(buf, "\nsessionFile={file}");
    }
    if out.dropped_before_cursor {
        buf.push_str(" [output incomplete: some events were dropped]");
    }
    append_pending_ui(&mut buf, &out.pending_ui);
    if let Some(body) = &out.output {
        if !body.is_empty() {
            buf.push_str("\n\n");
            buf.push_str(body);
        }
        if out.truncated {
            buf.push_str("\n[output truncated; pass a larger maxBytes or use get_messages]");
        }
    }
    buf
}

/// Render `pi_session(action="list")` output.
pub(crate) fn render_session_list(sessions: &[SessionSummary]) -> String {
    if sessions.is_empty() {
        return "No Pi sessions.".to_string();
    }
    let mut buf = String::new();
    for (idx, s) in sessions.iter().enumerate() {
        if idx > 0 {
            buf.push('\n');
        }
        let _ = write!(buf, "{} state={}", s.handle, s.state.as_str());
        if let Some(name) = &s.name {
            let _ = write!(buf, " name={name}");
        }
        if let Some(model) = &s.model {
            let _ = write!(buf, " model={model}");
        }
        if let Some(cwd) = &s.cwd {
            let _ = write!(buf, " cwd={}", cwd.display());
        }
        if s.pending_ui_count > 0 {
            let ids: Vec<&str> = s.pending_ui.iter().map(|u| u.id.as_str()).collect();
            let _ = write!(buf, " pendingUi={} [{}]", s.pending_ui_count, ids.join(","));
        }
        if let Some(code) = s.exit_code {
            let _ = write!(buf, " exitCode={code}");
        }
        if let Some(sig) = s.exit_signal {
            let _ = write!(buf, " signal={sig}");
        }
        if let Some(file) = &s.session_file {
            let _ = write!(buf, " sessionFile={file}");
        }
    }
    buf
}

/// Render `pi_session(action="close" | "kill")` output.
pub(crate) fn render_close_session(action: &str, out: &CloseSessionOutput) -> String {
    let mut buf = String::new();
    let _ = write!(
        buf,
        "session={} action={action} state={}",
        out.session_id,
        out.state.as_str()
    );
    if let Some(name) = &out.name {
        let _ = write!(buf, " name={name}");
    }
    if out.was_suspended {
        buf.push_str(" suspended=removed");
    }
    if let Some(code) = out.exit_code {
        let _ = write!(buf, " exitCode={code}");
    }
    if let Some(sig) = out.exit_signal {
        let _ = write!(buf, " signal={sig}");
    }
    if out.discarded_queued > 0 {
        let _ = write!(buf, " discardedQueued={}", out.discarded_queued);
    }
    if out.dropped_before_cursor {
        buf.push_str(" [output incomplete: some events were dropped]");
    }
    if !out.output.is_empty() {
        buf.push_str("\n\n");
        buf.push_str(&out.output);
    }
    if out.truncated {
        buf.push_str("\n[output truncated]");
    }
    buf
}

/// Render `pi_rpc` output with a single scannable status header followed by body text.
pub(crate) fn render_rpc_output(out: &RpcCallOutput) -> String {
    let mut buf = String::new();
    let _ = write!(buf, "handle={} state={}", out.handle, out.state.as_str());
    if let Some(name) = &out.name {
        let _ = write!(buf, " name={name}");
    }
    if let Some(model) = &out.model {
        let _ = write!(buf, " model={model}");
    }
    if let Some(thinking) = &out.thinking_level {
        let _ = write!(buf, " thinking={thinking}");
    }
    if out.resumed_after_update {
        buf.push_str(" [resumed after update]");
    }
    if out.dropped_before_cursor {
        buf.push_str(" [output incomplete: some events were dropped]");
    }
    if !out.pending_ui.is_empty() {
        let ids: Vec<&str> = out.pending_ui.iter().map(|u| u.id.as_str()).collect();
        let _ = write!(buf, " pendingUi=[{}]", ids.join(","));
    }
    append_pending_ui(&mut buf, &out.pending_ui);
    if !out.text.is_empty() {
        buf.push_str("\n\n");
        buf.push_str(&out.text);
    }
    if out.truncated {
        buf.push_str("\n[output truncated; pass a larger maxBytes or adjust truncate]");
    }
    buf
}

fn append_pending_ui(buf: &mut String, pending: &[PendingUiRequest]) {
    for req in pending {
        let _ = write!(
            buf,
            "\n[ui_request id={} method={}",
            req.id,
            req.method.as_str()
        );
        if let Some(title) = &req.title {
            let _ = write!(buf, " title={title:?}");
        }
        if let Some(msg) = &req.message {
            let _ = write!(buf, " message={msg:?}");
        }
        if !req.options.is_empty() {
            let _ = write!(buf, " options={:?}", req.options);
        }
        if let Some(placeholder) = &req.placeholder {
            let _ = write!(buf, " placeholder={placeholder:?}");
        }
        if let Some(prefill) = &req.prefill {
            let _ = write!(buf, " prefill={prefill:?}");
        }
        buf.push(']');
    }
}

/// Render `pi_cli` output, optionally appending an update drain summary.
pub(crate) fn render_cli_output(
    command_label: &str,
    out: &CliOutput,
    drain: Option<&DrainSummary>,
) -> String {
    let mut buf = String::new();
    let status = if out.timed_out {
        "timed_out".to_string()
    } else if let Some(code) = out.exit_code {
        format!("exitCode={code}")
    } else {
        "exitCode=unknown".to_string()
    };
    let _ = write!(buf, "command=`{command_label}` {status}");
    if out.truncated {
        buf.push_str(" [truncated]");
    }

    if let Some(summary) = drain {
        let _ = write!(
            buf,
            "\ndrain: suspended={} nonResumable={} discardedQueued={} cancelledUi={}",
            summary.suspended.len(),
            summary.non_resumable.len(),
            summary.total_discarded_queued,
            summary.cancelled_ui_count
        );
        for s in &summary.suspended {
            let label = s.name.as_deref().unwrap_or(&s.session_id);
            let _ = write!(
                buf,
                "\n  suspended {label} ({}) sessionFile={}",
                s.session_id,
                s.session_file.as_deref().unwrap_or("<none>")
            );
        }
        for s in &summary.non_resumable {
            let label = s.name.as_deref().unwrap_or(&s.session_id);
            let _ = write!(buf, "\n  closed(non-resumable) {label} ({})", s.session_id);
        }
    }

    if !out.stdout.trim().is_empty() {
        buf.push_str("\n\n");
        buf.push_str(out.stdout.trim_end());
    }
    if !out.stderr.trim().is_empty() {
        buf.push_str("\n\n[stderr]\n");
        buf.push_str(out.stderr.trim_end());
    }
    buf
}

/// Render `pi_config(action="info")` output.
pub(crate) fn render_config_info(
    info: &ConfigInfo,
    pi_version: Option<&str>,
    daemon_mode: bool,
) -> String {
    let mut buf = String::new();
    let _ = writeln!(buf, "agentDir={}", info.agent_dir.display());
    let _ = writeln!(buf, "sessionDir={}", info.session_dir.display());
    let _ = writeln!(
        buf,
        "piPath={}",
        info.pi_path
            .as_ref()
            .map_or_else(|| "<not found>".to_string(), |p| p.display().to_string())
    );
    let _ = writeln!(buf, "piVersion={}", pi_version.unwrap_or("<unavailable>"));
    let _ = write!(
        buf,
        "daemonMode={}",
        if daemon_mode { "daemon" } else { "stdio" }
    );
    buf
}

/// Render `pi_config(action="list")` output.
pub(crate) fn render_config_list(res: &ConfigListResult) -> String {
    let mut buf = if res.entries.is_empty() {
        "No entries returned.".to_string()
    } else {
        String::new()
    };
    for (idx, entry) in res.entries.iter().enumerate() {
        if idx > 0 {
            buf.push('\n');
        }
        match entry.kind {
            ConfigEntryKind::Dir => {
                let _ = write!(buf, "{}/", entry.path);
            }
            ConfigEntryKind::Symlink => {
                let _ = write!(buf, "{}@", entry.path);
            }
            ConfigEntryKind::File => {
                if let Some(size) = entry.size {
                    let _ = write!(buf, "{} ({size} bytes)", entry.path);
                } else {
                    buf.push_str(&entry.path);
                }
            }
        }
    }
    if res.truncated {
        buf.push_str("\n[listing truncated; pass a larger maxEntries or narrower path]");
    }
    buf
}

/// Render `pi_config(action="read")` output.
pub(crate) fn render_config_read(res: &ConfigReadResult) -> String {
    let mut buf = String::new();
    let _ = write!(
        buf,
        "path={} lines={}..{}/{} bytes={} sha256={}",
        res.path, res.start_line, res.end_line, res.total_lines, res.size_bytes, res.sha256
    );
    if res.truncated {
        buf.push_str(" [truncated]");
    }
    if !res.content.is_empty() {
        buf.push_str("\n\n");
        buf.push_str(&res.content);
    }
    buf
}

/// Render `pi_config(action="write" | "edit")` output.
pub(crate) fn render_config_write(action: &str, res: &ConfigWriteResult) -> String {
    format!(
        "action={action} path={} bytes={} sha256={}",
        res.path, res.bytes_written, res.sha256
    )
}

/// Render `pi_config(action="delete")` output.
pub(crate) fn render_config_delete(res: &ConfigDeleteResult) -> String {
    let kind = match res.kind {
        ConfigEntryKind::File => "file",
        ConfigEntryKind::Dir => "dir",
        ConfigEntryKind::Symlink => "symlink",
    };
    format!("action=delete path={} kind={kind}", res.path)
}
