//! Four cohesive MCP tools (`pi_session`, `pi_rpc`, `pi_cli`, `pi_config`) and cross-module
//! orchestration (`docs/design.md` §§2, 3.1–3.4).

use super::PiMcpServer;
use super::render;
use crate::harness::{
    self, CliAction, CliRequest, ConfigEdit, config_delete, config_edit, config_info, config_list,
    config_read, config_write, is_non_draining_update,
};
use crate::rpc::{ImageInput, StreamingBehavior, UiResponsePayload};
use crate::session::{
    DEFAULT_DRAIN_TIMEOUT_MS, RpcAction, SessionStateFilter, StartSessionRequest, TruncateMode,
};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, tool, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

fn text_ok(text: String) -> Result<CallToolResult, ErrorData> {
    Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
}

fn text_err(text: String) -> Result<CallToolResult, ErrorData> {
    Ok(CallToolResult::error(vec![ContentBlock::text(text)]))
}

fn require_non_empty_session<'a>(
    action: &str,
    session: Option<&'a str>,
) -> Result<&'a str, String> {
    session.filter(|s| !s.trim().is_empty()).ok_or_else(|| {
        format!("pi_session(action=\"{action}\") requires `session` (handle, sessionId, or alias)")
    })
}

fn require_message(action: &str, message: Option<String>) -> Result<String, String> {
    message.ok_or_else(|| format!("pi_rpc(action=\"{action}\") requires `message`"))
}

/// Base64 image attachment normalized to Pi's `ImageContent` wire format.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolImageInput {
    /// Base64-encoded image bytes.
    pub data: String,
    /// Image MIME type (e.g. `image/png`, `image/jpeg`).
    pub mime_type: String,
}

impl From<ToolImageInput> for ImageInput {
    fn from(value: ToolImageInput) -> Self {
        Self {
            data: value.data,
            mime_type: value.mime_type,
        }
    }
}

/// Truncation strategy for bounded output bodies.
#[derive(Debug, Clone, Copy, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ToolTruncateMode {
    #[default]
    HeadTail,
    Head,
    Tail,
}

impl From<ToolTruncateMode> for TruncateMode {
    fn from(value: ToolTruncateMode) -> Self {
        match value {
            ToolTruncateMode::HeadTail => Self::HeadTail,
            ToolTruncateMode::Head => Self::Head,
            ToolTruncateMode::Tail => Self::Tail,
        }
    }
}

/// Parameters for `pi_session` (`docs/design.md` §3.1).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PiSessionParams {
    /// Action: `start`, `list`, `close`, or `kill`.
    pub action: String,
    /// Target session handle/id/alias for `close`/`kill`, or `--session <path|id>` for `start`.
    pub session: Option<String>,
    /// Optional unique human-readable alias for `start` (`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`).
    pub name: Option<String>,
    /// Working directory for `start` (defaults to server launch cwd).
    pub cwd: Option<String>,
    /// Model override for `start` (e.g. `provider/id` or `provider/id:thinking`).
    pub model: Option<String>,
    /// Thinking level override for `start`.
    pub thinking: Option<String>,
    /// Explicit Pi `--session-id` for `start`.
    pub session_id: Option<String>,
    /// Fork from an existing Pi session path or ID (`--fork`).
    pub fork: Option<String>,
    /// Disable session file persistence (`--no-session`, default `false`).
    pub no_session: Option<bool>,
    /// Custom Pi session directory (`--session-dir`).
    pub session_dir: Option<String>,
    /// Custom Pi agent configuration directory (`--agent-dir`).
    pub agent_dir: Option<String>,
    /// Project `.pi/` trust approval (`true` -> `--approve`, `false` -> `--no-approve`).
    pub approve: Option<bool>,
    /// Additional Pi CLI flags passed verbatim before `--mode rpc`.
    #[serde(default)]
    pub args: Vec<String>,
    /// Per-session environment variable overrides.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Optional initial prompt to send immediately after `start`.
    pub prompt: Option<String>,
    /// Optional base64 images attached to the initial `prompt`.
    #[serde(default)]
    pub images: Vec<ToolImageInput>,
    /// Startup `get_state` handshake timeout in ms (`1000..=120000`, default `30000`).
    pub start_timeout_ms: Option<u64>,
    /// Wait duration in ms when `prompt` is provided (`0..=240000`, default `30000`).
    pub wait_ms: Option<u64>,
    /// Output body budget in UTF-8 bytes (`100..=4194304`, default `16384`).
    pub max_bytes: Option<usize>,
    /// Output truncation mode: `head_tail` (default), `head`, or `tail`.
    pub truncate: Option<ToolTruncateMode>,
    /// Include reasoning/thinking deltas in output (default `false`).
    pub include_thinking: Option<bool>,
    /// Filter for `list`: `all` (default), `active`, `suspended`, or `exited`.
    pub state: Option<String>,
    /// Maximum sessions returned by `list` (default `50`).
    pub limit: Option<usize>,
    /// Graceful shutdown wait in ms for `close` (default `5000`).
    pub grace_ms: Option<u64>,
}

/// Parameters for `pi_rpc` (`docs/design.md` §3.2).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PiRpcParams {
    /// Target session (`sessionId`, `name` alias, or `<sessionId>.<reader>` handle).
    pub session: String,
    /// Action: `prompt`, `steer`, `follow_up`, `abort`, `clear_queue`, `poll`, `ui_respond`,
    /// `get_state`, `get_messages`, `set_model`, `compact`, `bash`, `abort_bash`, or `raw_rpc`.
    pub action: String,
    /// Message text for `prompt`, `steer`, or `follow_up`.
    pub message: Option<String>,
    /// Optional base64 images for `prompt`, `steer`, or `follow_up`.
    #[serde(default)]
    pub images: Vec<ToolImageInput>,
    /// When prompting during an active run: `steer` or `followUp`.
    pub streaming_behavior: Option<String>,
    /// Long-poll wait duration in ms (`0..=240000`, default `30000`).
    pub wait_ms: Option<u64>,
    /// Output body budget in UTF-8 bytes (`100..=4194304`, default `16384`).
    pub max_bytes: Option<usize>,
    /// Output truncation mode: `head_tail` (default), `head`, or `tail`.
    pub truncate: Option<ToolTruncateMode>,
    /// Include reasoning/thinking deltas (default `false`).
    pub include_thinking: Option<bool>,
    /// For `poll`: replay from the ring buffer's oldest retained entry (default `false`).
    pub from_start: Option<bool>,
    /// For `ui_respond`: pending `extension_ui_request` ID.
    pub ui_request_id: Option<String>,
    /// For `ui_respond` (`select`/`input`/`editor`): chosen string value.
    pub value: Option<String>,
    /// For `ui_respond` (`confirm`): boolean decision.
    pub confirmed: Option<bool>,
    /// For `ui_respond`: cancel the dialog (`true`).
    pub cancelled: Option<bool>,
    /// For `set_model`: provider name.
    pub provider: Option<String>,
    /// For `set_model`: model ID.
    pub model_id: Option<String>,
    /// Optional thinking level to apply immediately after `set_model`.
    pub thinking_level: Option<String>,
    /// Optional custom instructions for `compact`.
    pub custom_instructions: Option<String>,
    /// Shell command for `bash`.
    pub command: Option<String>,
    /// For `bash`: exclude output from conversation context (default `false`).
    pub exclude_from_context: Option<bool>,
    /// For `raw_rpc`: arbitrary Pi RPC JSON command object containing `"type"`.
    pub payload: Option<Value>,
}

/// Parameters for `pi_cli` (`docs/design.md` §3.3).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PiCliParams {
    /// Action: `install`, `remove`, `update`, `list`, `auth`, `mcp`, `help`, `version`,
    /// `list_models`, or `docs`.
    pub action: String,
    /// Arguments passed verbatim after the subcommand/flag.
    #[serde(default)]
    pub args: Vec<String>,
    /// Optional bundled doc filename for `action="docs"` (omit to list all `docs/*.md`).
    pub name: Option<String>,
    /// Working directory (defaults to server launch cwd).
    pub cwd: Option<String>,
    /// Optional `agentDir` override.
    pub agent_dir: Option<String>,
    /// Optional environment variable overrides.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Command timeout in ms (`1000..=300000`, default `60000`; `180000` for `install`/`update`).
    pub timeout_ms: Option<u64>,
    /// Session drain timeout in ms for `action="update"` (`1000..=120000`, default `10000`).
    pub drain_timeout_ms: Option<u64>,
}

/// One exact-match text replacement hunk for `pi_config(action="edit")`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolConfigEdit {
    /// Exact text to find once in the original file.
    pub old_text: String,
    /// Replacement text.
    pub new_text: String,
}

/// Parameters for `pi_config` (`docs/design.md` §3.4).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PiConfigParams {
    /// Action: `info`, `list`, `read`, `write`, `edit`, or `delete`.
    pub action: String,
    /// Path relative to `agentDir` (optional for `list`; required for `read`/`write`/`edit`/`delete`).
    pub path: Option<String>,
    /// Recursion depth for `list` (default `2`; `0` returns no entries).
    pub depth: Option<usize>,
    /// Max entries returned by `list` (default `200`; `0` returns no entries).
    pub max_entries: Option<usize>,
    /// 1-based start line for `read`.
    pub offset: Option<usize>,
    /// Max lines to return for `read` (capped at `2000` lines / `50 KiB`).
    pub limit: Option<usize>,
    /// Full file contents for `write`.
    pub content: Option<String>,
    /// Optional expected `sha256` digest for optimistic concurrency on `write`/`edit`.
    pub expected_sha256: Option<String>,
    /// Override strict JSON validation on top-level Pi JSON config files (default `false`).
    pub force: Option<bool>,
    /// Batch exact-match replacement hunks for `edit`.
    #[serde(default)]
    pub edits: Vec<ToolConfigEdit>,
    /// Optional `agentDir` override.
    pub agent_dir: Option<String>,
}

#[tool_router]
impl PiMcpServer {
    /// Manage long-lived `pi --mode rpc` child sessions (`start`, `list`, `close`, `kill`).
    ///
    /// High-frequency isolation flags for `args`: `--no-extensions`, `--no-mcp`,
    /// `--exclude-tools bash`, `--no-builtin-tools`, `--no-session`, `--approve`.
    /// Note: headless RPC mode skips untrusted project `.pi/` files unless `approve: true`
    /// or configured in `settings.json`.
    /// Reserved flags rejected in `args`: `--mode`, `-p`, `--print`, `-r`, `--resume`,
    /// `--export`, `--help`, `-h`, `--version`, `-v`, `--list-models`, `--tui-mode`, `--`,
    /// and positional prompts/`@file` arguments.
    /// Pass `prompt` + `waitMs` on `start` for one-call ergonomics.
    /// Read `pi://help` and `pi://docs` (or `pi_cli(action="docs")`) for full CLI flags.
    #[tool(name = "pi_session")]
    pub(crate) async fn pi_session(
        &self,
        Parameters(params): Parameters<PiSessionParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let mcp_sid = self.resolve_mcp_session_id(&context);
        match params.action.as_str() {
            "start" => {
                let req = StartSessionRequest {
                    name: params.name,
                    cwd: params.cwd.map(PathBuf::from),
                    model: params.model,
                    thinking: params.thinking,
                    session: params.session,
                    session_id: params.session_id,
                    fork: params.fork,
                    no_session: params.no_session.unwrap_or(false),
                    session_dir: params.session_dir.map(PathBuf::from),
                    agent_dir: params.agent_dir.map(PathBuf::from),
                    approve: params.approve,
                    args: params.args,
                    env: params.env,
                    prompt: params.prompt,
                    images: params.images.into_iter().map(ImageInput::from).collect(),
                    start_timeout_ms: params.start_timeout_ms,
                    wait_ms: params.wait_ms,
                    max_bytes: params.max_bytes,
                    truncate: params.truncate.unwrap_or_default().into(),
                    include_thinking: params.include_thinking.unwrap_or(false),
                };
                tokio::select! {
                    biased;
                    _ = context.ct.cancelled() => text_err("request cancelled".to_string()),
                    result = self.sessions.start_session(&mcp_sid, req) => match result {
                        Ok(out) => text_ok(render::render_start_session(&out)),
                        Err(err) => text_err(err.to_string()),
                    },
                }
            }
            "list" => {
                let filter = match params.state.as_deref().unwrap_or("all") {
                    "all" => SessionStateFilter::All,
                    "active" => SessionStateFilter::Active,
                    "suspended" => SessionStateFilter::Suspended,
                    "exited" => SessionStateFilter::Exited,
                    other => {
                        return text_err(format!(
                            "invalid `state` filter {other:?}; expected `all`, `active`, `suspended`, or `exited`"
                        ));
                    }
                };
                let list = self.sessions.list_sessions(filter, params.limit);
                text_ok(render::render_session_list(&list))
            }
            "close" => {
                let target = match require_non_empty_session("close", params.session.as_deref()) {
                    Ok(t) => t,
                    Err(msg) => return text_err(msg),
                };
                match self
                    .sessions
                    .close_session(&mcp_sid, target, params.grace_ms)
                    .await
                {
                    Ok(out) => text_ok(render::render_close_session("close", &out)),
                    Err(err) => text_err(err.to_string()),
                }
            }
            "kill" => {
                let target = match require_non_empty_session("kill", params.session.as_deref()) {
                    Ok(t) => t,
                    Err(msg) => return text_err(msg),
                };
                match self.sessions.kill_session(&mcp_sid, target).await {
                    Ok(out) => text_ok(render::render_close_session("kill", &out)),
                    Err(err) => text_err(err.to_string()),
                }
            }
            other => text_err(format!(
                "unknown pi_session action {other:?}; expected `start`, `list`, `close`, or `kill`"
            )),
        }
    }

    /// Control a live or suspended Pi RPC session.
    ///
    /// Actions: `prompt`, `steer`, `follow_up`, `abort`, `clear_queue`, `poll`, `ui_respond`,
    /// `get_state`, `get_messages`, `set_model`, `compact`, `bash`, `abort_bash`, `raw_rpc`.
    /// Address `session` by `sessionId`, `name` alias, or `<sessionId>.<reader>` handle.
    /// Suspended sessions resume transparently on the latest `pi` binary.
    /// Use `raw_rpc` with `payload: {"type": ...}` for any additional Pi RPC command; see
    /// `pi://docs/rpc-commands.md` (or `pi_cli(action="docs", name="rpc-commands.md")`).
    #[tool(name = "pi_rpc")]
    pub(crate) async fn pi_rpc(
        &self,
        Parameters(params): Parameters<PiRpcParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let mcp_sid = self.resolve_mcp_session_id(&context);
        let truncate: TruncateMode = params.truncate.unwrap_or_default().into();
        let include_thinking = params.include_thinking.unwrap_or(false);
        let images: Vec<ImageInput> = params.images.into_iter().map(ImageInput::from).collect();

        let action = match params.action.as_str() {
            "prompt" => {
                let message = match require_message("prompt", params.message) {
                    Ok(m) => m,
                    Err(msg) => return text_err(msg),
                };
                let streaming_behavior = match params.streaming_behavior.as_deref() {
                    None => None,
                    Some("steer") => Some(StreamingBehavior::Steer),
                    Some("followUp" | "follow_up") => Some(StreamingBehavior::FollowUp),
                    Some(other) => {
                        return text_err(format!(
                            "invalid `streamingBehavior` {other:?}; expected `steer` or `followUp`"
                        ));
                    }
                };
                RpcAction::Prompt {
                    message,
                    images,
                    streaming_behavior,
                    wait_ms: params.wait_ms,
                    max_bytes: params.max_bytes,
                    truncate,
                    include_thinking,
                }
            }
            "steer" => {
                let message = match require_message("steer", params.message) {
                    Ok(m) => m,
                    Err(msg) => return text_err(msg),
                };
                RpcAction::Steer { message, images }
            }
            "follow_up" => {
                let message = match require_message("follow_up", params.message) {
                    Ok(m) => m,
                    Err(msg) => return text_err(msg),
                };
                RpcAction::FollowUp { message, images }
            }
            "abort" => RpcAction::Abort,
            "clear_queue" => RpcAction::ClearQueue,
            "poll" => RpcAction::Poll {
                wait_ms: params.wait_ms,
                from_start: params.from_start.unwrap_or(false),
                max_bytes: params.max_bytes,
                truncate,
                include_thinking,
            },
            "ui_respond" => {
                let Some(ui_request_id) = params.ui_request_id.filter(|s| !s.trim().is_empty())
                else {
                    return text_err(
                        "pi_rpc(action=\"ui_respond\") requires `uiRequestId`".to_string(),
                    );
                };
                let payload = match build_ui_response_payload(
                    params.value,
                    params.confirmed,
                    params.cancelled,
                ) {
                    Ok(p) => p,
                    Err(msg) => return text_err(msg),
                };
                RpcAction::UiRespond {
                    ui_request_id,
                    payload,
                    wait_ms: params.wait_ms,
                    max_bytes: params.max_bytes,
                    truncate,
                    include_thinking,
                }
            }
            "get_state" => RpcAction::GetState,
            "get_messages" => RpcAction::GetMessages {
                max_bytes: params.max_bytes,
                truncate,
            },
            "set_model" => {
                let Some(provider) = params.provider.filter(|s| !s.trim().is_empty()) else {
                    return text_err(
                        "pi_rpc(action=\"set_model\") requires `provider`".to_string(),
                    );
                };
                let Some(model_id) = params.model_id.filter(|s| !s.trim().is_empty()) else {
                    return text_err("pi_rpc(action=\"set_model\") requires `modelId`".to_string());
                };
                RpcAction::SetModel {
                    provider,
                    model_id,
                    thinking_level: params.thinking_level,
                }
            }
            "compact" => RpcAction::Compact {
                custom_instructions: params.custom_instructions,
                wait_ms: params.wait_ms,
                max_bytes: params.max_bytes,
                truncate,
                include_thinking,
            },
            "bash" => {
                let Some(command) = params.command else {
                    return text_err("pi_rpc(action=\"bash\") requires `command`".to_string());
                };
                RpcAction::Bash {
                    command,
                    exclude_from_context: params.exclude_from_context.unwrap_or(false),
                    wait_ms: params.wait_ms,
                    max_bytes: params.max_bytes,
                    truncate,
                    include_thinking,
                }
            }
            "abort_bash" => RpcAction::AbortBash,
            "raw_rpc" => {
                let Some(payload) = params.payload else {
                    return text_err(
                        "pi_rpc(action=\"raw_rpc\") requires `payload` object with `type`"
                            .to_string(),
                    );
                };
                RpcAction::RawRpc { payload }
            }
            other => {
                return text_err(format!(
                    "unknown pi_rpc action {other:?}; expected one of: prompt, steer, follow_up, abort, clear_queue, poll, ui_respond, get_state, get_messages, set_model, compact, bash, abort_bash, raw_rpc"
                ));
            }
        };

        // Cancel cursor waits before they consume unseen output. Other admitted commands
        // finish their state synchronization even when rmcp discards the cancelled reply.
        let cancel_cursor_wait = matches!(
            &action,
            RpcAction::Prompt { .. }
                | RpcAction::Poll { .. }
                | RpcAction::UiRespond { .. }
                | RpcAction::Compact { .. }
                | RpcAction::Bash { .. }
        );
        let call = self.sessions.rpc_call(&mcp_sid, &params.session, action);
        let result = if cancel_cursor_wait {
            tokio::select! {
                biased;
                _ = context.ct.cancelled() => return text_err("request cancelled".to_string()),
                result = call => result,
            }
        } else {
            call.await
        };
        match result {
            Ok(out) => text_ok(render::render_rpc_output(&out)),
            Err(err) => text_err(err.to_string()),
        }
    }

    /// Run non-interactive `pi` harness CLI subcommands or read bundled Pi docs.
    ///
    /// Actions: `install`, `remove`, `update`, `list`, `auth`, `mcp`, `help`, `version`,
    /// `list_models`, `docs`.
    /// Interactive commands (`config`, `auth login`, `mcp login`) are rejected with a hint to
    /// use `pi_config` instead. Full `update` drains active sessions into resumable suspended
    /// state before upgrading (`--help`/`-h`/`--models` run without draining).
    /// Read `pi://help` and `pi://docs` (or call `action="docs"`) for full CLI details.
    #[tool(name = "pi_cli")]
    pub(crate) async fn pi_cli(
        &self,
        Parameters(params): Parameters<PiCliParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let resolved_agent_dir = self
            .config
            .resolved_agent_dir(params.agent_dir.as_deref().map(Path::new));

        if params.action == "docs" {
            let res = match params.name.as_deref().filter(|s| !s.trim().is_empty()) {
                Some(name) => self
                    .docs
                    .read_doc_with_agent_dir(Some(&resolved_agent_dir), name),
                None => self
                    .docs
                    .list_docs_with_agent_dir(Some(&resolved_agent_dir))
                    .map(|names| names.join("\n")),
            };
            return match res {
                Ok(text) => text_ok(text),
                Err(err) => text_err(err.to_string()),
            };
        }

        if params.action == "config" {
            return text_err(
                "interactive command blocked (`pi config`): pi config requires an interactive TTY; use pi_config to read or edit settings.json, auth.json, models.json, or mcp.json directly.".to_string(),
            );
        }

        let cli_action = match params.action.as_str() {
            "install" => CliAction::Install,
            "remove" => CliAction::Remove,
            "update" => CliAction::Update,
            "list" => CliAction::List,
            "auth" => CliAction::Auth,
            "mcp" => CliAction::Mcp,
            "help" => CliAction::Help,
            "version" => CliAction::Version,
            "list_models" => CliAction::ListModels,
            other => {
                return text_err(format!(
                    "unknown pi_cli action {other:?}; expected install, remove, update, list, auth, mcp, help, version, list_models, or docs"
                ));
            }
        };

        let req = CliRequest {
            action: cli_action,
            args: params.args,
            cwd: params.cwd.map(PathBuf::from),
            agent_dir: Some(resolved_agent_dir),
            env: params.env,
            timeout_ms: params.timeout_ms,
        };

        let cmd_label = format!("pi {}", cli_action.primary_arg());

        if cli_action == CliAction::Update {
            if is_non_draining_update(&req.args) {
                let res = self.run_cli_request(&req).await;
                if req.args.iter().any(|a| a == "--models") {
                    self.docs.invalidate();
                }
                return match res {
                    Ok(out) => text_ok(render::render_cli_output(&cmd_label, &out, None)),
                    Err(err) => text_err(err.to_string()),
                };
            }

            let drain_timeout = Duration::from_millis(
                params
                    .drain_timeout_ms
                    .unwrap_or(DEFAULT_DRAIN_TIMEOUT_MS)
                    .clamp(1_000, 120_000),
            );
            let (guard, drain_summary) = match self.sessions.begin_update_drain(drain_timeout).await
            {
                Ok(pair) => pair,
                Err(err) => return text_err(err.to_string()),
            };

            let cli_res = self.run_cli_request(&req).await;
            self.docs.invalidate();
            drop(guard);

            return match cli_res {
                Ok(out) => text_ok(render::render_cli_output(
                    &cmd_label,
                    &out,
                    Some(&drain_summary),
                )),
                Err(err) => text_err(format!(
                    "{err}\ndrain: suspended={} nonResumable={} (suspended sessions remain resumable)",
                    drain_summary.suspended.len(),
                    drain_summary.non_resumable.len()
                )),
            };
        }

        let res = self.run_cli_request(&req).await;
        if matches!(
            cli_action,
            CliAction::Install | CliAction::Remove | CliAction::Mcp | CliAction::Auth
        ) {
            self.docs.invalidate();
        }
        match res {
            Ok(out) => text_ok(render::render_cli_output(&cmd_label, &out, None)),
            Err(err) => text_err(err.to_string()),
        }
    }

    /// Inspect and edit Pi's resolved `agentDir` configuration (`info`, `list`, `read`, `write`,
    /// `edit`, `delete`).
    ///
    /// Operator-first access: all files inside `agentDir` (`settings.json`, `auth.json`,
    /// `models.json`, `mcp.json`, `extensions/`, `skills/`, `prompts/`, `themes/`) are readable
    /// and writable without redaction or allowlists. Paths escaping `agentDir` are refused.
    /// Top-level Pi JSON files enforce strict JSON validation unless `force: true`. Pass
    /// `expectedSha256` from `read` for optimistic concurrency.
    #[tool(name = "pi_config")]
    pub(crate) async fn pi_config(
        &self,
        Parameters(params): Parameters<PiConfigParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let agent_dir = self
            .config
            .resolved_agent_dir(params.agent_dir.as_deref().map(Path::new));

        match params.action.as_str() {
            "info" => {
                let info = config_info(Some(&agent_dir));
                let version = self
                    .docs
                    .version_with_agent_dir(Some(&agent_dir))
                    .await
                    .ok();
                text_ok(render::render_config_info(
                    &info,
                    version.as_deref(),
                    self.daemon_mode,
                ))
            }
            "list" => {
                match config_list(
                    &agent_dir,
                    params.path.as_deref(),
                    params.depth,
                    params.max_entries,
                ) {
                    Ok(res) => text_ok(render::render_config_list(&res)),
                    Err(err) => text_err(err.to_string()),
                }
            }
            "read" => {
                let Some(path) = params.path.as_deref() else {
                    return text_err("pi_config(action=\"read\") requires `path`".to_string());
                };
                match config_read(&agent_dir, path, params.offset, params.limit) {
                    Ok(res) => text_ok(render::render_config_read(&res)),
                    Err(err) => text_err(err.to_string()),
                }
            }
            "write" => {
                let Some(path) = params.path.as_deref() else {
                    return text_err("pi_config(action=\"write\") requires `path`".to_string());
                };
                let Some(content) = params.content.as_deref() else {
                    return text_err("pi_config(action=\"write\") requires `content`".to_string());
                };
                match config_write(
                    &agent_dir,
                    path,
                    content,
                    params.expected_sha256.as_deref(),
                    params.force.unwrap_or(false),
                ) {
                    Ok(res) => {
                        self.docs.invalidate();
                        text_ok(render::render_config_write("write", &res))
                    }
                    Err(err) => text_err(err.to_string()),
                }
            }
            "edit" => {
                let Some(path) = params.path.as_deref() else {
                    return text_err("pi_config(action=\"edit\") requires `path`".to_string());
                };
                let edits: Vec<ConfigEdit> = params
                    .edits
                    .into_iter()
                    .map(|e| ConfigEdit {
                        old_text: e.old_text,
                        new_text: e.new_text,
                    })
                    .collect();
                match config_edit(
                    &agent_dir,
                    path,
                    &edits,
                    params.expected_sha256.as_deref(),
                    params.force.unwrap_or(false),
                ) {
                    Ok(res) => {
                        self.docs.invalidate();
                        text_ok(render::render_config_write("edit", &res))
                    }
                    Err(err) => text_err(err.to_string()),
                }
            }
            "delete" => {
                let Some(path) = params.path.as_deref() else {
                    return text_err("pi_config(action=\"delete\") requires `path`".to_string());
                };
                match config_delete(&agent_dir, path) {
                    Ok(res) => {
                        self.docs.invalidate();
                        text_ok(render::render_config_delete(&res))
                    }
                    Err(err) => text_err(err.to_string()),
                }
            }
            other => text_err(format!(
                "unknown pi_config action {other:?}; expected info, list, read, write, edit, or delete"
            )),
        }
    }
}

impl PiMcpServer {
    pub(crate) fn build_tool_router() -> rmcp::handler::server::router::tool::ToolRouter<Self> {
        Self::tool_router()
    }

    async fn run_cli_request(
        &self,
        req: &CliRequest,
    ) -> Result<harness::CliOutput, harness::HarnessError> {
        if let Some(cmd) = &self.cli_command_override {
            let dir = self.config.resolved_agent_dir(req.agent_dir.as_deref());
            harness::run_cli_with_command(cmd, &dir, req).await
        } else {
            harness::run_cli(req).await
        }
    }
}

fn build_ui_response_payload(
    value: Option<String>,
    confirmed: Option<bool>,
    cancelled: Option<bool>,
) -> Result<UiResponsePayload, String> {
    let cancel_set = cancelled == Some(true);
    let count =
        usize::from(value.is_some()) + usize::from(confirmed.is_some()) + usize::from(cancel_set);
    if count != 1 {
        return Err(
            "ui_respond requires exactly one of `value`, `confirmed`, or `cancelled: true`"
                .to_string(),
        );
    }
    if cancel_set {
        return Ok(UiResponsePayload::Cancelled);
    }
    if let Some(c) = confirmed {
        return Ok(UiResponsePayload::Confirmed(c));
    }
    Ok(UiResponsePayload::Value(value.unwrap_or_default()))
}
