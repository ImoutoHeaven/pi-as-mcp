//! Non-interactive `pi_cli` harness runner, pre-spawn TUI guard, and update helpers.

use super::HarnessError;
use crate::runtime::{
    PiCommand, RuntimeError, resolve_agent_dir, resolve_pi_command, run_pi_capture,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Minimum allowed `pi_cli` timeout (1 s).
pub const MIN_CLI_TIMEOUT_MS: u64 = 1_000;
/// Maximum allowed `pi_cli` timeout (300 s).
pub const MAX_CLI_TIMEOUT_MS: u64 = 300_000;
/// Default `pi_cli` timeout for general actions (60 s).
pub const DEFAULT_CLI_TIMEOUT_MS: u64 = 60_000;
/// Default `pi_cli` timeout for `install` and `update` actions (180 s).
pub const DEFAULT_INSTALL_UPDATE_TIMEOUT_MS: u64 = 180_000;

/// Supported non-interactive `pi` CLI actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CliAction {
    Install,
    Remove,
    Update,
    List,
    Auth,
    Mcp,
    ListModels,
    Version,
    Help,
}

impl CliAction {
    /// Subcommand or flag token emitted as `argv[0]`.
    pub fn primary_arg(self) -> &'static str {
        match self {
            Self::Install => "install",
            Self::Remove => "remove",
            Self::Update => "update",
            Self::List => "list",
            Self::Auth => "auth",
            Self::Mcp => "mcp",
            Self::ListModels => "--list-models",
            Self::Version => "--version",
            Self::Help => "--help",
        }
    }
}

/// Request parameters for executing a non-interactive `pi` CLI invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliRequest {
    pub action: CliAction,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub agent_dir: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub timeout_ms: Option<u64>,
}

/// Captured result of a non-interactive `pi` CLI invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliOutput {
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub timed_out: bool,
    pub truncated: bool,
}

/// Map a [`CliAction`] and trailing arguments to the `pi` argv vector.
pub fn build_cli_argv(action: CliAction, args: &[String]) -> Vec<String> {
    match action {
        CliAction::Help => vec!["--help".to_string()],
        CliAction::Version => vec!["--version".to_string()],
        CliAction::ListModels
        | CliAction::Install
        | CliAction::Remove
        | CliAction::Update
        | CliAction::List
        | CliAction::Auth
        | CliAction::Mcp => {
            let mut argv = Vec::with_capacity(args.len() + 1);
            argv.push(action.primary_arg().to_string());
            argv.extend(args.iter().cloned());
            argv
        }
    }
}

/// Resolve and clamp a `pi_cli` timeout (`1_000..=300_000` ms).
pub fn resolve_cli_timeout(action: CliAction, timeout_ms: Option<u64>) -> Duration {
    let default_ms = match action {
        CliAction::Update | CliAction::Install => DEFAULT_INSTALL_UPDATE_TIMEOUT_MS,
        _ => DEFAULT_CLI_TIMEOUT_MS,
    };
    Duration::from_millis(
        timeout_ms
            .unwrap_or(default_ms)
            .clamp(MIN_CLI_TIMEOUT_MS, MAX_CLI_TIMEOUT_MS),
    )
}

/// Return `true` when `pi update` does not modify binaries or extensions and therefore
/// can skip session draining (`--help`, `-h`, or catalog-only `--models`).
pub fn is_non_draining_update(args: &[String]) -> bool {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        return true;
    }
    !args.is_empty() && args.iter().all(|a| a == "--models")
}

const AUTH_NON_INTERACTIVE_SUBCOMMANDS: &[&str] =
    &["check", "logout", "print-api-key", "print-bearer-token"];
const MCP_NON_INTERACTIVE_SUBCOMMANDS: &[&str] =
    &["add", "remove", "list", "status", "reconnect", "logout"];

/// Pre-spawn TUI guard blocking interactive commands that hang headless callers.
pub fn validate_cli_request(req: &CliRequest) -> Result<(), HarnessError> {
    match req.action {
        CliAction::Auth
            if has_login_before_subcommand(&req.args, AUTH_NON_INTERACTIVE_SUBCOMMANDS) =>
        {
            Err(HarnessError::InteractiveCommandBlocked {
                command: "pi auth login".to_string(),
                hint: "pi auth login always requires an interactive TTY; use pi_config to edit auth.json (or settings.json / mcp.json) directly.".to_string(),
            })
        }
        CliAction::Mcp
            if has_login_before_subcommand(&req.args, MCP_NON_INTERACTIVE_SUBCOMMANDS) =>
        {
            Err(HarnessError::InteractiveCommandBlocked {
                command: "pi mcp login".to_string(),
                hint: "pi mcp login requires an interactive browser/TTY flow; use pi_config to edit mcp.json (or auth.json / settings.json) directly.".to_string(),
            })
        }
        _ => Ok(()),
    }
}

fn has_login_before_subcommand(args: &[String], allowed_subcommands: &[&str]) -> bool {
    let mut after_double_dash = false;
    for arg in args {
        if !after_double_dash {
            if arg == "--" {
                after_double_dash = true;
                continue;
            }
            if arg.starts_with('-') {
                continue;
            }
        }
        if arg == "login" {
            return true;
        }
        if allowed_subcommands.contains(&arg.as_str()) {
            return false;
        }
    }
    false
}

/// Run a non-interactive `pi` CLI command, resolving `pi` fresh via [`resolve_pi_command`]
/// and propagating `agentDir` via both `--agent-dir` and `PI_CODING_AGENT_DIR`.
pub async fn run_cli(req: &CliRequest) -> Result<CliOutput, HarnessError> {
    validate_cli_request(req)?;
    let agent_dir = resolve_agent_dir(req.agent_dir.as_deref());
    let pi = resolve_pi_command(&agent_dir)?;
    run_cli_with_command(&pi, &agent_dir, req).await
}

/// Run a non-interactive `pi` CLI command against an explicitly resolved [`PiCommand`].
pub async fn run_cli_with_command(
    pi: &PiCommand,
    agent_dir: &Path,
    req: &CliRequest,
) -> Result<CliOutput, HarnessError> {
    validate_cli_request(req)?;
    let argv = build_cli_argv(req.action, &req.args);
    let timeout = resolve_cli_timeout(req.action, req.timeout_ms);

    match run_pi_capture(pi, agent_dir, &argv, req.cwd.as_deref(), &req.env, timeout).await {
        Ok(out) => Ok(CliOutput {
            exit_code: out.status.code(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
            timed_out: false,
            truncated: out.stdout_truncated || out.stderr_truncated,
        }),
        Err(RuntimeError::Timeout {
            stdout,
            stderr,
            stdout_truncated,
            stderr_truncated,
            ..
        }) => Ok(CliOutput {
            exit_code: None,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
            timed_out: true,
            truncated: stdout_truncated || stderr_truncated,
        }),
        Err(err) => Err(HarnessError::Runtime(err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(action: CliAction, args: &[&str]) -> CliRequest {
        CliRequest {
            action,
            args: args.iter().map(|s| (*s).to_string()).collect(),
            cwd: None,
            agent_dir: None,
            env: BTreeMap::new(),
            timeout_ms: None,
        }
    }

    #[test]
    fn tui_guard_blocks_interactive_commands_and_allows_non_interactive() {
        for blocked in [
            req(CliAction::Auth, &["login"]),
            req(CliAction::Auth, &["login", "--no-browser"]),
            req(CliAction::Auth, &["login", "--api-key"]),
            req(CliAction::Auth, &["--no-browser", "login"]),
            req(CliAction::Auth, &["--agent-dir", "/tmp/a", "login"]),
            req(CliAction::Auth, &["--provider", "openai", "login"]),
            req(CliAction::Mcp, &["login", "foo"]),
            req(CliAction::Mcp, &["--scope", "project", "login", "srv"]),
        ] {
            match validate_cli_request(&blocked) {
                Err(HarnessError::InteractiveCommandBlocked { hint, .. }) => {
                    assert!(
                        hint.contains("pi_config"),
                        "hint should mention pi_config: {hint}"
                    );
                }
                other => panic!("expected {blocked:?} to be blocked, got {other:?}"),
            }
        }

        for allowed in [
            req(CliAction::Auth, &["check"]),
            req(
                CliAction::Auth,
                &["check", "--provider", "openai", "--json"],
            ),
            req(CliAction::Auth, &["check", "--provider", "login"]),
            req(CliAction::Mcp, &["list"]),
            req(CliAction::Mcp, &["add", "my-srv", "https://example.com"]),
            req(CliAction::Mcp, &["add", "config", "https://example.com"]),
            req(CliAction::Mcp, &["add", "login", "https://example.com"]),
            req(CliAction::Install, &["npm:pi-mcp-adapter"]),
            req(CliAction::Version, &[]),
            req(CliAction::Help, &[]),
        ] {
            if let Err(err) = validate_cli_request(&allowed) {
                panic!("expected {allowed:?} to be allowed, got {err:?}");
            }
        }
    }

    #[test]
    fn non_draining_update_detection() {
        let s = |xs: &[&str]| xs.iter().map(|x| (*x).to_string()).collect::<Vec<_>>();
        assert!(is_non_draining_update(&s(&["--help"])));
        assert!(is_non_draining_update(&s(&["-h"])));
        assert!(is_non_draining_update(&s(&["self", "--help"])));
        assert!(is_non_draining_update(&s(&["--models"])));

        assert!(!is_non_draining_update(&s(&[])));
        assert!(!is_non_draining_update(&s(&["self"])));
        assert!(!is_non_draining_update(&s(&["npm:pi-mcp-adapter"])));
        assert!(!is_non_draining_update(&s(&["--models", "self"])));
    }

    #[test]
    fn argv_mapping_and_timeout_clamping() {
        let s = |xs: &[&str]| xs.iter().map(|x| (*x).to_string()).collect::<Vec<_>>();
        assert_eq!(
            build_cli_argv(CliAction::Help, &s(&["ignored"])),
            s(&["--help"])
        );
        assert_eq!(
            build_cli_argv(CliAction::Version, &s(&["ignored"])),
            s(&["--version"])
        );
        assert_eq!(
            build_cli_argv(CliAction::ListModels, &s(&["--json"])),
            s(&["--list-models", "--json"])
        );
        assert_eq!(
            build_cli_argv(CliAction::Install, &s(&["npm:pkg"])),
            s(&["install", "npm:pkg"])
        );
        assert_eq!(
            build_cli_argv(CliAction::Mcp, &s(&["list"])),
            s(&["mcp", "list"])
        );

        assert_eq!(
            resolve_cli_timeout(CliAction::Update, None),
            Duration::from_millis(180_000)
        );
        assert_eq!(
            resolve_cli_timeout(CliAction::Install, None),
            Duration::from_millis(180_000)
        );
        assert_eq!(
            resolve_cli_timeout(CliAction::List, None),
            Duration::from_millis(60_000)
        );
        assert_eq!(
            resolve_cli_timeout(CliAction::List, Some(10)),
            Duration::from_millis(1_000)
        );
        assert_eq!(
            resolve_cli_timeout(CliAction::Update, Some(999_999)),
            Duration::from_millis(300_000)
        );
    }
}
