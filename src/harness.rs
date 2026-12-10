//! Non-interactive `pi_cli` harness runner and `agentDir`-confined `pi_config` file operations.
//!
//! Depends on `crate::runtime` only (zero `rmcp` imports).

mod cli;
mod config;

use crate::runtime::RuntimeError;
use std::fmt;

pub use cli::{
    CliAction, CliOutput, CliRequest, DEFAULT_CLI_TIMEOUT_MS, DEFAULT_INSTALL_UPDATE_TIMEOUT_MS,
    MAX_CLI_TIMEOUT_MS, MIN_CLI_TIMEOUT_MS, build_cli_argv, is_non_draining_update,
    resolve_cli_timeout, run_cli, run_cli_with_command, validate_cli_request,
};
pub use config::{
    ConfigDeleteResult, ConfigEdit, ConfigEntry, ConfigEntryKind, ConfigInfo, ConfigListResult,
    ConfigReadResult, ConfigWriteResult, DEFAULT_LIST_DEPTH, DEFAULT_LIST_MAX_ENTRIES,
    MAX_READ_BYTES, MAX_READ_LINES, config_delete, config_edit, config_info, config_list,
    config_read, config_write, is_strict_json_config_path,
};

/// Errors returned by `pi_cli` and `pi_config` harness operations.
#[derive(Debug)]
pub enum HarnessError {
    /// A `pi_cli` invocation was blocked because it requires an interactive TTY/TUI.
    InteractiveCommandBlocked { command: String, hint: String },
    /// A `pi_config` path attempted to escape `agentDir`.
    PathEscape { path: String, reason: String },
    /// Target file or directory was not found inside `agentDir`.
    NotFound { path: String },
    /// Caller supplied invalid input (e.g. empty edit list, deleting `agentDir` root).
    InvalidInput(String),
    /// Target path is not a regular file (or not a directory where a directory is required).
    NotARegularFile { path: String },
    /// Target path is not a directory.
    NotADirectory { path: String },
    /// Target file has multiple hard links and cannot be atomically replaced safely.
    MultipleHardLinks { path: String, links: u64 },
    /// File contents are not valid UTF-8.
    InvalidUtf8 { path: String },
    /// Top-level JSON config file failed strict JSON validation (and `force` was false).
    InvalidJson { path: String, reason: String },
    /// Optimistic concurrency check (`expectedSha256`) failed.
    Sha256Mismatch {
        path: String,
        expected: String,
        actual: String,
    },
    /// One or more hunks in `config_edit` failed validation; the file was left untouched.
    EditFailed { path: String, errors: Vec<String> },
    /// Underlying runtime error from spawning or resolving `pi`.
    Runtime(RuntimeError),
    /// Underlying filesystem I/O error.
    Io(std::io::Error),
}

impl fmt::Display for HarnessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InteractiveCommandBlocked { command, hint } => {
                write!(f, "interactive command blocked (`{command}`): {hint}")
            }
            Self::PathEscape { path, reason } => {
                write!(f, "path escapes agentDir (`{path}`): {reason}")
            }
            Self::NotFound { path } => write!(f, "path not found in agentDir: `{path}`"),
            Self::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
            Self::NotARegularFile { path } => {
                write!(f, "target is not a regular file: `{path}`")
            }
            Self::NotADirectory { path } => write!(f, "target is not a directory: `{path}`"),
            Self::MultipleHardLinks { path, links } => write!(
                f,
                "cannot atomically replace `{path}`: file has {links} hard links"
            ),
            Self::InvalidUtf8 { path } => write!(f, "file is not valid UTF-8: `{path}`"),
            Self::InvalidJson { path, reason } => write!(
                f,
                "strict JSON validation failed for `{path}`: {reason} (pass force=true to override)"
            ),
            Self::Sha256Mismatch {
                path,
                expected,
                actual,
            } => write!(
                f,
                "sha256 mismatch for `{path}`: expected {expected}, actual {actual}"
            ),
            Self::EditFailed { path, errors } => {
                write!(
                    f,
                    "edit failed for `{path}` ({} error(s)): {}",
                    errors.len(),
                    errors.join("; ")
                )
            }
            Self::Runtime(err) => write!(f, "{err}"),
            Self::Io(err) => write!(f, "I/O error: {err}"),
        }
    }
}

impl std::error::Error for HarnessError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(err) => Some(err),
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<RuntimeError> for HarnessError {
    fn from(value: RuntimeError) -> Self {
        Self::Runtime(value)
    }
}

impl From<std::io::Error> for HarnessError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}
