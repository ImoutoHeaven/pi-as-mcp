//! Host runtime, configuration resolution, per-spawn `pi` discovery, and process trees.
//!
//! Leaf foundation module (`depends on: none`, zero `rmcp` imports).

mod process;

use std::collections::BTreeMap;
use std::env;
use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub use process::{
    CaptureOutput, DEFAULT_CAPTURE_MAX_BYTES, ManagedProcess, run_pi_capture,
    run_pi_capture_bounded, spawn_pi_piped, spawn_pi_piped_with_agent_dir_flag,
};

/// Default auto-cancel timeout for unanswered blocking `extension_ui_request` dialogs (120 s).
pub const DEFAULT_UI_TIMEOUT_MS: u64 = 120_000;

/// Default maximum number of concurrent active Pi RPC child processes.
pub const DEFAULT_MAX_SESSIONS: usize = 32;

const PI_PACKAGE_NAME: &str = "@earendil-works/pi-coding-agent";
const MANAGED_LAUNCHER_FILE: &str = "pi-launcher.js";

/// Errors produced by runtime binary resolution or child process management.
#[derive(Debug)]
pub enum RuntimeError {
    /// Could not locate a `pi` executable via `PI_MCP_BIN` or `PATH`.
    BinaryNotFound { searched: String },
    /// Found a managed `pi-launcher.js`, but `node` could not be located on `PATH`.
    NodeNotFound { launcher: PathBuf },
    /// Explicit `PI_MCP_BIN` or resolved binary is invalid.
    InvalidExecutable { path: PathBuf, reason: String },
    /// Spawning the child process failed.
    SpawnFailed {
        program: PathBuf,
        source: std::io::Error,
    },
    /// OS process-tree ownership setup (e.g. Windows Job Object) failed.
    ProcessTreeSetupFailed { source: std::io::Error },
    /// Terminating the child process tree failed.
    ProcessKillFailed { source: std::io::Error },
    /// Captured command timed out and its process tree was terminated.
    Timeout {
        timeout: Duration,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
        stdout_truncated: bool,
        stderr_truncated: bool,
    },
    /// Underlying I/O error.
    Io(std::io::Error),
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BinaryNotFound { searched } => {
                write!(f, "pi binary not found ({searched})")
            }
            Self::NodeNotFound { launcher } => {
                write!(
                    f,
                    "node executable not found on PATH for managed launcher {}",
                    launcher.display()
                )
            }
            Self::InvalidExecutable { path, reason } => {
                write!(f, "invalid pi executable {}: {reason}", path.display())
            }
            Self::SpawnFailed { program, source } => {
                write!(f, "failed to spawn {}: {source}", program.display())
            }
            Self::ProcessTreeSetupFailed { source } => {
                write!(f, "failed to attach child to OS process tree: {source}")
            }
            Self::ProcessKillFailed { source } => {
                write!(f, "failed to terminate child process tree: {source}")
            }
            Self::Timeout { timeout, .. } => {
                write!(f, "pi command timed out after {}ms", timeout.as_millis())
            }
            Self::Io(err) => write!(f, "runtime I/O error: {err}"),
        }
    }
}

impl std::error::Error for RuntimeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::SpawnFailed { source, .. }
            | Self::ProcessTreeSetupFailed { source }
            | Self::ProcessKillFailed { source }
            | Self::Io(source) => Some(source),
            Self::BinaryNotFound { .. }
            | Self::NodeNotFound { .. }
            | Self::InvalidExecutable { .. }
            | Self::Timeout { .. } => None,
        }
    }
}

impl From<std::io::Error> for RuntimeError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

/// Environment-driven runtime configuration (`docs/design.md` §6.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvConfig {
    /// `PI_MCP_BIN`: explicit path or command name for `pi`.
    pub pi_bin: Option<PathBuf>,
    /// `PI_MCP_AGENT_DIR`: explicit default Pi config directory.
    pub agent_dir: Option<PathBuf>,
    /// `PI_MCP_DAEMON`: whether stdio clients share a persistent local daemon.
    pub daemon: bool,
    /// `PI_MCP_NAMESPACE`: namespace name for shared local daemon grouping.
    pub namespace: Option<String>,
    /// `PI_MCP_HTTP_TOKEN`: whitespace-separated bearer tokens for `--http`.
    pub http_tokens: Vec<String>,
    /// `PI_MCP_HTTP_ALLOW_REMOTE`: allow non-loopback binds or reverse-proxy Host headers.
    pub http_allow_remote: bool,
    /// `PI_MCP_HTTP_STATELESS`: enable legacy stateless HTTP mode without `Mcp-Session-Id`.
    pub http_stateless: bool,
    /// `PI_MCP_UI_TIMEOUT_MS`: max auto-cancel deadline for blocking UI requests.
    pub ui_timeout_ms: u64,
    /// `PI_MCP_MAX_SESSIONS`: max concurrent active Pi RPC sessions.
    pub max_sessions: usize,
}

impl Default for EnvConfig {
    fn default() -> Self {
        Self {
            pi_bin: None,
            agent_dir: None,
            daemon: false,
            namespace: None,
            http_tokens: Vec::new(),
            http_allow_remote: false,
            http_stateless: false,
            ui_timeout_ms: DEFAULT_UI_TIMEOUT_MS,
            max_sessions: DEFAULT_MAX_SESSIONS,
        }
    }
}

impl EnvConfig {
    /// Read runtime configuration from the current process environment.
    pub fn from_env() -> Self {
        Self::from_lookup(|k| env::var_os(k))
    }

    /// Read runtime configuration from an arbitrary environment lookup function.
    pub fn from_lookup<F>(get_env: F) -> Self
    where
        F: Fn(&str) -> Option<OsString>,
    {
        let get_str = |key: &str| -> Option<String> {
            let val = get_env(key)?;
            let s = val.to_string_lossy().trim().to_string();
            (!s.is_empty()).then_some(s)
        };

        let pi_bin = get_str("PI_MCP_BIN").map(|s| expand_tilde_with(Path::new(&s), &get_env));
        let agent_dir =
            get_str("PI_MCP_AGENT_DIR").map(|s| resolve_directory_with(Path::new(&s), &get_env));
        let daemon = get_str("PI_MCP_DAEMON").is_some_and(|v| parse_bool_flag(&v));
        let namespace = get_str("PI_MCP_NAMESPACE");
        let http_tokens = get_str("PI_MCP_HTTP_TOKEN")
            .map(|s| s.split_ascii_whitespace().map(str::to_string).collect())
            .unwrap_or_default();
        let http_allow_remote =
            get_str("PI_MCP_HTTP_ALLOW_REMOTE").is_some_and(|v| parse_bool_flag(&v));
        let http_stateless = get_str("PI_MCP_HTTP_STATELESS").is_some_and(|v| parse_bool_flag(&v));
        let ui_timeout_ms = get_str("PI_MCP_UI_TIMEOUT_MS")
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_UI_TIMEOUT_MS);
        let max_sessions = get_str("PI_MCP_MAX_SESSIONS")
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_SESSIONS);

        Self {
            pi_bin,
            agent_dir,
            daemon,
            namespace,
            http_tokens,
            http_allow_remote,
            http_stateless,
            ui_timeout_ms,
            max_sessions,
        }
    }

    /// Resolve `agentDir` honoring `explicit > PI_MCP_AGENT_DIR > PI_CODING_AGENT_DIR > ~/.pi/agent`.
    pub fn resolved_agent_dir(&self, explicit: Option<&Path>) -> PathBuf {
        if let Some(path) = explicit
            && !path.as_os_str().is_empty()
        {
            return resolve_directory_with(path, &|key| env::var_os(key));
        }
        if let Some(path) = &self.agent_dir {
            return resolve_directory_with(path, &|key| env::var_os(key));
        }
        resolve_agent_dir(None)
    }

    /// Resolve the Pi session directory for the given (or default) `agentDir`.
    pub fn resolved_session_dir(&self, explicit_agent_dir: Option<&Path>) -> PathBuf {
        let agent_dir = self.resolved_agent_dir(explicit_agent_dir);
        resolve_session_dir(&agent_dir)
    }

    /// Blocking `extension_ui_request` auto-cancel timeout as a [`Duration`].
    pub fn ui_timeout(&self) -> Duration {
        Duration::from_millis(self.ui_timeout_ms)
    }
}

fn parse_bool_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Resolve the user's home directory from `USERPROFILE` / `HOME` (Windows prefers `USERPROFILE`,
/// Unix prefers `HOME`).
fn home_dir_with<F>(get_env: &F) -> Option<PathBuf>
where
    F: Fn(&str) -> Option<OsString>,
{
    let order: &[&str] = if cfg!(windows) {
        &["USERPROFILE", "HOME"]
    } else {
        &["HOME", "USERPROFILE"]
    };
    for key in order {
        if let Some(val) = get_env(key)
            && !val.is_empty()
        {
            return Some(PathBuf::from(val));
        }
    }
    None
}

/// Expand a leading `~` (or `~/...`, `~\...`) using `HOME` / `USERPROFILE`.
pub fn expand_tilde(path: &Path) -> PathBuf {
    expand_tilde_with(path, &|k| env::var_os(k))
}

fn expand_tilde_with<F>(path: &Path, get_env: &F) -> PathBuf
where
    F: Fn(&str) -> Option<OsString>,
{
    let Some(s) = path.to_str() else {
        return path.to_path_buf();
    };
    if s == "~" {
        return home_dir_with(get_env).unwrap_or_else(|| path.to_path_buf());
    }
    if let Some(rest) = s.strip_prefix("~/").or_else(|| s.strip_prefix("~\\"))
        && let Some(home) = home_dir_with(get_env)
    {
        return home.join(rest);
    }
    path.to_path_buf()
}

// Directory lookup remains infallible for configuration inspection. Invocation preparation
// repeats absolute() fallibly so a missing launch cwd cannot silently change child path semantics.
fn resolve_directory_with<F>(path: &Path, get_env: &F) -> PathBuf
where
    F: Fn(&str) -> Option<OsString>,
{
    let expanded = expand_tilde_with(path, get_env);
    std::path::absolute(&expanded).unwrap_or(expanded)
}

/// Resolve Pi's `agentDir` with precedence:
/// `explicit` > `PI_MCP_AGENT_DIR` > `PI_CODING_AGENT_DIR` > `~/.pi/agent`.
/// Relative paths are anchored to the server's launch working directory.
pub fn resolve_agent_dir(explicit: Option<&Path>) -> PathBuf {
    resolve_agent_dir_with(explicit, &|k| env::var_os(k))
}

fn resolve_agent_dir_with<F>(explicit: Option<&Path>, get_env: &F) -> PathBuf
where
    F: Fn(&str) -> Option<OsString>,
{
    if let Some(path) = explicit
        && !path.as_os_str().is_empty()
    {
        return resolve_directory_with(path, get_env);
    }
    for key in ["PI_MCP_AGENT_DIR", "PI_CODING_AGENT_DIR"] {
        if let Some(val) = get_env(key) {
            let trimmed = val.to_string_lossy().trim().to_string();
            if !trimmed.is_empty() {
                return resolve_directory_with(Path::new(&trimmed), get_env);
            }
        }
    }
    let home = home_dir_with(get_env).unwrap_or_else(|| PathBuf::from("."));
    resolve_directory_with(&home.join(".pi").join("agent"), get_env)
}

/// Resolve Pi's session directory: `$PI_CODING_AGENT_SESSION_DIR` or `<agent_dir>/sessions`.
pub fn resolve_session_dir(agent_dir: &Path) -> PathBuf {
    resolve_session_dir_with(agent_dir, &|k| env::var_os(k))
}

fn resolve_session_dir_with<F>(agent_dir: &Path, get_env: &F) -> PathBuf
where
    F: Fn(&str) -> Option<OsString>,
{
    if let Some(val) = get_env("PI_CODING_AGENT_SESSION_DIR") {
        let trimmed = val.to_string_lossy().trim().to_string();
        if !trimmed.is_empty() {
            return resolve_directory_with(Path::new(&trimmed), get_env);
        }
    }
    resolve_directory_with(&agent_dir.join("sessions"), get_env)
}

/// Resolved command specification for spawning `pi`.
///
/// Always computed fresh per spawn so `pi update` takes effect immediately without stale
/// versioned paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PiCommand {
    /// Executable passed to `Command::new` (e.g. `node` for managed installs or `pi`).
    pub program: PathBuf,
    /// Arguments prepended before Pi CLI flags (e.g. `["<agentDir>/bin/pi-launcher.js"]`).
    pub prefix_args: Vec<OsString>,
    /// Extra environment variables required by this launcher (e.g. `PI_MANAGED_INSTALL_ROOT`).
    pub extra_env: Vec<(String, String)>,
    /// Human-readable resolved `pi` path (for diagnostics, cache keys, and `pi_config info`).
    pub display_path: PathBuf,
}

impl PiCommand {
    /// Build the full argv and environment map for a `pi` invocation, propagating
    /// `PI_CODING_AGENT_DIR=<agent_dir>` and `--agent-dir <agent_dir>` (unless
    /// `include_agent_dir_flag` is `false` or `args` already specifies `--agent-dir`).
    pub fn prepare_invocation(
        &self,
        agent_dir: &Path,
        args: &[String],
        caller_env: &BTreeMap<String, String>,
        include_agent_dir_flag: bool,
    ) -> Result<(Vec<OsString>, BTreeMap<String, String>), RuntimeError> {
        let mut agent_dir = std::path::absolute(expand_tilde(agent_dir))?;
        let mut argv = Vec::with_capacity(self.prefix_args.len() + args.len() + 2);
        argv.extend(self.prefix_args.iter().cloned());

        if include_agent_dir_flag && !has_agent_dir_flag(args) {
            argv.push(OsString::from("--agent-dir"));
            argv.push(agent_dir.as_os_str().to_os_string());
        }
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            if arg == "--agent-dir" {
                argv.push(OsString::from(arg));
                if let Some(value) = args.next() {
                    agent_dir = std::path::absolute(expand_tilde(Path::new(value)))?;
                    argv.push(agent_dir.as_os_str().to_os_string());
                }
            } else if let Some(value) = arg.strip_prefix("--agent-dir=") {
                agent_dir = std::path::absolute(expand_tilde(Path::new(value)))?;
                let mut flag = OsString::from("--agent-dir=");
                flag.push(&agent_dir);
                argv.push(flag);
            } else {
                argv.push(OsString::from(arg));
            }
        }

        let mut env_map = BTreeMap::new();
        for (k, v) in &self.extra_env {
            env_map.insert(k.clone(), v.clone());
        }
        for (k, v) in caller_env {
            env_map.insert(k.clone(), v.clone());
        }
        if let Some(session_dir) = env_map
            .get("PI_CODING_AGENT_SESSION_DIR")
            .map(OsString::from)
            .or_else(|| env::var_os("PI_CODING_AGENT_SESSION_DIR"))
            .filter(|value| !value.is_empty())
        {
            let session_dir = std::path::absolute(expand_tilde(Path::new(&session_dir)))?;
            env_map.insert(
                "PI_CODING_AGENT_SESSION_DIR".to_string(),
                session_dir.to_string_lossy().into_owned(),
            );
        }
        env_map.insert(
            "PI_CODING_AGENT_DIR".to_string(),
            agent_dir.to_string_lossy().into_owned(),
        );

        Ok((argv, env_map))
    }
}

fn has_agent_dir_flag(args: &[String]) -> bool {
    args.iter()
        .any(|a| a == "--agent-dir" || a.starts_with("--agent-dir="))
}

/// Resolve the `pi` command fresh per spawn (`PI_MCP_BIN` > `PATH`).
///
/// Managed launchers (`pi`, `pi.cmd`, `pi.ps1`, or `pi-launcher.js` with a sibling
/// `pi-launcher.js`) are resolved directly to `node <dir>/pi-launcher.js` (never via `cmd.exe`),
/// setting `PI_MANAGED_INSTALL_ROOT=<agent_dir>/install` when `<agent_dir>/install` exists.
pub fn resolve_pi_command(agent_dir: &Path) -> Result<PiCommand, RuntimeError> {
    resolve_pi_command_with(agent_dir, &|k| env::var_os(k))
}

fn resolve_pi_command_with<F>(agent_dir: &Path, get_env: &F) -> Result<PiCommand, RuntimeError>
where
    F: Fn(&str) -> Option<OsString>,
{
    let candidate = std::path::absolute(locate_pi_executable_with(get_env)?)?;

    if let Some(launcher) = detect_managed_launcher(&candidate) {
        let node = std::path::absolute(find_in_path_with("node", get_env).ok_or_else(|| {
            RuntimeError::NodeNotFound {
                launcher: launcher.clone(),
            }
        })?)?;
        let mut extra_env = Vec::new();
        let install_dir = std::path::absolute(agent_dir)?.join("install");
        if install_dir.is_dir() {
            extra_env.push((
                "PI_MANAGED_INSTALL_ROOT".to_string(),
                install_dir.to_string_lossy().into_owned(),
            ));
        }
        return Ok(PiCommand {
            program: node,
            prefix_args: vec![launcher.into_os_string()],
            extra_env,
            display_path: candidate,
        });
    }

    Ok(PiCommand {
        program: candidate.clone(),
        prefix_args: Vec::new(),
        extra_env: Vec::new(),
        display_path: candidate,
    })
}

fn locate_pi_executable_with<F>(get_env: &F) -> Result<PathBuf, RuntimeError>
where
    F: Fn(&str) -> Option<OsString>,
{
    if let Some(raw) = get_env("PI_MCP_BIN") {
        let trimmed = raw.to_string_lossy().trim().to_string();
        if !trimmed.is_empty() {
            let expanded = expand_tilde_with(Path::new(&trimmed), get_env);
            if has_path_separator(&expanded) {
                if expanded.is_file() {
                    return Ok(expanded);
                }
                return Err(RuntimeError::InvalidExecutable {
                    path: expanded,
                    reason: "file does not exist or is not a regular file".to_string(),
                });
            }
            return find_in_path_with(&trimmed, get_env).ok_or_else(|| {
                RuntimeError::BinaryNotFound {
                    searched: format!("PI_MCP_BIN={trimmed} not found on PATH"),
                }
            });
        }
    }

    find_in_path_with("pi", get_env).ok_or_else(|| RuntimeError::BinaryNotFound {
        searched: "pi not found on PATH (set PI_MCP_BIN to override)".to_string(),
    })
}

fn has_path_separator(path: &Path) -> bool {
    let s = path.to_string_lossy();
    s.contains('/') || s.contains('\\') || path.is_absolute()
}

/// Detect whether `candidate` is a managed Pi launcher (`pi-launcher.js` itself, or a shim like
/// `pi`, `pi.cmd`, `pi.ps1`, `pi.bat` sitting beside `pi-launcher.js`).
fn detect_managed_launcher(candidate: &Path) -> Option<PathBuf> {
    let file_name = candidate.file_name()?.to_str()?;
    let lower = file_name.to_ascii_lowercase();
    if lower == MANAGED_LAUNCHER_FILE && candidate.is_file() {
        return Some(candidate.to_path_buf());
    }
    if matches!(lower.as_str(), "pi" | "pi.cmd" | "pi.ps1" | "pi.bat") {
        let sibling = candidate.parent()?.join(MANAGED_LAUNCHER_FILE);
        if sibling.is_file() {
            return Some(sibling);
        }
    }
    None
}

fn find_in_path_with<F>(name: &str, get_env: &F) -> Option<PathBuf>
where
    F: Fn(&str) -> Option<OsString>,
{
    let path_var = get_env("PATH")?;
    let dirs: Vec<PathBuf> = env::split_paths(&path_var).collect();

    if cfg!(windows) {
        let pathext = windows_pathext(get_env);
        let name_has_ext = Path::new(name).extension().is_some();
        for dir in dirs {
            if dir.as_os_str().is_empty() {
                continue;
            }
            if name_has_ext {
                let candidate = dir.join(name);
                if candidate.is_file() {
                    return Some(candidate);
                }
            } else {
                for ext in &pathext {
                    let candidate = dir.join(format!("{name}{ext}"));
                    if candidate.is_file() {
                        return Some(candidate);
                    }
                }
                // Also recognize bare POSIX shim `pi` if it sits beside `pi-launcher.js`.
                let bare = dir.join(name);
                if bare.is_file() && dir.join(MANAGED_LAUNCHER_FILE).is_file() {
                    return Some(bare);
                }
            }
        }
        None
    } else {
        for dir in dirs {
            if dir.as_os_str().is_empty() {
                continue;
            }
            let candidate = dir.join(name);
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
        }
        None
    }
}

fn windows_pathext<F>(get_env: &F) -> Vec<String>
where
    F: Fn(&str) -> Option<OsString>,
{
    let mut exts: Vec<String> = get_env("PATHEXT")
        .map(|raw| {
            raw.to_string_lossy()
                .split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| {
                    let lower = s.to_ascii_lowercase();
                    if lower.starts_with('.') {
                        lower
                    } else {
                        format!(".{lower}")
                    }
                })
                .collect()
        })
        .unwrap_or_else(|| {
            vec![
                ".com".to_string(),
                ".exe".to_string(),
                ".bat".to_string(),
                ".cmd".to_string(),
                ".ps1".to_string(),
            ]
        });

    // Ensure `.ps1` is checked even when `PATHEXT` omits PowerShell scripts.
    if !exts.iter().any(|e| e.eq_ignore_ascii_case(".ps1")) {
        exts.push(".ps1".to_string());
    }
    exts
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.is_file() && (meta.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        meta.is_file()
    }
}

/// Validate a managed `current-version` string (matching `pi-launcher.js` rules and rejecting
/// path traversal such as `..`, `/`, or `\`).
pub fn is_valid_managed_version(ver: &str) -> bool {
    if ver.is_empty() || ver == "." || ver == ".." || ver.contains("..") {
        return false;
    }
    ver.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-'))
}

/// Discover Pi's bundled `docs/` directory (`docs/design.md` §6.2).
///
/// 1. Checks managed `<agent_dir>/install/current-version` ->
///    `<agent_dir>/install/releases/<ver>/node_modules/@earendil-works/pi-coding-agent/docs`
///    (validating `ver` has no `..` or path separators).
/// 2. Falls back to resolving symlinks on the located `pi` executable and walking up to find
///    `package.json` (`@earendil-works/pi-coding-agent`) + `docs/`.
pub fn resolve_pi_docs_dir(agent_dir: &Path) -> Option<PathBuf> {
    resolve_pi_docs_dir_with(agent_dir, &|k| env::var_os(k))
}

fn resolve_pi_docs_dir_with<F>(agent_dir: &Path, get_env: &F) -> Option<PathBuf>
where
    F: Fn(&str) -> Option<OsString>,
{
    if let Some(docs) = managed_docs_dir_under(&agent_dir.join("install")) {
        return Some(docs);
    }

    let located = locate_pi_executable_with(get_env).ok()?;
    let canonical = fs::canonicalize(&located).unwrap_or(located);

    // If the located executable is a managed launcher outside `agent_dir`, check its sibling install root.
    if let Some(launcher) = detect_managed_launcher(&canonical)
        && let Some(parent_agent_dir) = launcher.parent().and_then(Path::parent)
        && let Some(docs) = managed_docs_dir_under(&parent_agent_dir.join("install"))
    {
        return Some(docs);
    }

    let mut cur = canonical.parent();
    while let Some(dir) = cur {
        if is_pi_package_dir(dir) {
            let docs = dir.join("docs");
            if docs.is_dir() {
                return Some(docs);
            }
        }
        // Handle global npm shim directories sitting next to `node_modules/@earendil-works/pi-coding-agent`.
        let nested_pkg = dir
            .join("node_modules")
            .join("@earendil-works")
            .join("pi-coding-agent");
        if is_pi_package_dir(&nested_pkg) {
            let docs = nested_pkg.join("docs");
            if docs.is_dir() {
                return Some(docs);
            }
        }
        cur = dir.parent();
    }

    None
}

fn managed_docs_dir_under(install_root: &Path) -> Option<PathBuf> {
    let current_file = install_root.join("current-version");
    let raw = fs::read_to_string(current_file).ok()?;
    let ver = raw.trim();
    if !is_valid_managed_version(ver) {
        return None;
    }
    let docs = install_root
        .join("releases")
        .join(ver)
        .join("node_modules")
        .join("@earendil-works")
        .join("pi-coding-agent")
        .join("docs");
    docs.is_dir().then_some(docs)
}

fn is_pi_package_dir(dir: &Path) -> bool {
    let pkg_json = dir.join("package.json");
    let Ok(raw) = fs::read_to_string(pkg_json) else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return false;
    };
    val.get("name").and_then(serde_json::Value::as_str) == Some(PI_PACKAGE_NAME)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let n = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir = env::temp_dir().join(format!(
                "pi-mcp-runtime-test-{label}-{}-{n}",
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

    fn env_map(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<OsString> + use<> {
        let map: BTreeMap<String, OsString> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), OsString::from(v)))
            .collect();
        move |key: &str| map.get(key).cloned()
    }

    #[test]
    fn agent_dir_precedence_and_tilde_expansion() {
        let home = if cfg!(windows) {
            r"C:\Users\tester"
        } else {
            "/home/tester"
        };
        let lookup = env_map(&[
            ("HOME", home),
            ("USERPROFILE", home),
            ("PI_MCP_AGENT_DIR", "~/from-mcp-env"),
            ("PI_CODING_AGENT_DIR", "~/from-coding-env"),
        ]);

        // 1. Explicit wins over all env vars (with tilde expansion).
        let explicit = resolve_agent_dir_with(Some(Path::new("~/explicit-dir")), &lookup);
        assert_eq!(explicit, PathBuf::from(home).join("explicit-dir"));

        // 2. PI_MCP_AGENT_DIR wins over PI_CODING_AGENT_DIR.
        let from_mcp = resolve_agent_dir_with(None, &lookup);
        assert_eq!(from_mcp, PathBuf::from(home).join("from-mcp-env"));

        // 3. PI_CODING_AGENT_DIR wins over default.
        let lookup_coding = env_map(&[
            ("HOME", home),
            ("USERPROFILE", home),
            ("PI_CODING_AGENT_DIR", "~/from-coding-env"),
        ]);
        let from_coding = resolve_agent_dir_with(None, &lookup_coding);
        assert_eq!(from_coding, PathBuf::from(home).join("from-coding-env"));

        // 4. Default ~/.pi/agent when neither env var is set.
        let lookup_default = env_map(&[("HOME", home), ("USERPROFILE", home)]);
        let default_dir = resolve_agent_dir_with(None, &lookup_default);
        assert_eq!(default_dir, PathBuf::from(home).join(".pi").join("agent"));
    }

    #[test]
    fn session_dir_and_env_config_parsing() {
        let home = if cfg!(windows) {
            r"C:\Users\tester"
        } else {
            "/home/tester"
        };
        let agent = PathBuf::from(home).join(".pi").join("agent");

        let default_sessions = resolve_session_dir_with(&agent, &env_map(&[]));
        assert_eq!(default_sessions, agent.join("sessions"));

        let custom_sessions = resolve_session_dir_with(
            &agent,
            &env_map(&[
                ("HOME", home),
                ("USERPROFILE", home),
                ("PI_CODING_AGENT_SESSION_DIR", "~/custom-sessions"),
            ]),
        );
        assert_eq!(custom_sessions, PathBuf::from(home).join("custom-sessions"));

        let cfg = EnvConfig::from_lookup(env_map(&[
            ("HOME", home),
            ("USERPROFILE", home),
            ("PI_MCP_BIN", "~/bin/pi"),
            ("PI_MCP_AGENT_DIR", "~/my-agent"),
            ("PI_MCP_DAEMON", "on"),
            ("PI_MCP_NAMESPACE", "team-alpha"),
            (
                "PI_MCP_HTTP_TOKEN",
                "token-aaaaaaaaaaaaaaaa token-bbbbbbbbbbbbbbbb",
            ),
            ("PI_MCP_HTTP_ALLOW_REMOTE", "1"),
            ("PI_MCP_HTTP_STATELESS", "true"),
            ("PI_MCP_UI_TIMEOUT_MS", "45000"),
            ("PI_MCP_MAX_SESSIONS", "12"),
        ]));
        assert_eq!(cfg.pi_bin, Some(PathBuf::from(home).join("bin/pi")));
        assert_eq!(cfg.agent_dir, Some(PathBuf::from(home).join("my-agent")));
        assert!(cfg.daemon);
        assert_eq!(cfg.namespace.as_deref(), Some("team-alpha"));
        assert_eq!(
            cfg.http_tokens,
            vec!["token-aaaaaaaaaaaaaaaa", "token-bbbbbbbbbbbbbbbb"]
        );
        assert!(cfg.http_allow_remote);
        assert!(cfg.http_stateless);
        assert_eq!(cfg.ui_timeout_ms, 45_000);
        assert_eq!(cfg.max_sessions, 12);

        // Invalid numeric values fall back to defaults.
        let defaults = EnvConfig::from_lookup(env_map(&[
            ("PI_MCP_UI_TIMEOUT_MS", "0"),
            ("PI_MCP_MAX_SESSIONS", "not-a-number"),
        ]));
        assert_eq!(defaults.ui_timeout_ms, DEFAULT_UI_TIMEOUT_MS);
        assert_eq!(defaults.max_sessions, DEFAULT_MAX_SESSIONS);
    }

    #[test]
    fn managed_launcher_detection_and_docs_resolution() {
        let tmp = TempDir::new("managed");
        let agent_dir = tmp.path().join("agent");
        let bin_dir = agent_dir.join("bin");
        let install_dir = agent_dir.join("install");
        let docs_dir = install_dir
            .join("releases")
            .join("1.8.0")
            .join("node_modules")
            .join("@earendil-works")
            .join("pi-coding-agent")
            .join("docs");
        fs::create_dir_all(&bin_dir).expect("create bin");
        fs::create_dir_all(&docs_dir).expect("create docs");

        // Create fake managed launcher + shims + fake node executable on PATH.
        let launcher = bin_dir.join("pi-launcher.js");
        fs::write(&launcher, "// launcher").expect("write launcher");
        let shim_name = if cfg!(windows) { "pi.cmd" } else { "pi" };
        let shim = bin_dir.join(shim_name);
        fs::write(&shim, "echo pi").expect("write shim");
        let node_name = if cfg!(windows) { "node.exe" } else { "node" };
        let fake_node = bin_dir.join(node_name);
        fs::write(&fake_node, "fake-node").expect("write fake node");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&shim, fs::Permissions::from_mode(0o755)).expect("chmod shim");
            fs::set_permissions(&fake_node, fs::Permissions::from_mode(0o755)).expect("chmod node");
        }

        let path_env = env::join_paths([&bin_dir]).expect("join PATH");
        let path_str = path_env.to_string_lossy().into_owned();
        let lookup = env_map(&[("PATH", &path_str)]);

        // Managed shim must resolve directly to `node <dir>/pi-launcher.js` (never cmd.exe).
        let cmd = resolve_pi_command_with(&agent_dir, &lookup).expect("resolve managed pi");
        assert_eq!(cmd.program, fake_node);
        assert_eq!(cmd.prefix_args, vec![launcher.as_os_str().to_os_string()]);
        assert_eq!(cmd.display_path, shim);
        assert_eq!(
            cmd.extra_env,
            vec![(
                "PI_MANAGED_INSTALL_ROOT".to_string(),
                install_dir.to_string_lossy().into_owned()
            )]
        );

        // prepare_invocation propagates --agent-dir and PI_CODING_AGENT_DIR.
        let (argv, env_out) = cmd
            .prepare_invocation(
                &agent_dir,
                &["--mode".to_string(), "rpc".to_string()],
                &BTreeMap::new(),
                true,
            )
            .expect("prepare invocation");
        assert_eq!(argv[0], launcher.as_os_str());
        assert_eq!(argv[1], OsStr::new("--agent-dir"));
        assert_eq!(argv[2], agent_dir.as_os_str());
        assert_eq!(argv[3], OsStr::new("--mode"));
        assert_eq!(argv[4], OsStr::new("rpc"));
        assert_eq!(
            env_out.get("PI_CODING_AGENT_DIR").map(String::as_str),
            Some(agent_dir.to_string_lossy().as_ref())
        );
        assert_eq!(
            env_out.get("PI_MANAGED_INSTALL_ROOT").map(String::as_str),
            Some(install_dir.to_string_lossy().as_ref())
        );

        // Valid current-version resolves managed docs/.
        fs::write(install_dir.join("current-version"), "1.8.0\n").expect("write current-version");
        let resolved_docs = resolve_pi_docs_dir_with(&agent_dir, &lookup);
        assert_eq!(resolved_docs, Some(docs_dir));

        // Invalid current-version values (path traversal / separators) are rejected.
        for bad in [
            "../evil",
            "..\\evil",
            "..",
            ".",
            "1.8.0/../../etc",
            "a/b",
            "",
        ] {
            assert!(!is_valid_managed_version(bad), "should reject {bad:?}");
            fs::write(install_dir.join("current-version"), bad).expect("write bad version");
            assert_eq!(
                resolve_pi_docs_dir_with(&agent_dir, &lookup),
                None,
                "invalid version {bad:?} must not resolve docs"
            );
        }
    }

    #[test]
    fn relative_agent_directories_are_anchored_before_child_cwd_changes() {
        let relative = Path::new("./relative-agent");
        let absolute = std::path::absolute(relative).expect("absolute agent directory");
        let lookup = env_map(&[("PI_MCP_AGENT_DIR", "./relative-agent")]);
        assert_eq!(resolve_agent_dir_with(None, &lookup), absolute);
        let config = EnvConfig::from_lookup(lookup);
        assert_eq!(config.resolved_agent_dir(None), absolute);
        assert_eq!(
            EnvConfig::default().resolved_agent_dir(Some(relative)),
            absolute
        );

        let command = PiCommand {
            program: PathBuf::from("pi"),
            prefix_args: Vec::new(),
            extra_env: Vec::new(),
            display_path: PathBuf::from("pi"),
        };
        for args in [
            Vec::new(),
            vec!["--agent-dir".to_string(), "./relative-agent".to_string()],
            vec!["--agent-dir=./relative-agent".to_string()],
        ] {
            let (argv, environment) = command
                .prepare_invocation(relative, &args, &BTreeMap::new(), true)
                .expect("prepare invocation");
            let expected = absolute.to_string_lossy();
            assert_eq!(environment["PI_CODING_AGENT_DIR"], expected);
            if args.len() == 1 {
                assert_eq!(
                    argv,
                    vec![OsString::from(format!("--agent-dir={expected}"))]
                );
            } else {
                assert_eq!(
                    argv,
                    vec![
                        OsString::from("--agent-dir"),
                        absolute.clone().into_os_string()
                    ]
                );
            }
        }
    }

    #[test]
    fn relative_executable_paths_are_resolved_before_spawn() {
        let relative = Path::new("Cargo.toml");
        let lookup = env_map(&[("PI_MCP_BIN", "./Cargo.toml")]);
        let command =
            resolve_pi_command_with(Path::new("."), &lookup).expect("resolve relative path");
        assert_eq!(
            command.program,
            std::path::absolute(relative).expect("absolute program")
        );
        assert!(command.display_path.is_absolute());
    }

    #[test]
    fn fallback_docs_resolution_via_package_json() {
        let tmp = TempDir::new("pkg-fallback");
        let agent_dir = tmp.path().join("empty-agent");
        let pkg_root = tmp.path().join("pkg");
        let pkg_bin = pkg_root.join("dist").join("cli.js");
        let pkg_docs = pkg_root.join("docs");
        fs::create_dir_all(pkg_bin.parent().unwrap()).expect("create dist");
        fs::create_dir_all(&pkg_docs).expect("create docs");
        fs::write(&pkg_bin, "// cli").expect("write cli");
        fs::write(
            pkg_root.join("package.json"),
            r#"{"name":"@earendil-works/pi-coding-agent","version":"1.8.0"}"#,
        )
        .expect("write package.json");

        let bin_str = pkg_bin.to_string_lossy().into_owned();
        let lookup = env_map(&[("PI_MCP_BIN", &bin_str)]);
        let docs = resolve_pi_docs_dir_with(&agent_dir, &lookup).expect("fallback docs");
        assert_eq!(
            fs::canonicalize(docs).unwrap(),
            fs::canonicalize(pkg_docs).unwrap()
        );
    }
}
