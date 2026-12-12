//! CLI flag, alias name, and resume-arg validation (`docs/design.md` §§3.1, 3.3).

use crate::rpc::ImageInput;
use crate::session::cursor::TruncateMode;
use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

/// Minimum allowed `startTimeoutMs` (1 s).
pub const MIN_START_TIMEOUT_MS: u64 = 1_000;
/// Maximum allowed `startTimeoutMs` (120 s).
pub const MAX_START_TIMEOUT_MS: u64 = 120_000;
/// Default `startTimeoutMs` (30 s).
pub const DEFAULT_START_TIMEOUT_MS: u64 = 30_000;

/// Maximum allowed `waitMs` (240 s).
pub const MAX_WAIT_MS: u64 = 240_000;
/// Default `waitMs` for prompting/polling (30 s).
pub const DEFAULT_WAIT_MS: u64 = 30_000;

/// Reserved or interactive flags rejected in raw `args` (§3.1).
const RESERVED_FLAGS: &[&str] = &[
    "--mode",
    "-p",
    "--print",
    "-r",
    "--resume",
    "--export",
    "--help",
    "-h",
    "--version",
    "-v",
    "--list-models",
    "--tui-mode",
];

/// Pi CLI flags that consume the following argv token as a value when not using `--flag=value`.
const VALUE_TAKING_FLAGS: &[&str] = &[
    "--model",
    "--thinking",
    "--provider",
    "--api-key",
    "--models",
    "--session",
    "--session-id",
    "--fork",
    "--session-dir",
    "--agent-dir",
    "--name",
    "-n",
    "--tools",
    "-t",
    "--exclude-tools",
    "-xt",
    "--system-prompt",
    "--append-system-prompt",
    "--extension",
    "-e",
    "--skill",
    "--prompt-template",
    "--theme",
    "--mcp-config",
];

/// Flags stripped by [`sanitize_args_for_resume`] that take a value argument.
const RESUME_STRIP_VALUE_FLAGS: &[&str] = &[
    "--session",
    "--session-id",
    "--fork",
    "--model",
    "--thinking",
];

/// Boolean flags stripped by [`sanitize_args_for_resume`].
const RESUME_STRIP_BOOL_FLAGS: &[&str] = &["-c", "--continue", "--no-session"];

/// Validation error for `pi_session(action="start")` inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidationError {
    InvalidAliasName(String),
    ReservedFlag(String),
    PositionalArgument(String),
    MissingFlagValue(String),
    FieldFlagCollision {
        field: &'static str,
        flag: String,
    },
    MutuallyExclusiveFlags(String),
    InvalidRange {
        field: &'static str,
        message: String,
    },
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidAliasName(name) => write!(
                f,
                "invalid session alias {name:?}: must match ^[a-zA-Z0-9][a-zA-Z0-9._-]{{0,63}}$"
            ),
            Self::ReservedFlag(flag) => write!(
                f,
                "flag {flag:?} is reserved or interactive and cannot be passed in `args`"
            ),
            Self::PositionalArgument(arg) => write!(
                f,
                "positional prompt or @file argument {arg:?} is not allowed in `args`; use `prompt` instead"
            ),
            Self::MissingFlagValue(flag) => {
                write!(f, "flag {flag:?} in `args` is missing its required value")
            }
            Self::FieldFlagCollision { field, flag } => write!(
                f,
                "typed field `{field}` collides with {flag:?} in `args`; specify it in one place only"
            ),
            Self::MutuallyExclusiveFlags(msg) => write!(f, "mutually exclusive Pi flags: {msg}"),
            Self::InvalidRange { field, message } => write!(f, "invalid `{field}`: {message}"),
        }
    }
}

impl std::error::Error for ValidationError {}

/// Request payload for `SessionManager::start_session` (`docs/design.md` §3.1).
#[derive(Debug, Clone, Default)]
pub struct StartSessionRequest {
    pub name: Option<String>,
    pub cwd: Option<PathBuf>,
    pub model: Option<String>,
    pub thinking: Option<String>,
    pub session: Option<String>,
    pub session_id: Option<String>,
    pub fork: Option<String>,
    pub no_session: bool,
    pub session_dir: Option<PathBuf>,
    pub agent_dir: Option<PathBuf>,
    pub approve: Option<bool>,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub prompt: Option<String>,
    pub images: Vec<ImageInput>,
    pub start_timeout_ms: Option<u64>,
    pub wait_ms: Option<u64>,
    pub max_bytes: Option<usize>,
    pub truncate: TruncateMode,
    pub include_thinking: bool,
}

/// Validate a session alias against `^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`.
pub fn validate_alias_name(name: &str) -> Result<(), ValidationError> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return Err(ValidationError::InvalidAliasName(name.to_string()));
    }
    if !bytes[0].is_ascii_alphanumeric() {
        return Err(ValidationError::InvalidAliasName(name.to_string()));
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(ValidationError::InvalidAliasName(name.to_string()));
    }
    Ok(())
}

/// Result of validating a [`StartSessionRequest`]: assembled raw CLI args (with `--agent-dir`
/// stripped because `runtime` injects both `--agent-dir` and `PI_CODING_AGENT_DIR`) plus the
/// effective explicit `agent_dir` from either `req.agent_dir` or `--agent-dir` in `req.args`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedStartArgs {
    pub args: Vec<String>,
    pub agent_dir: Option<PathBuf>,
}

/// Validate a [`StartSessionRequest`] before spawning Pi, returning the assembled raw CLI args
/// (excluding `--mode rpc` and `--agent-dir`, which are injected by `RpcClient`/`runtime`).
pub fn validate_and_build_args(req: &StartSessionRequest) -> Result<Vec<String>, ValidationError> {
    validate_and_resolve_args(req).map(|v| v.args)
}

/// Validate a [`StartSessionRequest`] before spawning Pi, returning both the assembled CLI args
/// (with any `--agent-dir` stripped) and the resolved explicit `agent_dir` (from `req.agent_dir`
/// or `--agent-dir` in `req.args`) so `--agent-dir` and `PI_CODING_AGENT_DIR` never diverge
/// (`docs/design.md` §§3.1, 6.2).
pub fn validate_and_resolve_args(
    req: &StartSessionRequest,
) -> Result<ValidatedStartArgs, ValidationError> {
    if let Some(name) = &req.name {
        validate_alias_name(name)?;
    }

    if let Some(ms) = req.start_timeout_ms
        && !(MIN_START_TIMEOUT_MS..=MAX_START_TIMEOUT_MS).contains(&ms)
    {
        return Err(ValidationError::InvalidRange {
            field: "startTimeoutMs",
            message: format!("must be in {MIN_START_TIMEOUT_MS}..={MAX_START_TIMEOUT_MS}"),
        });
    }

    if let Some(ms) = req.wait_ms
        && ms > MAX_WAIT_MS
    {
        return Err(ValidationError::InvalidRange {
            field: "waitMs",
            message: format!("must be in 0..={MAX_WAIT_MS}"),
        });
    }

    let inspected = inspect_raw_args(&req.args)?;
    let seen_flags = &inspected.seen_flags;

    // Reject collisions between typed fields and raw `args`.
    check_collision(req.model.is_some(), "model", seen_flags, &["--model"])?;
    check_collision(
        req.thinking.is_some(),
        "thinking",
        seen_flags,
        &["--thinking"],
    )?;
    check_collision(req.session.is_some(), "session", seen_flags, &["--session"])?;
    check_collision(
        req.session_id.is_some(),
        "sessionId",
        seen_flags,
        &["--session-id"],
    )?;
    check_collision(req.fork.is_some(), "fork", seen_flags, &["--fork"])?;
    check_collision(req.no_session, "noSession", seen_flags, &["--no-session"])?;
    check_collision(
        req.session_dir.is_some(),
        "sessionDir",
        seen_flags,
        &["--session-dir"],
    )?;
    check_collision(
        req.agent_dir.is_some(),
        "agentDir",
        seen_flags,
        &["--agent-dir"],
    )?;
    check_collision(req.name.is_some(), "name", seen_flags, &["--name", "-n"])?;
    check_collision(
        req.approve.is_some(),
        "approve",
        seen_flags,
        &["--approve", "-a", "--no-approve", "-na"],
    )?;

    // Pi mutual-exclusion validation across typed fields + raw `args`.
    let has_fork = req.fork.is_some() || seen_flags.iter().any(|f| f == "--fork");
    let has_session = req.session.is_some() || seen_flags.iter().any(|f| f == "--session");
    let has_session_id = req.session_id.is_some() || seen_flags.iter().any(|f| f == "--session-id");
    let has_continue = seen_flags.iter().any(|f| f == "--continue" || f == "-c");
    let has_no_session = req.no_session || seen_flags.iter().any(|f| f == "--no-session");

    if has_fork && (has_session || has_continue || has_no_session) {
        return Err(ValidationError::MutuallyExclusiveFlags(
            "--fork cannot be combined with --session, --continue/-c, or --no-session".to_string(),
        ));
    }
    if has_session_id && (has_session || has_continue) {
        return Err(ValidationError::MutuallyExclusiveFlags(
            "--session-id cannot be combined with --session or --continue/-c".to_string(),
        ));
    }

    // Build final CLI argv (raw `args` with `--agent-dir` stripped + typed fields).
    let mut out = inspected.args_without_agent_dir;
    if let Some(model) = &req.model {
        out.push("--model".to_string());
        out.push(model.clone());
    }
    if let Some(thinking) = &req.thinking {
        out.push("--thinking".to_string());
        out.push(thinking.clone());
    }
    if let Some(session) = &req.session {
        out.push("--session".to_string());
        out.push(session.clone());
    }
    if let Some(session_id) = &req.session_id {
        out.push("--session-id".to_string());
        out.push(session_id.clone());
    }
    if let Some(fork) = &req.fork {
        out.push("--fork".to_string());
        out.push(fork.clone());
    }
    if req.no_session {
        out.push("--no-session".to_string());
    }
    if let Some(session_dir) = &req.session_dir {
        out.push("--session-dir".to_string());
        out.push(session_dir.to_string_lossy().into_owned());
    }
    if let Some(name) = &req.name {
        out.push("--name".to_string());
        out.push(name.clone());
    }
    if let Some(approve) = req.approve {
        out.push(if approve { "--approve" } else { "--no-approve" }.to_string());
    }

    let agent_dir = req.agent_dir.clone().or(inspected.agent_dir);
    Ok(ValidatedStartArgs {
        args: out,
        agent_dir,
    })
}

/// Strip all session-selection flags (`--session`, `--session-id`, `--fork`, `-c`, `--continue`,
/// `--no-session` and their values) and startup `--model`/`--thinking` overrides so
/// `--session <latestSessionFile>` resumes cleanly without CLI exclusivity errors or reverting
/// runtime model/thinking changes (`docs/design.md` §3.3).
pub fn sanitize_args_for_resume(args: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(args.len());
    let mut i = 0;
    while i < args.len() {
        let token = &args[i];
        let (flag, has_eq) = split_flag(token);

        if RESUME_STRIP_BOOL_FLAGS.contains(&flag) {
            i += 1;
            continue;
        }
        if RESUME_STRIP_VALUE_FLAGS.contains(&flag) {
            i += if has_eq { 1 } else { 2 };
            continue;
        }

        out.push(token.clone());
        if !has_eq && VALUE_TAKING_FLAGS.contains(&flag) && i + 1 < args.len() {
            out.push(args[i + 1].clone());
            i += 2;
        } else {
            i += 1;
        }
    }
    out
}

/// Returns whether the assembled CLI args include `--no-session`.
pub fn has_no_session_flag(args: &[String]) -> bool {
    let mut i = 0;
    while i < args.len() {
        let (flag, has_eq) = split_flag(&args[i]);
        if flag == "--no-session" {
            return true;
        }
        if !has_eq && VALUE_TAKING_FLAGS.contains(&flag) {
            i += 2;
        } else {
            i += 1;
        }
    }
    false
}

struct InspectedArgs {
    seen_flags: Vec<String>,
    args_without_agent_dir: Vec<String>,
    agent_dir: Option<PathBuf>,
}

fn inspect_raw_args(args: &[String]) -> Result<InspectedArgs, ValidationError> {
    let mut seen_flags = Vec::new();
    let mut args_without_agent_dir = Vec::with_capacity(args.len());
    let mut agent_dir = None;
    let mut i = 0;
    while i < args.len() {
        let token = &args[i];

        if token == "--" {
            return Err(ValidationError::ReservedFlag("--".to_string()));
        }
        if token.starts_with('@') || !token.starts_with('-') {
            return Err(ValidationError::PositionalArgument(token.clone()));
        }

        let (flag, eq_val) = split_flag_value(token);
        if RESERVED_FLAGS.contains(&flag) {
            return Err(ValidationError::ReservedFlag(flag.to_string()));
        }

        seen_flags.push(flag.to_string());

        if flag == "--agent-dir" {
            let val = match eq_val {
                Some(v) => {
                    i += 1;
                    v
                }
                None => {
                    if i + 1 >= args.len() {
                        return Err(ValidationError::MissingFlagValue(flag.to_string()));
                    }
                    let v = args[i + 1].as_str();
                    i += 2;
                    v
                }
            };
            if val.trim().is_empty() {
                return Err(ValidationError::MissingFlagValue(flag.to_string()));
            }
            agent_dir = Some(PathBuf::from(val));
            continue;
        }

        args_without_agent_dir.push(token.clone());
        if eq_val.is_none() && VALUE_TAKING_FLAGS.contains(&flag) {
            if i + 1 >= args.len() {
                return Err(ValidationError::MissingFlagValue(flag.to_string()));
            }
            args_without_agent_dir.push(args[i + 1].clone());
            i += 2;
        } else {
            i += 1;
        }
    }
    Ok(InspectedArgs {
        seen_flags,
        args_without_agent_dir,
        agent_dir,
    })
}

fn split_flag(token: &str) -> (&str, bool) {
    match token.split_once('=') {
        Some((flag, _)) => (flag, true),
        None => (token, false),
    }
}

fn split_flag_value(token: &str) -> (&str, Option<&str>) {
    match token.split_once('=') {
        Some((flag, val)) => (flag, Some(val)),
        None => (token, None),
    }
}

fn check_collision(
    field_set: bool,
    field: &'static str,
    seen_flags: &[String],
    flags: &[&str],
) -> Result<(), ValidationError> {
    if !field_set {
        return Ok(());
    }
    for flag in flags {
        if seen_flags.iter().any(|s| s == flag) {
            return Err(ValidationError::FieldFlagCollision {
                field,
                flag: (*flag).to_string(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alias_name_validation_matches_regex() {
        for ok in [
            "a",
            "0",
            "worker-1",
            "pi.agent_01",
            "A1._-z",
            &"a".repeat(64),
        ] {
            assert!(validate_alias_name(ok).is_ok(), "expected valid: {ok:?}");
        }
        for bad in [
            "",
            "-starts-dash",
            ".starts-dot",
            "_starts-under",
            "has space",
            "has/slash",
            "has:colon",
            &"a".repeat(65),
        ] {
            assert!(
                matches!(
                    validate_alias_name(bad),
                    Err(ValidationError::InvalidAliasName(_))
                ),
                "expected invalid: {bad:?}"
            );
        }
    }

    #[test]
    fn reserved_and_positional_flags_are_rejected() {
        let reserved_cases = [
            vec!["--mode", "rpc"],
            vec!["--mode=rpc"],
            vec!["-p"],
            vec!["--print"],
            vec!["-r"],
            vec!["--resume"],
            vec!["--export", "out.html"],
            vec!["--export=out.html"],
            vec!["--help"],
            vec!["-h"],
            vec!["--version"],
            vec!["-v"],
            vec!["--list-models"],
            vec!["--tui-mode"],
            vec!["--"],
        ];
        for case in reserved_cases {
            let req = StartSessionRequest {
                args: case.iter().map(|s| (*s).to_string()).collect(),
                ..Default::default()
            };
            assert!(
                matches!(
                    validate_and_build_args(&req),
                    Err(ValidationError::ReservedFlag(_))
                ),
                "expected ReservedFlag for {case:?}"
            );
        }

        for pos in [
            vec!["hello world"],
            vec!["@README.md"],
            vec!["--no-mcp", "prompt text"],
            vec!["--exclude-tools=bash", "@notes.txt"],
        ] {
            let req = StartSessionRequest {
                args: pos.iter().map(|s| (*s).to_string()).collect(),
                ..Default::default()
            };
            assert!(
                matches!(
                    validate_and_build_args(&req),
                    Err(ValidationError::PositionalArgument(_))
                ),
                "expected PositionalArgument for {pos:?}"
            );
        }
    }

    #[test]
    fn short_name_and_tool_flags_preserve_values_and_reject_duplicate_name() {
        let mut req = StartSessionRequest {
            args: ["-n", "worker", "-t", "read,grep", "-xt", "bash"]
                .map(String::from)
                .to_vec(),
            ..Default::default()
        };
        assert_eq!(validate_and_build_args(&req).unwrap(), req.args);
        req.name = Some("other".to_string());
        assert!(matches!(
            validate_and_build_args(&req),
            Err(ValidationError::FieldFlagCollision { field: "name", .. })
        ));
    }

    #[test]
    fn value_taking_flags_and_collisions_and_mutual_exclusion() {
        // Valid flags with values should pass.
        let ok_req = StartSessionRequest {
            name: Some("dev-1".to_string()),
            model: Some("openai/gpt-5".to_string()),
            approve: Some(true),
            args: vec![
                "--no-mcp".to_string(),
                "--exclude-tools".to_string(),
                "bash".to_string(),
            ],
            ..Default::default()
        };
        let built = validate_and_build_args(&ok_req).expect("valid request");
        assert!(built.contains(&"--no-mcp".to_string()));
        assert!(built.contains(&"--approve".to_string()));
        assert!(built.contains(&"--name".to_string()));

        // Collision between typed field and raw args (both `--flag val` and `--flag=val`).
        let col1 = StartSessionRequest {
            model: Some("a/b".to_string()),
            args: vec!["--model=c/d".to_string()],
            ..Default::default()
        };
        assert!(matches!(
            validate_and_build_args(&col1),
            Err(ValidationError::FieldFlagCollision { field: "model", .. })
        ));

        for flag in ["--approve", "--no-approve", "-a", "-na"] {
            let req = StartSessionRequest {
                approve: Some(false),
                args: vec![flag.to_string()],
                ..Default::default()
            };
            assert!(matches!(
                validate_and_build_args(&req),
                Err(ValidationError::FieldFlagCollision {
                    field: "approve",
                    ..
                })
            ));
        }

        // Mutual exclusion: --fork with --session / --continue / -c / --no-session.
        for bad in [
            StartSessionRequest {
                fork: Some("s1".to_string()),
                session: Some("s2".to_string()),
                ..Default::default()
            },
            StartSessionRequest {
                fork: Some("s1".to_string()),
                args: vec!["-c".to_string()],
                ..Default::default()
            },
            StartSessionRequest {
                fork: Some("s1".to_string()),
                no_session: true,
                ..Default::default()
            },
            StartSessionRequest {
                session_id: Some("sid".to_string()),
                session: Some("s2".to_string()),
                ..Default::default()
            },
            StartSessionRequest {
                session_id: Some("sid".to_string()),
                args: vec!["--continue".to_string()],
                ..Default::default()
            },
        ] {
            assert!(
                matches!(
                    validate_and_build_args(&bad),
                    Err(ValidationError::MutuallyExclusiveFlags(_))
                ),
                "expected MutuallyExclusiveFlags for {bad:?}"
            );
        }
    }

    #[test]
    fn sanitize_args_for_resume_strips_session_and_model_overrides() {
        let args: Vec<String> = vec![
            "--no-extensions",
            "--session",
            "/tmp/old.jsonl",
            "--session-id=abc",
            "--fork",
            "other",
            "-c",
            "--continue",
            "--no-session",
            "--model",
            "openai/gpt-4o",
            "--thinking=high",
            "--exclude-tools",
            "bash",
            "--approve",
            "--name",
            "worker-1",
        ]
        .into_iter()
        .map(String::from)
        .collect();

        let sanitized = sanitize_args_for_resume(&args);
        assert_eq!(
            sanitized,
            vec![
                "--no-extensions",
                "--exclude-tools",
                "bash",
                "--approve",
                "--name",
                "worker-1",
            ]
        );
    }

    #[test]
    fn agent_dir_in_args_is_extracted_and_stripped_and_collision_rejected() {
        // 1. `--agent-dir <custom>` in `args` with `req.agent_dir == None` extracts agent_dir
        //    and strips it from `args` so runtime injects a single synchronized `--agent-dir`
        //    and `PI_CODING_AGENT_DIR`.
        let req_space = StartSessionRequest {
            args: vec![
                "--no-mcp".to_string(),
                "--agent-dir".to_string(),
                "/custom/agent".to_string(),
                "--exclude-tools".to_string(),
                "bash".to_string(),
            ],
            ..Default::default()
        };
        let resolved = validate_and_resolve_args(&req_space).expect("extract --agent-dir");
        assert_eq!(resolved.agent_dir, Some(PathBuf::from("/custom/agent")));
        assert_eq!(resolved.args, vec!["--no-mcp", "--exclude-tools", "bash"]);

        // 2. `--agent-dir=<custom>` form works identically.
        let req_eq = StartSessionRequest {
            args: vec!["--agent-dir=/custom/eq-agent".to_string()],
            ..Default::default()
        };
        let resolved_eq = validate_and_resolve_args(&req_eq).expect("extract --agent-dir=");
        assert_eq!(
            resolved_eq.agent_dir,
            Some(PathBuf::from("/custom/eq-agent"))
        );
        assert!(resolved_eq.args.is_empty());

        // 3. Passing both `req.agent_dir` and `--agent-dir` in `args` is rejected.
        let req_collision = StartSessionRequest {
            agent_dir: Some(PathBuf::from("/typed/agent")),
            args: vec!["--agent-dir=/arg/agent".to_string()],
            ..Default::default()
        };
        assert!(matches!(
            validate_and_resolve_args(&req_collision),
            Err(ValidationError::FieldFlagCollision {
                field: "agentDir",
                ..
            })
        ));

        // 4. Empty or missing `--agent-dir` value is rejected.
        for bad_args in [
            vec!["--agent-dir"],
            vec!["--agent-dir="],
            vec!["--agent-dir", ""],
        ] {
            let req_empty = StartSessionRequest {
                args: bad_args.into_iter().map(String::from).collect(),
                ..Default::default()
            };
            assert!(matches!(
                validate_and_resolve_args(&req_empty),
                Err(ValidationError::MissingFlagValue(_))
            ));
        }
    }
}
