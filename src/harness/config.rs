//! `agentDir`-confined `pi_config` file operations with strict JSON safety rail and atomic writes.

use super::HarnessError;
use crate::runtime::{resolve_agent_dir, resolve_pi_command, resolve_session_dir};
use sha2::{Digest, Sha256};
use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

/// Default recursion depth for [`config_list`].
pub const DEFAULT_LIST_DEPTH: usize = 2;
/// Default maximum entries returned by [`config_list`].
pub const DEFAULT_LIST_MAX_ENTRIES: usize = 200;
/// Maximum lines returned by a single [`config_read`] call.
pub const MAX_READ_LINES: usize = 2_000;
/// Maximum UTF-8 bytes returned by a single [`config_read`] call (50 KiB).
pub const MAX_READ_BYTES: usize = 50 * 1024;

// Serialize this server's read/validate/replace mutations; external editors do not share the lock.
static CONFIG_MUTATIONS: Mutex<()> = Mutex::new(());

/// Resolved Pi environment paths returned by [`config_info`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigInfo {
    pub agent_dir: PathBuf,
    pub session_dir: PathBuf,
    pub pi_path: Option<PathBuf>,
}

/// Filesystem entry type reported by [`config_list`] and [`config_delete`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigEntryKind {
    File,
    Dir,
    Symlink,
}

/// Single entry inside `agentDir` returned by [`config_list`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigEntry {
    pub path: String,
    pub kind: ConfigEntryKind,
    pub size: Option<u64>,
}

/// Directory listing result returned by [`config_list`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigListResult {
    pub entries: Vec<ConfigEntry>,
    pub truncated: bool,
}

/// Bounded UTF-8 text read result returned by [`config_read`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigReadResult {
    pub path: String,
    pub content: String,
    pub start_line: usize,
    pub end_line: usize,
    pub total_lines: usize,
    pub truncated: bool,
    pub sha256: String,
    pub size_bytes: u64,
}

/// Atomic write/edit result returned by [`config_write`] and [`config_edit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigWriteResult {
    pub path: String,
    pub sha256: String,
    pub bytes_written: u64,
}

/// Exact-match replacement hunk for [`config_edit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigEdit {
    pub old_text: String,
    pub new_text: String,
}

/// Deletion result returned by [`config_delete`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigDeleteResult {
    pub path: String,
    pub kind: ConfigEntryKind,
}

/// Return resolved `agentDir`, `sessionDir`, and `pi` display path (if found).
pub fn config_info(agent_dir: Option<&Path>) -> ConfigInfo {
    let resolved_agent_dir = resolve_agent_dir(agent_dir);
    let session_dir = resolve_session_dir(&resolved_agent_dir);
    let pi_path = resolve_pi_command(&resolved_agent_dir)
        .ok()
        .map(|cmd| cmd.display_path);
    ConfigInfo {
        agent_dir: resolved_agent_dir,
        session_dir,
        pi_path,
    }
}

/// List files and directories under `agentDir` (or an optional confined subdirectory).
pub fn config_list(
    agent_dir: &Path,
    rel_path: Option<&str>,
    depth: Option<usize>,
    max_entries: Option<usize>,
) -> Result<ConfigListResult, HarnessError> {
    let depth = depth.unwrap_or(DEFAULT_LIST_DEPTH);
    let max_entries = max_entries.unwrap_or(DEFAULT_LIST_MAX_ENTRIES);

    let canonical_root = canonicalize_existing_root(agent_dir)?;
    let start_dir = match rel_path
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != ".")
    {
        Some(rel) => resolve_confined_existing(&canonical_root, rel)?.0,
        None => canonical_root.clone(),
    };

    if !start_dir.is_dir() {
        return Err(HarnessError::NotADirectory {
            path: rel_path.unwrap_or(".").to_string(),
        });
    }

    let mut entries = Vec::new();
    let mut truncated = false;
    if depth > 0 {
        collect_entries(
            &canonical_root,
            &start_dir,
            depth,
            max_entries,
            &mut entries,
            &mut truncated,
        )?;
    }

    Ok(ConfigListResult { entries, truncated })
}

fn collect_entries(
    canonical_root: &Path,
    dir: &Path,
    remaining_depth: usize,
    max_entries: usize,
    out: &mut Vec<ConfigEntry>,
    truncated: &mut bool,
) -> Result<(), HarnessError> {
    let mut children: Vec<PathBuf> = fs::read_dir(dir)?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|e| e.path())
        .collect();
    children.sort();

    for child in children {
        let meta = match fs::symlink_metadata(&child) {
            Ok(m) => m,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(HarnessError::Io(err)),
        };

        let is_link = is_symlink_or_reparse(&meta);
        if is_link {
            // Skip any symlink/reparse point whose target escapes agentDir.
            let Ok(target) = fs::canonicalize(&child) else {
                continue;
            };
            if !target.starts_with(canonical_root) {
                continue;
            }
        }

        if out.len() >= max_entries {
            *truncated = true;
            return Ok(());
        }

        let rel = child
            .strip_prefix(canonical_root)
            .unwrap_or(&child)
            .to_string_lossy()
            .replace('\\', "/");

        let (kind, size) = if is_link {
            (ConfigEntryKind::Symlink, None)
        } else if meta.is_dir() {
            (ConfigEntryKind::Dir, None)
        } else {
            (ConfigEntryKind::File, Some(meta.len()))
        };

        out.push(ConfigEntry {
            path: rel,
            kind,
            size,
        });

        if kind == ConfigEntryKind::Dir && remaining_depth > 1 {
            collect_entries(
                canonical_root,
                &child,
                remaining_depth - 1,
                max_entries,
                out,
                truncated,
            )?;
            if *truncated {
                return Ok(());
            }
        }
    }

    Ok(())
}

/// Read a bounded UTF-8 text slice from a file inside `agentDir`, returning full-file `sha256`.
pub fn config_read(
    agent_dir: &Path,
    rel_path: &str,
    offset: Option<usize>,
    limit: Option<usize>,
) -> Result<ConfigReadResult, HarnessError> {
    let canonical_root = canonicalize_existing_root(agent_dir)?;
    let (target, clean_rel) = resolve_confined_existing(&canonical_root, rel_path)?;
    let display_rel = display_rel_path(&clean_rel);

    let meta = fs::metadata(&target)?;
    if !meta.is_file() {
        return Err(HarnessError::NotARegularFile { path: display_rel });
    }

    let bytes = fs::read(&target)?;
    let size_bytes = bytes.len() as u64;
    let sha256 = compute_sha256(&bytes);
    let text = String::from_utf8(bytes).map_err(|_| HarnessError::InvalidUtf8 {
        path: display_rel.clone(),
    })?;

    let all_lines: Vec<&str> = text.split_inclusive('\n').collect();
    let total_lines = all_lines.len();
    if total_lines == 0 {
        return Ok(ConfigReadResult {
            path: display_rel,
            content: String::new(),
            start_line: 0,
            end_line: 0,
            total_lines: 0,
            truncated: false,
            sha256,
            size_bytes,
        });
    }

    let start_line = offset.unwrap_or(1).max(1);
    let max_lines = limit.unwrap_or(MAX_READ_LINES).clamp(1, MAX_READ_LINES);
    if start_line > total_lines {
        return Ok(ConfigReadResult {
            path: display_rel,
            content: String::new(),
            start_line,
            end_line: total_lines,
            total_lines,
            truncated: false,
            sha256,
            size_bytes,
        });
    }

    let mut content = String::new();
    let mut lines_taken = 0usize;
    let mut truncated = false;

    for line in &all_lines[(start_line - 1)..] {
        if lines_taken >= max_lines {
            truncated = true;
            break;
        }
        if content.len() + line.len() > MAX_READ_BYTES {
            if lines_taken == 0 {
                let cut = line.floor_char_boundary(MAX_READ_BYTES);
                content.push_str(&line[..cut]);
                lines_taken = 1;
            }
            truncated = true;
            break;
        }
        content.push_str(line);
        lines_taken += 1;
    }

    let end_line = if lines_taken == 0 {
        start_line - 1
    } else {
        start_line + lines_taken - 1
    };

    Ok(ConfigReadResult {
        path: display_rel,
        content,
        start_line,
        end_line,
        total_lines,
        truncated,
        sha256,
        size_bytes,
    })
}

/// Atomically write a file inside `agentDir`, enforcing confinement, optimistic `expected_sha256`,
/// single-hard-link safety, and the strict JSON safety rail on top-level Pi config files.
pub fn config_write(
    agent_dir: &Path,
    rel_path: &str,
    content: &str,
    expected_sha256: Option<&str>,
    force: bool,
) -> Result<ConfigWriteResult, HarnessError> {
    let _mutation = CONFIG_MUTATIONS
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    let clean_rel = validate_relative_path(rel_path, false)?;
    let display_rel = display_rel_path(&clean_rel);

    validate_strict_json(&clean_rel, content, force)?;

    fs::create_dir_all(agent_dir)?;
    let canonical_root = fs::canonicalize(agent_dir)?;
    let target = resolve_confined_for_write(&canonical_root, &clean_rel, rel_path)?;
    if let Ok(resolved_rel) = target.strip_prefix(&canonical_root) {
        validate_strict_json(resolved_rel, content, force)?;
    }

    match fs::symlink_metadata(&target) {
        Ok(meta) => {
            if !meta.is_file() || is_symlink_or_reparse(&meta) {
                return Err(HarnessError::NotARegularFile { path: display_rel });
            }
            let file = File::open(&target)?;
            check_single_hard_link(&file, &display_rel)?;
            if let Some(expected) = expected_sha256 {
                let existing = fs::read(&target)?;
                let actual = compute_sha256(&existing);
                if !actual.eq_ignore_ascii_case(expected.trim()) {
                    return Err(HarnessError::Sha256Mismatch {
                        path: display_rel,
                        expected: expected.trim().to_string(),
                        actual,
                    });
                }
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if let Some(expected) = expected_sha256 {
                return Err(HarnessError::Sha256Mismatch {
                    path: display_rel,
                    expected: expected.trim().to_string(),
                    actual: "<missing>".to_string(),
                });
            }
        }
        Err(err) => return Err(HarnessError::Io(err)),
    }

    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
        let canonical_parent = fs::canonicalize(parent)?;
        if !canonical_parent.starts_with(&canonical_root) {
            return Err(HarnessError::PathEscape {
                path: rel_path.to_string(),
                reason: "parent directory escapes agentDir".to_string(),
            });
        }
    }

    atomic_write_file(&target, content.as_bytes())?;

    Ok(ConfigWriteResult {
        path: display_rel,
        sha256: compute_sha256(content.as_bytes()),
        bytes_written: content.len() as u64,
    })
}

/// Atomically apply exact-match text edits to an existing file inside `agentDir`.
///
/// All hunks are validated against the original file before any write occurs; if any hunk fails
/// to match uniquely or overlaps another hunk, all errors are reported together without modifying
/// the file.
pub fn config_edit(
    agent_dir: &Path,
    rel_path: &str,
    edits: &[ConfigEdit],
    expected_sha256: Option<&str>,
    force: bool,
) -> Result<ConfigWriteResult, HarnessError> {
    let _mutation = CONFIG_MUTATIONS
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    if edits.is_empty() {
        return Err(HarnessError::InvalidInput(
            "edits must contain at least one replacement hunk".to_string(),
        ));
    }

    let canonical_root = canonicalize_existing_root(agent_dir)?;
    let (target, clean_rel) = resolve_confined_existing_for_edit(&canonical_root, rel_path)?;
    let display_rel = display_rel_path(&clean_rel);

    let meta = fs::symlink_metadata(&target)?;
    if !meta.is_file() || is_symlink_or_reparse(&meta) {
        return Err(HarnessError::NotARegularFile { path: display_rel });
    }
    let file = File::open(&target)?;
    check_single_hard_link(&file, &display_rel)?;
    drop(file);

    let bytes = fs::read(&target)?;
    let actual_sha256 = compute_sha256(&bytes);
    if let Some(expected) = expected_sha256
        && !actual_sha256.eq_ignore_ascii_case(expected.trim())
    {
        return Err(HarnessError::Sha256Mismatch {
            path: display_rel,
            expected: expected.trim().to_string(),
            actual: actual_sha256,
        });
    }

    let original = String::from_utf8(bytes).map_err(|_| HarnessError::InvalidUtf8 {
        path: display_rel.clone(),
    })?;

    struct MatchedHunk<'a> {
        start: usize,
        end: usize,
        idx: usize,
        new_text: &'a str,
    }

    let mut matches: Vec<MatchedHunk<'_>> = Vec::with_capacity(edits.len());
    let mut errors: Vec<String> = Vec::new();

    for (idx, edit) in edits.iter().enumerate() {
        if edit.old_text.is_empty() {
            errors.push(format!("edit[{idx}]: old_text must not be empty"));
            continue;
        }
        let Some(start) = original.find(&edit.old_text) else {
            errors.push(format!("edit[{idx}]: old_text not found"));
            continue;
        };
        // Advance one character, not the whole match, so overlapping occurrences count.
        let next_boundary = original.ceil_char_boundary(start + 1);
        if original[next_boundary..].contains(&edit.old_text) {
            errors.push(format!(
                "edit[{idx}]: old_text matched more than once (must be unique)"
            ));
            continue;
        }
        matches.push(MatchedHunk {
            start,
            end: start + edit.old_text.len(),
            idx,
            new_text: &edit.new_text,
        });
    }

    matches.sort_by_key(|m| (m.start, m.end, m.idx));
    for pair in matches.windows(2) {
        let a = &pair[0];
        let b = &pair[1];
        if b.start < a.end {
            errors.push(format!(
                "edit[{}] and edit[{}] overlap (bytes {}..{} and {}..{})",
                a.idx, b.idx, a.start, a.end, b.start, b.end
            ));
        }
    }

    if !errors.is_empty() {
        return Err(HarnessError::EditFailed {
            path: display_rel,
            errors,
        });
    }

    let mut updated = String::with_capacity(original.len());
    let mut cursor = 0usize;
    for m in &matches {
        updated.push_str(&original[cursor..m.start]);
        updated.push_str(m.new_text);
        cursor = m.end;
    }
    updated.push_str(&original[cursor..]);

    validate_strict_json(&clean_rel, &updated, force)?;
    if let Ok(resolved_rel) = target.strip_prefix(&canonical_root) {
        validate_strict_json(resolved_rel, &updated, force)?;
    }
    atomic_write_file(&target, updated.as_bytes())?;

    Ok(ConfigWriteResult {
        path: display_rel,
        sha256: compute_sha256(updated.as_bytes()),
        bytes_written: updated.len() as u64,
    })
}

/// Remove a regular file or empty directory inside `agentDir` (refuses deleting `agentDir` root).
pub fn config_delete(agent_dir: &Path, rel_path: &str) -> Result<ConfigDeleteResult, HarnessError> {
    let _mutation = CONFIG_MUTATIONS
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    let trimmed = rel_path.trim();
    if trimmed.is_empty() || trimmed == "." {
        return Err(HarnessError::InvalidInput(
            "refusing to delete agentDir root".to_string(),
        ));
    }

    let canonical_root = canonicalize_existing_root(agent_dir)?;
    let clean_rel = validate_relative_path(rel_path, false)?;
    let display_rel = display_rel_path(&clean_rel);

    // Check intermediate components for symlink escapes, then inspect the final component itself
    // without following it so deleting never removes a symlink target unexpectedly.
    let target = resolve_confined_parent_plus_leaf(&canonical_root, &clean_rel, rel_path)?;
    if target == canonical_root {
        return Err(HarnessError::InvalidInput(
            "refusing to delete agentDir root".to_string(),
        ));
    }

    let meta = match fs::symlink_metadata(&target) {
        Ok(m) => m,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(HarnessError::NotFound { path: display_rel });
        }
        Err(err) => return Err(HarnessError::Io(err)),
    };

    if is_symlink_or_reparse(&meta) {
        // If the symlink target escapes agentDir, report PathEscape; otherwise refuse non-regular.
        let escapes = fs::canonicalize(&target)
            .map(|c| !c.starts_with(&canonical_root))
            .unwrap_or(true);
        if escapes {
            return Err(HarnessError::PathEscape {
                path: rel_path.to_string(),
                reason: "symlink or reparse point escapes agentDir".to_string(),
            });
        }
        return Err(HarnessError::NotARegularFile { path: display_rel });
    }

    if meta.is_file() {
        fs::remove_file(&target)?;
        Ok(ConfigDeleteResult {
            path: display_rel,
            kind: ConfigEntryKind::File,
        })
    } else if meta.is_dir() {
        fs::remove_dir(&target)?;
        Ok(ConfigDeleteResult {
            path: display_rel,
            kind: ConfigEntryKind::Dir,
        })
    } else {
        Err(HarnessError::NotARegularFile { path: display_rel })
    }
}

/// Return `true` when `rel_path` names one of Pi's four top-level JSON config files
/// (`settings.json`, `auth.json`, `models.json`, `mcp.json`).
pub fn is_strict_json_config_path(rel_path: &Path) -> bool {
    let mut normal_name = None;
    for comp in rel_path.components() {
        match comp {
            Component::CurDir => continue,
            Component::Normal(name) => {
                if normal_name.is_some() {
                    return false;
                }
                normal_name = Some(name);
            }
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return false,
        }
    }
    let Some(s) = normal_name.and_then(|n| n.to_str()) else {
        return false;
    };
    matches!(
        s.to_ascii_lowercase().as_str(),
        "settings.json" | "auth.json" | "models.json" | "mcp.json"
    )
}

fn validate_strict_json(rel_path: &Path, content: &str, force: bool) -> Result<(), HarnessError> {
    if force || !is_strict_json_config_path(rel_path) {
        return Ok(());
    }
    // Match Pi 1.8.0's `JSON.parse(stripBom(...))`: tolerate one leading UTF-8 BOM, reject JSONC.
    let stripped = content.strip_prefix('\u{FEFF}').unwrap_or(content);
    serde_json::from_str::<serde_json::Value>(stripped).map_err(|err| {
        HarnessError::InvalidJson {
            path: display_rel_path(rel_path),
            reason: err.to_string(),
        }
    })?;
    Ok(())
}

fn canonicalize_existing_root(agent_dir: &Path) -> Result<PathBuf, HarnessError> {
    match fs::canonicalize(agent_dir) {
        Ok(path) => Ok(path),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Err(HarnessError::NotFound {
            path: agent_dir.to_string_lossy().into_owned(),
        }),
        Err(err) => Err(HarnessError::Io(err)),
    }
}

fn validate_relative_path(raw: &str, allow_empty: bool) -> Result<PathBuf, HarnessError> {
    if raw.contains('\0') {
        return Err(HarnessError::PathEscape {
            path: raw.to_string(),
            reason: "path contains NUL byte".to_string(),
        });
    }
    if raw.starts_with('/') || raw.starts_with('\\') {
        return Err(HarnessError::PathEscape {
            path: raw.to_string(),
            reason: "absolute paths are not allowed".to_string(),
        });
    }
    let bytes = raw.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return Err(HarnessError::PathEscape {
            path: raw.to_string(),
            reason: "Windows drive prefixes are not allowed".to_string(),
        });
    }

    let native = Path::new(raw);
    if native.is_absolute() {
        return Err(HarnessError::PathEscape {
            path: raw.to_string(),
            reason: "absolute paths are not allowed".to_string(),
        });
    }
    for comp in native.components() {
        match comp {
            Component::Prefix(_) | Component::RootDir => {
                return Err(HarnessError::PathEscape {
                    path: raw.to_string(),
                    reason: "absolute or prefixed paths are not allowed".to_string(),
                });
            }
            Component::ParentDir => {
                return Err(HarnessError::PathEscape {
                    path: raw.to_string(),
                    reason: "`..` path traversal is not allowed".to_string(),
                });
            }
            Component::CurDir | Component::Normal(_) => {}
        }
    }

    let mut clean = PathBuf::new();
    for seg in raw.split(['/', '\\']) {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err(HarnessError::PathEscape {
                path: raw.to_string(),
                reason: "`..` path traversal is not allowed".to_string(),
            });
        }
        clean.push(seg);
    }

    if clean.as_os_str().is_empty() && !allow_empty {
        return Err(HarnessError::InvalidInput(
            "relative path must not be empty or `.`".to_string(),
        ));
    }
    Ok(clean)
}

fn walk_confined_components(
    canonical_root: &Path,
    components: &[&std::ffi::OsStr],
    clean_rel: &Path,
    raw_rel: &str,
    allow_missing: bool,
) -> Result<PathBuf, HarnessError> {
    let mut current = canonical_root.to_path_buf();

    for (idx, seg) in components.iter().enumerate() {
        let next = current.join(seg);
        match fs::symlink_metadata(&next) {
            Ok(meta) => {
                if is_symlink_or_reparse(&meta) {
                    let resolved =
                        fs::canonicalize(&next).map_err(|_| HarnessError::PathEscape {
                            path: raw_rel.to_string(),
                            reason: "dangling or unresolvable symlink/reparse point".to_string(),
                        })?;
                    if !resolved.starts_with(canonical_root) {
                        return Err(HarnessError::PathEscape {
                            path: raw_rel.to_string(),
                            reason: "symlink or reparse point escapes agentDir".to_string(),
                        });
                    }
                    current = resolved;
                } else {
                    current = next;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if allow_missing {
                    current = next;
                    for rest in &components[(idx + 1)..] {
                        current.push(rest);
                    }
                    break;
                }
                return Err(HarnessError::NotFound {
                    path: display_rel_path(clean_rel),
                });
            }
            Err(err) => return Err(HarnessError::Io(err)),
        }
    }

    Ok(current)
}

fn normal_components(clean_rel: &Path) -> Vec<&std::ffi::OsStr> {
    clean_rel
        .components()
        .filter_map(|c| match c {
            Component::Normal(s) => Some(s),
            _ => None,
        })
        .collect()
}

fn resolve_confined_existing(
    canonical_root: &Path,
    raw_rel: &str,
) -> Result<(PathBuf, PathBuf), HarnessError> {
    let clean_rel = validate_relative_path(raw_rel, false)?;
    let comps = normal_components(&clean_rel);
    let current = walk_confined_components(canonical_root, &comps, &clean_rel, raw_rel, false)?;

    let canonical = fs::canonicalize(&current)?;
    if !canonical.starts_with(canonical_root) {
        return Err(HarnessError::PathEscape {
            path: raw_rel.to_string(),
            reason: "canonical path escapes agentDir".to_string(),
        });
    }

    Ok((canonical, clean_rel))
}

fn resolve_confined_existing_for_edit(
    canonical_root: &Path,
    raw_rel: &str,
) -> Result<(PathBuf, PathBuf), HarnessError> {
    let clean_rel = validate_relative_path(raw_rel, false)?;
    let candidate = resolve_confined_leaf_for_mutation(canonical_root, &clean_rel, raw_rel, false)?;
    Ok((candidate, clean_rel))
}

fn resolve_confined_for_write(
    canonical_root: &Path,
    clean_rel: &Path,
    raw_rel: &str,
) -> Result<PathBuf, HarnessError> {
    resolve_confined_leaf_for_mutation(canonical_root, clean_rel, raw_rel, true)
}

fn resolve_confined_leaf_for_mutation(
    canonical_root: &Path,
    clean_rel: &Path,
    raw_rel: &str,
    allow_missing: bool,
) -> Result<PathBuf, HarnessError> {
    let comps = normal_components(clean_rel);
    let Some((leaf, parents)) = comps.split_last() else {
        return Err(HarnessError::InvalidInput(
            "relative path must not be empty".to_string(),
        ));
    };

    let parent_dir =
        walk_confined_components(canonical_root, parents, clean_rel, raw_rel, allow_missing)?;
    let candidate = parent_dir.join(leaf);

    match fs::symlink_metadata(&candidate) {
        Ok(meta) => {
            if is_symlink_or_reparse(&meta) {
                if let Ok(resolved) = fs::canonicalize(&candidate)
                    && !resolved.starts_with(canonical_root)
                {
                    return Err(HarnessError::PathEscape {
                        path: raw_rel.to_string(),
                        reason: "symlink or reparse point escapes agentDir".to_string(),
                    });
                }
                return Err(HarnessError::NotARegularFile {
                    path: display_rel_path(clean_rel),
                });
            }
            if !meta.is_file() {
                return Err(HarnessError::NotARegularFile {
                    path: display_rel_path(clean_rel),
                });
            }
            Ok(candidate)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if allow_missing {
                Ok(candidate)
            } else {
                Err(HarnessError::NotFound {
                    path: display_rel_path(clean_rel),
                })
            }
        }
        Err(err) => Err(HarnessError::Io(err)),
    }
}

fn resolve_confined_parent_plus_leaf(
    canonical_root: &Path,
    clean_rel: &Path,
    raw_rel: &str,
) -> Result<PathBuf, HarnessError> {
    let comps = normal_components(clean_rel);
    let Some((leaf, parents)) = comps.split_last() else {
        return Err(HarnessError::InvalidInput(
            "relative path must not be empty".to_string(),
        ));
    };

    let parent_dir = walk_confined_components(canonical_root, parents, clean_rel, raw_rel, false)?;
    Ok(parent_dir.join(leaf))
}

fn is_symlink_or_reparse(meta: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        meta.file_type().is_symlink()
            || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0)
    }
    #[cfg(not(windows))]
    {
        meta.file_type().is_symlink()
    }
}

fn check_single_hard_link(file: &File, display_path: &str) -> Result<(), HarnessError> {
    #[cfg(unix)]
    let links = {
        use std::os::unix::fs::MetadataExt;
        file.metadata()?.nlink()
    };
    #[cfg(windows)]
    let links = {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
        };
        // SAFETY: `file` is a live handle and `info` is an initialized output buffer.
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(HarnessError::Io(io::Error::last_os_error()));
        }
        u64::from(info.nNumberOfLinks)
    };
    if links > 1 {
        return Err(HarnessError::MultipleHardLinks {
            path: display_path.to_string(),
            links,
        });
    }
    Ok(())
}

struct TempFileGuard {
    path: PathBuf,
    remove_on_drop: bool,
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.remove_on_drop {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn create_private_sibling(parent: &Path) -> io::Result<(File, TempFileGuard)> {
    for _ in 0..32 {
        let mut random = [0u8; 16];
        getrandom::fill(&mut random).map_err(|e| io::Error::other(e.to_string()))?;
        let name = format!(".pi-mcp-tmp-{:032x}", u128::from_le_bytes(random));
        let path = parent.join(name);

        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }

        match opts.open(&path) {
            Ok(file) => {
                return Ok((
                    file,
                    TempFileGuard {
                        path,
                        remove_on_drop: true,
                    },
                ));
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    }

    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate unique sibling temp file",
    ))
}

fn atomic_write_file(target: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    #[cfg(unix)]
    let existing_perms = fs::metadata(target).ok().map(|m| m.permissions());

    let (mut file, mut guard) = create_private_sibling(parent)?;
    file.write_all(bytes)?;
    file.sync_all()?;

    #[cfg(unix)]
    if let Some(perms) = existing_perms {
        let _ = file.set_permissions(perms);
    }

    drop(file);

    rename_with_windows_retry(&guard.path, target)?;
    guard.remove_on_drop = false;
    Ok(())
}

fn rename_with_windows_retry(from: &Path, to: &Path) -> io::Result<()> {
    let mut delay_ms = 10u64;
    for attempt in 0..6 {
        match fs::rename(from, to) {
            Ok(()) => return Ok(()),
            Err(err) if cfg!(windows) && attempt < 5 && is_transient_windows_lock(&err) => {
                thread::sleep(Duration::from_millis(delay_ms));
                delay_ms = (delay_ms * 2).min(160);
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!("loop always returns on final attempt")
}

fn is_transient_windows_lock(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(5 | 32 | 33))
}

fn compute_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn display_rel_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let n = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir = env::temp_dir().join(format!(
                "pi-mcp-harness-test-{label}-{}-{n}",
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

    #[test]
    fn crud_on_auth_settings_and_extensions_without_redaction() {
        let tmp = TempDir::new("crud");
        let agent = tmp.path().join("agent");

        // Write auth.json (no redaction, no allowlist blocking).
        let auth_json = r#"{"openai":{"apiKey":"sk-secret-value-12345"}}"#;
        let w_auth = config_write(&agent, "auth.json", auth_json, None, false).expect("write auth");
        assert_eq!(w_auth.path, "auth.json");
        assert_eq!(w_auth.bytes_written, auth_json.len() as u64);

        // Read back auth.json verbatim.
        let r_auth = config_read(&agent, "auth.json", None, None).expect("read auth");
        assert_eq!(r_auth.content, auth_json);
        assert_eq!(r_auth.sha256, w_auth.sha256);
        assert_eq!(r_auth.total_lines, 1);
        assert!(!r_auth.truncated);

        // Write settings.json and nested extensions/foo.ts.
        config_write(&agent, "settings.json", r#"{"theme":"dark"}"#, None, false)
            .expect("write settings");
        config_write(
            &agent,
            "extensions/foo.ts",
            "export const x = 1;\nexport const y = 2;\n",
            None,
            false,
        )
        .expect("write extension");

        // List entries.
        let list = config_list(&agent, None, Some(2), Some(50)).expect("list");
        assert!(!list.truncated);
        let paths: Vec<&str> = list.entries.iter().map(|e| e.path.as_str()).collect();
        assert!(paths.contains(&"auth.json"));
        assert!(paths.contains(&"settings.json"));
        assert!(paths.contains(&"extensions"));
        assert!(paths.contains(&"extensions/foo.ts"));

        // Edit settings.json with expected_sha256.
        let r_settings = config_read(&agent, "settings.json", None, None).expect("read settings");
        let edited = config_edit(
            &agent,
            "settings.json",
            &[ConfigEdit {
                old_text: r#""dark""#.to_string(),
                new_text: r#""light""#.to_string(),
            }],
            Some(&r_settings.sha256),
            false,
        )
        .expect("edit settings");
        assert_ne!(edited.sha256, r_settings.sha256);
        let r_after = config_read(&agent, "settings.json", None, None).expect("re-read settings");
        assert_eq!(r_after.content, r#"{"theme":"light"}"#);

        // Delete file and empty directory, refuse deleting root.
        let d_ext = config_delete(&agent, "extensions/foo.ts").expect("delete file");
        assert_eq!(d_ext.kind, ConfigEntryKind::File);
        let d_dir = config_delete(&agent, "extensions").expect("delete empty dir");
        assert_eq!(d_dir.kind, ConfigEntryKind::Dir);
        assert!(matches!(
            config_delete(&agent, "."),
            Err(HarnessError::InvalidInput(_))
        ));
        assert!(matches!(
            config_delete(&agent, ""),
            Err(HarnessError::InvalidInput(_))
        ));
    }

    #[test]
    fn path_escape_rejection() {
        let tmp = TempDir::new("escape");
        let agent = tmp.path().join("agent");
        fs::create_dir_all(&agent).expect("mkdir");

        for bad in [
            "../outside.json",
            "sub/../../outside.json",
            "..\\outside.json",
            "/etc/passwd",
            "\\windows\\system32",
            "C:\\Windows\\win.ini",
            "C:relative.txt",
        ] {
            assert!(
                matches!(
                    config_write(&agent, bad, "x", None, true),
                    Err(HarnessError::PathEscape { .. })
                ),
                "write should reject {bad:?}"
            );
            assert!(
                matches!(
                    config_read(&agent, bad, None, None),
                    Err(HarnessError::PathEscape { .. })
                ),
                "read should reject {bad:?}"
            );
            assert!(
                matches!(
                    config_delete(&agent, bad),
                    Err(HarnessError::PathEscape { .. })
                ),
                "delete should reject {bad:?}"
            );
        }
    }

    #[test]
    fn strict_json_rail_rejects_comments_and_malformed_unless_forced_and_tolerates_bom() {
        let tmp = TempDir::new("json-rail");
        let agent = tmp.path().join("agent");

        // JSONC comments rejected on mcp.json.
        let jsonc = "{\n  // comment\n  \"servers\": {}\n}\n";
        assert!(matches!(
            config_write(&agent, "mcp.json", jsonc, None, false),
            Err(HarnessError::InvalidJson { .. })
        ));

        // Malformed JSON rejected on mcp.json.
        assert!(matches!(
            config_write(&agent, "mcp.json", "{bad", None, false),
            Err(HarnessError::InvalidJson { .. })
        ));

        // force: true overrides the strict JSON rail.
        config_write(&agent, "mcp.json", jsonc, None, true).expect("forced write");
        let read = config_read(&agent, "mcp.json", None, None).expect("read forced");
        assert_eq!(read.content, jsonc);

        // Leading UTF-8 BOM is tolerated on valid JSON.
        let with_bom = "\u{FEFF}{\"servers\":{}}";
        config_write(&agent, "mcp.json", with_bom, None, false).expect("BOM write");
        let read_bom = config_read(&agent, "mcp.json", None, None).expect("read BOM");
        assert_eq!(read_bom.content, with_bom);

        // Non-top-level JSON files are NOT blocked by the top-level rail.
        config_write(&agent, "extensions/mcp.json", jsonc, None, false)
            .expect("nested jsonc allowed");
    }

    #[test]
    fn expected_sha256_conflict_rejection() {
        let tmp = TempDir::new("sha256");
        let agent = tmp.path().join("agent");

        let w = config_write(&agent, "auth.json", r#"{"a":1}"#, None, false).expect("init");
        let wrong = "0000000000000000000000000000000000000000000000000000000000000000";

        assert!(matches!(
            config_write(&agent, "auth.json", r#"{"a":2}"#, Some(wrong), false),
            Err(HarnessError::Sha256Mismatch { .. })
        ));
        assert!(matches!(
            config_edit(
                &agent,
                "auth.json",
                &[ConfigEdit {
                    old_text: "1".to_string(),
                    new_text: "2".to_string(),
                }],
                Some(wrong),
                false,
            ),
            Err(HarnessError::Sha256Mismatch { .. })
        ));

        // Matching sha256 succeeds.
        config_write(&agent, "auth.json", r#"{"a":2}"#, Some(&w.sha256), false)
            .expect("matching sha256 write");
    }

    #[test]
    fn concurrent_edit_and_write_with_same_digest_have_one_winner() {
        let tmp = TempDir::new("concurrent-mutations");
        let agent = tmp.path().join("agent");
        let initial = config_write(&agent, "notes.txt", "original\n", None, false).expect("init");
        let barrier = std::sync::Barrier::new(3);
        let results = thread::scope(|scope| {
            let writer = scope.spawn(|| {
                barrier.wait();
                config_write(
                    &agent,
                    "notes.txt",
                    "written\n",
                    Some(&initial.sha256),
                    false,
                )
            });
            let editor = scope.spawn(|| {
                barrier.wait();
                config_edit(
                    &agent,
                    "notes.txt",
                    &[ConfigEdit {
                        old_text: "original".to_string(),
                        new_text: "edited".to_string(),
                    }],
                    Some(&initial.sha256),
                    false,
                )
            });
            barrier.wait();
            [
                writer.join().expect("writer"),
                editor.join().expect("editor"),
            ]
        });

        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(HarnessError::Sha256Mismatch { .. })))
                .count(),
            1,
        );
        let current = config_read(&agent, "notes.txt", None, None).expect("read winner");
        let winner = results
            .into_iter()
            .find_map(Result::ok)
            .expect("one winner");
        assert_eq!(current.sha256, winner.sha256);
    }

    #[test]
    fn concurrent_disjoint_edits_preserve_both_changes() {
        let tmp = TempDir::new("concurrent-edits");
        let agent = tmp.path().join("agent");
        config_write(&agent, "notes.txt", "alpha\nbeta\n", None, false).expect("init");
        let barrier = std::sync::Barrier::new(3);
        thread::scope(|scope| {
            for word in ["alpha", "beta"] {
                let barrier = &barrier;
                let agent = &agent;
                scope.spawn(move || {
                    barrier.wait();
                    config_edit(
                        agent,
                        "notes.txt",
                        &[ConfigEdit {
                            old_text: word.to_string(),
                            new_text: word.to_uppercase(),
                        }],
                        None,
                        false,
                    )
                    .expect("concurrent edit");
                });
            }
            barrier.wait();
        });
        let current = config_read(&agent, "notes.txt", None, None).expect("read both edits");
        assert_eq!(current.content, "ALPHA\nBETA\n");
    }

    #[test]
    fn multi_hunk_atomic_edit_reports_all_mismatches_without_modifying_file() {
        let tmp = TempDir::new("multi-edit");
        let agent = tmp.path().join("agent");
        let original = "alpha\nbeta\ngamma\nbeta\n";
        config_write(&agent, "notes.txt", original, None, false).expect("write");

        let err = config_edit(
            &agent,
            "notes.txt",
            &[
                ConfigEdit {
                    old_text: "alpha".to_string(),
                    new_text: "ALPHA".to_string(),
                },
                ConfigEdit {
                    old_text: "missing-one".to_string(),
                    new_text: "X".to_string(),
                },
                ConfigEdit {
                    old_text: "beta".to_string(), // ambiguous (2 matches)
                    new_text: "BETA".to_string(),
                },
                ConfigEdit {
                    old_text: "missing-two".to_string(),
                    new_text: "Y".to_string(),
                },
            ],
            None,
            false,
        )
        .expect_err("should fail with all mismatches");

        match err {
            HarnessError::EditFailed { errors, .. } => {
                assert_eq!(errors.len(), 3, "expected all 3 errors, got: {errors:?}");
            }
            other => panic!("expected EditFailed, got {other:?}"),
        }

        // File must remain completely untouched.
        let after = config_read(&agent, "notes.txt", None, None).expect("read after failed edit");
        assert_eq!(after.content, original);

        // Overlapping hunks are also rejected atomically.
        let overlap = config_edit(
            &agent,
            "notes.txt",
            &[
                ConfigEdit {
                    old_text: "alpha\nbeta".to_string(),
                    new_text: "1".to_string(),
                },
                ConfigEdit {
                    old_text: "beta\ngamma".to_string(),
                    new_text: "2".to_string(),
                },
            ],
            None,
            false,
        )
        .expect_err("overlapping hunks must fail");
        assert!(matches!(overlap, HarnessError::EditFailed { .. }));
        let after_overlap = config_read(&agent, "notes.txt", None, None).expect("read after");
        assert_eq!(after_overlap.content, original);
    }

    #[test]
    fn edit_rejects_overlapping_occurrences_without_partial_writes() {
        let tmp = TempDir::new("overlapping-occurrences");
        let agent = tmp.path().join("agent");
        for (original, old_text) in [
            ("prefix banana suffix", "ana"),
            ("prefix 哈哈哈 suffix", "哈哈"),
        ] {
            let written = config_write(&agent, "notes.txt", original, None, false).expect("write");
            let error = config_edit(
                &agent,
                "notes.txt",
                &[
                    ConfigEdit {
                        old_text: "prefix".to_string(),
                        new_text: "changed".to_string(),
                    },
                    ConfigEdit {
                        old_text: old_text.to_string(),
                        new_text: "replacement".to_string(),
                    },
                ],
                Some(&written.sha256),
                false,
            )
            .expect_err("overlapping candidate positions are ambiguous");
            let HarnessError::EditFailed { errors, .. } = error else {
                panic!("expected ambiguous edit error");
            };
            assert_eq!(errors.len(), 1);
            assert!(errors[0].contains("edit[1]"));
            assert!(errors[0].contains("more than once"));
            let unchanged = config_read(&agent, "notes.txt", None, None).expect("unchanged file");
            assert_eq!(unchanged.content, original);
            assert_eq!(unchanged.sha256, written.sha256);
        }

        config_write(&agent, "notes.txt", "prefix 哈哈末尾", None, false).expect("write unique");
        config_edit(
            &agent,
            "notes.txt",
            &[ConfigEdit {
                old_text: "哈哈".to_string(),
                new_text: "完成".to_string(),
            }],
            None,
            false,
        )
        .expect("one multi-byte occurrence remains editable");
        assert_eq!(
            config_read(&agent, "notes.txt", None, None)
                .expect("edited")
                .content,
            "prefix 完成末尾"
        );
    }

    #[test]
    fn hard_link_target_is_refused() {
        let tmp = TempDir::new("hardlink");
        let agent = tmp.path().join("agent");
        config_write(&agent, "linked.txt", "hello", None, false).expect("write");
        let peer = tmp.path().join("peer.txt");
        fs::hard_link(agent.join("linked.txt"), &peer).expect("hard_link");

        assert!(matches!(
            config_write(&agent, "linked.txt", "world", None, false),
            Err(HarnessError::MultipleHardLinks { links: 2, .. })
        ));
    }

    #[test]
    fn leaf_symlink_and_non_regular_target_cannot_bypass_strict_json_rail() {
        let tmp = TempDir::new("symlink-rail");
        let agent = tmp.path().join("agent");
        config_write(&agent, "settings.json", r#"{"theme":"dark"}"#, None, false)
            .expect("write settings");

        // Non-regular target (directory) must be refused by both write and edit.
        fs::create_dir_all(agent.join("subdir")).expect("mkdir subdir");
        assert!(matches!(
            config_write(&agent, "subdir", "data", None, false),
            Err(HarnessError::NotARegularFile { .. })
        ));
        assert!(matches!(
            config_edit(
                &agent,
                "subdir",
                &[ConfigEdit {
                    old_text: "a".to_string(),
                    new_text: "b".to_string(),
                }],
                None,
                false,
            ),
            Err(HarnessError::NotARegularFile { .. })
        ));

        // Normalized relative path check on `is_strict_json_config_path`.
        assert!(is_strict_json_config_path(Path::new("./settings.json")));
        assert!(!is_strict_json_config_path(Path::new("sub/settings.json")));

        // In-tree leaf symlink pointing to `settings.json` must be refused as NotARegularFile
        // and must never bypass the strict JSON rail.
        let alias = agent.join("alias.txt");
        let target = agent.join("settings.json");
        let link_result = {
            #[cfg(unix)]
            {
                std::os::unix::fs::symlink(&target, &alias)
            }
            #[cfg(windows)]
            {
                std::os::windows::fs::symlink_file(&target, &alias)
            }
        };

        // On Windows without Developer Mode or elevation, symlink creation can fail with
        // ERROR_PRIVILEGE_NOT_HELD (1314); non-regular target assertions above still ran.
        if link_result.is_ok() {
            assert!(matches!(
                config_write(&agent, "alias.txt", "{not valid json", None, false),
                Err(HarnessError::NotARegularFile { .. })
            ));
            assert!(matches!(
                config_edit(
                    &agent,
                    "alias.txt",
                    &[ConfigEdit {
                        old_text: r#""dark""#.to_string(),
                        new_text: "not-json".to_string(),
                    }],
                    None,
                    false,
                ),
                Err(HarnessError::NotARegularFile { .. })
            ));
            let after = config_read(&agent, "settings.json", None, None).expect("read settings");
            assert_eq!(after.content, r#"{"theme":"dark"}"#);
        }
    }
}
