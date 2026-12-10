//! Architectural DAG and lint-suppression axiom gates (docs/design.md §2).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

/// Strict lower-triangular allowlist matching docs/design.md §2.
/// Every cross-top-module dependency in non-test `src/` code must appear here,
/// and `src/lib.rs` must declare exactly these 6 top-level modules.
const DAG_ALLOWLIST: &[(&str, &[&str])] = &[
    ("runtime", &[]),
    ("rpc", &["runtime"]),
    ("docs", &["runtime"]),
    ("harness", &["runtime"]),
    ("session", &["runtime", "rpc"]),
    ("mcp", &["runtime", "rpc", "docs", "harness", "session"]),
];

fn src_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src")
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = fs::read_dir(dir).expect("read src dir");
    for entry in entries {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|s| s.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn strip_cfg_test(source: &str) -> String {
    let mut out = String::with_capacity(source.len());
    let lines: Vec<&str> = source.lines().collect();
    let mut i = 0;
    while i < lines.len() {
        let trimmed = lines[i].trim();
        if trimmed == "#[cfg(test)]" {
            // Skip the following item (block or single statement)
            i += 1;
            let mut depth = 0i32;
            let mut saw_brace = false;
            while i < lines.len() {
                let line = lines[i];
                for ch in line.chars() {
                    if ch == '{' {
                        depth += 1;
                        saw_brace = true;
                    } else if ch == '}' {
                        depth -= 1;
                    }
                }
                i += 1;
                if saw_brace && depth <= 0 {
                    break;
                }
                if !saw_brace && line.trim().ends_with(';') {
                    break;
                }
            }
            continue;
        }
        out.push_str(lines[i]);
        out.push('\n');
        i += 1;
    }
    out
}

fn top_module_of(path: &Path) -> Option<String> {
    let rel = path.strip_prefix(src_dir()).ok()?;
    let first = rel.components().next()?.as_os_str().to_str()?;
    if first == "lib.rs" || first == "main.rs" {
        return None;
    }
    Some(first.trim_end_matches(".rs").to_string())
}

#[test]
fn lib_declares_exact_six_modules() {
    let lib_src = fs::read_to_string(src_dir().join("lib.rs")).expect("read lib.rs");
    let mut declared = BTreeSet::new();
    for line in lib_src.lines() {
        let t = line.trim();
        if let Some(rest) = t
            .strip_prefix("pub mod ")
            .or_else(|| t.strip_prefix("mod "))
            && let Some(name) = rest.strip_suffix(';')
        {
            declared.insert(name.trim().to_string());
        }
    }
    let expected: BTreeSet<String> = DAG_ALLOWLIST
        .iter()
        .map(|(m, _)| (*m).to_string())
        .collect();
    assert_eq!(
        declared, expected,
        "src/lib.rs top-level modules must match DAG_ALLOWLIST"
    );
}

#[test]
fn module_dag_is_strictly_lower_triangular_and_rmcp_isolated() {
    let allow: BTreeMap<&str, BTreeSet<&str>> = DAG_ALLOWLIST
        .iter()
        .map(|(m, deps)| (*m, deps.iter().copied().collect()))
        .collect();
    let all_mods: BTreeSet<&str> = allow.keys().copied().collect();

    let mut files = Vec::new();
    collect_rs_files(&src_dir(), &mut files);

    for path in files {
        let Some(owner) = top_module_of(&path) else {
            continue;
        };
        let allowed = allow.get(owner.as_str()).unwrap_or_else(|| {
            panic!(
                "unexpected top-level module `{owner}` in {}",
                path.display()
            )
        });
        let raw = fs::read_to_string(&path).expect("read rs file");
        let code = strip_cfg_test(&raw);

        // 1. Zero non-test #[allow(...)] suppressions.
        assert!(
            !code.contains("#[allow(") && !code.contains("#![allow("),
            "non-test #[allow(...)] is forbidden in {}",
            path.display()
        );

        // 2. rmcp isolated strictly to mcp.
        if owner != "mcp" {
            assert!(
                !code.contains("rmcp::") && !code.contains("use rmcp"),
                "rmcp must be isolated to `mcp`, found in {}",
                path.display()
            );
        }

        // 3. Cross-module crate:: references must obey lower-triangular allowlist.
        for candidate in &all_mods {
            if *candidate == owner.as_str() {
                continue;
            }
            let needle = format!("crate::{candidate}");
            let needle_colon = format!("{needle}::");
            let needle_semi = format!("{needle};");
            let needle_space = format!("{needle} ");
            let needle_brace = format!("{needle},");
            let mentions = code.contains(&needle_colon)
                || code.contains(&needle_semi)
                || code.contains(&needle_space)
                || code.contains(&needle_brace);
            if mentions {
                assert!(
                    allowed.contains(candidate),
                    "DAG violation: `{owner}` ({}) references `crate::{candidate}`, allowed: {allowed:?}",
                    path.display()
                );
            }
        }
    }
}
