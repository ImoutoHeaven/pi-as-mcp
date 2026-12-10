//! Self-discovery: cached read-only Pi CLI inspection and confined bundled `docs/*.md` reader.
//!
//! Depends on `runtime` only (`docs/design.md` §§2, 3.5, 6.2; zero `rmcp` imports).

use crate::runtime::{
    CaptureOutput, RuntimeError, resolve_pi_command, resolve_pi_docs_dir, run_pi_capture,
};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

const HELP_TIMEOUT: Duration = Duration::from_secs(10);
const VERSION_TIMEOUT: Duration = Duration::from_secs(10);
const MODELS_TIMEOUT: Duration = Duration::from_secs(15);
const EXTENSIONS_TIMEOUT: Duration = Duration::from_secs(10);
const MCP_LIST_TIMEOUT: Duration = Duration::from_secs(15);
const VERSION_CACHE_TTL: Duration = Duration::from_secs(5);
const DYNAMIC_CACHE_TTL: Duration = Duration::from_secs(60);

/// Errors returned by [`Discovery`] inspection and bundled documentation reads.
#[derive(Debug)]
pub enum DocsError {
    /// Requested bundled doc does not exist (`-32002` for legacy, `-32602` for modern MCP peers).
    NotFound(String),
    /// Requested documentation name is invalid or escapes the confined `docs/` directory.
    InvalidDocName { name: String, reason: String },
    /// Pi's bundled `docs/` directory could not be located.
    DocsDirNotFound { agent_dir: PathBuf },
    /// A read-only `pi` inspection command exited with a non-zero status.
    CommandFailed {
        command: String,
        exit_code: Option<i32>,
        stderr: String,
    },
    /// Underlying runtime resolution, spawn, or timeout error.
    Runtime(RuntimeError),
    /// Filesystem I/O error.
    Io(io::Error),
}

impl fmt::Display for DocsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(name) => write!(f, "documentation file not found: {name}"),
            Self::InvalidDocName { name, reason } => {
                write!(f, "invalid documentation name {name:?}: {reason}")
            }
            Self::DocsDirNotFound { agent_dir } => write!(
                f,
                "could not locate Pi bundled docs directory for agentDir {}",
                agent_dir.display()
            ),
            Self::CommandFailed {
                command,
                exit_code,
                stderr,
            } => {
                let code = exit_code.map_or_else(|| "unknown".to_string(), |c| c.to_string());
                if stderr.trim().is_empty() {
                    write!(f, "`{command}` failed with exit code {code}")
                } else {
                    write!(
                        f,
                        "`{command}` failed with exit code {code}: {}",
                        stderr.trim()
                    )
                }
            }
            Self::Runtime(err) => write!(f, "{err}"),
            Self::Io(err) => write!(f, "docs I/O error: {err}"),
        }
    }
}

impl std::error::Error for DocsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(err) => Some(err),
            Self::Io(err) => Some(err),
            Self::NotFound(_)
            | Self::InvalidDocName { .. }
            | Self::DocsDirNotFound { .. }
            | Self::CommandFailed { .. } => None,
        }
    }
}

impl From<RuntimeError> for DocsError {
    fn from(value: RuntimeError) -> Self {
        Self::Runtime(value)
    }
}

impl From<io::Error> for DocsError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

#[derive(Debug, Clone)]
struct TimedEntry {
    value: String,
    inserted_at: Instant,
}

impl TimedEntry {
    fn is_fresh(&self, ttl: Duration) -> bool {
        self.inserted_at.elapsed() < ttl
    }
}

#[derive(Clone, Copy)]
enum TimedBucket {
    Version,
    Models,
    Extensions,
    McpList,
}

#[derive(Debug, Default)]
struct CacheState {
    generation: u64,
    /// Keyed by `(resolved_pi_path, agent_dir)` with short 5s TTL so external upgrades are noticed.
    version: HashMap<(PathBuf, PathBuf), TimedEntry>,
    /// Keyed by `(resolved_pi_path, pi_version)`.
    help: HashMap<(PathBuf, String), String>,
    /// Keyed by `(resolved_pi_path, agent_dir)` with 60s TTL.
    models: HashMap<(PathBuf, PathBuf), TimedEntry>,
    /// Keyed by `(resolved_pi_path, agent_dir)` with 60s TTL.
    extensions: HashMap<(PathBuf, PathBuf), TimedEntry>,
    /// Keyed by `(resolved_pi_path, agent_dir)` with 60s TTL.
    mcp_list: HashMap<(PathBuf, PathBuf), TimedEntry>,
    /// Keyed by `(canonical_docs_root, package_version)`.
    doc_index: HashMap<(PathBuf, String), Vec<String>>,
    /// Keyed by `(canonical_docs_root, package_version, doc_name)`.
    doc_files: HashMap<(PathBuf, String, String), String>,
}

impl CacheState {
    fn clear(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.version.clear();
        self.help.clear();
        self.models.clear();
        self.extensions.clear();
        self.mcp_list.clear();
        self.doc_index.clear();
        self.doc_files.clear();
    }

    fn timed_map(&self, bucket: TimedBucket) -> &HashMap<(PathBuf, PathBuf), TimedEntry> {
        match bucket {
            TimedBucket::Version => &self.version,
            TimedBucket::Models => &self.models,
            TimedBucket::Extensions => &self.extensions,
            TimedBucket::McpList => &self.mcp_list,
        }
    }

    fn timed_map_mut(
        &mut self,
        bucket: TimedBucket,
    ) -> &mut HashMap<(PathBuf, PathBuf), TimedEntry> {
        match bucket {
            TimedBucket::Version => &mut self.version,
            TimedBucket::Models => &mut self.models,
            TimedBucket::Extensions => &mut self.extensions,
            TimedBucket::McpList => &mut self.mcp_list,
        }
    }
}

#[derive(Debug)]
struct DiscoveryInner {
    agent_dir: PathBuf,
    cache: RwLock<CacheState>,
}

/// Thread-safe, cloneable cache for read-only Pi CLI inspection and bundled `docs/*.md` access.
#[derive(Debug, Clone)]
pub struct Discovery {
    inner: Arc<DiscoveryInner>,
}

impl Discovery {
    /// Create a new [`Discovery`] rooted at the given default `agentDir`.
    pub fn new(agent_dir: PathBuf) -> Self {
        Self {
            inner: Arc::new(DiscoveryInner {
                agent_dir,
                cache: RwLock::new(CacheState::default()),
            }),
        }
    }

    /// Default `agentDir` configured for this [`Discovery`] instance.
    pub fn agent_dir(&self) -> &Path {
        &self.inner.agent_dir
    }

    /// Clear all cached CLI inspection and documentation entries immediately.
    pub fn invalidate(&self) {
        if let Ok(mut guard) = self.inner.cache.write() {
            guard.clear();
        }
    }

    fn effective_agent_dir<'a>(&'a self, override_dir: Option<&'a Path>) -> &'a Path {
        override_dir.unwrap_or(&self.inner.agent_dir)
    }

    async fn cached_ttl_capture<F>(
        &self,
        agent_dir: Option<&Path>,
        bucket: TimedBucket,
        ttl: Duration,
        args: &[&str],
        timeout: Duration,
        format_output: F,
    ) -> Result<String, DocsError>
    where
        F: FnOnce(&CaptureOutput) -> Result<String, DocsError>,
    {
        let dir = self.effective_agent_dir(agent_dir);
        let generation = self.inner.cache.read().ok().map(|guard| guard.generation);
        let pi = resolve_pi_command(dir)?;
        let key = (pi.display_path.clone(), dir.to_path_buf());

        if let Ok(guard) = self.inner.cache.read()
            && let Some(entry) = guard.timed_map(bucket).get(&key)
            && entry.is_fresh(ttl)
        {
            return Ok(entry.value.clone());
        }

        let owned_args: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
        let output = run_pi_capture(&pi, dir, &owned_args, None, &BTreeMap::new(), timeout).await?;
        let text = format_output(&output)?;

        if let Ok(mut guard) = self.inner.cache.write()
            && Some(guard.generation) == generation
        {
            guard.timed_map_mut(bucket).insert(
                key,
                TimedEntry {
                    value: text.clone(),
                    inserted_at: Instant::now(),
                },
            );
        }
        Ok(text)
    }

    fn doc_cache_scope(canon_root: &Path) -> Option<(PathBuf, String)> {
        let package_json = fs::read_to_string(canon_root.parent()?.join("package.json")).ok()?;
        let package: serde_json::Value = serde_json::from_str(&package_json).ok()?;
        let version = package.get("version")?.as_str()?.trim();
        (!version.is_empty()).then(|| (canon_root.to_path_buf(), version.to_string()))
    }

    /// Run `pi --version` (10s timeout), cached with a short 5s TTL.
    pub async fn version(&self) -> Result<String, DocsError> {
        self.version_with_agent_dir(None).await
    }

    /// Run `pi --version` (10s timeout) with an optional `agentDir` override.
    pub async fn version_with_agent_dir(
        &self,
        agent_dir: Option<&Path>,
    ) -> Result<String, DocsError> {
        self.cached_ttl_capture(
            agent_dir,
            TimedBucket::Version,
            VERSION_CACHE_TTL,
            &["--version"],
            VERSION_TIMEOUT,
            |out| Ok(require_success("pi --version", out)?.trim().to_string()),
        )
        .await
    }

    /// Run `pi --help` (10s timeout), cached by `(resolved_pi_path, pi_version)`.
    pub async fn help(&self) -> Result<String, DocsError> {
        self.help_with_agent_dir(None).await
    }

    /// Run `pi --help` (10s timeout) with an optional `agentDir` override.
    pub async fn help_with_agent_dir(&self, agent_dir: Option<&Path>) -> Result<String, DocsError> {
        let dir = self.effective_agent_dir(agent_dir);
        let generation = self.inner.cache.read().ok().map(|guard| guard.generation);
        let pi = resolve_pi_command(dir)?;
        let version = self.version_with_agent_dir(Some(dir)).await?;
        let key = (pi.display_path.clone(), version);

        if let Ok(guard) = self.inner.cache.read()
            && let Some(cached) = guard.help.get(&key)
        {
            return Ok(cached.clone());
        }

        let args = vec!["--help".to_string()];
        let output = run_pi_capture(&pi, dir, &args, None, &BTreeMap::new(), HELP_TIMEOUT).await?;
        let text = require_success("pi --help", &output)?;

        if let Ok(mut guard) = self.inner.cache.write()
            && Some(guard.generation) == generation
        {
            guard.help.insert(key, text.clone());
        }
        Ok(text)
    }

    /// Run `pi --list-models` (15s timeout), cached with a 60s TTL.
    pub async fn models(&self) -> Result<String, DocsError> {
        self.models_with_agent_dir(None).await
    }

    /// Run `pi --list-models` (15s timeout) with an optional `agentDir` override.
    pub async fn models_with_agent_dir(
        &self,
        agent_dir: Option<&Path>,
    ) -> Result<String, DocsError> {
        self.cached_ttl_capture(
            agent_dir,
            TimedBucket::Models,
            DYNAMIC_CACHE_TTL,
            &["--list-models"],
            MODELS_TIMEOUT,
            |out| require_success("pi --list-models", out),
        )
        .await
    }

    /// Run `pi list` (10s timeout), cached with a 60s TTL.
    pub async fn extensions(&self) -> Result<String, DocsError> {
        self.extensions_with_agent_dir(None).await
    }

    /// Run `pi list` (10s timeout) with an optional `agentDir` override.
    pub async fn extensions_with_agent_dir(
        &self,
        agent_dir: Option<&Path>,
    ) -> Result<String, DocsError> {
        self.cached_ttl_capture(
            agent_dir,
            TimedBucket::Extensions,
            DYNAMIC_CACHE_TTL,
            &["list"],
            EXTENSIONS_TIMEOUT,
            |out| require_success("pi list", out),
        )
        .await
    }

    /// Run `pi mcp list` (15s timeout), cached with a 60s TTL.
    ///
    /// Non-zero exit codes (for example, when a configured MCP server is disconnected) still
    /// return stdout/stderr annotated with the exit code rather than failing.
    pub async fn mcp_list(&self) -> Result<String, DocsError> {
        self.mcp_list_with_agent_dir(None).await
    }

    /// Run `pi mcp list` (15s timeout) with an optional `agentDir` override.
    pub async fn mcp_list_with_agent_dir(
        &self,
        agent_dir: Option<&Path>,
    ) -> Result<String, DocsError> {
        self.cached_ttl_capture(
            agent_dir,
            TimedBucket::McpList,
            DYNAMIC_CACHE_TTL,
            &["mcp", "list"],
            MCP_LIST_TIMEOUT,
            |out| Ok(format_mcp_list_output(out)),
        )
        .await
    }

    /// Discover bundled Pi `docs/*.md` filenames sorted lexicographically, skipping symlinks
    /// that escape `docs/`.
    pub fn list_docs(&self) -> Result<Vec<String>, DocsError> {
        self.list_docs_with_agent_dir(None)
    }

    /// Discover bundled Pi `docs/*.md` filenames with an optional `agentDir` override.
    pub fn list_docs_with_agent_dir(
        &self,
        agent_dir: Option<&Path>,
    ) -> Result<Vec<String>, DocsError> {
        let dir = self.effective_agent_dir(agent_dir);
        let generation = self.inner.cache.read().ok().map(|guard| guard.generation);
        let canon_root = resolve_canonical_docs_dir(dir)?;
        let cache_key = Self::doc_cache_scope(&canon_root);

        if let Some(key) = &cache_key
            && let Ok(guard) = self.inner.cache.read()
            && let Some(cached) = guard.doc_index.get(key)
        {
            return Ok(cached.clone());
        }

        let mut names = Vec::new();
        for entry in fs::read_dir(&canon_root)? {
            let entry = entry?;
            let path = entry.path();
            let Some(file_name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            let is_markdown = Path::new(&file_name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("md"));
            if !is_markdown {
                continue;
            }
            let Ok(canon_entry) = fs::canonicalize(&path) else {
                continue;
            };
            if !is_strictly_inside(&canon_entry, &canon_root) || !canon_entry.is_file() {
                continue;
            }
            names.push(file_name);
        }
        names.sort();

        if let Some(key) = cache_key
            && let Ok(mut guard) = self.inner.cache.write()
            && Some(guard.generation) == generation
        {
            guard.doc_index.insert(key, names.clone());
        }
        Ok(names)
    }

    /// Read a bundled Pi Markdown documentation file strictly confined to `docs/`.
    pub fn read_doc(&self, name: &str) -> Result<String, DocsError> {
        self.read_doc_with_agent_dir(None, name)
    }

    /// Read a bundled Pi Markdown documentation file with an optional `agentDir` override.
    pub fn read_doc_with_agent_dir(
        &self,
        agent_dir: Option<&Path>,
        name: &str,
    ) -> Result<String, DocsError> {
        validate_doc_name(name)?;
        let dir = self.effective_agent_dir(agent_dir);
        let generation = self.inner.cache.read().ok().map(|guard| guard.generation);
        let canon_root = resolve_canonical_docs_dir(dir)?;
        let cache_key = Self::doc_cache_scope(&canon_root)
            .map(|(root, version)| (root, version, name.to_string()));

        if let Some(key) = &cache_key
            && let Ok(guard) = self.inner.cache.read()
            && let Some(cached) = guard.doc_files.get(key)
        {
            return Ok(cached.clone());
        }

        let candidate = canon_root.join(name);
        let sym_meta = match fs::symlink_metadata(&candidate) {
            Ok(meta) => meta,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Err(DocsError::NotFound(name.to_string()));
            }
            Err(err) => return Err(DocsError::Io(err)),
        };

        let canon_path = match fs::canonicalize(&candidate) {
            Ok(path) => path,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if sym_meta.file_type().is_symlink() {
                    return Err(DocsError::InvalidDocName {
                        name: name.to_string(),
                        reason: "symlink target does not exist".to_string(),
                    });
                }
                return Err(DocsError::NotFound(name.to_string()));
            }
            Err(err) => return Err(DocsError::Io(err)),
        };

        if !is_strictly_inside(&canon_path, &canon_root) {
            return Err(DocsError::InvalidDocName {
                name: name.to_string(),
                reason: "path escapes bundled docs directory".to_string(),
            });
        }

        if !fs::metadata(&canon_path)?.is_file() {
            return Err(DocsError::InvalidDocName {
                name: name.to_string(),
                reason: "target is not a regular file".to_string(),
            });
        }

        let content = fs::read_to_string(&canon_path)?;
        if let Some(key) = cache_key
            && let Ok(mut guard) = self.inner.cache.write()
            && Some(guard.generation) == generation
        {
            guard.doc_files.insert(key, content.clone());
        }
        Ok(content)
    }
}

fn resolve_canonical_docs_dir(agent_dir: &Path) -> Result<PathBuf, DocsError> {
    let docs_dir = resolve_pi_docs_dir(agent_dir).ok_or_else(|| DocsError::DocsDirNotFound {
        agent_dir: agent_dir.to_path_buf(),
    })?;
    Ok(fs::canonicalize(docs_dir)?)
}

fn validate_doc_name(name: &str) -> Result<(), DocsError> {
    if name.is_empty() {
        return Err(DocsError::InvalidDocName {
            name: name.to_string(),
            reason: "name must not be empty".to_string(),
        });
    }
    if name.contains('\0') {
        return Err(DocsError::InvalidDocName {
            name: name.to_string(),
            reason: "name must not contain NUL bytes".to_string(),
        });
    }
    if name.contains('/') || name.contains('\\') || name.contains(':') {
        return Err(DocsError::InvalidDocName {
            name: name.to_string(),
            reason: "path separators and drive prefixes are not allowed".to_string(),
        });
    }
    if name == "." || name == ".." || name.contains("..") {
        return Err(DocsError::InvalidDocName {
            name: name.to_string(),
            reason: "parent directory traversal is not allowed".to_string(),
        });
    }
    let path = Path::new(name);
    if path.is_absolute() {
        return Err(DocsError::InvalidDocName {
            name: name.to_string(),
            reason: "absolute paths are not allowed".to_string(),
        });
    }
    let mut components = path.components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(_)), None) => Ok(()),
        _ => Err(DocsError::InvalidDocName {
            name: name.to_string(),
            reason: "name must be a single filename within docs/".to_string(),
        }),
    }
}

fn is_strictly_inside(path: &Path, root: &Path) -> bool {
    path != root && path.starts_with(root)
}

fn require_success(command: &str, output: &CaptureOutput) -> Result<String, DocsError> {
    if !output.status.success() {
        return Err(DocsError::CommandFailed {
            command: command.to_string(),
            exit_code: output.status.code(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        });
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    if !stdout.is_empty() {
        Ok(stdout.into_owned())
    } else {
        Ok(String::from_utf8_lossy(&output.stderr).into_owned())
    }
}

fn format_mcp_list_output(output: &CaptureOutput) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    if output.status.success() {
        if stderr.trim().is_empty() {
            return stdout.into_owned();
        }
        if stdout.trim().is_empty() {
            return stderr.into_owned();
        }
        return format!("{}\n{}", stdout.trim_end(), stderr.trim_end());
    }

    let code = output
        .status
        .code()
        .map_or_else(|| "unknown".to_string(), |c| c.to_string());
    let mut out = format!("[exit code: {code}]");
    if !stdout.trim().is_empty() {
        out.push('\n');
        out.push_str(stdout.trim_end());
    }
    if !stderr.trim().is_empty() {
        out.push_str("\n[stderr]\n");
        out.push_str(stderr.trim_end());
    }
    out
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
                "pi-mcp-docs-test-{label}-{}-{n}",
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

    fn write_package_version(package_dir: &Path, version: &str) {
        fs::write(
            package_dir.join("package.json"),
            serde_json::json!({
                "name": "@earendil-works/pi-coding-agent",
                "version": version
            })
            .to_string(),
        )
        .expect("write package.json");
    }

    fn with_mock_pi(test_name: &str, check: impl FnOnce(&Path)) {
        if let Some(root) = env::var_os("PI_MCP_DOCS_TEST_ROOT") {
            check(Path::new(&root));
            return;
        }

        let tmp = TempDir::new("mock-pi");
        let package = tmp.path().join("package");
        fs::create_dir_all(package.join("bin")).expect("create bin");
        fs::create_dir_all(package.join("docs")).expect("create docs");
        write_package_version(&package, "1.8.0");
        let launcher = package.join("bin").join("pi-launcher.js");
        fs::write(
            &launcher,
            r#"
const fs = require("node:fs");
const path = require("node:path");
const args = process.argv.slice(2);
if (args.includes("--version")) {
    console.log("1.8.0");
    process.exit(0);
}
const dir = args[args.indexOf("--agent-dir") + 1];
const value = fs.readFileSync(path.join(dir, "value"), "utf8");
fs.writeFileSync(path.join(dir, "ready"), "");
function finish() {
    if (fs.existsSync(path.join(dir, "release"))) console.log(value);
    else setTimeout(finish, 10);
}
finish();
"#,
        )
        .expect("write launcher");

        let output = std::process::Command::new(env::current_exe().expect("test binary"))
            .args(["--exact", test_name, "--nocapture"])
            .env("PI_MCP_DOCS_TEST_ROOT", tmp.path())
            .env("PI_MCP_BIN", launcher)
            .output()
            .expect("run isolated docs test");
        assert!(
            output.status.success(),
            "isolated docs test failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn setup_managed_docs(tmp: &TempDir) -> (PathBuf, PathBuf) {
        let agent_dir = tmp.path().join("agent");
        let install_dir = agent_dir.join("install");
        let docs_dir = install_dir
            .join("releases")
            .join("1.8.0")
            .join("node_modules")
            .join("@earendil-works")
            .join("pi-coding-agent")
            .join("docs");
        fs::create_dir_all(&docs_dir).expect("create managed docs dir");
        write_package_version(docs_dir.parent().unwrap(), "1.8.0");
        fs::write(install_dir.join("current-version"), "1.8.0\n").expect("write current-version");
        (agent_dir, docs_dir)
    }

    #[test]
    fn list_and_read_bundled_docs_from_managed_install() {
        let tmp = TempDir::new("managed-docs");
        let (agent_dir, docs_dir) = setup_managed_docs(&tmp);

        fs::write(docs_dir.join("rpc-commands.md"), "# RPC Commands\n").expect("write rpc doc");
        fs::write(docs_dir.join("cli.md"), "# CLI Reference\n").expect("write cli doc");
        fs::write(
            docs_dir.join("models-configuration.md"),
            "# Models Configuration\n",
        )
        .expect("write models doc");
        fs::write(docs_dir.join("notes.txt"), "not markdown").expect("write non-md");
        fs::create_dir_all(docs_dir.join("nested.md")).expect("create dir named .md");

        let discovery = Discovery::new(agent_dir);
        let list = discovery.list_docs().expect("list docs");
        assert_eq!(
            list,
            vec!["cli.md", "models-configuration.md", "rpc-commands.md"]
        );

        let cli = discovery.read_doc("cli.md").expect("read cli.md");
        assert_eq!(cli, "# CLI Reference\n");

        let rpc = discovery
            .read_doc("rpc-commands.md")
            .expect("read rpc-commands.md");
        assert_eq!(rpc, "# RPC Commands\n");
    }

    #[test]
    fn read_doc_rejects_traversal_and_returns_not_found() {
        let tmp = TempDir::new("confinement");
        let (agent_dir, docs_dir) = setup_managed_docs(&tmp);
        fs::write(docs_dir.join("cli.md"), "# CLI\n").expect("write cli.md");
        fs::write(tmp.path().join("secret.md"), "top secret").expect("write secret.md");

        let discovery = Discovery::new(agent_dir);

        let invalid_names = [
            "",
            ".",
            "..",
            "../secret.md",
            "..\\secret.md",
            "a/../../secret.md",
            "a\\..\\..\\secret.md",
            "sub/cli.md",
            "/etc/passwd",
            r"C:\Windows\win.ini",
            "cli.md\0.txt",
        ];
        for bad in invalid_names {
            let err = discovery
                .read_doc(bad)
                .expect_err(&format!("expected invalid name rejection for {bad:?}"));
            assert!(
                matches!(err, DocsError::InvalidDocName { .. }),
                "expected InvalidDocName for {bad:?}, got {err:?}"
            );
        }

        let err = discovery
            .read_doc("does-not-exist.md")
            .expect_err("expected NotFound");
        assert!(
            matches!(err, DocsError::NotFound(ref name) if name == "does-not-exist.md"),
            "expected NotFound, got {err:?}"
        );
    }

    #[test]
    fn read_doc_and_list_docs_reject_escaping_symlinks() {
        let tmp = TempDir::new("symlink-escape");
        let (agent_dir, docs_dir) = setup_managed_docs(&tmp);
        fs::write(docs_dir.join("cli.md"), "# CLI\n").expect("write cli.md");
        let outside = tmp.path().join("outside-secret.md");
        fs::write(&outside, "secret").expect("write outside");

        let escape_link = docs_dir.join("escape.md");
        let link_result = {
            #[cfg(unix)]
            {
                std::os::unix::fs::symlink(&outside, &escape_link)
            }
            #[cfg(windows)]
            {
                std::os::windows::fs::symlink_file(&outside, &escape_link)
            }
        };

        // On Windows without Developer Mode or elevation, symlink creation can fail with
        // ERROR_PRIVILEGE_NOT_HELD (1314); skip symlink-specific assertion in that case.
        if link_result.is_err() {
            return;
        }

        let discovery = Discovery::new(agent_dir);
        let list = discovery.list_docs().expect("list docs");
        assert_eq!(list, vec!["cli.md"]);

        let err = discovery
            .read_doc("escape.md")
            .expect_err("escaping symlink must be rejected");
        assert!(
            matches!(err, DocsError::InvalidDocName { .. }),
            "expected InvalidDocName for escaping symlink, got {err:?}"
        );
    }

    #[test]
    fn invalidate_clears_all_cached_entries() {
        let tmp = TempDir::new("invalidate");
        let (agent_dir, docs_dir) = setup_managed_docs(&tmp);
        let cli_path = docs_dir.join("cli.md");
        fs::write(&cli_path, "v1").expect("write v1");

        let discovery = Discovery::new(agent_dir.clone());
        assert_eq!(discovery.read_doc("cli.md").expect("read v1"), "v1");
        assert_eq!(discovery.list_docs().expect("list v1"), vec!["cli.md"]);

        // Seed CLI cache entries directly to verify invalidate clears all buckets.
        {
            let mut guard = discovery.inner.cache.write().expect("write cache");
            let fake_bin = PathBuf::from("fake-pi");
            guard.version.insert(
                (fake_bin.clone(), agent_dir.clone()),
                TimedEntry {
                    value: "1.8.0".to_string(),
                    inserted_at: Instant::now(),
                },
            );
            guard
                .help
                .insert((fake_bin.clone(), "1.8.0".to_string()), "help".to_string());
            let entry = TimedEntry {
                value: "cached".to_string(),
                inserted_at: Instant::now(),
            };
            guard
                .models
                .insert((fake_bin.clone(), agent_dir.clone()), entry.clone());
            guard
                .extensions
                .insert((fake_bin.clone(), agent_dir.clone()), entry.clone());
            guard.mcp_list.insert((fake_bin, agent_dir), entry);
        }

        // Modify disk without invalidating: cache still serves v1.
        fs::write(&cli_path, "v2").expect("write v2");
        fs::write(docs_dir.join("mcp.md"), "# MCP\n").expect("write mcp.md");
        assert_eq!(discovery.read_doc("cli.md").expect("cached v1"), "v1");
        assert_eq!(discovery.list_docs().expect("cached list"), vec!["cli.md"]);

        // Invalidate clears every cache bucket and forces fresh reads.
        discovery.invalidate();
        {
            let guard = discovery.inner.cache.read().expect("read cache");
            assert!(guard.version.is_empty());
            assert!(guard.help.is_empty());
            assert!(guard.models.is_empty());
            assert!(guard.extensions.is_empty());
            assert!(guard.mcp_list.is_empty());
            assert!(guard.doc_index.is_empty());
            assert!(guard.doc_files.is_empty());
        }

        assert_eq!(discovery.read_doc("cli.md").expect("fresh v2"), "v2");
        assert_eq!(
            discovery.list_docs().expect("fresh list"),
            vec!["cli.md", "mcp.md"]
        );
    }

    #[test]
    fn docs_cache_is_version_scoped_across_managed_upgrades() {
        let tmp = TempDir::new("version-scope");
        let (agent_dir, docs_180) = setup_managed_docs(&tmp);
        fs::write(docs_180.join("cli.md"), "cli 1.8.0").expect("write 1.8.0 cli");

        let docs_190 = agent_dir
            .join("install")
            .join("releases")
            .join("1.9.0")
            .join("node_modules")
            .join("@earendil-works")
            .join("pi-coding-agent")
            .join("docs");
        fs::create_dir_all(&docs_190).expect("create 1.9.0 docs dir");
        write_package_version(docs_190.parent().unwrap(), "1.9.0");
        fs::write(docs_190.join("cli.md"), "cli 1.9.0").expect("write 1.9.0 cli");
        fs::write(docs_190.join("new-feature.md"), "# New\n").expect("write 1.9.0 new-feature");

        let discovery = Discovery::new(agent_dir.clone());
        assert_eq!(
            discovery.read_doc("cli.md").expect("read 1.8.0"),
            "cli 1.8.0"
        );
        assert_eq!(discovery.list_docs().expect("list 1.8.0"), vec!["cli.md"]);

        // Simulate external managed Pi upgrade to 1.9.0 without manual invalidate().
        fs::write(agent_dir.join("install").join("current-version"), "1.9.0\n")
            .expect("bump current-version");

        assert_eq!(
            discovery.read_doc("cli.md").expect("read 1.9.0"),
            "cli 1.9.0"
        );
        assert_eq!(
            discovery.list_docs().expect("list 1.9.0"),
            vec!["cli.md", "new-feature.md"]
        );
    }

    #[test]
    fn docs_cache_tracks_in_place_package_upgrade_without_managed_install() {
        with_mock_pi(
            "docs::tests::docs_cache_tracks_in_place_package_upgrade_without_managed_install",
            |root| {
                let package = root.join("package");
                let docs = package.join("docs");
                let discovery = Discovery::new(root.join("agent"));
                fs::write(docs.join("cli.md"), "cli 1.8.0").expect("write old doc");
                assert_eq!(discovery.read_doc("cli.md").unwrap(), "cli 1.8.0");
                assert_eq!(discovery.list_docs().unwrap(), vec!["cli.md"]);

                write_package_version(&package, "1.9.0");
                fs::write(docs.join("cli.md"), "cli 1.9.0").expect("replace doc");
                fs::write(docs.join("new.md"), "new").expect("add doc");
                assert_eq!(discovery.read_doc("cli.md").unwrap(), "cli 1.9.0");
                assert_eq!(discovery.list_docs().unwrap(), vec!["cli.md", "new.md"]);

                // Keep package discovery valid while making its version unavailable.
                fs::write(
                    package.join("package.json"),
                    r#"{"name":"@earendil-works/pi-coding-agent"}"#,
                )
                .expect("write unversioned package");
                assert_eq!(discovery.read_doc("cli.md").unwrap(), "cli 1.9.0");
                fs::write(docs.join("cli.md"), "unversioned change").expect("change doc");
                fs::write(docs.join("extra.md"), "extra").expect("add unversioned doc");
                assert_eq!(discovery.read_doc("cli.md").unwrap(), "unversioned change");
                assert_eq!(
                    discovery.list_docs().unwrap(),
                    vec!["cli.md", "extra.md", "new.md"]
                );
            },
        );
    }

    #[test]
    fn docs_cache_isolated_by_package_root_at_the_same_version() {
        let first = TempDir::new("docs-root-first");
        let second = TempDir::new("docs-root-second");
        let (first_agent, first_docs) = setup_managed_docs(&first);
        let (second_agent, second_docs) = setup_managed_docs(&second);
        fs::write(first_docs.join("cli.md"), "first package").unwrap();
        fs::write(second_docs.join("cli.md"), "second package").unwrap();
        fs::write(second_docs.join("extra.md"), "extra").unwrap();

        let discovery = Discovery::new(first_agent);
        assert_eq!(discovery.read_doc("cli.md").unwrap(), "first package");
        assert_eq!(discovery.list_docs().unwrap(), vec!["cli.md"]);
        assert_eq!(
            discovery
                .read_doc_with_agent_dir(Some(&second_agent), "cli.md")
                .unwrap(),
            "second package"
        );
        assert_eq!(
            discovery
                .list_docs_with_agent_dir(Some(&second_agent))
                .unwrap(),
            vec!["cli.md", "extra.md"]
        );
    }

    #[test]
    fn invalidate_prevents_in_flight_cli_results_from_repopulating_cache() {
        with_mock_pi(
            "docs::tests::invalidate_prevents_in_flight_cli_results_from_repopulating_cache",
            |root| {
                tokio::runtime::Runtime::new().unwrap().block_on(async {
                    for help in [false, true] {
                        let dir = root.join(if help { "help" } else { "models" });
                        fs::create_dir_all(&dir).unwrap();
                        fs::write(dir.join("value"), "old").unwrap();
                        let discovery = Discovery::new(dir.clone());
                        let pending_discovery = discovery.clone();
                        let pending = tokio::spawn(async move {
                            if help {
                                pending_discovery.help().await
                            } else {
                                pending_discovery.models().await
                            }
                        });
                        tokio::time::timeout(Duration::from_secs(10), async {
                            while !dir.join("ready").exists() {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        })
                        .await
                        .expect("mock capture read old configuration");

                        fs::write(dir.join("value"), "new").unwrap();
                        discovery.invalidate();
                        fs::write(dir.join("release"), "").unwrap();
                        assert_eq!(pending.await.unwrap().unwrap().trim(), "old");

                        let current = if help {
                            discovery.help().await
                        } else {
                            discovery.models().await
                        };
                        assert_eq!(current.unwrap().trim(), "new");
                    }
                });
            },
        );
    }

    #[test]
    fn mcp_list_formats_non_zero_exit_with_exit_code_and_streams() {
        #[cfg(unix)]
        let status = {
            use std::os::unix::process::ExitStatusExt;
            std::process::ExitStatus::from_raw(1 << 8)
        };
        #[cfg(windows)]
        let status = {
            use std::os::windows::process::ExitStatusExt;
            std::process::ExitStatus::from_raw(1)
        };

        let output = CaptureOutput {
            status,
            stdout: b"srv-a: connected\nsrv-b: disconnected\n".to_vec(),
            stderr: b"warning: srv-b unreachable\n".to_vec(),
            stdout_truncated: false,
            stderr_truncated: false,
        };
        let formatted = format_mcp_list_output(&output);
        assert!(formatted.contains("[exit code: 1]"));
        assert!(formatted.contains("srv-a: connected"));
        assert!(formatted.contains("srv-b: disconnected"));
        assert!(formatted.contains("warning: srv-b unreachable"));
    }
}
