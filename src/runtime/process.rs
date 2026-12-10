//! Cross-platform process-tree spawn, kill, reap, and bounded output capture.

use super::{PiCommand, RuntimeError};
use std::collections::BTreeMap;
use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};

#[cfg(windows)]
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle};

/// Default per-stream capture limit for [`run_pi_capture`] (4 MiB).
pub const DEFAULT_CAPTURE_MAX_BYTES: usize = 4 * 1024 * 1024;

/// Output captured from a short-lived non-interactive `pi` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureOutput {
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

/// A spawned child process coupled with OS-level process-tree ownership.
///
/// - **Windows**: attached to a Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and
///   breakaway disabled, so terminating or dropping the handle kills the entire tree
///   (including `pi-launcher.js`'s `node` grandchild).
/// - **Unix**: spawned in its own process group (`process_group(0)`), so `kill_tree` and
///   `Drop` signal the entire process group (`-pgid`).
pub struct ManagedProcess {
    child: Child,
    #[cfg(windows)]
    job: Option<OwnedHandle>,
    #[cfg(unix)]
    pgid: Option<libc::pid_t>,
}

impl ManagedProcess {
    /// Spawn `cmd` under OS process-tree ownership.
    pub fn spawn(cmd: &mut Command) -> Result<Self, RuntimeError> {
        let program = cmd.as_std().get_program().into();

        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = cmd
            .spawn()
            .map_err(|source| RuntimeError::SpawnFailed { program, source })?;

        #[cfg(windows)]
        {
            let job = match child.raw_handle() {
                Some(raw) => match attach_kill_on_close_job(raw) {
                    Ok(job) => Some(job),
                    Err(source) => {
                        // If the child already exited before Job assignment, no tree remains.
                        if child.try_wait().ok().flatten().is_some() {
                            None
                        } else {
                            let _ = child.start_kill();
                            return Err(RuntimeError::ProcessTreeSetupFailed { source });
                        }
                    }
                },
                None => None,
            };
            Ok(Self { child, job })
        }

        #[cfg(unix)]
        {
            let pgid = child.id().and_then(|id| libc::pid_t::try_from(id).ok());
            Ok(Self { child, pgid })
        }
    }

    /// OS process ID of the root child, if still running.
    pub fn id(&self) -> Option<u32> {
        self.child.id()
    }

    /// Borrow child stdin pipe, if still owned.
    pub fn stdin(&mut self) -> Option<&mut ChildStdin> {
        self.child.stdin.as_mut()
    }

    /// Borrow child stdout pipe, if still owned.
    pub fn stdout(&mut self) -> Option<&mut ChildStdout> {
        self.child.stdout.as_mut()
    }

    /// Borrow child stderr pipe, if still owned.
    pub fn stderr(&mut self) -> Option<&mut ChildStderr> {
        self.child.stderr.as_mut()
    }

    /// Take ownership of child stdin pipe.
    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.child.stdin.take()
    }

    /// Take ownership of child stdout pipe.
    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.child.stdout.take()
    }

    /// Take ownership of child stderr pipe.
    pub fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.child.stderr.take()
    }

    /// Non-blocking check for root child exit.
    pub fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        self.child.try_wait()
    }

    /// Wait asynchronously for the root child to exit.
    pub async fn wait(&mut self) -> std::io::Result<ExitStatus> {
        self.child.wait().await
    }

    /// Terminate the entire process tree and reap the root child.
    ///
    /// On Unix, sends `SIGTERM` to `-pgid`, waits up to `grace`, then escalates to `SIGKILL`.
    /// On Windows, terminates the owning Job Object immediately via `TerminateJobObject`.
    pub async fn kill_tree(&mut self, grace: Duration) -> Result<Option<ExitStatus>, RuntimeError> {
        if let Ok(Some(status)) = self.child.try_wait() {
            return Ok(Some(status));
        }

        #[cfg(windows)]
        {
            let _ = grace;
            self.kill_tree_windows().await
        }

        #[cfg(unix)]
        {
            self.kill_tree_unix(grace).await
        }
    }

    #[cfg(windows)]
    async fn kill_tree_windows(&mut self) -> Result<Option<ExitStatus>, RuntimeError> {
        use windows_sys::Win32::System::JobObjects::TerminateJobObject;

        if let Some(job) = &self.job {
            // SAFETY: `job` is a valid Job Object handle owned by `self`.
            let ok = unsafe { TerminateJobObject(job.as_raw_handle(), 1) };
            if ok == 0 {
                let err = std::io::Error::last_os_error();
                if let Ok(Some(status)) = self.child.try_wait() {
                    return Ok(Some(status));
                }
                return Err(RuntimeError::ProcessKillFailed { source: err });
            }
        } else {
            let _ = self.child.start_kill();
        }

        match tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await {
            Ok(Ok(status)) => Ok(Some(status)),
            Ok(Err(source)) => Err(RuntimeError::ProcessKillFailed { source }),
            Err(_) => Ok(self.child.try_wait().ok().flatten()),
        }
    }

    #[cfg(unix)]
    async fn kill_tree_unix(
        &mut self,
        grace: Duration,
    ) -> Result<Option<ExitStatus>, RuntimeError> {
        if let Some(pgid) = self.pgid
            && pgid > 0
        {
            if !grace.is_zero() {
                // SAFETY: sending SIGTERM to the child's dedicated process group `-pgid`.
                let rc = unsafe { libc::kill(-pgid, libc::SIGTERM) };
                if rc == 0
                    && let Ok(res) = tokio::time::timeout(grace, self.child.wait()).await
                {
                    return res
                        .map(Some)
                        .map_err(|source| RuntimeError::ProcessKillFailed { source });
                }
            }
            // SAFETY: escalating to SIGKILL for the child's dedicated process group `-pgid`.
            let _ = unsafe { libc::kill(-pgid, libc::SIGKILL) };
        } else {
            let _ = self.child.start_kill();
        }

        match tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await {
            Ok(Ok(status)) => Ok(Some(status)),
            Ok(Err(source)) => Err(RuntimeError::ProcessKillFailed { source }),
            Err(_) => Ok(self.child.try_wait().ok().flatten()),
        }
    }
}

impl Drop for ManagedProcess {
    fn drop(&mut self) {
        // On Windows, dropping `self.job: Option<OwnedHandle>` invokes `CloseHandle`, which
        // automatically terminates all remaining processes due to `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`.
        #[cfg(unix)]
        {
            if self.child.try_wait().ok().flatten().is_none() {
                if let Some(pgid) = self.pgid
                    && pgid > 0
                {
                    // SAFETY: best-effort SIGKILL to the owned process group on drop.
                    let _ = unsafe { libc::kill(-pgid, libc::SIGKILL) };
                } else {
                    let _ = self.child.start_kill();
                }
            }
        }
    }
}

/// Create a Windows Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` (and breakaway disabled)
/// and assign `process` to it.
#[cfg(windows)]
fn attach_kill_on_close_job(process: RawHandle) -> std::io::Result<OwnedHandle> {
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };

    // SAFETY: null security attributes and name create an unnamed private job object.
    let raw = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
    if raw.is_null() {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `raw` is a newly created Job Object handle owned exclusively here.
    let job = unsafe { OwnedHandle::from_raw_handle(raw) };

    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    // Breakaway is intentionally NOT enabled (neither BREAKAWAY_OK nor SILENT_BREAKAWAY_OK).
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;

    // SAFETY: `limits` matches `JobObjectExtendedLimitInformation` and outlives the call.
    let configured = unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            std::mem::size_of_val(&limits) as u32,
        )
    };
    if configured == 0 {
        return Err(std::io::Error::last_os_error());
    }

    // SAFETY: both `job` and `process` handles are alive during assignment.
    let assigned = unsafe { AssignProcessToJobObject(job.as_raw_handle(), process) };
    if assigned == 0 {
        return Err(std::io::Error::last_os_error());
    }

    Ok(job)
}

/// Spawn a `pi` process with piped stdin/stdout/stderr, propagating `PI_CODING_AGENT_DIR`
/// and `--agent-dir <agent_dir>` (unless `args` already specifies `--agent-dir`).
pub fn spawn_pi_piped(
    pi: &PiCommand,
    agent_dir: &Path,
    args: &[String],
    cwd: Option<&Path>,
    extra_env: &BTreeMap<String, String>,
) -> Result<ManagedProcess, RuntimeError> {
    spawn_pi_piped_with_agent_dir_flag(pi, agent_dir, args, cwd, extra_env, true)
}

/// Spawn a `pi` process with piped stdin/stdout/stderr, optionally omitting `--agent-dir`
/// while still propagating `PI_CODING_AGENT_DIR`.
pub fn spawn_pi_piped_with_agent_dir_flag(
    pi: &PiCommand,
    agent_dir: &Path,
    args: &[String],
    cwd: Option<&Path>,
    extra_env: &BTreeMap<String, String>,
    include_agent_dir_flag: bool,
) -> Result<ManagedProcess, RuntimeError> {
    let (argv, env_map) = pi.prepare_invocation(agent_dir, args, extra_env, include_agent_dir_flag);

    let mut cmd = Command::new(&pi.program);
    cmd.args(&argv)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    for (k, v) in env_map {
        cmd.env(k, v);
    }

    ManagedProcess::spawn(&mut cmd)
}

/// Run a non-interactive `pi` command with bounded stdout/stderr capture (`DEFAULT_CAPTURE_MAX_BYTES`)
/// and automatic process-tree termination on timeout.
pub async fn run_pi_capture(
    pi: &PiCommand,
    agent_dir: &Path,
    args: &[String],
    cwd: Option<&Path>,
    extra_env: &BTreeMap<String, String>,
    timeout: Duration,
) -> Result<CaptureOutput, RuntimeError> {
    run_pi_capture_bounded(
        pi,
        agent_dir,
        args,
        cwd,
        extra_env,
        timeout,
        DEFAULT_CAPTURE_MAX_BYTES,
    )
    .await
}

/// Run a non-interactive `pi` command with an explicit per-stream byte cap and timeout.
pub async fn run_pi_capture_bounded(
    pi: &PiCommand,
    agent_dir: &Path,
    args: &[String],
    cwd: Option<&Path>,
    extra_env: &BTreeMap<String, String>,
    timeout: Duration,
    max_bytes: usize,
) -> Result<CaptureOutput, RuntimeError> {
    let mut proc = spawn_pi_piped(pi, agent_dir, args, cwd, extra_env)?;
    // Close stdin immediately so non-interactive commands get EOF instead of blocking.
    drop(proc.take_stdin());

    let stdout_pipe = proc.take_stdout();
    let stderr_pipe = proc.take_stderr();

    let stdout_task = tokio::spawn(async move {
        match stdout_pipe {
            Some(pipe) => read_bounded(pipe, max_bytes).await,
            None => (Vec::new(), false),
        }
    });
    let stderr_task = tokio::spawn(async move {
        match stderr_pipe {
            Some(pipe) => read_bounded(pipe, max_bytes).await,
            None => (Vec::new(), false),
        }
    });

    match tokio::time::timeout(timeout, proc.wait()).await {
        Ok(Ok(status)) => {
            let (stdout, stdout_truncated) = stdout_task.await.unwrap_or_default();
            let (stderr, stderr_truncated) = stderr_task.await.unwrap_or_default();
            Ok(CaptureOutput {
                status,
                stdout,
                stderr,
                stdout_truncated,
                stderr_truncated,
            })
        }
        Ok(Err(source)) => {
            let _ = proc.kill_tree(Duration::from_secs(1)).await;
            let _ = stdout_task.await;
            let _ = stderr_task.await;
            Err(RuntimeError::Io(source))
        }
        Err(_) => {
            let _ = proc.kill_tree(Duration::from_secs(2)).await;
            let (stdout, stdout_truncated) =
                tokio::time::timeout(Duration::from_secs(2), stdout_task)
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .unwrap_or_default();
            let (stderr, stderr_truncated) =
                tokio::time::timeout(Duration::from_secs(2), stderr_task)
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .unwrap_or_default();
            Err(RuntimeError::Timeout {
                timeout,
                stdout,
                stderr,
                stdout_truncated,
                stderr_truncated,
            })
        }
    }
}

/// Read up to `max_bytes` from `reader`, draining any excess bytes so the child never blocks
/// on a full pipe buffer.
async fn read_bounded<R: AsyncRead + Unpin>(mut reader: R, max_bytes: usize) -> (Vec<u8>, bool) {
    let mut out = Vec::new();
    let mut truncated = false;
    let mut buf = [0u8; 8192];

    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if out.len() < max_bytes {
                    let remaining = max_bytes - out.len();
                    let take = n.min(remaining);
                    out.extend_from_slice(&buf[..take]);
                    if take < n {
                        truncated = true;
                    }
                } else {
                    truncated = true;
                }
            }
        }
    }

    (out, truncated)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::path::PathBuf;

    fn sleeper_command() -> Command {
        if cfg!(windows) {
            let mut cmd = Command::new("ping");
            cmd.args(["-n", "60", "127.0.0.1"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            cmd
        } else {
            let mut cmd = Command::new("sleep");
            cmd.arg("60")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            cmd
        }
    }

    #[tokio::test]
    async fn managed_process_spawn_and_kill_tree_terminates_child() {
        let mut cmd = sleeper_command();
        let mut proc = ManagedProcess::spawn(&mut cmd).expect("spawn sleeper");
        assert!(proc.id().is_some(), "child should have a valid PID");
        assert!(
            proc.try_wait().expect("try_wait").is_none(),
            "sleeper should still be running"
        );

        let status = proc
            .kill_tree(Duration::from_millis(200))
            .await
            .expect("kill_tree");
        assert!(
            status.is_some(),
            "kill_tree should terminate and reap the child"
        );
        assert!(
            proc.try_wait().expect("try_wait after kill").is_some(),
            "child must remain exited after kill_tree"
        );
    }

    #[tokio::test]
    async fn run_pi_capture_kills_process_tree_on_timeout() {
        let cmd_pi = if cfg!(windows) {
            PiCommand {
                program: PathBuf::from("cmd"),
                prefix_args: vec![
                    OsString::from("/C"),
                    OsString::from("ping -n 60 127.0.0.1 >nul & rem"),
                ],
                extra_env: Vec::new(),
                display_path: PathBuf::from("cmd"),
            }
        } else {
            PiCommand {
                program: PathBuf::from("sh"),
                prefix_args: vec![
                    OsString::from("-c"),
                    OsString::from("sleep 60"),
                    OsString::from("--"),
                ],
                extra_env: Vec::new(),
                display_path: PathBuf::from("sh"),
            }
        };

        let err = run_pi_capture(
            &cmd_pi,
            Path::new("."),
            &[],
            None,
            &BTreeMap::new(),
            Duration::from_millis(250),
        )
        .await
        .expect_err("command should time out");

        assert!(
            matches!(err, RuntimeError::Timeout { .. }),
            "expected Timeout error, got {err:?}"
        );
    }

    #[tokio::test]
    async fn run_pi_capture_captures_and_truncates_output() {
        let cmd_pi = if cfg!(windows) {
            PiCommand {
                program: PathBuf::from("cmd"),
                prefix_args: vec![
                    OsString::from("/C"),
                    OsString::from("echo 0123456789abcdef & rem"),
                ],
                extra_env: Vec::new(),
                display_path: PathBuf::from("cmd"),
            }
        } else {
            PiCommand {
                program: PathBuf::from("sh"),
                prefix_args: vec![
                    OsString::from("-c"),
                    OsString::from("printf '0123456789abcdef'"),
                    OsString::from("--"),
                ],
                extra_env: Vec::new(),
                display_path: PathBuf::from("sh"),
            }
        };

        let out = run_pi_capture_bounded(
            &cmd_pi,
            Path::new("."),
            &[],
            None,
            &BTreeMap::new(),
            Duration::from_secs(5),
            8,
        )
        .await
        .expect("capture output");

        assert!(out.status.success());
        assert_eq!(out.stdout, b"01234567");
        assert!(out.stdout_truncated);
    }
}
