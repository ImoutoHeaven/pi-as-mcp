//! Cross-platform process-tree spawn, kill, reap, and bounded output capture.

use super::{PiCommand, RuntimeError};
use std::collections::BTreeMap;
use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};

#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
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
///   `Drop` signal the entire process group (`-pgid`). On Linux, a `pidfd` is also opened
///   at spawn time (with graceful fallback on `ENOSYS`/`EPERM`) and used alongside `-pgid`
///   signaling for the group leader.
pub struct ManagedProcess {
    child: Child,
    #[cfg(windows)]
    job: Option<OwnedHandle>,
    #[cfg(unix)]
    pgid: Option<libc::pid_t>,
    #[cfg(target_os = "linux")]
    pidfd: Option<OwnedFd>,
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

        let child = cmd
            .spawn()
            .map_err(|source| RuntimeError::SpawnFailed { program, source })?;

        #[cfg(windows)]
        {
            let mut child = child;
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
            #[cfg(target_os = "linux")]
            let pidfd = pgid.and_then(open_pidfd);
            Ok(Self {
                child,
                pgid,
                #[cfg(target_os = "linux")]
                pidfd,
            })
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
    /// Always signals the owning process tree (Job Object on Windows, `-pgid` + Linux `pidfd`
    /// on Unix) even if the root child has already exited, so surviving grandchildren are reaped.
    pub async fn kill_tree(&mut self, grace: Duration) -> Result<Option<ExitStatus>, RuntimeError> {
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

        // Always terminate the Job Object even if the root child already exited, because
        // grandchildren (e.g. `pi-launcher.js`'s `node` child) may still be alive in the Job.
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
        } else if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.start_kill();
        }

        if let Ok(Some(status)) = self.child.try_wait() {
            return Ok(Some(status));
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
        let root_exited_before_kill = self.child.try_wait().ok().flatten();

        if let Some(pgid) = self.pgid
            && pgid > 0
        {
            if !grace.is_zero() {
                #[cfg(target_os = "linux")]
                let pidfd_signaled = self
                    .pidfd
                    .as_ref()
                    .is_some_and(|fd| send_signal_pidfd(fd, libc::SIGTERM));
                #[cfg(not(target_os = "linux"))]
                let pidfd_signaled = false;

                // SAFETY: sending SIGTERM to the child's dedicated process group `-pgid`.
                let rc = unsafe { libc::kill(-pgid, libc::SIGTERM) };
                if rc == 0 || pidfd_signaled {
                    if root_exited_before_kill.is_some() {
                        // Root already exited, but grandchildren in `-pgid` may still be alive;
                        // wait up to `grace` (polling `kill(-pgid, 0)` for ESRCH) before SIGKILL.
                        let deadline = tokio::time::Instant::now() + grace;
                        loop {
                            if !process_group_alive(pgid) {
                                return Ok(root_exited_before_kill);
                            }
                            if tokio::time::Instant::now() >= deadline {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    } else if let Ok(res) = tokio::time::timeout(grace, self.child.wait()).await {
                        if process_group_alive(pgid) {
                            // SAFETY: escalating to SIGKILL for surviving grandchildren in `-pgid`.
                            let _ = unsafe { libc::kill(-pgid, libc::SIGKILL) };
                        }
                        return res
                            .map(Some)
                            .map_err(|source| RuntimeError::ProcessKillFailed { source });
                    }
                }
            }

            #[cfg(target_os = "linux")]
            if let Some(pidfd) = &self.pidfd {
                let _ = send_signal_pidfd(pidfd, libc::SIGKILL);
            }
            // SAFETY: escalating to SIGKILL for the child's dedicated process group `-pgid`.
            let _ = unsafe { libc::kill(-pgid, libc::SIGKILL) };
        } else if root_exited_before_kill.is_none() {
            let _ = self.child.start_kill();
        }

        if let Some(status) = root_exited_before_kill {
            return Ok(Some(status));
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
        // On Linux, `self.pidfd: Option<OwnedFd>` is closed automatically after `drop` returns.
        #[cfg(unix)]
        {
            #[cfg(target_os = "linux")]
            if let Some(pidfd) = &self.pidfd {
                let _ = send_signal_pidfd(pidfd, libc::SIGKILL);
            }

            if let Some(pgid) = self.pgid
                && pgid > 0
            {
                // Always signal `-pgid` even if the root child already exited, so any
                // orphaned grandchildren in the process group are terminated.
                // SAFETY: best-effort SIGKILL to the owned process group on drop.
                let _ = unsafe { libc::kill(-pgid, libc::SIGKILL) };
            } else if self.child.try_wait().ok().flatten().is_none() {
                let _ = self.child.start_kill();
            }
        }
    }
}

#[cfg(unix)]
fn process_group_alive(pgid: libc::pid_t) -> bool {
    // SAFETY: signal 0 probes whether any process remains in process group `-pgid`.
    let alive = unsafe { libc::kill(-pgid, 0) == 0 };
    alive || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(target_os = "linux")]
fn open_pidfd(pid: libc::pid_t) -> Option<OwnedFd> {
    if pid <= 0 {
        return None;
    }
    // SAFETY: `SYS_pidfd_open(pid, 0)` creates a close-on-exec pidfd for `pid` or returns `-1`.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0 as libc::c_uint) };
    if fd < 0 {
        return None;
    }
    // SAFETY: `fd` is a newly created valid file descriptor owned exclusively here.
    Some(unsafe { OwnedFd::from_raw_fd(fd as std::os::fd::RawFd) })
}

#[cfg(target_os = "linux")]
fn send_signal_pidfd(pidfd: &OwnedFd, sig: libc::c_int) -> bool {
    // SAFETY: `SYS_pidfd_send_signal(pidfd, sig, NULL, 0)` signals the referenced process.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            sig,
            std::ptr::null::<libc::siginfo_t>(),
            0 as libc::c_uint,
        )
    };
    rc == 0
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
    async fn kill_tree_after_root_exit_still_completes_cleanly() {
        let mut cmd = if cfg!(windows) {
            let mut c = Command::new("cmd");
            c.args(["/C", "exit", "0"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            c
        } else {
            let mut c = Command::new("true");
            c.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            c
        };

        let mut proc = ManagedProcess::spawn(&mut cmd).expect("spawn short-lived");
        let exited = proc.wait().await.expect("wait root exit");
        assert!(exited.success());

        // Calling kill_tree after the root exited must still run process-tree teardown cleanly.
        let status = proc
            .kill_tree(Duration::from_millis(100))
            .await
            .expect("kill_tree after exit");
        assert!(status.is_some());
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
