#!/usr/bin/env python3
"""Build and run every test binary and doc-test serially with per-target timeouts.

Each `profile.test` binary from `cargo test --locked --no-run --message-format=json`
runs with a unique inherited ownership marker. Unix cleanup includes detached and
reparented descendants; Windows targets belong to a kill-on-close Job. All binaries and
`cargo test --locked --doc` run even after
an earlier test failure so `ci-test.log` records every failing target in one pass.
Unconfirmed process cleanup stops the runner before another target can start.
"""

import argparse
import contextlib
import errno
import json
import os
import re
import signal
import subprocess
import sys
import time
import uuid

sys.dont_write_bytecode = True

LOG_NAME = "ci-test.log"
CLEANUP_TIMEOUT = 10.0


def say(line, handle):
    print(line, flush=True)
    handle.write(line + "\n")
    handle.flush()


def test_executables(handle):
    command = ["cargo", "test", "--locked", "--no-run", "--message-format=json"]
    say(f"$ {' '.join(command)}", handle)
    build = subprocess.run(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        errors="replace",
    )
    if build.stderr:
        say(build.stderr.rstrip("\n"), handle)
    if build.returncode != 0:
        say("FAIL: the test suite did not compile", handle)
        sys.exit(1)
    executables = []
    for line in build.stdout.splitlines():
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue
        if (
            message.get("reason") == "compiler-artifact"
            and (message.get("profile") or {}).get("test") is True
            and message.get("executable")
            and message["executable"] not in executables
        ):
            executables.append(message["executable"])
    if not executables:
        say("FAIL: cargo reported no profile.test executables", handle)
        sys.exit(1)
    return executables


def cleanup_time_left(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise RuntimeError("target process cleanup deadline expired")
    return remaining


def process_exists(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


def ps_output(arguments, deadline, pid=None):
    # Apple's ps.1 specifies -E for launch environment and -ww for unlimited width.
    # Raw command/environment output stays in memory and is never logged.
    try:
        result = subprocess.run(
            ["ps", *arguments],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=dict(os.environ, LC_ALL="C"),
            timeout=min(1.0, cleanup_time_left(deadline)),
        )
    except (OSError, subprocess.TimeoutExpired):
        raise RuntimeError("process ownership inspection failed") from None
    if result.returncode != 0:
        if pid is not None and result.returncode == 1 and not process_exists(pid):
            return None
        raise RuntimeError("process ownership inspection failed")
    return result.stdout


def candidate_pids(deadline):
    if sys.platform.startswith("linux"):
        found = []
        try:
            with os.scandir("/proc") as entries:
                for entry in entries:
                    cleanup_time_left(deadline)
                    if not entry.name.isdecimal():
                        continue
                    try:
                        if entry.stat().st_uid == os.getuid():
                            found.append(int(entry.name))
                    except (FileNotFoundError, ProcessLookupError, PermissionError):
                        continue
        except OSError:
            raise RuntimeError("cannot enumerate processes for target cleanup") from None
        return found
    output = ps_output(["-x", "-U", str(os.getuid()), "-o", "pid="], deadline)
    try:
        return [int(value) for value in output.split()]
    except ValueError:
        raise RuntimeError("invalid process metadata during target cleanup") from None


def linux_start_identity(pid, deadline, operation="stat"):
    cleanup_time_left(deadline)
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8", errors="replace") as source:
            fields = source.read().rsplit(")", 1)[1].split()
        if fields[0] == "Z":
            return None
        return fields[19]  # /proc stat field 22: kernel start time in clock ticks.
    except OSError as error:
        if error.errno in (errno.ENOENT, errno.ESRCH):
            return None
        raise RuntimeError(
            f"cannot inspect process ownership (pid={pid}, operation={operation}, errno={error.errno})"
        ) from None
    except (IndexError, ValueError):
        raise RuntimeError(
            f"invalid process metadata during target cleanup (pid={pid}, operation={operation})"
        ) from None


def existing_linux_processes(deadline):
    if not sys.platform.startswith("linux"):
        return {}
    baseline = {}
    for pid in candidate_pids(deadline):
        identity = linux_start_identity(pid, deadline, "baseline-stat")
        if identity is not None:
            baseline[pid] = identity
    return baseline


def owned_identity(pid, marker, deadline, baseline=None):
    cleanup_time_left(deadline)
    if pid == os.getpid():
        return None
    if sys.platform.startswith("linux"):
        before = linux_start_identity(pid, deadline)
        if before is None:
            return None
        # These exact identities predate this target's inherited marker. Directory
        # ownership alone does not make a host process's /proc environ readable.
        if baseline is not None and baseline.get(pid) == before:
            return None
        try:
            with open(f"/proc/{pid}/environ", "rb") as source:
                belongs = marker in source.read().split(b"\0")
        except OSError as error:
            if error.errno in (errno.ENOENT, errno.ESRCH):
                return None
            raise RuntimeError(
                f"cannot inspect process ownership (pid={pid}, operation=environ, errno={error.errno})"
            ) from None
        if not belongs:
            return None
        after = linux_start_identity(pid, deadline, "stat-recheck")
        return after if after == before else None
    output = ps_output(
        ["-Eww", "-x", "-p", str(pid), "-o", "lstart=,state=,command="],
        deadline,
        pid,
    )
    if output is None:
        return None
    # LC_ALL=C makes lstart five fields; maxsplit leaves multiline argv/env intact.
    parts = output.split(None, 6)
    if len(parts) >= 6 and b"Z" in parts[5]:
        return None
    if len(parts) != 7:
        if not process_exists(pid):
            return None
        raise RuntimeError("invalid process metadata during target cleanup")
    if re.search(rb"(?:^|\s)" + re.escape(marker) + rb"(?=\s|$)", parts[6]):
        return b" ".join(parts[:5])
    return None


def owned_processes(marker, deadline, baseline=None):
    found = {}
    for pid in candidate_pids(deadline):
        identity = owned_identity(pid, marker, deadline, baseline)
        if identity is not None:
            found[pid] = identity
    return found


def kill_owned(pid, identity, marker, deadline, baseline=None):
    pidfd = None
    try:
        if hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"):
            try:
                pidfd = os.pidfd_open(pid)
            except OSError as error:
                if error.errno not in (errno.ENOSYS, errno.EINVAL):
                    raise
        # Never signal from a saved PID alone. On Linux pidfd also binds the signal
        # to this process; other Unix hosts recheck both launch identity and marker.
        if owned_identity(pid, marker, deadline, baseline) != identity:
            return
        if pidfd is not None:
            signal.pidfd_send_signal(pidfd, signal.SIGKILL)
        else:
            os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    finally:
        if pidfd is not None:
            os.close(pidfd)


def kill_process_tree(process, marker, job=None, baseline=None):
    deadline = time.monotonic() + CLEANUP_TIMEOUT
    try:
        if os.name == "nt":
            if job is None:
                raise RuntimeError("Windows target has no owning Job")
            job.terminate_and_wait(cleanup_time_left(deadline))
        else:
            empty_scans = 0
            while True:
                process.poll()  # Reap the known root before checking for convergence.
                owned = owned_processes(marker, deadline, baseline)
                if not owned and process.returncode is not None:
                    empty_scans += 1
                    if empty_scans == 2:
                        return
                else:
                    empty_scans = 0
                    # Capture descendants before terminating the root. Repeated discovery
                    # catches new forks and daemons already reparented out of its tree.
                    for pid in sorted(owned, key=lambda pid: pid == process.pid):
                        kill_owned(pid, owned[pid], marker, deadline, baseline)
                    if process.poll() is None:
                        process.kill()
                time.sleep(min(0.02, cleanup_time_left(deadline)))
    finally:
        # Inspection failure must still terminate/reap the known Popen root. Do not
        # continue to another target when descendant cleanup could not be confirmed.
        if process.poll() is None:
            process.kill()
        try:
            process.wait(timeout=max(0.1, min(1.0, deadline - time.monotonic())))
        except subprocess.TimeoutExpired:
            raise RuntimeError("test root did not exit after target cleanup") from None


def run_target(command, timeout, env, log_path, handle):
    say(f"$ {' '.join(command)}", handle)
    started = time.monotonic()
    child_env = dict(os.environ, **env)
    # A unique variable name preserves any outer runner's ownership on nested runs.
    # Only the target inherits this marker; this runner and its ps helpers do not.
    marker_name = f"PI_MCP_CI_TARGET_{uuid.uuid4().hex}"
    child_env[marker_name] = "1"
    marker = f"{marker_name}=1".encode("ascii")
    # Capture before Popen and keep this identity map unchanged through cleanup.
    # Newly created candidates still require a readable marker or fail cleanup.
    baseline = existing_linux_processes(time.monotonic() + CLEANUP_TIMEOUT)
    if os.name == "nt":
        from windows_job import WindowsJob

        owner = WindowsJob()
    else:
        owner = contextlib.nullcontext()
    with owner as job, open(log_path, "w", encoding="utf-8", errors="replace") as output:
        creationflags = 0x00000200 | job.creationflags if job is not None else 0
        process = subprocess.Popen(
            command,
            stdout=output,
            stderr=subprocess.STDOUT,
            env=child_env,
            start_new_session=(os.name != "nt"),
            creationflags=creationflags,
        )
        status = None
        try:
            if job is not None:
                job.attach_and_resume(process.pid)
            status = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            pass
        finally:
            try:
                kill_process_tree(process, marker, job, baseline)
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                say("FAIL: target process cleanup could not be confirmed", handle)
                raise
    with open(log_path, encoding="utf-8", errors="replace") as output:
        content = output.read().rstrip("\n")
        if content:
            say(content, handle)
    say(f"exit {status} after {time.monotonic() - started:.1f}s", handle)
    return status


def stem_of(path):
    name = os.path.basename(path)
    base, extension = os.path.splitext(name)
    return base if extension in (".exe", ".dylib", ".so") else name


def collect_ignored(log_paths):
    ignored = []
    for log_path in log_paths:
        with open(log_path, encoding="utf-8", errors="replace") as log:
            for line in log:
                stripped = line.strip()
                if re.search(r"^test .+ \.\.\. ignored\b", stripped):
                    ignored.append(stripped)
    return ignored


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--timeout",
        type=float,
        default=600,
        help="seconds allowed per target (default: 600)",
    )
    parser.add_argument(
        "--only",
        action="append",
        default=[],
        help="run only matching test target name prefixes (repeatable)",
    )
    parser.add_argument(
        "--env",
        action="append",
        default=[],
        help="KEY=VALUE environment override per target (repeatable)",
    )
    parser.add_argument(
        "--log-dir",
        default=os.environ.get("CI_LOG_DIR", "."),
        help="directory for ci-test.log and ci-<stem>.log",
    )
    parser.add_argument(
        "tests",
        nargs="*",
        help="extra arguments passed to each test target",
    )

    argv = sys.argv[1:]
    extra_args = []
    if "--" in argv:
        split_at = argv.index("--")
        extra_args = argv[split_at + 1 :]
        argv = argv[:split_at]
    options = parser.parse_args(argv)
    test_args = [*options.tests, *extra_args]

    for item in options.env:
        if "=" not in item:
            parser.error(f"--env expects KEY=VALUE, got {item!r}")
    env = dict(item.split("=", 1) for item in options.env)

    os.makedirs(options.log_dir, exist_ok=True)
    main_log = os.path.join(options.log_dir, LOG_NAME)

    with open(main_log, "a", encoding="utf-8", errors="replace") as handle:
        say(f"=== run-tests.py: {sys.platform} {' '.join(sys.argv[1:])}", handle)
        every = test_executables(handle)
        chosen = [
            path
            for path in every
            if not options.only
            or any(stem_of(path).startswith(stem) for stem in options.only)
        ]
        run_doctests = not options.only or any(
            "doctest".startswith(stem) for stem in options.only
        )
        if options.only and not chosen and not run_doctests:
            say(f"FAIL: no test target matched {', '.join(options.only)}", handle)
            sys.exit(1)

        log_paths = []
        failures = []

        for path in chosen:
            log_path = os.path.join(options.log_dir, f"ci-{stem_of(path)}.log")
            log_paths.append(log_path)
            status = run_target(
                [path, *test_args], options.timeout, env, log_path, handle
            )
            if status is None:
                failures.append(
                    f"{os.path.basename(path)} timed out after {options.timeout}s"
                )
            elif status != 0:
                failures.append(f"{os.path.basename(path)} exit {status}")

        if run_doctests:
            doc_log = os.path.join(options.log_dir, "ci-doctest.log")
            log_paths.append(doc_log)
            doc_cmd = ["cargo", "test", "--locked", "--doc"]
            if test_args:
                doc_cmd += ["--", *test_args]
            status = run_target(doc_cmd, options.timeout, env, doc_log, handle)
            if status is None:
                failures.append(f"doctests timed out after {options.timeout}s")
            elif status != 0:
                failures.append(f"doctests exit {status}")

        ignored = collect_ignored(log_paths)
        say(f"ignored tests on {sys.platform}: {len(ignored)}", handle)
        for line in ignored:
            say(f"  {line}", handle)

        if failures:
            say(f"FAIL: {'; '.join(failures)}", handle)
            sys.exit(1)
        say("PASS", handle)


if __name__ == "__main__":
    main()
