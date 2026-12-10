#!/usr/bin/env python3
"""Ordinary process-lifecycle regressions for the per-target CI runner."""

import sys

sys.dont_write_bytecode = True

import contextlib
import errno
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest import mock
import uuid

SCRIPT = Path(__file__).resolve()
SPEC = importlib.util.spec_from_file_location("ci_run_tests", SCRIPT.with_name("run-tests.py"))
runner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(runner)


def record(path, **extra):
    data = {"pid": os.getpid(), "ppid": os.getppid(), **extra}
    if os.name != "nt":
        data["pgid"] = os.getpgrp()
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data), encoding="utf-8")
    temporary.replace(path)


def wait_file(path, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not path.exists():
        if time.monotonic() >= deadline:
            raise RuntimeError(f"fixture did not publish {path.name}")
        time.sleep(0.01)


def spawn_fixture(mode, path, separate_session=False):
    return subprocess.Popen(
        [sys.executable, str(SCRIPT), "--fixture", mode, str(path)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=separate_session and os.name != "nt",
        creationflags=0x00000200 if separate_session and os.name == "nt" else 0,
    )


def fixture(mode, path):
    if mode in ("sleep", "private-sleep"):
        if mode == "private-sleep":
            import ctypes

            libc = ctypes.CDLL(None, use_errno=True)
            libc.prctl.argtypes = [ctypes.c_int, *([ctypes.c_ulong] * 4)]
            libc.prctl.restype = ctypes.c_int
            if libc.prctl(4, 0, 0, 0, 0) != 0:  # PR_SET_DUMPABLE for this fixture only.
                raise OSError(ctypes.get_errno(), "could not configure fixture dumpability")
        record(path)
        time.sleep(60)
        return
    if mode == "detach":
        if os.name == "nt":
            subprocess.Popen(
                [sys.executable, str(SCRIPT), "--fixture", "sleep", str(path / "daemon.json")],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=0x00000208,  # DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP
            )
            return
        if os.fork():
            return
        os.setsid()
        original_parent = os.getpid()
        if os.fork():
            os._exit(0)
        deadline = time.monotonic() + 5.0
        while os.getppid() == original_parent:
            if time.monotonic() >= deadline:
                os._exit(2)
            time.sleep(0.01)
        record(path / "daemon.json", original_parent=original_parent)
        time.sleep(60)
        return

    path.mkdir(parents=True, exist_ok=True)
    record(path / "root.json")
    if mode == "root":
        time.sleep(60)
        return
    if mode == "late":
        wait_file(path / "fork-now")
        launcher = spawn_fixture("detach", path)
        launcher.wait(timeout=5)
        wait_file(path / "daemon.json")
        time.sleep(60)
        return

    spawn_fixture("sleep", path / "same-group.json")
    spawn_fixture("sleep", path / "new-session.json", separate_session=True)
    launcher = spawn_fixture("detach", path)
    launcher.wait(timeout=5)
    for name in ("same-group", "new-session", "daemon"):
        wait_file(path / f"{name}.json")
    record(path / "root.json", launcher_pid=launcher.pid, launcher_exited=True)
    if mode != "exit":
        time.sleep(60)


def windows_process_handle(pid, job):
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.IsProcessInJob.argtypes = [wintypes.HANDLE, wintypes.HANDLE, ctypes.POINTER(wintypes.BOOL)]
    kernel.IsProcessInJob.restype = wintypes.BOOL
    kernel.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]
    kernel.TerminateProcess.restype = wintypes.BOOL
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.restype = wintypes.BOOL
    handle = kernel.OpenProcess(0x00101001, False, pid)
    if not handle:
        if ctypes.get_last_error() == 87:
            return None
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        member = wintypes.BOOL()
        if not kernel.IsProcessInJob(handle, job._handle, ctypes.byref(member)):
            raise ctypes.WinError(ctypes.get_last_error())
        if not member.value:
            raise AssertionError(f"fixture PID {pid} was not in its target Job")
    except BaseException:
        kernel.CloseHandle(handle)
        raise
    return kernel, handle


def alive(pid, held=None):
    if os.name == "nt":
        if held is None:
            return False
        kernel, handle = held
        result = kernel.WaitForSingleObject(handle, 1000)
        if result not in (0, 258):
            raise RuntimeError("could not observe fixture process exit")
        return result == 258
    if sys.platform.startswith("linux"):
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        except FileNotFoundError:
            return False
        return stat.rsplit(")", 1)[1].split()[0] != "Z"
    result = subprocess.run(
        ["ps", "-x", "-p", str(pid), "-o", "state="],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=1,
    )
    return bool(result.stdout.strip()) and not result.stdout.strip().startswith(b"Z")

class TargetCleanupTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="pi-ci-runner-")
        self.directory = Path(self.temporary.name)
        self.controls = []
        self.windows_handles = {}
        self.markers = []
        self.latest_directory = None
        self.log = io.StringIO()

    def tearDown(self):
        for process in self.controls:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=3)
        for held in self.windows_handles.values():
            if held is not None:
                kernel, handle = held
                if kernel.WaitForSingleObject(handle, 0) == 258:
                    kernel.TerminateProcess(handle, 1)
                    kernel.WaitForSingleObject(handle, 3000)
                kernel.CloseHandle(handle)
        # Keep a failed assertion from leaving the ordinary Unix fixtures running.
        if os.name != "nt":
            for ownership in self.markers:
                marker, baseline = ownership["marker"], ownership["baseline"]
                if baseline is None:  # Startup failed before a target was created.
                    continue
                deadline = time.monotonic() + 3
                while True:
                    owned = runner.owned_processes(marker, deadline, baseline)
                    if not owned:
                        break
                    for pid, identity in owned.items():
                        runner.kill_owned(pid, identity, marker, deadline, baseline)
                    time.sleep(0.02)
        self.temporary.cleanup()

    def run_target(self, mode, timeout):
        token = uuid.uuid4()
        marker_name = f"PI_MCP_CI_TARGET_{token.hex}"
        self.assertNotIn(marker_name, os.environ)
        ownership = {"marker": f"{marker_name}=1".encode("ascii"), "baseline": None}
        self.markers.append(ownership)
        directory = self.directory / f"target-{len(self.markers)}"
        self.latest_directory = directory
        directory.mkdir()
        command = [sys.executable, str(SCRIPT), "--fixture", mode, str(directory)]
        cleanup = runner.kill_process_tree

        def capture_and_cleanup(process, marker, job=None, baseline=None):
            ownership["baseline"] = baseline
            try:
                if job is not None:
                    for report in directory.glob("*.json"):
                        pid = json.loads(report.read_text(encoding="utf-8"))["pid"]
                        if pid == process.pid and process.returncode is not None:
                            self.windows_handles[pid] = None
                        else:
                            self.windows_handles[pid] = windows_process_handle(pid, job)
            finally:
                cleanup(process, marker, job, baseline)

        with mock.patch.object(runner.uuid, "uuid4", return_value=token):
            with mock.patch.object(runner, "kill_process_tree", side_effect=capture_and_cleanup):
                with contextlib.redirect_stdout(io.StringIO()):
                    status = runner.run_target(command, timeout, {}, directory / "output.log", self.log)
        self.assertNotIn(marker_name, os.environ)
        return status, directory

    def assert_tree_exited(self, directory):
        root = json.loads((directory / "root.json").read_text(encoding="utf-8"))
        self.assertTrue(root["launcher_exited"])
        records = {}
        for name in ("root", "same-group", "new-session", "daemon"):
            item = json.loads((directory / f"{name}.json").read_text(encoding="utf-8"))
            records[name] = item
            if os.name == "nt":
                self.assertIn(item["pid"], self.windows_handles)
            self.assertFalse(alive(item["pid"], self.windows_handles.get(item["pid"])), f"owned {name} PID {item['pid']} survived")
        if os.name != "nt":
            self.assertEqual(records["same-group"]["pgid"], root["pgid"])
            self.assertNotEqual(records["new-session"]["pgid"], root["pgid"])
            daemon = records["daemon"]
            self.assertNotEqual(daemon["ppid"], daemon["original_parent"])
            self.assertNotEqual(daemon["ppid"], root["pid"])

    def test_timeout_cleans_detached_descendants_and_preserves_unmarked_process(self):
        control = spawn_fixture("sleep", self.directory / "control.json")
        self.controls.append(control)
        wait_file(self.directory / "control.json")
        status, directory = self.run_target("tree", 2.0)
        self.assertIsNone(status)
        self.assert_tree_exited(directory)
        self.assertIsNone(control.poll(), "an unmarked process must remain alive")

    def test_root_exit_still_cleans_reparented_descendants(self):
        status, directory = self.run_target("exit", 10.0)
        self.assertEqual(status, 0)
        self.assert_tree_exited(directory)

    @unittest.skipIf(os.name == "nt", "Windows Job membership tracks new children atomically")
    def test_child_created_after_cleanup_snapshot_is_found_on_next_pass(self):
        original = runner.owned_processes
        first = True

        def snapshot_then_fork(marker, deadline, baseline=None):
            nonlocal first
            owned = original(marker, deadline, baseline)
            if first:
                first = False
                (self.latest_directory / "fork-now").touch()
                wait_file(self.latest_directory / "daemon.json", 2.0)
            return owned

        with mock.patch.object(runner, "owned_processes", side_effect=snapshot_then_fork):
            status, directory = self.run_target("late", 0.5)
        self.assertIsNone(status)
        daemon = json.loads((directory / "daemon.json").read_text(encoding="utf-8"))
        self.assertNotEqual(daemon["ppid"], daemon["original_parent"])
        self.assertFalse(alive(daemon["pid"]))

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux preexisting-process regression")
    def test_preexisting_nondumpable_process_is_excluded_without_reading_environment(self):
        control = spawn_fixture("private-sleep", self.directory / "private-control.json")
        self.controls.append(control)
        wait_file(self.directory / "private-control.json")
        environ_path = f"/proc/{control.pid}/environ"
        self.assertEqual(os.stat(f"/proc/{control.pid}").st_uid, os.getuid())
        if os.geteuid() != 0:
            with self.assertRaises(PermissionError):
                with open(environ_path, "rb"):
                    pass

        original_open = open

        def refuse_control_environment(path, *args, **kwargs):
            if str(path) == environ_path:
                raise AssertionError("a preexisting process must not need environment inspection")
            return original_open(path, *args, **kwargs)

        with mock.patch("builtins.open", side_effect=refuse_control_environment):
            status, directory = self.run_target("exit", 10.0)
        self.assertEqual(status, 0)
        self.assert_tree_exited(directory)
        self.assertIsNone(control.poll(), "the preexisting control must remain alive")

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux process-identity regression")
    def test_baseline_exclusion_requires_the_same_start_identity(self):
        control = spawn_fixture("sleep", self.directory / "identity-control.json")
        self.controls.append(control)
        wait_file(self.directory / "identity-control.json")
        deadline = time.monotonic() + 3
        identity = runner.linux_start_identity(control.pid, deadline)
        self.assertIsNotNone(identity)
        baseline = {control.pid: str(int(identity) + 1)}
        marker = f"PI_MCP_CI_TARGET_{uuid.uuid4().hex}=1".encode("ascii")
        original_open = open

        def unreadable_environment(path, *args, **kwargs):
            if str(path) == f"/proc/{control.pid}/environ":
                raise PermissionError(errno.EACCES, "fixture environment inspection denied")
            return original_open(path, *args, **kwargs)

        with mock.patch("builtins.open", side_effect=unreadable_environment):
            with self.assertRaisesRegex(RuntimeError, f"pid={control.pid}, operation=environ, errno={errno.EACCES}"):
                runner.owned_identity(control.pid, marker, deadline, baseline)

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux ownership-inspection regression")
    def test_new_or_owned_process_inspection_failure_reaps_root(self):
        for readable_checks in (0, 1):
            with self.subTest(readable_checks=readable_checks):
                original_open = open
                checks = 0

                def unreadable_target_environment(path, *args, **kwargs):
                    nonlocal checks
                    report = self.latest_directory / "root.json" if self.latest_directory else None
                    if report is not None and report.exists():
                        pid = json.loads(report.read_text(encoding="utf-8"))["pid"]
                        if str(path) == f"/proc/{pid}/environ":
                            checks += 1
                            if checks > readable_checks:
                                raise PermissionError(errno.EACCES, "fixture environment inspection denied")
                    return original_open(path, *args, **kwargs)

                with mock.patch("builtins.open", side_effect=unreadable_target_environment):
                    with self.assertRaisesRegex(RuntimeError, f"operation=environ, errno={errno.EACCES}"):
                        self.run_target("root", 0.5)
                root = json.loads((self.latest_directory / "root.json").read_text(encoding="utf-8"))
                self.assertFalse(alive(root["pid"]))
                self.assertEqual(checks, readable_checks + 1)
                self.assertIn("cleanup could not be confirmed", self.log.getvalue())

    @unittest.skipIf(os.name == "nt", "Unix ownership inspection regression")
    def test_inspection_failure_reaps_root_and_reports_failure(self):
        with mock.patch.object(runner, "owned_processes", side_effect=RuntimeError("fixture scan failure")):
            with self.assertRaisesRegex(RuntimeError, "fixture scan failure"):
                self.run_target("root", 0.5)
        root = json.loads((self.latest_directory / "root.json").read_text(encoding="utf-8"))
        self.assertFalse(alive(root["pid"]))
        self.assertIn("cleanup could not be confirmed", self.log.getvalue())

    @unittest.skipUnless(os.name == "nt", "Windows suspended startup regression")
    def test_failed_job_attachment_reaps_suspended_root(self):
        from windows_job import WindowsJob

        created = []
        original = subprocess.Popen

        def remember_process(*args, **kwargs):
            process = original(*args, **kwargs)
            created.append(process)
            return process

        with mock.patch.object(runner.subprocess, "Popen", side_effect=remember_process):
            with mock.patch.object(WindowsJob, "attach_and_resume", side_effect=RuntimeError("fixture attach failure")):
                with self.assertRaisesRegex(RuntimeError, "fixture attach failure"):
                    self.run_target("root", 0.5)
        self.assertEqual(len(created), 1)
        self.assertIsNotNone(created[0].poll())

    @unittest.skipUnless(os.name == "nt", "Windows cached last-error regression")
    def test_windows_job_reports_the_captured_error_code(self):
        import ctypes
        from windows_job import WindowsJob

        with WindowsJob() as job:
            ctypes.set_last_error(999)
            with self.assertRaises(OSError) as failure:
                job.attach_and_resume(0)
            self.assertEqual(failure.exception.winerror, 87)

    def test_macos_marker_parse_preserves_multiline_command_and_environment(self):
        marker = b"PI_MCP_CI_TARGET_11111111111111111111111111111111=1"
        other = b"PI_MCP_CI_TARGET_22222222222222222222222222222222=1"
        prefix = b"Tue Dec 10 12:00:00 2026 S python script.py NOTE=first\nsecond "
        deadline = time.monotonic() + 1
        pid = os.getpid() + 1
        with mock.patch.object(runner.sys, "platform", "darwin"):
            with mock.patch.object(runner, "ps_output", return_value=prefix + marker + b" PATH=/usr/bin"):
                identity = runner.owned_identity(pid, marker, deadline)
                self.assertEqual(identity, b"Tue Dec 10 12:00:00 2026")
            with mock.patch.object(runner, "ps_output", return_value=prefix + other):
                self.assertIsNone(runner.owned_identity(pid, marker, deadline))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--fixture":
        fixture(sys.argv[2], Path(sys.argv[3]))
    else:
        unittest.main()
