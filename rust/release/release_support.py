"""Process ownership, digests and image records for the release packaging driver.

These helpers came from the deleted parity programme's `rust/conformance/run_controls.py` and `run_clients.py`
(pass H §3.5 deleted that programme; `build.py` still packages the release image with them).
"""

import ctypes
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path


HERE = Path(__file__).resolve().parent
REPOSITORY = HERE.parents[1]


class ProcessCancelled(RuntimeError):
    pass


class _CancellationScope:
    def __init__(self, deferred):
        self.armed = not deferred
        self.pending = None
        self.cleaning = False
        self.previous = {}

    def __enter__(self):
        self.previous = {value: signal.getsignal(value) for value in (signal.SIGTERM, signal.SIGINT)}
        parent = getattr(self.previous[signal.SIGTERM], "__self__", None)
        if isinstance(parent, _CancellationScope) and parent.cleaning:
            self.cleaning = True
            self.armed = False
        signal.signal(signal.SIGTERM, self.receive)
        return self

    def receive(self, number, frame):
        if self.cleaning:
            return
        self.pending = number
        if self.armed:
            raise ProcessCancelled(f"release owner received signal {number}")

    def arm(self):
        self.armed = True
        if self.pending is not None and not self.cleaning:
            raise ProcessCancelled(f"release owner received signal {self.pending}")

    def begin_cleanup(self):
        self.cleaning = True
        self.armed = False
        signal.signal(signal.SIGINT, signal.SIG_IGN)

    def __exit__(self, exception_type, exception, traceback):
        for number, handler in reversed(self.previous.items()):
            signal.signal(number, handler)


def owned_cancellation(deferred=False):
    """Raise ProcessCancelled on SIGTERM on the main thread, restoring prior handlers on exit.
    Call begin_cleanup() before draining resources; nested owners then ignore repeated cancellation.
    With deferred=True, call arm() after acquiring a resource whose constructor cannot be interrupted safely.
    """
    return _CancellationScope(deferred)


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    path = Path(path)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def git(repository, *args):
    return subprocess.check_output(["git", "-C", str(repository), *args], text=True).strip()


def enable_child_reaping():
    if sys.platform.startswith("linux"):
        libc = ctypes.CDLL(None, use_errno=True)
        pr_set_child_subreaper = 36
        if libc.prctl(pr_set_child_subreaper, 1, 0, 0, 0) != 0:
            raise OSError(ctypes.get_errno(), "cannot enable child-process reaping")


def group_alive(process):
    process.poll()
    if process.returncode is not None:
        while True:
            try:
                pid, _ = os.waitpid(-process.pid, os.WNOHANG)
                if pid == 0:
                    break
            except ChildProcessError:
                break
    try:
        os.killpg(process.pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _signal_group(process, sig):
    try:
        os.killpg(process.pid, sig)
        return True
    except ProcessLookupError:
        return True
    except PermissionError:
        return False


def drain_group(process, signal_number, timeout_seconds):
    """Deliver a signal to an owned POSIX process group and wait under a monotonic deadline.
    - Denied sends are retried until accepted; accepted signals are not repeated.
    - True requires a reaped leader and a group probe reporting absence.
    - False leaves the unresolved group with the caller for its next cleanup phase.
    """
    deadline = time.monotonic() + timeout_seconds
    while True:
        if signal_number is not None and _signal_group(process, signal_number):
            signal_number = None
        if not group_alive(process):
            process.wait()
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.02)


def terminate(process, grace=10):
    if not drain_group(process, signal.SIGTERM, grace):
        if not drain_group(process, signal.SIGKILL, 10):
            raise RuntimeError(f"owned process group {process.pid} did not drain after SIGKILL")


def run_process(command, cwd, output, log, timeout):
    if os.name != "posix":
        raise RuntimeError("the release process owner requires POSIX process groups")
    enable_child_reaping()
    started = time.monotonic()
    status = {"command": [str(value) for value in command], "cwd": str(cwd), "completed": False}
    with owned_cancellation(deferred=True) as cancellation, Path(output).open("xb") as stdout, Path(log).open("xb") as stderr:
        process = subprocess.Popen(status["command"], cwd=cwd, stdout=stdout, stderr=stderr,
                                   start_new_session=os.name == "posix", env={**os.environ, "TZ": "UTC"})
        try:
            cancellation.arm()
            status["exit_code"] = process.wait(timeout=timeout)
            if group_alive(process):
                status["unexpected_live_descendants"] = True
                cancellation.begin_cleanup()
                terminate(process)
            else:
                status["completed"] = True
        except subprocess.TimeoutExpired:
            status["timeout_seconds"] = timeout
            cancellation.begin_cleanup()
            terminate(process)
            status["exit_code"] = process.returncode
        except BaseException:
            cancellation.begin_cleanup()
            terminate(process)
            raise
        finally:
            cancellation.begin_cleanup()
            status["elapsed_seconds"] = time.monotonic() - started
    return status


class Commands:
    def __init__(self, directory, timeout):
        self.directory = directory
        self.timeout = timeout
        self.sequence = 0
        directory.mkdir()

    def run(self, name, argv, required=True, timeout=None):
        directory = self.directory / f"{self.sequence:04}-{name}"
        self.sequence += 1
        directory.mkdir()
        output, log = directory / "stdout.log", directory / "stderr.log"
        status = run_process(argv, REPOSITORY, output, log, timeout or self.timeout)
        write_json(directory / "process.json", status)
        if required and (not status["completed"] or status.get("exit_code") != 0):
            raise RuntimeError(f"{name} failed; inspect {directory}")
        return status, output


def image_record(commands, reference, name):
    _, output = commands.run("inspect-" + name, ["docker", "image", "inspect", reference])
    values = json.loads(output.read_bytes())
    if len(values) != 1 or not re.fullmatch(r"sha256:[0-9a-f]{64}", values[0].get("Id", "")):
        raise ValueError("Docker did not identify one immutable image")
    return values[0]


def verify_native_build_info(artifacts, metadata):
    selected = metadata.get("tzdb")
    if not isinstance(selected, dict) or not isinstance(selected.get("sha256"), str) or not re.fullmatch(r"[0-9a-f]{64}", selected["sha256"]) or type(selected.get("bytes")) is not int or not 1 <= selected["bytes"] <= 1024 * 1024:
        raise ValueError("native build metadata lacks its bounded TZDB input digest")
    if digest(artifacts["artifacts/tzdb.dat"]) != selected["sha256"] or artifacts["artifacts/tzdb.dat"].stat().st_size != selected["bytes"]:
        raise ValueError("packaged TZDB bytes differ from the selected build input")
    report = json.loads(artifacts["artifacts/rtdb-build-info.json"].read_bytes())
    expected = {"schema_version": 1, "engine": "rust", "revision": metadata["revision"], "logkeeper_revision": metadata["logkeeper_revision"], "version": metadata["version"], "tzdb_sha256": selected["sha256"]}
    if not isinstance(report, dict) or any(report.get(key) != value for key, value in expected.items()):
        raise ValueError("rtdb compiled metadata differs from the selected build input")
    if not isinstance(report.get("tzdb_version"), str) or not 1 <= len(report["tzdb_version"]) <= 128:
        raise ValueError("rtdb does not identify its compiled TZDB version")
    return report
