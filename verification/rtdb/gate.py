"""Shared tool admission for the RTDB verification runners."""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import shutil
import subprocess
import sys

if sys.version_info < (3, 11):
    raise SystemExit("the RTDB verification runners require Python 3.11 or newer")

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
GUARD = "BIJECTION_LOCAL_EXECUTION=owner-authorized"
MIN_FREE = 30 * 1024**3
ERRORS = (OSError, ValueError, subprocess.SubprocessError)


def tool_environment():
    result = subprocess.check_output(
        ["/bin/sh", "-c", '. "$1" && env -0', "tools.env", str(HERE / "tools.env")],
    )
    env = dict(item.decode().split("=", 1) for item in result.split(b"\0") if item)
    env["VERUS_Z3_PATH"] = env["RTDB_Z3"]
    return env


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def changed_paths(revision_range):
    if revision_range:
        return set(git("diff", "--no-renames", "--name-only", revision_range, "--").splitlines())
    base = git("merge-base", "origin/main", "HEAD")
    return set(git("diff", "--no-renames", "--name-only", base, "--").splitlines()) | set(
        git("ls-files", "--others", "--exclude-standard").splitlines()
    )


def guarded(command, env, *, heavy=False):
    wrapper = [env["RTDB_HEAVY"]] if heavy else []
    return ["env", GUARD, *wrapper, *map(str, command)]


def probe(env, names):
    versions = {"free_disk_gib": f"{shutil.disk_usage(Path.home()).free / 1024**3:.1f}"}
    errors = []

    def version(name, command, pattern):
        try:
            output = subprocess.check_output(guarded(command, env), env=env, text=True, stderr=subprocess.STDOUT)
            versions[name] = " ".join(output.split())
            if not re.search(pattern, output):
                errors.append(f"{name}: expected {pattern}, observed {versions[name]}")
        except ERRORS as error:
            errors.append(f"{name}: {error}")

    if "lean" in names:
        toolchain = env["RTDB_LEAN_TOOLCHAIN"]
        version("lean", [env["RTDB_LEAN"], f"+{toolchain}", "--version"],
                rf"version {re.escape(toolchain.split(':v')[1])}\b")
    if "verus" in names:
        version("verus", [env["RTDB_VERUS"], "--version"],
                rf"(?s)Version: {re.escape(env['RTDB_VERUS_VERSION'])}\b.*"
                rf"Toolchain: {re.escape(env['RTDB_VERUS_RUST_VERSION'])}\b")
        version("z3", [env["RTDB_Z3"], "--version"], rf"version {re.escape(env['RTDB_Z3_VERSION'])}\b")
    if "cargo" in names:
        version("cargo", ["cargo", "--version"], r"^cargo \d+")
        version("rustc", ["rustc", "--version"], r"^rustc \d+")
    return versions, errors


def print_probe(versions, errors):
    for name, value in versions.items():
        print(f"{name} = {value}", flush=True)
    for error in errors:
        print(error, file=sys.stderr)


def wait_for_disk():
    import time

    while shutil.disk_usage(Path.home()).free < MIN_FREE:
        print("Waiting for 30 GiB of free disk before starting the next build", flush=True)
        time.sleep(60)


def selftest():
    import unittest

    class GateTests(unittest.TestCase):
        def test_tool_environment_exports_every_pinned_tool(self):
            env = tool_environment()
            for name in ("RTDB_VERUS", "RTDB_Z3", "RTDB_HEAVY", "RTDB_LEAN", "RTDB_LAKE",
                         "RTDB_VERUS_VERSION", "RTDB_VERUS_RUST_VERSION", "RTDB_Z3_VERSION", "RTDB_LEAN_TOOLCHAIN"):
                self.assertTrue(env[name], name)
            self.assertEqual(env["VERUS_Z3_PATH"], env["RTDB_Z3"])
            self.assertFalse({name for name in env if "TLC" in name or "JAVA" in name or "LEGACY" in name})

        def test_guarded_commands_carry_the_owner_authorization(self):
            env = {"RTDB_HEAVY": "/heavy"}
            self.assertEqual(guarded(["verus", Path("proof.rs")], env), ["env", GUARD, "verus", "proof.rs"])
            self.assertEqual(guarded(["verus"], env, heavy=True), ["env", GUARD, "/heavy", "verus"])

        def test_probe_reports_free_disk_without_running_unrequested_tools(self):
            versions, errors = probe({}, set())
            self.assertEqual(versions.keys(), {"free_disk_gib"})
            self.assertEqual(errors, [])

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(GateTests)
    return 0 if unittest.TextTestRunner().run(suite).wasSuccessful() else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selftest", action="store_true", required=True, help="test the shared tool admission")
    parser.parse_args()
    return selftest()


if __name__ == "__main__":
    sys.exit(main())
