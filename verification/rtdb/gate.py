"""Shared tool admission and outcome handling for the RTDB verification runners."""

import hashlib
from pathlib import Path
import re
import shutil
import subprocess
import sys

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
    if not env["RTDB_JAVA"]:
        candidates = [
            Path("/opt/homebrew/opt/openjdk@21/bin/java"),
            Path.home() / ".local/share/mise/installs/java/temurin-21/bin/java",
        ]
        env["RTDB_JAVA"] = str(next((path for path in candidates if path.is_file()), "java"))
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


def test_count(output):
    return sum(map(int, re.findall(r"^test result: ok\. (\d+) passed;", output, re.M)))


def sole_trailing_property(config, name):
    source = config.read_text()
    if len(re.findall(r"\bPROPERT(?:Y|IES)\b", source)) != 1:
        return False
    lines = [line for raw in source.splitlines() if (line := raw.split(r"\*", 1)[0].strip())]
    return bool(lines) and lines[-1].split() in (["PROPERTY", name], ["PROPERTIES", name])


def gate_result(command, returncode, output, *, tlc=False, violation=None, config=None):
    if tlc:
        if violation:
            kind, _, name = violation.partition(":")
            if kind == "temporal":
                expected = f"Temporal property {name} was violated"
            elif kind == "action":
                expected = f"Action property {name} is violated"
            else:
                expected = f"Invariant {violation} is violated"
            ending = r"(?:\.| by the initial state:)?" if kind not in {"temporal", "action"} else r"\.?"
            if returncode and re.search(rf"^(?:Error: )?{re.escape(expected)}{ending}$", output, re.M):
                return 0, f"observed {expected}"
            if (kind == "temporal" and returncode == 13 and config is not None
                    and "Error: Temporal properties were violated." in output.splitlines()
                    and sole_trailing_property(config, name)):
                return 0, f"observed {expected} (sole configured property)"
            return 1, f"expected {expected}"
        if returncode or "No error has been found." not in output or not re.search(
            r"[1-9][0-9,]* distinct states found, 0 states left on queue", output,
        ):
            return 1, "TLC did not complete exploration"
    if returncode == 0 and command[:2] == ["cargo", "test"] and test_count(output) == 0:
        return 1, "cargo test reported no passing tests"
    return returncode, ""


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
    if "tlc" in names:
        version("java", [env["RTDB_JAVA"], "-version"], rf'version "{env["RTDB_JAVA_MAJOR"]}(?:[."]|-)')
        try:
            with Path(env["RTDB_TLC"]).open("rb") as jar:
                digest = hashlib.file_digest(jar, "sha256").hexdigest()
            versions["tlc"] = f"release {env['RTDB_TLC_RELEASE']} (sha256 {digest})"
            if digest != env["RTDB_TLC_SHA256"]:
                errors.append(f"TLC: {env['RTDB_TLC']} does not match the pinned release checksum")
        except OSError as error:
            errors.append(f"TLC: {error}")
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
