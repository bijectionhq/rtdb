"""Run a kernel-wave gate and record its commands, tool versions and outcomes."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
RUST = ROOT / "rust"
GUARD = "BIJECTION_LOCAL_EXECUTION=owner-authorized"
MIN_FREE = 30 * 1024**3
KERNEL_CRATES = {"rtdb-fold", "rtdb-reclaim", "rtdb-temporal", "rtdb-tenure"}
REQUIRED_FEATURES = {"rtdb-db": "dst", "rtdb-node": "multi", "rtdb-server": "multi"}
TARGETS = dict(zip(
    ("W0", "W1", "W2", "W3", "W4", "W5", "W6", "W7", "W8", "W9", "W11"),
    ("t1", "t1", "t2", "t3", "t4", "t3", "t4", "t3", "t4", "t4", "t4"),
))
DISALLOWED_METHODS = (
    "std::time::SystemTime::now", "std::time::Instant::now",
    "rtdb_types::Timestamp::now", "chrono::Utc::now", "chrono::Local::now",
    "rand::random", "rand::random_range", "rand::random_bool", "rand::random_ratio",
    "rand::rng", "rand::thread_rng",
)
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


def cargo_options(command, *options):
    split = command.index("--") if "--" in command else len(command)
    args = command[:split]
    result = []
    for i, token in enumerate(args):
        for option in options:
            if token == option:
                if i + 1 == len(args) or args[i + 1].startswith("-"):
                    raise ValueError(f"{option} needs a value")
                result.append(args[i + 1])
            elif token.startswith(option + "="):
                result.append(token.split("=", 1)[1])
    return result


def validate_cargo(command):
    if len(command) < 2 or command[1] not in {"test", "check", "clippy"}:
        raise ValueError("use cargo test, check or clippy")
    split = command.index("--") if "--" in command else len(command)
    args = command[:split]
    if "--locked" not in args or not cargo_options(args, "-p", "--package"):
        raise ValueError("cargo gates require --locked and an explicit -p package")
    forbidden = ("--workspace", "--all", "--exclude", "--manifest-path", "--no-run", "--all-features")
    if any(arg.split("=", 1)[0] in forbidden for arg in args):
        raise ValueError("cargo gates require crate-scoped execution with explicit features")
    features = cargo_options(args, "--features", "-F")
    if not features:
        raise ValueError("cargo gates require --features (use --features= for default features)")
    selected = set(re.split(r"[,\s]+", ",".join(features)))
    packages = cargo_options(args, "-p", "--package")
    for package in packages:
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", package):
            raise ValueError(f"expected a crate name, got {package}")
        required = REQUIRED_FEATURES.get(package)
        if required and required not in selected and f"{package}/{required}" not in selected:
            raise ValueError(f"{package} gates require --features {required}")


def test_count(output):
    return sum(map(int, re.findall(r"^test result: ok\. (\d+) passed;", output, re.M)))


def gate_result(command, returncode, output, *, tlc=False, violation=None):
    if tlc:
        if violation:
            kind, _, name = violation.partition(":")
            if kind == "temporal":
                expected = f"Temporal property {name} was violated"
            elif kind == "action":
                expected = f"Action property {name} is violated"
            else:
                expected = f"Invariant {violation} is violated"
            if returncode and expected in output:
                return 0, f"observed {expected}"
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


def cargo_check(package, feature=""):
    return ["cargo", "check", "--locked", "-p", package, f"--features={feature}"]


def cargo_graph(env):
    command = ["cargo", "metadata", "--locked", "--format-version", "1", "--no-deps"]
    data = json.loads(subprocess.check_output(guarded(command, env), cwd=RUST, env=env, text=True))
    packages = {package["name"]: package for package in data["packages"]}
    reverse = {name: set() for name in packages}
    for dependent, package in packages.items():
        for dep in package["dependencies"]:
            if dep["name"] in reverse:
                reverse[dep["name"]].add(dependent)
    return packages, reverse


def affected_crates(paths, env):
    packages, reverse = cargo_graph(env)
    changed = {
        name for name, package in packages.items()
        if any(Path(path).is_relative_to(Path(package["manifest_path"]).parent.relative_to(ROOT)) for path in paths)
    }
    affected = set(changed)
    pending = list(changed)
    while pending:
        for dependent in reverse[pending.pop()] - affected:
            affected.add(dependent)
            pending.append(dependent)
    return changed, affected - changed


class Gate:
    def __init__(self, workstream, step, env, revision_range):
        self.path = HERE / "evidence" / f"{workstream}-{step}.md"
        self.env = env
        self.env.setdefault("CARGO_TARGET_DIR", str(Path.home() / f"code/kernel-wave/targets/rtdb-{TARGETS[workstream]}"))
        self.env.update(CARGO_INCREMENTAL="0", CARGO_BUILD_JOBS="2")
        self.env.setdefault("LANE", ROOT.name)
        self.lines = [
            f"# {workstream} {step}", "", f"- SHA: `{git('rev-parse', 'HEAD')}`",
            f"- Host: `{socket.gethostname()}`",
            f"- Range: `{revision_range or 'merge-base(origin/main, HEAD) through worktree'}`",
            f"- Worktree changes: {'present' if git('status', '--porcelain', '--', '.', ':(exclude)verification/rtdb/evidence') else 'none'}",
        ]

    def probe(self, names):
        versions, errors = probe(self.env, names)
        print_probe(versions, errors)
        self.lines.extend(f"- {name}: {value}" for name, value in versions.items())
        if errors:
            raise ValueError("; ".join(errors))

    def run(self, command, cwd=ROOT, *, heavy=False, tlc=False, violation=None):
        command = list(map(str, command))
        if command[0] == "cargo":
            validate_cargo(command)
            cwd, heavy = RUST, True
        if heavy:
            wait_for_disk()
        display = f"{GUARD} {shlex.join(guarded(command, self.env, heavy=heavy)[2:])}"
        print(f"{cwd.relative_to(ROOT) or '.'}: {display}", flush=True)
        with tempfile.TemporaryFile(mode="w+t", encoding="utf-8", errors="replace") as log:
            result = subprocess.run(
                guarded(command, self.env, heavy=heavy), cwd=cwd, env=self.env,
                stdout=log, stderr=subprocess.STDOUT,
            )
            log.seek(0)
            output = log.read()
        print(output, end="", flush=True)
        code, reason = gate_result(command, result.returncode, output, tlc=tlc, violation=violation)
        self.lines.append(f"- `{display}` ({cwd.relative_to(ROOT)}): exit {code}"
                          + (f" ({reason}; process exit {result.returncode})" if reason else ""))
        if command[:2] == ["cargo", "test"]:
            self.lines.append(f"  - Tests passed: {test_count(output)}")
        if code:
            raise ValueError(reason or f"command exited {code}")

    def write(self, error):
        self.lines.extend(["", f"Result: {'FAIL — ' + str(error) if error else 'PASS'}", ""])
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", dir=self.path.parent, delete=False) as handle:
            handle.write("\n".join(self.lines))
        Path(handle.name).replace(self.path)


def python_script(name, *args):
    return [sys.executable, HERE / name, *args]


def infrastructure_commands(step):
    steps = {
        "0.1": [],
        "0.2": [python_script("gate.py", "--selftest")],
        "0.3": [[sys.executable, ROOT / "verification/run.py", "--check-case-list"]],
        "0.4": [python_script("check_inventory.py")],
        "0.5": [python_script("check_owners.py")],
        "0.6": [
            ["cargo", "check", "--locked", "--features=", *[
                token for name in ("fold", "reclaim", "tenure", "keystore-file")
                for token in ("-p", f"rtdb-{name}")
            ]],
            ["cargo", "test", "--locked", "-p", "rtdb-reclaim", "--features=", "deps"],
            ["cargo", "test", "--locked", "-p", "rtdb-fold", "--features=", "deps"],
        ],
        "0.8": [python_script("check_retired_names.py", "--selftest"), python_script("check_retired_names.py")],
        "shells": [python_script("shell_gate.py", "--selftest")],
    }
    return steps.get(step, [])


def run_gate(args):
    gate = Gate(args.workstream, args.step, tool_environment(), args.range)
    error = None
    try:
        paths = changed_paths(args.range)
        commands = [shlex.split(command) for command in args.command]
        if args.workstream == "W0":
            commands = infrastructure_commands(args.step) + commands
        if any(not command for command in commands):
            raise ValueError("--command must not be empty")
        for command in commands:
            if command[0] == "cargo":
                validate_cargo(command)
        rust = any(path.startswith("rust/crates/") for path in paths)
        names = set()
        if args.workstream == "W0" and args.step == "0.1":
            names.update(("lean", "verus", "tlc", "cargo"))
        if rust or any(command[0] == "cargo" for command in commands):
            names.add("cargo")
        if args.lean or args.oracle:
            names.add("lean")
        if args.tlc or args.tlc_control:
            names.add("tlc")
        gate.probe(names)
        toolchain = f"+{gate.env['RTDB_LEAN_TOOLCHAIN']}"
        for area in args.oracle:
            gate.run([gate.env["RTDB_LAKE"], toolchain, "exe", "rtdb-oracle", "--emit", area], HERE, heavy=True)
        if args.oracle:
            git("ls-files", "--error-unmatch", "--", *args.fixture)
            untracked = git("ls-files", "--others", "--exclude-standard", "--", *args.fixture)
            if untracked:
                raise ValueError(f"oracle emitted untracked fixtures: {untracked}")
            gate.run(["git", "diff", "--exit-code", "HEAD", "--", *args.fixture])
        for command in commands:
            if Path(command[0]).name in {"cargo", "rustc", "lake", "java", "verus", "gradle", "gradlew"} and command[0] != "cargo":
                raise ValueError("use cargo, --lean, --oracle, --tlc or --area for build and proof commands")
            gate.run(command)
        if rust:
            changed, reverse = affected_crates(paths, gate.env)
            for package in sorted(reverse):
                gate.run(cargo_check(package, REQUIRED_FEATURES.get(package, "")))
            for package in sorted(changed & KERNEL_CRATES):
                with tempfile.TemporaryDirectory(prefix="rtdb-clippy-") as directory:
                    (Path(directory) / "clippy.toml").write_text(
                        f"disallowed-methods = {json.dumps(DISALLOWED_METHODS)}\n"
                    )
                    gate.env["CLIPPY_CONF_DIR"] = directory
                    try:
                        gate.run([
                            "cargo", "clippy", "--no-deps", "--locked", "-p", package, "--features=",
                            "--", "-D", "clippy::disallowed_methods",
                        ])
                    finally:
                        del gate.env["CLIPPY_CONF_DIR"]
        if rust or args.area:
            area_args = ["--affected", args.range or "worktree"] if rust else []
            gate.run(python_script("run_area.py", *area_args, *args.area))
        if rust or any(path.startswith("verification/rtdb/shells/") for path in paths):
            gate.run(python_script("shell_gate.py"))
        if args.lean:
            gate.run([gate.env["RTDB_LAKE"], toolchain, "build", *args.lean], HERE, heavy=True)
            modules = [target for target in args.lean if (HERE / (target.replace(".", "/") + ".lean")).is_file()]
            requirements = [arg for module in modules for arg in ("--module", module)]
            gate.run(python_script("audit_axioms.py", *requirements), HERE)
        tlc_runs = [(spec, config, None) for spec, config in args.tlc] + args.tlc_control
        for spec, config, violation in tlc_runs:
            with tempfile.TemporaryDirectory(prefix="rtdb-tlc-") as states:
                gate.run([
                    gate.env["RTDB_JAVA"], "-cp", gate.env["RTDB_TLC"], "tlc2.TLC",
                    "-workers", "2", "-metadir", states, "-config", config, spec,
                ], heavy=True, tlc=True, violation=violation)
        if not (commands or rust or args.lean or args.oracle or tlc_runs or args.area
                or (args.workstream, args.step) == ("W0", "0.1")):
            raise ValueError("gate has no checks")
    except ERRORS as caught:
        error = caught
        print(error, file=sys.stderr)
    gate.write(error)
    return bool(error)


class GateTests(unittest.TestCase):
    def test_guard_prefix_precedes_semaphore(self):
        self.assertEqual(
            guarded(["cargo", "test"], {"RTDB_HEAVY": "heavy"}, heavy=True),
            ["env", GUARD, "heavy", "cargo", "test"],
        )

    def test_zero_tests_fail(self):
        command = ["cargo", "test"]
        self.assertEqual(gate_result(command, 0, "test result: ok. 0 passed;")[0], 1)
        self.assertEqual(gate_result(command, 0, "test result: ok. 1 passed;\ntest result: ok. 0 passed;")[0], 0)
        self.assertEqual(gate_result(command, 0, "test result: ok. 0 passed; 1 ignored;")[0], 1)

    def test_tlc_requires_exploration_or_the_named_control(self):
        self.assertEqual(gate_result([], 0, "No error has been found.", tlc=True)[0], 1)
        baseline = "No error has been found.\n12 distinct states found, 0 states left on queue"
        self.assertEqual(gate_result([], 0, baseline, tlc=True)[0], 0)
        control = "Invariant Safe is violated"
        self.assertEqual(gate_result([], 12, control, tlc=True, violation="Safe")[0], 0)
        self.assertEqual(gate_result([], 12, control, tlc=True, violation="Safety")[0], 1)

    def test_features_are_explicit_and_multi_gates_enable_their_code(self):
        command = ["cargo", "test", "--locked", "-p", "rtdb-reclaim"]
        with self.assertRaisesRegex(ValueError, "require --features"):
            validate_cargo(command)
        validate_cargo([*command, "--features="])
        with self.assertRaisesRegex(ValueError, "require --features"):
            validate_cargo([*command, "--", "--features=multi"])
        with self.assertRaisesRegex(ValueError, "crate-scoped"):
            validate_cargo([*command, "--features=", "--workspace"])
        with self.assertRaisesRegex(ValueError, "require --features multi"):
            validate_cargo(["cargo", "check", "--locked", "-p", "rtdb-server", "--features="])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--probe", action="store_true", help="check the wave toolchain pins and report free disk")
    mode.add_argument("--selftest", action="store_true")
    parser.add_argument("workstream", choices=TARGETS, nargs="?")
    parser.add_argument("step", nargs="?")
    parser.add_argument("--range", help="git diff range for automatic checks (default: worktree since the upstream merge base)")
    parser.add_argument("--command", action="append", default=[], help="one shell-quoted argv, with no shell evaluation")
    parser.add_argument("--lean", nargs="+", default=[], metavar="MODULE", help="Lake build targets, followed by the axiom audit")
    parser.add_argument("--oracle", action="append", default=[], metavar="AREA")
    parser.add_argument("--fixture", action="append", default=[], metavar="PATH")
    parser.add_argument("--area", action="append", default=[], metavar="AREA")
    parser.add_argument("--tlc", nargs=2, action="append", default=[], metavar=("SPEC", "CONFIG"))
    parser.add_argument("--tlc-control", nargs=3, action="append", default=[],
                        metavar=("SPEC", "CONFIG", "LAW"),
                        help="require the named TLC invariant, temporal or action violation")
    args = parser.parse_args()
    if args.probe:
        versions, errors = probe(tool_environment(), {"lean", "verus", "tlc", "cargo"})
        print_probe(versions, errors)
        return bool(errors)
    if args.selftest:
        return not unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(GateTests)).wasSuccessful()
    if not args.workstream or not args.step or not re.fullmatch(r"[\w.-]+", args.step):
        parser.error("supply a workstream and a step name")
    if bool(args.oracle) != bool(args.fixture):
        parser.error("--oracle and --fixture must be used together")
    return run_gate(args)


if __name__ == "__main__":
    sys.exit(main())
