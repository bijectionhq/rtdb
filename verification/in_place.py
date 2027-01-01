#!/usr/bin/env python3
"""Check whole crates with Cargo Verus, against their real dependencies.

A mounted area compiles single files beside stand-ins. This runner compiles the crate that ships. `in_place.json` holds
for each such crate:

    features   the cargo features it is checked with, beside `verus`
    required   the functions that must be verified: name in Verus's report -> source file
               (Verus names a method after the module that defines its type, not after the file of the `impl`)
    controls   edits of a required function's body or contract that must break the postcondition of a named function

An exit code of 0 does not show that a contract was checked: Verus passes silently over one inside an item marked
`verifier::external`, and Cargo prints nothing for a crate that it does not build again. So a run passes only when the
report of that run names every required function as verified. `require_verified_functions` in `run.py` is that check.

    in_place.py CRATE                    compare the registry with the source, and name each line that a file with
                                         contracts lacks (`in_place_gates.py`); runs no tool
    in_place.py CRATE --complete         write those lines; runs no tool
    in_place.py CRATE --names            compile under the ghost cfg and prove nothing. A failure leaves the rest unchecked
    in_place.py CRATE --verify           prove dirty modules and require solver evidence for their functions
    in_place.py CRATE --full             force a full proof
    in_place.py CRATE --plan             list dirty modules and functions without starting Verus
    in_place.py CRATE --controls [NAME]  prove the crate, then run its controls
    in_place.py CRATE --controls --batch-controls [--batch-size K]  group independent edits (default 8)

BIJECTION_VERUS_TARGET_DIR selects a persistent build directory relative to the checkout.
By default the workspace copy keeps its target/ and temporary Datum copies share target/verus-datum.

A pass writes `in_place_verified.json`: what the run named, and the digest of the source that it read. The census counts a
function of a whole crate by that record alone, and only while the interface and the function's body are current.

Every run works in the copy of the workspace that `verus_workspace.py` makes, with what the checkout holds, committed
or not. A crate comes after the crates below it: only their exported contracts reach it.
Controls focus on the functions or modules that must fail. They do not show what else an edit breaks.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import posixpath
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib

sys.path.insert(0, str(Path(__file__).resolve().parent))
import in_place_gates  # noqa: E402
import mutants  # noqa: E402
import verus_workspace  # noqa: E402
from rtdb import datum_sources  # noqa: E402
from run import require_verified_functions, rust_function_at  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / "verification/in_place.json"
VERIFIED = REGISTRY.with_name("in_place_verified.json")
RUST = "1.100.0"  # the release that this Verus is built with
GATED = re.compile(r'(?<!not\()\bfeature = "verus"')  # a condition that no area meets
# A loop with an invariant carries a macro attribute. The areas enable this for themselves.
HYGIENE = "#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]"


def manifest(root: Path, crate: str) -> dict:
    return tomllib.loads((root / crate / "Cargo.toml").read_text())


def controlled(root: Path) -> set[str]:
    """The files that a control of some mounted area changes or judges, and those whose missing control is registered."""
    register = root / "verification/vacuity_audit.tsv"
    rows = [row.split("\t") for row in register.read_text().splitlines()] if register.is_file() else []
    return {row[1] for row in rows if row[0] == "control" and row[2] == "owed"} | {
        place["file"] for area in root.glob("verification/verus/*/area.json")
            for control in json.loads(area.read_text()).get("controls", {}).values()
            for place in [*control.get("mutate", []), *control.get("expect", [])] if "file" in place}


def gaps(root: Path, crate: str, entry: dict) -> list[in_place_gates.Gap]:
    return in_place_gates.gaps(root, crate, manifest(root, crate)["package"]["name"].replace("-", "_"), entry)


def problems(root: Path, crate: str, entry: dict, *, product: Path | None = None) -> list[str]:
    """What the source already contradicts, before any tool runs."""
    product = product or root
    found = [f"{file}:{line}: names Verus, which every clean machine would then clone for an ordinary build"
             for file, line in verus_workspace.product_names_verus(product)]
    package = manifest(root, crate)["package"]
    if package.get("metadata", {}).get("verus", {}).get("verify") is not True:
        found.append(f"{crate} does not opt into Cargo Verus")
    channel = tomllib.loads((product / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    if channel != RUST:
        found.append(f"production builds with Rust {channel}, Verus with {RUST}")
    library_file = root / crate / "src/lib.rs"
    if not library_file.is_file() or HYGIENE not in library_file.read_text().splitlines():
        found.append(f"{crate}/src/lib.rs lacks {HYGIENE}")
    if not entry.get("required"):
        found.append(f"{crate} requires no function")
    library = package["name"].replace("-", "_")
    functions = {}
    for name, file in entry.get("required", {}).items():
        path = root / file
        if not name.startswith(f"{library}::") or not file.startswith(f"{crate}/src/"):
            found.append(f"{name} is not of {crate}")
        elif not path.is_file():
            found.append(f"{name}: {file} is missing")
        else:
            if file not in functions:
                functions[file] = set(re.findall(r"\bfn\s+(\w+)", path.read_text()))
            if name.rpartition("::")[2] not in functions[file]:
                found.append(f"{name} is not in {file}")
    for name, control in entry.get("controls", {}).items():
        if control["function"] not in entry.get("required", {}):
            found.append(f"control {name}: {control['function']} is not required")
        path = root / control["file"]
        if not control["file"].startswith(f"{crate}/src/") or not path.is_file():
            found.append(f"control {name}: {control['file']} is not a source of {crate}")
        elif path.read_text().count(control["find"]) != 1 or control["find"] == control["replace"]:
            found.append(f"control {name}: its edit must change exactly one place")
    here = {entry["required"].get(control["function"]) for control in entry.get("controls", {}).values()}
    # A contract that no control has ever broken may promise nothing. A file of laws alone runs nothing.
    found += [f"{file} has no control, here or in an area"
              for file in sorted(functions.keys() - here - controlled(product)) if "verus_spec(" in (root / file).read_text()]
    if missing := in_place_gates.gaps(root, crate, library, entry, area_root=product):
        found.extend(map(str, missing))
        if product == root:
            found.append(f"`python3 verification/in_place.py {crate} --complete` writes the lines above that have a text")
    return found


def other_commit(version: str) -> str | None:
    """What is wrong when Verus and the `vstd` that the copy depends on are not of one commit.

    Cargo Verus compares release names and refuses two of one commit, so its `--check-toolchain` is not used.
    """
    built = re.search(r"^\s*Version: \S+\.([0-9a-f]{7,40})\s*$", version, re.M)
    if built and verus_workspace.REVISION.startswith(built[1]):
        return None
    return f"Verus is of commit {built[1] if built else 'unknown'}, vstd is pinned at {verus_workspace.REVISION}"


def require_one_commit() -> str:
    tool = shutil.which("cargo-verus")
    if tool is None:
        raise SystemExit("cargo-verus is not on PATH")
    # Cargo Verus runs the `verus` that lies beside it.
    version = subprocess.run([Path(tool).resolve().with_name("verus"), "--version"], text=True, check=True,
                             capture_output=True).stdout
    if wrong := other_commit(version):
        raise SystemExit(wrong)
    return re.search(r"^\s*Version: (\S+)", version, re.M)[1]


def vir_cache_wrapper(env: dict[str, str] | None = None) -> str | None:
    """Locate `verus-vir-cache` when opted in via BIJECTION_VIR_CACHE_ENABLE=1 and not disabled."""
    active = os.environ if env is None else env
    if active.get("BIJECTION_VIR_CACHE_DISABLE") == "1" or active.get("BIJECTION_VIR_CACHE_ENABLE") != "1":
        return None
    if explicit := active.get("VERUS_VIR_CACHE_BIN"):
        return explicit
    found = shutil.which("verus-vir-cache") or shutil.which(str(Path.home() / ".local/bin/verus-vir-cache"))
    return str(Path(found).absolute()) if found else None


def verus_env() -> dict[str, str]:
    env = os.environ.copy()
    if env.get("BIJECTION_Z3_CACHE_DISABLE") != "1" and "VERUS_Z3_PATH" not in env:
        wrapper = shutil.which("verus-z3-cache") or shutil.which(str(Path.home() / ".local/bin/verus-z3-cache"))
        if wrapper:
            env["VERUS_Z3_PATH"] = str(Path(wrapper).absolute())
            if "VERUS_REAL_Z3_PATH" not in env:
                tool = shutil.which("cargo-verus") or shutil.which("verus")
                sibling = shutil.which(str(Path(tool).resolve().with_name("z3"))) if tool else None
                real = sibling or shutil.which("z3")
                if real and Path(real).resolve() != Path(wrapper).resolve():
                    env["VERUS_REAL_Z3_PATH"] = str(Path(real).absolute())
    if vir := vir_cache_wrapper(env):
        # Configure VIR cache wrapper hooks without touching cargo-verus's own RUSTC_WRAPPER.
        env.setdefault("VERUS_VIR_CACHE_BIN", vir)
        env.setdefault("VERUS_RUST_VERIFY_WRAPPER", vir)
    return env


@dataclass(frozen=True)
class Solver:
    spinoff_all: bool | None = None
    num_threads: int | None = None
    smt_controls: bool | None = None
    smt_dump_dir: str | None = None

    def flags(self, env: dict[str, str]) -> list[str]:
        isolate = self.spinoff_all
        if isolate is None:
            setting = env.get("BIJECTION_VERUS_SPINOFF_ALL")
            if setting not in (None, "0", "1"):
                raise SystemExit("BIJECTION_VERUS_SPINOFF_ALL must be 0 or 1")
            isolate = (Path(env.get("VERUS_Z3_PATH", "")).name == "verus-z3-cache"
                       if setting is None else setting == "1")
        threads = self.num_threads
        if threads is None:
            try:
                threads = int(env.get("BIJECTION_VERUS_THREADS", min(os.cpu_count() or 4, 8)))
            except ValueError:
                raise SystemExit("BIJECTION_VERUS_THREADS must be a positive integer") from None
        if threads < 1:
            raise SystemExit("--num-threads or BIJECTION_VERUS_THREADS must be a positive integer")
        return (["-V", "spinoff-all"] if isolate else []) + ["--num-threads", str(threads)]


def target_dir(root: Path, crate: str) -> str:
    if configured := os.environ.get("BIJECTION_VERUS_TARGET_DIR"):
        return os.path.relpath(ROOT / configured, root)
    if Path(crate) == datum_sources.CRATE:
        return os.path.relpath(ROOT / "target/verus-datum", root)
    return "target"


def command(name: str, entry: dict, target: str, *arguments: str, offline: bool = False) -> list[str]:
    # Never prefix `verus` with `name/`: Cargo resolves `name/feature` to a self-dev-dependency when one exists,
    # leaving the target crate's own `verus` feature off during `cargo check`.
    # Extra crate features are scoped with `name/` when dev-dependencies are stripped so `cargo metadata` does not
    # fail when an unrelated workspace member has an optional dependency with the same name (e.g. `rtdb-host` `dep:http`).
    extra = entry.get("features", [])
    if not verus_workspace.keep_dev_deps():
        extra = [f if "/" in f else f"{name}/{f}" for f in extra]
    features = ",".join(["verus", *extra])
    # `focus` proves this crate alone. Of the crates below it, it takes the exported contracts.
    return ["cargo", f"+{RUST}", "verus", "focus", "--locked",
            *(["--offline"] if offline else []),
            "--package", name, "--features", features, "--target-dir", target, "--", *arguments]


def execute(root: Path, crate: str, entry: dict, *arguments: str, solver: Solver = Solver()) -> tuple[int, str]:
    """Cargo repeats no report of a crate that it holds built, so the crate itself is always built again."""
    name = manifest(root, crate)["package"]["name"]
    env = verus_env()
    target = target_dir(root, crate)
    flags = [] if "--no-verify" in arguments else solver.flags(env)
    if "--no-verify" not in arguments and solver.smt_dump_dir:
        env["BIJECTION_Z3_DUMP_SMT_DIR"] = solver.smt_dump_dir
        flags = [*flags, "--log", "smt"]
    use_offline = verus_workspace.offline_enabled(env)
    clean_cmd = ["cargo", f"+{RUST}", "clean", "--locked", "--package", name, "--target-dir",
                 f"{target}/verus-partial"]  # where `focus` puts what it builds
    if use_offline:
        try:
            subprocess.run(verus_workspace.with_offline(clean_cmd), cwd=root, check=True,
                           capture_output=True, text=True, env=env)
        except subprocess.CalledProcessError as error:
            diag = (error.stderr or "") + (error.stdout or "")
            if verus_workspace.is_offline_cache_miss(diag):
                use_offline = False
                subprocess.run(clean_cmd, cwd=root, check=True, capture_output=True, env=env)
            else:
                raise
    else:
        subprocess.run(clean_cmd, cwd=root, check=True, capture_output=True, env=env)
    invocation = command(name, entry, target, *flags, *arguments, offline=use_offline)
    result = subprocess.run(invocation, cwd=root, text=True, check=False, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if (use_offline and isinstance(result.returncode, int) and result.returncode != 0
            and isinstance(result.stdout, str) and verus_workspace.is_offline_cache_miss(result.stdout)):
        result = subprocess.run(command(name, entry, target, *flags, *arguments, offline=False),
                                cwd=root, text=True, check=False, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    return result.returncode, result.stdout


def report_succeeded(report: dict | None) -> bool:
    if not report:
        return False
    results = report.get("verification-results")
    if not isinstance(results, dict):
        return False
    if results.get("success") is not None:
        return results["success"] is True
    return (not results.get("encountered-error")
            and not results.get("encountered-vir-error")
            and results.get("errors", 1) == 0)


def report_of(output: str) -> dict | None:
    decoder = json.JSONDecoder()
    for start in re.finditer(r"^\{", output, re.MULTILINE):
        try:
            document, _ = decoder.raw_decode(output, start.start())
        except ValueError:
            continue
        if isinstance(document, dict) and isinstance(document.get("verification-results"), dict):
            return document
    return None


DEFAULT_RLIMIT_STEPS = (20, 40, 80)
RLIMIT_RE = re.compile(r"resource limit \(rlimit\) exceeded", re.I)
ERROR_HEADER_RE = re.compile(r"^error(?:\[[^\n]*\])?:\s*(.+)$", re.M)
SPAN_PATH_RE = re.compile(r"^\s*-->\s+(.+?):\d+:\d+", re.M)


class _VerifyFailed(SystemExit):
    def __init__(self, message: str, report: dict | None = None, output: str = ""):
        super().__init__(message)
        self.report = report
        self.output = output


@contextmanager
def _with_env(updates: dict[str, str]):
    if not updates:
        yield
        return
    saved = {k: os.environ.get(k) for k in updates}
    os.environ.update(updates)
    try:
        yield
    finally:
        for k, prev in saved.items():
            if prev is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = prev


def rlimit_db_path(env: dict[str, str] | None = None) -> Path:
    source = os.environ if env is None else env
    if configured := source.get("BIJECTION_VERUS_RLIMIT_DB"):
        return Path(configured)
    return Path.home() / ".cache/bijection/rlimit-overrides.json"


def rlimit_steps(env: dict[str, str] | None = None) -> list[int]:
    source = os.environ if env is None else env
    raw = source.get("BIJECTION_VERUS_RLIMIT_STEPS")
    if raw is None:
        return list(DEFAULT_RLIMIT_STEPS)
    steps = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            value = int(part)
        except ValueError:
            raise SystemExit("BIJECTION_VERUS_RLIMIT_STEPS must be comma-separated positive integers") from None
        if value < 1:
            raise SystemExit("BIJECTION_VERUS_RLIMIT_STEPS must be comma-separated positive integers")
        steps.append(value)
    if not steps:
        raise SystemExit("BIJECTION_VERUS_RLIMIT_STEPS must be comma-separated positive integers")
    return steps


def adaptive_rlimit_enabled(flag: bool | None = None, env: dict[str, str] | None = None) -> bool:
    if flag is not None:
        return flag
    source = os.environ if env is None else env
    setting = source.get("BIJECTION_VERUS_ADAPTIVE_RLIMIT")
    if setting is None:
        return True
    if setting not in ("0", "1"):
        raise SystemExit("BIJECTION_VERUS_ADAPTIVE_RLIMIT must be 0 or 1")
    return setting == "1"


def load_rlimit_db(path: Path | None = None) -> dict[str, dict[str, dict[str, int]]]:
    db_path = path or rlimit_db_path()
    if not db_path.is_file():
        return {}
    try:
        data = json.loads(db_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    overrides = data.get("overrides") if isinstance(data, dict) else None
    return overrides if isinstance(overrides, dict) else {}


def lookup_rlimit_override(crate: str, mod: str, fn_name: str | None = None, path: Path | None = None) -> int | None:
    mod_map = load_rlimit_db(path).get(crate, {}).get(mod, {})
    if not isinstance(mod_map, dict) or not mod_map:
        return None
    if fn_name is not None:
        val = mod_map.get(fn_name)
        return val if isinstance(val, int) and val > 0 else None
    vals = [v for v in mod_map.values() if isinstance(v, int) and v > 0]
    return max(vals) if vals else None


def save_rlimit_override(crate: str, mod: str, fn_name: str, limit: int, path: Path | None = None) -> None:
    db_path = path or rlimit_db_path()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    overrides = load_rlimit_db(db_path)
    crate_map = overrides.setdefault(crate, {})
    mod_map = crate_map.setdefault(mod, {})
    mod_map[fn_name] = limit
    document = {"version": 1, "overrides": overrides}
    with tempfile.NamedTemporaryFile("w", dir=db_path.parent, delete=False, encoding="utf-8") as out:
        json.dump(document, out, indent=2, sort_keys=True)
        out.write("\n")
    Path(out.name).replace(db_path)


def parse_rlimit_failures(output: str, report: dict | None) -> list[str]:
    """Return failed Verus function names iff every non-summary error in the run is an rlimit failure."""
    if report is None:
        return []
    results = report.get("verification-results")
    if not isinstance(results, dict) or results.get("encountered-vir-error"):
        return []
    headers = [m.group(1).strip() for m in ERROR_HEADER_RE.finditer(output)]
    non_summary = [h for h in headers if not h.startswith(("aborting due to", "could not compile"))]
    if not non_summary or not all(RLIMIT_RE.search(h) for h in non_summary):
        return []
    failed: list[str] = []
    seen: set[str] = set()
    times = report.get("times-ms")
    smt = times.get("smt") if isinstance(times, dict) else None
    modules = smt.get("smt-run-module-times") if isinstance(smt, dict) else None
    if isinstance(modules, list):
        for mod in modules:
            if not isinstance(mod, dict):
                continue
            for row in mod.get("function-breakdown") or []:
                if isinstance(row, dict) and row.get("success") is False and isinstance(row.get("function"), str):
                    owner, sep, leaf = row["function"].rpartition("::")
                    name = owner + sep + leaf.removeprefix("_VERUS_VERIFIED_")
                    if name not in seen:
                        seen.add(name)
                        failed.append(name)
    return failed


def merge_reports(base: dict, retry: dict) -> dict:
    """Merge verified function rows from `retry` into `base`'s SMT module breakdown."""
    verified_rows: dict[str, dict] = {}
    for mod in (retry.get("times-ms") or {}).get("smt", {}).get("smt-run-module-times", []):
        if not isinstance(mod, dict):
            continue
        for row in mod.get("function-breakdown") or []:
            if isinstance(row, dict) and row.get("success") is True and isinstance(row.get("function"), str):
                owner, sep, leaf = row["function"].rpartition("::")
                norm = owner + sep + leaf.removeprefix("_VERUS_VERIFIED_")
                verified_rows[norm] = dict(row)
    if not verified_rows:
        return base
    replaced: set[str] = set()
    base_mods = base.setdefault("times-ms", {}).setdefault("smt", {}).setdefault("smt-run-module-times", [])
    for mod in base_mods:
        if not isinstance(mod, dict):
            continue
        rows = mod.get("function-breakdown")
        if not isinstance(rows, list):
            continue
        for idx, row in enumerate(rows):
            if isinstance(row, dict) and isinstance(row.get("function"), str):
                owner, sep, leaf = row["function"].rpartition("::")
                norm = owner + sep + leaf.removeprefix("_VERUS_VERIFIED_")
                if norm in verified_rows:
                    rows[idx] = verified_rows[norm]
                    replaced.add(norm)
    extra = [row for name, row in verified_rows.items() if name not in replaced]
    if extra:
        if base_mods and isinstance(base_mods[0], dict) and isinstance(base_mods[0].get("function-breakdown"), list):
            base_mods[0]["function-breakdown"].extend(extra)
        else:
            base_mods.append({"function-breakdown": extra})
    return base


def _preapplied_rlimit_flags(crate: str, flags: tuple[str, ...]) -> tuple[str, ...]:
    if "--rlimit" in flags:
        return flags
    mod: str | None = None
    fn_name: str | None = None
    i = 0
    while i < len(flags):
        if flags[i] == "--verify-only-module" and i + 1 < len(flags):
            mod = flags[i + 1]
            i += 2
        elif flags[i] == "--verify-root":
            mod = ""
            i += 1
        elif flags[i] == "--verify-function" and i + 1 < len(flags):
            fn_name = flags[i + 1]
            i += 2
        else:
            i += 1
    if mod is None:
        return flags
    override = lookup_rlimit_override(crate, mod, fn_name)
    return (*flags, "--rlimit", str(override)) if override is not None else flags


def _module_for_function(crate: str, library: str, fn_name: str, required: dict[str, str]) -> str:
    if fn_name in required:
        return module_path_of(crate, required[fn_name])
    tail = fn_name.removeprefix(library + "::")
    if "::" in tail:
        return tail.rpartition("::")[0]
    return ""


def verify(root: Path, crate: str, entry: dict, required: dict, *flags: str, solver: Solver = Solver(),
           adaptive_rlimit: bool | None = None) -> dict:
    effective_flags = _preapplied_rlimit_flags(crate, flags)
    status, output = execute(root, crate, entry, "--output-json", "--time-expanded", "--multiple-errors", "5",
                             *effective_flags, solver=solver)
    print(output, end="")
    report = report_of("\n" + output)
    if report is None:
        raise _VerifyFailed(f"{crate}: the run left no report, so nothing is verified", None, output)
    if status or not report["verification-results"].get("success"):
        if adaptive_rlimit_enabled(adaptive_rlimit):
            rlimit_failed = parse_rlimit_failures(output, report)
            if rlimit_failed:
                library = manifest(root, crate)["package"]["name"].replace("-", "_")
                steps = rlimit_steps()
                recovered = 0
                for fn_name in rlimit_failed:
                    mod = _module_for_function(crate, library, fn_name, required)
                    leaf = fn_name.rpartition("::")[2]
                    fn_passed = False
                    for idx, limit in enumerate(steps):
                        is_final = idx == len(steps) - 1
                        retry_flags = focus(mod) + ("--verify-function", leaf, "--rlimit", str(limit))
                        with _with_env({"BIJECTION_Z3_HEDGE": "1"} if is_final else {}):
                            r_status, r_output = execute(
                                root, crate, entry, "--output-json", "--time-expanded", "--multiple-errors", "5",
                                *retry_flags, solver=solver)
                        print(r_output, end="")
                        r_report = report_of("\n" + r_output)
                        if r_status == 0 and report_succeeded(r_report):
                            merge_reports(report, r_report)
                            save_rlimit_override(crate, mod, leaf, limit)
                            fn_passed = True
                            break
                    if fn_passed:
                        recovered += 1
                if recovered == len(rlimit_failed):
                    report["verification-results"]["success"] = True
                    report["verification-results"]["errors"] = 0
                    status = 0
        if status or not report_succeeded(report):
            raise _VerifyFailed(f"{crate}: Verus refused the crate", report, output)
    try:
        require_verified_functions(report, required, crate)
    except ValueError as missing:
        raise _VerifyFailed(str(missing), report, output) from None
    print(f"{crate}: {len(required)} required functions verified")
    return report


SCHEMA = 6
SUPPORTED_SCHEMAS = (0, 2, 3, 4, 5, 6, 7)


def write_schema(env: dict[str, str] | None = None) -> int:
    """Return the active write schema: 7 when BIJECTION_VERUS_SCHEMA=7, else default SCHEMA (6)."""
    source = os.environ if env is None else env
    return 7 if source.get("BIJECTION_VERUS_SCHEMA") == "7" else SCHEMA


WORD = re.compile(r"[A-Za-z0-9_]+")
IDENT_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
RUST_KEYWORDS = frozenset({
    "as", "async", "await", "break", "const", "continue", "crate", "dyn", "else", "enum", "extern", "false",
    "fn", "for", "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref", "return",
    "self", "Self", "static", "struct", "super", "trait", "true", "type", "unsafe", "use", "where", "while",
    "spec", "proof", "exec", "open", "closed", "broadcast", "tracked", "ghost", "requires", "ensures",
    "recommends", "decreases", "invariant", "assert", "assume", "forall", "exists", "by", "via", "when",
    "uninterp", "axiom", "verus",
})
RAW = re.compile(r'(?<![A-Za-z0-9_])[bc]?r(#*)"')
QUOTE = re.compile(r'''(?<![A-Za-z0-9_])(?:[bc]"|b')|"|'(?=\\|[^']')''')
CLOSE = {"(": ")", "[": "]", "{": "}"}
TEST = ["#", "[", "cfg", "(", "test", ")", "]"]
NOT_VERUS_CFG = ["#", "[", "cfg", "(", "not", "(", "verus_keep_ghost", ")", ")", "]"]


def rust_tokens(source: str) -> list[str]:
    source = source.replace("\r\n", "\n")
    tokens = []
    i = 0
    while i < len(source):
        start = i
        c = source[i]
        if c in " \t\r\n":
            i += 1
            continue
        if source.startswith("//", i):
            end = source.find("\n", i + 2)
            i = len(source) if end < 0 else end
            continue
        if source.startswith("/*", i):
            depth = 1
            i += 2
            while depth and i < len(source):
                if source.startswith("/*", i):
                    depth += 1
                    i += 2
                elif source.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        if raw := RAW.match(source, i):
            close = '"' + raw[1]
            end = source.find(close, raw.end())
            i = len(source) if end < 0 else end + len(close)
        elif quoted := QUOTE.match(source, i):
            i = quoted.end()
            while i < len(source):
                ch = source[i]
                i += 1
                if ch == "\\":
                    i += 1
                elif ch == quoted[0][-1]:
                    break
        elif word := WORD.match(source, i + (c == "'")):
            i = word.end()
        else:
            i += 1
        tokens.append(source[start:i])
    return tokens


def brackets(tokens: list[str]) -> dict[int, int]:
    stack = []
    pairs = {}
    for i, token in enumerate(tokens):
        if token in CLOSE:
            stack.append(i)
        elif token in (")", "]", "}"):
            if not stack or CLOSE[tokens[stack[-1]]] != token:
                return {}
            opening = stack.pop()
            pairs[opening] = i
            pairs[i] = opening
    return pairs if not stack else {}


IGNORED_ATTRS = {"allow", "warn", "deny", "forbid", "expect", "doc", "inline", "cold", "must_use",
                 "deprecated", "track_caller", "non_exhaustive"}
IGNORED_DERIVES = {"Debug", "Display", "Serialize", "Deserialize"}


def ignored_attribute(attr: list[str]) -> bool:
    if not attr:
        return False
    if attr[0] in IGNORED_ATTRS:
        return len(attr) == 1 or attr[1] in ("(", "=", "[", "{")
    if attr[:2] != ["derive", "("] or attr[-1] != ")" or len(attr) <= 3:
        return False
    i = 2
    while i < len(attr) - 1:
        if attr[i:i + 2] == [":", ":"]:
            i += 2
        while WORD.fullmatch(attr[i]) and attr[i + 1:i + 3] == [":", ":"]:
            i += 3
        if attr[i] not in IGNORED_DERIVES:
            return False
        i += 1
        if i < len(attr) - 1 and attr[i] != ",":
            return False
        i += 1
    return True


def strip_ignored_rust_attrs(tokens: list[str]) -> list[str]:
    if "#" not in tokens:
        return tokens
    pairs = brackets(tokens)
    if not pairs:
        return tokens
    result = []
    start = i = 0
    while i < len(tokens):
        if tokens[i] == "macro_rules" and i + 3 < len(tokens) and tokens[i + 1] == "!" and tokens[i + 3] in CLOSE:
            i = pairs[i + 3] + 1
            continue
        if tokens[i] == "#":
            opening = i + (2 if tokens[i + 1:i + 2] == ["!"] else 1)
            if tokens[opening:opening + 1] == ["["]:
                end = pairs[opening]
                if ignored_attribute(tokens[opening + 1:end]):
                    result.extend(tokens[start:i])
                    start = end + 1
                i = end + 1
                continue
        i += 1
    return result + tokens[start:]


def normalize_private_uses(tokens: list[str]) -> list[str]:
    """Sort whole import statements only at file-level item boundaries."""
    if tokens.count("use") < 2:
        return tokens
    pairs = brackets(tokens)
    if not pairs and any(token in CLOSE or token in CLOSE.values() for token in tokens):
        return tokens
    result = []
    boundary = True
    i = 0
    while i < len(tokens):
        if not boundary or tokens[i] != "use":
            end = pairs[i] + 1 if tokens[i] in CLOSE else i + 1
            boundary = tokens[i] in (";", "{") or (tokens[i] == "[" and i >= 2 and tokens[i - 2:i] == ["#", "!"])
            result.extend(tokens[i:end])
            i = end
            continue
        run = []
        while i < len(tokens) and tokens[i] == "use":
            start = i
            while i < len(tokens) and tokens[i] != ";":
                i = pairs[i] + 1 if tokens[i] in CLOSE else i + 1
            if i == len(tokens):
                return tokens
            i += 1
            run.append(tokens[start:i])
        for statement in sorted(run):
            result.extend(statement)
    return result


def strip_non_verus_cfg_items(tokens: list[str]) -> list[str]:
    """Drop items gated by #[cfg(test)] or #[cfg(not(verus_keep_ghost))]."""
    if "cfg" not in tokens:
        return tokens
    pairs = brackets(tokens)
    if not pairs:
        return tokens
    kept, i = [], 0
    while i < len(tokens):
        if tokens[i] == "#":
            if tokens[i:i + 7] == TEST:
                i += 7
            elif tokens[i:i + 10] == NOT_VERUS_CFG:
                i += 10
            else:
                kept.append(tokens[i])
                i += 1
                continue
            while tokens[i:i + 2] == ["#", "["] and (i + 1) in pairs:
                i = pairs[i + 1] + 1
            while i < len(tokens) and tokens[i] not in (";", "{", "}"):
                i = pairs[i] + 1 if tokens[i] in ("(", "[") and i in pairs else i + 1
            if i < len(tokens) and tokens[i] in (";", "{"):
                i = pairs[i] + 1 if tokens[i] == "{" and i in pairs else i + 1
            continue
        kept.append(tokens[i])
        i += 1
    return kept


def live_tokens(source: str, *, schema=None) -> list[str]:
    if schema is None:
        schema = write_schema()
    tokens = rust_tokens(source)
    pairs = brackets(tokens)
    live = []
    i = 0
    while i < len(tokens):
        if tokens[i] != "#" or tokens[i:i + 7] != TEST or not pairs:
            live.append(tokens[i])
            i += 1
            continue
        start = i
        i += 7
        while tokens[i:i + 2] == ["#", "["]:
            i = pairs[i + 1] + 1
        while i < len(tokens) and tokens[i] not in (";", "{", "}"):
            i = pairs[i] + 1 if tokens[i] in ("(", "[") else i + 1
        if i == len(tokens) or tokens[i] == "}":
            live.extend(tokens[start:i])
        else:
            i = pairs[i] + 1 if tokens[i] == "{" else i + 1
    # Outer attributes separate import runs even when the attribute itself is ignored.
    if schema >= 7:
        return normalize_private_uses(strip_non_verus_cfg_items(strip_ignored_rust_attrs(live)))
    return strip_ignored_rust_attrs(normalize_private_uses(live)) if schema >= 5 else live


KEEP = {"const", "spec", "proof", "open", "closed", "broadcast", "uninterp", "tracked"}
QUALIFIERS = {"pub", "async", "unsafe", "extern", "default", "exec", "safe"}


def function_modes(tokens, pairs, fn):
    modes, attrs = set(), set()
    i = fn - 1
    while i >= 0:
        token = tokens[i]
        if token in KEEP:
            modes.add(token)
            i -= 1
        elif token in QUALIFIERS or token.startswith('"'):
            i -= 1
        elif token == ")" and pairs[i] and tokens[pairs[i] - 1] == "pub":
            i = pairs[i] - 2
        elif token == "]" and tokens[max(0, pairs[i] - 2):pairs[i]] == ["#", "!"]:
            break
        elif token == "]" and pairs[i] and tokens[pairs[i] - 1] == "#":
            attr = set(tokens[pairs[i] + 1:i])
            attrs.update(attr & {"spec", "proof", "inline", "opaque", "broadcast_forall", "broadcast"})
            if "verus_spec" in attr:
                attrs.update(attr & {"open", "closed"})
            i = pairs[i] - 2
        else:
            if token not in (";", "{", "}"):
                attrs.add("unknown")
            break
    return modes, attrs


def plain_exec(tokens, pairs, fn):
    modes, attrs = function_modes(tokens, pairs, fn)
    return not modes and attrs <= {"broadcast"}


def closed_spec(tokens, pairs, fn):
    qualifiers = set()
    i = fn - 1
    while i >= 0:
        token = tokens[i]
        if token in KEEP or token in QUALIFIERS or token.startswith('"'):
            qualifiers.add(token)
            i -= 1
        elif token == ")" and pairs[i] and tokens[pairs[i] - 1] == "pub":
            i = pairs[i] - 2
        else:
            break
    return {"closed", "spec"} <= qualifiers and "open" not in qualifiers


def body_start(tokens, pairs, fn):
    i = fn + 2
    # A braced const generic or a block in a contract is not the body.
    # Keep ambiguous headers intact instead of eliding a specification.
    while i < len(tokens) and tokens[i] not in (";", "}"):
        if tokens[i] != "{":
            i = pairs[i] + 1 if tokens[i] in ("(", "[") else i + 1
            continue
        opening = i
        i = pairs[i] + 1
        if i < len(tokens) and tokens[i] in (
                "{", ",", ">", "<", "=", ".", ":", "+", "-", "*", "/", "%", "&", "|", "!", "as", "else",
                "where", "requires", "ensures", "decreases", "recommends", "opens_invariants", "no_unwind"):
            continue
        return opening
    return None


def interface_tokens(tokens: list[str], *, dependency=False) -> list[str]:
    pairs = brackets(tokens)
    if not pairs:
        return tokens
    result = []
    start = i = 0
    while i < len(tokens):
        if tokens[i] in ("(", "["):
            i = pairs[i] + 1
            continue
        if tokens[i] == "macro_rules" and i + 3 < len(tokens) and tokens[i + 1] == "!" and tokens[i + 3] in CLOSE:
            i = pairs[i + 3] + 1
            continue
        if tokens[i] != "fn" or i + 1 == len(tokens) or not WORD.fullmatch(tokens[i + 1]):
            i += 1
            continue
        opening = body_start(tokens, pairs, i)
        if opening is None:
            i += 2
            continue
        if plain_exec(tokens, pairs, i) or (dependency and closed_spec(tokens, pairs, i)):
            result.extend(tokens[start:opening + 1])
            start = pairs[opening]
        i = pairs[opening] + 1
    return result + tokens[start:]


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def compact(value) -> str:
    return sha(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode())


def impl_owner(header):
    parts, depth = [], 0
    for word in header:
        if word == "<":
            depth += 1
        elif word == ">" and depth:
            depth -= 1
        elif not depth:
            if word == "where":
                break
            if word == "for":
                parts.clear()
            else:
                parts.append(word)
    path = "".join(parts)
    if re.fullmatch(r"(?:bool|char|str|[iu](?:8|16|32|64|128|size)|f32|f64)", path):
        return "impl"
    match = re.fullmatch(r"(?:[A-Za-z0-9_]+::)*([A-Za-z0-9_]+)", path)
    return match[1] if match else "impl"


def function_items(tokens, pairs, start, stop, owner=""):
    """Only impls and verus! contain item lists we can safely focus."""
    i = start
    while i < stop:
        if tokens[i] == "fn" and i + 2 < stop and WORD.fullmatch(tokens[i + 1]) and tokens[i + 2] in ("(", "<"):
            opening = body_start(tokens, pairs, i)
            if opening is not None and opening < stop:
                yield owner, i, opening
                i = pairs[opening] + 1
                continue
        elif tokens[i] == "impl" and not owner:
            i += 1
            head = i
            while i < stop and tokens[i] not in ("{", ";"):
                i = pairs[i] + 1 if tokens[i] in ("(", "[") else i + 1
            if i < stop and tokens[i] == "{":
                yield from function_items(tokens, pairs, i + 1, pairs[i], impl_owner(tokens[head:i]))
            i = pairs.get(i, i) + 1
            continue
        elif tokens[i] in CLOSE:
            if i >= 2 and tokens[i - 2:i] == ["verus", "!"]:
                yield from function_items(tokens, pairs, i + 1, pairs[i], owner)
            i = pairs[i] + 1
            continue
        i += 1


@dataclass(frozen=True)
class ModuleIndex:
    interface: str
    bodies: dict[str, str]
    safe: set[str]
    kinds: dict[str, str]
    ambiguous: bool

    def changed(self, prior):
        old = prior.get("fn_bodies")
        if (self.ambiguous or prior.get("fn_granular") is False or prior.get("mod_interface") != self.interface
                or not isinstance(old, dict) or not old or old.keys() - self.bodies.keys()):
            return set()
        dirty = {key for key, digest in self.bodies.items() if old.get(key) != digest}
        return dirty if dirty <= self.safe else set()


def item_digest(value) -> str:
    return sha(json.dumps(value, separators=(",", ":")).encode())


def ident_tokens(tokens: list[str]) -> frozenset[str]:
    return frozenset(tok for tok in tokens if IDENT_WORD.fullmatch(tok) and tok not in RUST_KEYWORDS)


def _use_bound_names(tokens: list[str]) -> frozenset[str]:
    if not tokens or "*" in tokens:
        return frozenset()
    bound: set[str] = set()
    n = len(tokens)
    for i, tok in enumerate(tokens):
        if tok == "as" and i + 1 < n and IDENT_WORD.fullmatch(tokens[i + 1]):
            if tokens[i + 1] != "_":
                bound.add(tokens[i + 1])
            continue
        if IDENT_WORD.fullmatch(tok) and tok not in ("as", "crate", "super"):
            if i > 0 and tokens[i - 1] == "as":
                continue
            nxt = tokens[i + 1] if i + 1 < n else ""
            if nxt in ("", ",", "}"):
                if tok == "self":
                    # `foo::{self}` binds `foo`.
                    j = i - 1
                    while j >= 0 and tokens[j] in ("{", ",", " "):
                        j -= 1
                    if j >= 2 and tokens[j - 1:j + 1] == [":", ":"] and IDENT_WORD.fullmatch(tokens[j - 2]):
                        bound.add(tokens[j - 2])
                elif tok != "_":
                    bound.add(tok)
    return frozenset(bound)


def _enum_variant_names(tokens: list[str], pairs: dict[int, int], brace: int) -> frozenset[str]:
    variants: set[str] = set()
    stop = pairs[brace]
    i = brace + 1
    while i < stop:
        while i < stop and tokens[i:i + 2] == ["#", "["] and (i + 1) in pairs:
            i = pairs[i + 1] + 1
        if i < stop and IDENT_WORD.fullmatch(tokens[i]):
            variants.add(tokens[i])
            i += 1
        while i < stop and tokens[i] != ",":
            i = pairs[i] + 1 if i in pairs and tokens[i] in CLOSE else i + 1
        if i < stop and tokens[i] == ",":
            i += 1
    return frozenset(variants)


def _partition_dep_items(tokens: list[str], pairs: dict[int, int], start: int, stop: int, prefix: str,
                         ambient: list[tuple[str, list[str]]],
                         named: list[tuple[str, frozenset[str], list[str]]],
                         amb_counter: Counter, named_counter: Counter) -> None:
    def add_ambient(item_toks: list[str]) -> None:
        idx = amb_counter[prefix]
        amb_counter[prefix] += 1
        ambient.append((f"{prefix}ambient#{idx}", item_toks))

    def add_named(base_key: str, syms: frozenset[str], item_toks: list[str]) -> None:
        c = named_counter[base_key]
        named_counter[base_key] += 1
        named.append((base_key if c == 0 else f"{base_key}#{c}", syms, item_toks))

    i = start
    while i < stop:
        if tokens[i:i + 3] == ["#", "!", "["] and (i + 2) in pairs:
            end = pairs[i + 2] + 1
            add_ambient(tokens[i:end])
            i = end
            continue
        item_start = i
        attr_words: set[str] = set()
        while i < stop and tokens[i:i + 2] == ["#", "["] and (i + 1) in pairs:
            end = pairs[i + 1] + 1
            attr_words.update(tokens[i + 2:end - 1])
            i = end
        if i >= stop:
            add_ambient(tokens[item_start:stop])
            break
        if (tokens[i] in ("verus", "verus_") and i + 2 < stop and tokens[i + 1] == "!"
                and tokens[i + 2] in CLOSE and (i + 2) in pairs):
            if item_start < i:
                add_ambient(tokens[item_start:i])
            _partition_dep_items(tokens, pairs, i + 3, pairs[i + 2], prefix, ambient, named, amb_counter, named_counter)
            i = pairs[i + 2] + 1
            continue
        if (tokens[i] == "macro_rules" and i + 3 < stop and tokens[i + 1] == "!"
                and tokens[i + 3] in CLOSE and (i + 3) in pairs):
            end = pairs[i + 3] + 1
            if end < stop and tokens[end] == ";":
                end += 1
            add_ambient(tokens[item_start:end])
            i = end
            continue
        qualifiers: set[str] = set()
        k = i
        while k < stop:
            tok = tokens[k]
            if tok == "pub":
                qualifiers.add("pub")
                k += 1
                if k < stop and tokens[k] == "(" and k in pairs:
                    k = pairs[k] + 1
            elif tok in ("async", "unsafe", "default", "auto", "open", "closed", "spec", "proof",
                         "exec", "broadcast", "uninterp", "tracked", "ghost", "axiom", "safe"):
                qualifiers.add(tok)
                k += 1
            elif tok == "extern":
                qualifiers.add("extern")
                k += 1
                if k < stop and tokens[k].startswith('"'):
                    k += 1
            elif tok == "const":
                if k + 1 < stop and tokens[k + 1] in ("fn", "unsafe", "extern", "async"):
                    qualifiers.add("const")
                    k += 1
                else:
                    break
            else:
                break
        if k >= stop:
            add_ambient(tokens[item_start:stop])
            break
        kw = tokens[k]
        force_ambient = bool(
            ("broadcast" in qualifiers)
            or ("axiom" in qualifiers)
            or (attr_words & {"broadcast", "broadcast_forall", "macro_export",
                              "proc_macro", "proc_macro_derive", "proc_macro_attribute", "global_allocator"})
        )
        if kw == "mod" and k + 1 < stop and IDENT_WORD.fullmatch(tokens[k + 1]):
            mod_name = tokens[k + 1]
            m = k + 2
            if m < stop and tokens[m] == "{" and m in pairs:
                if item_start < k:
                    add_ambient(tokens[item_start:k] + ["mod", mod_name])
                _partition_dep_items(tokens, pairs, m + 1, pairs[m], f"{prefix}{mod_name}::",
                                     ambient, named, amb_counter, named_counter)
                i = pairs[m] + 1
                continue
            while m < stop and tokens[m] != ";":
                m = pairs[m] + 1 if m in pairs and tokens[m] in CLOSE else m + 1
            end = min(stop, m + 1)
            add_ambient(tokens[item_start:end])
            i = max(end, i + 1)
            continue
        if kw == "use":
            m = k + 1
            while m < stop and tokens[m] != ";":
                m = pairs[m] + 1 if m in pairs and tokens[m] in CLOSE else m + 1
            end = min(stop, m + 1)
            if "pub" in qualifiers or force_ambient:
                add_ambient(tokens[item_start:end])
            else:
                bound = _use_bound_names(tokens[k + 1:m])
                if not bound:
                    add_ambient(tokens[item_start:end])
                else:
                    add_named(f"{prefix}use:{','.join(sorted(bound))}", bound, tokens[item_start:end])
            i = max(end, i + 1)
            continue
        if kw == "fn" and k + 1 < stop and IDENT_WORD.fullmatch(tokens[k + 1]):
            fn_name = tokens[k + 1]
            opening = body_start(tokens, pairs, k)
            if opening is not None and opening < stop and opening in pairs:
                end = pairs[opening] + 1
            else:
                m = k + 2
                while m < stop and tokens[m] != ";":
                    m = pairs[m] + 1 if m in pairs and tokens[m] in CLOSE else m + 1
                end = min(stop, m + 1)
            if force_ambient:
                add_ambient(tokens[item_start:end])
            else:
                add_named(f"{prefix}fn:{fn_name}", frozenset({fn_name}), tokens[item_start:end])
            i = max(end, i + 1)
            continue
        if kw in ("struct", "enum", "union", "type", "const", "static") and k + 1 < stop and IDENT_WORD.fullmatch(tokens[k + 1]):
            name = tokens[k + 1]
            brace_idx = None
            m = k + 2
            end = stop
            while m < stop:
                if tokens[m] == ";":
                    end = m + 1
                    break
                if tokens[m] == "{" and m in pairs and kw in ("struct", "enum", "union"):
                    brace_idx = m
                    end = pairs[m] + 1
                    break
                m = pairs[m] + 1 if m in pairs and tokens[m] in CLOSE else m + 1
            syms = {name}
            if kw == "enum" and brace_idx is not None:
                syms |= _enum_variant_names(tokens, pairs, brace_idx)
            if force_ambient:
                add_ambient(tokens[item_start:end])
            else:
                add_named(f"{prefix}{kw}:{name}", frozenset(syms), tokens[item_start:end])
            i = max(end, i + 1)
            continue
        if kw in ("trait", "impl"):
            m = k + 1
            end = stop
            while m < stop:
                if tokens[m] == ";":
                    end = m + 1
                    break
                if tokens[m] == "{" and m in pairs:
                    end = pairs[m] + 1
                    break
                m = pairs[m] + 1 if m in pairs and tokens[m] in CLOSE else m + 1
            add_ambient(tokens[item_start:end])
            i = max(end, i + 1)
            continue
        if kw == "{" and k in pairs:
            end = pairs[k] + 1
            add_ambient(tokens[item_start:end])
            i = max(end, i + 1)
            continue
        # Macro invocation or other unrecognized top-level item -> ambient
        m = k
        end = stop
        while m < stop:
            if tokens[m] == ";":
                end = m + 1
                break
            if tokens[m] == "!" and m + 1 < stop and tokens[m + 1] in CLOSE and (m + 1) in pairs:
                end = pairs[m + 1] + 1
                if end < stop and tokens[end] == ";":
                    end += 1
                break
            if tokens[m] == "{" and m in pairs:
                end = pairs[m] + 1
                break
            m = pairs[m] + 1 if m in pairs and tokens[m] in CLOSE else m + 1
        add_ambient(tokens[item_start:end])
        i = max(end, i + 1)


def dep_file_items(tokens: list[str]) -> tuple[list[tuple[str, list[str]]], list[tuple[str, frozenset[str], list[str]]]]:
    """Partition dependency file interface tokens into ambient items and standalone named items."""
    pairs = brackets(tokens)
    if not pairs and any(tok in CLOSE or tok in CLOSE.values() for tok in tokens):
        return [("ambient#raw", tokens)], []
    ambient: list[tuple[str, list[str]]] = []
    named: list[tuple[str, frozenset[str], list[str]]] = []
    _partition_dep_items(tokens, pairs, 0, len(tokens), "", ambient, named, Counter(), Counter())
    return ambient, named


def _parsed_dep_v6(root: Path, dep: str, cache: dict):
    key = ("v6_dep", dep)
    if key in cache:
        return cache[key]
    ambient_entries: list[tuple[str, str, str, frozenset[str]]] = []
    named_entries: list[tuple[str, str, frozenset[str], str, frozenset[str]]] = []
    by_sym: dict[str, list[int]] = defaultdict(list)
    for file in visible_files(root, dep):
        path = root / file
        if path.name == "Cargo.toml" or (path.name == "build.rs" and (path.parent / "Cargo.toml").is_file()):
            raw = sha(path.read_bytes().replace(b"\r\n", b"\n"))
            ambient_entries.append((file, "manifest", raw, frozenset()))
            continue
        live = live_tokens(path.read_bytes().decode(), schema=6)
        dep_toks = interface_tokens(live, dependency=True)
        amb, nam = dep_file_items(dep_toks)
        for item_key, toks in amb:
            ambient_entries.append((file, item_key, sha("\x1f".join(toks).encode()), ident_tokens(toks)))
        for item_key, syms, toks in nam:
            idx = len(named_entries)
            named_entries.append((file, item_key, syms, sha("\x1f".join(toks).encode()), ident_tokens(toks)))
            for sym in syms:
                by_sym[sym].append(idx)
    parsed = (ambient_entries, named_entries, by_sym)
    cache[key] = parsed
    return parsed


def referenced_dep_digests(root: Path, own_tokens: dict[Path, list[str]], dep_list: list[str],
                           cache: dict) -> tuple[list, dict[str, list[str]]]:
    """Schema v6 dependency digests: hash ambient items plus only transitively referenced named items."""
    needed: set[str] = set()
    for toks in own_tokens.values():
        needed.update(ident_tokens(toks))
    dep_parsed = {dep: _parsed_dep_v6(root, dep, cache) for dep in dep_list}
    for ambient_entries, _, _ in dep_parsed.values():
        for _, _, _, idents in ambient_entries:
            needed.update(idents)
    included: dict[str, set[int]] = {dep: set() for dep in dep_list}
    frontier = set(needed)
    while frontier:
        next_frontier: set[str] = set()
        for dep in dep_list:
            _, named_entries, by_sym = dep_parsed[dep]
            dep_inc = included[dep]
            for ident in frontier:
                for idx in by_sym.get(ident, ()):
                    if idx not in dep_inc:
                        dep_inc.add(idx)
                        new_idents = named_entries[idx][4] - needed
                        if new_idents:
                            needed.update(new_idents)
                            next_frontier.update(new_idents)
        frontier = next_frontier
    deps_hash_input = []
    used_deps: dict[str, list[str]] = {}
    for dep in dep_list:
        ambient_entries, named_entries, _ = dep_parsed[dep]
        items = [(file, item_key, item_sha) for file, item_key, item_sha, _ in ambient_entries]
        syms_used: set[str] = set()
        for idx in sorted(included[dep]):
            file, item_key, syms, item_sha, _ = named_entries[idx]
            items.append((file, item_key, item_sha))
            syms_used.update(syms)
        items.sort()
        deps_hash_input.append([dep, compact(items)])
        if syms_used:
            used_deps[dep] = sorted(syms_used)
    return deps_hash_input, used_deps


_ALPHA_EXCLUDED = frozenset({
    "self", "Self", "_",
    "bool", "char", "str",
    "u8", "u16", "u32", "u64", "u128", "usize",
    "i8", "i16", "i32", "i64", "i128", "isize",
    "f32", "f64", "int", "nat",
}) | RUST_KEYWORDS

_FN_LEADING_QUALIFIERS = frozenset({
    "async", "unsafe", "const", "default", "open", "closed", "spec", "proof",
    "exec", "broadcast", "uninterp", "tracked", "ghost", "axiom", "safe",
})


def _is_bindable_local(tok: str) -> bool:
    return bool(IDENT_WORD.fullmatch(tok)) and tok not in _ALPHA_EXCLUDED and not tok[0].isupper()


def _skip_generics(tokens: list[str], pairs: dict[int, int], idx: int) -> int:
    if idx >= len(tokens) or tokens[idx] != "<":
        return idx
    depth = 0
    i = idx
    while i < len(tokens):
        tok = tokens[i]
        if tok in ("(", "[", "{") and i in pairs:
            i = pairs[i] + 1
            continue
        if tok == "<":
            depth += 1
        elif tok == ">":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return idx


def alpha_normalize_fn_tokens(tokens: list[str]) -> list[str]:
    """Schema v7 alpha-normalization of parameter and simple local variable names -> $v0, $v1, ..."""
    n = len(tokens)
    if n < 4 or "fn" not in tokens:
        return list(tokens)
    pairs = brackets(tokens)
    if not pairs:
        return list(tokens)

    i = 0
    while i < n:
        if tokens[i:i + 2] == ["#", "["] and (i + 1) in pairs:
            i = pairs[i + 1] + 1
        elif tokens[i] == "pub":
            i += 1
            if i < n and tokens[i] == "(" and i in pairs:
                i = pairs[i] + 1
        elif tokens[i] == "extern":
            i += 1
            if i < n and tokens[i].startswith('"'):
                i += 1
        elif tokens[i] in _FN_LEADING_QUALIFIERS:
            i += 1
        else:
            break
    if i >= n or tokens[i] != "fn" or i + 1 >= n or not IDENT_WORD.fullmatch(tokens[i + 1]):
        return list(tokens)

    fn_idx = i
    fn_name = tokens[fn_idx + 1]
    j = _skip_generics(tokens, pairs, fn_idx + 2)
    if j >= n or tokens[j] != "(" or j not in pairs:
        return list(tokens)
    param_open, param_close = j, pairs[j]
    body_open = body_start(tokens, pairs, fn_idx)
    body_close = pairs[body_open] if body_open is not None and body_open in pairs else None

    bound_order: list[str] = []
    seen_bound: set[str] = set()
    param_ident_positions: set[int] = set()

    def record_binding(name: str) -> None:
        if name not in seen_bound:
            seen_bound.add(name)
            bound_order.append(name)

    seg_start = param_open + 1
    p = seg_start
    while p <= param_close:
        if p == param_close or tokens[p] == ",":
            k = seg_start
            while k < p and tokens[k:k + 2] == ["#", "["] and (k + 1) in pairs:
                k = pairs[k + 1] + 1
            while k < p and tokens[k] in ("mut", "ref", "ghost", "tracked"):
                k += 1
            if (k + 1 < p and _is_bindable_local(tokens[k]) and tokens[k] != fn_name
                    and tokens[k + 1] == ":" and tokens[k + 1:k + 3] != [":", ":"]):
                record_binding(tokens[k])
                param_ident_positions.add(k)
            seg_start = p + 1
            p += 1
        elif tokens[p] in CLOSE and p in pairs:
            p = pairs[p] + 1
        else:
            p += 1

    if body_open is not None and body_close is not None:
        k = body_open + 1
        while k < body_close:
            tok = tokens[k]
            if tok == "let":
                m = k + 1
                while m < body_close and tokens[m] in ("mut", "ghost", "tracked", "ref"):
                    m += 1
                if (m < body_close and _is_bindable_local(tokens[m]) and tokens[m] != fn_name
                        and m + 1 < body_close and tokens[m + 1] in ("=", ":", ";")):
                    record_binding(tokens[m])
            elif tok == "for":
                if (k + 2 < body_close and tokens[k + 2] == "in"
                        and _is_bindable_local(tokens[k + 1]) and tokens[k + 1] != fn_name):
                    record_binding(tokens[k + 1])
            k += 1

    if not bound_order:
        return list(tokens)

    colliding: set[str] = {fn_name}
    for k, tok in enumerate(tokens):
        if not IDENT_WORD.fullmatch(tok):
            continue
        if k >= 2 and tokens[k - 2:k] == [":", ":"]:
            colliding.add(tok)
        elif k >= 1 and tokens[k - 1] == "." and not (k >= 2 and tokens[k - 2] == "."):
            colliding.add(tok)

    if body_open is not None and body_close is not None:
        bstack = ["{"]
        for k in range(body_open + 1, body_close):
            tok = tokens[k]
            if tok in CLOSE:
                bstack.append(tok)
            elif tok in (")", "]", "}"):
                if bstack:
                    bstack.pop()
            elif (bstack and bstack[-1] == "{" and IDENT_WORD.fullmatch(tok)
                    and k + 1 < body_close and tokens[k + 1] == ":"
                    and tokens[k + 1:k + 3] != [":", ":"]
                    and tokens[k - 1] in ("{", ",")):
                colliding.add(tok)

    mapping: dict[str, str] = {}
    for name in bound_order:
        if name not in colliding:
            mapping[name] = f"$v{len(mapping)}"
    if not mapping:
        return list(tokens)

    out = list(tokens)

    def can_replace(idx: int) -> bool:
        tok = tokens[idx]
        if tok not in mapping:
            return False
        if idx > 0 and tokens[idx - 1] == "." and not (idx >= 2 and tokens[idx - 2] == "."):
            return False
        if idx >= 2 and tokens[idx - 2:idx] == [":", ":"]:
            return False
        if idx + 2 < n and tokens[idx + 1:idx + 3] == [":", ":"]:
            return False
        if idx + 1 < n and tokens[idx + 1] in ("(", "!"):
            return False
        if (body_open is not None and body_close is not None and body_open < idx < body_close
                and idx + 1 < body_close and tokens[idx + 1] == ":"
                and tokens[idx + 1:idx + 3] != [":", ":"]
                and tokens[idx - 1] in ("{", ",")):
            return False
        return True

    for idx in param_ident_positions:
        if tokens[idx] in mapping:
            out[idx] = mapping[tokens[idx]]

    a = 0
    while a < fn_idx:
        if tokens[a] == "verus_spec" and a + 1 < fn_idx and tokens[a + 1] == "(" and (a + 1) in pairs:
            end_spec = pairs[a + 1]
            for s in range(a + 2, end_spec):
                if can_replace(s):
                    out[s] = mapping[tokens[s]]
            a = end_spec + 1
            continue
        a += 1

    for idx in range(param_close + 1, n):
        if can_replace(idx):
            out[idx] = mapping[tokens[idx]]
    return out


def _has_dropped_cfg_attr(tokens: list[str], pairs: dict[int, int]) -> bool:
    i = 0
    while i < len(tokens) and tokens[i:i + 2] == ["#", "["] and (i + 1) in pairs:
        end = pairs[i + 1] + 1
        attr = tokens[i:end]
        if attr == TEST or attr == NOT_VERUS_CFG:
            return True
        i = end
    return False


def _alpha_normalize_ambient_item(tokens: list[str]) -> list[str]:
    if "fn" not in tokens:
        return list(tokens)
    pairs = brackets(tokens)
    if not pairs:
        return list(tokens)
    i = 0
    while i < len(tokens):
        if tokens[i:i + 2] == ["#", "["] and (i + 1) in pairs:
            i = pairs[i + 1] + 1
        elif tokens[i] == "pub":
            i += 1
            if i < len(tokens) and tokens[i] == "(" and i in pairs:
                i = pairs[i] + 1
        elif tokens[i] == "extern":
            i += 1
            if i < len(tokens) and tokens[i].startswith('"'):
                i += 1
        elif tokens[i] in _FN_LEADING_QUALIFIERS:
            i += 1
        else:
            break
    if i < len(tokens) and tokens[i] == "fn":
        return alpha_normalize_fn_tokens(tokens)
    if i < len(tokens) and tokens[i] == "impl":
        m = i + 1
        while m < len(tokens) and tokens[m] not in ("{", ";"):
            m = pairs[m] + 1 if tokens[m] in ("(", "[") and m in pairs else m + 1
        if m < len(tokens) and tokens[m] == "{" and m in pairs:
            close_brace = pairs[m]
            out = list(tokens[:m + 1])
            k = m + 1
            while k < close_brace:
                item_start = k
                while k < close_brace and tokens[k:k + 2] == ["#", "["] and (k + 1) in pairs:
                    k = pairs[k + 1] + 1
                q = k
                while q < close_brace:
                    if tokens[q] == "pub":
                        q += 1
                        if q < close_brace and tokens[q] == "(" and q in pairs:
                            q = pairs[q] + 1
                    elif tokens[q] == "extern":
                        q += 1
                        if q < close_brace and tokens[q].startswith('"'):
                            q += 1
                    elif tokens[q] in _FN_LEADING_QUALIFIERS:
                        q += 1
                    else:
                        break
                if q < close_brace and tokens[q] == "fn":
                    body = body_start(tokens, pairs, q)
                    if body is not None and body < close_brace and body in pairs:
                        end = pairs[body] + 1
                    else:
                        end = q + 1
                        while end < close_brace and tokens[end] != ";":
                            end = pairs[end] + 1 if tokens[end] in CLOSE and end in pairs else end + 1
                        end = min(close_brace, end + 1)
                    out.extend(alpha_normalize_fn_tokens(tokens[item_start:end]))
                    k = max(end, k + 1)
                else:
                    step = pairs[k] + 1 if k < close_brace and tokens[k] in CLOSE and k in pairs else k + 1
                    out.extend(tokens[item_start:min(step, close_brace)])
                    k = max(step, k + 1)
            out.extend(tokens[close_brace:])
            return out
    return list(tokens)


def canonical_module_items_v7(tokens: list[str]) -> list[tuple[str, str, str]]:
    """Partition v5/v7 tokens into canonical sorted (item_kind, item_name, item_sha256) tuples."""
    cleaned = strip_non_verus_cfg_items(tokens)
    ambient, named = dep_file_items(cleaned)
    items: list[tuple[str, str, str]] = []
    for item_key, item_toks in ambient:
        item_pairs = brackets(item_toks)
        if item_pairs and _has_dropped_cfg_attr(item_toks, item_pairs):
            continue
        prefix, _, _ = item_key.rpartition("ambient#")
        norm_toks = _alpha_normalize_ambient_item(item_toks)
        items.append((f"{prefix}ambient", "", sha("\x1f".join(norm_toks).encode())))
    for item_key, _syms, item_toks in named:
        item_pairs = brackets(item_toks)
        if item_pairs and _has_dropped_cfg_attr(item_toks, item_pairs):
            continue
        item_kind, _, name_part = item_key.rpartition(":")
        item_name = re.sub(r"#\d+$", "", name_part)
        if item_kind == "fn" or item_kind.endswith("::fn"):
            norm_toks = alpha_normalize_fn_tokens(item_toks)
        else:
            norm_toks = item_toks
        items.append((item_kind, item_name, sha("\x1f".join(norm_toks).encode())))
    items.sort()
    return items


def canonical_module_body_digest_v7(tokens_or_files) -> str:
    """Schema v7 canonical module body digest: compact([7, sorted_item_shas])."""
    if isinstance(tokens_or_files, list) and (not tokens_or_files or isinstance(tokens_or_files[0], str)):
        items = canonical_module_items_v7(tokens_or_files)
    else:
        items = []
        for file_tokens in tokens_or_files:
            items.extend(canonical_module_items_v7(file_tokens))
        items.sort()
    return compact([7, [item_sha for _, _, item_sha in items]])


def canonical_interface_digest_v7(tokens: list[str]) -> str:
    """Schema v7 canonical own-file interface digest."""
    return canonical_module_body_digest_v7(interface_tokens(tokens))


def index_module(mod: str, files: dict[str, list[str]], *, schema=None) -> ModuleIndex:
    if schema is None:
        schema = write_schema()
    version = 7 if schema >= 7 else (5 if schema >= 5 else max(4, schema))
    interfaces, bodies, safe, kinds, counts = [], {}, set(), {}, Counter()
    for file, tokens in sorted(files.items()):
        pairs = brackets(tokens)
        kept, start = [], 0
        if pairs:
            for owner, fn, opening in function_items(tokens, pairs, 0, len(tokens)):
                name = tokens[fn + 1]
                modes, attrs = function_modes(tokens, pairs, fn)
                if "const" in modes:
                    continue
                counts[name] += 1
                key = "::".join(filter(None, (file, owner, name)))
                if "spec" in modes or attrs & {"spec", "open", "closed"}:
                    kind = "spec"
                elif "broadcast" in modes or attrs & {"broadcast", "broadcast_forall"}:
                    kind = "broadcast_proof"
                elif "proof" in modes | attrs:
                    kind = "proof"
                else:
                    kind = "exec"
                kinds[key] = kind
                closing = pairs[opening]
                if schema >= 7:
                    norm_fn = alpha_normalize_fn_tokens(tokens[fn:closing + 1])
                    body = norm_fn[opening - fn:]
                else:
                    body = tokens[opening:closing + 1]
                bodies[key] = item_digest([version, kind, body])
                if modes | attrs <= {"proof"}:
                    safe.add(key)
                    kept.extend(tokens[start:opening + 1])
                    start = closing
        iface_toks = kept + tokens[start:]
        iface_sha = canonical_module_body_digest_v7(iface_toks) if schema >= 7 else sha("\x1f".join(iface_toks).encode())
        interfaces.append([file, iface_sha])
    return ModuleIndex(item_digest([version, mod, interfaces]), bodies, safe, kinds, any(n > 1 for n in counts.values()))


def module_index(root: Path, crate: str, mod: str, files: list[str] | None = None, *, schema=None) -> ModuleIndex:
    if schema is None:
        schema = write_schema()
    if files is None:
        ext = external_path_modules(root, crate)
        files = [file for file in visible_files(root, crate)
                 if (file.startswith((Path(crate) / "src").as_posix() + "/") or file in ext)
                 and module_path_of(crate, file, root=root) == mod]
    return index_module(mod, {file: live_tokens((root / file).read_bytes().decode(), schema=schema) for file in files}, schema=schema)


def module_interface_digest(root: Path, crate: str, mod: str, files: list[str] | None = None) -> str:
    return module_index(root, crate, mod, files).interface


def module_fn_bodies(root: Path, crate: str, mod: str, files: list[str] | None = None
                     ) -> tuple[dict[str, str], dict[str, str], bool]:
    index = module_index(root, crate, mod, files)
    return index.bodies, index.kinds, index.ambiguous


def file_digests(file: Path, *, tokens=None, schema=None) -> tuple[str, str, str]:
    """Body, defining crate interface and downstream interface, from one read."""
    if schema is None:
        schema = write_schema()
    data = file.read_bytes().replace(b"\r\n", b"\n")
    if file.name == "Cargo.toml" or (file.name == "build.rs" and (file.parent / "Cargo.toml").is_file()):
        return (sha(data),) * 3
    live = live_tokens(data.decode(), schema=schema)
    if tokens is not None:
        tokens[file] = live
    if schema >= 7:
        body = canonical_module_body_digest_v7(live)
        own = canonical_interface_digest_v7(live)
        dep = sha("\x1f".join(interface_tokens(live, dependency=True)).encode()) if "closed" in live else sha("\x1f".join(interface_tokens(live)).encode())
        return body, own, dep
    own = sha("\x1f".join(interface_tokens(live)).encode())
    dep = sha("\x1f".join(interface_tokens(live, dependency=True)).encode()) if "closed" in live else own
    return sha("\x1f".join(live).encode()), own, dep


def body_digest(file: Path) -> str:
    return file_digests(file)[0]


def interface_digest(file: Path) -> str:
    return file_digests(file)[1]


def dep_interface_digest(file: Path) -> str:
    return file_digests(file)[2]


def external_path_modules(root: Path, crate: str) -> dict[str, str]:
    """External `#[path = "..."] mod <name>;` files loaded from outside `crate/src/`."""
    prefix = "" if crate in ("", ".") else crate + "/"
    src_prefix = prefix + "src/"
    found: dict[str, str] = {}
    for entry_name in ("src/lib.rs", "src/main.rs"):
        entry_rel = prefix + entry_name
        entry_path = root / entry_rel
        if not entry_path.is_file():
            continue
        text = entry_path.read_text(encoding="utf-8")
        if "path" not in text:
            continue
        tokens = live_tokens(text, schema=2)
        pairs = brackets(tokens)
        if not pairs:
            continue
        i, n = 0, len(tokens)
        pending_path: str | None = None
        while i < n:
            tok = tokens[i]
            if tok == "{":
                pending_path = None
                i = pairs[i] + 1
                continue
            if tok == ";" or tok == "}":
                pending_path = None
                i += 1
                continue
            if tok == "#" and i + 1 < n and tokens[i + 1] == "[":
                end = pairs[i + 1]
                attr = tokens[i + 2:end]
                if len(attr) == 3 and attr[0] == "path" and attr[1] == "=" and attr[2].startswith('"') and attr[2].endswith('"'):
                    pending_path = attr[2][1:-1]
                i = end + 1
                continue
            if tok == "mod" and pending_path is not None and i + 2 < n and tokens[i + 2] == ";":
                mod_name = tokens[i + 1]
                resolved = posixpath.normpath(posixpath.join(posixpath.dirname(entry_rel), pending_path))
                if (resolved and not resolved.startswith("..") and not resolved.startswith("/")
                        and not resolved.startswith(src_prefix) and (root / resolved).is_file()):
                    found[resolved] = mod_name
                pending_path = None
                i += 3
                continue
            if tok == "pub":
                if i + 1 < n and tokens[i + 1] == "(":
                    i = pairs[i + 1] + 1
                else:
                    i += 1
                continue
            if tok in ("(", "["):
                pending_path = None
                i = pairs[i] + 1
                continue
            pending_path = None
            i += 1
    return found


def module_path_of(crate: str, file: str, root: Path | None = None) -> str:
    try:
        rel = Path(file).relative_to(Path(crate) / "src").as_posix()
    except ValueError:
        ext = external_path_modules(root or ROOT, crate)
        if file in ext:
            return ext[file]
        raise
    if rel in ("lib.rs", "main.rs"):
        return ""
    return rel.removesuffix(".rs").removesuffix("/mod").replace("/", "::")


def visible_files(root: Path, crate: str) -> list[str]:
    listed = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", crate],
                            cwd=root, capture_output=True, check=True).stdout.decode()
    files = []
    for file in sorted(set(filter(None, listed.split("\0")))):
        rel = Path(file).relative_to(crate).as_posix()
        if rel in ("Cargo.toml", "build.rs") or (rel.startswith("src/") and rel.endswith(".rs")):
            if (root / file).is_file():
                files.append(file)
    ext = external_path_modules(root, crate)
    if ext:
        files = sorted(set(files) | set(ext))
    return files


def dependencies(root: Path, crate: str) -> list[str]:
    root = root.resolve()
    workspace = manifest(root, ".").get("workspace", {}).get("dependencies", {}) if (root / "Cargo.toml").exists() else {}
    seen = {crate}
    pending = [crate]
    while pending:
        folder = pending.pop()
        cargo = manifest(root, folder)
        for group in (cargo, *cargo.get("target", {}).values()):
            for kind in ("dependencies", "build-dependencies"):
                for name, dep in group.get(kind, {}).items():
                    base = root / folder
                    if isinstance(dep, dict) and dep.get("workspace"):
                        dep = workspace.get(name)
                        base = root
                    if not isinstance(dep, dict) or "path" not in dep:
                        continue
                    path = (base / dep["path"]).resolve()
                    if path.is_relative_to(root):
                        child = path.relative_to(root).as_posix()
                        if child not in seen:
                            seen.add(child)
                            pending.append(child)
    return sorted(seen - {crate})


def module_body_digest(root: Path, crate: str, mod: str, files: list[str], *, bodies=None, schema=None,
                       tokens=None) -> str:
    if schema is None:
        schema = write_schema()
    sorted_files = sorted(files)
    if schema >= 7:
        if len(sorted_files) == 1 and bodies is not None:
            return bodies[sorted_files[0]]
        if tokens is not None:
            return canonical_module_body_digest_v7([tokens[root / file] for file in sorted_files])
        return canonical_module_body_digest_v7(
            [live_tokens((root / file).read_bytes().decode(), schema=schema) for file in sorted_files]
        )
    if bodies is None:
        bodies = {file: file_digests(root / file, schema=schema)[0] for file in sorted_files}
    return compact([5 if schema >= 5 else 2, mod, [[file, bodies[file]] for file in sorted_files]])


class Snapshot:
    """One checkout read, sharing file digests across the census's overlapping dependency closures."""

    def __init__(self, root: Path, crate: str, cache=None, *, schema=None):
        if schema is None:
            schema = write_schema()
        self.schema = schema
        cache = {} if cache is None else cache

        tokens = {}
        own = {file: file_digests(root / file, tokens=tokens, schema=schema) for file in visible_files(root, crate)}
        cache[schema, crate] = own
        dep_list = dependencies(root, crate)
        self.used_deps: dict[str, list[str]] = {}
        if schema >= 6:
            deps, self.used_deps = referenced_dep_digests(root, tokens, dep_list, cache)
        else:
            deps = []
            for dep in dep_list:
                if (schema, dep) not in cache:
                    cache[schema, dep] = {file: file_digests(root / file, schema=schema)
                                          for file in visible_files(root, dep)}
                deps.append([dep, [[file, digests[1 if schema == 2 else 2]]
                                   for file, digests in cache[schema, dep].items()]])
        interfaces = [[file, digests[1]] for file, digests in own.items()]
        self.interface = compact([3 if schema == 4 else schema, interfaces, deps, []])
        self.bodies = {file: digests[0] for file, digests in own.items()}
        ext = external_path_modules(root, crate)
        groups = {}
        for file in self.bodies:
            if file.startswith((Path(crate) / "src").as_posix() + "/"):
                groups.setdefault(module_path_of(crate, file, root=root), []).append(file)
            elif file in ext:
                groups.setdefault(ext[file], []).append(file)
        self.indexes = {mod: index_module(mod, {file: tokens[root / file] for file in files}, schema=schema)
                        for mod, files in sorted(groups.items())}
        # Bind all other inputs independently for proof-only edits.
        inputs = [[file, digest] for file, digest in interfaces if root / file not in tokens]
        module_interfaces = [[mod, idx.interface] for mod, idx in self.indexes.items()]
        self.proof_interface = item_digest([schema, inputs, module_interfaces, deps])
        self.modules = {mod: module_body_digest(root, crate, mod, files, bodies=self.bodies, schema=schema, tokens=tokens)
                        for mod, files in sorted(groups.items())}
        src_tag = 7 if schema >= 7 else (5 if schema >= 5 else 2)
        self.source = compact([src_tag, self.interface, list(self.modules.items())])


def crate_interface_digest(root: Path, crate: str) -> str:
    return Snapshot(root, crate).interface


def crate_source_digest(root: Path, crate: str) -> str:
    return Snapshot(root, crate).source


def keyword_line(source, function) -> int:
    """The line of the word `fn`, by which the census knows a function."""
    at = function.first
    while source.word(at) == "#":
        at = source.pairs[at + 1] + 1
    while source.word(at) != "fn":
        at += 1
    return source.line(source.tokens[at].start)


def proof_features(cargo: dict, entry: dict) -> frozenset[str]:
    """Local features enabled by Cargo Verus, including those implied by the requested features."""
    declared = cargo.get("features", {})
    pending = ["verus", *entry.get("features", [])]
    if "default" in declared:
        pending.append("default")
    enabled = set()
    while pending:
        feature = pending.pop()
        if feature in enabled:
            continue
        enabled.add(feature)
        pending.extend(child for child in declared.get(feature, ()) if "/" not in child and not child.startswith("dep:"))
    return frozenset(enabled)


def lines_of(source, places, features: frozenset[str]) -> dict:
    """The line of each function by its key in `mutants.Source`. Functions that share a key, as those of the impls of a
    type for two traits, have none."""
    found = {}
    for function in source.functions(features=features):
        found.setdefault(places(function), []).append(keyword_line(source, function))
    return {name: lines[0] for name, lines in found.items() if name and len(lines) == 1}


def places(root: Path, crate: str, entry: dict, current: Snapshot | None = None) -> dict[str, dict[str, str]]:
    """The file and the line of each required function. One whose name fits several functions of its file has no line, so
    the census keeps it open."""
    cargo = manifest(root, crate)
    package = cargo["package"]["name"].replace("-", "_")
    features = proof_features(cargo, entry)
    whole = in_place_gates.Crate(root, crate, package, entry)
    found: dict[str, dict[str, str]] = {}
    for file in sorted(set(entry["required"].values()) & whole.files.keys()):
        named = lines_of(whole.files[file], lambda function: whole.name(file, *whole.binding(function)), features)
        if current:
            index = current.indexes[module_path_of(crate, file)]
            source = whole.files[file]
            proofs = defaultdict(list)
            for owner, fn, _ in function_items(source.words, source.pairs, 0, len(source.words)):
                leaf = source.word(fn + 1)
                key = "::".join(filter(None, (file, owner, leaf)))
                if index.kinds.get(key) in ("proof", "broadcast_proof"):
                    if name := whole.name(file, owner, leaf):
                        proofs[name].append(source.line(source.tokens[fn].start))
            named.update({name: rows[0] for name, rows in proofs.items() if len(rows) == 1})
        kept = {str(line): name for name, line in sorted(named.items(), key=lambda row: row[1])
                if entry["required"].get(name) == file}
        if kept:
            found[file] = kept
    return found


def locations(functions: dict) -> frozenset[tuple[str, int]]:
    return frozenset((file, int(line)) for file, lines in functions.items() for line in lines)


def matching_interface(current: Snapshot, run: dict) -> bool:
    if run.get("interface") == current.interface:
        return True
    if not run.get("interface") or run.get("proof_interface") != current.proof_interface:
        return False
    return any(index.kinds[key] == "proof" for mod, index in current.indexes.items()
               for key in index.changed(run.get("modules", {}).get(mod, {})))


def dirty_functions(index: ModuleIndex, item: dict) -> list[str] | None:
    """A missing selection requires module evidence."""
    changed = index.changed(item)
    if 0 < len(changed) < len(index.bodies):
        return sorted(changed)
    return None


def function_id(key):
    return key.partition("::")[0], key.rpartition("::")[2]


def declaration_lines(source):
    """Include proof functions, which the mutation engine deliberately excludes."""
    lines = defaultdict(list)
    for i, word in enumerate(source.words):
        if word == "fn":
            lines[source.word(i + 1).removeprefix("r#")].append(source.line(source.tokens[i].start))
    return {name: rows[0] for name, rows in lines.items() if len(rows) == 1}


def recorded(root: Path, path: Path) -> dict[str, tuple[frozenset[tuple[str, int]], int]]:
    """Count current locations, including siblings moved by a body edit."""
    if not path.is_file():
        return {}
    document = json.loads(path.read_text())
    cache = {}
    found = {}
    doc_schema = document.get("schema", 0)
    for crate, run in document.get("crates", {}).items():
        fresh = set()
        modules = run.get("modules")
        crate_schema = run.get("_legacy_schema", doc_schema)
        if crate_schema in (2, 3, 4, 5, 6, 7) and modules and (root / crate / "Cargo.toml").is_file():
            current = Snapshot(root, crate, cache, schema=crate_schema)
            if run.get("interface") == current.interface or (crate_schema >= 4 and matching_interface(current, run)):
                for mod, item in modules.items():
                    if mod not in current.modules:
                        continue
                    if item.get("body") == current.modules[mod]:
                        fresh.update(locations(item["functions"]))
                    elif crate_schema >= 4 and (dirty := dirty_functions(current.indexes[mod], item)):
                        changed = {function_id(key) for key in dirty}
                        for file, lines in item["functions"].items():
                            live = declaration_lines(mutants.Source(file, (root / file).read_text()))
                            for name in lines.values():
                                leaf = name.rpartition("::")[2]
                                if (file, leaf) not in changed and leaf in live:
                                    fresh.add((file, live[leaf]))
        found[crate] = frozenset(fresh), len(locations(run.get("functions", {}))) - len(fresh)
    return found


def records(path: Path) -> dict:
    target_schema = write_schema()
    if path.is_file():
        document = json.loads(path.read_text())
        doc_schema = document.get("schema", 0)
        if doc_schema in SUPPORTED_SCHEMAS:
            crates = document.get("crates", {})
            if doc_schema != target_schema:
                preserved = {}
                for crate, run in crates.items():
                    if isinstance(run, dict):
                        entry = dict(run)
                        entry.setdefault("_legacy_schema", doc_schema)
                        preserved[crate] = entry
                return preserved
            return crates
    return {}


def control_digest(edit: dict) -> str:
    return compact(dict(sorted(edit.items())))


def control_key(edit: dict, current: Snapshot, version: str) -> dict:
    file = edit["file"]
    return {"digest": control_digest(edit), "verus": version, "interface": current.interface,
            "file": file, "body": current.bodies[file]}


def record(root: Path, crate: str, current: Snapshot, version: str, modules: dict, controls: dict,
           path: Path) -> None:
    if Snapshot(root, crate, schema=current.schema).source != current.source:
        raise SystemExit(f"{crate} changed during the run, so nothing is recorded")
    revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, text=True,
                              capture_output=True, check=True).stdout.strip()
    functions = {file: lines for item in modules.values() for file, lines in item["functions"].items()}
    crates = records(path)
    entry_record = {"revision": revision, "verus": version, "source": current.source,
                    "interface": current.interface, "proof_interface": current.proof_interface,
                    "modules": modules, "functions": functions,
                    "controls": controls}
    if current.used_deps:
        entry_record["used_deps"] = current.used_deps
    crates[crate] = entry_record
    document = {
        "$comment": "Written by in_place.py after a run whose report named each of these functions. Never edit it.",
        "schema": current.schema, "crates": dict(sorted(crates.items()))}
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False, encoding="utf-8") as out:
        json.dump(document, out, indent=2, ensure_ascii=False)
        out.write("\n")
    Path(out.name).replace(path)


def focus(module: str) -> tuple[str, ...]:
    return ("--verify-only-module", module) if module else ("--verify-root",)


def proof_home(whole: in_place_gates.Crate, file: str, at: int) -> str:
    inline = [mod for start, end, mod in whole.inline.get(file, ()) if start < at < end]
    return "::".join(filter(None, [whole.module(file), *inline]))


def proof_homes(whole: in_place_gates.Crate, file: str) -> dict[str, str]:
    """Resolve the defining module even for methods named after a type in another file."""
    homes = {}
    for function in whole.files[file].functions():
        name = whole.name(file, *whole.binding(function))
        if name:
            homes[name] = proof_home(whole, file, function.opening)
    return homes


def dirty_modules(required: dict, current: Snapshot, before: dict) -> dict[str, list[str] | None]:
    previous = before.get("modules", {})
    dirty = {}
    for mod, contracts in sorted(required.items()):
        item = previous.get(mod, {})
        named = {name: file for file, lines in item.get("functions", {}).items() for name in lines.values()}
        if contracts != named:
            dirty[mod] = None
        elif item.get("body") != current.modules[mod]:
            dirty[mod] = dirty_functions(current.indexes[mod], item)
    return dirty


def focused_contracts(whole, contracts, selection):
    """Resolve selectors to full report names, including unregistered proof helpers."""
    by_name = defaultdict(list)
    for name, file in contracts.items():
        by_name[file, name.rpartition("::")[2]].append(name)
    selected = {}
    for key in selection:
        file, leaf = function_id(key)
        matches = by_name[file, leaf]
        owner = key.partition("::")[2].rpartition("::")[0]
        name = whole.name(file, owner, leaf)
        if not name or (matches and matches != [name]) or leaf not in declaration_lines(whole.files[file]):
            return None
        selected[name] = file
    return selected


def passing_modules_from_report(report: dict | None, required_by_mod: dict[str, dict[str, str]],
                                output: str = "", library: str = "") -> set[str]:
    """Modules whose required functions all have solver evidence and zero failures in that module."""
    if not isinstance(report, dict):
        return set()
    results = report.get("verification-results")
    if not isinstance(results, dict) or results.get("encountered-vir-error"):
        return set()
    verified_fns: set[str] = set()
    failed_fns: set[str] = set()
    failed_smt_modules: set[str] = set()
    times = report.get("times-ms")
    smt = times.get("smt") if isinstance(times, dict) else None
    smt_modules = smt.get("smt-run-module-times") if isinstance(smt, dict) else None
    if isinstance(smt_modules, list):
        for mod_entry in smt_modules:
            if not isinstance(mod_entry, dict):
                continue
            mod_failed = False
            for row in mod_entry.get("function-breakdown") or []:
                if not isinstance(row, dict) or not isinstance(row.get("function"), str):
                    continue
                owner, sep, leaf = row["function"].rpartition("::")
                names = {row["function"], owner + sep + leaf.removeprefix("_VERUS_VERIFIED_")}
                if row.get("success") is True and row.get("mode:") in ("exec", "proof"):
                    verified_fns.update(names)
                elif row.get("success") is False:
                    failed_fns.update(names)
                    mod_failed = True
            if mod_failed and isinstance(mod_entry.get("module"), str):
                failed_smt_modules.add(mod_entry["module"])
    error_files: set[str] = set()
    for block in re.split(r"(?m)^error(?:\[[^\n]*\])?: ", output)[1:]:
        for match in SPAN_PATH_RE.finditer(block):
            error_files.add(match.group(1).strip())
    other_mods = {m for m in required_by_mod if m}
    passed: set[str] = set()
    for mod, contracts in required_by_mod.items():
        if not contracts:
            continue
        if not (contracts.keys() <= verified_fns):
            continue
        if not contracts.keys().isdisjoint(failed_fns):
            continue
        if mod in failed_smt_modules or (library and f"{library}::{mod}" in failed_smt_modules):
            continue
        if library:
            if mod:
                prefix = f"{library}::{mod}::"
                if any(fn.startswith(prefix) for fn in failed_fns):
                    continue
            else:
                if any(fn.startswith(f"{library}::")
                       and not any(fn.startswith(f"{library}::{other}::") for other in other_mods)
                       for fn in failed_fns):
                    continue
        mod_files = set(contracts.values())
        if any(err_file == mf or err_file.endswith("/" + mf) for err_file in error_files for mf in mod_files):
            continue
        passed.add(mod)
    return passed


def _build_module_records(root: Path, crate: str, entry: dict, current: Snapshot,
                          required: dict[str, dict[str, str]], selected_mods: set[str] | None = None) -> dict:
    modules = {}
    named = places(root, crate, entry, current)
    for mod in sorted(required):
        if selected_mods is not None and mod not in selected_mods:
            continue
        files = set(required[mod].values())
        index = current.indexes[mod]
        modules[mod] = {"body": current.modules[mod], "mod_interface": index.interface,
                        "fn_bodies": index.bodies,
                        "functions": {file: lines for file, lines in named.items() if file in files}}
        if index.ambiguous:
            modules[mod]["fn_granular"] = False
    return modules


def prove(root: Path, crate: str, entry: dict, *, full=False, plan=False, controls=None, path=VERIFIED,
          solver: Solver = Solver(), batch_size=1, adaptive_rlimit: bool | None = None,
          keep_passing_modules: bool = True) -> int:
    current = Snapshot(root, crate)
    before = records(path).get(crate, {})
    required = {}
    for name, file in entry["required"].items():
        required.setdefault(module_path_of(crate, file), {})[name] = file
    version = None if plan else require_one_commit()
    whole_crate = (full or not before.get("modules") or not matching_interface(current, before)
                   or (version is not None and before.get("verus") != version))
    dirty = dict.fromkeys(sorted(required)) if whole_crate else dirty_modules(required, current, before)
    if not dirty:
        print(f"{crate}: all modules fresh (0 dirty)")
    focused = {}
    if dirty and not whole_crate:
        package = manifest(root, crate)["package"]["name"].replace("-", "_")
        whole = in_place_gates.Crate(root, crate, package, entry)
        for mod, selection in dirty.items():
            if selection and (selected := focused_contracts(whole, required[mod], selection)):
                focused[mod] = selected
    if plan:
        for mod in dirty:
            detail = "whole crate" if whole_crate else "whole module"
            if mod in focused:
                detail = "dirty functions: " + ", ".join(name.rpartition("::")[2] for name in focused[mod])
            print(f"{crate}: {mod or '<root>'}: {detail}")
        return 0

    keys = {name: control_key(edit, current, version) for name, edit in entry.get("controls", {}).items()}
    cached = {name: key for name, key in keys.items() if before.get("controls", {}).get(name) == key}
    pending = [name for name in controls or () if name not in cached]
    if not dirty and not pending:
        return 0
    library = manifest(root, crate)["package"]["name"].replace("-", "_")
    use_smt = bool(pending) and smt_controls_enabled(solver.smt_controls)
    with ExitStack() as stack:
        tree = stack.enter_context(verus_workspace.workspace(root, RUST))
        smt_dir: Path | None = None
        verify_solver = solver
        if use_smt:
            smt_dir = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="rtdb-smt-controls-")))
            verify_solver = Solver(solver.spinoff_all, solver.num_threads, solver.smt_controls, str(smt_dir))
            if not dirty:
                whole_crate = True
        if Snapshot(root, crate, schema=current.schema).source != current.source:
            raise SystemExit(f"{crate} changed while copying the workspace")
        if whole_crate:
            try:
                verify(tree, crate, entry, entry["required"], solver=verify_solver, adaptive_rlimit=adaptive_rlimit)
            except _VerifyFailed as failure:
                if keep_passing_modules:
                    passed_mods = passing_modules_from_report(failure.report, required, failure.output, library)
                    if passed_mods:
                        partial = _build_module_records(root, crate, entry, current, required, passed_mods)
                        record(root, crate, current, version, partial, cached, path)
                        print(f"{crate}: checkpointed {len(passed_mods)} passing module(s); "
                              f"{len(required) - len(passed_mods)} module(s) still failing")
                        return 1
                raise
        elif dirty:
            homes = {}
            already_fresh = set(required) - set(dirty)
            newly_passed: set[str] = set()
            first_failure: _VerifyFailed | None = None
            for mod in dirty:
                # The digest uses filesystem paths. Verus follows Rust's #[path] overrides.
                selected = focused.get(mod)
                by_home = {}
                for name, file in (selected or required[mod]).items():
                    if file not in homes:
                        homes[file] = proof_homes(whole, file)
                    home = homes[file].get(name, whole.module(file))
                    flags = focus(home)
                    if selected:
                        flags += ("--verify-function", name.rpartition("::")[2])
                    by_home.setdefault(flags, {})[name] = file
                mod_ok = True
                for flags, contracts in by_home.items():
                    try:
                        verify(tree, crate, entry, contracts, *flags, solver=verify_solver, adaptive_rlimit=adaptive_rlimit)
                    except _VerifyFailed as failure:
                        mod_ok = False
                        if first_failure is None:
                            first_failure = failure
                        if not keep_passing_modules:
                            raise
                        break
                if mod_ok:
                    newly_passed.add(mod)
            if first_failure is not None:
                if keep_passing_modules and newly_passed:
                    keep_mods = already_fresh | newly_passed
                    partial = _build_module_records(root, crate, entry, current, required, keep_mods)
                    record(root, crate, current, version, partial, cached, path)
                    print(f"{crate}: checkpointed {len(keep_mods)} passing module(s); "
                          f"{len(required) - len(keep_mods)} module(s) still failing")
                    return 1
                raise first_failure
        modules = _build_module_records(root, crate, entry, current, required)
        passed = run_controls(tree, crate, entry, pending, solver, batch_size, smt_dir=smt_dir)
        cached.update({name: keys[name] for name in passed})
        record(root, crate, current, version, modules, cached, path)
        return 0 if passed == set(pending) else 1


def hidden_from_areas(root: Path) -> frozenset[tuple[str, int]]:
    """The (file, line) of each contract behind the feature `verus`. An area mounts a file without that feature, so it never
    sees such a contract. The census asks this."""
    listed = subprocess.run(["git", "grep", "-lzF", 'feature = "verus"', "--", "*.rs"], cwd=root, text=True,
                            capture_output=True, check=False).stdout
    found = set()
    for file in filter(None, listed.split("\0")):
        if not (root / file).is_file():
            continue
        source = mutants.Source(file, (root / file).read_text())
        for function in source.functions():
            head = source.render(function.first, function.opening)
            before = [part.rpartition("#")[2] for part in head.split("verus_spec(")[:-1]]
            if before and all(GATED.search(gate) for gate in before):
                found.add((file, keyword_line(source, function)))
    return frozenset(found)


JUDGED_CATEGORIES = frozenset({
    "postcondition not satisfied",
    "assertion failed",
    "loop invariant not satisfied",
    "invariant not satisfied before loop",
    "invariant not satisfied at end of loop body",
})


def judged(output: str, root: Path, function: str, file: str) -> bool:
    """Whether a postcondition, loop invariant or proof assertion of `function` in `file` failed."""
    answer = mutants.answered(output, root)
    for where, line, category, _ in answer.failures:
        if category not in JUDGED_CATEGORIES or where != file:
            continue
        try:
            if rust_function_at(root / where, line) == function.rpartition("::")[2]:
                return True
        except ValueError:
            continue
    return False


@dataclass(frozen=True)
class Control:
    name: str
    function: str
    file: str
    module: str
    unique: bool
    start: int
    end: int
    lines: range | None  # Only independent body edits can share a run.


def control_targets(root, crate, entry, names):
    package = manifest(root, crate)["package"]["name"].replace("-", "_")
    whole = in_place_gates.Crate(root, crate, package, entry)
    counts = Counter()
    definitions = defaultdict(list)
    for file, source in whole.files.items():
        # Include proof functions and methods on other types, even when absent from the registry.
        for at, word in enumerate(source.words):
            if word == "fn":
                counts[proof_home(whole, file, at), source.word(at + 1).removeprefix("r#")] += 1
        for fn in source.functions():
            full = whole.name(file, *whole.binding(fn))
            definitions[file, full].append(fn)

    for name in names:
        edit = entry["controls"][name]
        function = edit["function"]
        file = entry["required"][function]
        matches = definitions[file, function]
        fn = matches[0] if len(matches) == 1 else None
        module = module_path_of(crate, file)
        if whole.homes or file in whole.inline:
            module = proof_home(whole, file, fn.opening) if fn else whole.module(file)
        leaf = function.rpartition("::")[2]
        unique = counts[module, leaf] == 1
        source = whole.files[edit["file"]]
        start = source.text.index(edit["find"])
        end = start + len(edit["find"])
        lines = None
        # A changed contract or const fn can affect another control's caller.
        if fn and edit["file"] == file and "const" not in source.words[fn.first:fn.opening]:
            opening = source.tokens[fn.opening].end
            closing = source.tokens[fn.closing].start
            if opening <= start < closing and (end <= closing or (
                    end == closing + 1 and edit["replace"].endswith("}"))):
                lines = range(source.line(start), source.line(end - 1) + 1)
        yield Control(name, function, file, module, unique, start, end, lines)


def control_batches(targets, size):
    groups = []
    for target in targets:
        if size == 1 or target.lines is None:
            yield [target]
            continue
        for group in groups:
            if all(other.function != target.function and (
                    other.file != target.file or other.lines.stop <= target.lines.start
                    or target.lines.stop <= other.lines.start) for other in group):
                group.append(target)
                if len(group) == size:
                    groups.remove(group)
                    yield group
                break
        else:
            groups.append([target])
    yield from groups


def failed_functions(output: str) -> set[str]:
    report = report_of(output)
    if not report:
        return set()
    results = report["verification-results"]
    if results.get("encountered-vir-error") or results.get("success") is True or not results.get("errors"):
        return set()
    outcomes = defaultdict(list)
    for key in ("times-ms", "smt", "smt-run-module-times"):
        if not isinstance(report, dict):
            return set()
        report = report.get(key)
    if not isinstance(report, list):
        return set()
    for module in report:
        if not isinstance(module, dict) or not isinstance(module.get("function-breakdown"), list):
            return set()
        for row in module["function-breakdown"]:
            if not isinstance(row, dict):
                return set()
            name = row.get("function")
            if isinstance(name, str):
                owner, sep, leaf = name.rpartition("::")
                outcomes[owner + sep + leaf.removeprefix("_VERUS_VERIFIED_")].append(row.get("success"))
    return {name for name, results in outcomes.items() if len(results) == 1 and results[0] is False}


def attempt_controls(root, crate, entry, group, solver):
    edits = defaultdict(list)
    for target in group:
        edit = entry["controls"][target.name]
        edits[root / edit["file"]].append((target.start, target.end, edit["replace"]))
    flags = [flag for module in sorted({target.module for target in group}) for flag in focus(module)]
    single = len(group) == 1
    if single and group[0].unique:
        flags.extend(["--verify-function", group[0].function.rpartition("::")[2]])
    with ExitStack() as restore:
        for path, changes in edits.items():
            original = path.read_bytes()
            text = original.decode().replace("\r\n", "\n").replace("\r", "\n")
            for start, end, replacement in sorted(changes, reverse=True):
                text = text[:start] + replacement + text[end:]
            restore.callback(path.write_bytes, original)
            path.write_text(text)
        options = ("--output-json", "--time-expanded", "--multiple-errors", "5" if single else "100")
        _, output = execute(root, crate, entry, *options, *flags, solver=solver)
        if single and group[0].unique:
            # Generated method names can differ from their source spelling.
            results = mutants.summary(output)
            if (not results and "--verify-function" in output) or (results and (
                    results.get("encountered-vir-error") or results.get("verified") == results.get("errors") == 0)):
                _, output = execute(root, crate, entry, *options, *focus(group[0].module), solver=solver)
        failed = failed_functions(output)
        passed = {target.name for target in group
                  if (single and target.unique or target.function in failed)
                  and judged(output, root, target.function, target.file)}
    return passed, output


def control(root: Path, crate: str, entry: dict, name: str, *, solver: Solver, target=None) -> bool:
    target = target or next(control_targets(root, crate, entry, [name]))
    passed, output = attempt_controls(root, crate, entry, [target], solver)
    if not passed:
        print(f"control {name}: NOT refused as declared")
        print(output, end="")
    return bool(passed)


_SMT_OP_PAIRS = frozenset({
    (">=", ">"), (">", ">="),
    ("<=", "<"), ("<", "<="),
    ("==", "!="), ("!=", "=="),
    ("&&", "||"), ("||", "&&"),
    ("true", "false"), ("false", "true"),
    ("+ 1", "+ 0"), ("+ 0", "+ 1"),
    ("- 1", "+ 0"), ("+ 0", "- 1"),
    ("+1", "+0"), ("+0", "+1"),
    ("-1", "+0"), ("+0", "-1"),
})
_SMT_INT_LITERAL = re.compile(r"^\d+(?:_[iu](?:8|16|32|64|128|size))?$")


def _str_difference(source: str, mutated: str) -> tuple[int, int, str]:
    start = 0
    limit = min(len(source), len(mutated))
    while start < limit and source[start] == mutated[start]:
        start += 1
    end_s, end_m = len(source), len(mutated)
    while end_s > start and end_m > start and source[end_s - 1] == mutated[end_m - 1]:
        end_s -= 1
        end_m -= 1
    return start, end_s, mutated[start:end_m]


def smt_controls_enabled(flag: bool | None = None, env: dict[str, str] | None = None) -> bool:
    if flag is not None:
        return bool(flag)
    setting = (os.environ if env is None else env).get("BIJECTION_VERUS_SMT_CONTROLS")
    if setting in (None, "", "0"):
        return False
    if setting == "1":
        return True
    raise SystemExit("BIJECTION_VERUS_SMT_CONTROLS must be 0 or 1")


def smt_control_tool() -> str | None:
    found = shutil.which("verus-control-smt") or shutil.which(str(Path.home() / ".local/bin/verus-control-smt"))
    return str(Path(found).absolute()) if found else None


def classify_smt_control(control: dict) -> str:
    """Classify a negative control as `smt-eligible` or `requires-verus`."""
    if control.get("also") or control.get("with") or control.get("scope") == "whole_method":
        return "requires-verus"
    find = control.get("find", "")
    replace = control.get("replace", "")
    if not isinstance(find, str) or not isinstance(replace, str) or not find or find == replace:
        return "requires-verus"
    start, end, new_mid = _str_difference(find, replace)
    old_mid = find[start:end]
    if "\n" in old_mid or "\n" in new_mid:
        return "requires-verus"
    s, e = start, end
    while s > 0 and (find[s - 1].isalnum() or find[s - 1] in "_+-=!<>|&"):
        s -= 1
    while e < len(find) and (find[e].isalnum() or find[e] in "_+-=!<>|&"):
        e += 1
    old_tok = find[s:e].strip()
    new_tok = (find[s:start] + new_mid + find[end:e]).strip()
    if (old_tok, new_tok) in _SMT_OP_PAIRS or (old_mid.strip(), new_mid.strip()) in _SMT_OP_PAIRS:
        return "smt-eligible"
    if _SMT_INT_LITERAL.fullmatch(old_tok) and _SMT_INT_LITERAL.fullmatch(new_tok) and old_tok != new_tok:
        return "smt-eligible"
    return "requires-verus"


def dispatch_smt_controls(smt_dir: Path, controls: dict[str, dict], *,
                          tool: str | None = None) -> tuple[set[str], set[str], list[str]]:
    """Run `verus-control-smt` on smt-eligible controls; return (killed, survived, fallback_verus)."""
    eligible: dict[str, dict] = {}
    fallback: list[str] = []
    for name, ctrl in controls.items():
        if classify_smt_control(ctrl) == "smt-eligible":
            eligible[name] = ctrl
        else:
            fallback.append(name)
    if not eligible:
        return set(), set(), sorted(fallback)
    binary = tool or smt_control_tool()
    if not binary or not smt_dir.is_dir():
        return set(), set(), sorted(controls)
    payload = {
        "controls": [
            {
                "control_id": name,
                "file": ctrl["file"],
                "find": ctrl["find"],
                "replace": ctrl["replace"],
                "function": ctrl.get("function") or ctrl.get("declaration") or "",
            }
            for name, ctrl in sorted(eligible.items())
        ]
    }
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as spec_file:
        json.dump(payload, spec_file)
        spec_path = Path(spec_file.name)
    try:
        proc = subprocess.run(
            [binary, "--smt-dir", str(smt_dir), "--controls", str(spec_path), "--json"],
            text=True, capture_output=True, check=False,
        )
    except OSError:
        return set(), set(), sorted(controls)
    finally:
        spec_path.unlink(missing_ok=True)
    if proc.returncode != 0:
        return set(), set(), sorted(controls)
    try:
        report = json.loads(proc.stdout)
    except ValueError:
        return set(), set(), sorted(controls)
    if not isinstance(report, dict):
        return set(), set(), sorted(controls)

    killed: set[str] = set()
    survived: set[str] = set()
    explicit_fallback: set[str] = set()
    if isinstance(report.get("smt_killed"), list):
        killed.update(name for name in report["smt_killed"] if name in eligible)
    if isinstance(report.get("smt_survived"), list):
        survived.update(name for name in report["smt_survived"] if name in eligible)
    if isinstance(report.get("fallback_verus"), list):
        explicit_fallback.update(name for name in report["fallback_verus"] if name in eligible)
    results = report.get("results")
    if isinstance(results, list):
        for row in results:
            if not isinstance(row, dict):
                continue
            cid = row.get("control_id")
            status = row.get("status")
            if cid not in eligible:
                continue
            if status in ("killed", "smt_killed"):
                killed.add(cid)
            elif status in ("survived", "smt_survived"):
                survived.add(cid)
            else:
                explicit_fallback.add(cid)
    elif isinstance(results, dict):
        for cid, status in results.items():
            if cid not in eligible:
                continue
            if status in ("killed", "smt_killed"):
                killed.add(cid)
            elif status in ("survived", "smt_survived"):
                survived.add(cid)
            else:
                explicit_fallback.add(cid)
    unresolved = (set(eligible) - killed - survived) | explicit_fallback
    return killed, survived, sorted(set(fallback) | unresolved)


def run_controls(root, crate, entry, names, solver, batch_size, *, smt_dir: Path | None = None):
    passed = set()
    if not names:
        return passed
    remaining = list(dict.fromkeys(names))
    if smt_dir is not None and smt_controls_enabled(solver.smt_controls):
        selected = {name: entry["controls"][name] for name in remaining}
        killed, survived, fallback = dispatch_smt_controls(smt_dir, selected)
        for name in sorted(killed):
            passed.add(name)
            print(f"control {name}: broke {selected[name]['function']} via verus-control-smt")
        for name in sorted(survived):
            print(f"control {name}: survived SMT negative-control check for {selected[name]['function']}")
        remaining = fallback
    if not remaining:
        return passed
    targets = control_targets(root, crate, entry, remaining)
    for group in control_batches(targets, batch_size):
        if len(group) > 1:
            confirmed, _ = attempt_controls(root, crate, entry, group, solver)
            passed.update(confirmed)
        for target in group:
            if target.name in passed or control(root, crate, entry, target.name, solver=solver, target=target):
                passed.add(target.name)
                print(f"control {target.name}: broke {target.function}, as it must")
    return passed


def check_datum(args, entry: dict) -> int:
    """Focus on the pinned crate in isolation. Never attribute a pass to the RTDB adapter."""
    crate = args.crate
    sources = datum_sources.geometry(ROOT)
    with tempfile.TemporaryDirectory(prefix="rtdb-datum-") as directory:
        tree = Path(directory)
        for path, data in sources.items():
            if path.is_relative_to(crate):
                (tree / path).parent.mkdir(parents=True, exist_ok=True)
                (tree / path).write_bytes(data)
        if found := problems(tree, crate, entry, product=ROOT):
            raise SystemExit("\n".join(found))
        if not args.names and not args.verify and args.controls is None:
            print(f"{crate}: {len(entry['required'])} required functions, {len(entry['controls'])} controls")
            return 0
        require_one_commit()
        workspace = sources[Path("datum/Cargo.toml")].decode()
        workspace = re.sub(r"^members\s*=\s*\[.*?\]", f'members = ["{crate}"]', workspace, count=1, flags=re.M | re.S)
        (tree / "Cargo.toml").write_text(workspace)
        package = tree / crate / "Cargo.toml"
        package.write_text(verus_workspace.with_vstd(package.read_text()))
        lock = tree / "Cargo.lock"
        shutil.copyfile(ROOT / "Cargo.lock", lock)
        product = verus_workspace.packages(lock.read_text())
        verus_workspace.run_cargo(["cargo", f"+{RUST}", "metadata", "--format-version", "1"], cwd=tree,
                                  check=True, stdout=subprocess.DEVNULL)
        local = ("bijection-geometry", manifest(tree, crate)["package"]["version"], "", "")
        for dep in verus_workspace.packages(lock.read_text()) - product:
            name, version, source, _ = dep
            if (dep == local or source == f"git+{verus_workspace.GIT}?rev={verus_workspace.REVISION}#{verus_workspace.REVISION}"
                    or (name, version) in verus_workspace.BROUGHT):
                continue
            raise SystemExit(f"{crate}: unexpected dependency {name} {version} from {source}")
        if args.names or args.no_verify:
            return check_names(tree, crate, entry)
        solver = Solver(args.spinoff_all, args.num_threads)
        verify(tree, crate, entry, entry["required"], solver=solver, adaptive_rlimit=args.adaptive_rlimit)
        selected = args.controls or list(entry.get("controls", {}))
        if args.verify:
            return 0
        passed = run_controls(tree, crate, entry, selected, solver, args.batch_size if args.batch_controls else 1)
        return 0 if passed == set(selected) else 1


def check_names(tree: Path, crate: str, entry: dict) -> int:
    status, output = execute(tree, crate, entry, "--no-verify")
    print(output, end="")
    print("names: " + ("accepted, nothing proved" if status == 0 else "REFUSED; what Verus did not reach is unchecked"))
    return status


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("crate")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--complete", action="store_true")
    mode.add_argument("--names", action="store_true")
    mode.add_argument("--verify", action="store_true")
    mode.add_argument("--controls", nargs="*", metavar="NAME")
    parser.add_argument("--no-verify", action="store_true",
                        help="VIR-only preflight check (passes --no-verify to Verus without writing proof stamps)")
    parser.add_argument("--batch-controls", action="store_true", help="group independent negative controls")
    parser.add_argument("--batch-size", type=int, default=8, metavar="K", help="maximum controls per batch (default 8)")
    mode.add_argument("--dirty-modules", "--plan", dest="plan", action="store_true",
                      help="show source changes without starting Verus or checking its installed version")
    parser.add_argument("--full", action="store_true", help="force a full crate proof")
    parser.add_argument("--spinoff-all", action=argparse.BooleanOptionalAction,
                        help="isolate each function in Z3 (BIJECTION_VERUS_SPINOFF_ALL=0/1, automatic with verus-z3-cache)")
    parser.add_argument("--num-threads", type=int, metavar="N",
                        help="Verus worker count (BIJECTION_VERUS_THREADS, default CPU count capped at 8)")
    parser.add_argument("--adaptive-rlimit", action=argparse.BooleanOptionalAction, default=None,
                        help="retry rlimit-only function failures with stepped --rlimit (default on, BIJECTION_VERUS_ADAPTIVE_RLIMIT=0 to disable)")
    parser.add_argument("--keep-passing-modules", action=argparse.BooleanOptionalAction, default=True,
                        help="persist 100%%-passing modules even when other modules fail (default on)")
    parser.add_argument("--smt-controls", action=argparse.BooleanOptionalAction, default=None,
                        help="dump SMT queries and check smt-eligible controls with verus-control-smt (BIJECTION_VERUS_SMT_CONTROLS=1)")
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be a positive integer")
    if args.batch_controls and args.controls is None:
        parser.error("--batch-controls requires --controls")
    if args.num_threads is not None and args.num_threads < 1:
        parser.error("--num-threads must be a positive integer")
    if args.full:
        if args.names or args.no_verify or args.complete or args.plan:
            parser.error("--full requires proof mode")
        args.verify = args.controls is None
    crates = json.loads(REGISTRY.read_text())["crates"]
    upstream = Path(args.crate) == datum_sources.CRATE
    if upstream:
        if args.complete:
            parser.error("pinned Datum sources are read-only")
        crates[args.crate] = json.loads((ROOT / "verification/rtdb/datum_geometry.json").read_text())
    if args.crate not in crates:
        parser.error(f"{args.crate} is not registered")
    entry = crates[args.crate]
    if unknown := set(args.controls or ()) - entry.get("controls", {}).keys():
        parser.error(f"unknown controls: {sorted(unknown)}")
    if args.controls is not None and not entry.get("controls"):
        raise SystemExit(f"{args.crate} registers no controls")
    if upstream:
        if args.plan:
            print(f"{args.crate}: pinned Datum always requires a full proof")
            return 0
        return check_datum(args, entry)
    if args.plan:
        return prove(ROOT, args.crate, entry, plan=True)
    if args.complete:
        rest = in_place_gates.write(ROOT, args.crate, gaps(ROOT, args.crate, entry))
        print("\n".join([*map(str, rest), f"{args.crate}: " + (f"{len(rest)} left to do by hand" if rest else "complete")]))
        return 1 if rest else 0
    if found := problems(ROOT, args.crate, entry):
        raise SystemExit("\n".join(found))
    if not args.names and not args.no_verify and not args.verify and args.controls is None:
        print(f"{args.crate}: {len(entry['required'])} required functions, {len(entry.get('controls', {}))} controls")
        return 0
    if args.names or args.no_verify:
        require_one_commit()
        with verus_workspace.workspace(ROOT, RUST) as tree:
            return check_names(tree, args.crate, entry)
    selected = None if args.verify else args.controls or list(entry["controls"])
    return prove(ROOT, args.crate, entry, full=args.full, controls=selected,
                 solver=Solver(args.spinoff_all, args.num_threads, args.smt_controls),
                 batch_size=args.batch_size if args.batch_controls else 1,
                 adaptive_rlimit=args.adaptive_rlimit, keep_passing_modules=args.keep_passing_modules)


if __name__ == "__main__":
    raise SystemExit(main())
