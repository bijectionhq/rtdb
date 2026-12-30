"""Run RTDB's local proof studies in disposable copies and retain evidence.

The native worker-stack witness consumes a prebuilt manifest from the artifact
owner. Its fields are revision, target (rtdb-host:statement), case, system and
machine (Python platform names), executable (beside or below the manifest),
and sha256. The executable runs in a disposable directory.
Named Rust cases consume artifacts produced by verification/build_native.py.
Use --native-cargo-case to replay a selected case without starting provers.
"""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import itertools
import json
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from threading import Lock

if sys.version_info < (3, 11):
    raise SystemExit("verification/run.py requires Python 3.11 or newer")

import blame
import control_scope
import mutants
from native_cases import CASES as NATIVE_CASES
from rtdb import datum_sources, macro_sources


ROOT = Path(__file__).resolve().parents[1]
VERUS_TIMEOUT_SECONDS = 120
VERUS_TIMEOUT_STATUS = 124
WORKER_STACK_CASE = "a_thousand_unpushable_conjuncts_plan_and_run_on_a_worker_stack"
WORKER_STACK_TARGET = "rtdb-host:statement"


def replace_once(path, find, replacement):
    source = path.read_text()
    if source.count(find) != 1:
        raise ValueError(f"{path.name}: mutation must identify exactly one occurrence")
    path.write_text(source.replace(find, replacement, 1))


def clone_file(relative, directory):
    destination = directory / relative
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes((ROOT / relative).read_bytes())
    return destination


def run_case(command, directory, evidence, case, env=None):
    return run_case_with_timeout(command, directory, evidence, case, env, 120)


def run_case_with_timeout(command, directory, evidence, case, env, timeout):
    (evidence / f"{case}.command.json").write_text(json.dumps({
        "command": command,
        "directory": str(directory),
        "timeout_seconds": timeout,
    }, indent=2) + "\n")
    try:
        result = subprocess.run(
            command, cwd=directory, text=True, capture_output=True,
            timeout=timeout, env=env,
        )
    except subprocess.TimeoutExpired as error:
        (evidence / f"{case}.stdout").write_bytes(error.stdout or b"")
        (evidence / f"{case}.stderr").write_bytes(error.stderr or b"")
        raise TimeoutError(f"{case} timed out after {error.timeout} seconds") from error
    (evidence / f"{case}.stdout").write_text(result.stdout)
    (evidence / f"{case}.stderr").write_text(result.stderr)
    return result


def rust_function_at(source, line):
    signature = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?(?:(?:const|async|unsafe|broadcast|proof)\s+)*fn (\w+)\s*[<(]")
    # The gate can name the build too, as in `cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(..))`.
    contract = re.compile(r"#\[(?:cfg_attr\((?:verus_keep_ghost|all\(verus_keep_ghost, .*?\)), (?:verus_verify\([^)]*\),\s*)?)?verus_spec\(")
    local_header = re.compile(r"^(?:(?:'\w+:\s*)?(?:for|loop|while)\b|(?:move\s+)?\|)")
    function = None
    contract_indent = None
    for index, text in enumerate(source.read_text().splitlines(), 1):
        stripped = text.lstrip()
        indent = len(text) - len(stripped)
        if contract.match(stripped):
            contract_indent = indent
        match = signature.match(stripped)
        if match:
            function = match[1]
            contract_indent = None
        elif contract_indent == indent and local_header.match(stripped):
            contract_indent = None
        if index >= line and contract_indent is None:
            return function
    raise ValueError(f"No function found at {source}:{line}")


def verus_errors(output, directory):
    diagnostics = set()
    for block in re.split(r"(?=^error: )", output, flags=re.M):
        location = re.match(r"error: (.+)\n\s*--> (.+?):(\d+):\d+", block)
        if location is None:
            continue
        category, file, line = location.groups()
        # The primary span of a refused trait method is the trait's clause. A
        # body in another file is the one secondary span on this diagnostic.
        if category == "postcondition not satisfied":
            block = re.split(r"^(?:warning|note)\b", block, maxsplit=1, flags=re.M)[0]
            bodies = re.findall(r"^\s*::: (.+?):(\d+):\d+", block, re.M)
            if bodies or (file.startswith("std_specs/") and not (directory / file).exists()):
                if len(bodies) != 1 or not re.search(r"at (?:the end of the function body|this exit)$", block, re.M):
                    raise ValueError(f"No unique implementation for {file}:{line}")
                (file, line), = bodies
        source = (directory / file).resolve()
        name = str(source.relative_to(directory.resolve()))
        diagnostics.add((name, rust_function_at(source, int(line)), category))
    # A refusal outside every function has no name.
    return sorted(diagnostics, key=lambda found: (found[0], found[1] or "", found[2]))


def verus_paths(manifest):
    pending = list(manifest.parent.glob("*.rs"))
    paths = set()
    while pending:
        source = pending.pop()
        relative = source.relative_to(ROOT)
        if relative in paths:
            continue
        paths.add(relative)
        text = datum_sources.read_bytes(ROOT, relative).decode()
        for included in re.findall(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]', text):
            pending.append((source.parent / included).resolve())
    return paths


def require_verified_functions(report, required, case):
    modules = report.get("times-ms", {}).get("smt", {}).get("smt-run-module-times", [])
    checked = set()
    for module in modules:
        for function in module["function-breakdown"]:
            mode = function["mode:"]
            if not function["success"] or mode not in {"exec", "proof"}:
                continue
            name = function["function"]
            checked.add(name)
            owner, separator, leaf = name.rpartition("::")
            prefix = "_VERUS_VERIFIED_"
            if mode == "exec" and separator and leaf.startswith(prefix):
                checked.add(owner + separator + leaf.removeprefix(prefix))
    if missing := required.keys() - checked:
        raise ValueError(f"{case}: required functions lack solver evidence: {sorted(missing)}")


def run_verus_in_slot(command):
    with subprocess.Popen(command, start_new_session=True) as process:
        try:
            return process.wait(timeout=VERUS_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            return VERUS_TIMEOUT_STATUS


def explain(args, command, directory, case, *, timed_out=False, function=None):
    """What the case spends Z3 on, from a replay that runs in a build slot when the cases do."""
    program = [sys.executable, str(Path(blame.__file__).resolve()),
               *(f"--log={args.evidence / f'{case}.{stream}'}" for stream in ("stdout", "stderr")),
               *(["--timed-out"] if timed_out else []), *([f"--function={function}"] if function else []),
               "--", *command]
    if slot := getattr(args, "verus_slot", None):
        program = slot(program)
    result = run_case_with_timeout(program, directory, args.evidence, f"{case}-blame",
                                   getattr(args, "verus_env", None), None)
    return "\n" + (result.stdout or f"Z3 blame: replay failed: {result.stderr[-500:]}").rstrip()


def launch_verus(args, command, directory, evidence, case):
    """Run the verifier once, in a build slot when the caller has them. A run over its limit raises TimeoutError."""
    env = getattr(args, "verus_env", None)
    wrap = getattr(args, "verus_command", None)
    if wrap is None:
        return run_case(command, directory, evidence, case, env)
    args.verus_wait()
    output = run_case_with_timeout(wrap(command), directory, evidence, case, env, None)
    if output.returncode == VERUS_TIMEOUT_STATUS:
        raise TimeoutError(f"{case} Verus launcher timed out after {VERUS_TIMEOUT_SECONDS} seconds in a build slot")
    return output


def write_sources(directory, sources):
    for path, data in sources.items():
        target = directory / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)


def survey_mutants(args, scratch, area, config, sources, shipped):
    """Judge the generated mutants of the shipped functions that an area mounts, after its controls ran.

    An area that registers its mutants fails on whatever its registration does not explain.
    """
    case = f"{area.name}-mutants"
    evidence = args.evidence / case
    evidence.mkdir()
    command = [args.verus, "--output-json", "--multiple-errors", "5", *config["flags"], str(area / "proof.rs")]
    runs = itertools.count(1)

    def attempt(changed):
        with tempfile.TemporaryDirectory(prefix=f"{case}-", dir=scratch) as temp:
            directory = Path(temp)
            write_sources(directory, sources | {Path(file): text.encode() for file, text in changed.items()})
            try:
                output = launch_verus(args, command, directory, evidence, f"run-{next(runs)}")
            except TimeoutError:
                return mutants.Attempt(timed_out=True)
            return mutants.answered(f"{output.stdout}\n{output.stderr}", directory)

    def refused(name):
        transcripts = (args.evidence / f"{area.name}-{name}.{stream}" for stream in ("stdout", "stderr"))
        return mutants.answered("\n".join(path.read_text() for path in transcripts), scratch).failures

    report = mutants.survey(
        {str(path): sources[path].decode() for path in shipped}, attempt, config.get("mutants", {}),
        {name: (control["mutate"], refused(name)) for name, control in config["controls"].items()},
    )
    (args.evidence / f"{case}.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"{case}: {mutants.headline(report)}", flush=True)
    for name, mutant in report["subsumed"].items():
        print(f"{case}: control {name} is subsumed by `{mutant}`", flush=True)
    if report["problems"]:
        problems = "\n".join(f"{case}: {problem}" for problem in report["problems"])
        if "mutants" in config:
            raise ValueError(problems)
        print(problems, flush=True)


def logkeeper_sources(config):
    """Only direct modules from the pinned law, contract and proto crates can be mounted."""
    paths = config.get("logkeeper_sources")
    if (not isinstance(paths, list) or not paths
            or any(not isinstance(path, str) or not re.fullmatch(
                r"(?:law|contract|proto)/src/[a-z][a-z0-9_]*\.rs", path) for path in paths)
            or len({Path(path).name for path in paths}) != len(paths)):
        raise ValueError("expected distinct Logkeeper module names under law/src, contract/src or proto/src")
    return paths


def macro_flags(args, config, scratch):
    """The derives that an area expands. Each is built once in a run, with the repository's Rust, which is that of Verus."""
    flags = []
    for path in macro_sources.crates(config):
        crate = path.name
        package = f"rtdb-{crate}"
        library = package.replace("-", "_")
        directory = scratch / "macros" / crate
        built = directory / "library"
        if not built.is_file():
            directory.mkdir(parents=True, exist_ok=True)
            command = ["cargo", "build", "--locked", "--package", package, "--target-dir", str(directory / "target"),
                       "--message-format=json-render-diagnostics"]
            if slot := getattr(args, "verus_slot", None):
                command = slot(command)
            # The build may wait for its turn behind every other Rust build of the machine, so it has no limit.
            output = run_case_with_timeout(command, ROOT, args.evidence, f"macro-{crate}", getattr(args, "verus_env", None), None)
            if output.returncode:
                raise ValueError(f"{package} does not build:\n{output.stderr[-2000:]}")
            messages = [json.loads(line) for line in output.stdout.splitlines() if line.startswith("{")]
            found = [name for message in messages if message.get("reason") == "compiler-artifact"
                     and message["target"]["name"] == library
                     for name in message["filenames"] if Path(name).suffix in {".dylib", ".so"}]
            if len(found) != 1:
                raise ValueError(f"{package} built {found}, not one procedural macro")
            built.write_text(found[0])
        flags += ["--extern", f"{library}={built.read_text()}"]
    return flags


def verify_verus(args, scratch, areas=None, required_functions=None, dependencies=None,
                 case_records=None, jobs=1, on_area_pass=None, keep_going=False):
    """Verify each area's baseline as a whole, and each control in the narrowest scope that can judge it.

    `case_records` holds for each area its record and, for each case, the key of any pass and that of a pass of the
    whole area. With `args.full_controls`, only the whole area judges a control.
    """
    dependencies = dependencies or {}
    profile = getattr(args, "profile", None)
    full_controls = getattr(args, "full_controls", True)
    failed_areas = []
    for manifest in sorted([*(ROOT / "verification/verus").glob("*/area.json"), *dependencies]):
        area = manifest.parent.relative_to(ROOT)
        if areas is not None and area.name not in areas:
            continue
        manifest_bytes = manifest.read_bytes()
        config = json.loads(manifest_bytes)
        harness = area / "proof.rs"
        paths = verus_paths(manifest)
        sources = {path: datum_sources.read_bytes(ROOT, path) for path in sorted(paths)}
        shipped = [path for path in sources if path.suffix == ".rs" and not path.is_relative_to("verification")]
        if manifest in dependencies:
            if list(dependencies[manifest]) != logkeeper_sources(config):
                raise ValueError(f"{area.name}: mounted modules differ from the selected Logkeeper sources")
            if not config.get("required_functions") or not config.get("controls"):
                raise ValueError(f"{area.name}: dependency areas require named functions and controls")
            for source, data in dependencies[manifest].items():
                path = area / Path(source).name
                if path in paths:
                    raise ValueError(f"{area.name}: local source shadows pinned {source}")
                paths.add(path)
                sources[path] = data
                shipped.append(path)
        callers = {path: hashlib.sha256(datum_sources.read_bytes(ROOT, path)).hexdigest()
                   for path in config.get("caller_sources", [])}
        if "baseline" in config["controls"]:
            raise ValueError(f"{area.name}: a control cannot replace the baseline")
        if "mutants" in config["controls"]:
            raise ValueError(f"{area.name}: a control cannot take the name of the generated mutants")
        named = config.get("required_functions", {}) | (required_functions or {}).get(area.name, {})
        if config.get("foreign_contracts"):
            registry = ROOT / "verification/verus/foreign_contracts/leaves.json"
            leaves = json.loads(registry.read_text())
            selected = {name: leaves[name] for name in config["foreign_contracts"]}
            for name, leaf in selected.items():
                if Path(leaf["model"]) not in paths:
                    raise ValueError(f"{area.name}: foreign contract {name} is absent from the harness")
            (args.evidence / f"{area.name}-foreign-contracts.json").write_text(json.dumps(selected, indent=2) + "\n")
        rec_pair = (case_records or {}).get(area.name)
        case_record, case_keys = rec_pair if rec_pair is not None else (None, {})
        if case_record is not None and case_keys and profile is None:
            case_record.load({keys[full_controls] for keys in case_keys.values()})
        harness_lock = Lock()
        harnesses = []
        judged = {}

        def ladder(control):
            """The scopes that can judge a case, the area's own flags last."""
            if control is None or full_controls:
                return [control_scope.CRATE]
            with harness_lock:
                if not harnesses:
                    harnesses.append(control_scope.Harness(
                        str(harness), control_scope.rust_texts(sources), config["flags"]))
            return harnesses[0].scopes(control)

        def run_one_case(cname, control):
            case = f"{area.name}-{cname}"
            ckeys = case_keys.get(cname) if case_record is not None and profile is None else None
            if ckeys is not None and (hit := case_record.get(ckeys[full_controls])) is not None:
                judged[cname] = hit
                print(f"{case}: [CACHE HIT]", flush=True)
                return
            directory = scratch / case
            write_sources(directory, sources)
            if control:
                for mutation in control["mutate"]:
                    replace_once(directory / mutation["file"], mutation["find"], mutation["replace"])
            required = named if control is None else {}
            for rname, file in required.items():
                function = rname.split("::")[-1]
                if Path(file) not in paths or not re.search(rf"\bfn\s+{re.escape(function)}\b", (directory / file).read_text()):
                    raise ValueError(f"{case}: {rname} has no captured owner at {file}")
            timing = ["--time-expanded"] if required else []
            threads = control_scope.shared_threads(jobs, config["flags"]) if control else []
            expected = sorted({
                (item["file"], item["function"], item["category"])
                for item in (control or {}).get("expect", [])
            })
            expected_failed_functions = {(file, function) for file, function, _ in expected}

            def attempt(scope):
                """The verifier's report on one scope. Its transcripts replace those of a scope that was discarded."""
                command = [args.verus, "--output-json", "--multiple-errors", "5", *timing,
                           *scope.flags(config["flags"]), *threads, str(harness)]
                try:
                    output = launch_verus(args, command, directory, args.evidence, case)
                except TimeoutError as error:
                    raise TimeoutError(f"{error}{explain(args, command, directory, case, timed_out=True)}") from error
                if profile is not None:
                    print(f"{case}:{explain(args, command, directory, case, function=profile)}", flush=True)
                report = json.loads(output.stdout)
                result = report["verification-results"]
                observed = verus_errors(output.stderr, directory)
                if (
                    output.returncode != int(control is not None)
                    or result["encountered-vir-error"]
                    or result["errors"] != len(expected_failed_functions)
                    or observed != expected
                ):
                    ran_out = scope is control_scope.CRATE and profile is None and blame.exhausted(output.stderr)
                    raise ValueError(f"{case}: {result}, observed {observed}, expected {expected}"
                                     + (explain(args, command, directory, case) if ran_out else ""))
                return report

            def discarded(scope, error):
                print(f"{case}: {scope} did not judge it, a larger scope will: {' '.join(str(error).split())[:300]}",
                      flush=True)

            scope, report = control_scope.climb(ladder(control), attempt, discarded)
            result = report["verification-results"]
            passed = {"verified": result["verified"], "errors": result["errors"]}
            whole = scope is control_scope.CRATE
            if not whole:
                passed |= {"scope": scope.kind, "selection": list(scope.arguments), "exact": scope.exact}
            judged[cname] = passed
            if required:
                require_verified_functions(report, required, case)
                print(f"{case}: all required functions verified", flush=True)
            elif control is None:
                print(f"{case}: verifier passed, named coverage pending registration", flush=True)
            else:
                print(f"{case}: expected diagnostics matched in {scope}", flush=True)
            if ckeys is not None:
                for ckey in dict.fromkeys(ckeys if whole else ckeys[:1]):
                    case_record.pass_case(ckey, passed)

        try:
            config["flags"] = [*config["flags"], *macro_flags(args, config, scratch)]
            run_one_case("baseline", None)
            if profile is not None:
                continue
            controls_items = list(config["controls"].items())
            if jobs > 1 and len(controls_items) > 1:
                first_error = None
                with ThreadPoolExecutor(max_workers=jobs) as pool:
                    futs = {pool.submit(run_one_case, cname, ctrl): cname for cname, ctrl in controls_items}
                    for fut in as_completed(futs):
                        try:
                            fut.result()
                        except Exception as err:
                            if first_error is None:
                                first_error = err
                if first_error is not None:
                    raise first_error
            else:
                for cname, ctrl in controls_items:
                    run_one_case(cname, ctrl)
            if controls_items:
                kinds = Counter(judged[cname].get("scope", "crate") for cname, _ in controls_items)
                partial = sum(not judged[cname].get("exact", True) for cname, _ in controls_items)
                print(f"{area.name}: controls judged in their function {kinds['function']}, in modules "
                      f"{kinds['modules']}, in the whole area {kinds['crate']}"
                      + (f"; {partial} may also break a module that was left out, which --full-controls would show"
                         if partial else ""), flush=True)
            if "mutants" in config or getattr(args, "mutants", False):
                survey_mutants(args, scratch, area, config, sources, shipped)
            # Only complete suites have an area record. A copied file is not solver coverage.
            (args.evidence / f"{area.name}-inputs.json").write_text(json.dumps({
                "manifest": hashlib.sha256(manifest_bytes).hexdigest(),
                "sources": {str(path): hashlib.sha256(data).hexdigest() for path, data in sources.items()},
                "caller_sources": callers,
                "required_functions": named,
                "controls": sorted(config["controls"]),
                "control_scopes": {
                    cname: {key: passed[key] for key in ("scope", "selection", "exact")}
                    for cname, passed in sorted(judged.items()) if "scope" in passed
                },
            }, indent=2) + "\n")
            if on_area_pass is not None:
                on_area_pass(area.name)
        except Exception as err:
            if keep_going:
                print(f"FAIL {area.name}: {err}", flush=True)
                failed_areas.append(area.name)
            else:
                raise
        finally:
            if case_record is not None:
                case_record.publish()
    if failed_areas:
        raise ValueError(f"FAILED ({len(failed_areas)} areas): {', '.join(failed_areas)}")


def verus_coverage_selftest():
    import unittest
    from types import SimpleNamespace
    from unittest.mock import patch

    class CoverageTests(unittest.TestCase):
        area = Path("verification/verus") / "fixture"

        def verify_area(self, manifest, functions, *, semaphore=False, returncode=0, pinned=None):
            report = {
                "times-ms": {"smt": {"smt-run-module-times": [{"function-breakdown": functions}]}},
                "verification-results": {"encountered-vir-error": False, "errors": 0, "verified": len(functions)},
            }
            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                root = Path(temp)
                area = root / self.area if pinned is None else root / "dependencies/fixture"
                area.mkdir(parents=True)
                (area / "area.json").write_text(json.dumps({"flags": [], "controls": {}, **manifest}))
                (area / "proof.rs").write_text("proof fn required() {}\nproof fn unrelated() {}\n")
                (root / "caller.rs").write_text("fn invoke() {}")
                result = SimpleNamespace(returncode=returncode, stdout=json.dumps(report), stderr="")
                options = SimpleNamespace(verus="verus", evidence=root)
                if semaphore:
                    options.verus_command = lambda command: ["semaphore", *command]
                    options.verus_wait = lambda: None
                with (patch(__name__ + ".ROOT", root),
                      patch(__name__ + ".run_case", return_value=result) as case,
                      patch(__name__ + ".run_case_with_timeout", return_value=result) as queued_case):
                    dependencies = {} if pinned is None else {area / "area.json": pinned}
                    verify_verus(options, root / "scratch", dependencies=dependencies)
                    self.scope = json.loads((root / "fixture-inputs.json").read_text())
                    if semaphore:
                        case.assert_not_called()
                        self.assertIsNone(queued_case.call_args.args[-1])
                        return queued_case.call_args.args[0]
                    return case.call_args.args[0]

        def test_upstream_modules_are_exact_and_cannot_replace_the_harness(self):
            manifest = {
                "logkeeper_sources": ["law/src/lease.rs"],
                "required_functions": {"proof::lease::grant": "dependencies/fixture/lease.rs"},
                "controls": {"missing": {}},
            }
            with self.assertRaisesRegex(ValueError, "mounted modules differ"):
                self.verify_area(manifest, [], pinned={"contract/src/lease.rs": b""})
            with self.assertRaisesRegex(ValueError, "shadows pinned contract/src/proof.rs"):
                self.verify_area({**manifest, "logkeeper_sources": ["contract/src/proof.rs"]},
                                 [], pinned={"contract/src/proof.rs": b""})
            for invalid in [[], ["law/src/../lease.rs"], ["src/lease.rs"], ["law/src/lease.rs", "contract/src/lease.rs"]]:
                with self.assertRaisesRegex(ValueError, "distinct Logkeeper module names"):
                    self.verify_area({**manifest, "logkeeper_sources": invalid}, [], pinned={})
            with self.assertRaisesRegex(ValueError, "required functions lack solver evidence"):
                self.verify_area(manifest, [], pinned={"law/src/lease.rs": b"pub fn grant() {}"})

        def test_the_solver_profiler_reads_traces_and_names_functions(self):
            blame.selftest()

        def test_generated_mutants_are_derived_and_attributed(self):
            import mutants_selftest
            mutants_selftest.run_selftest()

        def test_control_scopes_are_chosen_and_judged(self):
            import control_scope_selftest
            control_scope_selftest.run_selftest()

        def judge_control(self, answer, *, full, stored=(), exhausted=False):
            """Run one body control. `answer(selection)` says whether the verifier refuses the edit in that scope."""
            step = str(self.area / "step.rs")
            control = {"mutate": [{"file": step, "find": "a < 1", "replace": "a < 2"}],
                       "expect": [{"file": step, "function": "step", "category": "postcondition not satisfied"}]}
            stored = dict(stored)
            record = SimpleNamespace(load=lambda wanted: None, get=stored.get, pass_case=stored.__setitem__,
                                     publish=lambda: None)
            selections = []

            def verifier(command, directory, evidence, case, env=None):
                selection = next((flag for flag in ("--verify-function", "--verify-only-module") if flag in command), "")
                refused = "a < 2" in (directory / step).read_text()
                if refused:
                    selections.append(selection)
                    refused = answer(selection)
                results = {"encountered-vir-error": False, "errors": int(refused), "verified": 1}
                shown = f"error: postcondition not satisfied\n  --> {step}:1:1\n" if refused else ""
                return SimpleNamespace(returncode=int(refused), stdout=json.dumps({"verification-results": results}),
                                       stderr=shown + "error: resource limit\n" * exhausted)

            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                root = Path(temp)
                area = root / self.area
                area.mkdir(parents=True)
                (area / "area.json").write_text(json.dumps({"flags": [], "controls": {"edit": control}}))
                (area / "proof.rs").write_text("mod step;\nfn unrelated() {}\n")
                (area / "step.rs").write_text("pub fn step(a: u8) -> bool {\n    a < 1\n}\n")
                options = SimpleNamespace(verus="verus", evidence=root, full_controls=full)
                with (patch(__name__ + ".ROOT", root), patch(__name__ + ".run_case", side_effect=verifier),
                      patch(__name__ + ".explain", return_value="") as explained,
                      patch.object(blame, "exhausted", return_value=exhausted)):
                    try:
                        verify_verus(options, root / "scratch", case_records={
                            "fixture": (record, {"baseline": ("base", "base"), "edit": ("any", "whole")})})
                    finally:
                        self.explanations = explained.call_count
                self.scope = json.loads((root / "fixture-inputs.json").read_text())["control_scopes"]
            return selections, stored

        def test_a_control_is_judged_in_its_function_and_kept_as_such(self):
            selections, stored = self.judge_control(lambda selection: True, full=False)
            self.assertEqual(selections, ["--verify-function"])
            self.assertEqual(stored.keys(), {"base", "any"})
            self.assertEqual(stored["any"]["scope"], "function")
            self.assertEqual(self.scope["edit"]["selection"],
                             ["--verify-only-module", "step", "--verify-function", "*step"])

        def test_a_scope_with_another_answer_is_discarded_without_a_diagnosis(self):
            selections, stored = self.judge_control(lambda selection: not selection, full=False, exhausted=True)
            self.assertEqual(selections, ["--verify-function", "--verify-only-module", ""])
            self.assertEqual(self.explanations, 0)
            # The whole area's pass answers for both kinds of run.
            self.assertEqual(stored.keys(), {"base", "any", "whole"})
            self.assertEqual(self.scope, {})
            with self.assertRaisesRegex(ValueError, "fixture-edit"):
                self.judge_control(lambda selection: False, full=False, exhausted=True)
            self.assertEqual(self.explanations, 1)

        def test_a_scoped_pass_does_not_answer_for_the_whole_area(self):
            _, scoped = self.judge_control(lambda selection: True, full=False)
            self.assertEqual(self.judge_control(lambda selection: True, full=False, stored=scoped)[0], [])
            selections, both = self.judge_control(lambda selection: True, full=True, stored=scoped)
            self.assertEqual(selections, [""])
            self.assertEqual(both.keys(), {"base", "any", "whole"})
            for full in (False, True):
                self.assertEqual(self.judge_control(lambda selection: True, full=full, stored=both)[0], [])

        def test_only_a_control_has_a_key_of_its_own_for_the_whole_area(self):
            sys.path.insert(0, str(ROOT / "verification/rtdb"))
            from run_area import case_keys
            keys = case_keys({"controls": {"edit": {"mutate": []}}})
            self.assertEqual(*keys["baseline"])
            self.assertNotEqual(*keys["edit"])

        def test_a_registered_area_fails_on_what_its_mutants_leave_unexplained(self):
            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                root = Path(temp)
                (root / "scratch").mkdir()
                shipped = Path("rust/step.rs")
                sources = {self.area / "proof.rs": b"mod step;\n", shipped: b"fn step(a: u8) -> bool {\n    a < 1\n}\n"}
                # The verifier accepts every source, the planted `assert(false)` included.
                accepted = json.dumps({"verification-results": {
                    "encountered-error": False, "encountered-vir-error": False, "errors": 0, "verified": 1}})
                result = SimpleNamespace(returncode=0, stdout=accepted, stderr="")

                def judge(name, registered):
                    evidence = root / name
                    evidence.mkdir()
                    options = SimpleNamespace(verus="verus", evidence=evidence)
                    config = {"flags": [], "controls": {}, "mutants": registered}
                    try:
                        with patch(__name__ + ".run_case", return_value=result):
                            survey_mutants(options, root / "scratch", self.area, config, sources, [shipped])
                    finally:
                        report = json.loads((evidence / "fixture-mutants.json").read_text())
                        self.assertEqual(report["unreached"], ["rust/step.rs::step"])

                with self.assertRaisesRegex(ValueError, "rust/step.rs::step is unreached"):
                    judge("unexplained", {})
                judge("explained", {"unreached": {str(shipped): "This area only bounds it."}})

        def test_caller_is_context_only_and_baseline_cannot_be_shadowed(self):
            self.verify_area({"caller_sources": ["caller.rs"]}, [])
            self.assertEqual(self.scope["caller_sources"], {"caller.rs": hashlib.sha256(b"fn invoke() {}").hexdigest()})
            self.assertNotIn("caller.rs", self.scope["sources"])
            self.assertEqual(self.scope["required_functions"], {})
            with self.assertRaisesRegex(ValueError, "replace the baseline"):
                self.verify_area({"controls": {"baseline": {}}}, [])

        def test_a_derive_is_built_once_and_given_to_the_verifier(self):
            config = {"macros": ["codec-derive"]}
            built = json.dumps({"reason": "compiler-artifact", "target": {"name": "rtdb_codec_derive"},
                                "filenames": ["/built/librtdb_codec_derive.so"]})
            result = SimpleNamespace(returncode=0, stdout=f"{built}\n", stderr="")
            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                scratch = Path(temp)
                options = SimpleNamespace(evidence=scratch)
                with patch(__name__ + ".run_case_with_timeout", return_value=result) as build:
                    flags = [macro_flags(options, config, scratch) for _ in range(2)]
                self.assertEqual(flags, [["--extern", "rtdb_codec_derive=/built/librtdb_codec_derive.so"]] * 2)
                build.assert_called_once()
                empty = SimpleNamespace(returncode=0, stdout="", stderr="")
                with patch(__name__ + ".run_case_with_timeout", return_value=empty), \
                        self.assertRaisesRegex(ValueError, "not one procedural macro"):
                    macro_flags(options, config, scratch / "other")

        def test_derive_modules_select_their_areas_and_change_evidence(self):
            sys.path.insert(0, str(ROOT / "verification/rtdb"))
            import run_area
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                area = root / self.area
                area.mkdir(parents=True)
                manifest = area / "area.json"
                manifest.write_text(json.dumps({"macros": ["codec-derive"]}))
                (area / "proof.rs").write_text("fn main() {}")
                crate = root / "rust/crates/codec-derive"
                module = crate / "src/codec/tag.rs"
                module.parent.mkdir(parents=True)
                (crate / "Cargo.toml").write_text('[package]\nname = "rtdb-codec-derive"\n[lib]\nproc-macro = true\n')
                (crate / "src/lib.rs").write_text("mod codec;")
                (crate / "src/codec.rs").write_text("mod tag;")
                module.write_text("const TAG: u8 = 1;")
                key = module.relative_to(root).as_posix()
                with (patch.object(run_area, "ROOT", root), patch.object(run_area.run, "ROOT", root),
                      patch.object(run_area, "FOREIGN", root / "verification/verus/foreign_contracts")):
                    before = run_area.area_input_digests(manifest)
                    self.assertIn((crate / "src/codec.rs").relative_to(root).as_posix(), before)
                    self.assertIn("rust/crates/codec-derive/src/lib.rs", before)
                    self.assertIn("rust/crates/codec-derive/Cargo.toml", before)
                    module.write_text("const TAG: u8 = 2;")
                    self.assertNotEqual(before[key], run_area.area_input_digests(manifest)[key])
                    module.unlink()
                    self.assertEqual(run_area.affected_areas({key}, {"fixture": manifest}), {"fixture"})
                    manifest.write_text("{}")
                    self.assertEqual(run_area.affected_areas({key}, {"fixture": manifest}), set())

        def test_required_function_needs_its_own_successful_solver_result(self):
            manifest = {"required_functions": {"proof::laws::required": str(self.area / "proof.rs")}}
            unrelated = {"function": "proof::other::required", "mode:": "proof", "success": True}
            named = {"function": "proof::laws::required", "mode:": "proof", "success": False}
            with self.assertRaisesRegex(ValueError, "required functions lack solver evidence: .*proof::laws::required"):
                self.verify_area(manifest, [unrelated, named])
            with self.assertRaisesRegex(ValueError, "required functions lack solver evidence: .*proof::laws::required"):
                self.verify_area(manifest, [{**named, "success": True, "mode:": "spec"}])
            self.assertIn("--time-expanded", self.verify_area(manifest, [unrelated, {**named, "success": True}]))

        def test_trait_postcondition_requires_one_local_body_in_the_same_diagnostic(self):
            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                root = Path(temp)
                (root / "step.rs").write_text("fn earlier() {}\nfn cmp() {}\n")
                contract = "error: postcondition not satisfied\n  --> std_specs/cmp.rs:130:12\n"
                body = "  ::: step.rs:2:9\n  |___- at the end of the function body\n"
                later = "error: assertion failed\n  --> step.rs:1:4\n"
                self.assertEqual(verus_errors(contract + body + later, root), [
                    ("step.rs", "cmp", "postcondition not satisfied"),
                    ("step.rs", "earlier", "assertion failed"),
                ])
                for ambiguous in (contract + later + body, contract + body + body):
                    with self.assertRaisesRegex(ValueError, "No unique implementation"):
                        verus_errors(ambiguous, root)

        def test_a_postcondition_of_a_trait_names_the_file_of_its_body(self):
            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                root = Path(temp)
                (root / "contract.rs").write_text(
                    "pub trait Plan {\n    #[cfg_attr(verus_keep_ghost, verus_spec(out =>\n        ensures out,\n    ))]\n"
                    "    fn step(self) -> bool;\n}\n"
                )
                (root / "nowhere.rs").write_text(
                    "fn next() -> bool { true }\n\nimpl Plan for Read {\n    fn step(self) -> bool {\n"
                    "        if self.ends { return false; }\n        next()\n    }\n}\n"
                )
                contract = (
                    "error: postcondition not satisfied\n  --> contract.rs:3:17\n   |\n"
                    " 3 |         ensures out,\n   |                 ^^^ failed this postcondition\n   |\n"
                )
                end = (
                    "  ::: nowhere.rs:4:27\n   |\n 4 |       fn step(self) -> bool {\n   |  ___________________________-\n"
                    "...  |\n 7 | |     }\n   | |_____- at the end of the function body\n\n"
                )
                leaves = (
                    "  ::: nowhere.rs:5:24\n   |\n 5 |         if self.ends { return false; }\n"
                    "   |                        ------------ at this exit\n\n"
                )
                warning = "warning: unused variable\n  --> contract.rs:5:13\n   |\n  ::: nowhere.rs:1:1\n\n"
                named = [("nowhere.rs", "step", "postcondition not satisfied")]
                self.assertEqual(verus_errors(contract + end, root), named)
                self.assertEqual(verus_errors(contract + leaves, root), named)
                self.assertEqual(verus_errors(contract + end + warning, root), named)
                same_file = [("contract.rs", "step", "postcondition not satisfied")]
                self.assertEqual(verus_errors(contract + "\n" + warning, root), same_file)
                for ambiguous in (contract + end.rstrip("\n") + "\n" + leaves, contract + "  ::: nowhere.rs:4:27\n"):
                    with self.assertRaisesRegex(ValueError, "No unique implementation"):
                        verus_errors(ambiguous, root)

        def test_a_refusal_outside_every_function_is_listed_with_the_others(self):
            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                root = Path(temp)
                (root / "step.rs").write_text("#[derive(Clone)]\nstruct Held;\n\nfn step() {}\n")
                built = "error: constructed value may fail to meet its declared type invariant\n  --> step.rs:1:10\n"
                self.assertEqual(verus_errors("error: assertion failed\n  --> step.rs:4:11\n" + built, root), [
                    ("step.rs", None, "constructed value may fail to meet its declared type invariant"),
                    ("step.rs", "step", "assertion failed"),
                ])

        def test_a_contract_diagnostic_names_its_const_function(self):
            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                source = Path(temp) / "step.rs"
                source.write_text(
                    "pub fn earlier() -> bool {\n    true\n}\n\n"
                    "#[cfg_attr(verus_keep_ghost, verus_spec(out =>\n    ensures out == (a < b),\n))]\n"
                    "pub const fn later(a: u64, b: u64) -> bool {\n    a < b\n}\n"
                )
                self.assertEqual(rust_function_at(source, 6), "later")

        def test_a_contract_diagnostic_names_its_async_function(self):
            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                source = Path(temp) / "step.rs"
                source.write_text(
                    "#[cfg_attr(verus_keep_ghost, verus_spec(out =>\n    ensures out,\n))]\n"
                    "pub async fn drive<Q>(first: Q) -> bool {\n    true\n}\n"
                )
                self.assertEqual(rust_function_at(source, 2), "drive")
                self.assertEqual(rust_function_at(source, 5), "drive")

        def test_closure_contract_diagnostic_names_its_owning_function(self):
            with tempfile.TemporaryDirectory(prefix="rtdb-coverage-") as temp:
                source = Path(temp) / "step.rs"
                for capture in ("", "move "):
                    source.write_text(
                        "fn observe() {\n    let read = {\n"
                        "        #[cfg_attr(verus_keep_ghost, verus_spec(out =>\n"
                        "            ensures out == i,\n        ))]\n"
                        f"        {capture}|i: usize| -> usize {{ i }}\n"
                        "    };\n}\nfn unrelated() {}\n"
                    )
                    self.assertEqual(rust_function_at(source, 4), "observe")

        def test_generated_exec_wrapper_counts_only_for_its_source_function(self):
            manifest = {"required_functions": {"proof::laws::required": str(self.area / "proof.rs")}}
            wrapper = {"function": "proof::laws::_VERUS_VERIFIED_required", "mode:": "exec", "success": True}
            self.assertIn("--time-expanded", self.verify_area(manifest, [wrapper]))
            for mismatched in (
                {**wrapper, "function": "proof::other::_VERUS_VERIFIED_required"},
                {**wrapper, "mode:": "proof"},
                {**wrapper, "success": False},
            ):
                with self.assertRaisesRegex(ValueError, "required functions lack solver evidence: .*proof::laws::required"):
                    self.verify_area(manifest, [mismatched])

        def test_legacy_count_does_not_gate_verification(self):
            self.assertNotIn("--time-expanded", self.verify_area({"min_verified_functions": 500}, []))

        def test_semaphore_wait_has_no_case_timeout(self):
            self.assertEqual(self.verify_area({}, [], semaphore=True)[:2], ["semaphore", "verus"])

        def test_verus_in_slot_times_out_and_reports_the_case(self):
            with (patch.object(subprocess, "Popen") as start, patch.object(os, "killpg") as kill):
                process = start.return_value.__enter__.return_value
                process.pid = 7
                process.wait.side_effect = subprocess.TimeoutExpired(["verus"], VERUS_TIMEOUT_SECONDS)
                self.assertEqual(run_verus_in_slot(["verus"]), VERUS_TIMEOUT_STATUS)
                start.assert_called_once_with(["verus"], start_new_session=True)
                process.wait.assert_called_once_with(timeout=VERUS_TIMEOUT_SECONDS)
                kill.assert_called_once_with(7, signal.SIGKILL)
                start.return_value.__exit__.assert_called_once()
            with self.assertRaisesRegex(TimeoutError, "fixture-baseline Verus launcher timed out after 120 seconds in a build slot"):
                self.verify_area({}, [], semaphore=True, returncode=VERUS_TIMEOUT_STATUS)

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(CoverageTests)
    raise SystemExit(not unittest.TextTestRunner().run(suite).wasSuccessful())


def lean_error_theorems(source, relative, output):
    source_lines = source.read_text().splitlines()
    errors = re.findall(rf"^{re.escape(str(relative))}:(\d+):\d+: error", output, re.M)
    return sorted({
        re.findall(r"^theorem (\w+)", "\n".join(source_lines[:int(line)]), re.M)[-1]
        for line in errors
    })


def registered_cases():
    cases = []
    names = set()
    for path in sorted((ROOT / "verification/cases").glob("*.json")):
        if path.name == "schema.json":
            continue
        manifest = json.loads(path.read_text())
        if not manifest["cases"]:
            raise ValueError(f"{path.name}: empty case manifest")
        for entry in manifest["cases"]:
            case = {**manifest.get("defaults", {}), **entry}
            name = case["name"]
            if not re.fullmatch(r"[a-zA-Z0-9_.-]+", name) or name in names:
                raise ValueError(f"{path.name}: invalid or duplicate case name {name}")
            if case["tool"] != "lean":
                raise ValueError(f"{path.name}: unknown tool {case['tool']}")
            names.add(name)
            cases.append(case)
    return sorted(cases, key=lambda case: (case.get("order", float("inf")), case["name"]))


def check_case_list(cases):
    original = ROOT / "verification/cases/original-list.txt"
    expected = {line for line in original.read_text().splitlines() if not line.startswith("#")}
    observed = {case["name"] for case in cases}
    if missing := expected - observed:
        raise ValueError(f"case list changed: missing {sorted(missing)}")
    for case in cases:
        for relative in case["files"]:
            file = (ROOT / relative).resolve()
            if not file.is_relative_to(ROOT) or not file.is_file():
                raise ValueError(f"{case['name']}: missing input {relative}")
        for mutation in case.get("mutations", []):
            if mutation["file"] not in case["files"]:
                raise ValueError(f"{case['name']}: mutation targets an undeclared file")
            source = (ROOT / mutation["file"]).read_text()
            if source.count(mutation["find"]) != 1:
                raise ValueError(f"{case['name']}: mutation must identify exactly one occurrence")
    print(f"{len(observed)} registered Lean cases include the {len(expected)} retained original cases")


def package_lean_path(lean):
    """Build the pinned imports before Lean checks disposable source copies."""
    package = ROOT / "verification/rtdb"
    sys.path.insert(0, str(package))
    from proof_cache import cached_lean_build

    lake = Path(lean).with_name("lake")
    env = os.environ.copy()
    env.pop("LEAN_PATH", None)
    with cached_lean_build(package, "rtdb", ["RTDB"]):
        subprocess.run([lake, "build", "RTDB"], cwd=package, env=env, check=True)
    return subprocess.check_output(
        [lake, "env", "printenv", "LEAN_PATH"], cwd=package, env=env, text=True,
    ).strip()


def verify_lean_case(args, scratch, case):
    name = case["name"]
    directory = scratch / case.get("directory", name)
    for file in case["files"]:
        clone_file(Path(file), directory)
    for mutation in case.get("mutations", []):
        replace_once(directory / mutation["file"], mutation["find"], mutation["replace"])
    # A study that builds its own imports must never fall back to the
    # unmodified package if one of its scratch modules is missing.
    imports = str(scratch / case["lean_path"]) if "lean_path" in case else args.package_path
    env = os.environ | {"LEAN_PATH": imports}
    command = [args.lean, *case["args"]]
    expect = case["expect"]
    stdout_contains = expect.get("stdout_contains")
    result = run_case(command, directory, args.evidence, name, env)
    if "failed_theorems" in expect:
        path = Path(case["files"][0])
        observed = lean_error_theorems(directory / path, path, result.stdout)
        if not result.returncode or observed != sorted(set(expect["failed_theorems"])):
            raise ValueError(f"{name}: expected {expect['failed_theorems']}, observed {observed}")
        print(f"{name}: negative control rejected")
        return
    if result.returncode or (stdout_contains and stdout_contains not in result.stdout):
        raise ValueError(f"{name}: Lean check failed")
    if "axiom_reports" in expect:
        pattern = r"depends on axioms: \[([^\]]*)\]"
        if not expect.get("axioms_only"):
            pattern += "|does not depend on any axioms"
        audited = re.findall(pattern, result.stdout)
        count = expect["axiom_reports"]
        allowed = {"propext", "Classical.choice", "Quot.sound"}
        if (not audited if count == "at-least-one" else len(audited) != count) or any(
            set(re.findall(r"[\w.]+", axioms)) - allowed for axioms in audited
        ):
            raise ValueError(f"{name}: Lean axiom audit failed")
    print(f"{name}: {result.stdout.strip() if stdout_contains else 'proved'}")


def replay_bounded_worker_stack(args, scratch):
    case = "rust-residence-worker-stack"
    manifest_path = args.worker_stack_artifact.resolve(strict=True)
    manifest = json.loads(manifest_path.read_text())
    required_identity = {
        "revision": args.revision,
        "mode": "full",
        "target": WORKER_STACK_TARGET,
        "case": WORKER_STACK_CASE,
        "system": platform.system(),
        "machine": platform.machine(),
    }
    if any(manifest.get(key) != value for key, value in required_identity.items()):
        raise ValueError(f"{case}: artifact does not match the selected source, case, and host")
    artifact = (manifest_path.parent / manifest["executable"]).resolve(strict=True)
    if not artifact.is_relative_to(manifest_path.parent) or not artifact.is_file():
        raise ValueError(f"{case}: executable must be a file in the artifact directory")
    with tempfile.TemporaryDirectory(prefix=f"{case}-", dir=scratch) as disposable:
        directory = Path(disposable)
        executable = directory / "statement"
        shutil.copyfile(artifact, executable)
        with executable.open("rb") as handle:
            digest = hashlib.file_digest(handle, "sha256").hexdigest()
        if digest != manifest.get("sha256"):
            raise ValueError(f"{case}: executable does not match the pinned digest")
        executable.chmod(0o500)
        (args.evidence / f"{case}.artifact.json").write_text(json.dumps({
            **required_identity, "sha256": digest,
        }, indent=2) + "\n")
        result = run_case_with_timeout(
            [str(executable), WORKER_STACK_CASE, "--exact"], directory, args.evidence, case, None, 300,
        )
    if (result.returncode or f"{WORKER_STACK_CASE} ... ok" not in result.stdout
        or "1 passed; 0 failed" not in result.stdout):
        raise ValueError("the deep statement did not execute through cursor disposal on the worker stack")


def replay_native_cases(args, scratch, names):
    bundle = args.native_cargo_artifacts.resolve(strict=True)
    for name in names:
        case = NATIVE_CASES[name]
        manifest_path = (bundle / f"{name}.json").resolve(strict=True)
        if not manifest_path.is_relative_to(bundle):
            raise ValueError(f"{name}: manifest must be within its artifact directory")
        manifest = json.loads(manifest_path.read_text())
        identity = case.identity(args.revision, platform.system(), platform.machine())
        if any(manifest.get(key) != value for key, value in identity.items()):
            raise ValueError(f"{name}: artifact does not bind the selected source, case, and host")
        artifact = (bundle / manifest["executable"]).resolve(strict=True)
        if not artifact.is_relative_to(bundle) or not artifact.is_file():
            raise ValueError(f"{name}: executable must be a file in the artifact directory")
        with tempfile.TemporaryDirectory(prefix=f"{name}-", dir=scratch) as disposable:
            directory = Path(disposable)
            executable = directory / "test"
            shutil.copyfile(artifact, executable)
            with executable.open("rb") as handle:
                digest = hashlib.file_digest(handle, "sha256").hexdigest()
            if digest != manifest.get("sha256"):
                raise ValueError(f"{name}: executable does not match the pinned digest")
            executable.chmod(0o500)
            (args.evidence / f"{name}.artifact.json").write_text(
                json.dumps({**identity, "sha256": digest}, indent=2) + "\n",
            )
            for index, test in enumerate(case.tests or ("",), 1):
                label = name if len(case.tests) <= 1 else f"{name}-{index}"
                command = [str(executable), test, "--exact"] if test else [str(executable)]
                result = run_case_with_timeout(command, directory, args.evidence, label, None, 300)
                case.check(test, result)
        print(f"{name}: observed the declared outcome")


def main():
    cases = registered_cases()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lean")
    parser.add_argument("--verus")
    parser.add_argument("--z3", default=os.environ.get("VERUS_Z3_PATH"), help="the solver Verus runs on")
    native = parser.add_mutually_exclusive_group()
    native.add_argument("--native-replay", action="store_true")
    native.add_argument("--native-cargo-case", choices=NATIVE_CASES, action="append")
    parser.add_argument("--native-cargo-artifacts", type=Path, help="directory of pinned Rust case manifests")
    parser.add_argument("--worker-stack-artifact", type=Path, help="pinned prebuilt statement test artifact manifest")
    parser.add_argument("--evidence", type=Path)
    listing = parser.add_mutually_exclusive_group()
    listing.add_argument("--list", action="store_true", help="list registered Lean cases")
    listing.add_argument("--check-case-list", action="store_true", help="validate registered case inputs and retained original cases")
    listing.add_argument("--selftest-verus-coverage", action="store_true", help="test required function evidence")
    args = parser.parse_args()
    if args.selftest_verus_coverage:
        verus_coverage_selftest()
    if args.list:
        print("\n".join(sorted(case["name"] for case in cases)))
        return
    if args.check_case_list:
        check_case_list(cases)
        return
    if args.native_replay and args.worker_stack_artifact is None:
        parser.error("--native-replay requires --worker-stack-artifact")
    if args.worker_stack_artifact is not None and not args.native_replay:
        parser.error("--worker-stack-artifact requires --native-replay")
    if bool(args.native_replay or args.native_cargo_case) != (args.native_cargo_artifacts is not None):
        parser.error("selecting native Rust cases and supplying --native-cargo-artifacts are both required")
    args.revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if args.native_cargo_case:
        if args.evidence is None:
            parser.error("--native-cargo-case requires --evidence")
        if os.environ.get("RTDB_LOCAL_EXECUTION") != "owner-authorized":
            parser.error("local proof execution requires RTDB_LOCAL_EXECUTION=owner-authorized")
        args.evidence = args.evidence.resolve()
        args.evidence.mkdir(parents=True, exist_ok=False)
        with tempfile.TemporaryDirectory(prefix="rtdb-native-evidence-") as scratch:
            replay_native_cases(args, Path(scratch), dict.fromkeys(args.native_cargo_case))
        return
    required = ("evidence", "lean", "verus", "z3")
    if missing := [f"--{name}" for name in required if getattr(args, name) is None]:
        parser.error(f"the following arguments are required: {', '.join(missing)}")
    if os.environ.get("RTDB_LOCAL_EXECUTION") != "owner-authorized":
        parser.error("local proof execution requires RTDB_LOCAL_EXECUTION=owner-authorized")
    args.evidence = args.evidence.resolve()
    args.evidence.mkdir(parents=True, exist_ok=False)
    supplied_tools = {name: getattr(args, name) for name in
                      ("lean", "verus", "z3") if getattr(args, name)}
    tools = {}
    for name, supplied in supplied_tools.items():
        executable = Path(shutil.which(supplied) or supplied).resolve()
        setattr(args, name, str(executable))
        with executable.open("rb") as handle:
            tools[name] = {"path": str(executable), "sha256": hashlib.file_digest(handle, "sha256").hexdigest()}
    args.package_path = package_lean_path(args.lean)
    args.verus_env = os.environ | {"VERUS_Z3_PATH": args.z3}
    (args.evidence / "run.json").write_text(json.dumps({
        "revision": args.revision,
        "mode": "full",
        "native_replay": args.native_replay,
        "tools": tools,
    }, indent=2) + "\n")
    source_paths = {
        Path(__file__).resolve(),
        ROOT / "Cargo.toml", ROOT / "Cargo.lock",
        ROOT / "verification/native_cases.py",
        ROOT / "verification/mutants.py",
        ROOT / "verification/control_scope.py",
        ROOT / "verification/rtdb/macro_sources.py",
        ROOT / "verification/cases/original-list.txt",
        ROOT / "verification/rtdb/lean-toolchain",
        ROOT / "verification/rtdb/lakefile.lean",
        ROOT / "verification/rtdb/lake-manifest.json",
        ROOT / "verification/rtdb/RTDB.lean",
    }
    source_paths.update((ROOT / "verification/rtdb/RTDB").rglob("*.lean"))
    source_paths.update((ROOT / "verification/cases").glob("*.json"))
    source_paths.update(ROOT / relative for case in cases for relative in case["files"])
    for manifest in (ROOT / "verification/verus").glob("*/area.json"):
        source_paths.add(manifest)
        source_paths.update(ROOT / relative for relative in verus_paths(manifest))
        config = json.loads(manifest.read_bytes())
        source_paths.update(ROOT / path for path in config.get("caller_sources", []))
        source_paths.update(ROOT / path for path in macro_sources.inputs(ROOT, config))
        if config.get("foreign_contracts"):
            source_paths.add(ROOT / "verification/verus/foreign_contracts/leaves.json")
    source_paths.update(ROOT / path for path in (
        "rust/crates/text/src/score/weights.rs",
        "rust/crates/text/src/score/mod.rs",
        "rust/crates/sql-indexes/src/search.rs",
        "rust/crates/sql-indexes/src/lib.rs",
        "rust/crates/query/src/cursor.rs",
        "rust/crates/plan/src/optimize.rs",
        "rust/crates/plan/src/rules.rs",
        "rust/crates/lang/src/functions/search.rs",
        "rust/crates/lang/src/functions/search/execution.rs",
        "rust/crates/eval/src/run.rs",
        "rust/crates/query/src/point_read.rs",
        "rust/crates/query/src/side_indexes.rs",
        "rust/crates/plan/src/index_read.rs",
        "rust/crates/storage-encoding/src/object.rs",
        "rust/crates/format-keys/src/table_keys.rs",
        "rust/crates/catalog/src/trie_catalog.rs",
        "rust/crates/catalog/tests/catalogs.rs",
        "rust/crates/erasure/src/incidents.rs",
        "rust/crates/telemetry/src/metrics/incidents.rs",
        "rust/crates/maintenance/src/incidents.rs",
        "rust/crates/writer/src/incidents.rs",
        "rust/crates/fold-persisted/src/partition.rs",
        "rust/crates/fold-persisted/src/snapshot/snapshot.rs",
        "rust/crates/query/src/cursor.rs",
        "rust/crates/query-scan/src/fragment.rs",
        "rust/crates/query/src/scan.rs",
        "rust/crates/query-scan/src/partition.rs",
        "rust/crates/query/tests/scan.rs",
        "rust/crates/session/src/node_runtime.rs",
        "rust/crates/blob/src/io_region.rs",
        "rust/crates/maintenance/src/merge.rs",
        "rust/crates/maintenance/src/merge/planner.rs",
        "rust/crates/host/tests/native.rs",
        "rust/crates/host/tests/statement.rs",
        "rust/crates/session/src/node_runtime/database.rs",
        "rust/crates/resolve/src/resolver/writer_batch.rs",
        "rust/crates/tx/src/transact/decide.rs",
        "rust/crates/writer/src/pipeline.rs",
        "rust/crates/writer/src/pipeline/tests.rs",
        "rust/crates/session/src/session_write/placed_write.rs",
        "rust/crates/unit-store/src/publication.rs",
        "rust/crates/fold-persisted/src/index/sql.rs",
        "rust/crates/format/src/lib.rs",
        "rust/crates/flight-sql/src/config.rs",
        "rust/crates/flight-sql/src/service.rs",
        "Cargo.lock",
        "rust/crates/unit-store/src/object_store.rs",
        "rust/crates/unit-store/src/unit_store.rs",
        "rust/crates/s3/src/lib.rs",
        "rust/crates/s3/src/open.rs",
        "rust/crates/storage-encoding/src/position.rs",
        "rust/crates/log/src/lib.rs",
        "rust/crates/log/src/writer.rs",
        "rust/crates/log/src/frame.rs",
        "rust/crates/writer/src/home_log.rs",
        "rust/crates/unit-store/src/cache.rs",
        "rust/crates/log/src/proof.rs",
        "rust/crates/log/src/admin.rs",
        "rust/crates/session/src/node_runtime.rs",
        "rust/crates/cell/src/agent.rs",
        "rust/crates/cell/src/disposal.rs",
        "rust/crates/cell-membership/src/membership/agent.rs",
        "rust/crates/cell/src/agent/mover.rs",
        "rust/crates/cell/src/agent/pool_acts.rs",
        "rust/crates/cell/src/agent/residency.rs",
        "rust/crates/cell/src/dues/due_runner.rs",
        "rust/crates/cell/src/maintenance/executor.rs",
        "rust/crates/cell/src/lifecycle/acts.rs",
        "rust/crates/cell/src/lifecycle/seats.rs",
        "rust/crates/host/src/control.rs",
        "rust/crates/host/src/process.rs",
        "rust/crates/query/src/context.rs",
    ))
    source_paths.update((ROOT / "rust/crates/writer/src/pipeline/tests").rglob("*.rs"))
    inputs = {
        str(path.relative_to(ROOT)): hashlib.sha256(datum_sources.read_bytes(ROOT, path.relative_to(ROOT))).hexdigest()
        for path in sorted(source_paths)
    }
    (args.evidence / "inputs.json").write_text(json.dumps(inputs, indent=2) + "\n")
    with tempfile.TemporaryDirectory(prefix="rtdb-proof-") as scratch:
        directory = Path(scratch)
        if args.native_replay:
            replay_bounded_worker_stack(args, directory)
        for case in cases:
            verify_lean_case(args, directory, case)
        verify_verus(args, directory)
        if args.native_replay:
            replay_native_cases(args, directory, NATIVE_CASES)


if __name__ == "__main__":
    main()
