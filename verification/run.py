"""Run RTDB's local proof studies in disposable copies and retain evidence."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import re
import shutil
import subprocess
import tarfile
import tempfile

from residence_trace import REPAIR_INVENTORY, project, verify_joined


ROOT = Path(__file__).resolve().parents[1]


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
    if command[:2] == ["cargo", "test"] and "--no-run" not in command:
        # A fresh source copy rebuilds the workspace; the build gets its own limit so the case limit bounds only the run.
        split = command.index("--") if "--" in command else len(command)
        exact = command[split + 1:] == ["--exact"]
        build_command = [*command[:split], "--no-run"]
        if exact:
            build_command.append("--message-format=json")
        build = run_case_with_timeout(build_command, directory, evidence, f"{case}-build", env, 3600)
        if build.returncode:
            return build
        if exact:
            artifacts = [json.loads(line) for line in build.stdout.splitlines() if line.startswith("{")]
            binaries = [artifact for artifact in artifacts if artifact.get("reason") == "compiler-artifact"
                        and artifact["profile"]["test"] and artifact.get("executable")]
            if len(binaries) == 1:
                # Use Cargo's package working directory. A second cargo invocation can wait
                # on another build's lock instead of running the already-built test.
                binary = binaries[0]
                test_command = [binary["executable"], command[split - 1], "--exact"]
                package = Path(binary["manifest_path"]).parent
                return run_case_with_timeout(test_command, package, evidence, case, env, 300)
    return run_case_with_timeout(command, directory, evidence, case, env, 300 if command[0] == "cargo" else 120)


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
    signature = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?(?:proof\s+)?fn (\w+)\s*[<(]")
    loop_header = re.compile(r"^(?:'\w+:\s*)?(?:for|loop|while)\b")
    function = None
    contract_indent = None
    for index, text in enumerate(source.read_text().splitlines(), 1):
        stripped = text.lstrip()
        indent = len(text) - len(stripped)
        if stripped.startswith(("#[verus_spec(", "#[cfg_attr(verus_keep_ghost, verus_spec(")):
            contract_indent = indent
        match = signature.match(stripped)
        if match:
            function = match[1]
            contract_indent = None
        elif contract_indent == indent and loop_header.match(stripped):
            contract_indent = None
        if index >= line and contract_indent is None:
            return function
    raise ValueError(f"No function found at {source}:{line}")


def verus_errors(output, directory):
    diagnostics = re.findall(r"^error: (.+)\n\s*--> (.+?):(\d+):\d+", output, re.M)
    return sorted(
        (str((directory / file).resolve().relative_to(directory.resolve())),
         rust_function_at(directory / file, int(line)), category)
        for category, file, line in diagnostics
    )


def verus_paths(manifest):
    pending = list(manifest.parent.glob("*.rs"))
    paths = set()
    while pending:
        source = pending.pop()
        relative = source.relative_to(ROOT)
        if relative in paths:
            continue
        paths.add(relative)
        for included in re.findall(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]', source.read_text()):
            pending.append((source.parent / included).resolve())
    return paths


def verify_verus(args, scratch, areas=None, required_functions=None):
    for manifest in sorted((ROOT / "verification/verus").glob("*/area.json")):
        area = manifest.parent.relative_to(ROOT)
        if areas is not None and area.name not in areas:
            continue
        config = json.loads(manifest.read_text())
        harness = area / "proof.rs"
        paths = verus_paths(manifest)
        if config.get("foreign_contracts"):
            registry = ROOT / "verification/verus/foreign_contracts/leaves.json"
            leaves = json.loads(registry.read_text())
            selected = {name: leaves[name] for name in config["foreign_contracts"]}
            for name, leaf in selected.items():
                if Path(leaf["model"]) not in paths:
                    raise ValueError(f"{area.name}: foreign contract {name} is absent from the harness")
            (args.evidence / f"{area.name}-foreign-contracts.json").write_text(json.dumps(selected, indent=2) + "\n")
        for name, control in {"baseline": None, **config["controls"]}.items():
            case = f"{area.name}-{name}"
            directory = scratch / case
            for path in sorted(paths):
                clone_file(path, directory)
            if control:
                for mutation in control["mutate"]:
                    replace_once(directory / mutation["file"], mutation["find"], mutation["replace"])
            required = (required_functions or {}).get(area.name, {}) if control is None else {}
            for name, file in required.items():
                function = name.split("::")[-1]
                if Path(file) not in paths or not re.search(rf"\bfn\s+{re.escape(function)}\b", (directory / file).read_text()):
                    raise ValueError(f"{case}: {name} has no captured owner at {file}")
            timing = ["--time"] if required else []
            command = [args.verus, "--output-json", "--multiple-errors", "5", *timing, *config["flags"], str(harness)]
            if wrap := getattr(args, "verus_command", None):
                args.verus_wait()
                command = wrap(command)
            output = run_case(command, directory, args.evidence, case, getattr(args, "verus_env", None))
            report = json.loads(output.stdout)
            if required:
                checked = {
                    function["function"]
                    for module in report["times-ms"]["smt"]["smt-run-module-times"]
                    for function in module["function-breakdown"]
                    if function["success"] and function["mode:"] in {"exec", "proof"}
                }
                if missing := required.keys() - checked:
                    raise ValueError(f"{case}: exported functions lack solver evidence: {sorted(missing)}")
            result = report["verification-results"]
            expected = sorted(
                (item["file"], item["function"], item["category"])
                for item in (control or {}).get("expect", [])
            )
            observed = verus_errors(output.stderr, directory)
            floor = (control or config)["min_verified_functions"]
            expected_failed_functions = {(file, function) for file, function, _ in expected}
            if (
                bool(output.returncode) != bool(control)
                or result["encountered-vir-error"]
                or result["errors"] != len(expected_failed_functions)
                or result["verified"] < floor
                or observed != expected
            ):
                raise ValueError(f"{case}: {result}, observed {observed}, expected {expected}")
            print(f"{case}: {result['verified']} verified, {len(expected)} expected diagnostics")


def verify_jvm_leaf_merge(args, scratch):
    path = Path("core/src/main/java/xtdb/trie/LeafMerge.java")
    capacity = "      @ requires left.length + right.length <= Integer.MAX_VALUE;"
    cases = {
        "baseline": None,
        "larger-head": (
            "order.compare(left[leftIndex], right[rightIndex]) < 0",
            "order.compare(left[leftIndex], right[rightIndex]) > 0",
            "left.length == 1 && right.length == 1 && order.rank(left[0]) == 0 && order.rank(right[0]) == 1",
            "Assert",
        ),
        "drop-suffix": (
            "while (next < merged.length)",
            "while (next < merged.length && leftIndex < left.length && rightIndex < right.length)",
            "left.length == 1 && right.length == 0",
            "Assert",
        ),
        "change-right-value": (
            "merged[next] = right[rightIndex];",
            "merged[next] = 0;",
            "left.length == 0 && right.length == 1 && right[0] != 0",
            "LoopInvariant",
        ),
    }
    version = run_case([args.openjml, "--version"], ROOT, args.evidence, "openjml-version")
    if version.returncode or "openjml " not in version.stdout:
        raise ValueError("OpenJML did not report its version")
    for name, mutation in cases.items():
        case = f"openjml-leaf-merge-{name}"
        directory = scratch / case
        source = clone_file(path, directory)
        flags = []
        expected_diagnostic = None
        if mutation:
            before, after, witness, expected_diagnostic = mutation
            replace_once(source, before, after)
            replace_once(source, capacity, f"      @ requires {witness};\n{capacity}")
        if name == "larger-head":
            # The reversed comparator reaches the right branch for this witness.
            # End this control after the order assertion, before loop preservation.
            assertion = "//@ assert leftIndex == left.length || order.rank(right[rightIndex]) <= order.rank(left[leftIndex]);"
            replace_once(source, assertion, assertion + "\n                //@ halt;")
            flags = ["--method=merge", "--split=AB"]
        checked = run_case(
            [args.openjml, "--esc", "--timeout=40", "--timeout-method=65",
             "--esc-max-warnings=1", "--progress", *flags, str(source)],
            directory, args.evidence, case,
        )
        output = checked.stdout + "\n" + checked.stderr
        observed = {label: int(count) for label, count in re.findall(
            r"(?m)^\s*(Valid|Invalid|Infeasible|Timeout|Error|Skipped):\s+(\d+)\s*$", output,
        )}
        expected = {
            "Valid": 2,
            "Invalid": 1 if mutation else 0,
            "Infeasible": 0,
            "Timeout": 0,
            "Error": 0,
            "Skipped": 2,
        }
        if mutation:
            expected["Valid"] = 1
        if flags:
            expected.update(Valid=0, Skipped=3)
        diagnostics = re.findall(r"LeafMerge\.java:\d+: verify:.*\((Assert|LoopInvariant)\) in method merge", output)
        wanted = [expected_diagnostic] if mutation else []
        if checked.returncode != (6 if mutation else 0) or observed != expected or diagnostics != wanted:
            raise ValueError(f"{case}: expected {expected} and {wanted}, observed {observed} and {diagnostics}")
        print(f"{case}: {'negative control rejected' if mutation else 'proved'}")


def verify_residence_clock_margin(args, scratch):
    path = Path("verification/smt/residence-clock-margin.smt2")
    directory = scratch / "smt-residence-clock-margin"
    clone_file(path, directory)
    checked = run_case([args.z3, str(path)], directory, args.evidence, "smt-residence-clock-margin")
    if checked.returncode or checked.stdout.split() != ["unsat", "sat", "sat"]:
        raise ValueError("Clock and I/O margin must exclude overlap, and omitting either bound must admit it")
    print("smt-residence-clock-margin: sufficient margin and two counterexamples checked")


def verify_rank_bound(args, scratch):
    path = Path("verification/smt/rank-bound.smt2")
    baseline = {
        "term-roundoff": "unsat",
        "padding": "unsat",
        "frequency-and-length": "unsat",
        "rounding-monotone": "unsat",
        "sum-step": "unsat",
    }
    controls = {
        "baseline": None,
        "no-padding": ("(+ 1 (* 32 epsilon))", "1", "padding"),
        "bad-minimum-length": (
            "(<= minimum-penalty penalty)", "(> minimum-penalty penalty)", "frequency-and-length",
        ),
    }
    for name, control in controls.items():
        case = f"rank-arithmetic-{name}"
        directory = scratch / case
        source = clone_file(path, directory)
        expected = baseline.copy()
        if control:
            replace_once(source, control[0], control[1])
            expected[control[2]] = "sat"
        checked = run_case([args.z3, "-T:20", str(source)], directory, args.evidence, case)
        if checked.returncode or checked.stderr or checked.stdout.splitlines() != [
            line for item in expected.items() for line in item
        ]:
            raise ValueError(f"{case}: expected {expected}, observed {checked.stdout.strip()}")
        print(f"{case}: {'negative control has a counterexample' if control else 'five obligations checked'}")
    witness = clone_file(Path("verification/smt/rank-witness.smt2"), scratch)
    checked = run_case([args.z3, "-T:20", str(witness)], scratch, args.evidence, "rank-ieee-witness")
    if checked.returncode or checked.stderr or checked.stdout.splitlines() != [
        "exact-unpadded-reversal", "unsat", "exact-padded-bound", "unsat"
    ]:
        raise ValueError("binary64 witness did not match")
    print("rank-ieee-witness: checked exact reversal and padded bound")


def verify_rank_cutoff_order(args, scratch):
    path = Path("verification/smt/rank-cutoff-order.smt2")
    for name, expected in (("baseline", "unsat"), ("distinct-zeroes", "sat")):
        case = f"rank-cutoff-order-{name}"
        directory = scratch / case
        source = clone_file(path, directory)
        if name == "distinct-zeroes":
            replace_once(source, "(ite (= bits #x8000000000000000) #x0000000000000000 bits)", "bits")
        checked = run_case([args.z3, "-T:20", str(source)], directory, args.evidence, case)
        if checked.returncode or checked.stderr or checked.stdout.splitlines() != [expected]:
            raise ValueError(f"{case}: expected {expected}, observed {checked.stdout.strip()}")
        print(f"{case}: {expected}")


def lean_error_theorems(source, relative, output):
    source_lines = source.read_text().splitlines()
    errors = re.findall(rf"^{re.escape(str(relative))}:(\d+):\d+: error", output, re.M)
    return sorted(
        re.findall(r"^theorem (\w+)", "\n".join(source_lines[:int(line)]), re.M)[-1]
        for line in errors
    )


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
            if case["tool"] not in {"lean", "tlc", "apalache"}:
                raise ValueError(f"{path.name}: unknown tool {case['tool']}")
            names.add(name)
            cases.append(case)
    return sorted(cases, key=lambda case: (case.get("order", float("inf")), case["name"]))


def case_inputs(case):
    if case["tool"] == "lean":
        return case["files"]
    return [case["source"], case["config"], *case.get("files", [])]


def check_case_list(cases):
    original = ROOT / "verification/cases/original-list.txt"
    expected = [line for line in original.read_text().splitlines() if not line.startswith("#")]
    observed = sorted(case["name"] for case in cases)
    if observed != expected:
        raise ValueError(f"case list changed: missing {sorted(set(expected) - set(observed))}; "
                         f"added {sorted(set(observed) - set(expected))}")
    for case in cases:
        for relative in case_inputs(case):
            file = (ROOT / relative).resolve()
            if not file.is_relative_to(ROOT) or not file.is_file():
                raise ValueError(f"{case['name']}: missing input {relative}")
        mutations = list(case.get("mutations", []))
        if mutation := case.get("mutation"):
            mutations.append({"file": case["config"], **mutation})
        for mutation in mutations:
            if mutation["file"] not in case_inputs(case):
                raise ValueError(f"{case['name']}: mutation targets an undeclared file")
            source = (ROOT / mutation["file"]).read_text()
            if source.count(mutation["find"]) != 1:
                raise ValueError(f"{case['name']}: mutation must identify exactly one occurrence")
    print(f"{len(observed)} registered cases match the original list")


def verify_lean_case(args, scratch, case):
    name = case["name"]
    directory = scratch / case.get("directory", name)
    for file in case["files"]:
        clone_file(Path(file), directory)
    for mutation in case.get("mutations", []):
        replace_once(directory / mutation["file"], mutation["find"], mutation["replace"])
    env = None
    if "lean_path" in case:
        env = os.environ | {"LEAN_PATH": str(scratch / case["lean_path"])}
    command = [args.lean, *case["args"]]
    expect = case["expect"]
    stdout_contains = expect.get("stdout_contains")
    if expect.get("generated_temporal_trace"):
        generated = args.evidence / "temporal-seed-52544442.tsv"
        count = write_generated_temporal_trace(generated)
        command.append(str(generated))
        stdout_contains = f"{count} trace observations match"
    result = run_case(command, directory, args.evidence, name, env)
    if "failed_theorems" in expect:
        path = Path(case["files"][0])
        observed = lean_error_theorems(directory / path, path, result.stdout)
        if not result.returncode or observed != expect["failed_theorems"]:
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


def prepare_tla_case(scratch, case):
    directory = scratch / case["name"]
    for file in case.get("files", []):
        clone_file(Path(file), directory)
    source = clone_file(Path(case["source"]), directory)
    config = clone_file(Path(case["config"]), directory)
    if mutation := case.get("mutation"):
        replace_once(config, mutation["find"], mutation["replace"])
    if invariant := case.get("check_only"):
        baseline = next(line for line in config.read_text().splitlines() if re.match(r"^INVARIANTS? ", line))
        replace_once(config, baseline, f"INVARIANT {invariant}")
    return source, config


def verify_tlc_case(args, scratch, case):
    name = case["name"]
    source, config = prepare_tla_case(scratch, case)
    with tempfile.TemporaryDirectory(prefix="states-", dir=scratch / name) as metadir:
        log = run_case(
            [args.java, "-XX:+UseParallelGC", "-Xmx1g", "-cp", args.tlc, "tlc2.TLC",
             "-workers", "2", "-metadir", metadir, "-noGenerateSpecTE",
             "-config", config.name, source.name],
            source.parent, args.evidence, name,
        )
    if invariant := case.get("violation"):
        if invariant.startswith("temporal:"):
            message = f"Temporal property {invariant.removeprefix('temporal:')} was violated"
        elif invariant.startswith("action:"):
            message = f"Action property {invariant.removeprefix('action:')} is violated"
        else:
            message = f"Invariant {invariant} is violated"
        if not log.returncode or message not in log.stdout:
            raise ValueError(f"{name}: expected a counterexample to {invariant}")
        print(f"{name}: {invariant} rejected the negative control")
    else:
        states = re.search(r"([\d,]+) distinct states found, 0 states left on queue", log.stdout)
        if log.returncode or not states or "No error has been found." not in log.stdout:
            raise ValueError(f"{name}: incomplete model check")
        print(f"{name}: {states[1]} distinct states, no violation")


def verify_apalache_case(args, scratch, case):
    name = case["name"]
    source, config = prepare_tla_case(scratch, case)
    length = case["length"]
    env = os.environ | {"JAVA_HOME": str(Path(args.java).resolve().parent.parent)}
    log = run_case(
        [args.apalache, f"--out-dir={args.evidence / name}", "check", f"--config={config.name}",
         f"--length={length}", f"--inv={case['invariant']}", source.name],
        source.parent, args.evidence, name, env,
    )
    if counterexample := case.get("counterexample"):
        if log.returncode != 12 or "state invariant 0 violated" not in log.stdout:
            raise ValueError(f"{name}: expected the {counterexample} counterexample")
        print(f"{name}: {counterexample} counterexample found")
    else:
        if log.returncode or f"no error up to computation length {length}" not in log.stdout:
            raise ValueError(f"{name}: symbolic check failed")
        print(f"{name}: holds up to {length} transitions")


def verify_registered(args, scratch, cases, *tools):
    runners = {"lean": verify_lean_case, "tlc": verify_tlc_case, "apalache": verify_apalache_case}
    for case in cases:
        if case["tool"] in tools:
            runners[case["tool"]](args, scratch, case)


def write_generated_temporal_trace(path):
    rng = random.Random(0x52544442)
    lines = []
    observations = 0
    for case in range(128):
        lines.append(("case", f"generated_{case}"))
        facts = []
        for commit in range(1, 6):
            for _ in range(rng.randrange(1, 6)):
                key = rng.randrange(4)
                lower = rng.randrange(-10, 31)
                upper = lower + rng.randrange(0, 12)
                operation = rng.choice(("put", "put", "put", "delete", "erase"))
                value = rng.randrange(1_000)
                line = (operation, commit, key)
                if operation != "erase":
                    line += (lower, upper)
                if operation == "put":
                    line += (value,)
                lines.append(line)
                facts.append((commit, key, operation, lower, upper, value))
        for _ in range(32):
            horizon = rng.randrange(1, 6)
            system = rng.randrange(1, horizon + 1)
            key = rng.randrange(4)
            candidates = [bound for _, _, op, lower, upper, _ in facts
                          if op != "erase" for bound in (lower, upper)]
            valid = rng.choice(candidates) if candidates else 0
            expected = "none"
            for commit, subject, operation, lower, upper, value in reversed(facts):
                if commit > horizon or subject != key:
                    continue
                if operation == "erase":
                    break
                if commit <= system and lower <= valid < upper:
                    if operation == "put":
                        expected = value
                    break
            lines.append(("expect", horizon, system, key, valid, expected))
            observations += 1
    path.write_text("".join("\t".join(map(str, line)) + "\n" for line in lines))
    return observations


RESIDENCE_AUTHORITY_CONTROLS = (
    ("accept_future_time", "BoundedAppend"),
    ("unclamped_external", "ExternalClamp"),
    ("reuse_names", "DistinctNamingEpoch"),
    ("ignore_floor_readers", "FloorKeepsHeldCatalogs"),
    ("rewind_receipt_clock", "ReceiptExpiry"),
    ("collect_live_receipt", "ReceiptExpiry"),
    ("replace_receipt_outcome", "ReceiptReplay"),
    ("use_stale_index", "FreshCapture"),
    ("ack_before_closure", "AcknowledgedClosure"),
    ("arm_before_successor", "ErasureHasSuccessor"),
    ("use_revoked_cache", "RevokedCacheClosed"),
    ("skip_transport_deadline", "OnlyLiveTransportWrites"),
    ("dispose_ignores_answer", "ClosedAfterDrain"),
    ("ack_payload_quorum", "AcknowledgedDecision"),
    ("read_unpublished_decision", "FreshIndexHasPublication"),
    ("lose_decision_on_activation", "DecisionSurvivesActivation"),
    ("grant_without_fence", "RecoveryFenceProtectsDeletion"),
    ("trim_without_fence", "RecoveryFenceProtectsDeletion"),
)


def replay_bounded_worker_stack(args, source):
    test = "a_thousand_unpushable_conjuncts_plan_and_run_on_a_worker_stack"
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    result = run_case(["cargo", "test", "--locked", "-p", "rtdb-node", "--test", "statement", test, "--", "--exact"],
                      source / "rust", args.evidence, "rust-residence-worker-stack", env)
    if result.returncode or f"{test} ... ok" not in result.stdout:
        raise ValueError("the deep statement did not execute through cursor disposal on the worker stack")


def check_residence_trace(args, scratch, case, trace, refusal=None, disposal_effects_only=False, *, extended=False):
    directory = scratch / case
    for module in ("ResidenceComposition", "ResidenceCompositionReplay"):
        clone_file(Path(f"verification/tla/{module}.tla"), directory)
    source = directory / "verification/tla/ResidenceCompositionReplay.tla"
    if not extended:
        trace = [[kind, cut, publication, -1, "", -1] for kind, cut, publication in trace]
    encoded = ", ".join("<<" + ", ".join(json.dumps(field) for field in event) + ">>" for event in trace)
    mode = "TRUE" if disposal_effects_only else "FALSE"
    source.with_name("ResidenceCompositionEvents.tla").write_text(
        "---- MODULE ResidenceCompositionEvents ----\nEXTENDS Integers\n"
        f"Events == <<{encoded}>>\nDisposalEffectsOnly == {mode}\n====\n"
    )
    config = source.with_suffix(".cfg")
    authorities = "TRUE" if extended else "FALSE"
    config.write_text('SPECIFICATION TraceSpec\nCONSTANT Mutation = "none"\n'
                      f"CONSTANT ExtendAuthorities = {authorities}\nINVARIANT Safe\nPROPERTY ReplayTerminates\n")
    with tempfile.TemporaryDirectory(prefix="states-", dir=directory) as metadir:
        checked = run_case(
            [args.java, "-XX:+UseParallelGC", "-Xmx1g", "-cp", args.tlc, "tlc2.TLC",
             "-workers", "1", "-metadir", metadir, "-noGenerateSpecTE",
             "-config", config.name, source.name],
            source.parent, args.evidence, case,
        )
    if refusal is None:
        if checked.returncode or "No error has been found." not in checked.stdout:
            raise ValueError(f"{case}: accepted trace did not reach its terminal state")
        print(f"{case}: actions match the composed transition system")
    else:
        cursors = re.findall(r"^/\\ cursor = (\d+)$", checked.stdout, re.M)
        if not checked.returncode or "Deadlock reached" not in checked.stdout or not cursors or int(cursors[-1]) != refusal:
            raise ValueError(f"{case}: expected first refusal at cursor {refusal}")
        print(f"{case}: trace refused at cursor {refusal}")


def verify_residence_trace(args, scratch, events, disposal_effects_only=False):
    phase = "native-disposal" if disposal_effects_only else "model"
    prefix = f"tlc-residence-trace-{phase}"
    check_residence_trace(args, scratch, f"{prefix}-baseline", events, disposal_effects_only=disposal_effects_only)
    positions = {}
    for index, (kind, _, _) in enumerate(events):
        positions.setdefault(kind, index)
    swaps = {"fork-copy-missing": ("copy-fork", "erase-residence")}
    if not disposal_effects_only:
        swaps.update({
            "provider-read-undrained": ("drain-provider-read", "authorize-version"),
            "recovery-trimmed": ("finish-recovery", "trim"),
        })
        remove = positions["remove-version"]
        wrong_publication = list(events)
        wrong_publication[remove] = ["remove-version", -1, "new"]
        check_residence_trace(args, scratch, f"{prefix}-wrong-publication", wrong_publication, remove)
        check_residence_trace(args, scratch, f"{prefix}-no-settlement", events[:-1], len(events) - 1)
    for name, (first, second) in swaps.items():
        left, right = positions[first], positions[second]
        reordered = list(events)
        reordered[left], reordered[right] = reordered[right], reordered[left]
        check_residence_trace(args, scratch, f"{prefix}-{name}", reordered, min(left, right), disposal_effects_only)


def verify_composed_residence_trace(args, scratch):
    from copy import deepcopy

    observed = json.loads((ROOT / "verification/traces/residence-authorities.json").read_text())
    events = project(observed)
    check_residence_trace(args, scratch, "tlc-residence-authorities-trace", events, extended=True)
    positions = {}
    for index, event in enumerate(events):
        positions.setdefault(event[0], index)
    swaps = {
        "uncovered-acknowledgement": ("acknowledge", "publish-checkpoint"),
        "ack-before-publication": ("ack-commit", "publish-decision"),
        "delete-before-recovery-fence": ("authorize-version", "install-recovery-fence"),
        "successor-missing": ("arm-erasure", "publish-checkpoint"),
        "retained-catalog": ("advance-floor", "drain-provider-read"),
        "retained-suffix": ("trim", "finish-recovery"),
        "uncopied-fork": ("erase-residence", "copy-fork"),
        "detached-body-still-reading": ("grant-detached-body", "drain-body-read"),
        "detached-body-key-still-live": ("remove-detached-body", "withdraw-body-key"),
        "fork-inventory-unverified": ("publish-fork", "verify-fork-inventory"),
        "fork-edge-not-replaced": ("withdraw-fork-edge", "verify-fork-replacement"),
        "unverified-primary": ("replay-repair-inventory", "verify-repair-inventory"),
    }
    for name, (first, second) in swaps.items():
        left, right = positions[first], positions[second]
        reordered = list(events)
        reordered[left], reordered[right] = reordered[right], reordered[left]
        check_residence_trace(args, scratch, f"tlc-residence-authorities-{name}", reordered, min(left, right), extended=True)

    replacements = {
        "future-time": ("attempt-outcome", 1, 3),
        "rewound-receipt-clock": ("receipt-clock", 3, 2),
        "reused-naming-epoch": ("install", 3, 0),
        "early-receipt-collection": ("collect-receipt", 1, 2),
        "changed-receipt": ("redeem-receipt", 4, "accepted"),
        "stale-loglet": ("capture-fresh", 3, 0),
        "revoked-cache": ("read-old-cache", 4, "page"),
        "wrong-retirement": ("remove-version", 2, "new"),
        "detached-publication-replaced": ("remove-detached-body", 2, "other"),
        "incomplete-fork": ("verify-fork-inventory", 2, "subset"),
        "substituted-primary": ("verify-repair-inventory", 2, "other"),
    }
    for name, (kind, field, value) in replacements.items():
        altered = [event.copy() for event in events]
        index = positions[kind]
        altered[index][field] = value
        check_residence_trace(args, scratch, f"tlc-residence-authorities-{name}", altered, index, extended=True)

    live_upload = [event.copy() for event in events]
    upload = positions["finish-body-upload"]
    grant = positions["grant-detached-body"]
    live_upload[upload:grant + 1] = [events[positions["drain-body-read"]], events[grant], events[upload]]
    check_residence_trace(args, scratch, "tlc-residence-detached-upload", live_upload, upload + 1, extended=True)

    late_write = [event.copy() for event in events]
    index = positions["refuse-transport-answer"]
    late_write[index] = events[positions["handoff-transport-answer"]].copy()
    late_write[index][1] = events[positions["advance-transport-time"]][1]
    check_residence_trace(args, scratch, "tlc-residence-authorities-write-after-deadline", late_write, index, extended=True)

    external = [event.copy() for event in events]
    index = positions["attempt-outcome"]
    external[index][1:3] = [3, "external"]
    external[index][5] = 2
    check_residence_trace(args, scratch, "tlc-residence-authorities-external-clamp", external, extended=True)
    external[index][5] = 3
    check_residence_trace(args, scratch, "tlc-residence-authorities-unclamped", external, index, extended=True)

    for kind, field, value in (
        ("capture-fresh", "loglet", "unknown-ensemble"),
        ("capture-fresh", "decision", "other-prefix"),
        ("authorize-version", "recovery_root", "other-closure"),
        ("revoke-key", "key_slot", "different-key"),
        ("remove-version", "publication", {"key": "outside", "version": "replacement", "epoch": 0}),
        ("copy-fork", "destination", "another-fork"),
        ("collect-receipt", "attempt", "other-attempt"),
    ):
        altered = deepcopy(observed)
        altered["events"][positions[kind]][field] = value
        try:
            project(altered)
        except ValueError as error:
            if f"observation {positions[kind] + 1}:" not in str(error):
                raise
        else:
            raise ValueError(f"the trace projection accepted a substituted {field}")


def verify_alloy(args, scratch):
    path = Path("verification/alloy/Reclamation.als")
    source = clone_file(path, scratch)
    out = args.evidence / "alloy"
    log = run_case(
        [args.java, "-jar", args.alloy, "exec", "-o", str(out), "-c", "*", "-t", "json", source.name],
        source.parent, args.evidence, "alloy",
    )
    if log.returncode:
        raise ValueError("Alloy failed to run")
    commands = json.loads((out / "receipt.json").read_text())["commands"]
    witnessed = {name: bool(command.get("solution")) for name, command in commands.items()}
    if witnessed != {"SurvivingReferences": False, "FirstRemovalIsEnough": True, "SharedFileSurvives": True}:
        raise ValueError(f"Unexpected Alloy search outcomes: {witnessed}")
    print("alloy: last-reference invariant holds in scope 4, control and shared-file witness found")


def verify_maude(args, scratch):
    model = clone_file(Path("verification/maude/Resolution.maude"), scratch)
    log = run_case(
        [args.maude, "-no-banner", "-no-advise", str(model)], model.parent, args.evidence, "maude",
    )
    outcomes = re.findall(r"^(No solution\.|Solution 1 \(state \d+\))", log.stdout, re.M)
    if (
        log.returncode or "Warning:" in log.stderr
        or outcomes[:2] != ["No solution.", "No solution."]
        or len(outcomes) != 3 or not outcomes[-1].startswith("Solution 1")
    ):
        raise ValueError(f"Unexpected Maude search outcomes: {outcomes}")
    print("maude: serialized and validated models hold, blind model has a counterexample")


def verify_mcrl2(args, scratch):
    model = Path("verification/mcrl2/CheckpointDiscovery.mcrl2")
    impl = "init hide({select_candidate, read_root, read_table}, Discover(no_block));"
    usable = "advertised(offer) != no_block && position(advertised(offer)) > position(previous)"
    stays = "previous != no_block && position(advertised(offer)) <= position(previous)"
    variants = {
        "contract": [(impl, "init Contract(no_block);")],
        "baseline": [],
        "fail-fast": [
            ("Refresh(previous: Candidate) = Discover(previous);",
             "Refresh(previous: Candidate) = unavailable . delta;"),
        ],
        "retry-same": [
            (usable, usable.replace(" > ", " >= ")),
            (stays, "previous != no_block && "
             "(advertised(offer) == no_block || position(advertised(offer)) < position(previous))"),
        ],
        "reset-on-empty": [
            ("previous == no_block && advertised(offer) == no_block", "advertised(offer) == no_block"),
            (stays, "previous != no_block && advertised(offer) != no_block && "
             "position(advertised(offer)) <= position(previous)"),
        ],
    }
    systems = {}
    for name, mutations in variants.items():
        case = f"mcrl2-checkpoint-{name}"
        directory = scratch / case
        source = clone_file(model, directory)
        for find, replacement in mutations:
            replace_once(source, find, replacement)
        linear = run_case([args.mcrl22lps, str(source), "checkpoint.lps"],
                          directory, args.evidence, f"{case}-linear")
        if linear.returncode:
            raise ValueError(f"{case}: linearization failed")
        automaton = args.evidence / f"{case}.aut"
        generated = run_case([args.lps2lts, "checkpoint.lps", str(automaton)],
                              directory, args.evidence, f"{case}-states")
        if generated.returncode or not automaton.is_file():
            raise ValueError(f"{case}: state-space generation failed")
        systems[name] = automaton
        if name == "contract":
            continue
        comparison = [args.ltscompare]
        counterexample = args.evidence / f"{case}.mcf"
        if name == "baseline":
            comparison.append("--equivalence=dpbranching-bisim")
        else:
            comparison.extend(["--equivalence=branching-bisim", "--counter-example",
                               f"--counter-example-file={counterexample}"])
        checked = run_case(
            [*comparison, str(systems["contract"]), str(automaton)],
            directory, args.evidence, f"{case}-compare",
        )
        expected = "true" if name == "baseline" else "false"
        if checked.returncode or checked.stdout.strip() != expected:
            raise ValueError(f"{case}: expected {expected}, observed {checked.stdout.strip()}")
        if name != "baseline" and (not counterexample.is_file() or "observed(" not in counterexample.read_text()):
            raise ValueError(f"{case}: expected a distinguishing formula over observations")
        print(f"{case}: {'equivalent to the checkpoint contract' if name == 'baseline' else 'negative control distinguished'}")


def verify_hyperltl(args, scratch):
    model = Path("verification/hyperltl/CheckpointRecovery.smv")
    property_path = Path("verification/hyperltl/CheckpointRecovery.hltl")
    reachable = Path("verification/hyperltl/CheckpointRecoveryReachable.hltl")
    cases = (
        ("baseline", property_path, None, "SAT", False),
        ("reachable", reachable, None, "SAT", True),
        ("fail-fast", property_path, (
            "phase = refresh                                               : read_root;",
            "phase = refresh                                               : failed;",
        ), "UNSAT", True),
        ("stale-refresh", property_path, (
            "phase = refresh               : stable_head;",
            "phase = refresh               : candidate;",
        ), "UNSAT", True),
    )
    for name, law, mutation, expected, needs_witness in cases:
        case = f"hyperltl-checkpoint-{name}"
        directory = scratch / case
        source = clone_file(model, directory)
        formula = clone_file(law, directory)
        if mutation:
            replace_once(source, *mutation)
        checked = run_case([args.autohyper, "--nusmv", "--witness", str(source), str(formula)],
                           directory, args.evidence, case)
        verdicts = [line for line in checked.stdout.splitlines() if line in {"SAT", "UNSAT"}]
        if checked.returncode or verdicts != [expected]:
            raise ValueError(f"{case}: expected {expected}, observed {verdicts}")
        if needs_witness and not all(marker in checked.stdout for marker in ("Witnesses", "\nA: ", "\nB: ")):
            raise ValueError(f"{case}: no two-run witness")
        print(f"{case}: {expected}")


def capture_production(source):
    source.mkdir()
    subprocess.run(["git", "diff", "--exit-code", "HEAD", "--", "rust"], cwd=ROOT, check=True)
    paths = ["rust", "core", "api", "modules", "src", "verification"]
    with subprocess.Popen(["git", "archive", "--format=tar", "HEAD", *paths], cwd=ROOT, stdout=subprocess.PIPE) as git:
        with tarfile.open(fileobj=git.stdout, mode="r|") as archive:
            archive.extractall(source, filter="data")
        if git.wait():
            raise ValueError("Could not capture the production source at HEAD")


def verify_replica_boundary(args, source):
    driver = source / "rust/crates/replication/src/driver.rs"
    original = driver.read_bytes()
    anchor = "        let observed_term = record.envelope.term;"
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    controls = {
        "baseline": None,
        "forge": ("        let _forged = AdmittedReplica(record.clone());", "E0423"),
        "apply-raw": ("        if false { self.apply_admitted(record.clone()).await?; }", "E0308"),
    }
    for name, control in controls.items():
        driver.write_bytes(original)
        if control:
            replace_once(driver, anchor, f"{anchor}\n{control[0]}")
        log = run_case(
            ["cargo", "check", "--locked", "-p", "rtdb-replication", "--message-format=json"],
            source / "rust", args.evidence, f"replica-boundary-{name}", env,
        )
        messages = [json.loads(line) for line in log.stdout.splitlines() if line.startswith("{")]
        errors = [item["message"] for item in messages
                  if item.get("reason") == "compiler-message" and item["message"]["level"] == "error"]
        expected = [control[1]] if control else []
        observed = [item["code"]["code"] if item["code"] else None for item in errors]
        if bool(log.returncode) != bool(control) or observed != expected:
            raise ValueError(f"replica-boundary-{name}: expected {expected}, observed {observed}")
        if control and not any(
            span["is_primary"] and span["file_name"].endswith("replication/src/driver.rs")
            for span in errors[0]["spans"]
        ):
            raise ValueError(f"replica-boundary-{name}: wrong failure site")
        print(f"replica-boundary-{name}: {'rejected with ' + control[1] if control else 'compiled'}")
    driver.write_bytes(original)


def verify_checkpoint_replay(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    command = ["cargo", "test", "--locked", "-p", "rtdb-conformance", "--test", "node_faults"]
    baseline = run_case(
        [*command, "--test", "recovery"], source / "rust", args.evidence, "rust-checkpoint-baseline", env,
    )
    overlapping_collection = (
        "recovery_advances_after_collection_of_the_listed_checkpoint",
        "recovery_advances_after_collection_of_a_selected_table_block",
    )
    follower_leases = (
        "a_follower_cursor_keeps_its_files_while_its_lease_lasts",
        "a_follower_cursor_past_its_lease_is_refused_before_reading_collected_files",
    )
    if (
        baseline.returncode
        or not all(f"{count} passed; 0 failed" in baseline.stdout for count in (1, 8))
        or not all(f"{test} ... ok" in baseline.stdout for test in
                   ("recovery_preserves_queries_through_tiered_publication", *overlapping_collection, *follower_leases))
    ):
        raise ValueError("checkpoint replay baseline failed")
    blocks = source / "rust/crates/replication/src/blocks.rs"
    original = blocks.read_bytes()
    table_write = "            self.store.put(&ObjectKey::new(entry.slug.block_key(index)?)?, bytes).await?;\n"
    table_writes = """        for entry in table_catalog.entries() {
            check_cancelled(cancellation)?;
            let block = table_blocks.get(&entry.table).ok_or_else(|| invalid("Recorded table has no block metadata"))?;
            self.store.put(&ObjectKey::new(entry.slug.block_key(index)?)?, Bytes::from(block.encode())).await?;
        }
"""
    root_write = "        self.store.put(&key, Bytes::from(catalog.encode_for_publication())).await?;\n"
    test = "recovery_reads_the_complete_checkpoint_if_interrupted_after_putting_the_root"
    try:
        replace_once(blocks, table_write, "")
        replace_once(blocks, root_write, root_write + table_writes)
        checked = run_case(
            [*command, test, "--", "--exact"], source / "rust", args.evidence, "rust-checkpoint-root-first", env,
        )
    finally:
        blocks.write_bytes(original)
    if (
        checked.returncode != 101
        or f"{test} ... FAILED" not in checked.stdout
        or "checkpoint could not open after After interruption: rtdb.storage/missing-object" not in checked.stdout
        or "0 passed; 1 failed" not in checked.stdout
    ):
        raise ValueError("root-first mutation did not fail at checkpoint startup")
    missing = 'Err(error) if refresh && error.code == "rtdb.storage/missing-object" => {'
    try:
        replace_once(blocks, missing, missing.replace("if ", "if false && ", 1))
        collected = run_case(
            [*command, "recovery_advances_after_collection"], source / "rust",
            args.evidence, "rust-checkpoint-no-discovery-refresh", env,
        )
        if (
            collected.returncode != 101
            or not all(f"{test} ... FAILED" in collected.stdout for test in overlapping_collection)
            or collected.stdout.count("recovery could not use the newer checkpoint: rtdb.storage/missing-object") != 2
            or "0 passed; 2 failed" not in collected.stdout
        ):
            raise ValueError("disabling refresh did not fail both collection replay cases")
    finally:
        blocks.write_bytes(original)
    print("rust-checkpoint-replay: nine tests passed, root-first and fail-fast mutations rejected")


def verify_checkpoint_table_manifest_replay(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    exact = ["cargo", "test", "--locked", "-p"]
    registry = "a_table_block_manifest_covers_exactly_the_recorded_oids"
    table = "driver::tests::a_checkpoint_manifest_refuses_a_different_tables_valid_metadata"
    format_command = [*exact, "rtdb-format", "--test", "catalog_retention", registry, "--", "--exact"]
    read_command = [*exact, "rtdb-replication", "--lib", table, "--", "--exact"]
    format_path = "rust/crates/format/src/catalog.rs"
    read_path = "rust/crates/replication/src/blocks.rs"
    cases = {
        "registry": (format_command, registry, None),
        "recovery": (read_command, table, None),
        "bound-by-count-only": (format_command, registry, (
            format_path, "|| entries.iter().any(|entry| digests.get(&entry.oid).is_none_or(|digest| digest.len() != 32))", "",
            "the manifest must cover exactly the table OIDs with SHA-256 digests",
        )),
        "write-unbound-digest": (read_command, table, (
            read_path, "sha256_by_oid.insert(entry.oid, Sha256::digest(&bytes).to_vec());",
            "sha256_by_oid.insert(entry.oid, vec![0; 32]);",
            "a newly published root commits to the bytes written for each table OID",
        )),
        "accept-substituted-table": (read_command, table, (
            read_path, "if !block.matches_table_block(entry.oid, &rtdb_format::catalog::publication_digest(lease.as_slice())) {",
            "if false && !block.matches_table_block(entry.oid, &rtdb_format::catalog::publication_digest(lease.as_slice())) {",
            "recovery must refuse mismatched table metadata even when it decodes",
        )),
    }
    for name, (command, test, control) in cases.items():
        if control:
            relative, before, after, failure = control
            path = source / relative
            original = path.read_bytes()
            try:
                replace_once(path, before, after)
                checked = run_case(command, source / "rust", args.evidence, f"rust-table-manifest-{name}", env)
            finally:
                path.write_bytes(original)
            if (checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or failure not in checked.stdout or "0 passed; 1 failed" not in checked.stdout):
                raise ValueError(f"table manifest control {name} missed its declared assertion")
        else:
            checked = run_case(command, source / "rust", args.evidence, f"rust-table-manifest-{name}", env)
            if checked.returncode or f"{test} ... ok" not in checked.stdout or "1 passed; 0 failed" not in checked.stdout:
                raise ValueError(f"table manifest baseline {name} failed")
    print("rust-table-manifest: both replays passed and three manifest controls failed")


def capture_inventory_replay(args, source, label, command, test, env, wanted):
    with tempfile.TemporaryDirectory(prefix="rtdb-inventory-replay-") as temporary:
        path = Path(temporary) / "inventory.jsonl"
        result = run_case(command, source / "rust", args.evidence, label, env | {"RTDB_RESIDENCE_TRACE_PATH": str(path)})
        if result.returncode or f"{test} ... ok" not in result.stdout:
            raise ValueError(f"{label}: native fixture did not complete")
        events = [json.loads(line) for line in path.read_text().splitlines()]
        shutil.copyfile(path, args.evidence / f"{label}.jsonl")
    captures = [[event for event in events if event["event"] == kind] for kind in wanted]
    verify_joined([[event for event in events if event["event"] in wanted]])
    verify_joined(captures)
    return captures


def reject_inventory_replay(label, captures, message):
    try:
        verify_joined(captures)
    except ValueError as error:
        if message not in str(error):
            raise
    else:
        raise ValueError(f"{label}: expected rejection for {message}")


def capture_retained_inventory(args, source, label, command, test, env):
    import copy

    captures = capture_inventory_replay(args, source, label, command, test, env, sorted(REPAIR_INVENTORY))
    repaired = copy.deepcopy(captures)
    event = next(event for capture in repaired for event in capture if event["event"] == "repair-inventory-verified")
    event["inventory"][0] ^= 1
    event["observed_inventory"][0] ^= 1
    reject_inventory_replay(label, repaired, "repair verification lacks its durable enrollment")
    reject_inventory_replay(label, [capture for capture in captures if capture[0]["event"] != "repair-inventory-verified"],
                            "repair replay lacks its verified staged inventory")


def verify_retained_repair(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "an_installed_repair_base_keeps_older_targets_and_offloaded_replay_through_collection"
    command = ["cargo", "test", "--locked", "-p", "rtdb-node", "--test", "native", test, "--", "--exact"]
    capture_retained_inventory(args, source, "rust-retained-repair-baseline", command, test, env)
    guard = source / "rust/crates/replication/src/repair.rs"
    original = guard.read_bytes()
    try:
        replace_once(guard, "if !repair_decision::matches_retained_boundary(retained_anchor.map(|anchor| anchor.boundary.0), after.0) {",
                     "if false && !repair_decision::matches_retained_boundary(retained_anchor.map(|anchor| anchor.boundary.0), after.0) {")
        weakened = run_case(command, source / "rust", args.evidence, "rust-retained-repair-ignore-boundary", env)
    finally:
        guard.write_bytes(original)
    if (weakened.returncode != 101 or f"{test} ... FAILED" not in weakened.stdout
        or "a retained base must bind the boundary of the detached export" not in weakened.stdout):
        raise ValueError("the retained repair replay accepted the weakened boundary check")
    print("rust-retained-repair: replay passed and bypassing the boundary check failed")


def verify_replayed_reset(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "retained_reset_recovers_compacted_base_and_missing_l0_suffix_in_place"
    command = ["cargo", "test", "--locked", "-p", "rtdb-node", "--test", "native", test, "--", "--exact"]
    capture_retained_inventory(args, source, "rust-replayed-reset-baseline", command, test, env)
    path = source / "rust/crates/replication/src/repair.rs"
    original = path.read_bytes()
    try:
        replace_once(path, "for entry in self.tables.entries() {",
                     "for entry in self.tables.entries().take(0) {")
        weakened = run_case(command, source / "rust", args.evidence, "rust-replayed-reset-unpublished-files", env)
    finally:
        path.write_bytes(original)
    if (weakened.returncode != 101 or f"{test} ... FAILED" not in weakened.stdout
        or "assertion failed: missing_data.is_file()" not in weakened.stdout):
        raise ValueError("the retained-base reset did not detect missing replacement files")
    print("rust-replayed-reset: replay passed and missing replacement files failed")


def verify_reset_retirement(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "compactor_reset_preserves_l0_history_and_resumes_retirement_after_reader_drain"
    command = ["cargo", "test", "--locked", "-p", "rtdb-node", "--test", "native", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-reset-retirement-baseline", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
        raise ValueError("the reset retirement replay did not pass")
    path = source / "rust/crates/node/src/operations.rs"
    original = path.read_bytes()
    try:
        replace_once(path, "if store.defers_trie_releases() {", "if false && store.defers_trie_releases() {")
        weakened = run_case(command, source / "rust", args.evidence, "rust-reset-retirement-bypass-ledger", env)
    finally:
        path.write_bytes(original)
    if (weakened.returncode != 101 or f"{test} ... FAILED" not in weakened.stdout
        or "assertion failed: storage_root.join(key.as_str()).is_file()" not in weakened.stdout):
        raise ValueError("the reset retirement replay did not detect direct deletion under a held catalog")
    print("rust-reset-retirement: replay passed and direct deletion under a held catalog failed")


def verify_checkpoint_replay_closure(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    cargo = ["cargo", "test", "--locked", "-p"]
    catalog = [*cargo, "rtdb-format", "--test", "catalog_retention"]
    inventory = "replay_closure_preserves_l0_inputs_and_usable_artefacts"
    catalog_path = "rust/crates/format/src/catalog.rs"
    inventory_failure = "replay closure must include retained L0 and one copy per usable artefact"
    cases = (
        ("inventory", catalog, inventory, None),
        ("omit-retained-source", catalog, inventory, (
            catalog_path, "if state == TrieState::Garbage && (contents == CheckpointContents::Primary || trie.level() != 0) { continue; }",
            "if state == TrieState::Garbage { continue; }", inventory_failure,
        )),
        ("omit-artefact", catalog, inventory, (
            catalog_path, "files.insert(slug.recorded_artefact_key(&trie, record)?);", "",
            inventory_failure,
        )),
    )
    for name, command, test, control in cases:
        invocation = [*command, test, "--", "--exact"]
        label = f"rust-checkpoint-replay-closure-{name}"
        if not control:
            checked = run_case(invocation, source / "rust", args.evidence, label, env)
            if checked.returncode or f"{test} ... ok" not in checked.stdout or "1 passed; 0 failed" not in checked.stdout:
                raise ValueError(f"checkpoint replay closure baseline {name} failed")
            continue
        relative, before, after, failure = control
        path = source / relative
        original = path.read_bytes()
        try:
            replace_once(path, before, after)
            checked = run_case(invocation, source / "rust", args.evidence, label, env)
        finally:
            path.write_bytes(original)
        if (checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
            or failure not in checked.stdout or "0 passed; 1 failed" not in checked.stdout):
            raise ValueError(f"checkpoint replay closure control {name} missed its declared assertion")
    print("rust-checkpoint-replay-closure: three replays passed and four controls failed")


def verify_published_checkpoint_replay(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    command = ["cargo", "test", "--locked", "-p", "rtdb-replication", "--lib"]
    test = "driver::tests::hosted_checkpoint_recovery_preserves_its_admitted_journal_boundary"
    witness = "driver::tests::hosted_checkpoint_recovery_can_use_a_later_boundary_after_prefix_collection"
    for name, case in (("baseline", test), ("advance-witness", witness)):
        checked = run_case([*command, case, "--", "--exact"], source / "rust",
                           args.evidence, f"rust-published-checkpoint-{name}", env)
        if checked.returncode or f"{case} ... ok" not in checked.stdout or "1 passed; 0 failed" not in checked.stdout:
            raise ValueError(f"the hosted checkpoint replay {name} failed")

    blocks = "rust/crates/replication/src/blocks.rs"
    step = "rust/crates/replication/src/checkpoint_discovery.rs"
    controls = {
        "changed-exact-boundary": (
            step, "Some(boundary) if loaded_block == published_block => boundary == published_boundary,",
            "Some(_) if loaded_block == published_block => true,",
            "the exact snapshot must match the boundary the directory admitted",
        ),
        "foreign-epoch": (
            blocks, ".map(|position| position.after_offset(self.boundary.epoch()))",
            ".map(|position| position.offset())",
            "a replay retry must reject a successor from a different journal",
        ),
        "forget-retry-anchor": (
            blocks, "let published = recovered.published_checkpoint;",
            "let published = None;",
            "a replay retry must reject a successor from a different journal",
        ),
        "open-wrong-journal": (
            blocks, "if recovered.published_checkpoint.is_some_and(|checkpoint| checkpoint.boundary.epoch() != logs.replica_epoch) {",
            "if false && recovered.published_checkpoint.is_some_and(|checkpoint| checkpoint.boundary.epoch() != logs.replica_epoch) {",
            "the admitted snapshot cannot be installed against a different replica journal",
        ),
    }
    for name, (relative, before, after, failure) in controls.items():
        path = source / relative
        original = path.read_bytes()
        try:
            replace_once(path, before, after)
            checked = run_case([*command, test, "--", "--exact"], source / "rust", args.evidence,
                               f"rust-published-checkpoint-{name}", env)
            if (checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or failure not in checked.stdout or "0 passed; 1 failed" not in checked.stdout):
                raise ValueError(f"hosted checkpoint control {name} missed its declared assertion")
        finally:
            path.write_bytes(original)
    print("rust-published-checkpoint: both replays passed and four journal controls failed")


def verify_checkpoint_trie_retention(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    test = "collection_preserves_live_and_pending_tries_of_the_installed_checkpoint_until_replaced"
    command = ["cargo", "test", "--locked", "-p", "rtdb-maintenance", "--test", "gc", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-checkpoint-trie-retention-baseline", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
        raise ValueError("native retention of the installed checkpoint's tries failed")

    partition = source / "rust/crates/index/src/partition.rs"
    original = partition.read_bytes()
    try:
        replace_once(partition, "self.current.checkpoint_tries.as_ref().is_some_and(|checkpoint| checkpoint.requires(table, key))",
                     "false")
        checked = run_case(command, source / "rust", args.evidence, "rust-checkpoint-trie-retention-ignore-checkpoint", env)
        if (
            checked.returncode != 101
            or f"{test} ... FAILED" not in checked.stdout
            or "an installed checkpoint still needs both tries" not in checked.stdout
            or "0 passed; 1 failed" not in checked.stdout
        ):
            raise ValueError("omitting the installed checkpoint did not fail the collection test")
    finally:
        partition.write_bytes(original)
    print("rust-checkpoint-trie-retention: native dependency test passed, ignoring the checkpoint failed")


def verify_trie_removal_readback(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "driver::tests::trie_removal_receipt_waits_for_the_installed_catalog_cut"
    command = ["cargo", "test", "--locked", "-p", "rtdb-replication", "--lib", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-trie-removal-readback-baseline", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
        raise ValueError("native acknowledgement did not wait for the installed prefix")

    driver = source / "rust/crates/replication/src/driver.rs"
    original = driver.read_bytes()
    try:
        replace_once(driver,
                     "leader.trie_removals.push(AppliedTrieRemoval { sequence, position: record.metadata.position, deletions, _record: record });",
                     "complete_record(&mut leader.pending, Some(sequence), Ok(Applied::TrieRemoval(record.metadata.position)));")
        checked = run_case(command, source / "rust", args.evidence, "rust-trie-removal-readback-early", env)
        if (checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
            or "trie removal replied before the installed prefix" not in checked.stdout
            or "0 passed; 1 failed" not in checked.stdout):
            raise ValueError("an early receipt did not fail at the installed-prefix assertion")
    finally:
        driver.write_bytes(original)
    print("rust-trie-removal-readback: installed receipt passed, early receipt failed")


def verify_durable_trie_retirement(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "durable_retirement_intents_survive_writer_stop_on_both_sides_of_installation"
    command = ["cargo", "test", "--locked", "-p", "rtdb-maintenance", "--test", "gc", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-trie-retirement-intent-baseline", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
        raise ValueError("native restart failed to recover the staged retirement")

    journal = "rust/crates/maintenance/src/retirement_intent.rs"
    collector = "rust/crates/maintenance/src/gc.rs"
    controls = {
        "skip-stage": (journal, "store.put(&pending.intent, pending.encoded.clone()).await?;", "",
                       "retirement intent was not durable before publication"),
        "skip-replay": (journal, "if keys.iter().all(|key| !view.retains_trie(&pending.plan.table, key)) {",
                        "if false && keys.iter().all(|key| !view.retains_trie(&pending.plan.table, key)) {",
                        "the successor must confirm the staged removal"),
        "omit-files": (journal, "tries: keys.iter().map(TrieKey::to_string).collect(), files };",
                       "tries: keys.iter().map(TrieKey::to_string).collect(), files: Vec::new() };",
                       "the staged intent must include the file plan"),
        "drop-before-floor": (journal, "if store.advance_catalog_floor(cut).await? {",
                              "if { store.advance_catalog_floor(cut).await?; true } {",
                              "a hold blocking the floor keeps the intent durable"),
        "early-release": (collector, "if !deferred {\n                let results = stream::iter(trie_files)",
                          "if true {\n                let results = stream::iter(trie_files)",
                          "a hosted file cannot be released before its receipt"),
        "abandon-partial-release": (journal, "release.queue(store, &self.receipt, self.receipt_bytes(installed)).await?;",
                                    "let _ = release.queue(store, &self.receipt, self.receipt_bytes(installed)).await;",
                                    "a failed hosted release keeps the file plan durable"),
        "release-metadata-first": ("rust/crates/format/src/trie_retirement.rs", 'Some("meta") => 2,',
                                   'Some("meta") => 0,',
                                   "artefact and data releases precede metadata"),
    }
    for name, (relative, before, after, failure) in controls.items():
        path = source / relative
        original = path.read_bytes()
        try:
            replace_once(path, before, after)
            checked = run_case(command, source / "rust", args.evidence, f"rust-trie-retirement-intent-{name}", env)
            if (checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or failure not in checked.stdout or "0 passed; 1 failed" not in checked.stdout):
                raise ValueError(f"trie retirement control {name} did not fail at its declared assertion")
        finally:
            path.write_bytes(original)
    print("rust-trie-retirement-intent: restart passed, early release and six weakened journal rules failed")


def verify_trie_naming_epoch(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "a_delayed_notice_removes_or_adopts_only_its_named_incarnation"
    command = ["cargo", "test", "--locked", "-p", "rtdb-index", "--test", "catalogs", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-naming-epoch-baseline", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
        raise ValueError("the trie catalog did not preserve its naming epoch under delayed notices")

    controls = {
        "old-publication": ("partition.rs",
                            "tries.iter().filter(|trie| trie.key.level() == 0 || trie.key.epoch() == epoch)",
                            "tries.iter()",
                            "a delayed publication from before reset must not be adopted"),
        "old-removal": ("trie_catalog.rs", "trie.key == *key && matches!(trie.state, TrieState::Garbage { .. })",
                        "matches!(trie.state, TrieState::Garbage { .. })",
                        "a delayed retirement must preserve the replacement"),
    }
    for name, (file, before, after, failure) in controls.items():
        path = source / "rust/crates/index/src" / file
        original = path.read_bytes()
        try:
            replace_once(path, before, after)
            checked = run_case(command, source / "rust", args.evidence, f"rust-naming-epoch-{name}", env)
            if (checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or failure not in checked.stdout or "0 passed; 1 failed" not in checked.stdout):
                raise ValueError(f"naming epoch control {name} did not fail at its declared assertion")
        finally:
            path.write_bytes(original)
    print("rust-naming-epoch: delayed notices passed, both controls failed")


def verify_compaction_publication_versions(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    cases = (
        ("publication_versions_come_from_the_acknowledgement_or_verified_existing_bytes",
         ["-p", "rtdb-storage", "--features", "remote", "--test", "remote_lifetime"], "publication-read",
         "rust/crates/storage/src/remote.rs", "        Ok(version)\n    }\n\n    async fn publication_confirmed",
         "        Ok(self.client.head(&self.path(key)).await.map_err(|error| provider_error(key, error))?.version)\n    }\n\n    async fn publication_confirmed",
         "the same read must supply the body and version"),
        ("retirement_binds_only_the_same_version_the_catalog_published",
         ["-p", "rtdb-maintenance", "--test", "gc"], "retirement-version-match",
         "rust/crates/maintenance/src/retirement_intent.rs",
         "published.as_ref().is_some_and(|expected| *expected == PublishedObjectVersion::from(observed.clone()))",
         "published.is_some()", "an observed replacement cannot stand in for the catalog's publication"),
        ("a_groups_artefacts_go_only_with_the_last_member_the_catalog_holds",
         ["-p", "rtdb-maintenance", "--test", "gc"], "group-publication-match",
         "rust/crates/maintenance/src/gc.rs",
         "versions.all(|version| version == Some(first)).then_some(first)", "Some(first)",
         "differing member publications cannot bind the group file"),
    )
    for test, selection, name, file, before, after, failure in cases:
        command = ["cargo", "test", "--locked", *selection, test, "--", "--exact"]
        baseline = run_case(command, source / "rust", args.evidence, f"rust-{name}-baseline", env)
        if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
            raise ValueError(f"{name}: native baseline did not pass")
        path = source / file
        original = path.read_bytes()
        try:
            replace_once(path, before, after)
            checked = run_case(command, source / "rust", args.evidence, f"rust-{name}-control", env)
            if (checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or failure not in checked.stdout or "0 passed; 1 failed" not in checked.stdout):
                raise ValueError(f"{name}: mutation did not fail at its declared assertion")
        finally:
            path.write_bytes(original)
        print(f"rust-{name}: publication baseline passed, weakened binding failed")


def verify_s3_object_version(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "tests::retirement_observation_accepts_only_exact_version_ids"
    command = ["cargo", "test", "--locked", "-p", "rtdb-s3", "--lib", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-s3-object-version-baseline", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
        raise ValueError("the S3 adapter did not observe the expected version IDs")

    adapter = source / "rust/crates/storage/src/remote.rs"
    original = adapter.read_bytes()
    try:
        replace_once(adapter, ".filter(|version| valid_object_version(version.as_bytes()))", "")
        checked = run_case(command, source / "rust", args.evidence, "rust-s3-object-version-bypass", env)
        if (checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
            or "retirement observation returned an unusable provider version" not in checked.stdout
            or "0 passed; 1 failed" not in checked.stdout):
            raise ValueError("bypassing version validation did not fail at the expected assertion")
    finally:
        adapter.write_bytes(original)
    print("rust-s3-object-version: loopback HEAD passed, bypassing validation failed")


def verify_s3_exact_retirement(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "versions::tests::an_exact_version_retires_only_when_the_fresh_inventory_confirms_absence"
    command = ["cargo", "test", "--locked", "-p", "rtdb-s3", "--features", "versioning", "--lib", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-s3-exact-retirement-baseline", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
        raise ValueError("the exact S3 retirement replay did not pass")

    adapter = source / "rust/crates/s3/src/versions.rs"
    original = adapter.read_bytes()
    controls = {
        "trust-delete-reply": (
            "if self.contains_version(path.as_ref(), &observed.version).await? {",
            "if false {", "a delete reply alone must not settle retirement",
        ),
        "forget-request-version": (
            ".key(path.as_ref()).version_id(&observed.version)",
            ".key(path.as_ref())", 'right: Some("old+/=")',
        ),
        "accept-partial-inventory": (
            "Some(true) => {},\n                None => return Err(unavailable(\"S3 omitted",
            "Some(true) => return Ok(false),\n                None => return Err(unavailable(\"S3 omitted",
            "an incomplete inventory must not settle retirement",
        ),
        "trust-version-without-key": (
            "if listed_key == key && listed_version == version {", "if listed_version == version {",
            "pagination must bind the key and version together",
        ),
    }
    for name, (before, after, expected) in controls.items():
        try:
            replace_once(adapter, before, after)
            checked = run_case(command, source / "rust", args.evidence, f"rust-s3-exact-retirement-{name}", env)
            if (checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or expected not in checked.stdout or "0 passed; 1 failed" not in checked.stdout):
                raise ValueError(f"{name}: the exact retirement control did not fail at its declared assertion")
        finally:
            adapter.write_bytes(original)
    print("rust-s3-exact-retirement: loopback replay passed and four controls failed as expected")


def verify_replay_prefix(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    test = "startup_selects_a_newer_checkpoint_when_its_initial_replica_prefix_was_trimmed"
    command = ["cargo", "test", "--locked", "-p", "rtdb-node", "--test", "native", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-replay-prefix-baseline", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
        raise ValueError("native checkpoint selection after replica prefix trimming failed")

    database = source / "rust/crates/node/src/database.rs"
    original = database.read_bytes()
    gate = "let recovered = if self.options.replication.enabled {"
    try:
        replace_once(database, gate, gate.replace("if self", "if false && self"))
        checked = run_case(command, source / "rust", args.evidence, "rust-replay-prefix-skip-admission", env)
        if (
            checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
            or "startup completed before admitting its replica cursor" not in checked.stdout
            or "0 passed; 1 failed" not in checked.stdout
        ):
            raise ValueError("skipping cursor admission did not fail during replay startup")
    finally:
        database.write_bytes(original)
    driver = source / "rust/crates/replication/src/driver.rs"
    original = driver.read_bytes()
    try:
        replace_once(driver, "let replica_tail = recovered.take_replay_tail(&logs, read_position)?;",
                     "let replica_tail = None;")
        checked = run_case(command, source / "rust", args.evidence, "rust-replay-prefix-reopen-accepted-cursor", env)
        if (
            checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
            or "the driver must reuse startup's admitted cursor" not in checked.stdout
            or "0 passed; 1 failed" not in checked.stdout
        ):
            raise ValueError("reopening an admitted cursor did not fail the handoff assertion")
    finally:
        driver.write_bytes(original)
    print("rust-replay-prefix: checkpoint selection and same-cursor replay passed, both controls rejected")


def verify_native_trie_gc_retry(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "a_successor_retires_an_old_leaders_trie_only_after_its_query_finishes"
    command = ["cargo", "test", "--locked", "-p", "rtdb-node", "--test", "native", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-trie-gc-retry", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout:
        raise ValueError("trie collection must resume after the held query finishes")

    path = source / "rust/crates/node/src/database.rs"
    original = path.read_bytes()
    try:
        replace_once(path, "_ = trie_retry.tick(), if self.options.automatic_gc && region.is_some() => {",
                     "_ = trie_retry.tick(), if false => {")
        control = run_case(command, source / "rust", args.evidence, "rust-trie-gc-only-block-signals", env)
    finally:
        path.write_bytes(original)
    if (control.returncode != 101 or f"{test} ... FAILED" not in control.stdout
        or "the successor must finish the installed retirement after the query releases its hold" not in control.stdout):
        raise ValueError("the trie collection replay did not catch the lost retry after the last block")
    print("rust-trie-gc-retry: idle successor finished the installed retirement, and omitting retries was rejected")


def verify_native_transaction_catalog_hold(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": os.environ.get("CARGO_TARGET_DIR", str(ROOT / "target")),
        "CARGO_PROFILE_TEST_DEBUG": "0",
    }
    test = "resolver::tests::a_transaction_cursor_retains_its_catalog_until_dropped"
    command = ["cargo", "test", "--locked", "-p", "rtdb-tx", "--lib", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-transaction-catalog-hold", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout:
        raise ValueError("a transaction cursor must keep its catalog until drop")

    path = source / "rust/crates/index/src/snapshot.rs"
    original = path.read_bytes()
    try:
        marker = "        for (table, segment) in segments { next.layered"
        replace_once(path, marker, "        next.catalog_read = None;\n" + marker)
        control = run_case(command, source / "rust", args.evidence, "rust-transaction-cursor-without-hold", env)
    finally:
        path.write_bytes(original)
    if (control.returncode != 101 or f"{test} ... FAILED" not in control.stdout
        or "the transaction cursor must retain its catalog after resolution" not in control.stdout):
        raise ValueError("the transaction replay did not catch loss of the catalog hold in the transaction overlay")
    print("rust-transaction-catalog-hold: the active transaction and its cursor held the floor, and drop unblocked it")


def verify_catalog_replay(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    command = ["cargo", "test", "--locked", "-p", "rtdb-index", "--test", "catalogs"]
    historical = "a_checkpoint_preserves_pending_historical_promotion_for_each_block"
    complete = "four_iid_parts_promote_together_and_garbage_deletion_keeps_watermark_4946"
    overlap = "checkpoint_replay_preserves_overlapping_group_publication"
    baseline = run_case(command, source / "rust", args.evidence, "rust-catalog-baseline", env)
    if baseline.returncode or not all(f"{test} ... ok" in baseline.stdout for test in (historical, complete, overlap)):
        raise ValueError("catalog promotion or checkpoint replay baseline failed")

    restore = """            for (shard, value) in &state.shards {
                let (1, Some(recency), []) = (shard.level, shard.recency, shard.part.as_slice()) else { continue; };
                for (block, trie) in &value.tries {
                    if trie.state == TrieState::Nascent {
                        state.l1h_recencies.entry(*block).or_default().insert(recency);
                    }
                }
            }
"""
    controls = (
        (
            "forget-pending", "trie_catalog.rs", restore, historical,
            'left: {"l00-rc-b01", "l01-rc-b00"}',
        ),
        (
            "skip-last-bucket", "tiered_publication.rs", "\n        && is_usable(members[3], block)", complete,
            'left: {"l02-rc-p0-b00", "l02-rc-p1-b00", "l02-rc-p2-b00"}',
        ),
    )
    for name, file, find, test, expected in controls:
        path = source / "rust/crates/index/src" / file
        original = path.read_bytes()
        try:
            replace_once(path, find, "")
            checked = run_case(
                [*command, test, "--", "--exact"], source / "rust", args.evidence, f"rust-catalog-{name}", env,
            )
            if (
                checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or expected not in checked.stdout or "0 passed; 1 failed" not in checked.stdout
            ):
                raise ValueError(f"{name}: expected a failure at {test}")
        finally:
            path.write_bytes(original)
    print("rust-catalog-replay: checkpoint and promotion tests passed, both production mutations rejected")


def verify_system_time_replay(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    test = "catalog_transactions_advance_system_time_and_replay_in_order"
    command = ["cargo", "test", "--locked", "-p", "rtdb-node", "--test", "native", test, "--", "--exact"]
    baseline = run_case(command, source / "rust", args.evidence, "rust-system-time-baseline", env)
    if baseline.returncode or f"{test} ... ok" not in baseline.stdout or "1 passed; 0 failed" not in baseline.stdout:
        raise ValueError("native catalog clock and replay baseline failed")

    resolver = source / "rust/crates/tx/src/resolver.rs"
    original = resolver.read_bytes()
    decision = "system_time: self.smooth(log_time)? };\n        let (result, operation) = match verdict {"
    try:
        replace_once(resolver, decision, decision.replace("self.smooth(log_time)?", "log_time"))
        checked = run_case(command, source / "rust", args.evidence, "rust-system-time-raw-catalog-clock", env)
        if (
            checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
            or "catalog attach must advance past the previous transaction's time" not in checked.stdout
            or "Transaction key does not advance its predecessor" not in checked.stdout
            or "0 passed; 1 failed" not in checked.stdout
        ):
            raise ValueError("raw catalog clock mutation did not fail at the native attach")
    finally:
        resolver.write_bytes(original)
    print("rust-system-time-replay: catalog outcomes survive restart and the raw clock mutation is rejected")


def verify_merge_replay(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    test = "merge::tests::row_heap_matches_flatten_and_sort_without_losing_occurrences"
    command = ["cargo", "test", "--locked", "-p", "rtdb-maintenance", "--lib", test, "--", "--exact"]
    checked = run_case(command, source / "rust", args.evidence, "rust-merge-baseline", env)
    if checked.returncode or f"{test} ... ok" not in checked.stdout:
        raise ValueError("production merge did not agree with flatten-and-sort")

    merge_dir = source / "rust/crates/maintenance/src/merge"
    controls = (
        ("choose-later-child", "row_heap.rs", "precedes(right_key, child_key)", "precedes(child_key, right_key)",
         "merge order differs from sorting the input"),
        ("drop-final-row", "row_heap.rs", "if row == page_length {\n        let last", "if row.saturating_add(1) >= page_length {\n        let last",
         "merge did not consume every input occurrence"),
        ("return-first-coordinate", "row_heap.rs", "\n    result\n}", "\n    (result.0, 0)\n}",
         "merge skipped or repeated a row in a stream"),
        ("reverse-iid-bytes", "planner.rs", "u128::from_be_bytes", "u128::from_le_bytes",
         "Compaction page is not IID ascending and system-time descending"),
    )
    for name, file, find, replacement, expected in controls:
        source_file = merge_dir / file
        original = source_file.read_bytes()
        try:
            replace_once(source_file, find, replacement)
            checked = run_case(command, source / "rust", args.evidence, f"rust-merge-{name}", env)
            if (
                checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or expected not in checked.stdout or "0 passed; 1 failed" not in checked.stdout
            ):
                raise ValueError(f"{name}: expected a single failure at {test}")
        finally:
            source_file.write_bytes(original)
    print("rust-merge-replay: production heap agrees with flatten-and-sort, all four mutations rejected")


def verify_planner_replay(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    test = "mixed_trie_depths_preserve_every_row_in_the_requested_partition"
    command = ["cargo", "test", "--locked", "-p", "rtdb-maintenance", "--test", "merge", test, "--", "--exact"]
    checked = run_case(command, source / "rust", args.evidence, "rust-planner-baseline", env)
    if checked.returncode or f"{test} ... ok" not in checked.stdout:
        raise ValueError("native compaction did not preserve the requested row occurrences")

    maintenance = source / "rust/crates/maintenance/src"
    controls = (
        ("drop-coarse-page", "merge/planner.rs", "_ => children.push((segment, index)),", "_ => (),", "[]"),
        ("skip-recency-branch", "merge/planner.rs",
         "MetadataNode::RecencyBranch(children) => for (_, child) in children { expand(segment, *child, inputs, output); },",
         "MetadataNode::RecencyBranch(_) => (),", "[]"),
        ("skip-job-clip", "merge.rs", "if job.part.len() > task.path.len() { &job.part } else { &task.path }",
         "&task.path", "[1, 0]"),
    )
    for name, file, find, replacement, partition in controls:
        source_file = maintenance / file
        original = source_file.read_bytes()
        try:
            replace_once(source_file, find, replacement)
            checked = run_case(command, source / "rust", args.evidence, f"rust-planner-{name}", env)
            if (
                checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or f"compaction changed row occurrences for partition {partition}" not in checked.stdout
                or "0 passed; 1 failed" not in checked.stdout
            ):
                raise ValueError(f"{name}: expected the row oracle to reject partition {partition}")
        finally:
            source_file.write_bytes(original)
    print("rust-planner-replay: six partitions matched the row oracle, all three mutations rejected")


def verify_same_time_replay(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    test = "merge::tests::same_time_compaction_preserves_the_winning_put_or_delete_at_each_valid_time"
    command = ["cargo", "test", "--locked", "-p", "rtdb-maintenance", "--lib", test, "--", "--exact"]
    checked = run_case(command, source / "rust", args.evidence, "rust-same-time-baseline", env)
    if checked.returncode or f"{test} ... ok" not in checked.stdout:
        raise ValueError("native same-time resolution did not preserve the winning commands")

    merge = source / "rust/crates/maintenance/src/merge.rs"
    original = merge.read_bytes()
    controls = (
        ("keep-shadowed-fragment", "system_to >= event.system_from", "resolved same-time fragments overlap"),
        ("drop-visible-start", "system_to > event.system_from && event.valid_time.lower() != valid_from",
         "same-time resolution changed the winning command"),
    )
    for name, replacement, expected in controls:
        try:
            replace_once(merge, "system_to > event.system_from", replacement)
            checked = run_case(command, source / "rust", args.evidence, f"rust-same-time-{name}", env)
            if (
                checked.returncode != 101 or f"{test} ... FAILED" not in checked.stdout
                or expected not in checked.stdout or "0 passed; 1 failed" not in checked.stdout
            ):
                raise ValueError(f"{name}: expected the same-time oracle to reject the mutation")
        finally:
            merge.write_bytes(original)
    print("rust-same-time-replay: winners and non-overlap checked, both mutations rejected")

    history_test = "same_time_clipping_and_erase_preserve_the_surrounding_history"
    history_command = ["cargo", "test", "--locked", "-p", "rtdb-maintenance", "--test", "merge", history_test, "--", "--exact"]
    checked = run_case(history_command, source / "rust", args.evidence, "rust-compaction-history-baseline", env)
    if checked.returncode or f"{history_test} ... ok" not in checked.stdout:
        raise ValueError("native compaction changed historical query points")
    try:
        replace_once(merge, "buckets.entry(target).or_default().push(event);",
                     "if event.op != EventOp::Erase { buckets.entry(target).or_default().push(event); }")
        checked = run_case(history_command, source / "rust", args.evidence, "rust-compaction-history-drop-erase", env)
        if (
            checked.returncode != 101 or f"{history_test} ... FAILED" not in checked.stdout
            or "compaction changed the historical point" not in checked.stdout
            or "0 passed; 1 failed" not in checked.stdout
        ):
            raise ValueError("expected the historical oracle to reject dropping the erase barrier")
    finally:
        merge.write_bytes(original)
    print("rust-compaction-history: historical points matched, erase mutation rejected")


def verify_azure_replay(args, source):
    env = os.environ | {
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    command = ["cargo", "test", "--locked", "-p", "rtdb-azure", "--test", "copy_completion"]
    checked = run_case(command, source / "rust", args.evidence, "rust-azure-copy-baseline", env)
    if checked.returncode or "2 passed; 0 failed" not in checked.stdout:
        raise ValueError("Azure copy replay baseline failed")
    controls = (
        ("ack-on-accept", "rust/crates/azure/src/copy.rs",
         'Some(b"success") => Ok(response),', 'Some(b"success" | b"pending") => Ok(response),',
         "a_pending_copy_finishes_before_publication_and_staging_cleanup", "publication or cleanup preceded copy completion"),
        ("delete-on-unknown", "rust/crates/storage/src/remote.rs",
         "            Err(error) if copy_outcome_unknown(&error) => return Err(provider_error(key, error)),\n", "",
         "an_unconfirmed_copy_preserves_its_staging_source", "an uncertain copy did not keep its staging source"),
    )
    for name, file, find, replacement, test, expected in controls:
        path = source / file
        original = path.read_bytes()
        replace_once(path, find, replacement)
        checked = run_case(
            [*command, test, "--", "--exact"], source / "rust", args.evidence, f"rust-azure-{name}", env,
        )
        if (
            checked.returncode != 101
            or f"{test} ... FAILED" not in checked.stdout
            or expected not in checked.stdout
            or "0 passed; 1 failed" not in checked.stdout
        ):
            raise ValueError(f"{name}: expected a failure at {test}")
        path.write_bytes(original)
    print("rust-azure-copy: completion and unknown-outcome tests passed, both production mutations rejected")


def replay_rust_trace(args):
    env = os.environ | {
        "RTDB_TEMPORAL_TRACE": str(args.evidence / "temporal-seed-52544442.tsv"),
        "CARGO_TARGET_DIR": str(ROOT / "target"),
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_INCREMENTAL": "0",
    }
    log = run_case(
        ["cargo", "test", "--locked", "-p", "rtdb-temporal", "--test", "visibility",
         "the_production_resolver_agrees_with_the_reference_trace", "--", "--exact"],
        ROOT / "rust", args.evidence, "rust-generated-trace", env,
    )
    if log.returncode or "1 passed; 0 failed" not in log.stdout:
        raise ValueError("Production resolver rejected the generated temporal trace")
    print("rust-generated-trace: both production resolvers and visibility agree on all 4096 observations")


def replay_rank_witness(args, scratch):
    test = "tests::a_rounded_frequency_reversal_still_has_a_conservative_window_bound"
    path = Path("rust/crates/text/src/lib.rs")
    for mutated in (False, True):
        case = "rust-rank-unpadded" if mutated else "rust-rank-baseline"
        directory = scratch / case
        source = clone_file(path, directory)
        if mutated:
            replace_once(source, " * (1.0 + 16.0 * f64::EPSILON)", "")
        # rtdb-text has no dependencies, so the unchanged source can compile on its own.
        built = run_case(
            ["rustc", "--edition=2024", "--test", str(source), "-o", "rtdb-text-tests"],
            directory, args.evidence, f"{case}-build",
        )
        if built.returncode:
            raise ValueError(f"{case}: Rust witness failed to compile")
        checked = run_case(
            ["./rtdb-text-tests", "--exact", test],
            directory, args.evidence, case,
        )
        if mutated:
            if (
                checked.returncode != 101
                or f"{test} ... FAILED" not in checked.stdout
                or "rounded score exceeds its window bound" not in checked.stdout
                or "0 passed; 1 failed" not in checked.stdout
            ):
                raise ValueError(f"{case}: expected one failed window bound assertion")
        elif checked.returncode or "1 passed; 0 failed" not in checked.stdout:
            raise ValueError(f"{case}: expected one passing window bound assertion")
        print(f"{case}: {'negative control rejected' if mutated else 'production witness passes'}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lean")
    parser.add_argument("--verus")
    parser.add_argument("--z3", default=os.environ.get("VERUS_Z3_PATH"))
    parser.add_argument("--java")
    parser.add_argument("--tlc")
    parser.add_argument("--alloy")
    parser.add_argument("--apalache")
    parser.add_argument("--maude")
    parser.add_argument("--mcrl2-bin", type=Path)
    parser.add_argument("--openjml")
    parser.add_argument("--autohyper")
    parser.add_argument("--rust-boundary", action="store_true")
    parser.add_argument("--native-replay", action="store_true")
    parser.add_argument("--evidence", type=Path)
    listing = parser.add_mutually_exclusive_group()
    listing.add_argument("--list", action="store_true", help="list registered Lean, TLC and Apalache cases")
    listing.add_argument("--check-case-list", action="store_true", help="verify the initial registry conversion")
    args = parser.parse_args()
    cases = registered_cases()
    if args.list:
        print("\n".join(sorted(case["name"] for case in cases)))
        return
    if args.check_case_list:
        check_case_list(cases)
        return
    required = ["verus", "z3", "java", "tlc", "alloy", "maude", "evidence"]
    required.extend(tool for tool in ("lean", "apalache") if any(case["tool"] == tool for case in cases))
    if missing := [f"--{name}" for name in required if getattr(args, name) is None]:
        parser.error(f"the following arguments are required: {', '.join(missing)}")
    if os.environ.get("BIJECTION_LOCAL_EXECUTION") != "owner-authorized":
        parser.error("local proof execution requires BIJECTION_LOCAL_EXECUTION=owner-authorized")
    args.evidence = args.evidence.resolve()
    args.evidence.mkdir(parents=True, exist_ok=False)
    supplied_tools = {name: getattr(args, name) for name in
                      ("lean", "verus", "z3", "java", "tlc", "alloy", "apalache", "maude") if getattr(args, name)}
    if args.mcrl2_bin:
        supplied_tools.update({name: args.mcrl2_bin / name for name in ("mcrl22lps", "lps2lts", "ltscompare")})
    if args.openjml:
        supplied_tools["openjml"] = args.openjml
    if args.autohyper:
        app = Path(shutil.which(args.autohyper) or args.autohyper).resolve()
        paths = app.with_name("paths.json")
        paths_config = json.loads(paths.read_text())
        supplied_tools.update({
            "autohyper": app,
            "autohyper_config": paths,
            "autohyper_dll": app.with_name("AutoHyper.dll"),
            "autohyper_omega_dll": app.with_name("FsOmegaLib.dll"),
            "autohyper_system_dll": app.with_name("TransitionSystemLib.dll"),
            "autfilt": paths_config["autfilt"],
            "ltl2tgba": paths_config["ltl2tgba"],
        })
        if dotnet_root := os.environ.get("DOTNET_ROOT"):
            supplied_tools["dotnet"] = Path(dotnet_root) / "dotnet"
    tools = {}
    for name, supplied in supplied_tools.items():
        executable = Path(shutil.which(supplied) or supplied).resolve()
        setattr(args, name, str(executable))
        with executable.open("rb") as handle:
            tools[name] = {"path": str(executable), "sha256": hashlib.file_digest(handle, "sha256").hexdigest()}
    (args.evidence / "run.json").write_text(json.dumps({
        "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "rust_boundary": args.rust_boundary,
        "native_replay": args.native_replay,
        "tools": tools,
    }, indent=2) + "\n")
    source_paths = [
        path for path in (ROOT / "verification").rglob("*")
        if path.is_file() and path.suffix in {".lean", ".tla", ".cfg", ".als", ".maude", ".mcrl2", ".hltl", ".smv", ".py", ".rs", ".json", ".tsv", ".smt2"}
    ]
    source_paths.extend(ROOT / path for path in (
        "rust/crates/text/src/lib.rs",
        "rust/crates/search/src/file.rs",
        "rust/crates/search/src/lib.rs",
        "rust/crates/query/src/optimize.rs",
        "rust/crates/search/src/accelerate.rs",
        "rust/crates/expr/src/search.rs",
        "rust/crates/expr/src/evaluate.rs",
        "rust/crates/query/src/accelerate.rs",
        "rust/crates/replication/src/blocks.rs",
        "rust/crates/replication/src/appender.rs",
        "rust/crates/replication/src/driver.rs",
        "rust/crates/replication/src/logs.rs",
        "rust/crates/replication/src/tests.rs",
        "rust/crates/format/src/keys.rs",
        "rust/crates/index/src/trie_catalog.rs",
        "rust/crates/index/tests/catalogs.rs",
        "rust/crates/maintenance/src/gc.rs",
        "rust/crates/maintenance/src/retirement_intent.rs",
        "rust/crates/format/src/trie_retirement.rs",
        "rust/crates/maintenance/tests/gc.rs",
        "rust/crates/index/src/partition.rs",
        "rust/crates/index/src/snapshot.rs",
        "rust/crates/query/src/cursor.rs",
        "rust/crates/query/src/fragment.rs",
        "rust/crates/query/src/scan.rs",
        "rust/crates/query/tests/scan.rs",
        "rust/crates/node/src/node.rs",
        "rust/crates/storage/src/io_region.rs",
        "rust/crates/maintenance/src/merge.rs",
        "rust/crates/maintenance/src/merge/planner.rs",
        "rust/crates/maintenance/tests/merge.rs",
        "rust/crates/trie/src/bucketer.rs",
        "rust/crates/conformance/src/faults.rs",
        "rust/crates/conformance/tests/node_faults.rs",
        "rust/crates/conformance/tests/recovery.rs",
        "rust/crates/node/tests/native.rs",
        "rust/crates/node/tests/statement.rs",
        "rust/crates/node/src/database.rs",
        "rust/crates/tx/src/resolver.rs",
        "rust/crates/azure/src/copy.rs",
        "rust/crates/azure/src/lib.rs",
        "rust/crates/azure/tests/copy_completion.rs",
        "rust/crates/storage/src/remote.rs",
        "rust/crates/storage/tests/remote_lifetime.rs",
        "rust/crates/search/src/file.rs",
        "rust/crates/search/src/lane.rs",
        "rust/crates/format/src/lib.rs",
        "rust/crates/format/src/envelope.rs",
        "rust/crates/format/src/envelope/decoder_leaves.rs",
        "rust/crates/format/tests/source_classification.rs",
        "rust/crates/format/tests/term_sequence.rs",
        "rust/crates/types/src/placed_attempt.rs",
        "rust/crates/flight-sql/src/config.rs",
        "rust/crates/flight-sql/src/service.rs",
        "rust/crates/multi/src/flight_gateway.rs",
        "core/src/main/proto/xtdb/log/proto/log.proto",
        "core/src/main/proto/xtdb/log/proto/replica-log.proto",
        "rust/Cargo.lock",
        "verification/verus/foreign_contracts/prost.md",
        "rust/crates/storage/src/object_store.rs",
        "rust/crates/storage/src/disk_cache.rs",
        "rust/crates/s3/src/lib.rs",
        "rust/crates/s3/src/versions.rs",
        "rust/crates/multi/src/admin.rs",
        "rust/crates/types/src/position.rs",
        "rust/crates/storage/src/log/mod.rs",
        "rust/crates/storage/src/log/memory.rs",
        "rust/crates/kafka/src/lib.rs",
        "rust/crates/types/src/residence_trace.rs",
        "rust/crates/storage/src/cache.rs",
        "rust/crates/pg-source/src/driver.rs",
        "rust/crates/pg-source/src/stream.rs",
        "rust/crates/pg-source/src/token.rs",
        "rust/crates/directory/src/lib.rs",
        "rust/crates/directory/src/dynamo/parked.rs",
        "rust/crates/node/src/resources.rs",
        "rust/crates/node/src/node.rs",
        "rust/crates/node/src/placed_receipts.rs",
        "rust/crates/multi/src/agent.rs",
        "rust/crates/multi/src/control.rs",
        "rust/crates/multi/src/process.rs",
        "rust/crates/query/src/context.rs",
        "rust/crates/multi/tests/cell.rs",
    ))
    if args.openjml:
        source_paths.extend(ROOT / path for path in (
            "core/src/main/java/xtdb/trie/LeafMerge.java",
            "core/src/main/kotlin/xtdb/trie/MemoryHashTrie.kt",
            "core/src/test/kotlin/xtdb/trie/MemoryHashTrieTest.kt",
        ))
    for path in list(source_paths):
        if path.name == "proof.rs":
            for included in re.findall(r'#\[path\s*=\s*"([^"]+)"\]', path.read_text()):
                source_paths.append((path.parent / included).resolve())
    inputs = {
        str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(source_paths)
    }
    (args.evidence / "inputs.json").write_text(json.dumps(inputs, indent=2) + "\n")
    with tempfile.TemporaryDirectory(prefix="rtdb-proof-") as scratch:
        directory = Path(scratch)
        verify_registered(args, directory, cases, "lean", "tlc")
        verify_residence_trace(args, directory, json.loads((ROOT / "verification/traces/residence-composition.json").read_text()))
        verify_composed_residence_trace(args, directory)
        verify_verus(args, directory)
        if args.openjml:
            verify_jvm_leaf_merge(args, directory)
        verify_rank_bound(args, directory)
        verify_residence_clock_margin(args, directory)
        verify_rank_cutoff_order(args, directory)
        verify_alloy(args, directory)
        verify_registered(args, directory, cases, "apalache")
        verify_maude(args, directory)
        if args.mcrl2_bin:
            verify_mcrl2(args, directory)
        if args.autohyper:
            verify_hyperltl(args, directory)
        if args.rust_boundary or args.native_replay:
            source = directory / "production"
            capture_production(source)
        if args.rust_boundary:
            verify_replica_boundary(args, source)
        if args.native_replay:
            replay_rank_witness(args, directory)
            replay_rust_trace(args)
            verify_checkpoint_replay(args, source)
            verify_retained_repair(args, source)
            verify_replayed_reset(args, source)
            verify_reset_retirement(args, source)
            verify_published_checkpoint_replay(args, source)
            verify_checkpoint_table_manifest_replay(args, source)
            verify_checkpoint_replay_closure(args, source)
            verify_checkpoint_trie_retention(args, source)
            verify_trie_removal_readback(args, source)
            verify_durable_trie_retirement(args, source)
            verify_trie_naming_epoch(args, source)
            verify_s3_object_version(args, source)
            verify_s3_exact_retirement(args, source)
            verify_native_trie_gc_retry(args, source)
            verify_native_transaction_catalog_hold(args, source)
            verify_compaction_publication_versions(args, source)
            verify_replay_prefix(args, source)
            replay_bounded_worker_stack(args, source)
            verify_catalog_replay(args, source)
            verify_system_time_replay(args, source)
            verify_merge_replay(args, source)
            verify_planner_replay(args, source)
            verify_same_time_replay(args, source)
            verify_azure_replay(args, source)


if __name__ == "__main__":
    main()
