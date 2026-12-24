#!/usr/bin/env python3
"""Generate and kernel-check RTDB's first-order Verus-to-Lean links."""

import argparse
import hashlib
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace

LINK = Path(__file__).resolve().parent
PACKAGE = LINK.parent
ROOT = PACKAGE.parent.parent
MODULE = Path("RTDB/Link")
sys.path.insert(0, str(PACKAGE))
from proof_cache import CaseRecord, clone_tree, compute_key, host_platform_id, lean_closure, restore_lean_build  # noqa: E402
sys.path.append(str(LINK))
from registry import load_specs  # noqa: E402

# The Lean toolchain and the pinned packages every area is checked with.
PINS = ("lean-toolchain", "lakefile.lean", "lake-manifest.json")
AUDIT = """import RTDB.Link.{module}
import Lean

open Lean Elab Command

private def conclusion : Expr → Expr
  | .forallE _ _ body _ => conclusion body
  | body => body

private def checkLink (proof generated reference : Name) : CommandElabM Unit := do
  let some (.thmInfo info) := (← getEnv).find? proof
    | throwError "missing theorem {{proof}}"
  let body := conclusion info.type
  let args := body.getAppArgs
  unless body.isAppOf ``Eq || body.isAppOf ``Iff do
    throwError "expected equality or iff in {{proof}}"
  let left := args[args.size - 2]!.getUsedConstantsAsSet
  let right := args[args.size - 1]!.getUsedConstantsAsSet
  unless (left.contains generated && right.contains reference) ||
      (right.contains generated && left.contains reference) do
    throwError "wrong definitions in statement of {{proof}}"
  let axioms ← collectAxioms proof
  let allowed := [``propext, ``Classical.choice, ``Quot.sound]
  unless axioms.all (allowed.contains ·) do
    throwError "nonstandard axiom in {{proof}}: {{axioms}}"
"""


def load_portable_runner():
    vendor = LINK / "vendor"
    spec = spec_from_file_location("rtdb_portable_links", vendor / "run.py")
    if spec is None or spec.loader is None:
        raise ValueError(f"cannot load the portable link runner from {vendor}")
    runner = module_from_spec(spec)
    sys.modules[spec.name] = runner
    sys.path.insert(0, str(vendor))
    try:
        spec.loader.exec_module(runner)
    finally:
        sys.path.pop(0)
    return runner


def dependency_sources(specs, package, lake, emit):
    """Read immutable Rust blobs at the exact revision used by the Lean package."""
    paths = {path for files in specs.values() for path in files if path.startswith("logkeeper/")}
    if not paths:
        return {}
    sys.path.insert(0, str(ROOT / "rust/release"))
    from build import locked_logkeeper_revision

    revision = locked_logkeeper_revision(ROOT / "Cargo.lock")
    manifest = json.loads((PACKAGE / "lake-manifest.json").read_text())
    selected = [dep["rev"] for dep in manifest["packages"] if dep["name"] == "logkeeper"]
    if selected != [revision]:
        raise ValueError("Logkeeper revisions differ between Cargo and Lake")
    # A full check already needs the selected package. Emit alone stays
    # offline and can use the local Lake checkout or Cargo's bare git cache.
    if not emit:
        build(lake, package, "Logkeeper.Catalog")
    cargo = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
    candidates = [package / ".lake/packages/logkeeper", PACKAGE / ".lake/packages/logkeeper",
                  *sorted((cargo / "git/db").glob("logkeeper-*"))]
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    for repo in candidates:
        if not repo.is_dir():
            continue
        result = subprocess.run(["git", "cat-file", "-e", revision + "^{commit}"],
                                cwd=repo, env=env, capture_output=True)
        if result.returncode == 0:
            return {path: subprocess.check_output(
                ["git", "show", revision + ":" + path.removeprefix("logkeeper/")],
                cwd=repo, env=env, text=True,
            ) for path in paths}
    raise ValueError(f"missing Logkeeper source at locked revision {revision}")


def generate(specs, replacements=None, *, selftest=False):
    runner = load_portable_runner()
    generators = None if selftest else runner.load_generators(LINK / "mappings.py")
    project = runner.Project(ROOT, LINK, PACKAGE, "RTDB.Link", "Std", generators)
    # An area's "types" names the Rust carriers the emitter declares from source, by file.
    areas = [SimpleNamespace(name=name, specs={path: names for path, names in files.items() if path != "types"},
                             types=files.get("types", {}))
             for name, files in specs.items()]
    return runner.generate(project, areas, replacements)


def audit_module(area, files, module):
    output = [AUDIT.format(module=module)]
    for path, names in files.items():
        if path == "types":
            continue
        for name, reference in names.items():
            if reference is not None:
                namespace = f"RTDB.Link.{area}"
                output.append(f"run_cmd checkLink ``{namespace}.link_{name} "
                              f"``{namespace}.{name} ``{reference}\n")
    return "".join(output)


def run(lake, package, *args):
    command = [lake, *args]
    if args[0] == "build":
        semaphore = Path(os.environ.get("RTDB_HEAVY", Path.home() / "code/lk-kernel-wave/heavy.sh"))
        if semaphore.is_file():
            command.insert(0, str(semaphore))
    return subprocess.run(command, cwd=package, capture_output=True, text=True, check=False,
                          env={**os.environ, "BIJECTION_LOCAL_EXECUTION": "owner-authorized"})


def build(lake, package, target):
    result = run(lake, package, "build", target)
    if result.returncode:
        raise ValueError(result.stdout + result.stderr)


def replace_once(contents, control):
    old, new = control["find"], control["replace"]
    if not old or old == new or contents.count(old) != 1:
        raise ValueError(f"{control['name']}: mutation must change exactly one occurrence")
    return contents.replace(old, new, 1)


def theorem_range(theorem, contents):
    start = re.search(rf"^theorem {re.escape(theorem)}\b", contents, re.M)
    if start is None:
        raise ValueError(f"could not locate {theorem}")
    rest = contents[start.end():]
    stop = re.search(r"^(?:theorem |end )", rest, re.M)
    end = start.end() + stop.start() if stop else len(contents)
    return contents.count("\n", 0, start.start()) + 1, contents.count("\n", 0, end) + 1


def check_control(lake, package, specs, proof, baseline, control, dependencies, *, selftest=False):
    original_proof = proof.read_text()
    source_path = control.get("file")
    generated = package / MODULE / "Generated.lean"
    if source_path is None:
        proof.write_text(replace_once(original_proof, control))
    else:
        source = dependencies[source_path] if source_path in dependencies else (ROOT / source_path).read_text()
        generated.write_text(generate(specs, {**dependencies, source_path: replace_once(source, control)}, selftest=selftest))
    try:
        build(lake, package, "RTDB.Link.Generated")
        result = run(lake, package, "env", "lean", "-Dlinter.unusedSimpArgs=false", "--json", str(proof.relative_to(package)))
        errors = [message for line in result.stdout.splitlines()
                  if (message := json.loads(line))["severity"] == "error"]
        # Mutating a Lean statement can break a proof that applies it too.
        # Require every named failure, including the primary link, and no others.
        contents = proof.read_text()
        expected = [control["theorem"], *control.get("also_fails", [])]
        ranges = {name: theorem_range(name, contents) for name in expected}
        observed = set()
        for error in errors:
            line = error["pos"]["line"]
            observed.add(next((name for name, (start, stop) in ranges.items() if start <= line < stop), None))
        if (result.returncode == 0 or result.stderr or observed != set(expected) or
                not all(Path(error["fileName"]).name == proof.name and
                        error["data"].startswith(("unsolved goals", "Tactic ", "Type mismatch",
                                                   "Application type mismatch", "Function expected at",
                                                   "'change' tactic failed", "'show' tactic failed",
                                                   "omega could not prove"))
                        for error in errors)):
            raise ValueError(f"{control['name']}: expected proof failures in {expected}\n"
                             f"{result.stdout}{result.stderr}")
    finally:
        proof.write_text(original_proof)
        generated.write_text(baseline)
    print(f"{control['name']}: rejected at {', '.join(expected)}", flush=True)


def prepare_package(package, selftest):
    if not selftest:
        shutil.copytree(PACKAGE / "RTDB", package / "RTDB")
        for name in ("RTDB.lean", "lakefile.lean", "lakefile.toml", "lake-manifest.json", "lean-toolchain"):
            if (source := PACKAGE / name).is_file():
                shutil.copyfile(source, package / name)
        # Start from the checkout's build. Lake rebuilds whatever its traces show to be out of date.
        restore_lean_build(PACKAGE, "rtdb")
        for name in ("build", "packages"):
            clone_tree(PACKAGE / ".lake" / name, package / ".lake" / name)
    else:
        (package / "lean-toolchain").write_text("leanprover/lean4:v4.35.0\n")
        (package / "lakefile.toml").write_text('name = "rtdb_link_selftest"\n\n[[lean_lib]]\nname = "RTDB"\n')
    module = package / MODULE
    module.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(LINK / "Bridge.lean", module / "Bridge.lean")
    return module


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def area_texts(area, files, dependencies, selftest=False):
    """The four modules that the runner writes for one area, and the area's controls."""
    area_dir = LINK / "selftest" if selftest else LINK / "areas" / area
    controls_file = area_dir / "controls.json"
    # Each area gets its own translation, so its key does not move with another area.
    return {
        "Generated": generate({area: files}, dependencies, selftest=selftest),
        area: (area_dir / "Equivalences.lean").read_text(),
        "Audit": audit_module(area, files, area),
        "Bridge": (LINK / "Bridge.lean").read_text(),
    }, json.loads(controls_file.read_text()) if controls_file.is_file() else []


def area_key(area, texts, platform):
    """The digest of everything that the proofs of one area read, on one platform.

    `texts` are the modules of `area_texts`. The translation stands for the Rust
    it was read from, so a Rust edit that leaves it unchanged reuses the result
    of the equivalences.
    """
    modules = {PACKAGE / MODULE / f"{name}.lean": text for name, text in texts.items()}
    runner = (Path(__file__), LINK / "mappings.py", *sorted((LINK / "vendor").glob("*.py")))
    return compute_key("link-v1", {
        "repo": "rtdb",
        "area": area,
        "platform": platform,
        "runner": {path.name if path.parent == LINK else f"vendor/{path.name}": sha256(path.read_bytes())
                   for path in runner},
        "modules": {name: sha256(text.encode()) for name, text in texts.items()},
        "pins": {name: sha256((PACKAGE / name).read_bytes()) for name in PINS},
        "lean": {path.relative_to(ROOT).as_posix(): sha256(path.read_bytes())
                 for path in lean_closure(PACKAGE, modules)},
    })


def control_case(control, dependencies):
    """A control also reads the whole Rust file that it mutates."""
    path = control.get("file")
    if path is None:
        source = ""
    else:
        source = dependencies[path] if path in dependencies else (ROOT / path).read_text()
    return compute_key("control", {"control": control, "source": sha256(source.encode())})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selftest", action="store_true")
    parser.add_argument("--area", action="append", help="check this area; repeat the flag for more areas")
    parser.add_argument("--no-cache", action="store_true", help="check every case and record none in the proof cache")
    parser.add_argument("--keep-going", action="store_true", help="check every area and report all failures at the end")
    parser.add_argument("--emit", action="store_true")
    parser.add_argument("--lake", default=str(Path.home() / ".elan/bin/lake"))
    args = parser.parse_args()
    specs = load_specs(selftest=args.selftest)
    if args.no_cache:
        os.environ["BIJECTION_PROOF_CACHE_DISABLE"] = "1"
    if args.area:
        if unknown := set(args.area) - specs.keys():
            parser.error(f"unknown areas: {', '.join(sorted(unknown))}")
        specs = {area: specs[area] for area in args.area}
    if args.emit:
        print(generate(specs, dependency_sources(specs, PACKAGE, args.lake, True)), end="")
        return
    if not specs:
        print("No production areas registered")
        return
    with tempfile.TemporaryDirectory(prefix="rtdb-link-") as tmp:
        package = Path(tmp)
        module = None
        try:
            dependencies = dependency_sources(specs, PACKAGE, args.lake, True)
        except ValueError:
            # No local copy holds the pinned commit, so let Lake fetch it.
            module = prepare_package(package, args.selftest)
            dependencies = dependency_sources(specs, package, args.lake, False)
        failures = []
        for area, files in specs.items():
            try:
                area_specs = {area: files}
                texts, controls = area_texts(area, files, dependencies, args.selftest)
                baseline = texts["Generated"]
                record = None
                cases = {}
                if not args.selftest:
                    cases = {control["name"]: control_case(control, dependencies) for control in controls}
                    wanted = {"equivalences", *cases.values()}
                    record = CaseRecord("link-v1", f"rtdb/{area}", area_key(area, texts, host_platform_id())).load(wanted)
                    if all(record.get(case) is not None for case in wanted):
                        print(f"{area}: equivalences, axiom audit and {len(controls)} controls passed (cached)", flush=True)
                        continue
                if module is None:
                    module = prepare_package(package, args.selftest)
                (module / "Generated.lean").write_text(baseline)
                proof = module / f"{area}.lean"
                proof.write_text(texts[area])
                (module / "Audit.lean").write_text(texts["Audit"])
                try:
                    # A control reads what this build leaves, so it runs even when only a control is new.
                    build(args.lake, package, "RTDB.Link.Audit")
                    if record is not None:
                        record.pass_case("equivalences", {"passed": True})
                    print(f"{area}: equivalences and axiom audit passed", flush=True)
                    for control in controls:
                        if record is not None and record.get(cases[control["name"]]) is not None:
                            print(f"{control['name']}: rejected (cached)", flush=True)
                            continue
                        check_control(args.lake, package, area_specs, proof, baseline, control, dependencies,
                                      selftest=args.selftest)
                        if record is not None:
                            record.pass_case(cases[control["name"]], {"rejected": control["theorem"]})
                finally:
                    if record is not None:
                        record.publish()
            except (ValueError, OSError, subprocess.CalledProcessError) as error:
                if not args.keep_going:
                    raise
                failures.append((area, str(error)))
                print(f"FAIL {area}: {error}", flush=True)
        if failures:
            summary = "\n".join(f"  - {area}" for area, _ in failures)
            raise SystemExit(f"{len(failures)}/{len(specs)} link areas failed:\n{summary}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(str(error)) from error
