#!/usr/bin/env python3
"""Generate and kernel-check RTDB's first-order Verus-to-Lean links."""

import argparse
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


def generate(specs, replacements=None):
    runner = load_portable_runner()
    project = runner.Project(ROOT, LINK, PACKAGE, "RTDB.Link", "Std",
                             runner.load_generators(LINK / "mappings.py"))
    areas = [SimpleNamespace(name=name, specs=files, types={})
             for name, files in specs.items()]
    return runner.generate(project, areas, replacements)


def audit_module(area, files, module):
    output = [AUDIT.format(module=module)]
    for names in files.values():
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


def check_control(lake, package, specs, proof, baseline, control):
    original_proof = proof.read_text()
    source_path = control.get("file")
    generated = package / MODULE / "Generated.lean"
    if source_path is None:
        proof.write_text(replace_once(original_proof, control))
    else:
        source = (ROOT / source_path).read_text()
        generated.write_text(generate(specs, {source_path: replace_once(source, control)}))
    try:
        build(lake, package, "RTDB.Link.Generated")
        result = run(lake, package, "env", "lean", "--json", str(proof.relative_to(package)))
        errors = [message for line in result.stdout.splitlines()
                  if (message := json.loads(line))["severity"] == "error"]
        start, stop = theorem_range(control["theorem"], proof.read_text())
        if (result.returncode == 0 or result.stderr or not errors or
                not all(Path(error["fileName"]).name == proof.name and
                        start <= error["pos"]["line"] < stop and
                        error["data"].startswith(("unsolved goals", "Tactic ", "Type mismatch",
                                                   "Application type mismatch", "'change' tactic failed",
                                                   "omega could not prove"))
                        for error in errors)):
            raise ValueError(f"{control['name']}: expected proof failure in {control['theorem']}\n"
                             f"{result.stdout}{result.stderr}")
    finally:
        proof.write_text(original_proof)
        generated.write_text(baseline)
    print(f"{control['name']}: rejected at {control['theorem']}", flush=True)


def prepare_package(package, selftest):
    if not selftest:
        shutil.copytree(PACKAGE / "RTDB", package / "RTDB")
        for name in ("RTDB.lean", "lakefile.lean", "lakefile.toml", "lake-manifest.json", "lean-toolchain"):
            if (source := PACKAGE / name).is_file():
                shutil.copyfile(source, package / name)
    else:
        (package / "lean-toolchain").write_text("leanprover/lean4:v4.35.0\n")
        (package / "lakefile.toml").write_text('name = "rtdb_link_selftest"\n\n[[lean_lib]]\nname = "RTDB"\n')
    module = package / MODULE
    module.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(LINK / "Bridge.lean", module / "Bridge.lean")
    return module


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selftest", action="store_true")
    parser.add_argument("--area")
    parser.add_argument("--emit", action="store_true")
    parser.add_argument("--lake", default=str(Path.home() / ".elan/bin/lake"))
    args = parser.parse_args()
    fixture = LINK / "selftest"
    specs = json.loads(((fixture if args.selftest else LINK) / "specs.json").read_text())
    if args.area:
        if args.area not in specs:
            parser.error(f"unknown area {args.area!r}")
        specs = {args.area: specs[args.area]}
    baseline = generate(specs)
    if args.emit:
        print(baseline, end="")
        return
    if not specs:
        print("No production areas registered")
        return
    with tempfile.TemporaryDirectory(prefix="rtdb-link-") as tmp:
        package = Path(tmp)
        module = prepare_package(package, args.selftest)
        generated = module / "Generated.lean"
        for area, files in specs.items():
            generated.write_text(baseline)
            area_dir = fixture if args.selftest else LINK / "areas" / area
            proof = module / f"{area}.lean"
            shutil.copyfile(area_dir / "Equivalences.lean", proof)
            (module / "Audit.lean").write_text(audit_module(area, files, area))
            build(args.lake, package, "RTDB.Link.Audit")
            controls_file = area_dir / "controls.json"
            controls = json.loads(controls_file.read_text()) if controls_file.is_file() else []
            print(f"{area}: equivalences and axiom audit passed", flush=True)
            for control in controls:
                check_control(args.lake, package, specs, proof, baseline, control)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError) as error:
        raise SystemExit(str(error)) from error
