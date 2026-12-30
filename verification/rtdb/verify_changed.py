"""Run exactly the Lean, Verus and Link proofs that this branch can affect.

The changed files are those that differ from the merge base with --base, in commits, in the working
tree and untracked. A Lean module is selected when it or a module it reaches changed, a Verus
area when a file it mounts or registers changed, and a Link area when its Rust, its proofs or a Lean
module they reach changed. A changed tool pin selects every proof of that tool. A changed runner
selects no proof and names its self-test.

--list prints the selection and runs nothing. A run goes through the proof cache. It runs no Lean case
of verification/cases and no shell gate.
"""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys

from gate import ERRORS, HERE, ROOT, changed_paths, git, guarded, tool_environment
from proof_cache import affected_lean_sources, cached_lean_build, lean_closure, record_lean_pass
from run_area import affected_areas, manifests

LINK = HERE / "link"
sys.path.append(str(LINK))
from registry import load_specs  # noqa: E402  (the Link registry)
LEAN_PINS = {f"verification/rtdb/{name}" for name in ("lean-toolchain", "lakefile.lean", "lake-manifest.json")}
# Code that runs proofs and judges them or writes their boilerplate, with the self-test that covers it.
RUNNERS = {
    "verification/rtdb/debt.py": "verification/rtdb/debt_selftest.py",
    "verification/rtdb/dst_shell_map.py": "verification/rtdb/dst_shell_map_selftest.py",
    "verification/rtdb/gate.py": "verification/rtdb/gate.py --selftest",
    "verification/rtdb/link/run.py": "verification/rtdb/link/run.py --selftest",
    "verification/gen_controls.py": "verification/gen_controls_selftest.py",
    "verification/credential_fields.py": "verification/credential_fields.py --self-test",
    "verification/ghost_cfg.py": "verification/ghost_cfg_selftest.py",
    "verification/heal_controls.py": "verification/heal_controls_selftest.py",
    "verification/control_scope.py": "verification/run.py --selftest-verus-coverage",
    "verification/mutants.py": "verification/run.py --selftest-verus-coverage",
    "verification/rtdb/run_area.py": "verification/run.py --selftest-verus-coverage",
    "verification/rtdb/macro_sources.py": "verification/run.py --selftest-verus-coverage",
    "verification/rtdb/queue_estate.py": "verification/verify_queue_selftest.py",
    "verification/run.py": "verification/run.py --selftest-verus-coverage",
    "verification/scaffold_estate.py": "verification/test_scaffold_estate.py",
    "verification/scaffold_link.py": "verification/scaffold_selftest.py",
    "verification/storage_rights.py": "verification/storage_rights_selftest.py",
    "verification/terraform_text.py": "verification/storage_rights_selftest.py",
    "verification/vacuity_audit.py": "verification/vacuity_audit_selftest.py",
    "verification/rtdb/stand_ins.py": "verification/rtdb/test_stand_ins.py",
    "verification/verify_queue.py": "verification/verify_queue_selftest.py",
}


def lean_modules(changed):
    """The affected modules that the RTDB target or a named library builds."""
    roots = {HERE / "RTDB.lean", *(
        HERE.joinpath(*name.split(".")).with_suffix(".lean")
        for name in re.findall(r"\.one `([\w.]+)", (HERE / "lakefile.lean").read_text())
    )}
    roots = {path for path in roots if path.is_file()}
    reached = roots | lean_closure(HERE, {path: path.read_text() for path in roots})
    sources = sorted(path for path in reached if path.suffix == ".lean")
    if changed & LEAN_PINS:
        selected = sources
    else:
        selected = affected_lean_sources(HERE, sources, {ROOT / path for path in changed})
    return [".".join(path.relative_to(HERE).with_suffix("").parts) for path in selected]


def link_areas(changed):
    specs = load_specs()
    # A change here can move the translation or the packages of any area.
    shared = {*LEAN_PINS, "Cargo.toml", "Cargo.lock", "verification/rtdb/datum_sources.py", *(
        path.relative_to(ROOT).as_posix()
        for path in (LINK / "Bridge.lean", LINK / "mappings.py", LINK / "registry.py", LINK / "specs.json", *(LINK / "vendor").glob("*.py"))
    )}
    if changed & shared:
        return sorted(specs)
    # The generated module imports what mappings.py names, whatever the area's own proof imports.
    names = re.findall(r'"(RTDB\.[\w.]+)"', (LINK / "mappings.py").read_text())
    imports = "\n".join(f"import {name}" for name in names)
    selected = []
    for area, files in sorted(specs.items()):
        directory = LINK / "areas" / area
        reads = {*(path for path in files if path != "types"), *files.get("types", {})}
        reads.update(path.relative_to(ROOT).as_posix() for path in directory.rglob("*") if path.is_file())
        proof = directory / "Equivalences.lean"
        reads.update(path.relative_to(ROOT).as_posix()
                     for path in lean_closure(HERE, {proof: proof.read_text() + "\n" + imports}))
        if changed & reads:
            selected.append(area)
    return selected


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base", default="origin/main", help="compare with the merge base of this revision (default: origin/main)")
    parser.add_argument("--list", action="store_true", help="print the selected proofs and run nothing")
    parser.add_argument("--no-cache", action="store_true", help="run every selected proof and record none")
    parser.add_argument("--logkeeper-objects", type=Path, help="include dependency areas using this local Git object store")
    args = parser.parse_args()

    changed = changed_paths(git("merge-base", args.base, "HEAD").strip()) | set(
        git("ls-files", "--others", "--exclude-standard").splitlines()
    )
    selftests = sorted({RUNNERS[path] for path in changed & RUNNERS.keys()})
    proofs = changed - RUNNERS.keys()
    lean = lean_modules(proofs)
    verus = sorted(affected_areas(proofs, manifests(args.logkeeper_objects is not None)))
    link = link_areas(proofs)
    print(f"{len(changed)} files changed: {len(lean)} Lean modules, {len(verus)} Verus areas, {len(link)} Link areas",
          flush=True)
    for selftest in selftests:
        print(f"self-test  python3 {selftest}")
    if args.list:
        for kind, names in (("lean", lean), ("verus", verus), ("link", link)):
            for name in names:
                print(f"{kind}/{name}")
        return 0
    if not (lean or verus or link):
        return 0
    if os.environ.get("RTDB_LOCAL_EXECUTION") != "owner-authorized":
        parser.error("local proof execution requires RTDB_LOCAL_EXECUTION=owner-authorized")
    if args.no_cache:
        os.environ["BIJECTION_PROOF_CACHE_DISABLE"] = "1"
    env = tool_environment()

    def verify_lean():
        with cached_lean_build(HERE, "rtdb", lean):
            command = guarded([env["RTDB_LAKE"], "build", *lean], env, heavy=Path(env["RTDB_HEAVY"]).is_file())
            subprocess.run(command, cwd=HERE, env=env, check=True)
            record_lean_pass(HERE, "rtdb", lean)

    def verify_verus():
        objects = ["--logkeeper-objects", str(args.logkeeper_objects)] if args.logkeeper_objects else []
        subprocess.run([sys.executable, str(HERE / "run_area.py"), *objects, *verus], env=env, check=True)

    def verify_link():
        areas = [flag for area in link for flag in ("--area", area)]
        subprocess.run([sys.executable, str(LINK / "run.py"), "--lake", env["RTDB_LAKE"], *areas], env=env, check=True)

    failed = []
    for name, selected, verify in (("Lean", lean, verify_lean), ("Verus", verus, verify_verus), ("Link", link, verify_link)):
        if not selected:
            continue
        try:
            verify()
        except ERRORS as error:
            print(f"FAIL {name}: {error}", file=sys.stderr, flush=True)
            failed.append(name)
    print(f"Failed: {', '.join(failed)}" if failed else "Every selected proof passed.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
