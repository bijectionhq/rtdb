"""List or run Verus areas, optionally selecting them by changed proof inputs."""

import argparse
import hashlib
import json
import os
import re
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace

from gate import ERRORS, ROOT, changed_paths, git, guarded, print_probe, probe, tool_environment, wait_for_disk

sys.path.insert(0, str(ROOT / "verification"))
import run

VERUS = ROOT / "verification/verus"
FOREIGN = VERUS / "foreign_contracts"
DEPENDENCIES = ROOT / "verification/rtdb/dependencies"


SHARED = {
    "Cargo.toml", "Cargo.lock", "verification/run.py", "verification/rtdb/run_area.py",
    "verification/rtdb/gate.py", "verification/rtdb/tools.env",
    "verification/rtdb/lakefile.lean", "verification/rtdb/lake-manifest.json",
}


def manifests(include_dependencies=True):
    roots = (VERUS, DEPENDENCIES) if include_dependencies else (VERUS,)
    available = {}
    for directory in roots:
        for manifest in sorted(directory.glob("*/area.json")):
            name = manifest.parent.name
            if name in available:
                raise ValueError(f"duplicate Verus area {name}")
            available[name] = manifest
    return available


def pinned_law(objects, manifests):
    """Read immutable Logkeeper blobs. Never use checkout bytes or fetch a missing revision."""
    sys.path.insert(0, str(ROOT / "rust/release"))
    from build import locked_logkeeper_revision, selected_logkeeper_revision
    from manifest import proof_logkeeper_ref

    revision = selected_logkeeper_revision(ROOT)
    if (locked_logkeeper_revision(ROOT / "Cargo.lock", {"logkeeper-law"}) != revision
            or proof_logkeeper_ref(ROOT) != revision):
        raise ValueError("the Logkeeper Cargo and Lake revisions must agree")
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env["GIT_NO_LAZY_FETCH"] = "1"

    def read(*args):
        return subprocess.check_output(["git", "--no-replace-objects", *args], cwd=objects, env=env)

    if read("cat-file", "-t", revision) != b"commit\n":
        raise ValueError(f"expected Logkeeper commit {revision}")
    captured = {}
    for manifest in manifests:
        names = json.loads(manifest.read_bytes())["logkeeper_law"]
        if (not isinstance(names, list) or not names
                or any(not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", name) for name in names)
                or len(set(names)) != len(names)):
            raise ValueError(f"invalid Logkeeper law modules in {manifest}")
        captured[manifest] = {
            name: read("cat-file", "blob", f"{revision}:law/src/{name}.rs") for name in names
        }
    return revision, captured


def area_inputs(manifest):
    callers = json.loads(manifest.read_bytes()).get("caller_sources", [])
    return {manifest, *(ROOT / path for path in run.verus_paths(manifest)), *(ROOT / path for path in callers)}


def affected_areas(paths, available):
    if paths & SHARED:
        return set(available)
    changed = {ROOT / path for path in paths}
    affected = set()
    for name, manifest in available.items():
        if changed & area_inputs(manifest) or any(
            path.is_relative_to(manifest.parent) or path.is_relative_to(FOREIGN) for path in changed
        ):
            affected.add(name)
    return affected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("areas", nargs="*")
    parser.add_argument("--affected", metavar="RANGE", help="git diff range or 'worktree'")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--logkeeper-objects", type=Path, help="include dependency areas using this local Git object store")
    args = parser.parse_args()
    available = manifests(args.logkeeper_objects is not None)
    selected = set(args.areas)
    if missing := selected - available.keys():
        parser.error(f"unknown Verus areas: {', '.join(sorted(missing))}")
    try:
        if args.affected:
            selected.update(affected_areas(
                changed_paths(None if args.affected == "worktree" else args.affected), available,
            ))
        elif not selected:
            selected.update(available)
        print(f"Verus areas: {', '.join(sorted(selected)) or '(none affected)'}", flush=True)
        if args.list or not selected:
            return 0
        env = tool_environment()
        versions, errors = probe(env, {"verus"})
        print_probe(versions, errors)
        if errors:
            return 1
        with tempfile.TemporaryDirectory(prefix="rtdb-verus-") as directory:
            scratch = Path(directory)
            evidence = args.evidence.resolve() if args.evidence else scratch / "evidence"
            evidence.mkdir(parents=True, exist_ok=False)

            tools = {}
            for key in ("RTDB_VERUS", "RTDB_Z3", "RTDB_HEAVY"):
                binary = Path(shutil.which(env[key], path=env.get("PATH")) or env[key]).resolve()
                env[key] = str(binary)
                with binary.open("rb") as stream:
                    tools[key] = {"path": str(binary), "sha256": hashlib.file_digest(stream, "sha256").hexdigest()}
            env["VERUS_Z3_PATH"] = env["RTDB_Z3"]
            upstream = [available[name] for name in sorted(selected) if available[name].is_relative_to(DEPENDENCIES)]
            dependencies = {}
            pins = {}
            if upstream:
                revision, dependencies = pinned_law(args.logkeeper_objects, upstream)
                pins["logkeeper_revision"] = revision
            (evidence / "run.json").write_text(json.dumps({
                "revision": git("rev-parse", "HEAD"),
                "dirty": bool(git("status", "--porcelain")),
                "mode": "verus-in-slot", "areas": sorted(selected),
                **pins,
                "tools": tools, "versions": {key: versions[key] for key in ("verus", "z3")},
                "inputs": {path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest() for path in sorted(SHARED)},
            }, indent=2) + "\n")

            def in_slot(command):
                worker = [sys.executable, str(Path(__file__).resolve()), "--verus-in-slot", *command[1:]]
                return guarded(worker, env, heavy=True)

            options = SimpleNamespace(
                verus=env["RTDB_VERUS"], evidence=evidence,
                verus_command=in_slot, verus_env=env, verus_wait=wait_for_disk,
            )
            run.verify_verus(options, scratch, areas=selected, dependencies=dependencies)
        return 0
    except (*ERRORS, TimeoutError) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    if sys.argv[1:2] == ["--verus-in-slot"]:
        # The machine semaphore invokes this worker with the slot already held.
        if os.environ.get("BIJECTION_LOCAL_EXECUTION") != "owner-authorized":
            raise SystemExit("local proof execution requires BIJECTION_LOCAL_EXECUTION=owner-authorized")
        sys.exit(run.run_verus_in_slot([os.environ["RTDB_VERUS"], *sys.argv[2:]]))
    sys.exit(main())
