"""List or run Verus areas, optionally selecting them by changed proof inputs."""

import argparse
import hashlib
import json
import os
import shutil
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace

from gate import ERRORS, ROOT, changed_paths, git, guarded, print_probe, probe, tool_environment, wait_for_disk

sys.path.insert(0, str(ROOT / "verification"))
import run

VERUS = ROOT / "verification/verus"
FOREIGN = VERUS / "foreign_contracts"


SHARED = {
    "Cargo.toml", "Cargo.lock", "verification/run.py", "verification/rtdb/run_area.py",
    "verification/rtdb/gate.py", "verification/rtdb/tools.env",
    "verification/rtdb/lakefile.lean", "verification/rtdb/lake-manifest.json",
}


def manifests():
    return {path.parent.name: path for path in sorted(VERUS.glob("*/area.json"))}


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
    args = parser.parse_args()
    available = manifests()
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
            (evidence / "run.json").write_text(json.dumps({
                "revision": git("rev-parse", "HEAD"),
                "dirty": bool(git("status", "--porcelain")),
                "mode": "verus-in-slot", "areas": sorted(selected),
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
            run.verify_verus(options, scratch, areas=selected)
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
