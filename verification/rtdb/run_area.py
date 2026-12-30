"""List or run Verus areas, optionally selecting them by changed proof inputs."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace

from gate import ERRORS, ROOT, changed_paths, git, guarded, print_probe, probe, tool_environment, wait_for_disk
from proof_cache import CaseRecord, cache_config, compute_key, get_cached_result, host_platform_id, put_cached_result

sys.path.insert(0, str(ROOT / "verification"))
import control_scope
import run

VERUS = ROOT / "verification/verus"
FOREIGN = VERUS / "foreign_contracts"
DEPENDENCIES = ROOT / "verification/rtdb/dependencies"


# It names the tools' paths on this machine and their pinned versions. A key has the versions that the tools report.
TOOLS = "verification/rtdb/tools.env"
SHARED = {
    "verification/run.py", "verification/mutants.py", "verification/control_scope.py",
    "verification/rtdb/run_area.py", "verification/rtdb/datum_sources.py", "verification/rtdb/macro_sources.py",
    "verification/rtdb/gate.py", TOOLS,
}
# Cargo resolves the derives of an area with `macros`. All four files name the pinned Logkeeper commit.
CARGO = {"Cargo.toml", "Cargo.lock"}
PINS = CARGO | {"verification/rtdb/lakefile.lean", "verification/rtdb/lake-manifest.json"}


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


def pinned_sources(objects, manifests):
    """Read immutable Logkeeper blobs. Never use checkout bytes or fetch a missing revision."""
    sys.path.insert(0, str(ROOT / "rust/release"))
    from build import locked_logkeeper_revision, selected_logkeeper_revision
    from manifest import proof_target
    from upstream_evidence import Contract

    revision = selected_logkeeper_revision(ROOT)
    if locked_logkeeper_revision(ROOT / "Cargo.lock", {"logkeeper-law", "logkeeper-contract"}) != revision:
        raise ValueError("Cargo.lock resolves the Logkeeper contract crates at another revision than Cargo.toml")
    proof_target(ROOT, Contract(ROOT, revision))
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env["GIT_NO_LAZY_FETCH"] = "1"

    def read(*args):
        return subprocess.check_output(["git", "--no-replace-objects", *args], cwd=objects, env=env)

    if read("cat-file", "-t", revision) != b"commit\n":
        raise ValueError(f"expected Logkeeper commit {revision}")
    captured = {}
    for manifest in manifests:
        paths = run.logkeeper_sources(json.loads(manifest.read_bytes()))
        captured[manifest] = {path: read("cat-file", "blob", f"{revision}:{path}") for path in paths}
    return revision, captured


def area_inputs(manifest, changed=()):
    config = json.loads(manifest.read_bytes())
    paths = {*run.verus_paths(manifest), *run.macro_sources.inputs(ROOT, config, changed), *config.get("caller_sources", []),
             *(CARGO if config.get("macros") else ()), *(PINS if "logkeeper_sources" in config else ())}
    if any(Path(path).is_relative_to(run.datum_sources.CRATE) for path in paths):
        paths.update(CARGO)
    return {manifest, *(ROOT / path for path in paths)}


def affected_areas(paths, available):
    if paths & SHARED:
        return set(available)
    changed = {ROOT / path for path in paths}
    affected = set()
    for name, manifest in available.items():
        if changed & area_inputs(manifest, changed) or any(
            path.is_relative_to(manifest.parent) or path.is_relative_to(FOREIGN) for path in changed
        ):
            affected.add(name)
    return affected


def area_input_digests(manifest, dep_blobs=None):
    digests = {}
    files = set(area_inputs(manifest))
    for path in sorted(manifest.parent.rglob("*")):
        if path.is_file():
            files.add(path)
    if FOREIGN.is_dir():
        for path in sorted(FOREIGN.rglob("*.rs")):
            if path.is_file():
                files.add(path)
    for rel in sorted(SHARED - {TOOLS}):
        p = ROOT / rel
        if p.is_file():
            files.add(p)
    for path in sorted(files):
        rel = path.relative_to(ROOT)
        if rel.is_relative_to(run.datum_sources.CRATE) or path.is_file():
            digests[rel.as_posix()] = hashlib.sha256(run.datum_sources.read_bytes(ROOT, rel)).hexdigest()
    for rel, body in sorted((dep_blobs or {}).items()):
        digests[f"logkeeper:{rel}"] = hashlib.sha256(body).hexdigest()
    return digests


def case_keys(config):
    """For each case, the key of any pass and the key of a pass that the whole area judged."""
    baseline = compute_key("case", {
        "case": "baseline", "required_functions": config.get("required_functions", {}),
    })
    keys = {"baseline": (baseline, baseline)}
    for name, control in config.get("controls", {}).items():
        case = {"case": name, "control": control}
        keys[name] = (compute_key("case", case), compute_key("case", {**case, "controls": "full"}))
    return keys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("areas", nargs="*")
    parser.add_argument("--affected", metavar="RANGE", help="git diff range or 'worktree'")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--logkeeper-objects", type=Path, help="include dependency areas using this local Git object store")
    parser.add_argument("--profile", nargs="?", const="", metavar="FUNCTION",
                        help="explain what the named areas' baselines spend Z3 on: FUNCTION, or the costliest functions")
    parser.add_argument("--mutants", action="store_true",
                        help="also survey the generated mutants of areas that do not register them, and use no cached pass")
    parser.add_argument("--no-cache", action="store_true", help="bypass S3 proof cache reads and writes")
    parser.add_argument("--cached-only", action="store_true",
                        help="print the selected areas without a recorded pass and run no proof")
    parser.add_argument("--full-controls", action="store_true",
                        help="judge every control on the whole area, not only where its edit can show")
    parser.add_argument("-j", "--jobs", type=int, default=control_scope.default_jobs("RTDB_VERUS_JOBS"),
                        help="parallel control workers per area (default: %(default)s, by processors and memory)")
    parser.add_argument("--keep-going", action="store_true",
                        help="continue across areas on failure and report summary")
    args = parser.parse_args()
    if args.cached_only and (args.no_cache or args.evidence or args.profile is not None or cache_config() is None):
        parser.error("--cached-only reads the proof cache: configure it, and ask for no evidence or profile")
    if args.mutants and (args.cached_only or args.profile is not None):
        parser.error("--mutants runs proofs: ask for no --cached-only or --profile")
    if args.no_cache:
        os.environ["BIJECTION_PROOF_CACHE_DISABLE"] = "1"
    if args.profile is not None and not args.areas:
        parser.error("--profile needs an area before it, as in `run_area.py codec --profile`")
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
                revision, dependencies = pinned_sources(args.logkeeper_objects, upstream)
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
                verus_command=in_slot, verus_env=env, verus_wait=wait_for_disk, profile=args.profile,
                mutants=args.mutants, full_controls=args.full_controls,
                verus_slot=lambda command: guarded(command, env, heavy=True),
            )
            if args.profile is not None:
                run.verify_verus(options, scratch, areas=selected, dependencies=dependencies)
                return 0
            area_keys = {}
            for name in sorted(selected):
                manifest = available[name]
                digests = area_input_digests(manifest, dependencies.get(manifest))
                area = {
                    "repo": "rtdb",
                    "area": name,
                    "platform": host_platform_id(),
                    "verus": versions["verus"],
                    "z3": versions["z3"],
                    "input_digests": digests,
                }
                # As for a case: the key of any pass, then that of a pass with every control judged on the whole area.
                area_keys[name] = (compute_key("verus-v1", area),
                                   compute_key("verus-v1", {**area, "controls": "full"}), digests)
            cached = set()
            if not args.mutants and not args.evidence and cache_config() is not None:
                with ThreadPoolExecutor(max_workers=8) as pool:
                    futs = {
                        pool.submit(get_cached_result, "verus-v1", f"rtdb-{name}", keys[args.full_controls], digests): name
                        for name, (*keys, digests) in area_keys.items()
                    }
                    for fut in as_completed(futs):
                        if fut.result() is not None:
                            cached.add(futs[fut])
            uncached = set()
            for name in sorted(selected):
                if name in cached:
                    print(f"[CACHE HIT] rtdb verus/{name} (S3)", flush=True)
                else:
                    uncached.add(name)
            if args.cached_only:
                for name in sorted(uncached):
                    print(f"[CACHE MISS] {name}")
                return 1 if uncached else 0
            if uncached:
                use_case_cache = not args.mutants and not args.evidence and cache_config() is not None
                case_records = {}
                if use_case_cache:
                    toolchain = {k: versions[k] for k in ("verus", "z3")}
                    for name in sorted(uncached):
                        manifest = available[name]
                        config = json.loads(manifest.read_bytes())
                        digests = area_keys[name][-1]
                        manifest_rel = manifest.relative_to(ROOT).as_posix()
                        source_digests = {k: v for k, v in digests.items() if k != manifest_rel}
                        rec_key = compute_key("verus-case-v1", {
                            "repo": "rtdb",
                            "area": name,
                            "platform": host_platform_id(),
                            "verus": versions["verus"],
                            "z3": versions["z3"],
                            "flags": config.get("flags", []),
                            "sources": source_digests,
                        })
                        record = CaseRecord("verus-case-v1", f"rtdb-{name}", rec_key, toolchain)
                        case_records[name] = (record, case_keys(config))

                def on_area_pass(name):
                    if args.mutants or args.evidence:
                        return
                    *keys, digests = area_keys[name]
                    for key in keys if args.full_controls else keys[:1]:
                        put_cached_result("verus-v1", f"rtdb-{name}", key, {
                            "area": name,
                            "status": "PASS",
                            "versions": {k: versions[k] for k in ("verus", "z3")},
                            "input_digests": digests,
                        })

                run.verify_verus(
                    options, scratch, areas=uncached, dependencies=dependencies,
                    case_records=case_records if use_case_cache else None,
                    jobs=args.jobs,
                    on_area_pass=on_area_pass,
                    keep_going=args.keep_going,
                )
        return 0
    except (*ERRORS, TimeoutError) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    if sys.argv[1:2] == ["--verus-in-slot"]:
        # The machine semaphore invokes this worker with the slot already held.
        if os.environ.get("RTDB_LOCAL_EXECUTION") != "owner-authorized":
            raise SystemExit("local proof execution requires RTDB_LOCAL_EXECUTION=owner-authorized")
        sys.exit(run.run_verus_in_slot([os.environ["RTDB_VERUS"], *sys.argv[2:]]))
    sys.exit(main())
