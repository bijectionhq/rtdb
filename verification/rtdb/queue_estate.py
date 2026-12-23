"""What a change of RTDB can affect, what each proof weighs and how it runs, for `verification/verify_queue.py`.

Three checks stay outside the queue. The axiom audit (`audit_axioms.py --module RTDB`) needs every Lean module built on
one machine, `shell_gate.py --logkeeper-root` needs a clean checkout of the pinned Logkeeper, and a run of the Lean cases
and native replays of `verification/run.py` needs artifacts that another tool builds.
"""

from functools import cache
import json
from pathlib import Path

from debt import cargo_packages
from debt_estate import GUARD, HERE, LINK, ROOT, TLA, load_specs, names
from run_area import affected_areas, manifests, run  # `run` is verification/run.py
import verify_changed
from verify_queue import count_declarations, count_functions, owner, package_folders

RTDB = "python3 -B verification/rtdb"
# What has to hold before any check of a kind can pass: the command, and the kinds that it guards.
PREFLIGHT = {
    "cargo-lock": ("cargo metadata --locked --format-version 1 > /dev/null", ("crate",)),
    "tla-tools": ('test -f "${TLA2TOOLS_JAR:-}"', ("tla",)),
}
GATES = {
    # Every shell with its mutants, the crate graph, the schemas and the bindings of the Verus areas.
    "landing": "dev/lint-vocabulary.sh",
    "landing-selftest": "python3 -B dev/test_check_static.py",
    # `landing` runs the other self-tests of the crate graph.
    "crate-graph-selftest": "python3 -I -B tools/crate-graph/tools/test_ideal.py",
    "cycle-selftest": "python3 -I -B tools/crate-graph/tools/test_cyclegate.py",
    "stale-refs-selftest": "python3 -I -B tools/crate-graph/tools/test_stalerefs.py",
    "inventory": f"{RTDB}/check_inventory.py",
    "census": f"{RTDB}/census.py --check",
    "census-selftest": f"{RTDB}/test_glue.py",
    "proof-index": f"{RTDB}/proof_index.py --check",
    "proof-index-selftest": f"{RTDB}/test_proof_index.py",
    "bindings-selftest": f"{RTDB}/check_verus_bindings.py --self-test",
    "unsafe-sites": "python3 -B verification/unsafe_sites.py",
    "unsafe-sites-selftest": "python3 -B verification/unsafe_sites.py --self-test",
    "ghost-cfg": "python3 -B verification/ghost_cfg.py",
    "ghost-cfg-selftest": "python3 -B verification/ghost_cfg_selftest.py",
    "vacuity": "python3 -B verification/vacuity_audit.py --check",
    "vacuity-selftest": "python3 -B verification/vacuity_audit_selftest.py",
    "reviewed-shells": f"{RTDB}/shell_audit.py --check",
    "reviewed-shells-selftest": f"{RTDB}/test_shell_audit.py",
    "controls-writer-selftest": "python3 -B verification/gen_controls_selftest.py",
    "controls-repair-selftest": "python3 -B verification/heal_controls_selftest.py",
    "scaffold-selftest": "python3 -B verification/scaffold_selftest.py",
    "scaffold-estate-selftest": "python3 -B verification/test_scaffold_estate.py",
    "lean-cases": "python3 -B verification/run.py --check-case-list",
    "authz-selftest": "python3 -B verification/authz/test_call_graph.py",
    "release-selftest": "python3 -B -m unittest discover -s rust/release",
    "gate-selftest": f"{RTDB}/gate.py --selftest",
    "debt-selftest": f"{RTDB}/debt_selftest.py",
    "queue-selftest": "python3 -B verification/verify_queue_selftest.py",
    # The profiler, the generated mutants and the scopes of controls too.
    "verus-selftest": "python3 -B verification/run.py --selftest-verus-coverage",
    "link-selftest": f"{GUARD} {RTDB}/link/run.py --selftest",
    "axioms-selftest": f"{GUARD} {RTDB}/audit_axioms.py --selftest",
}
DEPENDENCIES = HERE / "dependencies"
# Lake clones the pinned Logkeeper there. An unset variable would end the script, which runs under `set -u`.
LOGKEEPER = '"${LOGKEEPER_OBJECTS:-verification/rtdb/.lake/packages/logkeeper}"'
# What writes the transitions of every actor.
TLA_WRITER = "rust/crates/effects/src/actor"
areas = cache(manifests)
link_specs = cache(load_specs)


@cache
def cases(suite: str) -> dict:
    return json.loads((TLA / suite / "cases.json").read_text(encoding="utf-8"))


def affected_suites(changed: set[str]) -> set[str]:
    """The suites whose folder, crate or shared files changed."""
    home = TLA.relative_to(ROOT).as_posix()
    shared = {path for path in changed
              if path.startswith((f"{TLA_WRITER}.rs", f"{TLA_WRITER}/"))
              or (path.rpartition("/")[0] == home and path.endswith((".tla", ".py")))}
    if shared:
        return names()["tla"]
    folders = package_folders(ROOT, cargo_packages(ROOT))
    crates = {owner(path, folders) for path in changed}
    return {suite for suite in names()["tla"] if cases(suite)["crate"] in crates
            or any(path.startswith(f"{home}/{suite}/") for path in changed)}


def affected(base: str, changed: set[str]) -> set[str]:
    """The proofs that read a changed file. A changed runner selects none, because the gates hold its self-test.

    The vendored libraries are no packages of the workspace, so a change of one selects every crate here.
    """
    read = changed - verify_changed.RUNNERS.keys()
    vendored = any(path.startswith("rust/vendor/") for path in read)
    return {
        *(f"crate/{name}" for name in names()["crate"] if vendored),
        *(f"lean/{module}" for module in verify_changed.lean_modules(read)),
        *(f"verus/{area}" for area in affected_areas(read, areas())),
        *(f"link/{area}" for area in verify_changed.link_areas(read)),
        *(f"tla/{suite}" for suite in affected_suites(read)),
    }


def proofs() -> set[str]:
    return {
        # A changed pin selects every module that a library builds.
        *(f"lean/{module}" for module in verify_changed.lean_modules(verify_changed.LEAN_PINS)),
        *(f"{kind}/{name}" for kind in ("verus", "link", "tla") for name in names()[kind]),
    }


@cache
def functions(path: Path) -> int:
    return count_functions((ROOT / path).read_text(encoding="utf-8"))


def weight(check: str) -> int:
    kind, _, name = check.partition("/")
    if kind == "lean":
        return count_declarations(HERE.joinpath(*name.split(".")).with_suffix(".lean").read_text(encoding="utf-8"))
    if kind == "verus":
        # The Logkeeper sources that a dependency area mounts are not in this repository, so they do not count.
        controls = json.loads(areas()[name].read_text(encoding="utf-8"))["controls"]
        return sum(map(functions, run.verus_paths(areas()[name]))) * (1 + len(controls))
    if kind == "link":
        controls = LINK / "areas" / name / "controls.json"
        mirrors = sum(len(found) for path, found in link_specs()[name].items() if path != "types")
        return mirrors + (len(json.loads(controls.read_text(encoding="utf-8"))) if controls.is_file() else 0)
    # TLC runs once for each configuration: the baseline and the controls.
    return 1 + len(cases(name)["controls"])


def run_parts(check: str) -> tuple[str, str]:
    """The command that records a pass, and what names this proof after it. A TLA+ suite leaves no record."""
    kind, _, name = check.partition("/")
    if kind == "lean":
        return f"{GUARD} {RTDB}/proof_cache.py lean-build --lean-dir verification/rtdb --repo rtdb", name
    if kind == "verus":
        upstream = areas()[name].is_relative_to(DEPENDENCIES)
        return f"{GUARD} {RTDB}/run_area.py{f' --logkeeper-objects {LOGKEEPER}' if upstream else ''}", name
    if kind == "link":
        return f"{GUARD} {RTDB}/link/run.py", f"--area {name}"
    # It reads TLA2TOOLS_JAR and refuses to start without it.
    return "python3 -B verification/tla/check.py", name
