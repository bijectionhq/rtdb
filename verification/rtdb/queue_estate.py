"""What a change of RTDB can affect, what each proof weighs and how it runs, for `verification/verify_queue.py`.

One check stays outside the queue: the Lean cases and native replays of `verification/run.py` need artifacts that another
tool builds. What needs a deployment, an object store or a person is no check here either.

`queue_estate.py --ledger` lists the commands of VERIFY-DEBT.md that no check of the queue runs, and the new entries that
name no check at all. An entry with a line that starts with a mark of `OUTSIDE` says so itself: it is counted, not listed.
"""

from collections import Counter
from functools import cache
import json
from pathlib import Path
import re
import sys
import tomllib
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from debt import COMMAND_RE, cargo_packages, command_checks, read_entries, read_owed  # noqa: E402
import debt_estate  # noqa: E402
from debt_estate import GUARD, HERE, LINK, ROOT, TLA, areas, load_specs, names
from run_area import affected_areas, run  # `run` is verification/run.py
import verify_changed
from verify_queue import count_declarations, count_functions, owner, package_folders

RTDB = "python3 -B verification/rtdb"
# What has to hold before any check of a kind can pass: the command, and the kinds that it guards.
PREFLIGHT = {
    "cargo-lock": ("cargo metadata --locked --format-version 1 > /dev/null", ("crate",)),
    "tla-tools": ("python3 -B verification/tla/check.py --tools", ("tla",)),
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
    "stand-ins": f"{RTDB}/stand_ins.py --check",
    "stand-ins-selftest": f"{RTDB}/test_stand_ins.py",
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
    "preflight-selftest": "python3 -B verification/preflight_selftest.py",
    "preflight-estate-selftest": "python3 -B verification/preflight_estate_selftest.py",
    "simulation-map-selftest": f"{RTDB}/dst_shell_map_selftest.py",
    "ledger": f"{RTDB}/queue_estate.py --ledger",
    "ledger-selftest": f"{RTDB}/queue_estate.py --selftest",
    # It builds the modules that this machine lacks.
    "axioms": f"(cd verification/rtdb && {GUARD} lake build RTDB rtdb-oracle) && {GUARD} {RTDB}/audit_axioms.py --module RTDB",
    # Clippy compiles every target of every crate, so it holds what `cargo check` would.
    "lint/clippy": "cargo clippy --locked --workspace --all-targets -- -D warnings",
    "lint/docs": "cargo doc --locked --workspace --no-deps",
    "lint/wasi": "cargo build --locked -p rtdb-typed-engine --target wasm32-wasip1",
    "lint/bench-lock": "cargo metadata --locked --format-version 1 --manifest-path bench/Cargo.toml > /dev/null",
    "lint/alerts": "promtool check rules monitoring/rtdb-alerts.yml monitoring/logkeeper-alerts.yml",
    "terraform/format": "terraform fmt -check -recursive aws/terraform",
}
TERRAFORM = (
    "rtdb-cell", "rtdb-cell/keeper-fleet", "rtdb-cell/modules/store-endpoint", "rtdb-pool",
    "rtdb-pool/modules/member-network",
)
for _root in TERRAFORM:
    _terraform = f"terraform -chdir=aws/terraform/{_root}"
    GATES[f"terraform/{_root}"] = (
        f"{_terraform} init -backend=false -input=false && {_terraform} validate && {_terraform} test")
for _script in ("identity", "leave"):  # Linux alone runs them.
    GATES[f"terraform/keeper-{_script}"] = (
        f'bash aws/terraform/rtdb-cell/keeper-fleet/tests/{_script}.sh "$(mktemp -d)"')
# What writes the transitions of every actor.
TLA_WRITER = "rust/crates/effects/src/actor"
# The tests of a crate under a feature that no other profile turns on alone.
ALONE = {"rtdb-log": ("memory",)}
for _name, _folder in cargo_packages(ROOT).items():
    # The crate's own check runs the default features.
    if set(tomllib.loads((_folder / "Cargo.toml").read_text(encoding="utf-8")).get("features", ())) - {"default"}:
        GATES[f"features/{_name}"] = f"cargo test --locked -p {_name} --all-features"
    for _feature in ALONE.get(_name, ()):
        GATES[f"features/{_name}-{_feature}"] = f"cargo test --locked -p {_name} --features {_feature}"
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
    """The command that records a pass, and what names this proof after it. A TLA+ suite names none."""
    kind, _, name = check.partition("/")
    if kind == "lean":
        return f"{GUARD} {RTDB}/proof_cache.py lean-build --lean-dir verification/rtdb --repo rtdb", name
    if kind == "verus":
        return debt_estate.verus_runner(name), name
    if kind == "link":
        return f"{GUARD} {RTDB}/link/run.py", f"--area {name}"
    return "python3 -B verification/tla/check.py", name


# The marks of an entry that says itself why no check of the queue discharges it.
OUTSIDE = ("To write first", "By hand", "Needs a machine", "For a person", "Nothing to run")
# Tools that plan, write or measure. No entry owes a run of one.
TOOLS = frozenset(("debt.py", "verify_queue.py", "verify_changed.py", "preflight.py", "pin_sync.py"))
SCRIPT_NAME_RE = re.compile(r"(?:[\w./{},-]*/)?([\w{},-]+\.(?:py|sh))\b")


@cache
def scripts() -> dict[str, str]:
    """Each script that a gate runs, and that gate. `landing` runs what its two shell scripts name."""
    found = {}
    for path in ("dev/lint-vocabulary.sh", "dev/check-static.sh"):
        for name in SCRIPT_NAME_RE.findall((ROOT / path).read_text(encoding="utf-8")):
            found[name] = "gate/landing"
    # `check.py` of the crate graph calls the others.
    for name in ("persisted.py", "ideal.py", "purity.py", "sealed.py", "production_features.py"):
        found[name] = "gate/landing"
    for gate, command in GATES.items():
        for name in SCRIPT_NAME_RE.findall(command):
            found.setdefault(name, f"gate/{gate}")
    return found


def run_by(command: str) -> str | None:
    """A check, or the kind of all checks, that runs what a command of the ledger runs. None without one."""
    # The runner of the queue passes the Logkeeper sources itself.
    command = re.sub(r" --logkeeper-objects \S+", "", command)
    words = command.split()
    options = {word for word in words if word.startswith("-")}
    if words[0] == "cargo":
        if words[1:2] in (["clippy"], ["check"]) or words[1:2] == ["build"] and "--workspace" in options:
            return "gate/lint/clippy"
        if words[1:2] in (["metadata"], ["generate-lockfile"]):
            return "gate/lint/bench-lock" if "bench/Cargo.toml" in words else "preflight/cargo-lock"
        if words[1:2] == ["doc"]:
            return "gate/lint/docs"
        if "wasm32-wasip1" in words:
            return "gate/lint/wasi"
        if words[1:2] not in (["test"], ["build"]) or options & {"--ignored", "--include-ignored"}:
            return None
        if not options - {"--locked"} or words[-1] in ("-p", "<crate>"):
            return "crate"
        if options & {"--all-features", "--features"}:
            crates = [name for option, name in zip(words, words[1:]) if option in ("-p", "--package")]
            gates = [f"features/{name}" for name in crates]
            return f"gate/{gates[0]}" if gates and all(gate in GATES for gate in gates) else None
    elif words[0] == "terraform":
        if "fmt" in words:
            return "gate/terraform/format"
        if not {"init", "validate", "test"} & set(words):
            return None
        root = next((word.partition("aws/terraform/")[2] for word in words if word.startswith("-chdir=")), "rtdb-cell")
        return f"gate/terraform/{root}" if root in TERRAFORM else None
    elif words[0] == "promtool":
        return "gate/lint/alerts"
    elif words[0] == "lake" and "rtdb-oracle" in words:
        return "gate/axioms"
    elif "unittest" in words and any(word.startswith(("shell_tests", "shell_gate")) for word in words):
        return "gate/landing"
    elif "rust/release" in command or "unittest test_build" in command:
        return "gate/release-selftest"
    checks = command_checks(command, names(), debt_estate)
    if not any(check.startswith("run/") for check in checks):
        return checks[0]
    found = [name for word in words for name in SCRIPT_NAME_RE.findall(word)]
    if "run_area.py" in found and words[-1] in ("<area>", "AREA"):
        return "verus"
    return next((scripts()[name] for name in found if name in scripts()), None)


def unrun(text: str) -> tuple[Counter[str], list[tuple[int, str]]]:
    """How many entries of a ledger carry each mark, and what no check of the queue discharges in the others."""
    marked: Counter[str] = Counter()
    left = []
    first, incoming = (text[:text.find(f"\n## {title}\n") + 1].count("\n") for title in ("Run first", "Incoming"))
    for entry in read_entries(text.split("\n")):
        # The rules and the plan at the top name commands and owe none.
        if entry.start < first:
            continue
        mark = next((mark for line in entry.text.split("\n") for mark in OUTSIDE
                     if re.match(rf"(?:- )?{mark}\b", line.strip())), None)
        if mark:
            marked[mark] += 1
            continue
        commands = [
            command for code in re.findall(r"`([^`]+)`", entry.text)
            if re.match(rf"{COMMAND_RE.pattern}|promtool |dev/\S+\.sh$", command := " ".join(code.split()))
        ]
        left += [(entry.start + 1, f"no check of the queue runs `{command}`") for command in commands
                 if TOOLS.isdisjoint(SCRIPT_NAME_RE.findall(command)) and run_by(command) is None]
        if entry.start > incoming and not commands and not read_owed(entry.text, names(), debt_estate).checks:
            left.append((entry.start + 1, "the entry has neither a check nor a mark"))
    return marked, left


class LedgerTests(unittest.TestCase):
    def test_debt_commands_select_the_same_verus_inputs_as_the_plan(self):
        for area in ("segment_collection", "fold"):
            check = f"verus/{area}"
            command = debt_estate.command(check)
            self.assertEqual(command, " ".join(run_parts(check)))
            self.assertEqual("--logkeeper-objects" in command, area == "segment_collection")

    def test_dependency_pass_requires_the_pinned_blobs(self):
        area = "segment_collection"
        manifest = areas()[area]
        blobs = {"law/example.rs": b"original"}
        versions = {tool: debt_estate.pinned_version(f"RTDB_{tool.upper()}_VERSION") for tool in ("verus", "z3")}
        versions["verus"] += " " + debt_estate.pinned_version("RTDB_VERUS_RUST_VERSION")
        record = {"status": "PASS", "versions": versions,
                  "input_digests": debt_estate.area_input_digests(manifest, blobs)}
        with mock.patch.object(debt_estate, "recorded", return_value=[record]), \
                mock.patch.object(debt_estate, "pinned_sources") as read:
            read.return_value = ("revision", {manifest: blobs})
            self.assertEqual(debt_estate.passed_verus({area}), {area})
            read.return_value = ("revision", {manifest: {"law/example.rs": b"changed"}})
            self.assertEqual(debt_estate.passed_verus({area}), set())
            read.side_effect = FileNotFoundError("missing objects")
            with mock.patch.object(sys, "stderr"):
                self.assertEqual(debt_estate.passed_verus({area}), set())

    def test_a_command_goes_to_the_check_that_runs_it(self):
        for command, check in {
            "python3 verification/rtdb/shell_gate.py append-witness group-commit": "gate/landing",
            "lake build RTDB.Query.All rtdb-oracle": "gate/axioms",
            "python3 -B verification/rtdb/shell_gate.py --selftest": "gate/landing",
            "cd verification/rtdb && python3 -B -m unittest shell_tests.log.LogShellTests.test_x": "gate/landing",
            "cargo test --locked -p rtdb-log --lib packet_": "crate/rtdb-log",
            "cargo test --locked": "crate",
            "python3 verification/rtdb/run_area.py packet_cover --logkeeper-objects <objects>": "verus/packet_cover",
            "cargo test --locked -p rtdb-log --features memory": "gate/features/rtdb-log",
            "cargo clippy --locked -p rtdb-log --all-targets -- -D warnings": "gate/lint/clippy",
            "terraform -chdir=aws/terraform/rtdb-pool test": "gate/terraform/rtdb-pool",
            "python3 verification/rtdb/census.py --check": "gate/census",
        }.items():
            with self.subTest(command):
                self.assertEqual(run_by(command), check)

    def test_a_command_that_no_check_runs_is_told(self):
        for command in ("terraform -chdir=aws/terraform/rtdb-cell apply", "dev/s3-contract-minio.sh now",
                        "cargo test --locked -p rtdb-conformance -- --ignored", "cargo bench -p rtdb-host"):
            with self.subTest(command):
                self.assertIsNone(run_by(command))

    def test_only_a_marked_entry_is_not_listed(self):
        text = ("- One. `cargo bench -p rtdb-host`\n- Two. `cargo bench -p rtdb-host`\n  By hand: a benchmark.\n"
                "- Three says By hand: in its middle. `cargo bench -p rtdb-tx`\n- Four was not run.")
        marked, left = unrun(text)
        self.assertEqual(marked, {"By hand": 1})
        self.assertEqual(left, [
            (1, "no check of the queue runs `cargo bench -p rtdb-host`"),
            (4, "no check of the queue runs `cargo bench -p rtdb-tx`"),
            (5, "the entry has neither a check nor a mark"),
        ])


def main() -> int:
    if sys.argv[1:] == ["--selftest"]:
        return not unittest.TextTestRunner().run(
            unittest.defaultTestLoader.loadTestsFromTestCase(LedgerTests)).wasSuccessful()
    if sys.argv[1:] != ["--ledger"]:
        sys.exit("usage: queue_estate.py (--ledger | --selftest)")
    marked, left = unrun(debt_estate.LEDGER.read_text(encoding="utf-8"))
    for line, reason in left:
        print(f"VERIFY-DEBT.md:{line}: {reason}")
    print(f"{len(left)} to repair; entries outside the queue: "
          + (", ".join(f"{count} {mark}" for mark, count in sorted(marked.items())) or "none"))
    return bool(left)


if __name__ == "__main__":
    sys.exit(main())
