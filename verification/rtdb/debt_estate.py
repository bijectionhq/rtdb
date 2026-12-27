"""What RTDB can check, what each check needs, and which checks have a recorded pass, for `debt.py`."""

from functools import cache
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import sys

from debt import cargo_needs, cargo_packages, lean_needs, passed_lean_modules
from gate import ERRORS, GUARD, HERE, ROOT
from proof_cache import lean_closure, recorded
from run_area import DEPENDENCIES, area_input_digests, manifests, pinned_sources

LINK = HERE / "link"
TLA = ROOT / "verification/tla"
sys.path.append(str(LINK))
from registry import load_specs  # noqa: E402  (the Link registry)

LEDGER = ROOT / "VERIFY-DEBT.md"
LEAN_PREFIX = "RTDB"
LEAN_DEFAULT = ("RTDB",)
RECORDS = (("verus-v1", "rtdb-*"), ("link-v1", "rtdb/*"), ("lean-v1/modules", "rtdb/*"))
# A Link record names its platform only through its key.
PLATFORMS = ("darwin-arm64", "darwin-x86_64", "linux-aarch64", "linux-x86_64")
areas = cache(manifests)
LOGKEEPER = str(Path("verification/rtdb") / ".lake" / "packages" / "logkeeper")


def verus_runner(name):
    command = f"{GUARD} python3 -B verification/rtdb/run_area.py"
    if areas()[name].is_relative_to(DEPENDENCIES):
        command += f' --logkeeper-objects "${{LOGKEEPER_OBJECTS:-{LOGKEEPER}}}"'
    return command


def module_name(path):
    return ".".join(path.relative_to(HERE).with_suffix("").parts)


@cache
def names():
    return {
        "lean": {module_name(path) for path in (HERE / "RTDB.lean", *(HERE / "RTDB").rglob("*.lean"))},
        "verus": set(areas()),
        "link": set(load_specs()),
        "tla": {path.parent.name for path in TLA.glob("*/cases.json")},
        "crate": set(cargo_packages(ROOT)),
    }


@cache
def parts():
    """The checks that each larger check runs."""
    root = HERE / "RTDB.lean"
    reached = lean_closure(HERE, {root: root.read_text(encoding="utf-8")})
    return {"lean/RTDB": {f"lean/{module_name(path)}" for path in reached
                          if path.suffix == ".lean" and path.is_relative_to(HERE)} - {"lean/RTDB"}}


def link_needs():
    """The Lean modules that each area binds to. `mappings.py` adds imports to every area."""
    modules = names()["lean"]
    shared = set(re.findall(r'"(RTDB\.[\w.]+)"', (LINK / "mappings.py").read_text(encoding="utf-8")))
    needs = {}
    for area, files in load_specs().items():
        proof = (LINK / "areas" / area / "Equivalences.lean").read_text(encoding="utf-8")
        found = shared | set(re.findall(r"^import\s+(\S+)", proof, re.MULTILINE))
        found.update(reference.rpartition(".")[0] for path, mirrors in files.items() if path != "types"
                     for reference in mirrors.values() if reference)
        needs[f"link/{area}"] = {f"lean/{module}" for module in found & modules}
    return needs


def needs():
    actors = {path.parent.name: json.loads(path.read_text(encoding="utf-8"))["crate"] for path in TLA.glob("*/cases.json")}
    return {
        **lean_needs(HERE, names()["lean"]),
        **cargo_needs(ROOT, cargo_packages(ROOT)),
        **link_needs(),
        # An actor's transitions come from a test of its crate.
        **{f"tla/{actor}": {f"crate/{crate}"} for actor, crate in actors.items()},
    }


def pinned_version(tool):
    text = (HERE / "tools.env").read_text(encoding="utf-8")
    return re.search(rf"^{tool}=(\S+)$", text, re.MULTILINE)[1]


def passed_verus(wanted):
    """The areas that passed with these inputs and the pinned verifier and solver, anywhere."""
    pins = {"verus": (pinned_version("RTDB_VERUS_VERSION"), pinned_version("RTDB_VERUS_RUST_VERSION")),
            "z3": (pinned_version("RTDB_Z3_VERSION"),)}
    available = areas()
    passed = set()
    for area in wanted & available.keys():
        passes = [
            result for result in recorded("verus-v1", f"rtdb-{area}")
            if result.get("status") == "PASS"
            and all(re.search(rf"(?<![\w.]){re.escape(pin)}\b", result.get("versions", {}).get(tool, ""))
                    for tool, versions in pins.items() for pin in versions)
        ]
        if passes:
            manifest = available[area]
            blobs = None
            if manifest.is_relative_to(DEPENDENCIES):
                objects = Path(os.environ.get("LOGKEEPER_OBJECTS") or ROOT / LOGKEEPER)
                try:
                    _, sources = pinned_sources(objects, [manifest])
                    blobs = sources[manifest]
                except (*ERRORS, KeyError) as error:
                    print(f"verus/{area}: {error}", file=sys.stderr)
                    continue
            inputs = area_input_digests(manifest, blobs)
            if any(result.get("input_digests") == inputs for result in passes):
                passed.add(area)
    return passed


def load_link_runner():
    # The runner of the Lean and Verus cases has the same file name.
    spec = spec_from_file_location("rtdb_link_run", LINK / "run.py")
    if spec is None or spec.loader is None:
        raise ValueError("cannot load verification/rtdb/link/run.py")
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def passed_link(areas):
    """The areas whose equivalences and controls all passed on one platform."""
    records = {area: found for area in sorted(areas) if (found := list(recorded("link-v1", f"rtdb/{area}")))}
    if not records:
        return set()
    runner = load_link_runner()
    specs = {area: files for area, files in load_specs().items() if area in records}
    dependencies = runner.dependency_sources(specs, HERE, "lake", True)
    passed = set()
    for area, files in specs.items():
        texts, controls = runner.area_texts(area, files, dependencies)
        wanted = {"equivalences", *(runner.control_case(control, dependencies) for control in controls)}
        for platform in PLATFORMS:
            key = runner.area_key(area, texts, platform)
            if wanted <= {case for record in records[area] if record.get("key") == key for case in record.get("cases", {})}:
                passed.add(area)
    return passed


def passed(wanted):
    found = {f"lean/{module}" for module in passed_lean_modules(HERE, "rtdb", names()["lean"])}
    for kind, judge in (("verus", passed_verus), ("link", passed_link)):
        chosen = {check.removeprefix(f"{kind}/") for check in wanted if check.startswith(f"{kind}/")}
        try:
            found.update(f"{kind}/{area}" for area in judge(chosen))
        except (*ERRORS, KeyError) as error:
            # Inputs that do not resolve cannot be shown to have passed.
            print(f"{kind}: {error}", file=sys.stderr)
    return found


def command(check):
    """How to run a check so that its pass is recorded. TLA+ suites leave no record."""
    kind, _, name = check.partition("/")
    if kind == "verus":
        return f"{verus_runner(name)} {name}"
    rtdb = f"{GUARD} python3 -B verification/rtdb"
    return {
        "lean": f"{rtdb}/proof_cache.py lean-build --lean-dir verification/rtdb --repo rtdb {name}",
        "link": f"{rtdb}/link/run.py --area {name}",
        "tla": f"python3 verification/tla/check.py {name}",
        "crate": f"cargo test --locked -p {name}",
    }.get(kind)
