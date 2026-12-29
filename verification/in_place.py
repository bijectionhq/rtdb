#!/usr/bin/env python3
"""Check whole crates with Cargo Verus, against their real dependencies.

A mounted area compiles single files beside stand-ins. This runner compiles the crate that ships. `in_place.json` holds
for each such crate:

    features   the cargo features it is checked with, beside `verus`
    required   the functions that must be verified: name in Verus's report -> source file
               (Verus names a method after the module that defines its type, not after the file of the `impl`)
    controls   edits of a required function's body or contract that must break the postcondition of a named function

An exit code of 0 does not show that a contract was checked: Verus passes silently over one inside an item marked
`verifier::external`, and Cargo prints nothing for a crate that it does not build again. So a run passes only when the
report of that run names every required function as verified. `require_verified_functions` in `run.py` is that check.

    in_place.py CRATE                    compare the registry with the source, and name each line that a file with
                                         contracts lacks (`in_place_gates.py`); runs no tool
    in_place.py CRATE --complete         write those lines; runs no tool
    in_place.py CRATE --names            compile under the ghost cfg and prove nothing. A failure leaves the rest unchecked
    in_place.py CRATE --verify           prove the crate, then require each named function
    in_place.py CRATE --controls [NAME]  prove the crate, then run its controls

A pass writes `in_place_verified.json`: what the run named, and the digest of the source that it read. The census counts a
function of a whole crate by that record alone, and only while the crate still has that source.

Every run works in the copy of the workspace that `verus_workspace.py` makes, with what the checkout holds, committed
or not. A crate comes after the crates below it: only their exported contracts reach it. A control proves the module of the
function that must fail and no other. So it does not show what else its edit breaks.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib

sys.path.insert(0, str(Path(__file__).resolve().parent))
import in_place_gates  # noqa: E402
import mutants  # noqa: E402
import verus_workspace  # noqa: E402
from rtdb import datum_sources  # noqa: E402
from run import require_verified_functions, rust_function_at  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / "verification/in_place.json"
VERIFIED = REGISTRY.with_name("in_place_verified.json")
RUST = "1.100.0"  # the release that this Verus is built with
GATED = re.compile(r'(?<!not\()\bfeature = "verus"')  # a condition that no area meets
TARGET = "target"  # in the copy that `verus_workspace.py` makes
# A loop with an invariant carries a macro attribute. The areas enable this for themselves.
HYGIENE = "#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]"


def manifest(root: Path, crate: str) -> dict:
    return tomllib.loads((root / crate / "Cargo.toml").read_text())


def controlled(root: Path) -> set[str]:
    """The files that a control of some mounted area changes or judges, and those whose missing control is registered."""
    register = root / "verification/vacuity_audit.tsv"
    rows = [row.split("\t") for row in register.read_text().splitlines()] if register.is_file() else []
    return {row[1] for row in rows if row[0] == "control" and row[2] == "owed"} | {
        place["file"] for area in root.glob("verification/verus/*/area.json")
            for control in json.loads(area.read_text()).get("controls", {}).values()
            for place in [*control.get("mutate", []), *control.get("expect", [])] if "file" in place}


def gaps(root: Path, crate: str, entry: dict) -> list[in_place_gates.Gap]:
    return in_place_gates.gaps(root, crate, manifest(root, crate)["package"]["name"].replace("-", "_"), entry)


def problems(root: Path, crate: str, entry: dict, *, product: Path | None = None) -> list[str]:
    """What the source already contradicts, before any tool runs."""
    product = product or root
    found = [f"{file}:{line}: names Verus, which every clean machine would then clone for an ordinary build"
             for file, line in verus_workspace.product_names_verus(product)]
    package = manifest(root, crate)["package"]
    if package.get("metadata", {}).get("verus", {}).get("verify") is not True:
        found.append(f"{crate} does not opt into Cargo Verus")
    channel = tomllib.loads((product / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    if channel != RUST:
        found.append(f"production builds with Rust {channel}, Verus with {RUST}")
    library_file = root / crate / "src/lib.rs"
    if not library_file.is_file() or HYGIENE not in library_file.read_text().splitlines():
        found.append(f"{crate}/src/lib.rs lacks {HYGIENE}")
    if not entry.get("required"):
        found.append(f"{crate} requires no function")
    library = package["name"].replace("-", "_")
    functions = {}
    for name, file in entry.get("required", {}).items():
        path = root / file
        if not name.startswith(f"{library}::") or not file.startswith(f"{crate}/src/"):
            found.append(f"{name} is not of {crate}")
        elif not path.is_file():
            found.append(f"{name}: {file} is missing")
        else:
            if file not in functions:
                functions[file] = set(re.findall(r"\bfn\s+(\w+)", path.read_text()))
            if name.rpartition("::")[2] not in functions[file]:
                found.append(f"{name} is not in {file}")
    for name, control in entry.get("controls", {}).items():
        if control["function"] not in entry.get("required", {}):
            found.append(f"control {name}: {control['function']} is not required")
        path = root / control["file"]
        if not control["file"].startswith(f"{crate}/src/") or not path.is_file():
            found.append(f"control {name}: {control['file']} is not a source of {crate}")
        elif path.read_text().count(control["find"]) != 1 or control["find"] == control["replace"]:
            found.append(f"control {name}: its edit must change exactly one place")
    here = {entry["required"].get(control["function"]) for control in entry.get("controls", {}).values()}
    # A contract that no control has ever broken may promise nothing. A file of laws alone runs nothing.
    found += [f"{file} has no control, here or in an area"
              for file in sorted(functions.keys() - here - controlled(product)) if "verus_spec(" in (root / file).read_text()]
    if missing := in_place_gates.gaps(root, crate, library, entry, area_root=product):
        found.extend(map(str, missing))
        if product == root:
            found.append(f"`python3 verification/in_place.py {crate} --complete` writes the lines above that have a text")
    return found


def other_commit(version: str) -> str | None:
    """What is wrong when Verus and the `vstd` that the copy depends on are not of one commit.

    Cargo Verus compares release names and refuses two of one commit, so its `--check-toolchain` is not used.
    """
    built = re.search(r"^\s*Version: \S+\.([0-9a-f]{7,40})\s*$", version, re.M)
    if built and verus_workspace.REVISION.startswith(built[1]):
        return None
    return f"Verus is of commit {built[1] if built else 'unknown'}, vstd is pinned at {verus_workspace.REVISION}"


def require_one_commit() -> None:
    tool = shutil.which("cargo-verus")
    if tool is None:
        raise SystemExit("cargo-verus is not on PATH")
    # Cargo Verus runs the `verus` that lies beside it.
    version = subprocess.run([Path(tool).resolve().with_name("verus"), "--version"], text=True, check=True,
                             capture_output=True).stdout
    if wrong := other_commit(version):
        raise SystemExit(wrong)


def command(root: Path, crate: str, entry: dict, *arguments: str) -> list[str]:
    name = manifest(root, crate)["package"]["name"]
    # Never prefix with `name/`: Cargo resolves `name/feature` to a self-dev-dependency when one exists,
    # leaving the target crate's own `verus` feature off during `cargo check`.
    features = ",".join(["verus", *entry.get("features", [])])
    # `focus` proves this crate alone. Of the crates below it, it takes the exported contracts.
    return ["cargo", f"+{RUST}", "verus", "focus", "--locked", "--package", name,
            "--features", features, "--target-dir", TARGET, "--", *arguments]


def execute(root: Path, crate: str, entry: dict, *arguments: str) -> tuple[int, str]:
    """Cargo repeats no report of a crate that it holds built, so the crate itself is always built again."""
    name = manifest(root, crate)["package"]["name"]
    subprocess.run(["cargo", f"+{RUST}", "clean", "--locked", "--package", name, "--target-dir",
                    f"{TARGET}/verus-partial"],  # where `focus` puts what it builds
                   cwd=root, check=True, capture_output=True)
    result = subprocess.run(command(root, crate, entry, *arguments), cwd=root, text=True, check=False,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    return result.returncode, result.stdout


def report_of(output: str) -> dict | None:
    decoder = json.JSONDecoder()
    at = output.find("\n{\n")
    while at >= 0:
        try:
            document, _ = decoder.raw_decode(output, at + 1)
        except ValueError:
            document = None
        if isinstance(document, dict) and "verification-results" in document:
            return document
        at = output.find("\n{\n", at + 1)
    return None


def prove(root: Path, crate: str, entry: dict) -> None:
    status, output = execute(root, crate, entry, "--output-json", "--time-expanded", "--multiple-errors", "5")
    print(output, end="")
    report = report_of("\n" + output)
    if report is None:
        raise SystemExit(f"{crate}: the run left no report, so nothing is verified")
    if status or not report["verification-results"].get("success"):
        raise SystemExit(f"{crate}: Verus refused the crate")
    try:
        require_verified_functions(report, entry["required"], crate)
    except ValueError as missing:
        raise SystemExit(str(missing)) from None
    print(f"{crate}: {len(entry['required'])} required functions verified")


def crate_source(root: Path, crate: str) -> str:
    """One digest of every file of a crate, committed or not."""
    listed = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", crate],
                            cwd=root, text=True, capture_output=True, check=True).stdout
    files = {file: hashlib.sha256((root / file).read_bytes()).hexdigest()
             for file in filter(None, listed.split("\0")) if (root / file).is_file()}
    return hashlib.sha256(json.dumps(sorted(files.items())).encode()).hexdigest()


def keyword_line(source, function) -> int:
    """The line of the word `fn`, by which the census knows a function."""
    at = function.first
    while source.word(at) == "#":
        at = source.pairs[at + 1] + 1
    while source.word(at) != "fn":
        at += 1
    return source.line(source.tokens[at].start)


def lines_of(source, places) -> dict:
    """The line of each function by its key in `mutants.Source`. Functions that share a key, as those of the impls of a
    type for two traits, have none."""
    found = {}
    for function in source.functions():
        found.setdefault(places(function), []).append(keyword_line(source, function))
    return {name: lines[0] for name, lines in found.items() if name and len(lines) == 1}


def places(root: Path, crate: str, entry: dict) -> dict[str, dict[str, str]]:
    """The file and the line of each required function. One whose name fits several functions of its file has no line, so
    the census keeps it open."""
    package = manifest(root, crate)["package"]["name"].replace("-", "_")
    whole = in_place_gates.Crate(root, crate, package, entry)
    found: dict[str, dict[str, str]] = {}
    for file in sorted(set(entry["required"].values()) & whole.files.keys()):
        named = lines_of(whole.files[file], lambda function: whole.name(file, *whole.binding(function)))
        kept = {str(line): name for name, line in sorted(named.items(), key=lambda row: row[1])
                if entry["required"].get(name) == file}
        if kept:
            found[file] = kept
    return found


def record(root: Path, crate: str, entry: dict, source: str, path: Path = VERIFIED) -> None:
    """Keep what a passing run named. `source` is the digest of the crate when its copy was made. A crate that changed
    since gets no record: its lines may have moved, and the census would not count it."""
    if crate_source(root, crate) != source:
        print(f"{crate} changed during the run, so nothing is recorded")
        return
    kept = json.loads(path.read_text()) if path.is_file() else {
        "$comment": "Written by in_place.py after a run whose report named each of these functions. Never edit it.",
        "crates": {}}
    kept["crates"][crate] = {"source": source, "functions": places(root, crate, entry)}
    kept["crates"] = dict(sorted(kept["crates"].items()))
    path.write_text(json.dumps(kept, indent=2, ensure_ascii=False) + "\n")


def recorded(root: Path, path: Path) -> dict[str, tuple[frozenset[tuple[str, int]], int]]:
    """Per crate: the (file, line) of each function that its run named, and how many of them no longer count because a file
    of the crate changed since. The census asks this."""
    if not path.is_file():
        return {}
    found = {}
    for crate, run in json.loads(path.read_text())["crates"].items():
        named = frozenset((file, int(line)) for file, lines in run["functions"].items() for line in lines)
        found[crate] = (named, 0) if run["source"] == crate_source(root, crate) else (frozenset(), len(named))
    return found


def hidden_from_areas(root: Path) -> frozenset[tuple[str, int]]:
    """The (file, line) of each contract behind the feature `verus`. An area mounts a file without that feature, so it never
    sees such a contract. The census asks this."""
    listed = subprocess.run(["git", "grep", "-lzF", 'feature = "verus"', "--", "*.rs"], cwd=root, text=True,
                            capture_output=True, check=False).stdout
    found = set()
    for file in filter(None, listed.split("\0")):
        if not (root / file).is_file():
            continue
        source = mutants.Source(file, (root / file).read_text())
        for function in source.functions():
            head = source.render(function.first, function.opening)
            before = [part.rpartition("#")[2] for part in head.split("verus_spec(")[:-1]]
            if before and all(GATED.search(gate) for gate in before):
                found.add((file, keyword_line(source, function)))
    return frozenset(found)


def judged(output: str, root: Path, function: str, file: str) -> bool:
    """Whether the postcondition of `function` in `file` failed. No other error counts."""
    answer = mutants.answered(output, root)
    return any(category == "postcondition not satisfied" and where == file
               and rust_function_at(root / where, line) == function.rpartition("::")[2]
               for where, line, category, _ in answer.failures or [])


def control(root: Path, crate: str, entry: dict, name: str) -> bool:
    edit = entry["controls"][name]
    file = entry["required"][edit["function"]]
    # The module is that of the file (following any `#[path = "..."]` declaration): the name follows the type, which may
    # stand elsewhere.
    package = manifest(root, crate)["package"]["name"].replace("-", "_")
    module = in_place_gates.Crate(root, crate, package, entry).module(file)
    path = root / edit["file"]
    original = path.read_text()
    path.write_text(original.replace(edit["find"], edit["replace"], 1))
    try:
        _, output = execute(root, crate, entry, "--output-json", "--multiple-errors", "5", "--verify-only-module", module)
        refused = judged(output, root, edit["function"], file)
    finally:
        path.write_text(original)
    print(f"control {name}: " + (f"broke {edit['function']}, as it must" if refused else "NOT refused as declared"))
    if not refused:
        print(output, end="")
    return refused


def check_datum(args, entry: dict) -> int:
    """Focus on the pinned crate in isolation. Never attribute a pass to the RTDB adapter."""
    crate = args.crate
    sources = datum_sources.geometry(ROOT)
    with tempfile.TemporaryDirectory(prefix="rtdb-datum-") as directory:
        tree = Path(directory)
        for path, data in sources.items():
            if path.is_relative_to(crate):
                (tree / path).parent.mkdir(parents=True, exist_ok=True)
                (tree / path).write_bytes(data)
        if found := problems(tree, crate, entry, product=ROOT):
            raise SystemExit("\n".join(found))
        if not args.names and not args.verify and args.controls is None:
            print(f"{crate}: {len(entry['required'])} required functions, {len(entry['controls'])} controls")
            return 0
        require_one_commit()
        workspace = sources[Path("datum/Cargo.toml")].decode()
        workspace = re.sub(r"^members\s*=\s*\[.*?\]", f'members = ["{crate}"]', workspace, count=1, flags=re.M | re.S)
        (tree / "Cargo.toml").write_text(workspace)
        package = tree / crate / "Cargo.toml"
        package.write_text(verus_workspace.with_vstd(package.read_text()))
        lock = tree / "Cargo.lock"
        shutil.copyfile(ROOT / "Cargo.lock", lock)
        product = verus_workspace.packages(lock.read_text())
        subprocess.run(["cargo", f"+{RUST}", "metadata", "--format-version", "1"], cwd=tree,
                       check=True, stdout=subprocess.DEVNULL)
        local = ("bijection-geometry", manifest(tree, crate)["package"]["version"], "", "")
        for dep in verus_workspace.packages(lock.read_text()) - product:
            name, version, source, _ = dep
            if (dep == local or source == f"git+{verus_workspace.GIT}?rev={verus_workspace.REVISION}#{verus_workspace.REVISION}"
                    or (name, version) in verus_workspace.BROUGHT):
                continue
            raise SystemExit(f"{crate}: unexpected dependency {name} {version} from {source}")
        return check_copy(tree, args, entry)


def check_copy(tree: Path, args, entry: dict, source: str | None = None) -> int:
    if args.names:
        status, output = execute(tree, args.crate, entry, "--no-verify")
        print(output, end="")
        print("names: " + ("accepted, nothing proved" if status == 0 else "REFUSED; what Verus did not reach is unchecked"))
        return status
    prove(tree, args.crate, entry)
    if source is not None:
        record(ROOT, args.crate, entry, source)
    selected = args.controls or list(entry.get("controls", {}))
    return 0 if args.verify or all([control(tree, args.crate, entry, name) for name in selected]) else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("crate")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--complete", action="store_true")
    mode.add_argument("--names", action="store_true")
    mode.add_argument("--verify", action="store_true")
    mode.add_argument("--controls", nargs="*", metavar="NAME")
    args = parser.parse_args()
    crates = json.loads(REGISTRY.read_text())["crates"]
    upstream = Path(args.crate) == datum_sources.CRATE
    if upstream:
        if args.complete:
            parser.error("pinned Datum sources are read-only")
        crates[args.crate] = json.loads((ROOT / "verification/rtdb/datum_geometry.json").read_text())
    if args.crate not in crates:
        parser.error(f"{args.crate} is not registered")
    entry = crates[args.crate]
    if unknown := set(args.controls or ()) - entry.get("controls", {}).keys():
        parser.error(f"unknown controls: {sorted(unknown)}")
    if args.controls is not None and not entry.get("controls"):
        raise SystemExit(f"{args.crate} registers no controls")
    if upstream:
        return check_datum(args, entry)
    if args.complete:
        rest = in_place_gates.write(ROOT, args.crate, gaps(ROOT, args.crate, entry))
        print("\n".join([*map(str, rest), f"{args.crate}: " + (f"{len(rest)} left to do by hand" if rest else "complete")]))
        return 1 if rest else 0
    if found := problems(ROOT, args.crate, entry):
        raise SystemExit("\n".join(found))
    if not args.names and not args.verify and args.controls is None:
        print(f"{args.crate}: {len(entry['required'])} required functions, {len(entry.get('controls', {}))} controls")
        return 0
    require_one_commit()
    before = crate_source(ROOT, args.crate)
    with verus_workspace.workspace(ROOT, RUST) as tree:
        copied = crate_source(ROOT, args.crate)
        return check_copy(tree, args, entry, copied if before == copied else None)


if __name__ == "__main__":
    raise SystemExit(main())
