"""Check, without running Verus, that every Verus area's bindings to source still resolve.

For each `verification/verus/*/area.json`: the area names at least one `required_functions` entry (the solver
evidence `run.py` gates on) and at least one mutation control, and carries no retired `min_verified_functions`
count; every source file the harness includes through `#[path]` or `mod` exists; every `required_functions` entry
and every control's `expect` entry names a file that still defines that function; and every control's `find` string
occurs exactly once in its file, as `run.py`'s `replace_once` requires.
"""

import argparse
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
PATH_ATTRIBUTE = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*;')
PLAIN_MOD = re.compile(r'^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;', re.M)


def defines_function(source, name):
    return re.search(r'\bfn\s+' + re.escape(name) + r'\b', source) is not None


def read(root, relative, problems, context):
    path = root / relative
    if not path.is_file():
        problems.append(f"{context}: {relative} does not exist")
        return None
    return path.read_text()


def harness_problems(root, area):
    problems = []
    pending = sorted(area.glob("*.rs"))
    seen = set()
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        text = source.read_text()
        for included in PATH_ATTRIBUTE.findall(text):
            target = (source.parent / included).resolve()
            if not target.is_file():
                problems.append(f"{area.name}: {source.relative_to(root)} includes missing {included}")
            else:
                pending.append(target)
        if source.parent == area:
            stripped = PATH_ATTRIBUTE.sub("", text)
            for name in PLAIN_MOD.findall(stripped):
                if not (area / f"{name}.rs").is_file() and not (area / name / "mod.rs").is_file():
                    problems.append(f"{area.name}: {source.relative_to(root)} declares `mod {name};` with no file")
    return problems


def area_problems(root, manifest):
    area = manifest.parent
    config = json.loads(manifest.read_text())
    problems = harness_problems(root, area)
    if not config.get("required_functions"):
        problems.append(f"{area.name}: names no required function, so its baseline gates on no solver evidence")
    if not config.get("controls"):
        problems.append(f"{area.name}: has no mutation control")
    if "min_verified_functions" in config or any(
        "min_verified_functions" in spec for spec in config.get("controls", {}).values()
    ):
        problems.append(f"{area.name}: carries the retired min_verified_functions count; name required_functions")
    for qualified, relative in config.get("required_functions", {}).items():
        name = qualified.rpartition("::")[2]
        text = read(root, relative, problems, f"{area.name} required {qualified}")
        if text is not None and not defines_function(text, name):
            problems.append(f"{area.name}: required function {qualified} is not defined in {relative}")
    for control, spec in config.get("controls", {}).items():
        for mutation in spec.get("mutate", []):
            text = read(root, mutation["file"], problems, f"{area.name} control {control}")
            if text is None:
                continue
            count = text.count(mutation["find"])
            if count != 1:
                first = mutation["find"].strip().splitlines()[0] if mutation["find"].strip() else mutation["find"]
                problems.append(
                    f"{area.name}: control {control} find matches {count} times in {mutation['file']}: {first!r}"
                )
        for expected in spec.get("expect", []):
            if "file" not in expected or "function" not in expected:
                continue
            name = expected["function"].rpartition("::")[2]
            text = read(root, expected["file"], problems, f"{area.name} control {control} expect")
            if text is not None and not defines_function(text, name):
                problems.append(
                    f"{area.name}: control {control} expects function {expected['function']}, "
                    f"not defined in {expected['file']}"
                )
    return problems


def check(root):
    problems = []
    for manifest in sorted((root / "verification/verus").glob("*/area.json")):
        problems.extend(area_problems(root, manifest))
    return problems


class BindingTests(unittest.TestCase):
    # The fixture's paths are joined from segments so that they are not read as references into this repository.
    SOURCE = "/".join(("rust", "crates", "demo", "src", "step.rs"))
    AREA = ("verification", "verus", "sample")

    def fixture(self, directory):
        root = Path(directory)
        area = root.joinpath(*self.AREA)
        area.mkdir(parents=True)
        source = root / self.SOURCE
        source.parent.mkdir(parents=True)
        source.write_text("pub fn decide(x: u8) -> bool {\n    x > 1\n}\n")
        (area / "proof.rs").write_text(f'#[path = "{"/".join([".."] * 3)}/{self.SOURCE}"]\nmod step;\nmod laws;\n')
        (area / "laws.rs").write_text("proof fn decide_law() {}\n")
        manifest = {
            "required_functions": {"proof::step::decide": self.SOURCE},
            "controls": {"flip": {
                "mutate": [{"file": self.SOURCE, "find": "x > 1", "replace": "x >= 1"}],
                "expect": [{"file": self.SOURCE, "function": "decide", "category": "x"}],
            }},
        }
        (area / "area.json").write_text(json.dumps(manifest))
        return root, area, source

    def test_bound_area_passes(self):
        with tempfile.TemporaryDirectory() as directory:
            root, _, _ = self.fixture(directory)
            self.assertEqual(check(root), [])

    def test_renamed_required_function_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root, _, source = self.fixture(directory)
            source.write_text(source.read_text().replace("fn decide", "fn choose"))
            problems = check(root)
            self.assertTrue(any("required function proof::step::decide" in p for p in problems), problems)
            self.assertTrue(any("expects function decide" in p for p in problems), problems)

    def test_find_that_matches_nothing_or_twice_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root, _, source = self.fixture(directory)
            source.write_text(source.read_text().replace("x > 1", "x > 2"))
            self.assertTrue(any("find matches 0 times" in p for p in check(root)))
            source.write_text("pub fn decide(x: u8) -> bool { x > 1 }\nfn again(x: u8) -> bool { x > 1 }\n")
            self.assertTrue(any("find matches 2 times" in p for p in check(root)))

    def test_moved_source_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root, _, source = self.fixture(directory)
            source.rename(source.with_name("moved.rs"))
            problems = check(root)
            self.assertTrue(any("includes missing" in p for p in problems), problems)
            self.assertTrue(any("step.rs does not exist" in p for p in problems), problems)

    def rewrite_manifest(self, area, change):
        manifest = json.loads((area / "area.json").read_text())
        change(manifest)
        (area / "area.json").write_text(json.dumps(manifest))

    def test_area_without_required_functions_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest.pop("required_functions"))
            self.assertTrue(any("names no required function" in p for p in check(root)))
            self.rewrite_manifest(area, lambda manifest: manifest.update(required_functions={}))
            self.assertTrue(any("names no required function" in p for p in check(root)))

    def test_area_without_controls_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest.update(controls={}))
            self.assertTrue(any("has no mutation control" in p for p in check(root)))

    def test_retired_verified_count_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest.update(min_verified_functions=2))
            self.assertTrue(any("retired min_verified_functions" in p for p in check(root)))
            self.rewrite_manifest(area, lambda manifest: (
                manifest.pop("min_verified_functions"), manifest["controls"]["flip"].update(min_verified_functions=1),
            ))
            self.assertTrue(any("retired min_verified_functions" in p for p in check(root)))

    def test_missing_local_module_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            (area / "laws.rs").unlink()
            self.assertTrue(any("`mod laws;` with no file" in p for p in check(root)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT, help="repository root to check (default: this checkout)")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        result = unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(BindingTests))
        return 0 if result.wasSuccessful() else 1
    problems = check(args.root.resolve())
    for problem in problems:
        print(problem)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
