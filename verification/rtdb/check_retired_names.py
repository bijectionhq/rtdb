"""Find unresolved references to retired models recorded in the wave inventory."""

import argparse
from pathlib import Path
import re
import sys
import unittest

from check_inventory import MODEL_ROOTS, inventory, tracked_paths
from gate import ERRORS, ROOT

MODEL_SUFFIXES = {".lean", ".tla", ".cfg", ".als", ".maude", ".smv", ".hltl", ".mcrl2", ".smt2", ".rs", ".py"}
REFERENCE_SUFFIXES = MODEL_SUFFIXES | {".in", ".json", ".sh", ".adoc", ".md", ".yml", ".yaml", ".toml"}
ARCHIVE_ROOTS = ("verification/kernel/", "verification/results/", "verification/rtdb/evidence/")
MANIFESTS = {"verification/rtdb/OWNERS.tsv", "verification/rtdb/inventory.tsv", "verification/cases/original-list.txt"}
PACKAGE_FILES = {"lakefile.lean"}
PINNED_SOURCE_LINK = re.compile(r"\]\(https://github\.com/bijectionhq/rtdb/blob/[0-9a-f]{40}/[^\s)]+\)")


def model_name(path):
    if path.name in PACKAGE_FILES:
        return None
    if path.is_relative_to("verification/verus"):
        if path.name == "area.json":
            return path.parent.name
        if path.suffix == ".rs":
            return None
    if path.name.endswith(".lean.in"):
        return path.name.removesuffix(".lean.in")
    if path.suffix in MODEL_SUFFIXES:
        return path.stem
    return None


def retired_patterns(rows, kernel_sources=()):
    live_files = {
        Path(row["path"]) for row in rows
        if row["state"] == "active" and row["area"] == "-"
    }
    retired = {
        Path(row["path"]) for row in rows
        if row["state"] == "retired" and row["area"] == "-"
    }
    live_names = {model_name(path) for path in live_files}
    live_basenames = {path.name for path in live_files}
    full_names = set(map(str, retired))
    filenames = {path.name for path in retired if path.name not in live_basenames | PACKAGE_FILES}
    modules = {
        name for path in retired
        if path.suffix != ".als" and (name := model_name(path)) and name not in live_names
    }
    alloy_modules = {path.stem for path in retired if path.suffix == ".als" and path.name not in live_basenames}
    kernel_paths = set()
    kernel_modules = set()
    kernel_module_shorthands = set()
    for source in kernel_sources:
        path = Path(source)
        if path.suffix == ".lean":
            for qualified in (path, path.with_suffix(".olean")):
                kernel_paths.update((qualified.as_posix(), qualified.relative_to("verification").as_posix()))
            module = ".".join(path.relative_to("verification/rtdb").with_suffix("").parts)
            kernel_modules.add(module)
            shorthand = module.removeprefix("RTDB.")
            if "." in shorthand:
                kernel_module_shorthands.add(shorthand)
    return full_names, filenames, modules, alloy_modules, kernel_paths, kernel_modules, kernel_module_shorthands


def word_pattern(words):
    alternatives = "|".join(re.escape(word) for word in sorted(words, key=lambda word: (-len(word), word)))
    return re.compile(rf"(?<![\w-])(?:{alternatives})(?![\w-])") if alternatives else re.compile(r"(?!)")


def references(path, lines, patterns):
    exact_paths, filenames, modules, alloy_modules, kernel_paths, kernel_modules, kernel_module_shorthands = patterns
    file = Path(path)
    suffix = file.suffix
    documentation = suffix in {".adoc", ".md"}
    verus_manifest = file.is_relative_to("verification/verus") and file.name == "area.json"
    # The shell gate quotes the same law names and source snippets as the shell manifests, so it is read like them:
    # a retired file path or file name in it still counts, a word in a law name or a Rust snippet does not.
    shell_manifest = (file.is_relative_to("verification/rtdb/shells") and suffix == ".json"
                      or file == Path("verification/rtdb/shell_gate.py"))
    module_pattern = alloy_modules if suffix == ".als" else modules
    for number, line in enumerate(lines, 1):
        if documentation:
            line = PINNED_SOURCE_LINK.sub("]()", line)
        for match in exact_paths.finditer(line):
            yield number, match[0]
        if "rtdb/RTDB/" in line:
            line = kernel_paths.sub(" ", line)
        for match in filenames.finditer(line):
            if line[:match.start()].endswith("/") and any(
                other.end() == match.end() for other in exact_paths.finditer(line)
            ):
                continue
            yield number, match[0]
        if documentation:
            marked = re.findall(r"`([^`]+)`", line)
        elif suffix == ".lean" and re.match(r"^\s*(?:(?:public|private|meta) )*import\b", line):
            marked = [line]
        elif suffix == ".tla" and re.search(r"^\s*EXTENDS\b|\bINSTANCE\b", line):
            marked = [line]
        elif suffix == ".als" and re.match(r"^\s*(?:private\s+)?open\b", line):
            marked = [line]
        elif suffix in {".json", ".py", ".sh", ".yml", ".yaml"} and not (verus_manifest or shell_manifest):
            marked = re.findall(r"""["']([^"']+)["']""", line)
            if suffix in {".yml", ".yaml"} and re.fullmatch(r'\s*\["[^"]+"\]=\d+\s*', line):
                marked = [literal for literal in marked if " " not in literal]
        else:
            marked = []
        for text in marked:
            if "RTDB." in text:
                text = kernel_modules.sub(" ", text)
            if documentation and "." in text:
                text = kernel_module_shorthands.sub(" ", text)
            for match in module_pattern.finditer(text):
                tail = text[match.end():]
                if text[:match.start()].endswith("::") or tail.startswith("::"):
                    continue
                if not any(tail.startswith(suffix) for suffix in MODEL_SUFFIXES):
                    yield number, match[0]


def check_retired_names():
    rows = list(inventory().values())
    kernel_sources = tracked_paths("verification/rtdb/RTDB")
    patterns = tuple(word_pattern(words) for words in retired_patterns(rows, kernel_sources))
    if not any(pattern.pattern != "(?!)" for pattern in patterns[:4]):
        print("No retired model names recorded")
        return 0
    roots = ("verification", "rust/crates", "dev/doc", "docs", ".github", *MODEL_ROOTS)
    errors = set()
    for path in tracked_paths(*roots):
        if path in MANIFESTS or path.startswith(ARCHIVE_ROOTS) or Path(path).suffix not in REFERENCE_SUFFIXES:
            continue
        try:
            lines = (ROOT / path).read_text().splitlines()
        except UnicodeDecodeError:
            continue
        for line, name in references(path, lines, patterns):
            errors.add((path, line, name))
    for path, number, name in sorted(errors):
        print(f"{path}:{number}: retired model reference {name}", file=sys.stderr)
    if not errors:
        print("No references to retired model names")
    return bool(errors)


class RetirementTests(unittest.TestCase):
    def test_retired_file_and_module_references(self):
        rows = [dict(path="verification/tla/Retired.tla", area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        self.assertEqual(list(references("use.tla", ["Replacement == INSTANCE Retired"], patterns)), [(1, "Retired")])
        self.assertEqual(list(references("guide.md", ["See [the model](verification/tla/Retired.tla)."], patterns)),
                         [(1, "verification/tla/Retired.tla")])
        self.assertEqual(list(references("state.rs", ["struct Retired;"], patterns)), [])

    def test_live_homonym_preserves_bare_import(self):
        rows = [
            dict(path="old/Example.lean", area="-", state="retired"),
            dict(path="new/Example.lean", area="-", state="active"),
        ]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        self.assertEqual(list(references("use.lean", ["import Example", 'read "old/Example.lean"'], patterns)),
                         [(2, "old/Example.lean")])

    def test_kernel_port_with_same_filename_preserves_only_qualified_references(self):
        retired = "verification/lean/Example.lean"
        active = "verification/rtdb/RTDB/Reclaim/Example.lean"
        rows = [dict(path=retired, area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows, {active}))
        self.assertEqual(list(references("guide.adoc", ["See `rtdb/RTDB/Reclaim/Example.lean`."], patterns)), [])
        self.assertEqual(list(references("case.json", [f'{{"source": "{active}"}}'], patterns)), [])
        self.assertEqual(list(references("use.lean", ["import RTDB.Reclaim.Example"], patterns)), [])
        self.assertEqual(list(references("guide.md", ["See [the old proof](../lean/Example.lean)."], patterns)),
                         [(1, "Example.lean")])
        self.assertEqual(list(references("guide.md", ["See `rtdb/RTDB/Other/Example.lean`."], patterns)),
                         [(1, "Example.lean")])
        self.assertEqual(list(references("case.json", [f'{{"source": "{retired}"}}'], patterns)), [(1, retired)])
        self.assertEqual(list(references("use.lean", ["import Example"], patterns)), [(1, "Example")])

    def test_registered_kernel_artifacts_and_documentation_shorthand_remain_live(self):
        retired = "verification/lean/FixtureModel.lean"
        active = "verification/rtdb/RTDB/Core/FixtureModel.lean"
        rows = [dict(path=retired, area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows, {active}))
        self.assertEqual(list(references("case.json", [
            f'"{Path(active).with_suffix(".olean").as_posix()}"',
            '"verification/rtdb/RTDB/Other/FixtureModel.olean"',
        ], patterns)), [(2, "FixtureModel")])
        self.assertEqual(list(references("guide.md", [
            "`Core.FixtureModel` frame access",
            "`Core.FixtureModel.readFrame` frame access",
            "`FixtureModel` frame access",
        ], patterns)), [(3, "FixtureModel")])
        self.assertEqual(list(references("use.lean", ["import Core.FixtureModel"], patterns)), [(1, "FixtureModel")])

    def test_quoted_module_commands_remain_distinct_from_numeric_shell_labels(self):
        path = "verification/lean/Example.lean"
        rows = [dict(path=path, area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        self.assertEqual(list(references("workflow.yml", [
            '["Available Example Jobs"]=42', '["Example"]=18', 'module: "Example"',
            'run: "lake build Example"', f'["{path}"]=12',
        ], patterns)), [(2, "Example"), (3, "Example"), (4, "Example"), (5, path)])
        self.assertEqual(list(references("runner.py", ['run("lake build Example")'], patterns)), [(1, "Example")])

    def test_retired_alloy_module_names_apply_to_alloy_imports(self):
        rows = [dict(path="verification/alloy/LegacyGraph.als", area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        self.assertEqual(list(references("client.als", ["private open LegacyGraph as Graph"], patterns)),
                         [(1, "LegacyGraph")])
        self.assertEqual(list(references("Erase.lean", ["import RTDB.Erase.LegacyGraph"], patterns)), [])
        self.assertEqual(list(references("area.json", ['{"summary": "LegacyGraph admission."}'], patterns)), [])
        self.assertEqual(list(references("guide.md", ["[Old model](verification/alloy/LegacyGraph.als)"], patterns)),
                         [(1, "verification/alloy/LegacyGraph.als")])

    def test_retired_verus_sources_require_a_file_reference(self):
        area = "verification/verus/obsolete"
        rows = [dict(path=f"{area}/{name}", area="-", state="retired")
                for name in ("area.json", "fixture_contract.rs", "fixture_step.rs")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        self.assertEqual(list(references("area.json", ['{"fixture_contract": ["proof::fixture_step::check"]}'], patterns)), [])
        self.assertEqual(list(references("guide.md", [f"[Old source]({area}/fixture_contract.rs)"], patterns)),
                         [(1, f"{area}/fixture_contract.rs")])
        self.assertEqual(list(references("guide.md", ["The `obsolete` area"], patterns)), [(1, "obsolete")])

    def test_verus_manifest_module_is_independent_of_retired_area_name(self):
        area = "verification/verus/obsolete"
        rows = [dict(path=f"{area}/area.json", area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        manifest = "verification/verus/current/area.json"
        flags = ['{"flags": ["--verify-module", "obsolete"]}']
        functions = ['{"required_functions": {"proof::obsolete::check": "source.rs"}}']
        self.assertEqual(list(references(manifest, flags + functions, patterns)), [])
        self.assertEqual(list(references(manifest, [f'{{"file": "{area}/area.json"}}'], patterns)),
                         [(1, f"{area}/area.json")])
        self.assertEqual(list(references("verification/cases/current.json", ['{"area": "obsolete"}'], patterns)),
                         [(1, "obsolete")])

    def test_pinned_source_link_can_cite_historical_input(self):
        path = "verification/verus/obsolete/proof.rs"
        rows = [dict(path=path, area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        base = "https://github.com/bijectionhq/rtdb/blob"
        sha = "abcd" * 10
        lines = [f"[Earlier proof]({base}/{sha}/{path}#L10)",
                 f"[Moved proof]({base}/main/{path})",
                 f"[Earlier proof]({base}/{sha}/{path}) and [working copy]({path})"]
        self.assertEqual(list(references("guide.md", lines, patterns)), [(2, path), (3, path)])
        self.assertEqual(list(references("manifest.json", [f'{{"path": "{base}/{sha}/{path}"}}'], patterns)),
                         [(1, path)])

    def test_lake_package_file_requires_the_retired_path(self):
        path = str(Path("verification/multi") / "lakefile.lean")
        rows = [dict(path=path, area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        lines = ['lakefile = root / "lakefile.lean"', f'old = root / "{path}"']
        self.assertEqual(list(references("runner.py", lines, patterns)), [(2, path)])

    def test_rust_paths_in_guards_are_independent_of_lean_module_names(self):
        path = "verification/lean/FixtureClock.lean"
        rows = [dict(path=path, area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        self.assertEqual(list(references("gate.py", ['"time::FixtureClock::now"'], patterns)), [])
        self.assertEqual(list(references("gate.py", ['"time::FixtureClock"'], patterns)), [])
        shell = "verification/rtdb/shells/scan.json"
        self.assertEqual(list(references(shell, [r'"\\b(?:FixtureClock|Instant)::now"'], patterns)), [])
        self.assertEqual(list(references(shell, [f'{{"path": "{path}"}}'], patterns)), [(1, path)])
        self.assertEqual(list(references("use.lean", ["import FixtureClock"], patterns)), [(1, "FixtureClock")])
        self.assertEqual(list(references("case.json", ['{"module": "FixtureClock"}'], patterns)), [(1, "FixtureClock")])
        self.assertEqual(list(references("case.json", [f'{{"source": "{path}"}}'], patterns)), [(1, path)])

    def test_shell_gate_law_names_are_read_like_shell_manifests(self):
        path = "verification/verus/fixture_bound/area.json"
        rows = [dict(path=path, area="-", state="retired")]
        patterns = tuple(word_pattern(words) for words in retired_patterns(rows))
        gate = "verification/rtdb/shell_gate.py"
        self.assertEqual(list(references(gate, ['("a failing item escalates at the required fixture_bound",'], patterns)), [])
        self.assertEqual(list(references(gate, [f'manifest = "{path}"'], patterns)), [(1, path)])
        self.assertEqual(list(references("other_gate.py", ['("the required fixture_bound",'], patterns)), [(1, "fixture_bound")])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selftest", action="store_true")
    args = parser.parse_args()
    if args.selftest:
        return not unittest.TextTestRunner().run(
            unittest.defaultTestLoader.loadTestsFromTestCase(RetirementTests),
        ).wasSuccessful()
    try:
        return check_retired_names()
    except ERRORS as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
