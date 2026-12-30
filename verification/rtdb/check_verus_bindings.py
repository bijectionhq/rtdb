"""Check, without running Verus, that every Verus area's bindings to source still resolve.

For each `verification/verus/*/area.json`: the area names at least one `required_functions` entry (the solver
evidence `run.py` gates on) and at least one mutation control, and carries no retired `min_verified_functions`
count; every `#[path]` is relative so it follows the staged copy; every source file the harness includes
through `#[path]` or `mod` exists; every `required_functions` entry
and every control's `expect` entry names a staged file that still defines that function; and every control's
`find` string occurs exactly once both in its staged file and after earlier edits in that control.
Expected diagnostics use the runner's file, bare function name and category.
Each control must mutate at least one source and name at least one expected failure.
Caller sources must match the repository paths used for change selection and resolve for input hashes.
They do not stage files for proof or mutation.
Procedural macro inputs must resolve to the package and library that the runner builds.
The runner needs a staged proof.rs and reserves the control names baseline and mutants.
Selected foreign contracts must name staged models defining the registered functions.
"""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import tomllib
import unittest

# The landing gate uses -I, which omits the script directory from sys.path.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))
import datum_sources
import macro_sources

ROOT = Path(__file__).resolve().parents[2]
PATH_ATTRIBUTE = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]')
PATH_MOD = re.compile(PATH_ATTRIBUTE.pattern + r'\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*;')
PLAIN_MOD = re.compile(r'^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;', re.M)


def defines_function(source, name):
    return re.search(r'\bfn\s+' + re.escape(name) + r'\b', source) is not None


def harness_sources(root, area):
    """Follow the same local Rust files and transitive path attributes as run.py's verus_paths."""
    root, area = root.resolve(), area.resolve()
    problems = []
    pending = sorted(area.glob("*.rs"))
    sources = {}
    local_modules = []
    while pending:
        source = pending.pop()
        relative = source.relative_to(root).as_posix()
        if relative in sources:
            continue
        try:
            sources[relative] = text = datum_sources.read_bytes(root, relative).decode()
        except FileNotFoundError:
            problems.append(f"{area.name}: harness includes missing {relative}")
            continue
        except (IsADirectoryError, NotADirectoryError):
            problems.append(f"{area.name}: harness source {relative} is not a file")
            continue
        for included in PATH_ATTRIBUTE.findall(text):
            if Path(included).is_absolute():
                problems.append(f"{area.name}: {relative} includes absolute path {included} that bypasses staging")
                continue
            target = (source.parent / included).resolve()
            if not target.is_relative_to(root):
                problems.append(f"{area.name}: {relative} includes {included} outside the repository")
            else:
                pending.append(target)
        if source.parent == area:
            stripped = PATH_MOD.sub("", text)
            local_modules.extend((relative, name) for name in PLAIN_MOD.findall(stripped))
    folder = area.relative_to(root)
    if (folder / "proof.rs").as_posix() not in sources:
        problems.append(f"{area.name}: missing runner entry point proof.rs")
    for relative, name in local_modules:
        candidates = (folder / f"{name}.rs", folder / name / "mod.rs")
        if not any(path.as_posix() in sources for path in candidates):
            problems.append(f"{area.name}: {relative} declares `mod {name};` with no file staged by the harness")
    return sources, problems


def harness_problems(root, area):
    _, problems = harness_sources(root, area)
    return problems


def foreign_problems(root, area, names, sources):
    if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
        return [f"{area.name}: foreign_contracts must be a list of names"]
    registry = root / "verification/verus/foreign_contracts/leaves.json"
    try:
        leaves = json.loads(registry.read_text())
    except (OSError, json.JSONDecodeError) as error:
        return [f"{area.name}: cannot read foreign contract registry: {error}"]
    if not isinstance(leaves, dict):
        return [f"{area.name}: foreign contract registry must be an object"]
    problems = []
    for name in names:
        context = f"{area.name}: foreign contract {name}"
        if name not in leaves:
            problems.append(f"{context} is not registered")
            continue
        leaf = leaves[name]
        if not isinstance(leaf, dict) or not isinstance(leaf.get("model"), str):
            problems.append(f"{context} has no valid model path")
            continue
        model = leaf["model"]
        if model not in sources:
            problems.append(f"{context} model {model} is not staged by the harness")
            continue
        functions = leaf.get("functions")
        if not isinstance(functions, list) or not functions or not all(isinstance(f, str) and f.strip() for f in functions):
            problems.append(f"{context} requires a nonempty list of model function names")
            continue
        for function in functions:
            if not defines_function(sources[model], function):
                problems.append(f"{context} function {function} is not defined in {model}")
    return problems


def macro_problems(root, area, config):
    try:
        inputs = macro_sources.inputs(root, config)
    except ValueError as error:
        return [f"{area.name}: {error}"]
    problems = []
    for path in sorted(inputs):
        source = root / path
        if not source.resolve().is_relative_to(root) or not source.is_file():
            problems.append(f"{area.name}: macro input {path} is not a repository file")
            continue
        if path.name == "Cargo.toml":
            package = f"rtdb-{path.parent.name}"
            try:
                manifest = tomllib.loads(source.read_text())
            except tomllib.TOMLDecodeError as error:
                problems.append(f"{area.name}: cannot read {path}: {error}")
                continue
            declared = manifest.get("package")
            if not isinstance(declared, dict) or declared.get("name") != package:
                problems.append(f"{area.name}: {path} must declare package {package}")
            library = manifest.get("lib", {})
            target = package.replace("-", "_")
            if not isinstance(library, dict) or library.get("proc-macro") is not True or library.get("name", target) != target:
                problems.append(f"{area.name}: {path} must declare procedural macro {target}")
            elif library.get("path", "src/lib.rs") != "src/lib.rs":
                problems.append(f"{area.name}: {path} must build the registered src/lib.rs")
        elif path.name == "lib.rs" and path.parent.name == "src":
            for name in PLAIN_MOD.findall(PATH_MOD.sub("", source.read_text())):
                candidates = (path.parent / f"{name}.rs", path.parent / name / "mod.rs")
                if not any(candidate in inputs for candidate in candidates):
                    problems.append(f"{area.name}: macro input {path} declares `mod {name};` without a source")
    return problems


def area_problems(root, manifest):
    root = root.resolve()
    area = manifest.parent
    config = json.loads(manifest.read_text())
    sources, problems = harness_sources(root, area)
    problems.extend(macro_problems(root, area, config))
    if config.get("foreign_contracts"):
        problems.extend(foreign_problems(root, area, config["foreign_contracts"], sources))

    for caller in config.get("caller_sources", []):
        source = root / caller
        resolved = source.resolve()
        if Path(caller).is_absolute() or not resolved.is_relative_to(root):
            problems.append(f"{area.name}: caller source {caller} must be relative to the repository")
            continue
        # affected_areas compares these paths directly with Git's changed files.
        if source != resolved:
            problems.append(f"{area.name}: caller source {caller} must use repository path {resolved.relative_to(root)}")
            continue
        try:
            datum_sources.read_bytes(root, caller)
        except (FileNotFoundError, IsADirectoryError, NotADirectoryError):
            problems.append(f"{area.name}: caller source {caller} is not a file")

    def read(relative, context):
        if relative not in sources:
            reason = "is not staged by the harness" if (root / relative).is_file() else "does not exist"
            problems.append(f"{context}: {relative} {reason}")
            return None
        return sources[relative]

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
        text = read(relative, f"{area.name} required {qualified}")
        if text is not None and not defines_function(text, name):
            problems.append(f"{area.name}: required function {qualified} is not defined in {relative}")

    def valid_entry(entry, fields, context):
        if not isinstance(entry, dict):
            problems.append(f"{context} must be an object")
            return False
        for field in fields:
            value = entry.get(field)
            if not isinstance(value, str) or (field not in ("find", "replace") and not value.strip()):
                problems.append(f"{context} has missing or invalid {field}")
                return False
        return True

    for control, spec in config.get("controls", {}).items():
        if control in ("baseline", "mutants"):
            problems.append(f"{area.name}: control name {control} is reserved by the runner")
        mutations = spec.get("mutate")
        expectations = spec.get("expect")
        if not mutations:
            problems.append(f"{area.name}: control {control} has no mutation")
        if not expectations:
            problems.append(f"{area.name}: control {control} has no expected failure")
        edited = {}
        for index, mutation in enumerate(mutations or [], 1):
            context = f"{area.name}: control {control} mutation {index}"
            if not valid_entry(mutation, ("file", "find", "replace"), context):
                continue
            relative = mutation["file"]
            text = read(relative, f"{area.name} control {control}")
            if text is None:
                continue
            count = text.count(mutation["find"])
            if count != 1:
                first = mutation["find"].strip().splitlines()[0] if mutation["find"].strip() else mutation["find"]
                problems.append(
                    f"{area.name}: control {control} find matches {count} times in {mutation['file']}: {first!r}"
                )
                continue
            current = edited.get(relative, text)
            if relative in edited:
                count = current.count(mutation["find"])
                if count != 1:
                    problems.append(f"{context} find matches {count} times in {relative} after earlier edits")
                    continue
            edited[relative] = current.replace(mutation["find"], mutation["replace"], 1)
        if edited and all(text == sources[path] for path, text in edited.items()):
            problems.append(f"{area.name}: control {control} leaves all staged sources unchanged")
        for index, expected in enumerate(expectations or [], 1):
            context = f"{area.name}: control {control} expectation {index}"
            if not valid_entry(expected, ("file", "function", "category"), context):
                continue
            name = expected["function"]
            if "::" in name:
                problems.append(f"{context} must name the bare function reported by the runner")
                continue
            text = read(expected["file"], f"{area.name} control {control} expect")
            if text is not None and not defines_function(text, name):
                problems.append(
                    f"{area.name}: control {control} expects function {expected['function']}, "
                    f"not defined in {expected['file']}"
                )
            elif expected["file"] in edited and not defines_function(edited[expected["file"]], name):
                problems.append(f"{context} names function {name} removed by the control in {expected['file']}")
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

    def test_isolated_landing_command_reports_a_stale_binding(self):
        with tempfile.TemporaryDirectory() as directory:
            root, _, source = self.fixture(directory)
            source.write_text(source.read_text().replace("x > 1", "x >= 1"))
            result = subprocess.run(
                [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "--root", str(root)],
                cwd=root, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(result.stdout.strip(), f"sample: control flip find matches 0 times in {self.SOURCE}: 'x > 1'")

    def test_datum_mount_reads_the_locked_commit_and_follows_nested_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, source = self.fixture(directory)
            repo = root / "verification/rtdb/.lake/packages/datum"
            module = repo / "geometry/src/step.rs"
            module.parent.mkdir(parents=True)
            (repo / "Cargo.toml").write_text('[workspace]\nmembers = ["geometry"]\n')
            module.write_text(source.read_text())
            module.with_name("parent.rs").write_text('#[path = "step.rs"]\nmod step;\n')
            env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}

            def git(*args):
                return subprocess.check_output(["git", *args], cwd=repo, env=env, text=True).strip()

            git("init", "-q", "--object-format=sha1")
            git("add", "Cargo.toml", "geometry")
            git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.org",
                "commit", "-qm", "mount", "--no-gpg-sign")
            rev = git("rev-parse", "HEAD")
            url = "https://github.com/bijectionhq/datum.git"
            (root / "Cargo.toml").write_text(f'[workspace.dependencies.bijection-geometry]\ngit = "{url}"\nrev = "{rev}"\n')
            lock = root / "Cargo.lock"
            lock.write_text('[[package]]\nname = "bijection-geometry"\n')
            with self.assertRaisesRegex(ValueError, "disagree"):
                datum_sources.geometry(root)
            lock.write_text(f'[[package]]\nname = "bijection-geometry"\nsource = "git+{url}?rev={rev}#{rev}"\n')
            module.write_text("fn changed() {}")
            proof = area / "proof.rs"
            prefix = datum_sources.CRATE / "src"
            proof.write_text(proof.read_text() + f'#[path = "../../../{prefix}/parent.rs"]\nmod parent;\n')
            sources, problems = harness_sources(root, area)
            self.assertEqual(problems, [])
            self.assertEqual(sources[f"{prefix}/step.rs"], source.read_text())
            self.assertEqual(sources[self.SOURCE], source.read_text())
            self.rewrite_manifest(area, lambda manifest: manifest.update(caller_sources=[f"{prefix}/step.rs"]))
            self.assertEqual(check(root), [])
            module.with_name("untracked.rs").write_text(source.read_text())
            self.rewrite_manifest(area, lambda manifest: manifest.update(caller_sources=[f"{prefix}/untracked.rs"]))
            self.assertEqual(check(root), [f"sample: caller source {prefix}/untracked.rs is not a file"])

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

    def test_moved_caller_source_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, source = self.fixture(directory)
            caller = source.with_name("caller.rs")
            caller.write_text("fn invoke() {}")
            relative = caller.relative_to(root).as_posix()
            self.rewrite_manifest(area, lambda manifest: manifest.update(caller_sources=[relative]))
            self.assertEqual(check(root), [])
            caller.rename(caller.with_name("moved.rs"))
            self.assertEqual(check(root), [f"sample: caller source {relative} is not a file"])

    def test_caller_must_match_the_path_selected_on_change(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, source = self.fixture(directory)
            alias = source.with_name("alias.rs")
            alias.symlink_to(source.name)
            for path in (alias, source.parent / ".." / source.parent.name / source.name):
                caller = path.relative_to(root).as_posix()
                self.rewrite_manifest(area, lambda manifest: manifest.update(caller_sources=[caller]))
                self.assertEqual(check(root), [
                    f"sample: caller source {caller} must use repository path {self.SOURCE}",
                ])

    def test_derive_inputs_are_required_but_do_not_stage_proof_sources(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest.update(macros=["demo-derive"]))
            relative = Path("rust/crates") / "demo-derive"
            crate = root / relative
            self.assertEqual(check(root), [
                f"sample: macro input {relative}/{path} is not a repository file"
                for path in ("Cargo.toml", "src/lib.rs")
            ])
            (crate / "src").mkdir(parents=True)
            cargo = crate / "Cargo.toml"
            cargo.write_text('[package]\nname = "other"\n[lib]\nproc-macro = false\n')
            (crate / "src/lib.rs").write_text("mod tag;\n")
            self.assertEqual(check(root), [
                f"sample: {relative}/Cargo.toml must declare package rtdb-demo-derive",
                f"sample: {relative}/Cargo.toml must declare procedural macro rtdb_demo_derive",
                f"sample: macro input {relative}/src/lib.rs declares `mod tag;` without a source",
            ])
            cargo.write_text('[package]\nname = "rtdb-demo-derive"\n[lib]\nproc-macro = true\n')
            tag = crate / "src/tag.rs"
            tag.write_text("fn tag() {}")
            self.assertEqual(check(root), [])
            self.rewrite_manifest(area, lambda manifest: manifest["required_functions"].update(
                {"proof::tag": tag.relative_to(root).as_posix()},
            ))
            self.assertEqual(check(root), [
                f"sample required proof::tag: {relative}/src/tag.rs is not staged by the harness",
            ])

    def test_derive_names_cannot_redirect_macro_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            for names in ("demo", [None], ["../demo"], ["/demo"]):
                self.rewrite_manifest(area, lambda manifest: manifest.update(macros=names))
                self.assertEqual(check(root), ["sample: macros must be a list of crate names"])

    def test_existing_unmounted_source_cannot_supply_evidence_or_controls(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest.update(caller_sources=[self.SOURCE]))
            (area / "proof.rs").write_text("mod laws;\n")
            problems = check(root)
            for context in ("required proof::step::decide", "control flip", "control flip expect"):
                self.assertIn(f"sample {context}: {self.SOURCE} is not staged by the harness", problems)

    def test_outside_path_is_not_a_staged_source(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(Path(directory) / "repo")
            (Path(directory) / "outside.rs").write_text("fn decide() {}\n")
            self.rewrite_manifest(area, lambda manifest: manifest.update(caller_sources=["../outside.rs"]))
            self.assertEqual(check(root), ["sample: caller source ../outside.rs must be relative to the repository"])
            (area / "proof.rs").write_text('#[path = "../../../../outside.rs"]\nmod step;\n')
            self.assertTrue(any("outside the repository" in p for p in check(root)))

    def test_absolute_path_into_checkout_bypasses_the_staged_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, source = self.fixture(directory)
            (area / "proof.rs").write_text(f'#[path = "{source}"]\nmod step;\n')
            sources, problems = harness_sources(root, area)
            self.assertEqual(problems, [
                f"sample: verification/verus/sample/proof.rs includes absolute path {source} that bypasses staging",
            ])
            self.assertNotIn(self.SOURCE, sources)

    def test_non_file_includes_do_not_stop_the_audit(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, source = self.fixture(directory)
            harness = area / "proof.rs"
            harness.write_text(harness.read_text() + (
                '#[path = "laws.rs/child.rs"]\nmod child;\n'
                '#[path = "nested"]\nmod nested;\n'
            ))
            (area / "nested").mkdir()
            source.rename(source.with_name("moved.rs"))
            self.assertCountEqual(harness_problems(root, area), [
                "sample: harness source verification/verus/sample/laws.rs/child.rs is not a file",
                "sample: harness source verification/verus/sample/nested is not a file",
                f"sample: harness includes missing {self.SOURCE}",
            ])

    def test_transitive_path_with_verifier_attribute_is_staged(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, source = self.fixture(directory)
            parent = source.with_name("parent.rs")
            parent.write_text('#[path = "step.rs"]\n#[cfg_attr(verus_keep_ghost, verifier::verify)]\nmod step;\n')
            harness = area / "proof.rs"
            harness.write_text(harness.read_text().replace("step.rs", "parent.rs").replace("mod step;", "mod parent;"))
            self.rewrite_manifest(area, lambda manifest: manifest.update(
                required_functions={"proof::parent::step::decide": self.SOURCE},
            ))
            self.assertEqual(check(root), [])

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

    def test_control_cannot_replace_a_runner_case(self):
        for reserved in ("baseline", "mutants"):
            with self.subTest(reserved=reserved), tempfile.TemporaryDirectory() as directory:
                root, area, _ = self.fixture(directory)
                self.rewrite_manifest(area, lambda manifest: manifest["controls"].update(
                    {reserved: manifest["controls"]["flip"]},
                ))
                self.assertEqual(check(root), [f"sample: control name {reserved} is reserved by the runner"])

    def test_foreign_contract_resolves_each_function_in_its_staged_model(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, source = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest.update(foreign_contracts=["decision"]))
            registry = area.parent / "foreign_contracts" / "leaves.json"
            registry.parent.mkdir()
            self.assertTrue(any("cannot read foreign contract registry" in p for p in check(root)))
            registry.write_text("{}")
            self.assertEqual(check(root), ["sample: foreign contract decision is not registered"])
            leaf = {"model": self.SOURCE, "functions": ["decide"]}
            registry.write_text(json.dumps({"decision": leaf}))
            self.assertEqual(check(root), [])
            leaf["functions"].append("decide_law")
            registry.write_text(json.dumps({"decision": leaf}))
            self.assertEqual(check(root), [
                f"sample: foreign contract decision function decide_law is not defined in {self.SOURCE}",
            ])
            other = source.with_name("other.rs")
            other.write_text(source.read_text())
            leaf["model"] = other.relative_to(root).as_posix()
            registry.write_text(json.dumps({"decision": leaf}))
            self.assertEqual(check(root), [
                f"sample: foreign contract decision model {leaf['model']} is not staged by the harness",
            ])

    def test_empty_control_fails_even_alongside_a_bound_control(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest["controls"].update(
                empty={"mutate": [], "expect": []},
            ))
            self.assertCountEqual(check(root), [
                "sample: control empty has no mutation",
                "sample: control empty has no expected failure",
            ])

    def test_control_requires_both_mutation_and_expected_failure(self):
        for key, reason in (("mutate", "mutation"), ("expect", "expected failure")):
            with self.subTest(key=key), tempfile.TemporaryDirectory() as directory:
                root, area, _ = self.fixture(directory)
                self.rewrite_manifest(area, lambda manifest: manifest["controls"]["flip"].pop(key))
                self.assertEqual(check(root), [f"sample: control flip has no {reason}"])

    def test_incomplete_control_entries_fail(self):
        for key, fields in (("mutate", ("file", "find", "replace")), ("expect", ("file", "function", "category"))):
            for field in fields:
                with self.subTest(key=key, field=field), tempfile.TemporaryDirectory() as directory:
                    root, area, _ = self.fixture(directory)
                    self.rewrite_manifest(area, lambda manifest: manifest["controls"]["flip"][key][0].pop(field))
                    self.assertTrue(any(f"missing or invalid {field}" in p for p in check(root)))

    def test_diagnostic_must_use_the_runners_bare_function_name(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest["controls"]["flip"]["expect"][0].update(
                function="proof::step::decide",
            ))
            self.assertTrue(any("bare function" in p for p in check(root)))

    def test_mutation_cannot_remove_the_expected_function(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest["controls"]["flip"]["mutate"][0].update(
                find="fn decide", replace="fn choose",
            ))
            self.assertTrue(any("function decide removed" in p for p in check(root)))

    def test_earlier_edit_can_erase_or_duplicate_a_later_target(self):
        for replacement, count in (("false", 0), ("x > 1 && x > 1", 2)):
            with self.subTest(replacement=replacement), tempfile.TemporaryDirectory() as directory:
                root, area, _ = self.fixture(directory)
                self.rewrite_manifest(area, lambda manifest: manifest["controls"]["flip"]["mutate"].insert(
                    0, {"file": self.SOURCE, "find": "    x > 1", "replace": replacement},
                ))
                self.assertEqual(check(root), [
                    f"sample: control flip mutation 2 find matches {count} times in {self.SOURCE} after earlier edits",
                ])

    def test_edits_must_change_at_least_one_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest["controls"]["flip"].update(mutate=[
                {"file": self.SOURCE, "find": "x ", "replace": "x  "},
                {"file": self.SOURCE, "find": " >", "replace": ">"},
            ]))
            self.assertEqual(check(root), ["sample: control flip leaves all staged sources unchanged"])

    def test_deletion_and_independent_controls_start_from_staged_sources(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            self.rewrite_manifest(area, lambda manifest: manifest["controls"].update(
                delete={
                    "mutate": [
                        {"file": self.SOURCE, "find": "pub ", "replace": ""},
                        {"file": self.SOURCE, "find": "x > 1", "replace": "false"},
                    ],
                    "expect": manifest["controls"]["flip"]["expect"],
                },
            ))
            self.assertEqual(check(root), [])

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

    def test_renamed_entry_point_still_stages_sources_but_cannot_run(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            (area / "proof.rs").rename(area / "other.rs")
            self.assertEqual(check(root), ["sample: missing runner entry point proof.rs"])

    def test_nested_module_must_be_staged(self):
        with tempfile.TemporaryDirectory() as directory:
            root, area, _ = self.fixture(directory)
            (area / "nested").mkdir()
            (area / "nested/mod.rs").write_text("fn helper() {}")
            harness = area / "proof.rs"
            harness.write_text(harness.read_text() + "mod nested;\n")
            self.assertEqual(check(root), [
                "sample: verification/verus/sample/proof.rs declares `mod nested;` with no file staged by the harness",
            ])
            harness.write_text(harness.read_text().replace("mod nested;", '#[path = "nested/mod.rs"]\nmod nested;'))
            self.assertEqual(check(root), [])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--meta", type=Path, help="read the workspace root from this metadata file")
    source.add_argument("--root", type=Path, default=ROOT, help="repository root to check (default: this checkout)")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        result = unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(BindingTests))
        return 0 if result.wasSuccessful() else 1
    root = Path(json.loads(args.meta.read_text())["workspace_root"]) if args.meta else args.root
    problems = check(root.resolve())
    for problem in problems:
        print(problem)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
