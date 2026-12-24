"""Mutation controls for the shell engine itself: globbing, exclusions and failure reports."""

import json
from pathlib import Path
import tempfile

from shell_gate import SourceTree, broken, check_shell, planted_errors
from shell_tests.base import ShellCase


class EngineShellTests(ShellCase):
    def test_control_reports_the_matching_file_and_line(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "driver.rs"
            path.write_text("let next = fold::step(state);\nlet invalid = cut + 1;\n")
            manifest = root / "driver.json"
            manifest.write_text(json.dumps({"checks": [{
                "paths": ["*.rs"],
                "require": {"fold decision": r"\bfold::step\b"},
                "forbid": {"cut arithmetic": r"\bcut\s*\+"},
            }]}))
            self.assertEqual(check_shell(SourceTree(root), manifest), ["driver.rs:2: driver: forbidden cut arithmetic"])
            path.write_text("let next = fold::step(state);\n")
            self.assertEqual(check_shell(SourceTree(root), manifest), [])
            path.write_text("let next = state;\n")
            self.assertEqual(check_shell(SourceTree(root), manifest), ["driver: missing fold decision in *.rs"])

    def test_shell_exclusions_keep_only_the_bound_sources(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "tests").mkdir()
            (root / "tests" / "fixture.rs").write_text("forbidden")
            (root / "owner.rs").write_text("required")
            manifest = root / "scope.json"
            manifest.write_text(json.dumps({"checks": [{
                "paths": ["**/*.rs"],
                "exclude": ["tests/**/*.rs"],
                "require": {"owner": "required"},
                "forbid": {"test text": "forbidden"},
            }]}))
            self.assertEqual(check_shell(SourceTree(root), manifest), [])
            (root / "owner.rs").write_text("required forbidden")
            self.assertEqual(check_shell(SourceTree(root), manifest), ["owner.rs:1: scope: forbidden test text"])

    def test_a_planted_error_is_read_with_the_values_of_its_own_call(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plants.py"
            path.write_text(
                "def test_it(self):\n"
                "    law = 'first'\n"
                "    self.check_rejected_replacements('s', law, 'a' + 'b', ('c',))\n"
                "    law = 'second'\n"
                "    for original, mutant in (('x', 'y'), ('z', 'y')):\n"
                "        self.check_forbidden_replacements('s', law, original, (mutant,))\n"
                "    self.check_rejected_replacements('s', law, made(), ('c',))\n")
            self.assertEqual(planted_errors(path), ([
                (3, "require", "s", "first", "ab", 1), (6, "forbid", "s", "second", "x", 1), (6, "forbid", "s", "second", "z", 1)], 1))

    def test_a_rule_and_a_planted_error_that_lost_their_text_are_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "rules").mkdir()
            (root / "plants").mkdir()
            (root / "rules/s.json").write_text(json.dumps({"checks": [{"paths": ["*.rs"], "require": {"law": r"check\(\)"}}]}))
            (root / "plants/one.py").write_text("self.check_rejected_replacements('s', 'law', 'check();', ('',))\n")

            def refused(source):
                (root / "code.rs").write_text(source)
                return [line.partition(": ")[2][:7] for line in broken(SourceTree(root), root / "rules", root / "plants")[0]]

            self.assertEqual(refused("check();"), [])
            self.assertEqual(refused("check() ;"), ["s: law:"])
            self.assertEqual(refused("check(); check();"), ["s: law:"])
            self.assertEqual(refused("other();"), ["missing", "s: law:"])

    def test_empty_glob_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "matched no files"):
                SourceTree(Path(directory)).paths(["missing.rs"])
