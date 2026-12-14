"""Mutation controls for the shell engine itself: globbing, exclusions and failure reports."""

import json
from pathlib import Path
import tempfile

from shell_gate import SourceTree, check_shell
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

    def test_empty_glob_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "matched no files"):
                SourceTree(Path(directory)).paths(["missing.rs"])
