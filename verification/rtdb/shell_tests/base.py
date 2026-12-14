"""The shared shell selftest case: mutation checks of bound laws and listed stale controls."""

import json
from pathlib import Path
import sys
import tempfile
import unittest

from gate import HERE
from shell_gate import REPOSITORY, RULES, SourceTree, check_shell

STALE_ALLOW = HERE / "selftest-stale.allow"
FROZEN_STALE_CONTROLS = frozenset()


class StaleControls:
    """The negative controls listed as stale, and those a selftest run found stale."""

    def __init__(self, allowed):
        self.allowed = allowed
        self.seen = set()

    @classmethod
    def load(cls, path=STALE_ALLOW):
        allowed = {}
        try:
            lines = path.read_text().splitlines()
        except FileNotFoundError:
            return cls(allowed)
        for number, line in enumerate(lines, start=1):
            control, _, reason = line.partition("\t")
            if control not in FROZEN_STALE_CONTROLS or not reason.strip() or control in allowed:
                raise ValueError(f"{path.name}:{number}: invalid stale control {control!r}")
            allowed[control] = reason
        return cls(allowed)

    def unused(self):
        return self.allowed.keys() - self.seen


class ShellCase(unittest.TestCase):
    """A selftest of shell laws against the repository, and the pinned Logkeeper source when one is given."""

    logkeeper = None
    stale = StaleControls({})

    def stale_control(self, control_id, message):
        if control_id not in self.stale.allowed:
            self.fail(message)
        self.stale.seen.add(control_id)
        reason = self.stale.allowed[control_id]
        print(f"Listed stale mutation {control_id}: {reason}", file=sys.stderr)
        self.skipTest(reason)

    def check_rejected_replacements(self, shell, law, original, replacements, *, source=REPOSITORY, manifest=None,
                                    control_id=None, occurrences=1):
        manifest = manifest or RULES / f"{shell}.json"
        check = next((check for check in json.loads(manifest.read_text())["checks"]
                      if law in check.get("require", {})), None)
        if check is None:
            self.stale_control(control_id, f"{shell}: no bound law {law!r}")
        paths = check["paths"]
        sources = {path.relative_to(source.root): source.read(path) for path in source.paths(paths, check.get("exclude", ()))}
        matches = [relative for relative, source in sources.items() if original in source]
        if not matches:
            self.stale_control(control_id, f"{shell}: {law}: mutation source is absent: {original!r}")
        self.assertEqual(len(matches), 1, (law, original))
        relative, = matches
        self.assertEqual(sources[relative].count(original), occurrences, (law, original))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / relative
            for path, source in sources.items():
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(source)
            manifest = root / f"{shell}.json"
            manifest.write_text(json.dumps({"checks": [{"paths": paths, "exclude": check.get("exclude", ()), "require": {law: check["require"][law]}}]}))
            self.assertEqual(check_shell(SourceTree(root), manifest), [])
            for replacement in replacements:
                with self.subTest(replacement=replacement):
                    driver.write_text(sources[relative].replace(original, replacement, occurrences))
                    self.assertEqual(check_shell(SourceTree(root), manifest), [f"{shell}: missing {law} in {', '.join(paths)}"])

    def check_forbidden_replacements(self, shell, law, original, replacements, *, source=REPOSITORY, manifest=None):
        manifest = manifest or RULES / f"{shell}.json"
        check = next((check for check in json.loads(manifest.read_text())["checks"]
                      if law in check.get("forbid", {})), None)
        self.assertIsNotNone(check, f"{shell}: no bound forbid law {law!r}")
        paths = check["paths"]
        sources = {path.relative_to(source.root): source.read(path) for path in source.paths(paths, check.get("exclude", ()))}
        matches = [relative for relative, source in sources.items() if original in source]
        self.assertEqual(len(matches), 1, (law, original))
        relative, = matches
        self.assertEqual(sources[relative].count(original), 1, (law, original))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / relative
            for path, source in sources.items():
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(source)
            trial = root / f"{shell}.json"
            trial.write_text(json.dumps({"checks": [{"paths": paths, "exclude": check.get("exclude", ()), "forbid": {law: check["forbid"][law]}}]}))
            self.assertEqual(check_shell(SourceTree(root), trial), [])
            for replacement in replacements:
                with self.subTest(replacement=replacement):
                    driver.write_text(sources[relative].replace(original, replacement, 1))
                    failures = check_shell(SourceTree(root), trial)
                    self.assertTrue(failures, (law, replacement))
                    self.assertIn(f"{shell}: forbidden {law}", failures[0])
