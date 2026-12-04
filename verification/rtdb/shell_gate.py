"""Check the thin-shell rules in verification/rtdb/shells/<shell>.json.

Each rule file has a checks array.
Each check lists path globs and named require and forbid regular expressions.
Every glob must match a file.
A required expression must match at least one file in the check.
"""

import argparse
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest

from gate import ERRORS, HERE, ROOT

RULES = HERE / "shells"


def shell_paths(root, patterns):
    resolved_root = root.resolve()
    files = set()
    for pattern in patterns:
        path = Path(pattern)
        if path.is_absolute() or ".." in path.parts:
            raise ValueError(f"shell path must stay in the repository: {pattern}")
        matched = {path for path in root.glob(pattern) if path.is_file() and path.resolve().is_relative_to(resolved_root)}
        if not matched:
            raise ValueError(f"shell path matched no files: {pattern}")
        files.update(matched)
    return sorted(files)


def check_shell(root, manifest):
    checks = json.loads(manifest.read_text())["checks"]
    if not checks:
        raise ValueError(f"{manifest.name}: no shell checks")
    failures = []
    for check in checks:
        allowed = {"paths", "require", "forbid"}
        if not check.get("paths") or check.keys() - allowed:
            raise ValueError(f"{manifest.name}: invalid shell check {check}")
        if not any(check.get(key) for key in ("require", "forbid")):
            raise ValueError(f"{manifest.name}: shell check has no expressions")
        sources = {path: path.read_text() for path in shell_paths(root, check["paths"])}
        for name, expression in check.get("forbid", {}).items():
            regex = re.compile(expression, re.MULTILINE)
            for path, source in sources.items():
                for match in regex.finditer(source):
                    line = source.count("\n", 0, match.start()) + 1
                    failures.append(f"{path.relative_to(root)}:{line}: {manifest.stem}: forbidden {name}")
        for name, expression in check.get("require", {}).items():
            regex = re.compile(expression, re.MULTILINE)
            if not any(regex.search(source) for source in sources.values()):
                failures.append(f"{manifest.stem}: missing {name} in {', '.join(check['paths'])}")
    return failures


class ShellTests(unittest.TestCase):
    def test_read_admission_rejects_another_head_or_a_missing_erasure_gate(self):
        law = "read admission selects the cut and checks erasure on the same head"
        check = next(check for check in json.loads((RULES / "view-cache.json").read_text())["checks"]
                     if law in check.get("require", {}))
        relative = check["paths"][0]
        source = (ROOT / relative).read_text()
        gate = "cut::require_erasures_masked(head, selected, &source.reads).await?;"
        self.assertEqual(source.count(gate), 1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / relative
            driver.parent.mkdir(parents=True)
            manifest = root / "view-cache.json"
            manifest.write_text(json.dumps({"checks": [{"paths": [relative], "require": {law: check["require"][law]}}]}))
            driver.write_text(source)
            self.assertEqual(check_shell(root, manifest), [])
            for replacement in (gate.replace("(head,", "(other_head,"), ""):
                with self.subTest(replacement=replacement):
                    driver.write_text(source.replace(gate, replacement, 1))
                    self.assertEqual(check_shell(root, manifest), [f"view-cache: missing {law} in {relative}"])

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
            self.assertEqual(check_shell(root, manifest), ["driver.rs:2: driver: forbidden cut arithmetic"])
            path.write_text("let next = fold::step(state);\n")
            self.assertEqual(check_shell(root, manifest), [])
            path.write_text("let next = state;\n")
            self.assertEqual(check_shell(root, manifest), ["driver: missing fold decision in *.rs"])

    def test_empty_glob_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "matched no files"):
                shell_paths(Path(directory), ["missing.rs"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shells", nargs="*", help="check the named shells (default: all registered shells)")
    parser.add_argument("--selftest", action="store_true")
    args = parser.parse_args()
    if args.selftest:
        return not unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(ShellTests)).wasSuccessful()
    manifests = {path.stem: path for path in RULES.glob("*.json")}
    if missing := set(args.shells) - manifests.keys():
        parser.error(f"unknown shell rules: {', '.join(sorted(missing))}")
    names = sorted(set(args.shells) or manifests)
    try:
        failures = [failure for name in names for failure in check_shell(ROOT, manifests[name])]
        if failures:
            print("\n".join(failures), file=sys.stderr)
            return 1
        print(f"{len(names)} thin shells checked")
        return 0
    except (*ERRORS, KeyError, TypeError, re.error) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
