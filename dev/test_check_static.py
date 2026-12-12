"""Runner selftests against a committed RTDB tree with its tracked baseline."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class StaticChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture = tempfile.TemporaryDirectory(prefix="rtdb-static-checks-")
        cls.addClassCleanup(fixture.cleanup)
        cls.tree = Path(fixture.name)
        with subprocess.Popen(["git", "archive", "HEAD"], cwd=ROOT, stdout=subprocess.PIPE) as archive:
            subprocess.run(["tar", "-xf", "-", "-C", cls.tree], stdin=archive.stdout, check=True)
            if archive.wait():
                raise RuntimeError("git archive failed")

    def check_tree(self):
        return subprocess.run(
            ["dev/check-static.sh"], cwd=self.tree, capture_output=True, encoding="utf-8", timeout=60,
        )

    def edit(self, relative_path, change):
        path = self.tree / relative_path
        original = path.read_text(encoding="utf-8")
        self.addCleanup(path.write_text, original, encoding="utf-8")
        modified = change(original)
        self.assertNotEqual(modified, original)
        path.write_text(modified, encoding="utf-8")

    def assert_regression(self, diagnostic):
        result = self.check_tree()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertEqual(result.stderr.splitlines(), [diagnostic])

    def test_known_baseline_passes(self):
        result = self.check_tree()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stderr, "")

    def test_missing_law_fails(self):
        def inject_law(source):
            manifest = json.loads(source)
            manifest["checks"].append({
                "paths": ["rust/crates/value/src/lib.rs"],
                "require": {"static runner selftest law": "RTDB_STATIC_SELFTEST_UNBOUND_LAW"},
            })
            return json.dumps(manifest)

        self.edit("verification/rtdb/shells/adapter-controls.json", inject_law)
        self.assert_regression("adapter-controls: missing static runner selftest law in rust/crates/value/src/lib.rs")

    def test_forbidden_edge_fails(self):
        self.edit(
            "rust/crates/session/Cargo.toml",
            lambda source: source + '\n[target.\'cfg(target_os = "none")\'.dependencies]\n'
                                    'static-selftest = { package = "rtdb-writer", path = "../writer" }\n',
        )
        self.assert_regression(
            "crate-graph: forbidden normal rtdb-session -> rtdb-writer: "
            "The database serving layer provides session's read and write ports."
        )

    def test_vanished_persisted_name_fails(self):
        self.edit(
            "rust/crates/format/src/errors.rs",
            lambda source: source.replace('"rtdb.format/invalid-artefact-scope"', '"rtdb.format/selftest-renamed"'),
        )
        self.assert_regression("persisted: error.code rtdb.format/invalid-artefact-scope changed or disappeared")


if __name__ == "__main__":
    unittest.main()
