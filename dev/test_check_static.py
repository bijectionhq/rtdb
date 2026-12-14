"""Exercise the pre-push entry point against a mutated copy of the committed tree."""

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
            ["dev/check-static.sh"], cwd=self.tree, capture_output=True, encoding="utf-8", timeout=600,
        )

    def edit(self, relative_path, change):
        path = self.tree / relative_path
        original = path.read_text(encoding="utf-8")
        self.addCleanup(path.write_text, original, encoding="utf-8")
        modified = change(original)
        self.assertNotEqual(modified, original)
        path.write_text(modified, encoding="utf-8")

    def test_landing_gate_reports_each_regression(self):
        def inject_law(source):
            manifest = json.loads(source)
            manifest["checks"].append({
                "paths": ["rust/crates/value/src/lib.rs"],
                "require": {"static runner selftest law": "RTDB_STATIC_SELFTEST_UNBOUND_LAW"},
            })
            return json.dumps(manifest)

        self.edit("verification/rtdb/shells/adapter-controls.json", inject_law)
        self.edit(
            "rust/crates/session/Cargo.toml",
            lambda source: source + '\n[target.\'cfg(target_os = "none")\'.dependencies]\n'
                                    'static-selftest = { package = "rtdb-writer", path = "../writer" }\n',
        )
        self.edit(
            "rust/crates/format/src/errors.rs",
            lambda source: source.replace('"rtdb.format/invalid-artefact-scope"', '"rtdb.format/selftest-renamed"'),
        )
        self.edit(
            "tools/crate-graph/root-entrypoints.allow",
            lambda source: source + "rtdb-host\trust/crates/host/src/lib.rs\tfn retired\tRetired selftest entry.\n",
        )
        result = self.check_tree()
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 1, output)
        for diagnostic in (
            "adapter-controls: missing static runner selftest law in rust/crates/value/src/lib.rs",
            "crate-graph: forbidden normal rtdb-session -> rtdb-writer: "
            "The database serving layer provides session's read and write ports.",
            "error.code rtdb.format/invalid-artefact-scope",
            "rust/crates/host/src/lib.rs: remove obsolete rtdb-host entry-point allowance for fn retired",
        ):
            self.assertIn(diagnostic, output)


if __name__ == "__main__":
    unittest.main()
