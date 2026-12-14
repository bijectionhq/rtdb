"""Exercise the pre-push entry point against a small Rust workspace."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
GRAPH = ROOT / "tools/crate-graph"
sys.path.insert(0, str(GRAPH))
from ideal import MAP


class StaticChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture = tempfile.TemporaryDirectory(prefix="rtdb-static-checks-")
        cls.addClassCleanup(fixture.cleanup)
        cls.tree = Path(fixture.name)
        for source in (
            *GRAPH.glob("*.py"),
            GRAPH / "inversions.allow",
            ROOT / "dev/architecture/README.md",
            ROOT / "dev/check-static.sh",
            ROOT / "dev/check-s3e-boundary.py",
            ROOT / "verification/rtdb/gate.py",
            ROOT / "verification/rtdb/shell_gate.py",
            ROOT / "verification/rtdb/terraform_outputs.py",
            ROOT / "rust/release/build.py",
            ROOT / "rust/release/release_support.py",
        ):
            target = cls.tree / source.relative_to(ROOT)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)

        cls.write("Cargo.toml", '[workspace]\nmembers = ["rust/crates/*"]\n')
        for name in MAP:
            crate = f"rust/crates/{name.removeprefix('rtdb-')}"
            cls.write(f"{crate}/Cargo.toml", f'[package]\nname = "{name}"\nversion = "0.1.0"\n')
            cls.write(f"{crate}/src/lib.rs", "")
        cls.write("rust/crates/format/src/lib.rs", "mod errors;\n")
        cls.write("rust/crates/format/src/errors.rs", 'const SCOPE: &str = "rtdb.format/invalid-artefact-scope";\n')
        cls.write("tools/crate-graph/root-entrypoints.allow", "")
        cls.write("tools/crate-graph/persisted-names.json", json.dumps({
            "names": {"error.code": ["rtdb.format/invalid-artefact-scope"]},
        }))
        cls.write("verification/rtdb/shells/adapter-controls.json", json.dumps({
            "checks": [{
                "paths": ["rust/crates/format/src/lib.rs"],
                "require": {"error module": "mod errors;"},
            }],
        }))

    @classmethod
    def write(cls, relative_path, source):
        path = cls.tree / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")

    def check_tree(self):
        return subprocess.run(
            ["dev/check-static.sh"], cwd=self.tree, capture_output=True, encoding="utf-8",
        )

    def edit(self, relative_path, change):
        path = self.tree / relative_path
        original = path.read_text(encoding="utf-8")
        self.addCleanup(path.write_text, original, encoding="utf-8")
        modified = change(original)
        self.assertNotEqual(modified, original)
        path.write_text(modified, encoding="utf-8")

    def test_clean_tree_passes(self):
        result = self.check_tree()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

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
