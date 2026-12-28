"""Exercise the static check entry point against a small Rust workspace."""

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

LOGKEEPER = "https://github.com/bijectionhq/logkeeper"
PIN = "1" * 40
OTHER = "2" * 40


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
            ROOT / "dev/check-logkeeper-pin.py",
            ROOT / "verification/rtdb/gate.py",
            ROOT / "verification/rtdb/shell_gate.py",
            ROOT / "verification/rtdb/terraform_outputs.py",
            ROOT / "rust/release/build.py",
            ROOT / "rust/release/manifest.py",
            ROOT / "rust/release/release_support.py",
            ROOT / "rust/release/upstream_evidence.py",
        ):
            target = cls.tree / source.relative_to(ROOT)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)

        cls.write("Cargo.toml", '[workspace]\nmembers = ["rust/crates/*"]\n\n[workspace.dependencies]\n' + "".join(
            f'{name} = {{ git = "{LOGKEEPER}.git", rev = "{PIN}" }}\n' for name in ("logkeeper", "logkeeper-local")
        ))
        lock = "version = 4\n" + "".join(
            f'\n[[package]]\nname = "{name}"\nversion = "0.1.0"\nsource = "git+{LOGKEEPER}.git?rev={PIN}#{PIN}"\n'
            for name in ("logkeeper", "logkeeper-local")
        )
        cls.write("Cargo.lock", lock + "".join(
            f'\n[[package]]\nname = "{name}"\nversion = "0.1.0"\n' for name in sorted(MAP)
        ))
        cls.write("contracts/topology.json", json.dumps({"external_contracts": {"logkeeper": {
            "repository": LOGKEEPER + ".git", "module_path": "deploy/terraform/logkeeper-cluster", "revision": PIN, "iam": "contracts/iam.json",
        }}}))
        cls.write(
            "aws/terraform/rtdb-cell/keepers.tf",
            f'module "keepers" {{\n  source = "git::{LOGKEEPER}.git//deploy/terraform/logkeeper-cluster?ref={PIN}"\n}}\n',
        )
        cls.write(
            "verification/rtdb/lakefile.lean",
            f'require logkeeper from git "{LOGKEEPER}" @\n  "{PIN}" / "verification/lean"\n',
        )
        cls.write("verification/rtdb/lake-manifest.json", json.dumps({"packages": [{
            "url": LOGKEEPER, "type": "git", "subDir": "verification/lean", "rev": PIN, "name": "logkeeper",
            "inputRev": PIN, "inherited": False,
        }]}))
        cls.write("rust/release/logkeeper-contract.json", json.dumps({
            "linked": {"revision": PIN, "version": 7}, "keepers_behind": 0, "revisions": {}, "attesters": {},
        }))
        for name in MAP:
            crate = f"rust/crates/{name.removeprefix('rtdb-')}"
            cls.write(f"{crate}/Cargo.toml", f'[package]\nname = "{name}"\nversion = "0.1.0"\n')
            cls.write(f"{crate}/src/lib.rs", "")
        cls.write("rust/crates/format/src/lib.rs", "mod errors;\n")
        cls.write("rust/crates/format/src/errors.rs", 'const SCOPE: &str = "rtdb.format/invalid-artefact-scope";\n')
        cls.write("tools/crate-graph/root-entrypoints.allow", "")
        # It reads the whole Terraform text, and its own planted errors are in verification/storage_rights_selftest.py.
        cls.write("verification/storage_rights.py", "")
        # It lists the sources with git, and `--self-test` runs its controls.
        cls.write("verification/credential_fields.py", "")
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
            "crate-graph: Cargo.lock lacks rtdb-session -> rtdb-writer",
            "error.code rtdb.format/invalid-artefact-scope",
            "rust/crates/host/src/lib.rs: remove obsolete rtdb-host entry-point allowance for fn retired",
        ):
            self.assertIn(diagnostic, output)

    def test_every_logkeeper_site_must_fit_the_manifest_pin(self):
        for site, diagnostic in (
            ("Cargo.lock", "Cargo.lock"),
            ("contracts/topology.json", "contracts/topology.json"),
            ("aws/terraform/rtdb-cell/keepers.tf", "aws/terraform/rtdb-cell/keepers.tf"),
            ("verification/rtdb/lakefile.lean", "verification/rtdb/lakefile.lean and lake-manifest.json"),
            ("verification/rtdb/lake-manifest.json", "verification/rtdb/lakefile.lean and lake-manifest.json"),
            ("rust/release/logkeeper-contract.json", "rust/release/logkeeper-contract.json"),
        ):
            with self.subTest(site=site):
                path = self.tree / site
                original = path.read_text(encoding="utf-8")
                try:
                    path.write_text(original.replace(PIN, OTHER), encoding="utf-8")
                    result = self.check_tree()
                finally:
                    path.write_text(original, encoding="utf-8")
                output = result.stdout + result.stderr
                self.assertEqual(result.returncode, 1, output)
                self.assertIn(f"{diagnostic}: logkeeper-pin:", output)
                self.assertIn(f"pin_sync.py --apply --logkeeper {PIN} --rtdb-repo ", output)

    def test_a_fleet_and_a_proof_package_of_the_linked_contract_may_have_a_commit_of_their_own(self):
        def decide(version):
            return lambda source: json.dumps({**json.loads(source), "revisions": {OTHER: version}})

        self.edit("contracts/topology.json", lambda source: source.replace(PIN, OTHER))
        self.edit("aws/terraform/rtdb-cell/keepers.tf", lambda source: source.replace(PIN, OTHER))
        self.edit("verification/rtdb/lakefile.lean", lambda source: source.replace(PIN, OTHER))
        self.edit("verification/rtdb/lake-manifest.json", lambda source: source.replace(PIN, OTHER))
        contract = self.tree / "rust/release/logkeeper-contract.json"
        original = contract.read_text(encoding="utf-8")
        self.addCleanup(contract.write_text, original, encoding="utf-8")
        contract.write_text(decide(7)(original), encoding="utf-8")
        result = self.check_tree()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        contract.write_text(decide(6)(original), encoding="utf-8")
        result = self.check_tree()
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 1, output)
        self.assertIn("the keeper fleet has Logkeeper contract 6, and this release accepts 7 to 7", output)
        self.assertIn("the Lean declaration targets Logkeeper contract 6, and RTDB links contract 7", output)

    def test_a_split_manifest_pin_fails(self):
        self.edit("Cargo.toml", lambda source: source.replace(PIN, OTHER, 1))
        result = self.check_tree()
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 1, output)
        self.assertIn("Cargo.toml: every Logkeeper workspace dependency must name one rev", output)
        self.assertNotIn("pin_sync.py", output)


if __name__ == "__main__":
    unittest.main()
