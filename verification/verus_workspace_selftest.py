"""Fault injection for verus_workspace.py. It starts Git, and no Cargo and no Verus."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import verus_workspace as copy  # noqa: E402

LOCK = '[[package]]\nname = "small"\nversion = "0.1.0"\n\n[[package]]\nname = "syn"\nversion = "2.0.1"\nsource = "registry"\n'
OWN = LOCK + f'\n[[package]]\nname = "vstd"\nversion = "0.0.0"\nsource = "git+{copy.GIT}?rev={copy.REVISION}#{copy.REVISION}"\n'
CRATE = '[package]\nname = "small"\n[package.metadata.verus]\nverify = true\n[dependencies]\nsyn = "2"\n'


class Workspace(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        for file, text in {".gitignore": "target/\n", ".cargo/config.toml": "", "Cargo.lock": LOCK, "Cargo.toml": "[workspace]\n",
                           "small/Cargo.toml": CRATE, "small/src/lib.rs": "mod rule;\n"}.items():
            self.write(file, text)
        self.resolutions = 0
        self.answer = OWN

    def write(self, file, text):
        (self.root / file).parent.mkdir(parents=True, exist_ok=True)
        (self.root / file).write_text(text)

    def enter(self, act=lambda place: None):
        run = subprocess.run

        def cargo(command, **options):
            if command[0] != "cargo":
                return run(command, **options)
            self.resolutions += 1
            return (Path(options["cwd"]) / "Cargo.lock").write_text(self.answer)

        with patch.object(copy.subprocess, "run", cargo), copy.workspace(self.root, "1.0.0") as place:
            act(place)
        return place

    def test_only_the_copy_names_verus(self):
        place = self.enter()
        self.assertEqual(copy.product_names_verus(self.root), [])
        self.assertIn(copy.REVISION, (place / "small/Cargo.toml").read_text())
        self.assertEqual((place / "Cargo.toml").read_text(), "[workspace]\n")
        self.assertEqual((place / "Cargo.lock").read_text(), OWN)
        self.assertFalse((place / ".cargo").exists())

    def test_a_product_file_that_names_verus_is_found(self):
        self.write("bench/Cargo.lock", OWN)
        self.write("small/Cargo.toml", CRATE + 'vstd = { workspace = true, optional = true }\n')
        self.assertEqual(copy.product_names_verus(self.root), [("bench/Cargo.lock", 11), ("small/Cargo.toml", 7)])

    def test_the_copy_follows_the_checkout_and_loses_an_edit_of_its_own(self):
        place = self.enter(lambda place: (place / "small/src/lib.rs").write_text("broken\n"))
        self.write("small/src/rule.rs", "")
        self.enter()
        self.assertEqual((place / "small/src/lib.rs").read_text(), "mod rule;\n")
        kept = (place / "small/src/lib.rs").stat().st_mtime_ns
        (place / "target").mkdir()
        (place / "target/built").write_text("")
        (self.root / "small/src/rule.rs").unlink()
        self.enter()
        self.assertFalse((place / "small/src/rule.rs").exists())
        self.assertTrue((place / "target/built").exists())
        self.assertEqual((place / "small/src/lib.rs").stat().st_mtime_ns, kept)

    def test_the_lock_file_is_resolved_again_only_when_a_manifest_or_the_product_s_changed(self):
        self.enter()
        self.write("small/src/lib.rs", "mod other;\n")
        self.enter()
        self.assertEqual(self.resolutions, 1)
        self.write("small/Cargo.toml", CRATE + 'quote = "1"\n')
        self.enter()
        self.assertEqual(self.resolutions, 2)

    def test_a_dependency_that_moved_stops_the_run_each_time(self):
        self.answer = OWN.replace("2.0.1", "2.0.2")
        for _ in range(2):
            with self.assertRaisesRegex(SystemExit, "syn 2.0.1, syn 2.0.2"):
                self.enter()

    def test_a_crate_without_dependencies_gets_the_table(self):
        self.assertIn("\n[dependencies]\nvstd = ", copy.with_vstd(CRATE.partition("[dependencies]")[0]))


if __name__ == "__main__":
    unittest.main()
