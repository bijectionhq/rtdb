"""Fault injection for verus_workspace.py. It starts Git, and no Cargo and no Verus."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import verus_workspace as copy  # noqa: E402

LOCK = '[[package]]\nname = "small"\nversion = "0.1.0"\n\n[[package]]\nname = "syn"\nversion = "2.0.1"\nsource = "registry"\n'
OWN = LOCK + f'\n[[package]]\nname = "vstd"\nversion = "0.0.0"\nsource = "git+{copy.GIT}?rev={copy.REVISION}#{copy.REVISION}"\n'
URL = "https://example.org/laws.git"
SOURCE = f"git+{URL}?rev=0123456789abcdef#0123456789abcdef"
FOREIGN = '\n[[package]]\nname = "{}"\nversion = "0.1.0"\n'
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
        self.metadata = {"packages": []}

    def write(self, file, text):
        (self.root / file).parent.mkdir(parents=True, exist_ok=True)
        (self.root / file).write_text(text)

    def enter(self, act=lambda place: None):
        run = subprocess.run

        def cargo(command, **options):
            if command[0] != "cargo":
                return run(command, **options)
            if "--locked" in command:
                return subprocess.CompletedProcess(command, 0, json.dumps(self.metadata))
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

    def upstream(self, opts_in=True):
        """A repository with two crates, of which `law` opts in, as Cargo checked it out for the product."""
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        checkout = Path(scratch.name).resolve()
        subprocess.run(["git", "init", "-q"], cwd=checkout, check=True)
        for file, text in {"Cargo.toml": "[workspace]\n", "law/Cargo.toml": CRATE if opts_in else '[package]\nname = "law"\n',
                           "law/src/lib.rs": "", "net/Cargo.toml": '[package]\nname = "net"\n'}.items():
            (checkout / file).parent.mkdir(parents=True, exist_ok=True)
            (checkout / file).write_text(text)
        self.metadata = {"packages": [
            {"name": name, "source": SOURCE, "manifest_path": str(checkout / name / "Cargo.toml"),
             "metadata": {"verus": {"verify": True}} if opts_in and name == "law" else None} for name in ("law", "net")]}
        held = "".join(FOREIGN.format(name) + f'source = "{SOURCE}"\n' for name in ("law", "net"))
        self.write("Cargo.lock", LOCK + held)
        self.answer = OWN + ("".join(map(FOREIGN.format, ("law", "net"))) if opts_in else held)
        return checkout

    def test_a_crate_from_git_that_opts_in_gets_vstd_in_a_copy(self):
        checkout = self.upstream()
        place = self.enter()
        copied = self.root / copy.UPSTREAM / "laws-0123456789ab"
        self.assertIn(copy.REVISION, (copied / "law/Cargo.toml").read_text())
        self.assertNotIn("vstd", (copied / "net/Cargo.toml").read_text())
        self.assertNotIn("vstd", (checkout / "law/Cargo.toml").read_text())
        patch_table = copy.tomllib.loads((place / "Cargo.toml").read_text())["patch"][URL]
        self.assertEqual({name: (place / crate["path"]).resolve() for name, crate in patch_table.items()},
                         {"law": copied / "law", "net": copied / "net"})
        self.enter()
        self.assertEqual(self.resolutions, 1)

    def test_a_crate_from_git_that_does_not_opt_in_stays_where_it_is(self):
        self.upstream(opts_in=False)
        self.assertEqual((self.enter() / "Cargo.toml").read_text(), "[workspace]\n")
        self.assertFalse((self.root / copy.UPSTREAM).exists())

    def test_a_copied_crate_of_another_version_stops_the_run(self):
        self.upstream()
        self.answer = self.answer.replace('name = "law"\nversion = "0.1.0"', 'name = "law"\nversion = "0.2.0"')
        with self.assertRaisesRegex(SystemExit, "law 0.1.0, law 0.2.0"):
            self.enter()

    def test_a_crate_without_dependencies_gets_the_table(self):
        self.assertIn("\n[dependencies]\nvstd = ", copy.with_vstd(CRATE.partition("[dependencies]")[0]))

    def test_strip_dev_sections_removes_dev_deps_and_targets_and_preserves_rest(self):
        manifest = (
            '[package]\n'
            'name = "demo"\n'
            'version = "0.1.0"\n'
            'description = """\n'
            'Example:\n'
            '[dev-dependencies]\n'
            'not-a-real-section = "1"\n'
            '"""\n'
            '\n'
            '[package.metadata.verus]\n'
            'verify = true\n'
            '\n'
            '[lib]\n'
            'path = "src/lib.rs"\n'
            '\n'
            '[[bin]]\n'
            'name = "demo-cli"\n'
            'path = "src/main.rs"\n'
            '\n'
            '[dependencies]\n'
            'syn = "2"\n'
            '\n'
            '[dependencies.quote]\n'
            'version = "1"\n'
            '\n'
            '[build-dependencies]\n'
            'cc = "1"\n'
            '\n'
            '[target.\'cfg(unix)\'.dependencies]\n'
            'libc = "0.2"\n'
            '\n'
            '[dev-dependencies]\n'
            'proptest = "1"\n'
            'tempfile = "3"\n'
            '\n'
            '[dev-dependencies.criterion]\n'
            'version = "0.5"\n'
            'features = [\n'
            '    "html_reports",\n'
            ']\n'
            '\n'
            '[target.\'cfg(unix)\'.dev-dependencies]\n'
            'nix = "0.29"\n'
            '\n'
            '[target."cfg(all(target_os = \\"linux\\", target_arch = \\"x86_64\\"))".dev-dependencies.crabgrind]\n'
            'version = "0.1"\n'
            '\n'
            '[[test]] # integration\n'
            'name = "it"\n'
            'path = "tests/it.rs"\n'
            '\n'
            '[[bench]]\n'
            'name = "throughput"\n'
            'harness = false\n'
            '\n'
            '[[example]]\n'
            'name = "hello"\n'
            'path = "examples/hello.rs"\n'
            '\n'
            '[features]\n'
            'verus = []\n'
            '\n'
            '[workspace]\n'
            'members = [\n'
            '    "sub",\n'
            ']\n'
            '\n'
            '[workspace.dependencies]\n'
            'anyhow = "1"\n'
            '\n'
            '[patch.crates-io]\n'
            'foo = { path = "vendor/foo" }\n'
            '\n'
            '[lints.rust]\n'
            'unexpected_cfgs = "warn"\n'
            '\n'
            '[profile.bench]\n'
            'debug = true\n'
        )
        orig = tomllib.loads(manifest)
        stripped = copy.strip_dev_sections(manifest)
        parsed = tomllib.loads(stripped)
        self.assertNotIn("dev-dependencies", parsed)
        self.assertNotIn("test", parsed)
        self.assertNotIn("bench", parsed)
        self.assertNotIn("example", parsed)
        self.assertEqual(parsed["target"], {"cfg(unix)": {"dependencies": {"libc": "0.2"}}})
        for key in ("package", "lib", "bin", "dependencies", "build-dependencies", "features",
                    "workspace", "patch", "lints", "profile"):
            self.assertEqual(parsed[key], orig[key], key)
        self.assertEqual(parsed["package"]["metadata"]["verus"], {"verify": True})
        self.assertIn("[dev-dependencies]\nnot-a-real-section", parsed["package"]["description"])

    def test_strip_dev_sections_is_byte_exact_when_no_dev_sections(self):
        manifest = (
            "# leading comment\n"
            "[package]\n"
            'name = "clean"\n'
            'note = \'\'\'\n[[test]]\nname = "inside-literal"\n\'\'\'\n'
            "nested = [\n"
            '    ["[dev-dependencies]"],\n'
            "]\n"
            "[dependencies]\n"
            'syn = "2" # keep comment\n'
        )
        self.assertEqual(copy.strip_dev_sections(manifest), manifest)

    def test_workspace_strips_dev_sections_by_default_and_honors_keep_env(self):
        rich_crate = (
            CRATE
            + "\n[dev-dependencies]\nproptest = \"1\"\n"
            + "\n[target.'cfg(unix)'.dev-dependencies]\nnix = \"0.29\"\n"
            + "\n[[test]]\nname = \"it\"\n"
            + "\n[[bench]]\nname = \"b\"\n"
            + "\n[[example]]\nname = \"ex\"\n"
        )
        self.write("small/Cargo.toml", rich_crate)
        dev_pkg = '\n[[package]]\nname = "proptest"\nversion = "1.5.0"\nsource = "registry"\n'
        self.write("Cargo.lock", LOCK + dev_pkg)
        self.answer = OWN

        clean_env = {k: v for k, v in os.environ.items() if k != "BIJECTION_VERUS_KEEP_DEV_DEPS"}
        with patch.dict(os.environ, clean_env, clear=True):
            place = self.enter()
            self.assertEqual(self.resolutions, 1)
            copied_manifest = (place / "small/Cargo.toml").read_text()
            parsed = tomllib.loads(copied_manifest)
            self.assertNotIn("dev-dependencies", parsed)
            self.assertNotIn("target", parsed)
            self.assertNotIn("test", parsed)
            self.assertNotIn("bench", parsed)
            self.assertNotIn("example", parsed)
            self.assertIn("vstd", parsed["dependencies"])
            self.assertIn("syn", parsed["dependencies"])
            self.assertEqual((self.root / "small/Cargo.toml").read_text(), rich_crate)
            self.enter()
            self.assertEqual(self.resolutions, 1)

        self.answer = OWN + dev_pkg
        with patch.dict(os.environ, {**clean_env, "BIJECTION_VERUS_KEEP_DEV_DEPS": "1"}, clear=True):
            place = self.enter()
            self.assertEqual(self.resolutions, 2)
            parsed = tomllib.loads((place / "small/Cargo.toml").read_text())
            self.assertEqual(parsed["dev-dependencies"], {"proptest": "1"})
            self.assertEqual(parsed["target"]["cfg(unix)"]["dev-dependencies"], {"nix": "0.29"})
            self.assertEqual(parsed["test"], [{"name": "it"}])
            self.assertEqual(parsed["bench"], [{"name": "b"}])
            self.assertEqual(parsed["example"], [{"name": "ex"}])

        self.answer = OWN
        with patch.dict(os.environ, clean_env, clear=True):
            place = self.enter()
            self.assertEqual(self.resolutions, 3)
            self.assertNotIn("dev-dependencies", tomllib.loads((place / "small/Cargo.toml").read_text()))

    def test_strip_dev_sections_smoke_all_repo_manifests(self):
        repo_root = next(
            p for p in Path(__file__).resolve().parents
            if (p / "Cargo.toml").is_file() and (p / ".git").exists()
        )
        manifests = [
            repo_root / rel
            for rel in copy.listed(repo_root)
            if rel.rpartition("/")[2] == "Cargo.toml" and (repo_root / rel).is_file()
        ]
        self.assertGreater(len(manifests), 0)
        stripped_any = False
        for path in manifests:
            raw = path.read_text()
            orig = tomllib.loads(raw)
            stripped = copy.strip_dev_sections(raw)
            parsed = tomllib.loads(stripped)
            if stripped != raw:
                stripped_any = True
            self.assertNotIn("dev-dependencies", parsed, str(path))
            self.assertNotIn("test", parsed, str(path))
            self.assertNotIn("bench", parsed, str(path))
            self.assertNotIn("example", parsed, str(path))
            for cfg, tbl in orig.get("target", {}).items():
                expected = {k: v for k, v in tbl.items() if k != "dev-dependencies"}
                self.assertEqual(parsed.get("target", {}).get(cfg, {}), expected, f"{path} target.{cfg}")
            for key in ("package", "lib", "bin", "dependencies", "build-dependencies",
                        "workspace", "patch", "lints", "profile"):
                self.assertEqual(parsed.get(key), orig.get(key), f"{path} [{key}]")
            dev_deps = set(orig.get("dev-dependencies", ()))
            for tbl in orig.get("target", {}).values():
                if isinstance(tbl, dict):
                    dev_deps.update(tbl.get("dev-dependencies", ()))
            kept_deps = set(parsed.get("dependencies", ())) | set(parsed.get("build-dependencies", ()))
            for tbl in parsed.get("target", {}).values():
                if isinstance(tbl, dict):
                    kept_deps.update(tbl.get("dependencies", ()))
                    kept_deps.update(tbl.get("build-dependencies", ()))
            removed = dev_deps - kept_deps
            if "features" in orig:
                expected_features = {
                    fname: [item for item in items if item.removeprefix("dep:").split("/", 1)[0].removesuffix("?") not in removed]
                    for fname, items in orig["features"].items()
                }
                self.assertEqual(parsed.get("features"), expected_features, f"{path} [features]")
            else:
                self.assertNotIn("features", parsed, f"{path} [features]")
        self.assertTrue(stripped_any)


if __name__ == "__main__":
    unittest.main()
