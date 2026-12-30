"""Fault injection for in_place.py. It starts no Cargo and no Verus."""

from contextlib import nullcontext
import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import in_place  # noqa: E402

CRATE = "rust/crates/small"
FILE = f"{CRATE}/src/rule.rs"
SOURCE = """
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (n < 8)))]
pub fn small(n: u8) -> bool {
    n < 8
}

pub fn other() {}
"""


def report(*names, success=True):
    functions = [{"function": name, "mode:": "exec", "success": True} for name in names]
    return in_place.json.dumps({
        "times-ms": {"smt": {"smt-run-module-times": [{"function-breakdown": functions}]}},
        "verification-results": {"success": success, "errors": 0 if success else 1},
    }, indent=2) + "\n"


class InPlace(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        self.kept = self.root / "verified.json"
        subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.org",
                        "commit", "--allow-empty", "-qm", "fixture"], cwd=self.root, check=True)
        (self.root / CRATE / "src").mkdir(parents=True)
        (self.root / "rust-toolchain.toml").write_text(f'[toolchain]\nchannel = "{in_place.RUST}"\n')
        (self.root / CRATE / "Cargo.toml").write_text(
            '[package]\nname = "rtdb-small"\n[package.metadata.verus]\nverify = true\n')
        (self.root / FILE).write_text(SOURCE)
        (self.root / CRATE / "src/lib.rs").write_text(f"{in_place.HYGIENE}\n{in_place.in_place_gates.MODULE}\nmod rule;\n")
        self.entry = {"required": {"rtdb_small::rule::small": FILE}, "controls": {
            "wider": {"function": "rtdb_small::rule::small", "file": FILE, "find": "n < 8\n", "replace": "n < 9\n"}}}

    def prove(self, output, status=0):
        with patch.object(in_place, "execute", return_value=(status, output)):
            in_place.verify(self.root, CRATE, self.entry, self.entry["required"])

    def test_a_named_function_that_the_run_verified_passes(self):
        self.prove("Compiling\n" + report("rtdb_small::rule::small"))

    def test_a_contract_that_verus_skips_fails_the_run(self):
        # Marked `verifier::external`, `small` keeps its contract. Verus exits with 0 and names only the others.
        with self.assertRaisesRegex(SystemExit, "rtdb_small::rule::small"):
            self.prove(report("rtdb_small::rule::other"))

    def stamp(self, version="v1", **options):
        with patch.object(in_place, "require_one_commit", return_value=version), \
                patch.object(in_place.verus_workspace, "workspace", return_value=nullcontext(self.root)), \
                patch.object(in_place, "execute", return_value=(0, report(*self.entry["required"]))) as run:
            self.assertEqual(in_place.prove(self.root, CRATE, self.entry, path=self.kept, **options), 0)
            return run

    def test_a_pass_is_recorded_and_counts_while_the_crate_keeps_its_interface(self):
        self.stamp()
        self.assertEqual(in_place.json.loads(self.kept.read_text())["schema"], 2)
        self.assertEqual(in_place.recorded(self.root, self.kept), {CRATE: (frozenset({(FILE, 3)}), 0)})
        (self.root / CRATE / "src/lib.rs").write_text("mod rule;\n")
        self.assertEqual(in_place.recorded(self.root, self.kept), {CRATE: (frozenset(), 1)})

    def test_a_crate_that_changed_during_its_run_gets_no_record(self):
        before = in_place.Snapshot(self.root, CRATE)
        (self.root / FILE).write_text(SOURCE + "\npub fn third() {}\n")
        with self.assertRaisesRegex(SystemExit, "changed"):
            in_place.record(self.root, CRATE, before, "v1", {}, {}, self.kept)
        self.assertFalse(self.kept.exists())

    def test_only_dirty_modules_are_proved_and_merged(self):
        lib = f"{CRATE}/src/lib.rs"
        path = self.root / lib
        path.write_text(path.read_text() + "pub fn top() -> bool { true }\n")
        self.entry["required"]["rtdb_small::top"] = lib
        self.stamp()
        self.stamp().assert_not_called()
        path.write_text(path.read_text().replace("{ true }", "{ false }"))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], ({(FILE, 3)}, 1))
        self.assertEqual(self.stamp().call_args.args[-1], "--verify-root")
        (self.root / FILE).write_text(SOURCE.replace("n < 8\n", "n < 7\n"))
        self.assertEqual(self.stamp().call_args.args[-2:], ("--verify-only-module", "rule"))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], ({(FILE, 3), (lib, 4)}, 0))
        self.assertEqual(self.stamp(full=True).call_count, 1)
        self.assertEqual(self.stamp(version="v2").call_count, 1)

    def test_plan_neither_starts_verus_nor_writes(self):
        with patch.object(in_place, "require_one_commit") as version, \
                patch.object(in_place.verus_workspace, "workspace") as workspace:
            in_place.prove(self.root, CRATE, self.entry, path=self.kept, plan=True)
            version.assert_not_called()
            workspace.assert_not_called()
        self.assertFalse(self.kept.exists())

    def test_control_survives_another_files_body_edit(self):
        lib = self.root / CRATE / "src/lib.rs"
        lib.write_text(lib.read_text() + "fn top() -> bool { true }\n")
        with patch.object(in_place, "control", return_value=True) as check:
            self.stamp(controls=["wider"])
            lib.write_text(lib.read_text().replace("{ true }", "{ false }"))
            self.stamp(full=True)
            self.stamp(controls=["wider"])
            self.assertEqual(check.call_count, 1)
            (self.root / FILE).write_text(SOURCE.replace("other() {}", "other() { return; }"))
            self.stamp(controls=["wider"])
            self.assertEqual(check.call_count, 2)
            self.entry["controls"]["wider"]["replace"] = "n < 10\n"
            self.stamp(controls=["wider"])
            self.assertEqual(check.call_count, 3)

    def test_only_live_tokens_and_visible_files_contribute(self):
        before = in_place.crate_source_digest(self.root, CRATE)
        for rel in ("tests/a.rs", "benches/b.rs", "examples/c.rs", "README.md", "src/data.json"):
            file = self.root / CRATE / rel
            file.parent.mkdir(exist_ok=True)
            file.write_text("ignored")
        (self.root / FILE).write_text(SOURCE + """
/* a /* b */ c */
#[cfg(test)] #[allow(unused)] mod tests { fn example() {} }
#[cfg(test)] use other::example;
""")
        self.assertEqual(in_place.crate_source_digest(self.root, CRATE), before)
        build = self.root / CRATE / "build.rs"
        build.write_bytes(b"// raw\r\n")
        self.assertEqual(in_place.body_digest(build), hashlib.sha256(b"// raw\n").hexdigest())
        self.assertNotEqual(in_place.crate_source_digest(self.root, CRATE), before)

    def test_transitive_inherited_path_dependency_exports_only_its_interface(self):
        (self.root / "Cargo.toml").write_text('[workspace.dependencies]\na = { path = "a" }\n')
        with (self.root / CRATE / "Cargo.toml").open("a") as out:
            out.write("[dependencies]\na.workspace = true\n")
        for dep in ("a", "b"):
            (self.root / dep / "src").mkdir(parents=True)
        (self.root / "a/Cargo.toml").write_text('[dependencies]\nb = { path = "../b" }\n')
        (self.root / "b/Cargo.toml").write_text('[package]\nname = "b"\n')
        file = self.root / "b/src/lib.rs"
        file.write_text("pub fn f() { x() }")
        before = in_place.crate_interface_digest(self.root, CRATE)
        file.write_text("pub fn f() { y() }")
        self.assertEqual(in_place.crate_interface_digest(self.root, CRATE), before)
        file.write_text("pub const fn f() { y() }")
        self.assertNotEqual(in_place.crate_interface_digest(self.root, CRATE), before)

    def test_v2_digest_bytes_for_a_root_module(self):
        def digest(text):
            return hashlib.sha256(text.encode()).hexdigest()

        (self.root / FILE).unlink()
        lib = f"{CRATE}/src/lib.rs"
        cargo = f"{CRATE}/Cargo.toml"
        (self.root / lib).write_text("fn f() { 1 } // ignored\n")
        raw = digest((self.root / cargo).read_text())
        signature = digest("\x1f".join(["fn", "f", "(", ")", "{", "}"]))
        body = digest("\x1f".join(["fn", "f", "(", ")", "{", "1", "}"]))
        interface = digest(f'[2,[["{cargo}","{raw}"],["{lib}","{signature}"]],[],[]]')
        module = digest(f'[2,"",[["{lib}","{body}"]]]')
        current = in_place.Snapshot(self.root, CRATE)
        self.assertEqual(current.interface, interface)
        self.assertEqual(current.modules, {"": module})
        self.assertEqual(current.source, digest(f'[2,"{interface}",[["","{module}"]]]'))

    def test_literals_lifetimes_and_punctuation_are_canonical(self):
        literals = [r'br#"/*"#', 'cr"//"', r'b"\""', r"b'\n'", "'é'", "'life", "1_u8", "=", ">"]
        self.assertEqual(in_place.rust_tokens(" ".join(literals)), literals)

    def test_exec_body_alone_is_elided(self):
        for prefix in ("const", "open spec", "broadcast proof", "tracked", "#[inline]", "#[opaque]",
                       "#[verus_spec(closed)]", "#[verifier::proof]"):
            tokens = in_place.live_tokens(prefix + " pub(crate) fn f() { fn g() { x() } }")
            self.assertEqual(in_place.interface_tokens(tokens), tokens)
        macro = "macro_rules! m { () => { fn f() { x() } } }"
        head = macro + " pub(crate) exec fn f<T>(x: T) where T: Copy requires p(x) ensures q(x) "
        self.assertEqual(in_place.interface_tokens(in_place.live_tokens(head + "{ if x { y() } }")),
                         in_place.live_tokens(head + "{}"))
        head = "fn f() -> A<{ N + 1 }> ensures { valid() }, "
        self.assertEqual(in_place.interface_tokens(in_place.live_tokens(head + "{ value() }")),
                         in_place.live_tokens(head + "{}"))

    def test_z3_cache_respects_explicit_configuration(self):
        tools = {"verus-z3-cache": "/cache", "z3": "/solver"}
        with patch.object(in_place.shutil, "which", side_effect=tools.get), \
                patch.dict(in_place.os.environ, {}, clear=True):
            self.assertEqual(in_place.verus_env(), {"VERUS_Z3_PATH": "/cache", "VERUS_REAL_Z3_PATH": "/solver"})
            in_place.os.environ["BIJECTION_Z3_CACHE_DISABLE"] = "1"
            self.assertNotIn("VERUS_Z3_PATH", in_place.verus_env())
            in_place.os.environ.clear()
            in_place.os.environ["VERUS_Z3_PATH"] = "/custom"
            self.assertEqual(in_place.verus_env(), {"VERUS_Z3_PATH": "/custom"})

    def test_solver_defaults_follow_cache_and_cpu_count(self):
        solver = in_place.Solver()
        with patch.object(in_place.os, "cpu_count", return_value=32):
            self.assertEqual(solver.flags({"VERUS_Z3_PATH": "/bin/verus-z3-cache"}),
                             ["-V", "spinoff-all", "--num-threads", "8"])
            self.assertEqual(solver.flags({"VERUS_Z3_PATH": "/bin/z3"}), ["--num-threads", "8"])
        with patch.object(in_place.os, "cpu_count", return_value=None):
            self.assertEqual(solver.flags({}), ["--num-threads", "4"])

    def test_solver_environment_and_invalid_values(self):
        solver = in_place.Solver()
        env = {"BIJECTION_VERUS_THREADS": "12", "BIJECTION_VERUS_SPINOFF_ALL": "1"}
        self.assertEqual(solver.flags(env), ["-V", "spinoff-all", "--num-threads", "12"])
        env.update(VERUS_Z3_PATH="verus-z3-cache", BIJECTION_VERUS_SPINOFF_ALL="0")
        self.assertEqual(solver.flags(env), ["--num-threads", "12"])
        for value in ("0", "-1", "many"):
            with self.assertRaisesRegex(SystemExit, "BIJECTION_VERUS_THREADS"):
                solver.flags(dict(env, BIJECTION_VERUS_THREADS=value))
        with self.assertRaisesRegex(SystemExit, "BIJECTION_VERUS_SPINOFF_ALL"):
            solver.flags(dict(env, BIJECTION_VERUS_SPINOFF_ALL="2"))

    def test_cli_overrides_solver_environment(self):
        registry = self.root / "registry.json"
        registry.write_text(in_place.json.dumps({"crates": {CRATE: self.entry}}))
        for switch, setting, expected in (("--spinoff-all", "0", ["-V", "spinoff-all"]),
                                          ("--no-spinoff-all", "1", [])):
            argv = ["in_place.py", CRATE, "--verify", switch, "--num-threads", "3"]
            with patch.object(sys, "argv", argv), patch.object(in_place, "REGISTRY", registry), \
                    patch.object(in_place, "problems", return_value=[]), patch.object(in_place, "prove") as prove:
                in_place.main()
                solver = prove.call_args.kwargs["solver"]
                env = {"BIJECTION_VERUS_THREADS": "7", "BIJECTION_VERUS_SPINOFF_ALL": setting}
                self.assertEqual(solver.flags(env), [*expected, "--num-threads", "3"])

    def test_focus_reuses_dependencies_and_wrapper(self):
        env = {"RUSTC_WRAPPER": "sccache", "BIJECTION_VERUS_TARGET_DIR": "target/shared",
               "BIJECTION_VERUS_THREADS": "2"}
        tools = {"verus-z3-cache": "/bin/verus-z3-cache", "z3": "/bin/z3"}
        with patch.object(in_place, "ROOT", self.root), patch.dict(in_place.os.environ, env, clear=True), \
                patch.object(in_place.shutil, "which", side_effect=tools.get), patch.object(subprocess, "run") as run:
            in_place.execute(self.root, CRATE, self.entry, *in_place.focus("rule"))
            clean, focus = run.call_args_list
            self.assertEqual(clean.args[0][2:], ["clean", "--locked", "--package", "rtdb-small",
                                                "--target-dir", "target/shared/verus-partial"])
            args = focus.args[0]
            self.assertEqual(args[args.index("--target-dir"):],
                             ["--target-dir", "target/shared", "--", "-V", "spinoff-all", "--num-threads", "2",
                              "--verify-only-module", "rule"])
            for call in (clean, focus):
                self.assertEqual(call.kwargs["env"]["RUSTC_WRAPPER"], "sccache")
                self.assertNotIn("CARGO_TARGET_DIR", call.kwargs["env"])

    def test_default_targets_survive_workspace_refresh_and_datum_cleanup(self):
        with patch.object(in_place, "ROOT", self.root), patch.dict(in_place.os.environ, {}, clear=True):
            self.assertEqual(in_place.target_dir(self.root / in_place.verus_workspace.PLACE, CRATE), "target")
            for tree in (self.root / "first", self.root / "second"):
                target = in_place.target_dir(tree, str(in_place.datum_sources.CRATE))
                self.assertFalse(Path(target).is_absolute())
                self.assertEqual((tree / target).resolve(), (self.root / "target/verus-datum").resolve())

    def test_a_name_of_two_functions_records_neither(self):
        (self.root / FILE).write_text("""
pub struct Pair(u8);
impl From<u8> for Pair { #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures true))] fn from(n: u8) -> Self { Pair(n) } }
impl From<u16> for Pair { fn from(n: u16) -> Self { Pair(n as u8) } }
""")
        self.assertEqual(in_place.places(self.root, CRATE, {"required": {"rtdb_small::rule::Pair::from": FILE}}), {})

    def test_a_contract_behind_the_feature_is_hidden_from_areas(self):
        (self.root / FILE).write_text(SOURCE.replace("verus_keep_ghost,", 'all(verus_keep_ghost, feature = "verus"),', 1))
        subprocess.run(["git", "add", "-A"], cwd=self.root, check=True)
        self.assertEqual(in_place.hidden_from_areas(self.root), {(FILE, 3)})
        (self.root / FILE).write_text(SOURCE.replace("verus_keep_ghost,", 'all(verus_keep_ghost, not(feature = "verus")),', 1))
        self.assertEqual(in_place.hidden_from_areas(self.root), frozenset())

    def test_a_run_without_a_report_fails(self):
        with self.assertRaisesRegex(SystemExit, "no report"):
            self.prove("Finished\n")

    def test_a_refused_crate_fails_though_the_function_is_named(self):
        with self.assertRaisesRegex(SystemExit, "refused"):
            self.prove(report("rtdb_small::rule::small", success=False), status=1)

    def test_the_source_check_accepts_the_fixture(self):
        self.assertEqual(in_place.problems(self.root, CRATE, self.entry), [])

    def test_a_missing_function_and_another_rust_release_are_found(self):
        self.entry["required"]["rtdb_small::rule::gone"] = FILE
        (self.root / "rust-toolchain.toml").write_text('[toolchain]\nchannel = "1.0.0"\n')
        found = "\n".join(in_place.problems(self.root, CRATE, self.entry))
        self.assertIn("rtdb_small::rule::gone is not in", found)
        self.assertIn("Rust 1.0.0", found)

    def test_a_crate_that_cannot_compile_its_loops_is_found(self):
        (self.root / CRATE / "src/lib.rs").write_text("mod rule;\n")
        self.assertIn("lacks", "\n".join(in_place.problems(self.root, CRATE, self.entry)))

    def test_verus_and_vstd_must_be_of_one_commit(self):
        version = "Verus\n  Version: 0.2026.11.20.%s\n  Profile: release\n"
        self.assertIsNone(in_place.other_commit(version % in_place.verus_workspace.REVISION[:7]))
        self.assertIn("1111111", in_place.other_commit(version % "1111111"))
        self.assertIn("unknown", in_place.other_commit("Verus\n"))

    def test_a_lock_file_of_the_product_that_names_verus_is_found(self):
        (self.root / "Cargo.lock").write_text('[[package]]\nname = "vstd"\n')
        self.assertRegex("\n".join(in_place.problems(self.root, CRATE, self.entry)), "Cargo.lock:2: names Verus")

    def test_a_file_without_a_control_is_found_unless_an_area_has_one(self):
        self.entry["controls"] = {}
        self.assertEqual(in_place.problems(self.root, CRATE, self.entry), [f"{FILE} has no control, here or in an area"])
        area = self.root / "verification/verus/rule/area.json"
        area.parent.mkdir(parents=True)
        area.write_text(in_place.json.dumps({"controls": {"wider": {"expect": [{"file": FILE, "function": "small"}]}}}))
        self.assertEqual(in_place.problems(self.root, CRATE, self.entry), [])

    def failure(self, category, line):
        return (f"error: {category}\n  --> {FILE}:{line}:5\n   |\n{line} |     n < 9\n   |     ^^^^^ at the end of the function body\n\n"
                + report(success=False))

    def test_only_a_broken_postcondition_of_the_named_function_counts(self):
        name = "rtdb_small::rule::small"
        self.assertTrue(in_place.judged(self.failure("postcondition not satisfied", 4), self.root, name, FILE))
        self.assertFalse(in_place.judged(self.failure("precondition not satisfied", 4), self.root, name, FILE))
        self.assertFalse(in_place.judged(self.failure("postcondition not satisfied", 7), self.root, name, FILE))


if __name__ == "__main__":
    unittest.main()
