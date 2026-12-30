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
        self.assertEqual(in_place.json.loads(self.kept.read_text())["schema"], in_place.SCHEMA)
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
        self.assertEqual(self.stamp().call_args.args[-4:], ("--verify-only-module", "rule", "--verify-function", "small"))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], ({(FILE, 3), (lib, 4)}, 0))
        self.assertEqual(self.stamp(full=True).call_count, 1)
        self.assertEqual(self.stamp(version="v2").call_count, 1)

    def test_v5_ignored_attributes_and_derive_paths(self):
        source = """#![allow(unused)] #[warn(unused)] #[deny(x)] #[forbid(y)] #[expect(z)]
            #[doc = "text ]"] #[inline(always)] #[cold] #[must_use] #[deprecated(note = "x")]
            #[track_caller] #[non_exhaustive] #[derive(Debug, Display, ::serde::Serialize, serde::Deserialize,)]
            struct S;"""
        self.assertEqual(in_place.live_tokens(source), ["struct", "S", ";"])
        for attr in ("verifier::inline", "verus_spec(ensures true)", "cfg(feature)", "cfg_attr(x, inline)",
                     "repr(C)", "macro_export", 'path = "x.rs"', "doc::other", "derive()", "derive(Debug::Other)"):
            tokens = in_place.rust_tokens(f"#[{attr}]")
            self.assertEqual(in_place.strip_ignored_rust_attrs(tokens), tokens)
        for trait in ("Clone", "Copy", "PartialEq", "Eq", "Hash", "PartialOrd", "Ord", "Default", "Custom"):
            tokens = in_place.rust_tokens(f"#[derive(Debug, {trait}, Serialize)]")
            self.assertEqual(in_place.strip_ignored_rust_attrs(tokens), tokens)

    def test_v5_only_sorts_contiguous_private_imports(self):
        for prefix in ("pub", "pub(crate)", "pub(in crate::m)", "broadcast", "#[cfg(x)]", "#[allow(unused)]"):
            source = f"use z; use b; {prefix} use y; use d::{{q, p}}; use a as x;"
            expected = f"use b; use z; {prefix} use y; use a as x; use d::{{q, p}};"
            self.assertEqual(in_place.normalize_private_uses(in_place.rust_tokens(source)),
                             in_place.rust_tokens(expected))
        source = "fn f() { use z; use a; } mod m { use y; use b; } macro_rules! m { () => { #[cold] fn g() {} } }"
        self.assertEqual(in_place.live_tokens(source), in_place.rust_tokens(source))
        self.assertEqual(in_place.live_tokens("use z; #[allow(unused)] use a;"), in_place.rust_tokens("use z; use a;"))

    def test_v5_normalization_reaches_all_digest_inputs(self):
        file = self.root / FILE
        file.write_text("use a; use z; fn f() { let x = 1; } closed spec fn g() { 1 }")
        before = in_place.Snapshot(self.root, CRATE)
        digests = in_place.file_digests(file)
        file.write_text("#![warn(unused)] use z; use a; #[inline] fn f() { #[allow(unused)] let x = 1; } "
                        "#[doc(hidden)] closed spec fn g() { 1 }")
        after = in_place.Snapshot(self.root, CRATE)
        self.assertEqual(in_place.file_digests(file), digests)
        self.assertEqual(after.source, before.source)
        self.assertEqual(after.proof_interface, before.proof_interface)
        self.assertEqual(after.indexes, before.indexes)

    def test_v5_digest_bytes_and_item_boundaries(self):
        def digest(text):
            return hashlib.sha256(text.encode()).hexdigest()

        head = "macro_rules! m { () => { fn hidden() {} } } trait T { fn defaulted() { 1 } } "
        source = head + "verus! { exec fn f(){1} impl<A> Box<A> { proof fn g() ensures { true }, {assert(true);} } }"
        (self.root / FILE).write_text(source)
        bodies, kinds, ambiguous = in_place.module_fn_bodies(self.root, CRATE, "rule")
        self.assertFalse(ambiguous)
        self.assertEqual(kinds, {FILE + "::f": "exec", FILE + "::Box::g": "proof"})
        self.assertEqual(bodies, {
            FILE + "::f": digest('[5,"exec",["{","1","}"]]'),
            FILE + "::Box::g": digest('[5,"proof",["{","assert","(","true",")",";","}"]]')})
        stripped = source.replace("{1}", "{}").replace("{assert(true);}", "{}")
        inner = digest("\x1f".join(in_place.live_tokens(stripped)))
        self.assertEqual(in_place.module_interface_digest(self.root, CRATE, "rule"),
                         digest(f'[5,"rule",[["{FILE}","{inner}"]]]'))

    def test_only_changed_function_needs_evidence_and_sibling_lines_move(self):
        source = self.add_other()
        self.stamp()
        before = self.kept.read_bytes()
        (self.root / FILE).write_text(source.replace("n < 8\n", "\nn < 7\n"))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], ({(FILE, 8)}, 1))
        with patch("builtins.print") as output:
            self.stamp(plan=True).assert_not_called()
            output.assert_called_once_with(f"{CRATE}: rule: dirty functions: small")
        self.assertEqual(self.kept.read_bytes(), before)
        with patch.object(in_place, "require_one_commit", return_value="v1"), \
                patch.object(in_place.verus_workspace, "workspace", return_value=nullcontext(self.root)), \
                patch.object(in_place, "execute", side_effect=[(0, report("rtdb_small::rule::other")),
                                                             (0, report("rtdb_small::rule::small"))]) as run:
            with self.assertRaisesRegex(SystemExit, "small"):
                in_place.prove(self.root, CRATE, self.entry, path=self.kept)
            self.assertEqual(self.kept.read_bytes(), before)
            in_place.prove(self.root, CRATE, self.entry, path=self.kept)
            self.assertEqual(run.call_args.args[-4:], ("--verify-only-module", "rule", "--verify-function", "small"))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], ({(FILE, 3), (FILE, 8)}, 0))
        self.stamp().assert_not_called()

    def test_root_proof_method_only_and_manifest_guard(self):
        lib = f"{CRATE}/src/lib.rs"
        source = "verus! { struct S {}\nimpl S { proof fn lemma() { assert(true); } }\nexec fn top() {} }"
        (self.root / lib).write_text(source)
        self.entry["required"] = {"rtdb_small::S::lemma": lib, "rtdb_small::top": lib}
        self.stamp()
        old = in_place.crate_interface_digest(self.root, CRATE)
        (self.root / lib).write_text(source.replace("true", "1 == 1"))
        self.assertNotEqual(in_place.crate_interface_digest(self.root, CRATE), old)
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], ({(lib, 3)}, 1))
        self.assertEqual(self.stamp().call_args.args[-3:], ("--verify-root", "--verify-function", "lemma"))
        self.stamp().assert_not_called()
        (self.root / lib).write_text(source)
        (self.root / CRATE / "build.rs").write_text("fn main() {}")
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], (set(), 2))
        self.assertNotIn("--verify-function", self.stamp().call_args.args)

    def test_ambiguous_names_and_protected_bodies_disable_selection(self):
        for prefix in ("#[verifier::inline]", "const", "broadcast proof", "open spec", "closed spec", "spec", "#[opaque]"):
            source = SOURCE + prefix + " fn special() { 1 }"
            (self.root / FILE).write_text(source)
            old = in_place.module_interface_digest(self.root, CRATE, "rule")
            (self.root / FILE).write_text(source.replace("{ 1 }", "{ 2 }"))
            self.assertNotEqual(in_place.module_interface_digest(self.root, CRATE, "rule"), old)
        source = SOURCE + "struct X; impl X { fn other() {} }"
        (self.root / FILE).write_text(source)
        self.stamp()
        item = in_place.records(self.kept)[CRATE]["modules"]["rule"]
        self.assertFalse(item["fn_granular"])
        (self.root / FILE).write_text(source.replace("n < 8\n", "n < 7\n"))
        self.assertEqual(self.stamp().call_args.args[-2:], ("--verify-only-module", "rule"))

    def test_two_dirty_functions_are_proved_separately(self):
        source = self.add_other() + "fn third() {}\n"
        (self.root / FILE).write_text(source)
        self.stamp()
        (self.root / FILE).write_text(source.replace("n < 8\n", "n < 7\n").replace("{ true }", "{ false }"))
        run = self.stamp()
        self.assertEqual([call.args[-2:] for call in run.call_args_list],
                         [("--verify-function", "other"), ("--verify-function", "small")])
        self.stamp().assert_not_called()

    def test_legacy_modules_have_no_partial_evidence(self):
        source = self.add_other()
        self.stamp()
        document = in_place.json.loads(self.kept.read_text())
        document["schema"] = 3
        legacy = in_place.Snapshot(self.root, CRATE, schema=3)
        document["crates"][CRATE]["interface"] = legacy.interface
        module = document["crates"][CRATE]["modules"]["rule"]
        module["body"] = legacy.modules["rule"]
        del module["fn_bodies"], module["mod_interface"]
        self.kept.write_text(in_place.json.dumps(document))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE][1], 0)
        (self.root / FILE).write_text(source.replace("n < 8\n", "n < 7\n"))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], (set(), 2))
        self.assertNotIn("--verify-function", self.stamp().call_args.args)

    def test_plan_neither_starts_verus_nor_writes(self):
        with patch.object(in_place, "require_one_commit") as version, \
                patch.object(in_place.verus_workspace, "workspace") as workspace:
            in_place.prove(self.root, CRATE, self.entry, path=self.kept, plan=True)
            version.assert_not_called()
            workspace.assert_not_called()
        self.assertFalse(self.kept.exists())

    def test_control_survives_another_files_body_edit(self):
        self.entry["required"]["rtdb_small::rule::other"] = FILE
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
        (self.root / FILE).write_text(SOURCE + "pub fn use_dep() { f(); }\n")
        file = self.root / "b/src/lib.rs"
        file.write_text("pub fn f() { x() }")
        before = in_place.crate_interface_digest(self.root, CRATE)
        file.write_text("pub fn f() { y() }")
        self.assertEqual(in_place.crate_interface_digest(self.root, CRATE), before)
        file.write_text("pub const fn f() { y() }")
        self.assertNotEqual(in_place.crate_interface_digest(self.root, CRATE), before)

    def test_closed_spec_changes_only_the_defining_crate_interface(self):
        with (self.root / CRATE / "Cargo.toml").open("a") as out:
            out.write('[dependencies]\ndep = { path = "../../../dep" }\n')
        (self.root / "dep/src").mkdir(parents=True)
        (self.root / "dep/Cargo.toml").write_text('[package]\nname = "dep"\n')
        (self.root / FILE).write_text(SOURCE + "pub fn use_dep() { let _ = f(); }\n")
        file = self.root / "dep/src/lib.rs"
        head = "#[opaque] pub(crate) closed spec fn f() -> int recommends true "
        file.write_text(head + "{ if true { 1 } else { 2 } }")
        expected = hashlib.sha256("\x1f".join(in_place.live_tokens(head + "{}")).encode()).hexdigest()
        self.assertEqual(in_place.dep_interface_digest(file), expected)
        own = in_place.crate_interface_digest(self.root, "dep")
        client = in_place.crate_interface_digest(self.root, CRATE)
        file.write_text(head + "{ 3 }")
        self.assertNotEqual(in_place.crate_interface_digest(self.root, "dep"), own)
        self.assertEqual(in_place.crate_interface_digest(self.root, CRATE), client)
        file.write_text(head.replace("true", "false") + "{ 3 }")
        self.assertNotEqual(in_place.crate_interface_digest(self.root, CRATE), client)

    def test_dependency_keeps_other_specs_proofs_constants_and_macros(self):
        file = self.root / FILE
        for prefix in ("open spec", "spec", "proof", "const", "open closed spec", "#[verus_spec(closed)]"):
            file.write_text(prefix + " fn f() { x() }")
            self.assertEqual(in_place.dep_interface_digest(file), in_place.body_digest(file))
        file.write_text("macro_rules! m { () => { closed spec fn f() { x() } } }")
        self.assertEqual(in_place.dep_interface_digest(file), in_place.body_digest(file))

    def test_only_a_v2_document_uses_the_old_interface(self):
        self.stamp()
        document = in_place.json.loads(self.kept.read_text())
        legacy = in_place.Snapshot(self.root, CRATE, schema=2)
        document["crates"][CRATE]["interface"] = legacy.interface
        document["crates"][CRATE]["modules"]["rule"]["body"] = legacy.modules["rule"]
        self.kept.write_text(in_place.json.dumps(document))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], (set(), 1))
        document["schema"] = 2
        self.kept.write_text(in_place.json.dumps(document))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], ({(FILE, 3)}, 0))

    def test_v4_partial_evidence_uses_unnormalized_tokens(self):
        source = "use z; use a; " + self.add_other()
        (self.root / FILE).write_text(source)
        self.stamp()
        document = in_place.json.loads(self.kept.read_text())
        document["schema"] = 4
        legacy = in_place.Snapshot(self.root, CRATE, schema=4)
        run = document["crates"][CRATE]
        run.update(interface=legacy.interface, proof_interface=legacy.proof_interface)
        index = legacy.indexes["rule"]
        run["modules"]["rule"].update(body=legacy.modules["rule"], mod_interface=index.interface,
                                      fn_bodies=index.bodies)
        self.kept.write_text(in_place.json.dumps(document))
        (self.root / FILE).write_text(source.replace("n < 8\n", "n < 7\n"))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], ({(FILE, 7)}, 1))
        (self.root / FILE).write_text(source.replace("use z; use a;", "use a; use z;"))
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], (set(), 2))

    def test_digest_bytes_for_a_root_module(self):
        def digest(text):
            return hashlib.sha256(text.encode()).hexdigest()

        (self.root / FILE).unlink()
        lib = f"{CRATE}/src/lib.rs"
        cargo = f"{CRATE}/Cargo.toml"
        (self.root / lib).write_text("fn f() { 1 } // ignored\n")
        raw = digest((self.root / cargo).read_text())
        signature = digest("\x1f".join(["fn", "f", "(", ")", "{", "}"]))
        body = digest("\x1f".join(["fn", "f", "(", ")", "{", "1", "}"]))
        for schema, iface_tag, body_tag in ((2, 2, 2), (3, 3, 2), (4, 3, 2), (5, 5, 5)):
            interface = digest(f'[{iface_tag},[["{cargo}","{raw}"],["{lib}","{signature}"]],[],[]]')
            module = digest(f'[{body_tag},"",[["{lib}","{body}"]]]')
            current = in_place.Snapshot(self.root, CRATE, schema=schema)
            self.assertEqual(current.interface, interface)
            self.assertEqual(current.modules, {"": module})
            self.assertEqual(current.source, digest(f'[{body_tag},"{interface}",[["","{module}"]]]'))

    def test_literals_lifetimes_and_punctuation_are_canonical(self):
        literals = [r'br#"/*"#', 'cr"//"', r'b"\""', r"b'\n'", "'é'", "'life", "1_u8", "=", ">"]
        self.assertEqual(in_place.rust_tokens(" ".join(literals)), literals)

    def test_exec_body_alone_is_elided(self):
        for prefix in ("const", "open spec", "broadcast proof", "tracked", "#[verifier::inline]", "#[opaque]",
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
               "BIJECTION_VERUS_THREADS": "2", "BIJECTION_VERUS_ONLINE": "1"}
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

    def test_proof_methods_with_the_same_name_are_located_by_owner(self):
        (self.root / FILE).write_text("""verus! {
struct Branch {}
struct Point {}
impl Branch { proof fn read_back(self) {} }
impl Point { proof fn read_back(self) {} }
}
""")
        branch = "rtdb_small::rule::Branch::read_back"
        point = "rtdb_small::rule::Point::read_back"
        self.entry = {"required": {branch: FILE, point: FILE}}
        self.stamp()
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], ({(FILE, 4), (FILE, 5)}, 0))
        functions = in_place.records(self.kept)[CRATE]["functions"]
        self.assertEqual(functions[FILE], {"4": branch, "5": point})
        self.stamp().assert_not_called()

    def test_two_proofs_with_the_same_owner_and_name_have_no_location(self):
        (self.root / FILE).write_text("""verus! {
struct Branch {}
impl First for Branch { proof fn read_back(self) {} }
impl Second for Branch { proof fn read_back(self) {} }
}
""")
        entry = {"required": {"rtdb_small::rule::Branch::read_back": FILE}}
        current = in_place.Snapshot(self.root, CRATE)
        self.assertEqual(in_place.places(self.root, CRATE, entry, current), {})

    def test_storage_encoding_gates_record_only_shipped_functions_in_the_cargo_proof(self):
        with (self.root / CRATE / "Cargo.toml").open("a") as cargo:
            cargo.write('[features]\narrow = ["owned", "dep:arrow-array"]\nowned = []\nverus = ["value/verus"]\n')
        (self.root / FILE).write_text("""
#[cfg(feature = "owned")]
fn encode() {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
fn enter_persistent() {}
#[cfg(feature = "verus")]
fn ghost_only() {}
#[cfg(test)]
fn test_only() {}
""")
        entry = {"required": {f"rtdb_small::rule::{name}": FILE
                              for name in ("encode", "enter_persistent", "ghost_only", "test_only")}}
        self.assertEqual(in_place.places(self.root, CRATE, entry), {FILE: {"5": "rtdb_small::rule::enter_persistent"}})
        entry["features"] = ["arrow"]
        self.assertEqual(in_place.places(self.root, CRATE, entry), {FILE: {
            "3": "rtdb_small::rule::encode", "5": "rtdb_small::rule::enter_persistent"}})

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

    def test_control_scopes_root_module_and_ambiguous_methods(self):
        lib = f"{CRATE}/src/lib.rs"
        with patch.object(in_place, "execute", return_value=(1, self.failure("postcondition not satisfied", 4))) as run:
            def flags():
                in_place.control(self.root, CRATE, self.entry, "wider", solver=in_place.Solver())
                return run.call_args.args[run.call_args.args.index("5") + 1:]

            self.assertEqual(flags(), ("--verify-only-module", "rule", "--verify-function", "small"))
            (self.root / FILE).write_text(SOURCE + "struct X; impl X { fn small() {} }")
            self.assertEqual(flags(), ("--verify-only-module", "rule"))
            (self.root / lib).write_text(SOURCE)
            self.entry["required"] = {"rtdb_small::small": lib}
            self.entry["controls"]["wider"].update(file=lib, function="rtdb_small::small")
            self.assertEqual(flags(), ("--verify-root", "--verify-function", "small"))

    def test_unresolved_selector_retries_the_module(self):
        outputs = [(1, "unknown --verify-function"), (1, self.failure("postcondition not satisfied", 4))]
        with patch.object(in_place, "execute", side_effect=outputs) as run:
            self.assertTrue(in_place.control(self.root, CRATE, self.entry, "wider", solver=in_place.Solver()))
        self.assertEqual(run.call_args.args[-2:], ("--verify-only-module", "rule"))

    def test_batch_cli_is_opt_in(self):
        registry = self.root / "registry.json"
        registry.write_text(in_place.json.dumps({"crates": {CRATE: self.entry}}))
        for flags, size in (([], 1), (["--batch-controls"], 8), (["--batch-controls", "--batch-size", "3"], 3)):
            argv = ["in_place.py", CRATE, "--controls", *flags]
            with patch.object(sys, "argv", argv), patch.object(in_place, "REGISTRY", registry), \
                    patch.object(in_place, "problems", return_value=[]), patch.object(in_place, "prove") as prove:
                in_place.main()
                self.assertEqual(prove.call_args.kwargs["batch_size"], size)

    def test_malformed_and_duplicate_function_results_are_inconclusive(self):
        name = "rtdb_small::rule::small"
        document = in_place.json.loads(report(name, name, success=False))
        rows = document["times-ms"]["smt"]["smt-run-module-times"][0]["function-breakdown"]
        rows[0]["success"] = False
        self.assertEqual(in_place.failed_functions(in_place.json.dumps(document)), set())
        document["times-ms"] = None
        self.assertEqual(in_place.failed_functions(in_place.json.dumps(document)), set())

    def add_other(self):
        source = SOURCE.replace("other() {}", "other() -> bool { true }")
        (self.root / FILE).write_text(source)
        name = "rtdb_small::rule::other"
        self.entry["required"][name] = FILE
        self.entry["controls"]["flip"] = {"file": FILE, "function": name, "find": "true", "replace": "false"}
        return source

    def test_batch_retries_only_the_failure_missing_from_json(self):
        source = self.add_other()
        seen = []

        def execute(root, crate, entry, *flags, solver):
            seen.append(((root / FILE).read_text(), flags))
            if len(seen) == 1:
                document = in_place.json.loads(report(*entry["required"], success=False))
                rows = document["times-ms"]["smt"]["smt-run-module-times"][0]["function-breakdown"]
                rows[0]["success"] = False
                diagnostics = "".join(self.failure("postcondition not satisfied", line).split("{")[0]
                                      for line in (4, 7))
                return 1, diagnostics + in_place.json.dumps(document)
            return 1, self.failure("postcondition not satisfied", 7)

        with patch.object(in_place, "execute", side_effect=execute):
            passed = in_place.run_controls(self.root, CRATE, self.entry, ["wider", "flip"], in_place.Solver(), 8)
        self.assertEqual(passed, {"wider", "flip"})
        self.assertEqual(len(seen), 2)
        self.assertEqual(seen[0][1][-4:], ("--multiple-errors", "100", "--verify-only-module", "rule"))
        self.assertEqual(seen[1][1][-2:], ("--verify-function", "other"))
        self.assertEqual(seen[1][0], source.replace("true", "false"))
        self.assertEqual(seen[0][0], seen[1][0].replace("n < 8\n", "n < 9\n"))
        self.assertEqual((self.root / FILE).read_text(), source)

    def test_batch_restores_source_on_error_and_retries_missing_report(self):
        source = self.add_other()
        args = self.root, CRATE, self.entry, ["wider", "flip"], in_place.Solver(), 8
        with patch.object(in_place, "execute", side_effect=OSError), self.assertRaises(OSError):
            in_place.run_controls(*args)
        self.assertEqual((self.root / FILE).read_text(), source)
        with patch.object(in_place, "execute", return_value=(1, "compiler error")) as run:
            self.assertEqual(in_place.run_controls(*args), set())
            self.assertEqual(run.call_count, 3)

    def test_batch_limit_and_disjoint_functions_and_lines(self):
        self.add_other()
        self.entry["controls"]["again"] = dict(self.entry["controls"]["wider"], replace="false")
        targets = list(in_place.control_targets(self.root, CRATE, self.entry, ["wider", "again", "flip"]))
        self.assertEqual([len(g) for g in in_place.control_batches(targets, 2)], [2, 1])
        self.assertEqual([len(g) for g in in_place.control_batches(targets, 1)], [1, 1, 1])
        (self.root / FILE).write_text("fn small() { a(); } fn other() { b(); }")
        self.entry["controls"]["wider"]["find"] = "a();"
        self.entry["controls"]["flip"]["find"] = "b();"
        targets = in_place.control_targets(self.root, CRATE, self.entry, ["wider", "flip"])
        self.assertEqual([len(g) for g in in_place.control_batches(targets, 8)], [1, 1])

    def test_only_a_broken_postcondition_of_the_named_function_counts(self):
        name = "rtdb_small::rule::small"
        self.assertTrue(in_place.judged(self.failure("postcondition not satisfied", 4), self.root, name, FILE))
        self.assertFalse(in_place.judged(self.failure("precondition not satisfied", 4), self.root, name, FILE))
        self.assertFalse(in_place.judged(self.failure("postcondition not satisfied", 7), self.root, name, FILE))

    def test_offline_cargo_detection_and_single_online_fallback(self):
        cargo_home = self.root / "cargo-home"
        self.assertFalse(in_place.verus_workspace.offline_enabled({"CARGO_HOME": str(cargo_home)}))
        (cargo_home / "registry/cache").mkdir(parents=True)
        (cargo_home / "git/checkouts/verus-abc123" / in_place.verus_workspace.REVISION[:7]).mkdir(parents=True)
        env = {"CARGO_HOME": str(cargo_home), "BIJECTION_Z3_CACHE_DISABLE": "1"}
        self.assertTrue(in_place.verus_workspace.offline_enabled(env))
        self.assertFalse(in_place.verus_workspace.offline_enabled(dict(env, BIJECTION_VERUS_ONLINE="1")))

        calls = []

        def fake_run(cmd, **kwargs):
            calls.append(list(cmd))
            if "clean" in cmd:
                return subprocess.CompletedProcess(cmd, 0, "", "")
            if "--offline" in cmd:
                return subprocess.CompletedProcess(cmd, 101, "error: no matching package named `foo` found\n", "")
            return subprocess.CompletedProcess(cmd, 0, "ok\n", "")

        with patch.dict(in_place.os.environ, env, clear=True), patch.object(subprocess, "run", side_effect=fake_run):
            status, out = in_place.execute(self.root, CRATE, self.entry, "--verify-root")
        self.assertEqual((status, out), (0, "ok\n"))
        self.assertEqual(len(calls), 3)
        self.assertIn("--offline", calls[0])
        self.assertIn("--offline", calls[1])
        self.assertNotIn("--offline", calls[2])

        # run_cargo also falls back online once on CalledProcessError cache miss.
        meta_calls = []

        def fake_meta(cmd, **kwargs):
            meta_calls.append(list(cmd))
            if "--offline" in cmd:
                raise subprocess.CalledProcessError(101, cmd, "", "cannot update index because --offline")
            return subprocess.CompletedProcess(cmd, 0, "{}", "")

        with patch.dict(in_place.os.environ, env, clear=True), \
                patch.object(in_place.verus_workspace.subprocess, "run", side_effect=fake_meta):
            res = in_place.verus_workspace.run_cargo(["cargo", "metadata"], cwd=self.root, check=True)
        self.assertEqual(res.returncode, 0)
        self.assertEqual(len(meta_calls), 2)
        self.assertIn("--offline", meta_calls[0])
        self.assertNotIn("--offline", meta_calls[1])

    def test_verus_workspace_cow_reflink_and_sync_state(self):
        (self.root / ".gitignore").write_text("target/\n")
        (self.root / "Cargo.lock").write_text("")
        (self.root / "Cargo.toml").write_text("[workspace]\n")
        place = self.root / "target/verus-workspace"
        place.mkdir(parents=True)
        (place / "target").mkdir()
        (place / "target/keep").write_text("warm")
        in_place.verus_workspace.fill(self.root, place)
        state_path = place / in_place.verus_workspace.SYNC_STATE
        self.assertTrue(state_path.is_file())
        self.assertEqual((place / "target/keep").read_text(), "warm")
        kept_mtime = (place / FILE).stat().st_mtime_ns
        with patch.object(in_place.verus_workspace, "copy_file_cow") as copier:
            in_place.verus_workspace.fill(self.root, place)
            copier.assert_not_called()
        self.assertEqual((place / FILE).stat().st_mtime_ns, kept_mtime)
        # Tampering with target forces re-sync.
        (place / FILE).write_text("tampered")
        in_place.verus_workspace.fill(self.root, place)
        self.assertEqual((place / FILE).read_text(), SOURCE)
        self.assertEqual((place / "target/keep").read_text(), "warm")

    def test_v6_referenced_symbol_interface_digest(self):
        with (self.root / CRATE / "Cargo.toml").open("a") as out:
            out.write('[dependencies]\ndep = { path = "../../../dep" }\n')
        (self.root / "dep/src").mkdir(parents=True)
        (self.root / "dep/Cargo.toml").write_text('[package]\nname = "dep"\n')
        (self.root / FILE).write_text(
            SOURCE + "pub fn caller() { let _ = used_fn(1); let _ = used_spec(1); let _ = VariantA; }\n"
        )
        dep_file = self.root / "dep/src/lib.rs"
        base_dep = """
pub fn used_fn(x: u8) -> u8 { x + 1 }
pub fn unused_fn(x: u8) -> u8 { x + 2 }
pub struct UnusedStruct { pub a: u8 }
pub const UNUSED_CONST: u32 = 1;
pub enum UsedEnum { VariantA, VariantB }
verus! {
    pub open spec fn used_spec(x: int) -> int { transitive_helper(x) }
    pub open spec fn transitive_helper(x: int) -> int { x + 10 }
    pub open spec fn unused_spec(x: int) -> int { x + 99 }
    pub broadcast proof fn ambient_law() ensures true {}
}
pub trait AmbientTrait { fn m(&self); }
impl UnusedStruct { pub fn ambient_impl() {} }
macro_rules! ambient_mac { () => { 1 } }
pub use core::option::Option as AmbientAlias;
"""
        dep_file.write_text(base_dep)
        snap_v6 = in_place.Snapshot(self.root, CRATE, schema=6)
        snap_v5 = in_place.Snapshot(self.root, CRATE, schema=5)
        self.assertIn("used_fn", snap_v6.used_deps["dep"])
        self.assertIn("transitive_helper", snap_v6.used_deps["dep"])
        self.assertNotIn("unused_fn", snap_v6.used_deps["dep"])

        # Adding & editing unreferenced public items leaves schema v6 digest unchanged, while v5 changes!
        dep_file.write_text(base_dep.replace("unused_fn(x: u8) -> u8", "unused_fn(x: u16) -> u64")
                            .replace("unused_spec(x: int) -> int { x + 99 }", "unused_spec(x: int) -> int { x + 777 }")
                            .replace("UNUSED_CONST: u32 = 1;", "UNUSED_CONST: u64 = 2;")
                            + "\npub fn brand_new_unreferenced() -> u32 { 0 }\n")
        self.assertEqual(in_place.Snapshot(self.root, CRATE, schema=6).interface, snap_v6.interface)
        self.assertNotEqual(in_place.Snapshot(self.root, CRATE, schema=5).interface, snap_v5.interface)

        # Editing exec body of referenced fn leaves v6 interface unchanged; editing its signature changes it.
        dep_file.write_text(base_dep.replace("x + 1 }", "x + 2 }"))
        self.assertEqual(in_place.Snapshot(self.root, CRATE, schema=6).interface, snap_v6.interface)
        dep_file.write_text(base_dep.replace("used_fn(x: u8) -> u8", "used_fn(x: u16) -> u16"))
        self.assertNotEqual(in_place.Snapshot(self.root, CRATE, schema=6).interface, snap_v6.interface)

        # Editing transitively referenced open spec helper changes v6 interface.
        dep_file.write_text(base_dep.replace("x + 10 }", "x + 20 }"))
        self.assertNotEqual(in_place.Snapshot(self.root, CRATE, schema=6).interface, snap_v6.interface)

        # Editing enum referenced via variant changes v6 interface.
        dep_file.write_text(base_dep.replace("VariantB", "VariantC"))
        self.assertNotEqual(in_place.Snapshot(self.root, CRATE, schema=6).interface, snap_v6.interface)

        # Editing ambient items (broadcast, trait, impl, macro_rules!, pub use) changes v6 interface.
        for old, new in (
            ("ensures true", "ensures 1 == 1"),
            ("fn m(&self);", "fn m2(&self);"),
            ("pub fn ambient_impl() {}", "pub fn ambient_impl2() {}"),
            ("() => { 1 }", "() => { 2 }"),
            ("AmbientAlias;", "AmbientAlias2;"),
        ):
            dep_file.write_text(base_dep.replace(old, new))
            self.assertNotEqual(in_place.Snapshot(self.root, CRATE, schema=6).interface, snap_v6.interface, old)

    def test_adaptive_rlimit_retry_merges_hedges_and_persists_override(self):
        self.add_other()
        db_path = self.root / "rlimit-db.json"
        env = {"BIJECTION_VERUS_RLIMIT_DB": str(db_path), "BIJECTION_VERUS_RLIMIT_STEPS": "20,40,80"}

        def rlimit_fail_report():
            return (
                "error: function body check: resource limit (rlimit) exceeded; consider rerunning with `--profile`\n"
                f"  --> {FILE}:3:1\n"
                + in_place.json.dumps({
                    "times-ms": {"smt": {"smt-run-module-times": [{"function-breakdown": [
                        {"function": "rtdb_small::rule::small", "mode:": "exec", "success": False},
                        {"function": "rtdb_small::rule::other", "mode:": "exec", "success": True},
                    ]}]}},
                    "verification-results": {"success": False, "errors": 1},
                }, indent=2) + "\n"
            )

        seen_calls = []

        def fake_execute(root, crate, entry, *flags, solver=None):
            seen_calls.append((flags, in_place.os.environ.get("BIJECTION_Z3_HEDGE")))
            if len(seen_calls) == 1:
                return 1, rlimit_fail_report()
            if "--rlimit" in flags and flags[flags.index("--rlimit") + 1] == "80":
                return 0, report("rtdb_small::rule::small")
            return 1, rlimit_fail_report()

        with patch.dict(in_place.os.environ, env, clear=False), \
                patch.object(in_place, "execute", side_effect=fake_execute):
            in_place.verify(self.root, CRATE, self.entry, self.entry["required"])
        self.assertEqual(len(seen_calls), 4)
        self.assertEqual(seen_calls[1][0][-4:], ("--verify-function", "small", "--rlimit", "20"))
        self.assertIsNone(seen_calls[1][1])
        self.assertEqual(seen_calls[2][0][-4:], ("--verify-function", "small", "--rlimit", "40"))
        self.assertIsNone(seen_calls[2][1])
        self.assertEqual(seen_calls[3][0][-4:], ("--verify-function", "small", "--rlimit", "80"))
        self.assertEqual(seen_calls[3][1], "1")
        self.assertEqual(in_place.lookup_rlimit_override(CRATE, "rule", "small", db_path), 80)

        # Future focused run pre-applies recorded override.
        with patch.dict(in_place.os.environ, env, clear=False), \
                patch.object(in_place, "execute", return_value=(0, report("rtdb_small::rule::small"))) as run:
            in_place.verify(self.root, CRATE, self.entry, {"rtdb_small::rule::small": FILE},
                            "--verify-only-module", "rule", "--verify-function", "small")
            self.assertEqual(run.call_args.args[-2:], ("--rlimit", "80"))

        # Mixed non-rlimit error is NOT retried; opt-out disables retry.
        mixed = "error: postcondition not satisfied\n" + rlimit_fail_report()
        with patch.dict(in_place.os.environ, env, clear=False), \
                patch.object(in_place, "execute", return_value=(1, mixed)) as run:
            with self.assertRaisesRegex(SystemExit, "refused"):
                in_place.verify(self.root, CRATE, self.entry, self.entry["required"])
            self.assertEqual(run.call_count, 1)

        with patch.dict(in_place.os.environ, dict(env, BIJECTION_VERUS_ADAPTIVE_RLIMIT="0"), clear=False), \
                patch.object(in_place, "execute", return_value=(1, rlimit_fail_report())) as run:
            with self.assertRaisesRegex(SystemExit, "refused"):
                in_place.verify(self.root, CRATE, self.entry, self.entry["required"])
            self.assertEqual(run.call_count, 1)

    def test_no_verify_preflight_does_not_write_stamp(self):
        registry = self.root / "registry.json"
        registry.write_text(in_place.json.dumps({"crates": {CRATE: self.entry}}))
        for argv in (["in_place.py", CRATE, "--no-verify"], ["in_place.py", CRATE, "--verify", "--no-verify"]):
            with patch.object(sys, "argv", argv), patch.object(in_place, "REGISTRY", registry), \
                    patch.object(in_place, "ROOT", self.root), patch.object(in_place, "VERIFIED", self.kept), \
                    patch.object(in_place, "problems", return_value=[]), \
                    patch.object(in_place, "require_one_commit", return_value="v1"), \
                    patch.object(in_place.verus_workspace, "workspace", return_value=nullcontext(self.root)), \
                    patch.object(in_place, "execute", return_value=(0, "ok\n")) as run:
                self.assertEqual(in_place.main(), 0)
                self.assertIn("--no-verify", run.call_args.args)
        self.assertFalse(self.kept.exists())

    def test_keep_passing_modules_partial_checkpoint_whole_crate_and_incremental(self):
        extra = f"{CRATE}/src/extra.rs"
        (self.root / extra).write_text("pub fn extra_fn(x: u8) -> bool { x < 4 }\n")
        (self.root / CRATE / "src/lib.rs").write_text(
            f"{in_place.HYGIENE}\n{in_place.in_place_gates.MODULE}\nmod rule;\nmod extra;\n"
        )
        self.entry["required"]["rtdb_small::extra::extra_fn"] = extra

        # 1. Whole-crate run: rule passes cleanly, extra fails -> checkpoint rule, exit 1.
        partial_output = (
            f"error: postcondition not satisfied\n  --> {extra}:1:1\n"
            + in_place.json.dumps({
                "times-ms": {"smt": {"smt-run-module-times": [
                    {"module": "rule", "function-breakdown": [
                        {"function": "rtdb_small::rule::small", "mode:": "exec", "success": True}]},
                    {"module": "extra", "function-breakdown": [
                        {"function": "rtdb_small::extra::extra_fn", "mode:": "exec", "success": False}]},
                ]}},
                "verification-results": {"success": False, "errors": 1},
            }, indent=2) + "\n"
        )
        with patch.object(in_place, "require_one_commit", return_value="v1"), \
                patch.object(in_place.verus_workspace, "workspace", return_value=nullcontext(self.root)), \
                patch.object(in_place, "execute", return_value=(1, partial_output)):
            rc = in_place.prove(self.root, CRATE, self.entry, path=self.kept, keep_passing_modules=True)
        self.assertEqual(rc, 1)
        doc = in_place.json.loads(self.kept.read_text())
        self.assertEqual(set(doc["crates"][CRATE]["modules"]), {"rule"})
        self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE], (frozenset({(FILE, 3)}), 0))

        # Next run skips `rule` and verifies ONLY `extra`!
        with patch.object(in_place, "require_one_commit", return_value="v1"), \
                patch.object(in_place.verus_workspace, "workspace", return_value=nullcontext(self.root)), \
                patch.object(in_place, "execute", return_value=(0, report("rtdb_small::extra::extra_fn"))) as run:
            self.assertEqual(in_place.prove(self.root, CRATE, self.entry, path=self.kept), 0)
            self.assertEqual(run.call_args.args[-2:], ("--verify-only-module", "extra"))
        self.assertEqual(set(in_place.json.loads(self.kept.read_text())["crates"][CRATE]["modules"]), {"rule", "extra"})

        # 2. Incremental multi-module run: both dirty; extra passes, rule fails -> checkpoint extra, exit 1.
        (self.root / FILE).write_text(SOURCE.replace("n < 8\n", "n < 7\n"))
        (self.root / extra).write_text("pub fn extra_fn(x: u8) -> bool { x < 3 }\n")

        def inc_exec(root, crate, entry, *flags, solver=None):
            if "extra" in flags:
                return 0, report("rtdb_small::extra::extra_fn")
            return 1, self.failure("postcondition not satisfied", 4)

        with patch.object(in_place, "require_one_commit", return_value="v1"), \
                patch.object(in_place.verus_workspace, "workspace", return_value=nullcontext(self.root)), \
                patch.object(in_place, "execute", side_effect=inc_exec):
            self.assertEqual(in_place.prove(self.root, CRATE, self.entry, path=self.kept), 1)
        self.assertEqual(set(in_place.json.loads(self.kept.read_text())["crates"][CRATE]["modules"]), {"extra"})

        # 3. --no-keep-passing-modules disables partial checkpointing.
        self.kept.unlink()
        with patch.object(in_place, "require_one_commit", return_value="v1"), \
                patch.object(in_place.verus_workspace, "workspace", return_value=nullcontext(self.root)), \
                patch.object(in_place, "execute", return_value=(1, partial_output)):
            with self.assertRaisesRegex(SystemExit, "refused"):
                in_place.prove(self.root, CRATE, self.entry, path=self.kept, keep_passing_modules=False)
        self.assertFalse(self.kept.exists())

    def test_graceful_v0_and_v5_to_v6_upgrade_preserves_untouched_crates(self):
        # Case A: legacy schema 0 (no top-level "schema" key) with untouched crate.
        legacy_v0 = {
            "$comment": "legacy",
            "crates": {
                "rust/crates/untouched": {
                    "source": "deadbeef",
                    "functions": {"rust/crates/untouched/src/lib.rs": {"10": "untouched::f"}},
                }
            },
        }
        self.kept.write_text(in_place.json.dumps(legacy_v0))
        self.stamp()
        upgraded = in_place.json.loads(self.kept.read_text())
        self.assertEqual(upgraded["schema"], 6)
        self.assertIn(CRATE, upgraded["crates"])
        self.assertNotIn("_legacy_schema", upgraded["crates"][CRATE])
        self.assertIn("rust/crates/untouched", upgraded["crates"])
        self.assertEqual(upgraded["crates"]["rust/crates/untouched"]["_legacy_schema"], 0)
        self.assertEqual(upgraded["crates"]["rust/crates/untouched"]["source"], "deadbeef")

        # Case B: schema 5 file with a real sibling crate -> stamping CRATE keeps sibling fresh under v5!
        sibling = "rust/crates/sibling"
        sib_file = f"{sibling}/src/lib.rs"
        (self.root / sibling / "src").mkdir(parents=True)
        (self.root / sibling / "Cargo.toml").write_text('[package]\nname = "rtdb-sibling"\n')
        (self.root / sib_file).write_text("pub fn sib() -> bool { true }\n")
        sib_v5 = in_place.Snapshot(self.root, sibling, schema=5)
        self.kept.write_text(in_place.json.dumps({
            "schema": 5,
            "crates": {
                sibling: {
                    "verus": "v1",
                    "source": sib_v5.source,
                    "interface": sib_v5.interface,
                    "proof_interface": sib_v5.proof_interface,
                    "modules": {"": {"body": sib_v5.modules[""], "functions": {sib_file: {"1": "rtdb_sibling::sib"}}}},
                    "functions": {sib_file: {"1": "rtdb_sibling::sib"}},
                }
            },
        }))
        self.stamp()
        upgraded = in_place.json.loads(self.kept.read_text())
        self.assertEqual(upgraded["schema"], 6)
        self.assertEqual(upgraded["crates"][sibling]["_legacy_schema"], 5)
        rec = in_place.recorded(self.root, self.kept)
        self.assertEqual(rec[CRATE], (frozenset({(FILE, 3)}), 0))
        self.assertEqual(rec[sibling], (frozenset({(sib_file, 1)}), 0))

    def test_vir_cache_opt_in_and_preserves_rustc_wrapper(self):
        tools = {
            "verus-vir-cache": "/usr/local/bin/verus-vir-cache",
            "verus-z3-cache": "/usr/local/bin/verus-z3-cache",
            "z3": "/usr/local/bin/z3",
        }
        with patch.object(in_place.shutil, "which", side_effect=tools.get):
            with patch.dict(in_place.os.environ, {"RUSTC_WRAPPER": "sccache"}, clear=True):
                env = in_place.verus_env()
                self.assertEqual(env["RUSTC_WRAPPER"], "sccache")
                self.assertNotIn("VERUS_VIR_CACHE_BIN", env)
                self.assertNotIn("VERUS_RUST_VERIFY_WRAPPER", env)
            with patch.dict(in_place.os.environ, {
                "RUSTC_WRAPPER": "sccache",
                "BIJECTION_VIR_CACHE_ENABLE": "1",
                "BIJECTION_Z3_CACHE_DISABLE": "1",
            }, clear=True):
                env = in_place.verus_env()
                self.assertEqual(env["RUSTC_WRAPPER"], "sccache")
                self.assertEqual(env["VERUS_VIR_CACHE_BIN"], "/usr/local/bin/verus-vir-cache")
                self.assertEqual(env["VERUS_RUST_VERIFY_WRAPPER"], "/usr/local/bin/verus-vir-cache")
                self.assertNotIn("VERUS_Z3_PATH", env)
            with patch.dict(in_place.os.environ, {
                "BIJECTION_VIR_CACHE_ENABLE": "1",
                "BIJECTION_VIR_CACHE_DISABLE": "1",
            }, clear=True):
                env = in_place.verus_env()
                self.assertNotIn("VERUS_VIR_CACHE_BIN", env)

    def test_schema_v7_alpha_canonical_invariance_and_invalidation(self):
        self.assertEqual(in_place.SCHEMA, 6)
        with patch.dict(in_place.os.environ, {}, clear=False):
            in_place.os.environ.pop("BIJECTION_VERUS_SCHEMA", None)
            self.assertEqual(in_place.write_schema(), 6)
        with patch.dict(in_place.os.environ, {"BIJECTION_VERUS_SCHEMA": "7"}):
            self.assertEqual(in_place.write_schema(), 7)

        base_src = """#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (n < 8)))]
pub fn small(n: u8) -> bool {
    let mut tmp: u8 = n;
    for i in 0..1 {
        tmp = tmp + i;
    }
    tmp < 8
}

pub fn helper(a: u8) -> u8 {
    let x = a + 1;
    x
}

#[cfg(test)]
mod unit_tests {
    fn t() { assert_eq!(1, 1); }
}

#[cfg(not(verus_keep_ghost))]
pub fn host_only() -> u8 { 42 }
"""
        (self.root / FILE).write_text(base_src)
        snap0 = in_place.Snapshot(self.root, CRATE, schema=7)

        # (a) Local & parameter rename preserves v7 digests.
        renamed = base_src.replace("(n < 8)", "(count < 8)").replace("small(n: u8)", "small(count: u8)").replace(
            "let mut tmp: u8 = n;\n    for i in 0..1 {\n        tmp = tmp + i;\n    }\n    tmp < 8",
            "let mut cur: u8 = count;\n    for step in 0..1 {\n        cur = cur + step;\n    }\n    cur < 8",
        ).replace(
            "helper(a: u8) -> u8 {\n    let x = a + 1;\n    x\n}",
            "helper(val: u8) -> u8 {\n    let res = val + 1;\n    res\n}",
        )
        (self.root / FILE).write_text(renamed)
        snap_a = in_place.Snapshot(self.root, CRATE, schema=7)
        self.assertEqual(snap_a.modules["rule"], snap0.modules["rule"])
        self.assertEqual(snap_a.interface, snap0.interface)
        self.assertEqual(snap_a.source, snap0.source)
        self.assertEqual(snap_a.indexes["rule"].bodies, snap0.indexes["rule"].bodies)

        # (b) Reordering two independent functions preserves v7 digests.
        reordered = """pub fn helper(a: u8) -> u8 {
    let x = a + 1;
    x
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (n < 8)))]
pub fn small(n: u8) -> bool {
    let mut tmp: u8 = n;
    for i in 0..1 {
        tmp = tmp + i;
    }
    tmp < 8
}

#[cfg(test)]
mod unit_tests {
    fn t() { assert_eq!(1, 1); }
}

#[cfg(not(verus_keep_ghost))]
pub fn host_only() -> u8 { 42 }
"""
        (self.root / FILE).write_text(reordered)
        snap_b = in_place.Snapshot(self.root, CRATE, schema=7)
        self.assertEqual(snap_b.modules["rule"], snap0.modules["rule"])
        self.assertEqual(snap_b.interface, snap0.interface)
        self.assertEqual(snap_b.source, snap0.source)

        # (c) Editing #[cfg(test)] and #[cfg(not(verus_keep_ghost))] preserves v7 digests.
        (self.root / FILE).write_text(base_src.replace("assert_eq!(1, 1);", "assert_eq!(2, 2);").replace("42", "99"))
        snap_c = in_place.Snapshot(self.root, CRATE, schema=7)
        self.assertEqual(snap_c.modules["rule"], snap0.modules["rule"])
        self.assertEqual(snap_c.interface, snap0.interface)
        self.assertEqual(snap_c.source, snap0.source)

        # (d) Real logic change invalidates v7 digests.
        (self.root / FILE).write_text(base_src.replace("tmp < 8", "tmp < 9"))
        snap_d = in_place.Snapshot(self.root, CRATE, schema=7)
        self.assertNotEqual(snap_d.modules["rule"], snap0.modules["rule"])
        self.assertNotEqual(snap_d.source, snap0.source)
        self.assertNotEqual(snap_d.indexes["rule"].bodies, snap0.indexes["rule"].bodies)

        # Opt-in write at schema 7 and seamless read when BIJECTION_VERUS_SCHEMA is unset.
        (self.root / FILE).write_text(base_src)
        with patch.dict(in_place.os.environ, {"BIJECTION_VERUS_SCHEMA": "7"}):
            self.stamp()
        doc = in_place.json.loads(self.kept.read_text())
        self.assertEqual(doc["schema"], 7)
        with patch.dict(in_place.os.environ, {}, clear=False):
            in_place.os.environ.pop("BIJECTION_VERUS_SCHEMA", None)
            (self.root / FILE).write_text(renamed)
            self.assertEqual(in_place.recorded(self.root, self.kept)[CRATE][1], 0)
            (self.root / FILE).write_text(base_src.replace("tmp < 8", "tmp < 9"))
            self.assertGreater(in_place.recorded(self.root, self.kept)[CRATE][1], 0)

    def test_smt_controls_dispatch_and_fallback(self):
        c_lit = {"function": "rtdb_small::rule::small", "file": FILE, "find": "n < 8", "replace": "n < 9"}
        c_struct = {"function": "rtdb_small::rule::small", "file": FILE, "find": "n < 8", "replace": "if n == 0 { false } else { n < 8 }"}
        self.assertEqual(in_place.classify_smt_control(c_lit), "smt-eligible")
        self.assertEqual(in_place.classify_smt_control(c_struct), "requires-verus")

        smt_dir = self.root / "smt-dump"
        smt_dir.mkdir()
        self.entry["controls"] = {"lit": c_lit, "struct": c_struct}

        fake_report = in_place.json.dumps({"smt_checked": 1, "smt_killed": ["lit"], "smt_survived": [], "fallback_verus": []})
        verus_called = []

        def fake_control(root, crate, entry, name, *, solver, target=None):
            verus_called.append(name)
            return True

        with patch.object(in_place, "smt_control_tool", return_value="/bin/verus-control-smt"), \
                patch.object(subprocess, "run", return_value=subprocess.CompletedProcess([], 0, fake_report, "")), \
                patch.object(in_place, "control", side_effect=fake_control):
            passed = in_place.run_controls(
                self.root, CRATE, self.entry, ["lit", "struct"],
                in_place.Solver(smt_controls=True), 1, smt_dir=smt_dir,
            )
        self.assertEqual(passed, {"lit", "struct"})
        self.assertEqual(verus_called, ["struct"])

        # execute() passes --log smt and BIJECTION_Z3_DUMP_SMT_DIR when smt_dump_dir is set.
        calls = []

        def fake_exec(cmd, **kwargs):
            calls.append((list(cmd), kwargs.get("env", {})))
            return subprocess.CompletedProcess(cmd, 0, "ok\n", "")

        with patch.dict(in_place.os.environ, {"BIJECTION_Z3_CACHE_DISABLE": "1", "BIJECTION_VERUS_ONLINE": "1"}, clear=True), \
                patch.object(subprocess, "run", side_effect=fake_exec):
            in_place.execute(
                self.root, CRATE, self.entry, "--verify-root",
                solver=in_place.Solver(smt_controls=True, smt_dump_dir=str(smt_dir)),
            )
        cmd, env = calls[-1]
        self.assertIn("--log", cmd)
        self.assertEqual(cmd[cmd.index("--log") + 1], "smt")
        self.assertEqual(env["BIJECTION_Z3_DUMP_SMT_DIR"], str(smt_dir))


if __name__ == "__main__":
    unittest.main()
