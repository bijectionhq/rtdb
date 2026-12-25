#!/usr/bin/env python3
"""Plant each mistake that `preflight.py` looks for, and a correct twin that it must leave alone.

    python3 verification/preflight_selftest.py

Pure Python over small texts in a temporary Git repository. Nothing is compiled.
"""

import contextlib
from dataclasses import replace
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import preflight  # noqa: E402
from preflight import Estate, control_findings, controls, lean_commands, lean_findings, mask_lean, mask_rust, rust_findings  # noqa: E402


def lean(text):
    return [(row.line, row.check) for row in lean_findings("A.lean", mask_lean(text))]


def rust(text, reviewed=frozenset()):
    return [(row.line, row.check) for row in rust_findings("a.rs", mask_rust(text), reviewed)]


class LeanWords(unittest.TestCase):
    def test_a_keyword_as_a_plain_name(self):
        self.assertEqual(lean("theorem t (seal : Nat) : True := trivial"), [(1, "lean-word")])
        self.assertEqual(lean("def f := fun meta => meta"), [(1, "lean-word")] * 2)
        self.assertEqual(lean("  match x with\n  | seal q => q"), [(2, "lean-word")])
        self.assertEqual(lean("  match x with\n  | write | seal => q"), [(2, "lean-word")])
        self.assertEqual(lean("inductive E where\n  | write | seal | unseal"), [])

    def test_a_keyword_in_its_own_place(self):
        for text in ("theorem t («seal» : Nat) := 1", "seal foo", "local seal foo bar", "meta def f := 1", "public meta section",
                     "inductive A where\n  | seal (n : Nat)", "x.seal", "seal.E", "-- the seal\n/- a /- meta -/ seal -/", 'def s := "seal"',
                     "def sealed := metaphor"):
            self.assertEqual(lean(text), [], text)

    def test_a_deprecated_name(self):
        self.assertEqual(lean("  rw [if_pos h, if_neg g]"), [(1, "deprecated")] * 2)
        self.assertEqual(lean("  rw [ite_eq_left h]\n  exact my_if_pos h\n  exact Foo.if_pos"), [])

    def test_a_term_that_reads_over_the_comma(self):
        self.assertEqual(lean("  exact ⟨fun h => nomatch h, fun g => nomatch g⟩"), [(1, "swallowed")])
        self.assertEqual(lean("  exact ⟨fun r => by rw [a] at o; cases o, rfl⟩"), [(1, "swallowed")])
        for text in ("  exact ⟨fun h => (nomatch h), fun g => nomatch g⟩", "  exact nomatch h, g", "  exact ⟨by cases h with | a x => exact x, .b⟩", "  exact ⟨Fin.cases a b, c⟩",
                     "  cases h\n  exact ⟨a, b⟩",
                     "  exact ⟨fun h => nomatch f (a, b)⟩", "  simp [fun h => nomatch h, x]"):
            self.assertEqual(lean(text), [], text)

    def test_the_table_names_a_replacement(self):
        table = preflight.deprecated()
        self.assertEqual(table["if_pos"], "ite_eq_left")
        self.assertGreater(len(table), 500)


class LeanCommands(unittest.TestCase):
    def test_names_carry_their_namespaces(self):
        found = lean_commands(mask_lean(
            "import A.B\nnamespace X.Y\nsection\n@[simp] theorem t : True := trivial\nend\nprivate def «open» := 1\nend Y\n"
            "def z.{u} := 1\nend X\n/-\ndef no := 1\n-/\nstructure _root_.S where\ndef last := 1\n"))
        self.assertEqual(set(found.names), {"X.Y.t", "X.Y.open", "X.z", "S", "last"})
        self.assertEqual(found.imports, ((1, "A.B"),))


class VerusRules(unittest.TestCase):
    def test_visibility(self):
        self.assertEqual(rust("pub spec fn f(x: int) -> int { x }"), [(1, "spec-scope")])
        self.assertEqual(rust("open spec fn f(x: int) -> int { x }"), [(1, "spec-scope")])
        self.assertEqual(rust("spec fn g(x: int) -> int { x }\npub open spec fn f(x: int) -> int { g(x) }"), [(2, "spec-scope")])
        self.assertEqual(rust("pub(super) struct S { a: u8 }\npub open spec fn f(x: u8) -> bool { S { a: x } == S { a: 1 } }"), [(2, "spec-scope")])
        self.assertEqual(rust("pub(super) struct S { a: u8 }\npub open spec fn f(x: S) -> bool { true }"), [])
        narrow = "pub(super) open spec fn g(x: int) -> int { x }\n"
        self.assertEqual(rust(narrow + "pub open(super) spec fn f(x: int) -> int { g(x) }"), [])
        self.assertEqual(rust(narrow + "pub open(crate) spec fn f(x: int) -> int { g(x) }"), [(2, "spec-scope")])
        self.assertEqual(rust("struct Leaf;\npub enum Tag { Leaf }\npub open spec fn f(t: Tag) -> bool { t == Tag::Leaf }"), [])
        for text in ("pub open spec fn f(x: int) -> int { x }", "pub(crate) closed spec fn f(x: int) -> int { x }", "spec fn f(x: int) -> int { x }",
                     "pub uninterp spec fn f(x: int) -> int;", "impl T for [u8; N] {\n    open spec fn f(self) -> int { 1 }\n}",
                     "pub(super) struct S { a: u8 }\npub(super) open spec fn f(x: S) -> bool { true }",
                     "spec fn g(x: int) -> int { x }\npub closed spec fn f(x: int) -> int { g(x) }"):
            self.assertEqual(rust(text), [], text)

    def test_recursion(self):
        body = "{ if n == 0 { 0 } else { f((n - 1) as nat) } }"
        self.assertEqual(rust(f"spec fn f(n: nat) -> nat {body}"), [(1, "recursion")])
        self.assertEqual(rust(f"spec fn f(n: nat) -> nat\n    decreases n,\n{body}"), [(1, "fuel")])
        self.assertEqual(rust(f"#[verifier::opaque]\nspec fn f(n: nat) -> nat decreases n {body}"), [])
        self.assertEqual(rust(f"spec fn f(n: nat) -> nat decreases n {body}\nproof fn p() {{ reveal_with_fuel(f, 3); }}"), [])
        self.assertEqual(rust("impl S {\n    spec fn laid(self) -> int { laid(self.a) }\n}"), [])

    def test_ghost_arguments(self):
        self.assertEqual(rust("#[verus_spec(with Ghost(x), Tracked(y): Tracked<T> requires x == 1)]\nfn f() {}"), [(1, "ghost-arg")])
        self.assertEqual(rust("#[verus_spec(with Ghost(x): Ghost<Map<int, int>>, Tracked(y): Tracked<T> requires x == 1)]\nfn f() {}"), [])
        self.assertEqual(rust("fn f() {\n    #[verus_spec(with Ghost(x))]\n    let y = g();\n}"), [])

    def test_parsing(self):
        self.assertEqual(rust("spec fn f(x: Option<(int, int)>) -> int { x->0.1 }"), [(1, "ghost-parse")])
        self.assertEqual(rust("spec fn f(x: Option<(int, int)>) -> int { x->Some_0.1 }"), [])
        self.assertEqual(rust("spec fn f(a: bool, x: Option<int>) -> bool { a ==> x matches Some(y) && y > 1 }"), [(1, "ghost-parse")])
        self.assertEqual(rust("spec fn f(z: Option<int>, x: Option<int>) -> bool { (z matches Some(w)) ==> x matches Some(y) && y > 1 }"),
                         [(1, "ghost-parse")])
        for text in ("a ==> x matches Some(y) || b", "a ==> (x matches Some(y) && y > 1)", "a && x matches Some(y) && y > 1", "a ==> x matches Some(y)",
                     "z matches Some(w) ==> x matches Some(y) && y > w"):
            self.assertEqual(rust(f"spec fn f() -> bool {{ {text} }}"), [], text)

    def test_the_mark_of_an_impl(self):
        inner = "impl S {\n    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.a == 1))]\n    fn new() -> S { S { a: 1 } }\n}"
        self.assertEqual(rust(inner), [(2, "impl-mark")])
        self.assertEqual(rust("#[cfg_attr(verus_keep_ghost, verus_verify)]\n" + inner), [])
        self.assertEqual(rust(inner.replace("new()", "get(&self)")), [])
        mark = "    #[cfg_attr(verus_keep_ghost, allow(unused, verus_impl_method_marker))]\n"
        self.assertEqual(rust(inner.replace("impl S {\n", "impl S {\n" + mark)), [])
        self.assertEqual(rust(inner.replace("    fn new", mark + "    fn new")), [])
        loop = "impl S {\n    fn run(&self) {\n        #[verus_spec(seen => invariant true)]\n        for x in 0..1 {}\n    }\n    fn free(a: u8) {}\n}"
        self.assertEqual(rust(loop), [])

    def test_twins(self):
        text = ("#[cfg(not(verus_keep_ghost))]\nfn f() -> u8 { 1 }\n#[cfg(verus_keep_ghost)]\nfn f() -> u8 { 2 }\n")
        self.assertEqual(rust(text), [(2, "twin")])
        self.assertEqual(rust(text, frozenset({("a.rs", "f")})), [])
        self.assertEqual(rust(text.replace("#[cfg(verus_keep_ghost)]", "#[cfg(verus_keep_ghost)]\n#[verifier::external_body]")), [])

    def test_comments_and_strings_say_nothing(self):
        self.assertEqual(rust('// pub spec fn f() {}\n/* pub spec fn g() {} */\nconst S: &str = "pub spec fn h() {}";'), [])


class Controls(unittest.TestCase):
    FILES = {"a.rs": "fn one() { x > 1 }\nfn two() { x > 2 }\n"}

    def messages(self, registry, default=None, **options):
        rows = controls("r.json", json.dumps(registry, indent=1), default)
        return [row.message for control in rows for row in control_findings(control, self.FILES.get, **options)]

    def test_text_that_occurs_once(self):
        self.assertEqual(self.messages({"c": {"mutate": [{"file": "a.rs", "find": "x > 1", "replace": "x >= 1"}]}}), [])

    def test_text_that_is_gone_repeated_or_unchanged(self):
        for find, replace, reason in (("x > 3", "y", "matches 0 times"), ("x >", "y", "matches 2 times"), ("x > 1", "x > 1", "changes nothing")):
            (message,) = self.messages([{"name": "c", "file": "a.rs", "find": find, "replace": replace}])
            self.assertIn(reason, message)
            self.assertIn("c: ", message)

    def test_edits_apply_in_order(self):
        edits = [{"find": "x > 1", "replace": "y"}, {"find": "{ y }", "replace": "{ z }"}]
        self.assertEqual(self.messages([{"name": "c", "file": "a.rs", "edits": edits}]), [])
        self.assertEqual(len(self.messages([{"name": "c", "file": "a.rs", "edits": edits[::-1]}])), 1)

    def test_a_missing_file_function_and_a_default_file(self):
        self.assertIn("does not exist", self.messages([{"name": "c", "file": "b.rs", "find": "x", "replace": "y"}])[0])
        expect = {"c": {"mutate": [{"file": "a.rs", "find": "x > 1", "replace": "y"}], "expect": [{"file": "a.rs", "function": "S::three"}]}}
        self.assertIn("`S::three`", self.messages(expect)[0])
        self.assertEqual(self.messages([{"name": "c", "find": "x > 1", "replace": "y"}], "a.rs"), [])
        self.assertEqual(self.messages([{"name": "c", "file": "b.rs", "find": "x", "replace": "y"}], elsewhere=lambda file: file == "b.rs"), [])

    def test_a_repeated_key_does_not_load(self):
        with self.assertRaisesRegex(ValueError, "repeats the key 'c'"):
            controls("r.json", '{"c": {}, "c": {}}')

    def test_the_line_is_that_of_the_control(self):
        text = json.dumps([{"name": name, "file": "a.rs", "find": "q", "replace": "y"} for name in ("c", "d")], indent=1)
        self.assertEqual([control.line for control in controls("r.json", text)], [3, 9])


class Census(unittest.TestCase):
    units = "unit\titems\topen\tschedule\tcovered_pct\na\t3\t2\t1\t0\nb\t1\t1\t0\t0\nTOTAL\t4\t3\t1\t0\n# the scoreboard\n"
    files = "path\titems\topen\tschedule\tareas\na/x.rs\t3\t2\t1\t-\nb/y.rs\t1\t1\t0\t-\n"

    def found(self, units=units, files=files):
        texts = {"c/census-units.tsv": units, "c/census.tsv": files}
        return [(row.file, row.line) for row in preflight.census_findings("c", texts.get)]

    def test_a_table_that_does_not_add_up(self):
        self.assertEqual(self.found(), [])
        self.assertEqual(self.found(None, None), [])
        self.assertEqual(self.found(self.units.replace("a\t3\t2", "a\t3\t1")), [("c/census-units.tsv", 2)])
        self.assertEqual(self.found(files=self.files.replace("b/y.rs\t1\t1", "b/y.rs\t2\t1")), [("c/census.tsv", 3)])

    def test_a_row_that_is_missing_doubled_or_cut_short(self):
        apart = "unit\ttier\titems\topen\tschedule\tcovered_pct\na\tkernel\t3\t2\t1\t0\nb\tkernel\t1\t1\t0\t0\nTOTAL\t-\t4\t3\t1\t0\n"
        self.assertEqual(self.found(apart.replace("TOTAL", "c\tnot-shipped\t9\t9\t0\t0\nTOTAL")), [])
        self.assertEqual(self.found(apart.replace("TOTAL", "c\tkernel\t9\t9\t0\t0\nTOTAL")), [("c/census-units.tsv", 1)])
        self.assertEqual(self.found(self.units.replace("b\t1\t1\t0\t0\n", "")), [("c/census-units.tsv", 1)])
        self.assertEqual(self.found(files=self.files + "b/y.rs\t1\t1\t0\t-\n"), [("c/census.tsv", 1)])
        self.assertEqual(self.found(self.units.replace("a\t3", "<<<<<<< HEAD\na\t3")), [("c/census-units.tsv", 2)])
        self.assertEqual(self.found(files="path\topen\n"), [("c/census.tsv", 1)])


class CoreNames(unittest.TestCase):
    def test_a_name_that_the_toolchain_lacks(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder)
            for part in ("Init", "Std", "Lean"):
                (source / part).mkdir()
            (source / "Init/Nat.lean").write_text("theorem Nat.strongRecOn := 1\n", encoding="utf-8")
            text = "namespace A\ndef Nat.ours := 1\nexample := Nat.strongRecOn\nexample := Nat.strong_induction_on\nexample := Nat.ours\n"
            facts = {"A.lean": replace(lean_commands(text), core=preflight.core_names(text))}
            with mock.patch.object(preflight, "toolchain", lambda estate: source):
                found = preflight.unknown_names(Estate(source), facts)
                borrowed = {"A.lean": replace(facts["A.lean"], imports=((1, "Mathlib.Data.Nat"),))}
                self.assertEqual(preflight.unknown_names(Estate(source), borrowed), [])
            self.assertEqual([(row.line, row.check) for row in found], [(4, "unknown")])
            with mock.patch.object(preflight, "toolchain", lambda estate: None):
                self.assertEqual(preflight.unknown_names(Estate(source), facts), [])


class Repository(Estate):
    lean_roots = (("lean", "Lib"),)
    foreign = ("Other",)
    registries = ("*/controls.json",)

    def link_file(self, area):
        return f"link/{area}.lean"


class WholeRun(unittest.TestCase):
    """The checks that join files, over a real Git repository."""

    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.root = Path(self.folder.name)
        self.git("init", "-q", "-b", "main")
        self.write("lean/Lib/A.lean", "namespace Lib.A\ndef one := 1\nstructure S where\n  part : Nat\nend Lib.A\n")
        self.write("lean/Lib/B.lean", "import Lib.A\nopen Lib.A (one)\nnamespace Lib.B\ndef two := 2\nend Lib.B\n")
        self.write("link/area.lean", "import Lib.A\n")
        self.write("src/a.rs", "// lean-link: area = Lib.A.one\nfn one() -> u8 { 1 }\n// lean-link: area = Lib.A.S.part\n// lean-link: area\npub(crate) fn two() -> u8 { 2 }\n")
        self.write("verification/controls.json", json.dumps([{"name": "c", "file": "src/a.rs", "find": "{ 1 }", "replace": "{ 0 }"}]))
        self.commit()
        self.git("branch", "base")

    def tearDown(self):
        self.folder.cleanup()

    def git(self, *arguments):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *arguments],
                       cwd=self.root, check=True, capture_output=True)

    def write(self, file, text):
        (self.root / file).parent.mkdir(parents=True, exist_ok=True)
        (self.root / file).write_text(text, encoding="utf-8")

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-qm", "x")

    def run_it(self, *arguments):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = preflight.main(["--json", "--workers", "2", *arguments], Repository(self.root))
        result = json.loads(out.getvalue())
        self.assertEqual(status, 1 if result["errors"] else 0)
        return [(row["file"], row["line"], row["check"]) for row in result["errors"]]

    def test_a_correct_tree(self):
        self.assertEqual(self.run_it("--all"), [])
        self.assertEqual(self.run_it("--base", "base"), [])

    def test_a_marker_without_its_lean(self):
        self.write("src/a.rs", "// lean-link: area = Lib.A.gone\nfn one() -> u8 { 1 }\n// lean-link: area = Lib.B.two\nfn two() {}\n"
                   "// lean-link: none = Lib.A.one\nfn three() {}\n// lean-link: area = Other.x\nfn four() {}\n// lean-link area\nfn five() {}\n// lean-link: area\n")
        self.assertEqual(self.run_it("--all"), [("src/a.rs", line, "marker") for line in (1, 3, 5, 9, 11)])

    def test_a_removed_lean_name_is_reported_where_it_is_used(self):
        self.write("lean/Lib/A.lean", "namespace Lib.A\nend Lib.A\n")
        self.commit()
        self.assertEqual(self.run_it("--base", "base"), [("lean/Lib/B.lean", 2, "import"), ("src/a.rs", 1, "marker"), ("src/a.rs", 3, "marker")])

    def test_a_removed_module(self):
        (self.root / "lean/Lib/A.lean").unlink()
        self.assertIn(("lean/Lib/B.lean", 1, "import"), self.run_it("--base", "base"))

    def test_a_control_whose_text_moved(self):
        self.write("src/a.rs", (self.root / "src/a.rs").read_text().replace("{ 1 }", "{ 3 }"))
        self.assertEqual(self.run_it("--base", "base"), [("verification/controls.json", 1, "control")])

    def test_an_older_mistake_belongs_to_nobody_else(self):
        self.write("lean/Lib/C.lean", "theorem t (seal : Nat) := 1\n")
        self.commit()
        self.git("branch", "-f", "base")
        self.write("src/b.rs", "pub spec fn f() -> int { 1 }\n")  # Not added: a new file counts too.
        self.assertEqual(self.run_it("--base", "base"), [("src/b.rs", 1, "spec-scope")])
        self.assertEqual(len(self.run_it("--all")), 2)

    def test_as_a_script_with_a_rule_of_the_repository(self):
        """The estate and the script must share one `Finding`."""
        here = Path(preflight.__file__).resolve().parent
        for name in ("preflight.py", "preflight_deprecated.tsv"):
            self.write(f"verification/{name}", (here / name).read_text(encoding="utf-8"))
        self.write("verification/preflight_estate.py", "from preflight import Estate, Finding\n\n\nclass Repository(Estate):\n"
                   "    rules = ('rows',)\n\n    def rows(self, files):\n        return [Finding('src/a.rs', 1, 'inventory', 'planted')]\n")
        self.write("src/b.rs", "pub spec fn f() -> int { 1 }\n")
        done = subprocess.run([sys.executable, "-B", "verification/preflight.py", "--all", "--workers", "2"], cwd=self.root,
                              capture_output=True, text=True, check=False)
        self.assertEqual(done.returncode, 1, done.stderr)
        self.assertIn("src/a.rs:1: inventory: planted", done.stdout)
        self.assertIn("src/b.rs:1: spec-scope", done.stdout)

    def test_a_registry_that_does_not_load(self):
        self.write("verification/controls.json", "[{]")
        self.assertEqual(self.run_it("--all"), [("verification/controls.json", 1, "control")])


if __name__ == "__main__":
    unittest.main()
