"""Cases of the scaffolder's reader, renderers and edits. `python3 -B scaffold_selftest.py` runs them; they compile nothing.

This file is the same in Bijection, RTDB and Logkeeper. `test_scaffold_estate.py` has the cases of the repository's own files.
"""

from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import scaffold_link as scaffold

MODULE = '''
use vstd::prelude::*;

/// What an append came to.
#[derive(Clone, Copy)]
pub enum Fate { Applied, NotApplied, Unknown }

pub enum End<K> {
    Kept(K),
    Moved { from: u64, to: Option<u64> },
}

pub struct Cut {
    pub at: u64,
    pub time: i64,
    pub name: Vec<u8>,
    #[cfg(verus_keep_ghost)]
    seen: Ghost<Seq<u8>>,
}

struct Pair(u64, bool);

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the append is over.
// lean-link: lease = Laws.settled
pub open spec fn settled(fate: Fate) -> bool { fate != Fate::Unknown }

pub open spec fn least<K>(cut: Cut, key: Option<K>) -> int
    recommends match key { Some(_) => true, None => false },
{
    if cut.at < 3 { 0 } else { 1 }
}

pub proof fn trivial() ensures true { }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cut {
    /// Whether the cut covers `place`.
    #[cfg_attr(verus_keep_ghost, verus_spec(covered => ensures covered == (place <= self.at)))]
    pub fn covers(&self, place: u64) -> bool {
        place <= self.at
    }

    fn advance(&mut self, by: u64) { self.at = by; }

    pub fn within(&self, names: &[u8], other: &Cut) -> bool { self.at == other.at && names.len() == 0 }
}

pub fn later(fate: Fate, edge: u64) -> Option<u64> {
    match fate { Fate::Applied => Some(edge), _ => None }
}

#[cfg(test)]
mod tests { fn hidden() {} }
'''


class Reading(unittest.TestCase):
    def setUp(self):
        self.rust = scaffold.read_rust(MODULE)
        self.types = scaffold.types_of(self.rust, "Laws")

    def test_items(self):
        self.assertEqual([], self.rust.unread)
        self.assertEqual(["Fate", "End", "Cut", "Pair"], [adt.name for adt in self.rust.adts])
        self.assertEqual(["settled", "least"], [function.path for function in self.rust.of("spec")])
        self.assertEqual(["trivial"], [function.path for function in self.rust.of("proof")])
        self.assertEqual(["Cut::covers", "Cut::advance", "Cut::within", "later"], [f.path for f in self.rust.of("exec")])

    def test_markers_and_contracts(self):
        settled, least = self.rust.of("spec")
        self.assertEqual((["lease = Laws.settled"], []), (settled.markers, least.markers))
        self.assertTrue(MODULE[settled.line_start:].startswith("pub open spec fn settled"))
        covers = self.rust.named("Cut::covers")
        self.assertEqual(("covered", "&self"), (covers.ret.name, covers.receiver))
        self.assertIn("ensures covered", covers.contract)
        self.assertIsNone(self.rust.named("later").contract)

    def test_a_brace_in_a_clause_is_not_the_body(self):
        least = self.rust.named("least")
        self.assertIn("cut.at < 3", MODULE[slice(*least.body)])
        self.assertTrue(least.contract.startswith("recommends match"))

    def test_ghost_fields_have_no_mirror(self):
        cut = self.rust.adts[2]
        self.assertEqual((["at", "time", "name"], ["seen"]), ([slot.name for slot in cut.fields], cut.ghost))

    def test_a_ghost_closure_type_is_read(self):
        rust = scaffold.read_rust("pub fn f(p: Ghost<spec_fn(u8) -> bool>, n: u64) -> u64 { n }")
        self.assertEqual(["p", "n"], [slot.name for slot in rust.functions[0].params])

    def test_a_const_is_no_function(self):
        rust = scaffold.read_rust("pub const LIMIT: u64 = 3;\npub const fn f(n: u64) -> u64 { n }\nextern crate alloc;\nfn g() {}")
        self.assertEqual(["f", "g"], [function.name for function in rust.functions])

    def test_a_macro_that_passes_specifications_on(self):
        rust = scaffold.read_rust("a::family! {\npub open spec fn f(n: u64) -> bool { n == 0 }\n}\nother! { fn g() {} }")
        self.assertEqual(["f"], [function.name for function in rust.functions])


class Lean(unittest.TestCase):
    def setUp(self):
        self.rust = scaffold.read_rust(MODULE)
        self.types = scaffold.types_of(self.rust, "Laws")

    def test_names(self):
        self.assertEqual(["notApplied", "notApplied", "ioError", "io", "u8", "a"],
                         [scaffold.camel(name) for name in ("NotApplied", "not_applied", "IOError", "IO", "u8", "a")])
        self.assertEqual("NotApplied", scaffold.camel("not_applied", upper=True))
        self.assertEqual("\u00abend\u00bb", scaffold.lean_name("end"))

    def test_mirrors(self):
        fate, end, cut, pair = (scaffold.lean_adt(adt, self.types, source="a.rs") for adt in self.rust.adts)
        self.assertEqual("/-- `Fate` of `a.rs`. -/\ninductive Fate where\n  | applied\n  | notApplied\n  | unknown\n"
                         "  deriving DecidableEq, Repr\n", fate)
        self.assertIn("inductive End (K : Type) where\n  | kept (value : K)\n  | moved (\u00abfrom\u00bb : Nat) (to : Option Nat)\n", end)
        self.assertIn("structure Cut where\n  \u00abat\u00bb : Nat\n  time : Int\n  name : List Nat\n", cut)
        self.assertIn("  value0 : Nat\n  value1 : Bool\n", pair)

    def test_types(self):
        def lean(source):
            return self.types.lean(scaffold.read_rust(f"fn f(x: {source}) {{}}").functions[0].params[0].ty)
        self.assertEqual("List (Option Laws.Fate)", lean("&[Option<Fate>]"))
        self.assertEqual("Except Laws.Fate (Nat \u00d7 Int)", lean("Result<(u64, i64), Fate>"))
        self.assertEqual("Laws.End Nat", lean("Box<End<u64>>"))
        self.assertEqual({}, self.types.open)
        self.assertEqual("Foreign", lean("Foreign"))
        self.assertEqual(["Foreign"], list(self.types.open))

    def test_a_proposition_is_linked_by_an_equivalence(self):
        self.assertEqual("theorem link_settled (fate : Laws.Fate) :\n    settled fate \u2194 Laws.settled fate := by\n  sorry\n",
                         scaffold.link_theorem(self.rust.named("settled"), self.types, "Laws.settled"))
        self.assertEqual("/-- `settled` of `a.rs`. -/\ndef settled (fate : Laws.Fate) : Prop :=\n  sorry\n",
                         scaffold.lean_definition(self.rust.named("settled"), self.types, "settled", source="a.rs"))

    def test_a_value_is_linked_by_an_equation(self):
        text = scaffold.link_theorem(self.rust.named("least"), self.types, "Laws.least")
        self.assertIn("link_least {K : Type} [Nonempty K] (cut : Laws.Cut) (key : Option K) :", text)
        self.assertIn("least cut key = Laws.least cut key", text)


class Verus(unittest.TestCase):
    def setUp(self):
        self.rust = scaffold.read_rust(MODULE)

    def test_a_seed_binds_the_answer_to_an_open_specification(self):
        spec, clause = scaffold.seed_contract(self.rust.named("later"))
        self.assertIn("pub open spec fn later_spec(fate: Fate, edge: u64) -> Option<u64> {\n    arbitrary()\n}\n", spec)
        self.assertEqual("out => ensures out == later_spec(fate, edge)", clause)
        spec, clause = scaffold.seed_contract(self.rust.named("Cut::within"), "    ")
        self.assertIn("    pub open spec fn within_spec(self, names: Seq<u8>, other: Cut) -> bool {\n", spec)
        self.assertEqual("out => ensures out == self.within_spec(names@, *other)", clause)

    def test_what_no_equation_states_is_refused(self):
        with self.assertRaisesRegex(scaffold.ScaffoldError, "&mut"):
            scaffold.seed_contract(self.rust.named("Cut::advance"))
        for source in ("fn f(x: Option<Vec<u8>>) -> u8 { 0 }", "fn f(x: Option<&u8>) -> u8 { 0 }",
                       "fn f(x: impl Fn(u8) -> u8) -> u8 { 0 }", "fn f() {}"):
            with self.assertRaises(scaffold.ScaffoldError, msg=source):
                scaffold.seed_contract(scaffold.read_rust(source).functions[0])

    def test_a_mutation_is_one_operator_of_a_line_that_stands_once(self):
        self.assertEqual(("place <= self.at", "place < self.at"), scaffold.mutation(
            "fn f(place: u64) -> bool {\n    place <= self.at\n}",
            scaffold.read_rust("fn f(place: u64) -> bool {\n    place <= self.at\n}").functions[0]))
        self.assertIsNone(scaffold.mutation(MODULE, self.rust.named("later")))
        twice = "fn f(a: u8) -> bool {\n    a < 3\n}\nfn g(a: u8) -> bool {\n    a < 3\n}"
        self.assertIsNone(scaffold.mutation(twice, scaffold.read_rust(twice).functions[0]))

    def test_a_mutation_leaves_ghost_text_alone(self):
        text = """fn f(a: u8) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { if a == 0 { lemma(); } }
    #[cfg(verus_keep_ghost)]
    let seen = verus_exec_expr!(Ghost(a == 1));
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant a == 2))]
    loop { assert(a == 3); break; }
    let made = Made {
        #[cfg(verus_keep_ghost)]
        same: a == 4,
        #[cfg(verus_keep_ghost)]
        last: a == 5
    };
    a == 6
}"""
        self.assertEqual(("a == 6", "a != 6"), scaffold.mutation(text, scaffold.read_rust(text).functions[0]))


class Edits(unittest.TestCase):
    def test_json_keeps_the_layout(self):
        text = '{\n  "a": {"x": 1},\n\n  "b": [\n    1\n  ]\n}\n'
        after, added = scaffold.json_insert(text, (), {"a": 2, "c": {"d": []}})
        self.assertEqual((['c'], '{\n  "a": {"x": 1},\n\n  "b": [\n    1\n  ],\n  "c": {\n    "d": []\n  }\n}\n'), (added, after))
        self.assertEqual((text, []), scaffold.json_insert(text, ("b",), [1]))
        self.assertIn('  "b": [\n    1,\n    2\n  ]\n', scaffold.json_insert(text, ("b",), [2])[0])
        self.assertEqual("[\n  1\n]\n", scaffold.json_insert("[]\n", (), [1])[0])
        self.assertEqual("[\n  1\n]\n", scaffold.json_insert("[\n]\n", (), [1])[0])
        for keys, entries in ((("z",), {}), (("a", "x"), {}), (("b",), {})):
            with self.assertRaises(scaffold.ScaffoldError):
                scaffold.json_insert(text, keys, entries)

    def test_rows(self):
        with tempfile.TemporaryDirectory() as root:
            Path(root, "t.tsv").write_text("path\tarea\na\t1\nb\t1\nc\t2\n")
            changes = scaffold.Changes(Path(root))
            rows = [{"path": "b", "area": "1"}, {"path": "d", "area": "1"}, {"path": "d", "area": "1"}]
            self.assertEqual(1, len(changes.rows("t.tsv", rows, ("path",), after=lambda row: row["area"] == "1")))
            self.assertEqual("path\tarea\na\t1\nb\t1\nd\t1\nc\t2\n", changes.read("t.tsv"))
            changes.rows("t.tsv", [{"path": "e", "area": "3"}], ("path",))
            self.assertTrue(changes.read("t.tsv").endswith("c\t2\ne\t3\n"))
            for row in ({"path": "x"}, {"path": "x\ty", "area": "1"}):
                with self.assertRaises(scaffold.ScaffoldError):
                    changes.rows("t.tsv", [row], ("path",))

    def test_a_plan_is_written_whole_or_not_at_all(self):
        with tempfile.TemporaryDirectory() as root:
            Path(root, "a").write_text("one\ntwo\n")
            changes = scaffold.Changes(Path(root))
            changes.insert("a", [(4, "x\n"), (0, "z\n"), (4, "y\n")])
            self.assertEqual("z\none\nx\ny\ntwo\n", changes.read("a"))
            self.assertTrue(changes.create("new/b", "b\n"))
            self.assertFalse(changes.create("a", "lost"))
            self.assertIn("+++ b/new/b", changes.diff())
            self.assertFalse(Path(root, "new").exists())
            changes.write()
            self.assertEqual("b\n", Path(root, "new/b").read_text())
            stale = scaffold.Changes(Path(root))
            stale.put("new/b", "c\n")
            stale.put("a", "d\n")
            Path(root, "a").write_text("moved on\n")
            with self.assertRaises(scaffold.ScaffoldError):
                stale.write()
            self.assertEqual("b\n", Path(root, "new/b").read_text())


if __name__ == "__main__":
    unittest.main()
