#!/usr/bin/env python3
"""Each rule of `vacuity_audit.py` on a contract that breaks it and on ones it must accept.

The sources are texts in this file. Nothing is compiled and nothing is read from the tree.
The file is the same in Bijection, RTDB and Logkeeper."""

import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import vacuity_audit as audit  # noqa: E402

PATH = "crates/a/src/step.rs"
LAWS = "verification/lean/Laws.lean"
LINKS = "verification/link/areas/door/Equivalences.lean"


def record(text, path=PATH):
    out = audit.rust(path, text)
    out["markers"], out["kept"] = audit.markers(path, text), text
    return out


def found(text, hazard, path=PATH, registers=None, leans=()):
    """The `(item, why)` of one hazard."""
    judged = audit.judge([record(text, path)], [audit.lean(*one) for one in leans], audit.controls(registers or {}))
    return [(item, why) for kind, _, item, _, why in judged if kind == hazard]


def macro(contract, name="f", signature="(x: u64) -> (out: u64)", body="{ x }", mode="pub fn"):
    return f"verus! {{\n{mode} {name}{signature}\n    {contract}\n{body}\n}}\n"


def attribute(contract, signature="(x: u64) -> u64", body="{ x }"):
    return f"#[cfg_attr(verus_keep_ghost, verus_spec({contract}))]\npub fn f{signature} {body}\n"


def expecting(function, category="postcondition not satisfied", change=None):
    return {"verification/a/area.json": json.dumps({"controls": {"c": {
        "defect": "d", "mutate": [change or {"file": PATH, "find": "{ x }", "replace": "{ 0 }"}],
        "expect": [{"file": PATH, "function": function, "category": category}]}}})}


class Ensures(unittest.TestCase):
    def test_a_clause_that_is_always_true_is_refused(self):
        for clause in ("true", "out == out", "(out =~= out)", "x > 0 ==> true", "false ==> out == 1", "out == x ==> out == x",
                       "out == x || !(out == x)", "out == x || out != x", "out >= 0", "0 <= out", "forall|i: int, j: int| #![trigger g(i, j)] true",
                       "(true && out == out)", "match x { 0 => true, _ => true }", "&&& true &&& out <= out", "out == x <==> out == x"):
            for text in (macro(f"ensures {clause},"), attribute(f"out => ensures {clause}")):
                with self.subTest(clause, text=text):
                    self.assertEqual(len(found(text, "ensures")), 1)

    def test_a_clause_that_says_something_is_accepted(self):
        for clause in ("out == x", "out <= x", "out == x ==> x == 1", "out > 0", "forall|i: int, j: int| i < j ==> out > i", "out == x || out == 0",
                       "match x { 0 => true, _ => out == 1 }", "({ let y = x; out == y })", "out - x == x - x", "f(out, x) == f(x, out)",
                       "out matches Held { at } ==> at == x", "out == if x == 0 { 1 } else { 2 }", "out == a::<A, B>(x)"):
            for text in (macro(f"ensures {clause},"), attribute(f"out => ensures {clause}")):
                with self.subTest(clause, text=text):
                    self.assertEqual(found(text, "ensures"), [])

    def test_a_specification_that_is_true_says_nothing(self):
        always = "    pub open spec fn good(x: u64) -> bool { true }\n"
        text = macro("ensures good(out),").replace("verus! {\n", "verus! {\n" + always)
        self.assertEqual(len(found(text, "ensures")), 1)
        self.assertEqual(found(text.replace("{ true }", "{ x > 1 }"), "ensures"), [])
        two = text.replace(always, always + "    pub uninterp spec fn good(x: u64) -> bool;\n")
        self.assertEqual(found(two, "ensures"), [])

    def test_a_repeated_premise_is_refused(self):
        self.assertEqual(len(found(macro("requires x > 1,\n    ensures x > 1, out == x,"), "ensures")), 1)
        kept = macro("requires old(x)@ > 1, ensures final(x)@ > 1,", signature="(x: &mut u64)", body="{ }")
        self.assertEqual(found(kept, "ensures"), [])

    def test_a_contract_that_leaves_the_result_open_is_refused(self):
        self.assertEqual(len(found(macro("ensures x > 1,"), "ensures")), 1)
        self.assertEqual(len(found(macro(""), "ensures")), 1)
        self.assertEqual(len(found("#[verus_verify]\npub fn f(x: u64) -> u64 { x }\n", "ensures")), 1)
        self.assertEqual(len(found("#[verus_verify]\nimpl A {\n    pub fn f(&self) -> u64 { 1 }\n}\n", "ensures")), 1)

    def test_a_function_with_nothing_to_promise_is_accepted(self):
        for text in (macro("", signature="(x: u64)", body="{ }"), macro("", signature="() -> !", body="{ loop {} }"),
                     macro("returns x,"), macro("ensures final(x)@ == 1,", signature="(x: &mut u64) -> u64"),
                     "verus! {\nimpl Clone for A {\n    fn clone(&self) -> Self { A }\n}\n}\n", "pub fn f(x: u64) -> u64 { x }\n",
                     macro("", mode="pub open spec fn"), macro("", mode="proof fn"),
                     "#[cfg(not(verus_keep_ghost))]\n#[verus_verify]\nfn f(x: u64) -> u64 { x }\n",
                     "#[cfg(test)]\nmod tests {\n" + macro("ensures true,") + "}\n", "// " + macro("ensures true,").replace("\n", " ") + "\n"):
            with self.subTest(text):
                self.assertEqual(found(text, "ensures"), [])

    def test_a_long_contract_is_read_to_its_end(self):
        clause = " && ".join(f"g(x, {number}) == h(x, {number})" for number in range(200))
        self.assertEqual(found(macro(f"ensures ({{ &&& {clause} &&& out == x }}),"), "ensures"), [])


    def test_a_generic_result_ends_before_the_body(self):
        for first in ("#[verus_verify]\npub fn a(x: u64) -> Option<u64> { None }\n",
                      "#[verus_verify]\npub fn a<F>(f: F) -> u64 where F: Fn(u64) -> Option<u64> { 1 }\n"):
            with self.subTest(first):
                self.assertEqual([item for item, _ in found(first + macro("ensures out == x,"), "ensures")], ["a"])
        promise = attribute("out => ensures out == Some(x)", signature="(x: u64) -> Option<u64>", body="{ Some(x) }")
        self.assertEqual([item for item, _ in found(promise + macro("ensures out == x,", name="g"), "control")], ["f", "g"])


class Requires(unittest.TestCase):
    def test_a_premise_that_nobody_meets_is_refused(self):
        for clause in ("false", "x < x", "x != x", "x > 5, x < 5", "x < y, y < x", "x <= y, y < z, z <= x", "x == 1, x == 2", "x < 0",
                       "g(x), !g(x)", "x == y, x != y", "x is Some, x is None", "5 <= x < 5", "x.len() < 0", "x > 3 && x < 2",
                       "x > 0x1_0000_0000_0000_0000"):
            with self.subTest(clause):
                self.assertEqual(len(found(macro(f"requires {clause},\n    ensures out == x,"), "requires")), 1)

    def test_a_premise_that_can_be_met_is_accepted(self):
        for clause in ("x > 5, x < 7", "x <= y, y <= x", "x is Some, y is None", "g(x) ==> false", "x < 5 || x > 6", "0 <= x < 5", "x >= 0", "x == 1, y == 2",
                       "x is Some ==> y < 1, x is None ==> y > 1", "!g(x), g(y)", "forall|i: int| i < 0 ==> i < x"):
            with self.subTest(clause):
                self.assertEqual(found(macro(f"requires {clause},\n    ensures out == x,"), "requires"), [])


class Control(unittest.TestCase):
    promise = macro("ensures out == x,")

    def test_a_promise_without_a_control_is_refused(self):
        for registers in ({}, expecting("g"), expecting("f", "possible arithmetic underflow/overflow")):
            with self.subTest(registers):
                self.assertEqual([item for item, _ in found(self.promise, "control", registers=registers)], ["f"])

    def test_a_promise_that_a_control_breaks_is_accepted(self):
        place = {"verification/verus/in_place_controls.json": json.dumps({"crates": {"crates/a": {"c": {
            "item": "a::step::f", "file": PATH, "declaration": "f", "find": "{ x }", "replace": "{ 0 }"}}}})}
        crate = {"verification/in_place.json": json.dumps({"crates": {"crates/a": {"required": {"a::step::f": PATH}, "controls": {
            "c": {"function": "a::step::f", "file": PATH, "find": "{ x }", "replace": "{ 0 }"}}}}})}
        mutants = {"verification/verus/a/area.json": json.dumps({"units": {"u": {
            "harness": "verification/a.rs", "model_modules": [{"name": "step", "source": PATH}], "mutants": {}}}})}
        contract = expecting("a_law", "assertion failed", {"file": PATH, "find": "ensures out == x", "replace": ""})
        for registers in (expecting("f"), expecting("f", "invariant not satisfied at end of loop body"), place, crate, mutants, contract):
            with self.subTest(registers):
                self.assertEqual(found(self.promise, "control", registers=registers), [])

    def test_a_body_that_one_configuration_checks_needs_a_control(self):
        text = attribute("out => ensures out == x")
        self.assertEqual(len(found("#[cfg_attr(feature = \"verus\", verifier::external)]\n" + text, "control")), 1)
        self.assertEqual(found("#[verus_verify(external_body)]\n" + text, "control"), [])

    def test_a_control_speaks_of_the_method_it_changes(self):
        text = ("verus! {\nimpl A {\n    fn f(x: u64) -> (out: u64) ensures out == x, { x }\n}\n"
                "impl B {\n    fn f(x: u64) -> (out: u64) ensures out == 1, { 1 }\n}\n}\n")
        self.assertEqual([item for item, _ in found(text, "control", registers=expecting("f"))], ["B::f"])
        self.assertEqual([item for item, _ in found(text, "control", registers=expecting("B::f"))], ["A::f"])


class Trust(unittest.TestCase):
    def test_every_trusted_statement_is_named(self):
        for text, item in (
                (macro("ensures out == x,", mode="#[verifier::external_body]\npub fn"), "f"),
                (macro("ensures out == x,", mode="#[verifier(external_body)]\npub fn"), "f"),
                ("#[cfg_attr(verus_keep_ghost, verifier::external_body)]\npub fn f(x: u64) -> u64 { x }\n", "f"),
                ("#[verus_verify(external_body)]\n#[verus_spec(out => ensures out == x)]\npub fn f(x: u64) -> u64 { x }\n", "f"),
                (macro("", signature="()", body="{ assume(false); }", mode="proof fn"), "f"),
                (macro("", signature="()", body="{ admit(); }", mode="proof fn"), "f"),
                ("verus! { pub axiom fn ties(a: u8) ensures a == a; }\n", "ties"),
                ("verus! {\n#[verifier::external_type_specification]\n#[verifier::external_body]\npub struct ExA(A);\n}\n", "ExA"),
                ("verus! { pub assume_specification<T: Ord> [<T as Ord>::cmp](a: &T, b: &T) -> (o: Ordering); }\n", "<TasOrd>::cmp")):
            with self.subTest(text):
                self.assertIn(item, {name.replace(" ", "") for name, _ in found(text, "trust")})

    def test_an_ordinary_function_is_not_trusted(self):
        for text in (self.shipped("{ admit(x) }"), self.shipped("{ self.assume(x) }"), "pub fn assume(x: u8) {}\n",
                     self.shipped("{ kani::assume(x) }"), "// assume(false)\n" + self.shipped("{ x }")):
            with self.subTest(text):
                self.assertEqual(found(text, "trust"), [])

    @staticmethod
    def shipped(body):
        return macro("ensures out == x,", body=body)


class Lean(unittest.TestCase):
    def test_a_statement_that_says_nothing_is_refused(self):
        for statement in ("(n : Nat) : True := trivial", ": ∀ n : Nat, True := by simp", "(n : Nat) : n < 1 → True := by simp",
                          "(a : T) : f a = f a := rfl", "(p : Prop) : p ↔ p := Iff.rfl", "(a b : Nat) (h : a ≤ b) : a ≤ b := h",
                          "(h : False) : 1 = 2 := h.elim", "(a b : Nat) : a < b → a < b := id"):
            with self.subTest(statement):
                self.assertEqual(len(found("", "lean", leans=[(LAWS, f"namespace A\ntheorem t {statement}\nend A\n")])), 1)

    def test_a_statement_that_says_something_is_accepted(self):
        for statement in ("(a b : Nat) (h : a < b) : a ≤ b := by omega", "(a : T) : f a = g a := rfl", ": f = f' := rfl", "(a : T) : f a = f a + 0 := rfl",
                          "(a : T) :\n    (let b := g a; b) = a := rfl", "/- : True -/ (n : Nat) : n = 0 ∨ True ∧ n = n + 0 := by simp",
                          "(p : T → Prop) (h : ∀ a, p a) (a : T) : p a := h a"):
            with self.subTest(statement):
                self.assertEqual(found("", "lean", leans=[(LAWS, f"theorem t {statement}\n")]), [])

    def link(self, theorem, target="def admits (held : Bool) (at : Nat) : Bool := held && at > 0"):
        marked = "// lean-link: door = Laws.admits\n#[inline]\npub open spec fn admits(held: bool, at: u64) -> bool { held && at > 0 }\n"
        return found(marked, "lean", leans=[(LINKS, f"namespace Link.door\n{theorem}\nend Link.door\n"), (LAWS, f"namespace Laws\n{target}\nend Laws\n")])

    def test_a_link_speaks_of_its_function_and_of_every_parameter(self):
        good = "theorem link_admits (held : Bool) (at : Nat) : admits held at = Laws.admits held at := rfl"
        self.assertEqual(self.link(good), [])
        for theorem in (good.replace("(at : Nat)", "(at other : Nat)"), good.replace("admits held at = Laws", "Laws.other held at = Laws"),
                        good.replace("admits held at = Laws.admits held at", "True")):
            with self.subTest(theorem):
                self.assertTrue(self.link(theorem))
        for target in ("def admits (held : Bool) (_at : Nat) : Bool := held", "def admits (held : Bool) (at : Nat) : Bool := held",
                       "def admits (held : Bool) (at : Nat) : Prop := True"):
            with self.subTest(target):
                self.assertEqual([item for item, _ in self.link(good, target)], ["admits"])

    def test_a_hypothesis_may_serve_the_proof_alone(self):
        self.assertEqual(self.link("theorem link_admits (held : Bool) (at : Nat) (h : at > 0) : admits held at = held := by simp [h]"), [])
        self.assertEqual(self.link("theorem link_admits (held : Bool) (at : Nat) (h : at > 0) : admits held at = held := by omega"), [])
        self.assertEqual(len(self.link("theorem link_admits (held : Bool) (at : Nat) (h : at > 0) : admits held at = held := rfl")), 1)

    def test_a_bound_specification_is_a_definition_behind_a_marker(self):
        text = "-- verus: law/src/a.rs says\n-- part of: law/src/a.rs b\ndef says (a : Nat) (b : Nat) : Prop :=\n  a = 1\n"
        self.assertEqual([item for item, _ in found("", "lean", leans=[(LAWS, text)])], ["says"])
        self.assertEqual(found("", "lean", leans=[(LAWS, text.replace("a = 1", "a = b"))]), [])
        self.assertEqual(found("", "lean", leans=[(LAWS, text.split("\n", 2)[2])]), [])


class Register(unittest.TestCase):
    findings = [("trust", PATH, "f", 1, "external_body"), ("control", PATH, "f", 1, "none"), ("control", PATH, "g", 2, "none")]

    def refused(self, *rows, findings=None):
        with tempfile.TemporaryDirectory() as root:
            (Path(root) / "trust.md").write_text("## Digests\n")
            listed = [dict(zip(audit.COLUMNS, row)) for row in rows]
            self.assertEqual(audit.register(audit.render(listed)), sorted(listed, key=lambda row: audit.HAZARDS.index(row["hazard"])))
            return audit.refusals(self.findings if findings is None else findings, listed, root)

    def test_the_register_explains_each_finding(self):
        trust = ("trust", PATH, "accepted", "f", "trust.md#Digests", "SHA-256")
        owed = ("control", PATH, "owed", "f g", "", "no control yet")
        self.assertEqual(self.refused(trust, owed), ([], []))
        for rows in ((trust,), (owed,), (trust, owed[:3] + ("f",) + owed[4:]), (trust[:4] + ("trust.md#Other", "x"), owed), (trust[:4] + ("", "x"), owed),
                     (trust[:4] + ("gone.md#Digests", "x"), owed), (trust[:5] + ("",), owed), (trust[:2] + ("fine",) + trust[3:], owed), (trust, owed, owed)):
            with self.subTest(rows):
                self.assertTrue(self.refused(*rows)[0])

    def test_owing_adds_controls_alone_and_keeps_what_was_judged(self):
        judged = ("control", PATH, "accepted", "f", "", "the law of its caller breaks")
        gone = ("control", "crates/b.rs", "owed", "h", "", "No negative control breaks the promise yet.")
        rows = audit.owe(self.findings, [dict(zip(audit.COLUMNS, row)) for row in (judged, gone)])
        self.assertEqual([(row["path"], row["verdict"], row["items"]) for row in rows], [(PATH, "accepted", "f"), (PATH, "owed", "g")])

    def test_an_accepted_item_must_stand_and_an_owed_one_may_be_paid(self):
        owed = ("control", PATH, "owed", "f", "", "no control yet")
        self.assertEqual(self.refused(owed, findings=[]), ([], [("control", PATH, "f")]))
        self.assertTrue(self.refused(owed[:2] + ("accepted",) + owed[3:], findings=[])[0])

    def test_the_summary_counts_what_is_owed_as_refused(self):
        rows = [dict(zip(audit.COLUMNS, row)) for row in (
            ("control", PATH, "accepted", "f", "", "the law of its caller breaks"), ("control", PATH, "owed", "g paid", "", "no control yet"))]
        self.assertEqual(audit.summed(self.findings, rows, ["the trust row"]), "2 refusals: 1 owed by a row, 1 that no row explains")
        self.assertEqual(audit.summed(self.findings[1:], rows, []), "1 refusals: 1 owed by a row, 0 that no row explains")


if __name__ == "__main__":
    unittest.main()
