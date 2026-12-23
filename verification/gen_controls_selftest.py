#!/usr/bin/env python3
"""Fixtures for gen_controls.py: what it edits, what it doubts, and what it writes. Runs no verifier.

The three repositories carry the same file. Keep the copies identical.
"""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gen_controls as g

SPEC = "#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == {spec}))]\n"


def fn(text: str, spec: str = "wanted()", head: str | None = None) -> str:
    return (SPEC.format(spec=spec) if head is None else head) + text


class Fixture(unittest.TestCase):
    SOURCE = "src/rule.rs"

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()

    def write(self, name: str, text: str) -> Path:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        return path

    def area(self, source: str, controls: dict | None = None, counted: bool = False, flags: list | None = None):
        """An area of RTDB, or of Logkeeper when its runner counts diagnostics."""
        self.write(self.SOURCE, source)
        self.write("verification/verus/rule/proof.rs", '#[path = "../../../src/rule.rs"]\nmod rule;\n')
        manifest = {"summary": "s", "flags": flags or [], "controls": controls or {}}
        if counted:
            self.write("verification/verus/run.py", "")
            manifest["min_verified_functions"] = 4
        self.write("verification/verus/rule/area.json", json.dumps(manifest, indent=2) + "\n")

    def make(self, source: str, per: int = 9, missing: bool = False, **area) -> list[g.Candidate]:
        self.area(source, **area)
        return self.read(per, missing)

    def read(self, per: int = 9, missing: bool = False) -> list[g.Candidate]:
        self.maker = g.Synthesizer(self.root, per)
        # git lists these files in a checkout.
        self.maker.partial = g.PARTIAL | g.requiring(path.read_text() for path in self.root.glob("src/*.rs"))
        return self.maker.run(self.maker.files(), missing, None, 1)

    def one(self, found: list[g.Candidate], kind: str) -> g.Candidate:
        (match,) = [candidate for candidate in found if candidate.kind == kind]
        return match

    def edit(self, candidate: g.Candidate) -> tuple[str, str]:
        mutation = candidate.control["mutate"][0]
        return mutation["find"], mutation["replace"]


class Decisions(Fixture):
    def test_a_check_is_omitted(self):
        found = self.make(fn("fn admit(x: u8) -> Result<u8, E> {\n    if x == 3 { return Err(E); }\n    Ok(x)\n}\n"))
        check = self.one(found, "check")
        self.assertEqual(self.edit(check), ("if x == 3 { return Err(E); }", "if false && x == 3 { return Err(E); }"))
        self.assertEqual(check.doubts, [])
        self.assertEqual(check.control["expect"],
                         [{"file": self.SOURCE, "function": "admit", "category": g.POSTCONDITION}])

    def test_an_omitted_check_keeps_its_disjunction_together(self):
        found = self.make(fn("fn admit(a: bool, b: bool) -> bool {\n    if a || b { return false; }\n    true\n}\n"))
        self.assertIn("if false && (a || b) {", {self.edit(c)[1].split(" return")[0] for c in found if c.kind == "check"})

    def test_each_conjunct_is_dropped_once(self):
        found = self.make(fn("fn all(a: bool, b: bool, c: bool) -> bool {\n    a && b && c\n}\n"))
        self.assertEqual({self.edit(c)[1] for c in found if c.kind == "conjunct"}, {"b && c", "a && c", "a && b"})

    def test_a_binding_condition_keeps_its_scrutinee(self):
        found = self.make(fn("fn has(a: Option<u8>, b: bool) -> bool {\n    if let Some(_) = a && b { true } else { false }\n}\n"))
        self.assertEqual({self.edit(c)[1] for c in found if c.kind == "conjunct"},
                         {"if let Some(_) = a { true } else { false }"})

    def test_comparisons_and_verdicts(self):
        found = self.make(fn("fn runs(now: u64, until: u64) -> bool {\n    now < until\n}\n") + "\n"
                          + fn("fn same(a: u8, b: u8) -> bool {\n    a == b\n}\n") + "\n"
                          + fn("fn known(k: Kind) -> bool {\n    match k { Kind::A => true, Kind::B => unknown(k) }\n}\n"))
        self.assertEqual(self.edit(self.one(found, "bound")), ("now < until", "now <= until"))
        self.assertEqual(self.edit(self.one(found, "inverted")), ("a == b", "a != b"))
        self.assertIn("Kind::A => false", self.edit(self.one(found, "verdict"))[1])

    def test_a_constant_answer_keeps_the_statements_before_it(self):
        found = self.make(fn("fn name(k: Kind) -> Option<u8> {\n    let key = k.key();\n    proof! { lemma(key); }\n"
                             "    if key.odd() { }\n    key.first()\n}\n"))
        self.assertEqual(self.edit(self.one(found, "constant")), ("key.first()", "None"))
        self.assertEqual(self.edit(self.make(fn("fn odd(k: Kind) -> bool {\n    matches!(k, Kind::Odd)\n}\n"))[0]),
                         ("matches!(k, Kind::Odd)", "true"))
        self.assertEqual([c.kind for c in self.make(fn("fn all(a: bool, b: bool) -> bool { a && b }\n"), controls={
            "c": {"mutate": [{"file": self.SOURCE, "find": "{ a && b }", "replace": "{ true }"}], "expect": []}})],
            ["conjunct", "conjunct"])

    def test_a_shift_is_no_comparison(self):
        found = self.make(fn("fn high(a: u64) -> bool {\n    let b = a >> 30u64;\n    same(b)\n}\n"))
        self.assertEqual({c.kind for c in found} - {"constant"}, set())

    def test_an_arm_keeps_its_comma_and_an_array_its_length(self):
        found = self.make(fn("fn f(k: Kind) -> u8 {\n    match k {\n        Kind::A => { 1 }\n        Kind::B => 2,\n    }\n}\n"))
        self.assertIn("Kind::A => 2,", self.edit(found[0])[1])
        for result in ("&[u8; 4]", "&Vec<u8>"):
            self.assertEqual(self.make(fn(f"fn f(&self) -> {result} {{ &self.0 }}\n")), [])
        found = self.make(fn("fn f(k: Kind) -> u8 {\n    let n = match k {\n        Kind::A => 1,\n"
                             "        Kind::B => return 2,\n    };\n    n\n}\n"))
        self.assertNotIn("Kind::A => return 2", str([self.edit(c) for c in found]))

    def test_a_field_keeps_its_name(self):
        found = self.make(fn("fn both(a: S, b: S) -> S {\n    S { holds: a.holds && b.holds }\n}\n"))
        self.assertEqual({self.edit(c)[1] for c in found if c.kind == "conjunct"},
                         {"S { holds: a.holds }", "S { holds: b.holds }"})

    def test_a_case_is_named(self):
        found = self.make(fn("fn code(k: Kind) -> u8 {\n    match k {\n        Kind::A => 1,\n        Kind::B => 2,\n    }\n}\n"))
        self.assertEqual(found[0].control["defect"], "`code` answers `2` where it must answer `1` for `Kind::A`.")
        self.assertEqual(found[0].name, "code_confuses_kind_a")

    def test_a_limit_moves_by_one(self):
        found = self.make(fn("fn few(n: usize) -> bool {\n    n <= 16\n}\n"), per=20)
        self.assertEqual(self.edit(self.one(found, "limit") if any(c.kind == "limit" for c in found)
                                   else self.one(found, "bound"))[0], "n <= 16")

    def test_ghost_code_and_contracts_stay(self):
        found = self.make(fn("fn runs(now: u64, until: u64) -> bool {\n    proof! { assert(now < until || true); }\n"
                             "    now < until\n}\n", "(now < until)"))
        self.assertTrue(found)
        for candidate in found:
            find, replace = self.edit(candidate)
            self.assertNotIn("ensures", find)
            self.assertEqual("proof!" in find, "proof!" in replace)


class Doubts(Fixture):
    def doubts(self, source: str, kind: str, **area) -> str:
        # Another edit without a doubt would be preferred to this one.
        edits = g.Body.edits
        with mock.patch.object(g.Body, "edits", lambda body: (edit for edit in edits(body) if edit.kind == kind)):
            return "; ".join(self.one(self.make(source, **area), kind).doubts)

    def test_a_weak_contract_promises_no_refusal(self):
        head = "#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> now < until))]\n"
        self.assertIn("no postcondition says", self.doubts(
            fn("fn runs(now: u64, until: u64) -> bool {\n    now < until\n}\n", head=head), "bound"))

    def test_the_two_sides_of_a_minimum_agree_at_the_bound(self):
        self.assertIn("equal there", self.doubts(
            fn("fn least(a: u64, b: u64) -> u64 {\n    if a < b { a } else { b }\n}\n"), "bound"))

    def test_the_two_sides_are_compared_through_casts_and_bindings(self):
        for body in ("if bound < MAX as i128 { bound as i64 } else { MAX }",
                     "if a.0 < b.0 { b } else { a }",
                     "match a { Some(c) if c < b => Some(c), _ => Some(b) }",
                     "match a { None => b, Some(x) => match b { None => a, Some(y) => if x < y { a } else { b } } }"):
            with self.subTest(body):
                self.assertIn("equal there", self.doubts(fn(f"fn first(a: T, b: T) -> T {{\n    {body}\n}}\n"), "bound"))

    def test_a_side_beside_another_answer_shows_the_bound(self):
        for body in ("if a <= b { Some(a) } else { None }", "match b { b if a < b => Some(a), _ => None }"):
            with self.subTest(body):
                self.assertNotIn("equal there", self.doubts(
                    fn(f"fn f(a: u8, b: u8) -> Option<u8> {{\n    {body}\n}}\n"), "bound"))

    def test_a_bound_after_an_equality(self):
        self.assertIn("tells the two sides apart", self.doubts(fn(
            "fn f(a: u8, b: u8) -> bool {\n    if a != b { a < b } else { true }\n}\n"), "bound"))

    def test_a_trait_and_a_second_definition(self):
        inside = "impl PartialOrd for A {\n" + fn("fn same(&self, b: u8) -> bool { b == 1 }\n") + "}\n"
        self.assertIn("the trait", self.doubts(inside, "inverted"))
        self.assertNotIn("the trait", self.doubts(inside.replace(" PartialOrd for", ""), "inverted"))
        spec = "verus! { spec fn same(b: u8) -> bool; }\n" + fn("fn same(b: u8) -> bool { b == 1 }\n")
        self.assertIn("has this name", self.doubts(spec, "inverted", counted=True))

    def test_a_negation_and_a_shift_are_arithmetic(self):
        for rest in ("-(size as i128)", "size >> width"):
            with self.subTest(rest):
                self.assertIn("arithmetic", self.doubts(
                    fn(f"fn f(size: i128, width: u32) -> i128 {{\n    if size == 9 {{ return 0; }}\n    {rest}\n}}\n"), "check"))

    def test_what_follows_the_edit_can_fail_first(self):
        text = "fn step(x: u64, y: u64) -> u64 {\n    if x == y { return 0; }\n    @\n}\n"
        for rest, doubt in {"x - y": "arithmetic", "table[x]": "index", "rows.unwrap()": "precondition",
                            "take(x)": "take"}.items():
            source = fn(text.replace("@", rest))
            if "take" in rest:
                source += "\n#[verus_spec(requires x > 0)]\nfn take(x: u64) -> u64;\n"
            with self.subTest(rest):
                self.assertIn(doubt, self.doubts(source, "check"))

    def test_arithmetic_before_the_edit_is_no_doubt(self):
        self.assertEqual("", self.doubts(
            fn("fn over(x: u64, y: u64) -> bool {\n    let sum = x + y;\n    sum == 9\n}\n"), "inverted"))

    def test_a_loop_fails_its_invariant(self):
        self.assertIn("loop", self.doubts(
            fn("fn f(x: u64, y: u64) -> bool {\n    while more() { }\n    x == y\n}\n"), "inverted"))

    def test_a_counting_runner_doubts_two_postconditions_or_exits(self):
        two = "#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == a(), out == b()))]\n"
        body = "fn same(a: u8, b: u8) -> bool {\n    a == b\n}\n"
        self.assertEqual("", self.doubts(fn(body, head=two), "inverted"))
        self.assertIn("2 postconditions", self.doubts(fn(body, head=two), "inverted", counted=True))
        early = "fn same(a: u8, b: u8) -> bool {\n    if a == b { return true; }\n    false\n}\n"
        self.assertIn("2 exits", self.doubts(fn(early), "inverted", counted=True))
        self.assertEqual("", self.doubts(fn(body), "inverted", counted=True))

    def test_a_signature_that_a_line_based_runner_misses(self):
        split = "#[cfg_attr(\n    verus_keep_ghost,\n    verus_spec(out => ensures out == wanted())\n)]\n"
        self.assertIn("form of its first lines", self.doubts(
            fn("fn same(a: u8, b: u8) -> bool {\n    a == b\n}\n", head=split), "inverted"))


class Coverage(Fixture):
    SAME = "fn same(a: u8, b: u8, c: bool) -> bool {\n    a == b && c\n}\n"
    CONTROL = {"other": {"mutate": [{"file": Fixture.SOURCE, "find": "a == b", "replace": "a != b"}],
                         "expect": [{"file": Fixture.SOURCE, "function": "same", "category": g.POSTCONDITION}]}}

    def test_missing_only_leaves_a_controlled_function(self):
        self.assertEqual(self.make(fn(self.SAME), missing=True, controls=self.CONTROL), [])

    def test_a_controlled_decision_is_not_edited_again(self):
        found = self.make(fn(self.SAME), controls=self.CONTROL)
        self.assertEqual({candidate.kind for candidate in found} & {"inverted"}, set())
        self.assertIn("a == b", {self.edit(candidate)[1].strip() for candidate in found})

    def test_functions_without_a_checked_promise_are_left(self):
        trusted = "#[verifier::external_body]\n" + fn(self.SAME)
        bare = self.SAME.replace("same", "bare")
        weak = "#[cfg_attr(verus_keep_ghost, verus_spec(requires c))]\n" + self.SAME.replace("same", "weak")
        self.assertEqual(self.make("\n".join((trusted, bare, weak))), [])

    def test_a_module_that_the_flags_leave_out_is_not_controlled(self):
        self.assertEqual(self.make(fn(self.SAME), flags=["--verify-module", "laws"]), [])
        self.assertTrue(self.make(fn(self.SAME), flags=["--verify-module", "rule"]))

    def test_verus_macro_functions(self):
        text = "verus! {\nspec fn s(a: u8) -> bool { a == 1 }\nfn f(a: u8) -> (out: bool)\n    ensures out == s(a),\n{\n    a == 1\n}\n}\n"
        found = self.make(text)
        self.assertEqual({candidate.function for candidate in found}, {"f"})
        self.assertEqual(self.one(found, "inverted").doubts, [])

    def test_twins_and_names(self):
        twins = "impl A {\n" + fn("fn same(a: u8) -> bool { a == 1 }\n") + "}\nimpl B {\n" \
            + fn("fn same(a: u8) -> bool { a == 2 }\n") + "}\n"
        found = self.make(twins, counted=True, per=1)
        self.assertTrue(all(any("has this name" in doubt for doubt in candidate.doubts) for candidate in found))
        self.assertEqual(len({candidate.name for candidate in found}), 2)


class Anchors(Fixture):
    def test_every_find_occurs_once_and_changes_one_body(self):
        body = "    if a == b { return false; }\n    a == b\n}\n"
        source = "\n".join(fn(f"fn {name}(a: u8, b: u8) -> bool {{\n{body}") for name in ("one", "two"))
        found = self.make(source)
        self.assertTrue(found)
        for candidate in found:
            find, replace = self.edit(candidate)
            self.assertEqual(g.occurrences(source, find), 1)
            other = {"one": "two", "two": "one"}[candidate.function]
            at = source.index(f"fn {other}")
            self.assertIn(source[at:source.index("}\n", source.index("a == b\n", at)) + 2],
                          source.replace(find, replace, 1))

    def test_overlapping_occurrences_count(self):
        self.assertEqual(g.occurrences("aaa", "aa"), 2)


class Registries(Fixture):
    def test_area_keeps_every_other_byte(self):
        self.area(fn("fn runs(now: u64, until: u64) -> bool {\n    now < until\n}\n"), counted=True)
        path = self.root / "verification/verus/rule/area.json"
        old = '{\n  "flags": [], "min_verified_functions": 4,\n  "controls": {\n    "a": {"mutate": [],\n "expect": []}\n  },\n  "z": "\\u00e9"\n}\n'
        path.write_text(old)
        found = self.read(1)
        g.register(self.root, found)
        new = path.read_text()
        head, tail = old.split('"expect": []}')
        self.assertTrue(new.startswith(head) and new.endswith(tail))
        control = json.loads(new)["controls"][found[0].name]
        self.assertEqual(control["min_verified_functions"], 3)
        self.assertEqual(self.read(1, missing=True), [])

    def test_an_empty_or_absent_object(self):
        for text in ("{}\n", '{"controls": {}}\n', '{"flags": []}\n'):
            with self.subTest(text):
                self.assertEqual(json.loads(g.insert(text, ("controls",), {"a": {"b": 1}}))["controls"], {"a": {"b": 1}})
        self.assertEqual(json.loads(g.insert("{}\n", (), {"a": {}})), {"a": {}})

    def test_bijection_units_and_crates(self):
        same = fn("pub fn same(a: u8, b: u8) -> bool {\n    a == b\n}\n")
        self.write("crates/unit/src/rule.rs", same)
        self.write("crates/whole/src/deep/rule.rs", same)
        self.write("crates/whole/src/lib.rs", "mod deep;\n")
        self.write("crates/whole/src/deep/mod.rs", "mod rule;\n")
        self.write("crates/whole/Cargo.toml", '[package]\nname = "whole-crate"\n[package.metadata.verus]\nverify = true\n')
        self.write("verification/verus/in_place_controls.json", json.dumps({"crates": {"crates/whole": {}}}, indent=2))
        self.write("verification/verus/support_modules.json", "{}")
        self.write("verification/verus/holds/units/rule/proof.rs", "fn main() {}\n")
        self.write("verification/verus/holds/area.json", json.dumps({"units": {"rule": {
            "harness": "verification/verus/holds/units/rule/proof.rs",
            "flags": ["--verify-module", "production"],
            "model_modules": [{"name": "production", "source": "crates/unit/src/rule.rs"}]}}}))
        found = self.read(1)
        g.register(self.root, found)
        area = json.loads((self.root / "verification/verus/holds/controls.json").read_text())
        (control,) = area.values()
        self.assertEqual((control["unit"], control["mutate"][0]["file"]), ("rule", "crates/unit/src/rule.rs"))
        (body,) = json.loads((self.root / "verification/verus/in_place_controls.json").read_text())[
            "crates"]["crates/whole"].values()
        self.assertEqual(body, {"item": "whole_crate::deep::rule::same", "file": "crates/whole/src/deep/rule.rs",
                                "declaration": "same", "find": "    a == b".strip(), "replace": "a != b"})

    def test_what_verus_does_not_see_is_left(self):
        gate = 'cfg(any(not(verus_keep_ghost), feature = "verus"))'
        for name, text in {
            "lib.rs": f"#[{gate}]\nmod gated;\nmod open;\n",
            "stray.rs": fn("fn s(a: u8) -> bool { a == 1 }\n"),
            "gated.rs": fn("fn g(a: u8) -> bool { a == 1 }\n"),
            "open.rs": '#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), '
                       "verus_spec(out => ensures out == w()))]\nfn o(a: u8) -> bool { a == 1 }\n",
        }.items():
            self.write(f"crates/c/src/{name}", text)

        def names() -> set[str]:
            maker = g.Synthesizer(self.root)
            maker.partial = set()
            return {candidate.function for candidate in maker.run(maker.files(), False, None, 1)}

        self.write("verification/verus/c/proof.rs", '#[path = "../../../crates/c/src/lib.rs"]\nmod c;\n')
        self.write("verification/verus/c/area.json", '{"flags": [], "controls": {}}')
        self.assertEqual(names(), {"o"})
        self.write("crates/c/Cargo.toml", '[package]\nname = "c"\n[package.metadata.verus]\nverify = true\n')
        self.write("verification/verus/support_modules.json", "{}")
        self.write("verification/verus/c/area.json", '{"units": {}}')
        for registered, expected in (({"crates/c": {}}, {"g"}), ({}, set())):
            self.write("verification/verus/in_place_controls.json", json.dumps({"crates": registered}))
            self.assertEqual(names(), expected)

    def test_since_reads_only_what_changed(self):
        first = fn("fn one(a: u8) -> bool {\n    a == 1\n}\n")
        self.area(first)
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        subprocess.run(["git", "add", "."], cwd=self.root, check=True)
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false",
                        "commit", "-qnm", "t"], cwd=self.root, check=True)
        self.write(self.SOURCE, first + "\n" + fn("fn two(a: u8) -> bool {\n    a == 2\n}\n"))
        maker = g.Synthesizer(self.root)
        self.assertEqual({c.function for c in maker.run(maker.files(), False, "HEAD", 1)}, {"two"})


if __name__ == "__main__":
    unittest.main()
