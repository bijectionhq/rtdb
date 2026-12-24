"""Controls of shell_audit.py: what each measure counts and leaves out, and what the gate refuses.

    python3 -B -m unittest test_shell_audit    (in this directory)
"""

import contextlib
import io
import tempfile
import unittest
from pathlib import Path

import census
import shell_audit
from shell_audit import CEILING, Shell


def measured(body: str) -> dict:
    return shell_audit.measure(census.blank("{" + body + "}"))


def shell(item: str, score: int, path="a/src/lib.rs", crate="a") -> Shell:
    return Shell(path=path, line=1, item=item, crate=crate, score=score, branches=score, swallowed=0, waits=0, loc=1,
                 review="r")


class Branches(unittest.TestCase):
    def counts(self, expected: int, body: str):
        self.assertEqual(measured(body)["branches"], expected, body)

    def test_straight_code_has_none(self):
        self.counts(0, "let a = self.b(c).await?; Ok(Thing { a, d: &e })")

    def test_each_keyword_counts(self):
        self.counts(1, "if a { b() } else { c() }")
        self.counts(2, "if a { b() } else if c { d() } else { e() }")
        self.counts(1, "while let Some(x) = next() { f(x); }")
        self.counts(1, "for x in xs { f(x); }")
        self.counts(1, "let Some(x) = y else { return };")
        self.counts(1, "g(matches!(x, A | B))")

    def test_a_match_counts_its_own_arms(self):
        self.counts(1, "match a { _ => b() }")
        self.counts(1, "match a { X => b(), Y => c() }")
        self.counts(3, "match a { X => 1, Y => 2, Z => 3, _ => 4 }")
        self.counts(3, "match a { X => match b { P => 1, Q => 2 }, Y => 2, Z => 3 }")
        self.counts(2, "match a { X if b => 1, _ => 2 }")

    def test_a_select_counts_its_arms(self):
        self.counts(2, "tokio::select! { a = f() => g(a), b = h() => k(b), _ = stop => {} }")

    def test_an_operator_is_no_closure_and_no_reference(self):
        self.counts(3, "a && b || c() && d")
        self.counts(0, "f(|| b); let g = || c; let h = move || d; let r = &&e; k(&&m)")

    def test_a_condition_given_to_a_library_call_counts(self):
        self.counts(4, "a.filter(|x| p(x)); b.then_some(c); d.map_or(e, f); g.is_some_and(|x| h(x))")
        self.counts(0, "a.map(f).collect::<Vec<_>>()")

    def test_types_comments_and_text_do_not_count(self):
        self.counts(0, "let f: Box<dyn for<'a> Fn(&'a u8)> = g; /* if a && b */ h(\"if x || y\"); // match a {")

    def test_a_nested_function_or_ghost_block_is_not_counted(self):
        self.counts(1, "fn inner(a: bool) -> u8 { if a { 1 } else { 2 } } if b { inner(c) }")
        self.counts(0, "proof { if a { lemma(); } } f()")
        self.counts(0, "impl From<A> for B { } f()")


    def test_a_planted_bug_alone_is_skipped_and_nothing_beside_it(self):
        planted = 'logkeeper_contract::planted!("a_bug")'
        self.counts(0, f"if {planted} {{ if x {{ return Ok(()); }} }} f()")
        self.counts(1, f"let a = if {planted} {{ None }} else {{ g()? }}; f(a)")
        self.counts(2, f"if {planted} || b {{ f() }}")
        for counted in (f"if !{planted} {{ f() }}", f"if ({planted}) {{ f() }}", f"if {planted} == b {{ f() }}",
                        'if fault_sites::planted!("a_bug") { f() }', 'if planted!("a_bug") { f() }',
                        'if logkeeper_contract::buggify!("a_site") { f() }', "if logkeeper_contract::planted!(name) { f() }"):
            self.counts(1, counted)
        self.counts(2, f"if {planted} && b {{ f() }}")
        self.counts(2, f"if a {{ f() }} else if {planted} {{ g() }}")

    def test_the_macro_must_be_the_literal_false(self):
        head = '#[cfg(not(feature = "buggify"))]\n#[macro_export]\nmacro_rules! planted {\n    ($name:literal) => {\n        '
        source = head + ("false\n    };\n}\n#[cfg(feature = \"buggify\")]\n#[macro_export]\nmacro_rules! planted {\n"
                         "    ($name:literal) => { $crate::fault_sites::planted!($name) };\n}\n")
        self.assertTrue(shell_audit.planted_is_false(source))
        for changed in (source.replace(head + "false", head + "true"), source.replace(head + "false", head + "armed()"),
                        source.replace(head, head.replace("not(feature", "not(target_os")),
                        source + "\nmacro_rules! planted { () => { true } }"):
            self.assertFalse(shell_audit.planted_is_false(changed))


class OtherMeasures(unittest.TestCase):
    def test_what_may_drop_an_error(self):
        for body in ("a.unwrap_or(b)", "a.unwrap_or_default()", "a.unwrap_or_else(|_| b)", "a.ok()", "let _ = a();",
                     "let _: R = a();", "f(); _ = a();", "g(Err(_))"):
            self.assertEqual(measured(body)["swallowed"], 1, body)

    def test_what_drops_none(self):
        for body in ("a?", "let _guard = a();", "a.unwrap()", "a.ok_or(b)?", "select! { x = y => {}, _ = stop => {} }",
                     "a.lock().unwrap_or_else(std::sync::PoisonError::into_inner)"):
            self.assertEqual(measured(body)["swallowed"], 0, body)

    def test_waits(self):
        self.assertEqual(measured("loop { f(); clock.sleep(d).await; }")["waits"], 1)
        self.assertEqual(measured("while retry { loop { sleep(d); } }")["waits"], 1)
        self.assertEqual(measured("timeout(d, f()).await")["waits"], 1)
        self.assertEqual(measured("loop { f(); }")["waits"], 0)
        self.assertEqual(measured("loop { backoff(); } sleep(d).await")["waits"], 2)

    def test_loc_and_score(self):
        lines = "\n// a word\n\n" + "f();\n" * 20
        self.assertEqual(measured(lines)["loc"], 20)
        self.assertEqual(measured(lines)["score"], 2)
        self.assertEqual(measured("if a { let _ = b(); } timeout(d, e)")["score"], 1 + 2 + 3)


SOURCE = """
struct A; trait T { fn given(&self) { if a { b() } } }
impl<X: Into<Y>> T for m::A<X> where X: Fn() -> u8 { fn listed(&self) { while a { b(); } } }
fn listed() { f() }
fn not_listed() { if a { b() } }
#[cfg(test)] mod tests { fn listed() { if a { b() } } }
"""


class Reading(unittest.TestCase):
    def found(self, reviews):
        return {s.item: s.branches for s in shell_audit.file_shells("p.rs", SOURCE, reviews, "p")}

    def test_only_reviewed_functions_are_read(self):
        self.assertEqual(self.found({"listed": "r", "given": "r"}), {"T::given": 1, "A::listed": 1, "listed": 0})

    def test_a_review_of_a_file_reads_each_function(self):
        self.assertEqual(set(self.found({"*": "r"})), {"T::given", "A::listed", "listed", "not_listed"})


class Gate(unittest.TestCase):
    def refused(self, found, budgets):
        return shell_audit.refusals(found, {("a/src/lib.rs", i): (n, "r") for i, n in budgets.items()})

    def test_a_thin_shell_needs_no_row(self):
        self.assertEqual(self.refused([shell("f", CEILING)], {}), [])

    def test_a_new_fat_shell_is_refused(self):
        self.assertIn("above the ceiling", self.refused([shell("f", CEILING + 1)], {})[0])

    def test_a_waived_shell_may_shrink_and_not_grow(self):
        self.assertEqual(self.refused([shell("f", CEILING + 4)], {"f": CEILING + 5}), [])
        self.assertIn("grew", self.refused([shell("f", CEILING + 6)], {"f": CEILING + 5})[0])

    def test_the_worst_of_one_address_counts(self):
        self.assertIn("grew", self.refused([shell("f", 0), shell("f", CEILING + 6)], {"f": CEILING + 5})[0])

    def test_a_row_that_no_shell_needs_is_refused(self):
        self.assertIn("no reviewed shell", self.refused([], {"f": CEILING + 5})[0])
        self.assertIn("the row goes", self.refused([shell("f", CEILING)], {"f": CEILING + 5})[0])

    def test_tighten_only_lowers_and_drops(self):
        found = [shell("less", CEILING + 1), shell("more", CEILING + 9), shell("thin", 0), shell("new", CEILING + 9)]
        budgets = {("a/src/lib.rs", i): (CEILING + 5, "r") for i in ("less", "more", "thin", "gone")}
        self.assertEqual(shell_audit.tightened(found, budgets),
                         {("a/src/lib.rs", "less"): (CEILING + 1, "r"), ("a/src/lib.rs", "more"): (CEILING + 5, "r")})

    def test_a_capped_shell_may_not_grow_below_the_ceiling(self):
        facts = "Facts { a: matches!(e, A | B), b: r.is_some_and(f), c: r.map_or(0, g) }"
        for body, refused in ((facts, 0), ("if r { f() } " + facts, 1)):
            grown = shell("facts", measured(body)["score"])
            self.assertLessEqual(grown.score, CEILING)
            found = self.refused([grown], {"facts": 3})
            self.assertEqual(len(found), refused, body)
            self.assertEqual(self.refused([grown], {}), [])
        self.assertIn("above its cap of 3", found[0])

    def test_a_cap_leaves_the_lines_out(self):
        long = Shell("a/src/lib.rs", 1, "f", "a", score=4, branches=3, swallowed=0, waits=0, loc=12, review="r")
        self.assertEqual(self.refused([long], {"f": 3}), [])
        short = Shell("a/src/lib.rs", 1, "f", "a", score=4, branches=4, swallowed=0, waits=0, loc=9, review="r")
        self.assertIn("above its cap", self.refused([short], {"f": 3})[0])
        self.assertIn("above its cap", self.refused([long, short], {"f": 3})[0])

    def test_a_cap_whose_function_is_gone_is_refused_and_tighten_keeps_it(self):
        self.assertIn("caps one", self.refused([shell("other", 0)], {"f": 0})[0])
        budgets = {("a/src/lib.rs", i): (n, "r") for i, n in (("f", 0), ("g", 5), ("h", 2))}
        kept = shell_audit.tightened([shell("g", 3), shell("h", 4)], budgets)
        self.assertEqual({item: n for (_, item), (n, _) in kept.items()}, {"f": 0, "g": 3, "h": 2})

    def test_the_register_is_read_back_and_a_bad_row_stops_the_gate(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "b.tsv"
            budgets = {("p.rs", "T::f"): (11, "a \"quoted\" reason")}
            shell_audit.write_budgets(budgets, path)
            self.assertEqual(shell_audit.read_budgets(path), budgets)
            text = path.read_text()
            for bad in (text + "p.rs\tT::f\t12\tr\n", text + "q.rs\tf\tmany\tr\n", text + "q.rs\tf\t12\t\n", "a\tb\n"):
                path.write_text(bad)
                with self.assertRaises(SystemExit):
                    shell_audit.read_budgets(path)

    def test_crates_are_ranked_by_their_fat_shells(self):
        rows = shell_audit.by_crate([shell("f", CEILING, crate="b"), shell("g", CEILING, crate="b"),
                                     shell("h", CEILING + 1, crate="c")])
        self.assertEqual([(r["crate"], r["shells"], r["above_ceiling"]) for r in rows], [("c", 1, 1), ("b", 2, 0)])

    def test_a_part_of_the_tree_cannot_be_checked(self):
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            shell_audit.main(["a/", "--check"])


if __name__ == "__main__":
    unittest.main()
