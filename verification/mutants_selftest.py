"""Check mutant generation and attribution against a stand-in verifier.

Nothing here runs Verus. The proof runner's self-test runs every case.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mutants import (  # noqa: E402
    Attempt, Source, Survey, Verdict, answered, apply, assess, normal, subsuming, survey,
)


ATTRIBUTED = '''\
use vstd::prelude::*;

/// A comment with `fn fake(x: u8) { x < 1 }` and "a < b".
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (a < b && !stop),
))]
pub fn admits(a: u64, b: u64, stop: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(a < b || a >= b);
    }
    let text: Vec<u8> = other::<u64>("x < 1");
    if stop {
        return false;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant a < b, decreases b - a))]
    while a < b {
        tick(1u64 << 3);
    }
    a < b
}

impl<T: Bound<u8>> Policy for Gate<T> where T: Clone {
    #[cfg(not(verus_keep_ghost))]
    fn native(&self) -> u8 { 1 }

    pub(crate) fn choose(&self, kind: Kind) -> Option<u8> {
        match kind {
            Kind::One => Some(1),
            Kind::Two if self.open => None,
            Kind::Other(value) => Some(value),
        }
    }
}

#[cfg(test)]
mod tests {
    fn helper() -> bool { true }
}
'''

BLOCK = '''\
verus! {
    pub open spec fn model(a: int) -> bool { a < 3 }
    proof fn lemma(a: int) requires a < 3 ensures model(a) { assert(a < 3); }
    pub fn count(limit: u64, kind: Kind) -> (total: u64)
        requires limit < 10,
        ensures match kind { Kind::A => total == limit, _ => total == 0 },
    {
        let ghost before = limit + 1;
        let mut total = 0;
        while total < limit
            invariant total <= limit, match kind { Kind::A => true, _ => false },
            decreases limit - total,
        {
            assert(total + 1 <= limit) by { lemma(total as int); }
            total = total + 1;
            proof { assert(total <= limit); }
        }
        assert forall|i: int| i < 3 implies model(i) by { assert(i < 3); }
        total
    }
}
'''

PAIR = '''\
fn left(a: u8) -> bool {
    a < 1
}
fn right(a: u8) -> bool {
    a > 1
}
'''


def identities(source: Source, key: str) -> list[str]:
    function = next(function for function in source.functions() if function.key == key)
    return [mutant.identity for mutant in source.mutants(function)]


def changed_functions(changed: dict[str, str]) -> dict[str, tuple[int, str]]:
    """The last line of each body of PAIR that an attempt changed."""
    lines = changed["pair.rs"].splitlines()
    return {
        name: (first + 1, "\n".join(lines[first - 1:first + 1]))
        for name, first in (("left", 1), ("right", 4))
        if lines[first - 1:first + 1] != PAIR.splitlines()[first - 1:first + 1]
    }


def failure(name: str, line: int, category: str = "postcondition not satisfied") -> tuple[str, int, str, str]:
    return "pair.rs", line, "assertion failed" if name == "probe" else category, f"pair.rs:{line}"


class Generation(unittest.TestCase):
    def test_only_shipped_executable_functions_are_mutated(self):
        source = Source("a.rs", ATTRIBUTED)
        self.assertEqual([function.key for function in source.functions()], ["admits", "Gate::choose"])
        self.assertEqual([function.key for function in Source("b.rs", BLOCK).functions()], ["count"])

    def test_operators_reach_code_and_never_ghost_code(self):
        self.assertEqual(identities(Source("a.rs", ATTRIBUTED), "admits"), [
            "erase: body => false",
            "erase: body => true",
            "guard: stop => false",
            "guard: stop => true",
            "literal: false => true",
            "guard: a < b => false",
            "relation: a < b => a <= b",
            "statement: tick(1u64 << 3) => {}",
            "literal: 1u64 << 3 => 2u64 << 3",
            "literal: 1u64 << 3 => 1u64 << 4",
            "relation: a < b => a <= b #2",
        ])

    def test_contracts_and_loop_clauses_of_a_verus_block_stay_unchanged(self):
        source = Source("b.rs", BLOCK)
        function, = source.functions()
        self.assertEqual(BLOCK[source.tokens[function.opening].start:].lstrip("{ \n").split("\n")[0],
                         "let ghost before = limit + 1;")
        self.assertEqual(identities(source, "count"), [
            "erase: body => 0",
            "erase: body => 1",
            "literal: let mut total = 0 => let mut total = 1",
            "guard: total < limit => false",
            "relation: total < limit => total <= limit",
            "statement: total = total + 1 => {}",
            "arithmetic: total + 1 => total - 1",
            "literal: total + 1 => total + 2",
        ])

    def test_arms_exchange_only_bodies_that_bind_nothing(self):
        found = identities(Source("a.rs", ATTRIBUTED), "Gate::choose")
        self.assertIn("arm: Some(1) => None", found)
        self.assertIn("guard: self.open => true", found)
        self.assertIn("arm: None => Some(1)", found)
        self.assertIn("arm: Some(value) => Some(1)", found)
        self.assertFalse([name for name in found if name.startswith("arm") and name.endswith("Some(value)")])

    def test_every_edit_preserves_the_line_count(self):
        for name, text in (("a.rs", ATTRIBUTED), ("b.rs", BLOCK)):
            source = Source(name, text)
            for function in source.functions():
                for mutant in [source.probe(function), *source.mutants(function)]:
                    changed = apply({name: text}, [mutant])[name]
                    self.assertNotEqual(changed, text)
                    self.assertEqual(changed.count("\n"), text.count("\n"), mutant.identity)
                    lines = zip(text.splitlines(), changed.splitlines())
                    outside = [number for number, (before, after) in enumerate(lines, 1) if before != after
                               and not function.first_line <= number <= function.last_line]
                    self.assertEqual(outside, [], mutant.identity)

    def test_a_ghost_proof_stops_before_a_unary_tail_and_the_next_method(self):
        for tail in ("!self.held", "*self.flag", "&self.value == other", "-self.value < 0"):
            source = Source("a.rs", """
                impl Gate {
                    fn read(&self, other: &i32) -> bool {
                        #[cfg(verus_keep_ghost)]
                        ::vstd::prelude::proof! { assert(true); }
                        TAIL
                    }
                    fn after(&self) -> bool { self.held }
                }
            """.replace("TAIL", tail))
            methods = source.functions()
            self.assertEqual([f.key for f in methods], ["Gate::read", "Gate::after"], tail)
            self.assertNotIn(methods[0].closing - 1, source.ghost(methods[0]), tail)

    def test_a_comma_in_a_head_ends_no_item(self):
        hidden = "#[cfg(not(verus_keep_ghost))]\n"
        for item in ("impl<K, V> Table<K, V> for Map<K, V> where K: Ord, V: Clone { fn get(&self) -> u8 { 1 } }",
                     "pub(crate) const fn pair<A, B>(a: A, b: B) -> u8 { 1 }", 'unsafe extern "C" fn far<A, B>(a: A) { }',
                     "pub struct Both<A, B> { a: A, b: B }", "struct Pair<A, B>(A, B);", "trait Shown<K, L> {}",
                     "fn native<A, B>(a: A) requires true, a == a, { a }", "pub type Held<K, V> = Map<K, V>;",
                     "static HELD: Map<u8, u8> = Map::new();"):
            source = Source("a.rs", hidden + item + "\nfn after() -> u8 { 2 }\n")
            self.assertEqual(source.words[source.item_end(0, len(source.words))], "fn", item)
            self.assertEqual([f.key for f in source.functions()], ["after"], item)
        for text, last in (("{ #[cfg(test)] a: Map, b: u8 }", ","), ("{ #[cfg(test)] A => return 1, B => 2 }", ","),
                           ("{ #[cfg(test)] pub union: u8, b: u8 }", ","), ("{ #[cfg(test)] f(a, b); g() }", ";")):
            source = Source("a.rs", text)
            self.assertEqual(source.words[source.item_end(1, len(source.words)) - 1], last, text)

    def test_generation_is_reproducible(self):
        for name, text in (("a.rs", ATTRIBUTED), ("b.rs", BLOCK)):
            for function in Source(name, text).functions():
                found = identities(Source(name, text), function.key)
                self.assertEqual(found, identities(Source(name, text), function.key))
                self.assertEqual(len(found), len(set(found)))


class Attribution(unittest.TestCase):
    def survey(self, answer):
        """Run a survey whose verifier refuses the probe wherever it is planted."""
        def attempt(changed):
            found = changed_functions(changed)
            if any("assert(false)" in text for _, text in found.values()):
                return Attempt(failures=[failure("probe", line - 1) for line, _ in found.values()])
            return answer(found)
        survey = Survey({"pair.rs": PAIR}, attempt)
        return survey, *survey.run()

    def test_one_run_carries_one_mutant_of_each_function(self):
        survey, unreached, verdicts = self.survey(
            lambda found: Attempt(failures=[failure(name, line) for name, (line, _) in found.items()]))
        self.assertEqual(unreached, [])
        self.assertEqual({verdict.state for verdict in verdicts}, {"killed"})
        self.assertEqual(len(verdicts), 8)
        self.assertEqual(survey.runs, 5)
        report, problems = assess(survey.functions, unreached, verdicts, {})
        self.assertEqual((report["covered"], report["score"], problems), (2, 1.0, []))

    def test_a_failure_elsewhere_does_not_kill(self):
        """`left` is mutated and only `right` fails: `left` survives its own mutant."""
        _, _, verdicts = self.survey(
            lambda found: Attempt(failures=[failure("right", 5)] if found else []))
        states = {}
        for verdict in verdicts:
            states.setdefault(verdict.mutant.function.key, set()).add(verdict.state)
        self.assertEqual(states, {"left": {"survived"}, "right": {"killed"}})

    def test_a_function_that_accepts_the_probe_is_unreached(self):
        def attempt(changed):
            return Attempt(failures=[failure("probe", 1)] if "assert(false)" in changed["pair.rs"]
                           else [failure("left", 2)])
        survey = Survey({"pair.rs": PAIR}, attempt)
        unreached, verdicts = survey.run()
        self.assertEqual([function.key for function in unreached], ["right"])
        self.assertEqual({verdict.mutant.function.key for verdict in verdicts}, {"left"})
        _, problems = assess(survey.functions, unreached, verdicts, {})
        self.assertEqual(len(problems), 1)
        self.assertIn("pair.rs::right is unreached", problems[0])

    def test_a_failure_other_than_the_planted_one_does_not_reach(self):
        survey = Survey({"pair.rs": PAIR}, lambda _: Attempt(failures=[failure("left", 2), failure("right", 5)]))
        self.assertEqual(len(survey.run()[0]), 2)

    def test_a_compile_error_discards_only_the_mutant_it_names(self):
        def answer(found):
            if "left" in found and "false" in found["left"][1]:
                return Attempt(rejected=[("pair.rs", 2)])
            return Attempt(failures=[failure(name, line) for name, (line, _) in found.items()])
        _, _, verdicts = self.survey(answer)
        self.assertEqual([verdict.mutant.identity for verdict in verdicts if verdict.state == "stillborn"],
                         ["erase: body => false"])
        self.assertEqual(sum(verdict.state == "killed" for verdict in verdicts), 7)

    def test_an_answer_without_a_location_is_never_a_verdict(self):
        for answer in (Attempt(rejected=[]), Attempt(timed_out=True), Attempt(complete=False),
                       Attempt(failures=[failure("left", 2, "Resource limit (rlimit) exceeded"),
                                         failure("right", 5, "Resource limit (rlimit) exceeded")])):
            _, _, verdicts = self.survey(lambda _: answer)
            self.assertEqual({verdict.state for verdict in verdicts}, {"inconclusive"}, answer)


class Answers(unittest.TestCase):
    """The verifier's output as it prints it: JSON on stdout, diagnostics on stderr."""

    def answer(self, stderr, **results):
        results = {"encountered-vir-error": False, "encountered-error": bool(results.get("errors")), **results}
        return answered(json.dumps({"verification-results": results}, indent=2) + "\n" + stderr, Path("/staged"))

    def test_a_broken_contract_is_located_at_the_body_that_breaks_it(self):
        answer = self.answer("""\
error: postcondition not satisfied
  --> area/../src/port.rs:3:9
   |
3  |         ensures out == 1,
   |                 ^^^^^^^^ failed this postcondition
   |
  ::: src/home.rs:20:5
   |
20 | /     fn choose(&self) -> u8 {
21 | |         0
22 | |     }
   | |_____- at the end of the function body

error: aborting due to 1 previous error
""", errors=1)
        self.assertEqual(answer, Attempt(failures=[("src/home.rs", 22, "postcondition not satisfied", "src/port.rs:3")]))

    def test_another_obligation_is_located_where_it_stands(self):
        answer = self.answer("error: assertion failed\n  --> /staged/src/a.rs:7:5\n   |\n7  |     x\n", errors=1)
        self.assertEqual(answer, Attempt(failures=[("src/a.rs", 7, "assertion failed", "src/a.rs:7")]))

    def test_an_answer_that_leaves_an_error_out_is_incomplete(self):
        located = "error: assertion failed\n  --> a.rs:7:5\n"
        self.assertTrue(self.answer(located, errors=1).complete)
        self.assertTrue(self.answer("warning: unused\n  --> a.rs:1:1\n", errors=0).complete)
        for stderr, errors in (("", 1), (located, 0), (located, 2), (located + "error: rlimit\n", 1)):
            self.assertFalse(self.answer(stderr, errors=errors).complete, (stderr, errors))

    def test_a_source_that_does_not_compile_is_rejected_at_its_errors(self):
        stderr = "error[E0308]: mismatched types\n  --> a.rs:7:5\nerror: could not compile\n"
        for output in (stderr, "{ broken\n" + stderr):
            self.assertEqual(answered(output, Path("/staged")), Attempt(rejected=[("a.rs", 7)]))
        self.assertEqual(self.answer(stderr, **{"encountered-vir-error": True}), Attempt(rejected=[("a.rs", 7)]))
        self.assertEqual(answered("", Path("/staged")), Attempt(rejected=[]))


class Registration(unittest.TestCase):
    def outcome(self, accepted):
        """`right` admits its relaxed comparison and refuses everything else."""
        def attempt(changed):
            found = changed_functions(changed)
            if "assert(false)" in changed["pair.rs"]:
                return Attempt(failures=[failure("probe", line - 1) for line, _ in found.values()])
            return Attempt(failures=[failure(name, line) for name, (line, text) in found.items()
                                     if "a >= 1" not in text])
        survey = Survey({"pair.rs": PAIR}, attempt)
        return assess(survey.functions, *survey.run(), accepted)[1]

    def test_a_survivor_needs_a_reason_and_a_reason_needs_a_survivor(self):
        survivor = "relation: a > 1 => a >= 1"
        self.assertEqual(self.outcome({}), [f"pair.rs::right survived mutant `{survivor}`"])
        self.assertEqual(self.outcome({"survivors": {"pair.rs::right": {survivor: "Equivalent."}}}), [])
        self.assertEqual(len(self.outcome({"survivors": {"pair.rs::right": {survivor: " "}}})), 1)
        self.assertEqual(self.outcome({"survivors": {"pair.rs::right": {
            survivor: "Equivalent.", "relation: a > 2 => a >= 2": "Gone."}}}),
            ["pair.rs::right accepts `relation: a > 2 => a >= 2`, which no longer survives"])

    def test_a_registration_that_describes_nothing_is_refused(self):
        survivors = {"pair.rs::right": {"relation: a > 1 => a >= 1": "Equivalent."}}
        for extra in ({"unreached": {"pair.rs": "Bound only."}}, {"unreached": {"pair.rs::left": "External."}},
                      {"unmutated": {"pair.rs::left": "Constructor."}}, {"survivor": {}}):
            self.assertEqual(len(self.outcome({"survivors": survivors, **extra})), 1, extra)


class Report(unittest.TestCase):
    def test_a_survey_reports_its_verdicts_problems_and_redundant_controls(self):
        def attempt(changed):
            found = changed_functions(changed)
            offset = -1 if "assert(false)" in changed["pair.rs"] else 0
            return Attempt(failures=[failure("probe" if offset else name, line + offset)
                                     for name, (line, _) in found.items()])
        control = [{"file": "pair.rs", "find": "a < 1", "replace": "a <= 1"}]
        elsewhere = [{"file": "laws.rs", "find": "a", "replace": "b"}]
        refused = [("pair.rs", 2, "postcondition not satisfied", "pair.rs:2")]
        report = survey({"pair.rs": PAIR}, attempt, {}, {"relaxed": (control, refused), "joint": (elsewhere, refused)})
        self.assertEqual(report["problems"], [])
        self.assertEqual(report["subsumed"], {"relaxed": "left relation: a < 1 => a <= 1"})
        self.assertEqual(len(report["mutants"]), report["killed"])
        json.dumps(report)


class Subsumption(unittest.TestCase):
    CLAUSE = ("postcondition not satisfied", "pair.rs:9")
    TEXT = PAIR.replace("a < 1", "if a < 1 { b(a, 1) } else { false }")

    def subsuming(self, find, replace, refused=None, failures=(CLAUSE,)):
        source = Source("pair.rs", self.TEXT)
        verdicts = [Verdict(mutant, "killed", tuple(failures))
                    for function in source.functions() for mutant in source.mutants(function)]
        found = subsuming(
            self.TEXT, [{"file": "pair.rs", "find": find, "replace": replace}],
            refused or [("pair.rs", 2, *self.CLAUSE)], verdicts)
        return found and found.identity

    def test_the_same_code_is_subsumed_however_it_is_written(self):
        self.assertEqual(self.subsuming("if a < 1", "if a <= 1"), "relation: a < 1 => a <= 1")
        self.assertEqual(self.subsuming("if a < 1", "if false && a < 1"), "guard: a < 1 => false")

    def test_a_finer_edit_must_meet_every_refusing_obligation(self):
        self.assertEqual(self.subsuming("b(a, 1)", "c(2)"), "literal: b(a, 1) => b(a, 2)")
        other = ("pair.rs", 2, "assertion failed", "pair.rs:3")
        self.assertIsNone(self.subsuming("b(a, 1)", "c(2)", [("pair.rs", 2, *self.CLAUSE), other]))
        self.assertIsNone(self.subsuming("b(a, 1)", "c(2)", failures=[other[2:]]))

    def test_an_edit_no_mutant_makes_is_kept(self):
        self.assertIsNone(self.subsuming("b(a, 1)", "c(a, 1)"))

    def test_a_control_of_a_signature_or_another_function_is_kept(self):
        self.assertIsNone(self.subsuming("fn left(a: u8)", "fn left(a: u16)"))
        self.assertIsNone(self.subsuming("if a < 1", "if a <= 1", [("laws.rs", 2, *self.CLAUSE)]))
        self.assertIsNone(self.subsuming("if a < 1", "if a <= 1", [("pair.rs", 5, *self.CLAUSE)]))

    def test_a_disabled_disjunction_is_not_false(self):
        self.assertEqual(normal("if false && a || b { }".split()), tuple("if false && a || b { }".split()))
        self.assertEqual(normal("if false && a && b { }".split()), tuple("if false { }".split()))


def run_selftest() -> None:
    suite = unittest.defaultTestLoader.loadTestsFromModule(__import__(__name__))
    result = unittest.TextTestRunner(verbosity=0).run(suite)
    if not result.wasSuccessful() or not result.testsRun:
        raise SystemExit("mutant selftest failed")


if __name__ == "__main__":
    run_selftest()
