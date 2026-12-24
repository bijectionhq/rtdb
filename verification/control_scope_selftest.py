"""Check how a control's scope is chosen and judged. Nothing here runs Verus.

This file is the same in Bijection, RTDB and Logkeeper. Change all three.
"""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from control_scope import (  # noqa: E402
    CRATE, Harness, Scope, climb, layout, places, rust_texts, shared_threads, split,
)


TEXTS = {
    "area/proof.rs": '''\
#[path = "../src/step.rs"]
mod step;
#[path = "../src/caller.rs"]
pub(crate) mod caller;
mod laws;
#[cfg(test)]
mod absent;
#[cfg(not(verus_keep_ghost))]
mod native { fn step() {} }
mod nested {
    #[path = "../../src/inner.rs"]
    mod inner;
    fn at_nested() {}
}
fn at_root() -> u8 { 7 }
''',
    "area/laws.rs": 'include!("more.rs");\nmod below;\nproof fn law(a: u8) ensures a == a {}\nproof fn other() {}\n',
    "area/more.rs": "proof fn included() {}\n",
    "area/absent.rs": "fn gone() {}\n",
    "src/step.rs": '''\
// mod commented;
#[verus_spec(out => ensures out == (a < 9))]
pub fn step(a: u8) -> bool {
    let text = "mod quoted; fn fake() {}";
    a < 9
}

impl Gate {
    #[verus_spec(out => ensures out == 1)]
    const fn open(&self) -> u8 { 1 }
}

#[verus_verify(dual_spec)]
fn shown(a: u8) -> u8 { a }

fn outer() -> u8 {
    fn within() -> u8 { 3 }
    within()
}

pub open spec fn meaning(a: u8) -> bool { a < 9 }

mod deep {
    pub fn low() -> u8 { 5 }
}
''',
    "src/caller.rs": "mod child;\npub fn call(a: u8) -> bool { super::step::step(a) }\n",
    # A file that `#[path]` mounts looks for its modules beside it. Any other looks in a directory of its name.
    "src/child.rs": "fn far() {}\n",
    "area/laws/below.rs": "proof fn below() {}\n",
    "src/inner.rs": "fn innermost() -> u8 { 2 }\n",
}


def edit(file, find, replace):
    return {"file": file, "find": find, "replace": replace}


def site(file, function):
    return {"file": file, "function": function, "category": "postcondition not satisfied"}


class ScopeTests(unittest.TestCase):
    def ladder(self, edits, expect, flags=(), **options):
        return Harness("area/proof.rs", TEXTS, list(flags)).scopes({"mutate": edits, "expect": expect}, **options)

    def test_each_mounted_file_has_its_module_paths(self):
        found = places("area/proof.rs", TEXTS)
        self.assertEqual(found, {
            "area/proof.rs": {()}, "area/laws.rs": {("laws",)}, "area/more.rs": {("laws",)},
            "src/step.rs": {("step",)}, "src/caller.rs": {("caller",)},
            "src/inner.rs": {("nested", "inner")},
            "src/child.rs": {("caller", "child")}, "area/laws/below.rs": {("laws", "below")},
        })
        self.assertNotIn("area/absent.rs", found)

    def test_a_file_mounted_twice_has_both_paths(self):
        texts = {"p.rs": '#[path = "a.rs"] mod one;\n#[path = "a.rs"] mod two;\n', "a.rs": "fn f() -> u8 { 1 }\n"}
        ladder = Harness("p.rs", texts, []).scopes({"mutate": [edit("a.rs", "1", "2")], "expect": [site("a.rs", "f")]})
        self.assertEqual([scope.kind for scope in ladder], ["modules", "crate"])
        self.assertEqual(ladder[0].arguments, ("--verify-only-module", "one", "--verify-only-module", "two"))

    def test_a_body_edit_needs_only_its_function(self):
        ladder = self.ladder([edit("src/step.rs", "    a < 9\n", "    a < 8\n")], [site("src/step.rs", "step")])
        self.assertEqual([(scope.kind, scope.exact) for scope in ladder],
                         [("function", True), ("modules", True), ("crate", True)])
        self.assertEqual(ladder[0].arguments, ("--verify-only-module", "step", "--verify-function", "*step"))
        self.assertEqual(ladder[1].arguments, ("--verify-only-module", "step"))

    def test_methods_inline_modules_and_the_root_are_named_as_verus_does(self):
        method, *_ = self.ladder([edit("src/step.rs", "u8 { 1 }", "u8 { 2 }")], [site("src/step.rs", "Gate::open")])
        self.assertEqual(method.arguments[-1], "*open")
        deep, *_ = self.ladder([edit("src/step.rs", "{ 5 }", "{ 6 }")], [site("src/step.rs", "low")])
        self.assertEqual(deep.arguments[:2], ("--verify-only-module", "step::deep"))
        root, *_ = self.ladder([edit("area/proof.rs", "{ 7 }", "{ 8 }")], [site("area/proof.rs", "at_root")])
        self.assertEqual(root.arguments, ("--verify-root", "--verify-function", "*at_root"))
        inner, *_ = self.ladder([edit("src/inner.rs", "{ 2 }", "{ 3 }")], [site("src/inner.rs", "innermost")])
        self.assertEqual(inner.arguments[:2], ("--verify-only-module", "nested::inner"))

    def test_an_edit_outside_one_body_keeps_the_refusing_modules_and_is_not_exact(self):
        contract = edit("src/step.rs", "out == (a < 9)", "out == (a < 8)")
        body = edit("src/step.rs", "    a < 9\n", "    a < 8\n")
        law = [site("area/laws.rs", "law")]
        for edits in ([contract, body], [edit("src/step.rs", "bool { a < 9 }", "bool { a < 8 }")]):
            ladder = self.ladder(edits, law)
            self.assertEqual([(scope.kind, scope.exact) for scope in ladder], [("modules", False), ("crate", True)])
            self.assertEqual(ladder[0].arguments, ("--verify-only-module", "laws", "--verify-only-module", "step"))
        for text, function in (("-> u8 { a }", "shown"), ("{ 3 }", "within")):
            with self.subTest(function):
                ladder = self.ladder([edit("src/step.rs", text, text.replace("a", "0").replace("3", "4"))],
                                     [site("src/step.rs", function)])
                self.assertEqual([(scope.kind, scope.exact) for scope in ladder], [("modules", False), ("crate", True)])

    def test_an_edit_that_escapes_its_body_is_not_a_body_edit(self):
        escaping = edit("src/step.rs", "    a < 9\n", "    a < 8 }\nfn extra() { \n")
        ladder = self.ladder([escaping], [site("src/step.rs", "step")])
        self.assertEqual([(scope.kind, scope.exact) for scope in ladder], [("modules", False), ("crate", True)])

    def test_what_cannot_be_placed_is_judged_whole(self):
        body = edit("src/step.rs", "    a < 9\n", "    a < 8\n")
        contract = edit("src/step.rs", "out == (a < 9)", "out == (a < 8)")
        for edits, expect in (
            ([edit("area/absent.rs", "gone", "here")], [site("src/step.rs", "step")]),
            ([edit("table.json", "1", "2")], [site("src/step.rs", "step")]),
            ([edit("src/step.rs", "no such text", "")], [site("src/step.rs", "step")]),
            ([contract], [site("src/step.rs", "no_such_function")]),
            ([contract], [site("area/absent.rs", "gone")]),
        ):
            self.assertEqual(self.ladder(edits, expect), [CRATE])
        # The area does not verify the edited module, so only the whole area can speak.
        self.assertEqual(self.ladder([body], [site("src/step.rs", "step")], ["--verify-module", "laws"]), [CRATE])
        self.assertEqual(self.ladder([contract], [site("area/laws.rs", "law")], ["--verify-module", "step"]), [CRATE])

    def test_a_scope_stays_inside_what_the_area_selects(self):
        contract = edit("src/step.rs", "out == (a < 9)", "out == (a < 8)")
        law = [site("area/laws.rs", "law")]
        # `step` is mounted and not verified, so the baseline says nothing about it.
        ladder = self.ladder([contract], law, ["--verify-module", "laws", "--verify-module", "caller"])
        self.assertEqual(ladder[0].arguments, ("--verify-only-module", "laws"))
        # `--verify-module` takes the modules inside it, and `--verify-only-module` does not.
        deep = [edit("src/step.rs", "{ 5 }", "{ 6 }")]
        self.assertEqual(self.ladder(deep, [site("src/step.rs", "low")], ["--verify-module", "step"])[0].kind, "function")
        self.assertEqual(self.ladder(deep, [site("src/step.rs", "low")], ["--verify-only-module=step"]), [CRATE])
        # A scope that holds the whole selection is no narrower than it.
        self.assertEqual(self.ladder([contract], law, ["--verify-only-module", "laws", "--verify-only-module", "step"]),
                         [CRATE])

    def test_the_selection_replaces_the_areas_own(self):
        declared = ["--rlimit", "40", "--verify-module", "step", "--verify-root", "--verify-only-module=laws", "--x"]
        self.assertEqual(split(declared)[0], ["--rlimit", "40", "--x"])
        scope = Scope("modules", ("--verify-only-module", "step"))
        self.assertEqual(scope.flags(declared), ["--rlimit", "40", "--x", "--verify-only-module", "step"])
        self.assertEqual(CRATE.flags(declared), declared)

    def test_edits_apply_in_order_and_a_runner_can_place_them(self):
        edits = [edit("src/step.rs", "    a < 9\n", "    a < 80\n"), edit("src/step.rs", "a < 80", "a < 81")]
        self.assertEqual(self.ladder(edits, [site("src/step.rs", "step")])[0].kind, "function")
        # The same text stands in two places, and the runner names the second.
        last = TEXTS["src/step.rs"].rindex("a < 9")
        ladder = self.ladder([edit("src/step.rs", "a < 9", "a < 8")], [site("src/step.rs", "step")],
                             locate=lambda text, change: last)
        self.assertEqual([(scope.kind, scope.exact) for scope in ladder], [("modules", False), ("crate", True)])

    def test_only_the_declared_answer_of_a_narrow_scope_counts(self):
        narrow, wide = Scope("function", ("--verify-function", "*f")), Scope("modules", ("--verify-only-module", "m"))
        ladder = [narrow, wide, CRATE]
        seen, dropped = [], []

        def answers(refused):
            def attempt(scope):
                seen.append(scope.kind)
                if scope.kind in refused:
                    raise refused[scope.kind]
                return scope.kind
            return attempt

        self.assertEqual(climb(ladder, answers({})), (narrow, "function"))
        self.assertEqual(seen, ["function"])
        self.assertEqual(climb(ladder, answers({"function": ValueError("no such module"), "modules": KeyError("errors")}),
                               lambda scope, error: dropped.append(scope.kind)), (CRATE, "crate"))
        self.assertEqual(dropped, ["function", "modules"])
        with self.assertRaisesRegex(ValueError, "verdict"):
            climb(ladder, answers({kind: ValueError("verdict") for kind in ("function", "modules", "crate")}))
        seen.clear()
        with self.assertRaises(TimeoutError):
            climb(ladder, answers({"function": TimeoutError("120s")}))
        self.assertEqual(seen, ["function"])

    def test_workers_share_the_processors(self):
        self.assertEqual(shared_threads(1, []), [])
        self.assertEqual(shared_threads(4, ["--num-threads=2"]), [])
        self.assertEqual(shared_threads(1 << 20, []), ["--num-threads", "1"])

    def test_attachments_are_not_rust(self):
        self.assertEqual(rust_texts({Path("a.rs"): b"fn f() {}", "b.json": b"\xff"}), {"a.rs": "fn f() {}"})
        self.assertEqual(layout('fn f() { "mod x;" }').mounts, [])


def run_selftest() -> None:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(ScopeTests)
    if not unittest.TextTestRunner(verbosity=0).run(suite).wasSuccessful():
        raise SystemExit(1)


if __name__ == "__main__":
    run_selftest()
