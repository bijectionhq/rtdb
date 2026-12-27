"""Unit and mutation-control tests for RTDB's mechanical Verus-to-Lean link checkers."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

LINK = Path(__file__).resolve().parent
if str(LINK) not in sys.path:
    sys.path.insert(0, str(LINK))

import contract_links  # noqa: E402
import lean_reach  # noqa: E402
import registry  # noqa: E402


def write(root: Path, rel: str, content: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def make_fixture(root: Path) -> None:
    """Create a self-contained minimal RTDB-like repository fixture."""
    write(root, "verification/rtdb/link/specs.json", "{}\n")
    write(
        root,
        "/".join(('verification', 'rtdb', 'RTDB', 'Demo', 'Rules.lean')),
        """namespace RTDB.Demo.Rules

/- Nested /- comment mentioning fakeDef -/ still comment -/
-- Line comment mentioning fakeDef2

def admits (a b : Bool) : Bool := a && !b

def helper (a b : Bool) : Bool := admits a b

def orphan (x : Nat) : Nat := x + 1

noncomputable section
def scopedDef (x : Nat) : Nat := x + 2
end

mutual
def mutA (n : Nat) : Nat := match n with | 0 => 0 | k + 1 => mutB k
def mutB (n : Nat) : Nat := match n with | 0 => 1 | k + 1 => mutA k
end

theorem admits_false (a : Bool) : helper a true = false := by
  simp [helper, admits]

theorem scoped_pos (x : Nat) : scopedDef x ≥ 2 := by
  simp [scopedDef]

theorem mut_zero : mutA 0 = 0 := by
  rfl

end RTDB.Demo.Rules
""",
    )
    write(
        root,
        "/".join(('verification', 'rtdb', 'link', 'areas', 'demo', 'Equivalences.lean')),
        """import RTDB.Link.Generated
import RTDB.Demo.Rules

namespace RTDB.Link.demo

theorem link_admitted (a b : Bool) :
    admitted a b ↔ RTDB.Demo.Rules.admits a b = true := by
  cases a <;> cases b <;> simp [admitted, RTDB.Demo.Rules.admits]

theorem link_orphan_spec (x : Nat) :
    orphan_spec x = RTDB.Demo.Rules.orphan x := by
  rfl

theorem link_scoped_spec (x : Nat) :
    scoped_spec x = RTDB.Demo.Rules.scopedDef x := by
  rfl

theorem link_mut_spec (n : Nat) :
    mut_spec n = RTDB.Demo.Rules.mutB n := by
  rfl

end RTDB.Link.demo
""",
    )
    write(
        root,
        "/".join(('rust', 'crates', 'demo', 'src', 'rules.rs')),
        """#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: demo = RTDB.Demo.Rules.admits
pub open spec fn admitted(a: bool, b: bool) -> bool {
    a && !b
}

// lean-link: demo = RTDB.Demo.Rules.orphan
pub open spec fn orphan_spec(x: nat) -> nat {
    x + 1
}

// lean-link: demo = RTDB.Demo.Rules.scopedDef
pub open spec fn scoped_spec(x: nat) -> nat {
    x + 2
}

// lean-link: demo = RTDB.Demo.Rules.mutB
pub open spec fn mut_spec(n: nat) -> nat {
    n
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(a, b),
))]
pub fn check_admits(a: bool, b: bool) -> bool {
    a && !b
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> admitted(a, b),
))]
pub fn check_option(a: bool, b: bool) -> Option<u64> {
    if a && !b { Some(1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires admitted(a, b),
    ensures out == a,
))]
pub fn requires_only(a: bool, b: bool) -> bool {
    a
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as nat == orphan_spec(x as nat),
))]
pub fn uses_orphan(x: u64) -> u64 {
    x + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as nat == scoped_spec(x as nat),
))]
pub fn uses_scoped(x: u64) -> u64 {
    x + 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures admitted(a, b),
))]
pub fn invariant_not_on_out(a: bool, b: bool) -> u64 {
    let _ = (a, b);
    0
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(buf)@ == old(buf)@ + seq![if admitted(a, b) { 1u8 } else { 0u8 }],
))]
pub fn push_admitted(buf: &mut Vec<u8>, a: bool, b: bool) {
    buf.push(if a && !b { 1 } else { 0 });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == admitted(a, b),
    ))]
    fn test_only_helper(a: bool, b: bool) -> bool {
        check_admits(a, b)
    }
}
""",
    )


class TestLeanReachIndex(unittest.TestCase):
    def test_comment_stripping_preserves_strings_and_nested_blocks(self) -> None:
        src = 'def a := "-- keep" -- drop\n/- outer /- inner -/ outer -/\ndef b := 1\n'
        cleaned = lean_reach.strip_lean_comments(src)
        self.assertIn('"-- keep"', cleaned)
        self.assertNotIn("drop", cleaned)
        self.assertNotIn("inner", cleaned)
        self.assertIn("def b := 1", cleaned)

    def test_namespace_section_mutual_and_transitive_reach(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            idx = lean_reach.LeanReachIndex(root)
            self.assertTrue(idx.exists("RTDB.Demo.Rules.admits"))
            self.assertTrue(idx.exists("RTDB.Demo.Rules.scopedDef"))
            self.assertTrue(idx.exists("RTDB.Demo.Rules.mutA"))
            self.assertTrue(idx.exists("RTDB.Demo.Rules.mutB"))
            self.assertFalse(idx.exists("RTDB.Demo.Rules.fakeDef"))
            self.assertFalse(idx.exists("RTDB.Demo.Rules.fakeDef2"))
            self.assertFalse(idx.exists("RTDB.Other.Rules.admits"))

            # Direct & transitive theorem reachability.
            self.assertTrue(idx.is_theorem_reached("RTDB.Demo.Rules.admits"))
            self.assertTrue(idx.is_theorem_reached("RTDB.Demo.Rules.scopedDef"))
            self.assertTrue(idx.is_theorem_reached("RTDB.Demo.Rules.mutB"))
            # Orphan is NOT reached by any non-link theorem (Equivalences.lean does not count).
            self.assertTrue(idx.exists("RTDB.Demo.Rules.orphan"))
            self.assertFalse(idx.is_theorem_reached("RTDB.Demo.Rules.orphan"))
            self.assertIn("RTDB.Demo.Rules.admits_false", idx.backing_theorems("RTDB.Demo.Rules.admits"))

    def test_has_link_theorem_rejects_sorry_and_admit_tactic_allows_field_admit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            idx = lean_reach.LeanReachIndex(root)
            self.assertTrue(idx.has_link_theorem("demo", "admitted", "RTDB.Demo.Rules.admits"))
            self.assertFalse(idx.has_link_theorem("demo", "admitted", "RTDB.Demo.Rules.orphan"))

            # Field `.admit` must NOT be confused with tactic `admit`.
            write(
                root,
                "verification/rtdb/link/areas/field/Equivalences.lean",
                """namespace RTDB.Link.field
theorem link_check (n : Nat) :
    check n ↔ (Logkeeper.Budget.slots n).admit 0 1 = true := by
  rfl
end RTDB.Link.field
""",
            )
            idx2 = lean_reach.LeanReachIndex(root)
            self.assertTrue(idx2.has_link_theorem("field", "check", "Logkeeper.Budget.slots"))

            # Adding `sorry` or `by admit` must break `has_link_theorem`.
            write(
                root,
                "verification/rtdb/link/areas/bad_sorry/Equivalences.lean",
                """namespace RTDB.Link.bad_sorry
theorem link_admitted (a b : Bool) : admitted a b ↔ RTDB.Demo.Rules.admits a b = true := by
  sorry
end RTDB.Link.bad_sorry
""",
            )
            write(
                root,
                "verification/rtdb/link/areas/bad_admit/Equivalences.lean",
                """namespace RTDB.Link.bad_admit
theorem link_admitted (a b : Bool) : admitted a b ↔ RTDB.Demo.Rules.admits a b = true := by
  admit
end RTDB.Link.bad_admit
""",
            )
            idx3 = lean_reach.LeanReachIndex(root)
            self.assertFalse(idx3.has_link_theorem("bad_sorry", "admitted", "RTDB.Demo.Rules.admits"))
            self.assertFalse(idx3.has_link_theorem("bad_admit", "admitted", "RTDB.Demo.Rules.admits"))


class TestContractLinks(unittest.TestCase):
    def test_same_file_rules_and_rejections(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            derived = {
                (d.path, d.function): d
                for d in contract_links.derive_links(root)
            }
            p = "/".join(('rust', 'crates', 'demo', 'src', 'rules.rs'))
            self.assertIn((p, "check_admits"), derived)
            self.assertEqual(derived[(p, "check_admits")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(p, "check_admits")].kind, "same_file_eq")

            self.assertIn((p, "check_option"), derived)
            self.assertEqual(derived[(p, "check_option")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(p, "check_option")].kind, "same_file_rel")

            self.assertIn((p, "uses_scoped"), derived)
            self.assertEqual(derived[(p, "uses_scoped")].lean, "RTDB.Demo.Rules.scopedDef")

            self.assertIn((p, "push_admitted"), derived)
            self.assertEqual(derived[(p, "push_admitted")].lean, "RTDB.Demo.Rules.admits")

            # Strict negative checks:
            self.assertNotIn((p, "requires_only"), derived)        # only in requires
            self.assertNotIn((p, "uses_orphan"), derived)          # Lean def not theorem-reached
            self.assertNotIn((p, "invariant_not_on_out"), derived) # does not mention return binding
            self.assertNotIn((p, "test_only_helper"), derived)     # inside #[cfg(test)] mod tests

    def test_mutation_breaks_same_file_link(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            p = "/".join(('rust', 'crates', 'demo', 'src', 'rules.rs'))
            self.assertIn((p, "check_admits"), contract_links.derived_links_map(root))

            # Mutation 1: break ensures clause in Rust.
            rs = root / p
            orig = rs.read_text(encoding="utf-8")
            rs.write_text(orig.replace("ensures out == admitted(a, b),", "ensures out == a,"), encoding="utf-8")
            self.assertNotIn((p, "check_admits"), contract_links.derived_links_map(root))
            rs.write_text(orig, encoding="utf-8")

            # Mutation 2: put `sorry` in Equivalences.lean.
            eq = root / "/".join(('verification', 'rtdb', 'link', 'areas', 'demo', 'Equivalences.lean'))
            orig_eq = eq.read_text(encoding="utf-8")
            eq.write_text(
                orig_eq.replace("cases a <;> cases b <;> simp [admitted, RTDB.Demo.Rules.admits]", "sorry"),
                encoding="utf-8",
            )
            self.assertNotIn((p, "check_admits"), contract_links.derived_links_map(root))
            eq.write_text(orig_eq, encoding="utf-8")

            # Mutation 3: remove the Lean theorem reaching `admits`.
            lean = root / "/".join(('verification', 'rtdb', 'RTDB', 'Demo', 'Rules.lean'))
            orig_lean = lean.read_text(encoding="utf-8")
            lean.write_text(
                orig_lean.replace("theorem admits_false (a : Bool) : helper a true = false := by\n  simp [helper, admits]", ""),
                encoding="utf-8",
            )
            self.assertNotIn((p, "check_admits"), contract_links.derived_links_map(root))

    def test_priority_and_overload_collision_safety(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            write(
                root,
                "rust/crates/demo/src/collision.rs",
                """#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: demo = RTDB.Demo.Rules.admits
pub open spec fn admitted(a: bool, b: bool) -> bool { a && !b }

// lean-link: demo = RTDB.Demo.Rules.scopedDef
pub open spec fn scoped_spec(x: nat) -> nat { x + 2 }
}

pub struct A;
pub struct B;

impl A {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(a, b)))]
    pub fn step(&self, a: bool, b: bool) -> bool { a && !b }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(a, b)))]
    pub fn agreed(&self, a: bool, b: bool) -> bool { a && !b }
}

impl B {
    // Uncontracted method with same bare name `step` -> must prevent linking `(path, "step")`!
    pub fn step(&self, a: bool, b: bool) -> bool { a || b }

    // Same bare name `agreed`, binding to the SAME Lean ref -> allowed!
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(a, b)))]
    pub fn agreed(&self, a: bool, b: bool) -> bool { a && !b }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> admitted(a, b),
        out as nat == scoped_spec(x as nat),
))]
pub fn prefers_eq(a: bool, b: bool, x: u64) -> u64 {
    let _ = (a, b);
    x + 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out ==> forall|v: bool| admitted(v, b) ==> admitted(v, a),
))]
pub fn implication_only(a: bool, b: bool) -> bool {
    let _ = (a, b);
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures forall|i: int| 0 <= i < old(xs)@.len() ==>
        final(xs)@[i] as nat == scoped_spec(old(xs)@[i] as nat),
))]
pub fn pointwise_update(xs: &mut Vec<u64>) {
    let _ = xs;
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures admitted(out, b),
))]
pub fn relational_on_out(b: bool) -> bool {
    !b
}
""",
            )
            derived = contract_links.derived_links_map(root)
            p = "rust/crates/demo/src/collision.rs"
            # Ambiguous bare name `step` MUST be rejected, while unanimous `agreed` is accepted.
            self.assertNotIn((p, "step"), derived)
            self.assertEqual(derived.get((p, "agreed")), "RTDB.Demo.Rules.admits")
            # Priority 1 exact equality (`scoped_spec`) MUST beat Priority 3 variant iff (`admitted`).
            self.assertEqual(derived.get((p, "prefers_eq")), "RTDB.Demo.Rules.scopedDef")
            # Implication-only postcondition MUST be rejected.
            self.assertNotIn((p, "implication_only"), derived)
            # Pointwise quantified equality on `final(xs)` MUST be accepted.
            self.assertEqual(derived.get((p, "pointwise_update")), "RTDB.Demo.Rules.scopedDef")
            # Direct relational postcondition mentioning `out` MUST be accepted.
            self.assertEqual(derived.get((p, "relational_on_out")), "RTDB.Demo.Rules.admits")

    def test_registry_links_works_when_link_dir_not_on_sys_path(self) -> None:
        """Simulates census.py importing registry.py and popping LINK from sys.path before calling links()."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            saved_path = list(sys.path)
            saved_mod = sys.modules.pop("contract_links", None)
            try:
                sys.path[:] = [p for p in sys.path if Path(p).resolve() != LINK]
                got = registry.links(root)
                self.assertEqual(
                    got.get(("/".join(('rust', 'crates', 'demo', 'src', 'rules.rs')), "check_admits")),
                    "RTDB.Demo.Rules.admits",
                )
            finally:
                sys.path[:] = saved_path
                if saved_mod is not None:
                    sys.modules["contract_links"] = saved_mod

    def test_cross_file_import_qualified_and_local_shadow_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            write(
                root,
                "rust/crates/demo/src/caller.rs",
                """use crate::rules;
use crate::rules::admitted;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// Local spec shadowing `scoped_spec`!
pub open spec fn scoped_spec(x: nat) -> nat { x }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(a, b)))]
pub fn via_import(a: bool, b: bool) -> bool { a && !b }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as nat == rules::scoped_spec(x as nat)))]
pub fn via_qualified(x: u64) -> u64 { x + 2 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as nat == scoped_spec(x as nat)))]
pub fn shadowed_local(x: u64) -> u64 { x }
""",
            )
            write(
                root,
                "verification/verus/demo_caller/area.json",
                json.dumps({
                    "required_functions": {
                        "proof::caller::via_import": "rust/crates/demo/src/caller.rs",
                        "proof::caller::via_qualified": "rust/crates/demo/src/caller.rs",
                        "proof::caller::shadowed_local": "rust/crates/demo/src/caller.rs",
                    }
                }),
            )
            derived = contract_links.derived_links_map(root)
            p = "rust/crates/demo/src/caller.rs"
            self.assertEqual(derived.get((p, "via_import")), "RTDB.Demo.Rules.admits")
            self.assertEqual(derived.get((p, "via_qualified")), "RTDB.Demo.Rules.scopedDef")
            # Local `scoped_spec` shadows `rules::scoped_spec` -> MUST NOT link!
            self.assertNotIn((p, "shadowed_local"), derived)

    def test_projection_bridge_with_alias_and_mutation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            write(
                root,
                "rust/crates/demo/src/bridge_target.rs",
                """#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a && !b)))]
pub fn target_fn(a: bool, b: bool) -> bool {
    a && !b
}

pub fn uncontracted_fn(a: bool, b: bool) -> bool {
    a && !b
}
""",
            )
            write(
                root,
                "verification/verus/demo_bridge/proof.rs",
                '#[path = "../../../rust/crates/demo/src/bridge_target.rs"]\nmod target;\nmod link_projection;\n',
            )
            write(
                root,
                "verification/verus/demo_bridge/link_projection.rs",
                """use crate::target::{target_fn as native_target, uncontracted_fn};
use vstd::prelude::*;

verus! {
// lean-link: demo_bridge = RTDB.Demo.Rules.admits
pub open spec fn bridge_admits(a: bool, b: bool) -> bool {
    a && !b
}

pub fn projects_target(a: bool, b: bool) {
    let ans = native_target(a, b);
    let ghost projected = ans;
    assert(projected == bridge_admits(a, b));
}

pub fn projects_uncontracted(a: bool, b: bool) {
    let ans = uncontracted_fn(a, b);
    assert(ans == bridge_admits(a, b));
}
}
""",
            )
            write(
                root,
                "verification/rtdb/link/areas/demo_bridge/Equivalences.lean",
                """namespace RTDB.Link.demo_bridge
theorem link_bridge_admits (a b : Bool) :
    bridge_admits a b ↔ RTDB.Demo.Rules.admits a b = true := by
  rfl
end RTDB.Link.demo_bridge
""",
            )
            derived = contract_links.derived_links_map(root)
            p = "rust/crates/demo/src/bridge_target.rs"
            # Alias `native_target` must resolve to real shipped name `target_fn`!
            self.assertEqual(derived.get((p, "target_fn")), "RTDB.Demo.Rules.admits")
            self.assertNotIn((p, "native_target"), derived)
            # Uncontracted shipped function MUST be rejected.
            self.assertNotIn((p, "uncontracted_fn"), derived)

            # Mutating the bridge `assert` must drop the link.
            lp = root / "verification/verus/demo_bridge/link_projection.rs"
            lp.write_text(
                lp.read_text(encoding="utf-8").replace(
                    "assert(projected == bridge_admits(a, b));",
                    "assert(projected == a);",
                ),
                encoding="utf-8",
            )
            self.assertNotIn((p, "target_fn"), contract_links.derived_links_map(root))

    def test_spec_closure_guarded_implication_and_closure_requires_ensures(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            write(
                root,
                "rust/crates/demo/src/closure.rs",
                """#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct Gate { pub a: bool }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn core_helper(a: bool, b: bool) -> bool { a && !b }

// lean-link: demo = RTDB.Demo.Rules.admits
pub open spec fn admitted(a: bool, b: bool) -> bool { core_helper(a, b) }

// lean-link: demo = RTDB.Demo.Rules.scopedDef
pub open spec fn scoped_spec(x: nat) -> nat { x + 2 }

pub open spec fn wrapped_admitted(a: bool, b: bool) -> bool {
    admitted(a, b) && a
}

// Calls two DIFFERENT linked specs -> ambiguous, MUST NOT propagate in closure!
pub open spec fn mixed_spec(a: bool, b: bool, x: nat) -> bool {
    admitted(a, b) && scoped_spec(x) > 0
}

impl Gate {
    pub open spec fn allows(self, b: bool) -> bool { admitted(self.a, b) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == wrapped_admitted(a, b)))]
pub fn via_wrapper(a: bool, b: bool) -> bool { a && !b }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == core_helper(a, b)))]
pub fn via_helper(a: bool, b: bool) -> bool { a && !b }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mixed_spec(a, b, x as nat)))]
pub fn via_mixed(a: bool, b: bool, x: u64) -> bool { let _ = x; a && !b }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|v: bool| f.ensures((v,), v),
    ensures a ==> out == admitted(a, b),
))]
pub fn guarded_with_closure_requires<F: Fn(bool) -> bool>(a: bool, b: bool, f: F) -> bool {
    let _ = f;
    a && !b
}

impl Gate {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.allows(b)))]
    pub fn check(self, b: bool) -> bool { self.a && !b }
}
""",
            )
            derived = {(d.path, d.function): d for d in contract_links.derive_links(root)}
            p = "rust/crates/demo/src/closure.rs"
            self.assertEqual(derived[(p, "via_wrapper")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(p, "via_wrapper")].kind, "same_file_closure_eq")
            self.assertEqual(derived[(p, "via_helper")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(p, "via_helper")].kind, "same_file_closure_eq")
            # Ambiguous mixed wrapper MUST be rejected!
            self.assertNotIn((p, "via_mixed"), derived)
            # `f.ensures(...)` in `requires` must NOT hide the real `ensures`, and input-guarded `a ==> out == ...` works.
            self.assertEqual(derived[(p, "guarded_with_closure_requires")].lean, "RTDB.Demo.Rules.admits")
            # Receiver spec method closure `self.allows(b)` works!
            self.assertEqual(derived[(p, "check")].lean, "RTDB.Demo.Rules.admits")

    def test_cross_file_crate_closure_and_exec_delegation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            write(
                root,
                "rust/crates/client/src/consumer.rs",
                """use rtdb_demo::rules::{admitted, check_admits, uses_scoped};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn local_policy(a: bool, b: bool) -> bool { admitted(a, b) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == local_policy(a, b)))]
pub fn via_cross_closure(a: bool, b: bool) -> bool { a && !b }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a && !b)))]
pub fn delegates_cross(a: bool, b: bool) -> bool { check_admits(a, b) }

// Calls TWO linked execs with different Lean refs -> MUST be rejected!
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a && !b)))]
pub fn delegates_mixed(a: bool, b: bool, x: u64) -> bool {
    let _ = uses_scoped(x);
    check_admits(a, b)
}

// Uncontracted delegator -> MUST be rejected!
pub fn delegates_uncontracted(a: bool, b: bool) -> bool { check_admits(a, b) }
""",
            )
            write(
                root,
                "verification/in_place.json",
                json.dumps({
                    "crates": {
                        "rust/crates/client": {
                            "required": {
                                "rtdb_client::consumer::via_cross_closure": "rust/crates/client/src/consumer.rs",
                                "rtdb_client::consumer::delegates_cross": "rust/crates/client/src/consumer.rs",
                                "rtdb_client::consumer::delegates_mixed": "rust/crates/client/src/consumer.rs",
                            }
                        }
                    }
                }),
            )
            derived = {(d.path, d.function): d for d in contract_links.derive_links(root)}
            p = "rust/crates/client/src/consumer.rs"
            self.assertEqual(derived[(p, "via_cross_closure")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(p, "via_cross_closure")].kind, "cross_file_closure_eq")
            self.assertEqual(derived[(p, "delegates_cross")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(p, "delegates_cross")].kind, "cross_file_exec_delegation")
            self.assertNotIn((p, "delegates_mixed"), derived)
            self.assertNotIn((p, "delegates_uncontracted"), derived)

    def test_proof_equivalence_quantified_block_and_multi_hop_closure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_fixture(root)
            write(
                root,
                "rust/crates/demo/src/proof_eq.rs",
                """#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: demo = RTDB.Demo.Rules.admits
pub open spec fn admitted(a: bool, b: bool) -> bool { a && !b }

// lean-link: demo = RTDB.Demo.Rules.scopedDef
pub open spec fn scoped_spec(x: nat) -> nat { x + 2 }

// Does NOT call `admitted` syntactically; proved equivalent by `proof fn equiv_lemma`!
pub open spec fn alt_admits(a: bool, b: bool) -> bool { a && !b }

// Equated to two different linked specs -> MUST NOT ground!
pub open spec fn ambiguous_alt(a: bool, b: bool) -> bool { a && !b }

proof fn equiv_lemma(a: bool, b: bool)
    ensures alt_admits(a, b) == admitted(a, b),
{}

proof fn bad_equiv_1(a: bool, b: bool)
    ensures ambiguous_alt(a, b) == admitted(a, b),
{}

proof fn bad_equiv_2(a: bool, b: bool, x: nat)
    ensures ambiguous_alt(a, b) == (scoped_spec(x) > 0),
{}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == alt_admits(a, b)))]
pub fn via_proof_equiv(a: bool, b: bool) -> bool { a && !b }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|k: bool| k ==> {
        &&& out == alt_admits(a, b)
        &&& a || !out
    },
))]
pub fn via_quantified_block(a: bool, b: bool) -> bool { a && !b }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures if a { out == alt_admits(a, b) } else { !out },
))]
pub fn via_input_if(a: bool, b: bool) -> bool { a && !b }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures if out { alt_admits(a, b) } else { true },
))]
pub fn output_guarded_if(a: bool, b: bool) -> bool { a && !b }
""",
            )
            write(
                root,
                "rust/crates/client/src/hop_b.rs",
                """use rtdb_demo::proof_eq::alt_admits;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn mid_admits(a: bool, b: bool) -> bool { alt_admits(a, b) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mid_admits(a, b)))]
pub fn hop_b_fn(a: bool, b: bool) -> bool { a && !b }
""",
            )
            write(
                root,
                "rust/crates/client/src/hop_c.rs",
                """use crate::hop_b::{self, mid_admits};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mid_admits(a, b)))]
pub fn hop_c_spec(a: bool, b: bool) -> bool { a && !b }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a && !b)))]
pub fn hop_c_qual_exec(a: bool, b: bool) -> bool { hop_b::hop_b_fn(a, b) }
""",
            )
            write(
                root,
                "verification/in_place.json",
                json.dumps({
                    "crates": {
                        "rust/crates/client": {
                            "required": {
                                "rtdb_client::hop_b::hop_b_fn": "rust/crates/client/src/hop_b.rs",
                                "rtdb_client::hop_c::hop_c_spec": "rust/crates/client/src/hop_c.rs",
                                "rtdb_client::hop_c::hop_c_qual_exec": "rust/crates/client/src/hop_c.rs",
                            }
                        }
                    }
                }),
            )
            derived = {(d.path, d.function): d for d in contract_links.derive_links(root)}
            p = "rust/crates/demo/src/proof_eq.rs"
            self.assertEqual(derived[(p, "via_proof_equiv")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(p, "via_quantified_block")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(p, "via_input_if")].lean, "RTDB.Demo.Rules.admits")
            # Output-guarded `if out { ... }` MUST be rejected!
            self.assertNotIn((p, "output_guarded_if"), derived)
            # Multi-hop cross-file spec closure (A -> B -> C) and qualified exec delegation (`hop_b::hop_b_fn`)!
            pb = "rust/crates/client/src/hop_b.rs"
            pc = "rust/crates/client/src/hop_c.rs"
            self.assertEqual(derived[(pb, "hop_b_fn")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(pc, "hop_c_spec")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(pc, "hop_c_qual_exec")].lean, "RTDB.Demo.Rules.admits")
            self.assertEqual(derived[(pc, "hop_c_qual_exec")].kind, "cross_file_exec_delegation")


class TestRealRtdbEstate(unittest.TestCase):
    def test_real_rtdb_lean_reach_and_links(self) -> None:
        specs = registry.load_specs()
        reach = lean_reach.LeanReachIndex()
        # Every registered Link spec in the repo must resolve in Lean and have a sorry-free link theorem.
        for area, files in specs.items():
            for path, names in files.items():
                if path == "types":
                    continue
                for fn_name, ref in names.items():
                    if not ref:
                        continue
                    self.assertTrue(reach.exists(ref), f"{area}:{fn_name} -> missing Lean ref {ref}")
                    self.assertTrue(
                        reach.has_link_theorem(area, fn_name, ref),
                        f"{area}:{fn_name} -> missing/invalid theorem link_{fn_name}",
                    )
        derived = contract_links.derive_links(specs=specs, reach=reach)
        self.assertGreaterEqual(len(derived), 850)
        for item in derived:
            self.assertTrue(item.path.startswith("rust/"), item)
            self.assertTrue(reach.is_theorem_reached(item.lean), f"unreached Lean ref in {item}")
        all_links = registry.links()
        self.assertGreaterEqual(len(all_links), len(derived) + 500)


if __name__ == "__main__":
    unittest.main()
