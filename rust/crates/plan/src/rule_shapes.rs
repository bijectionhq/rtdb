//! The plan that each rule builds, for the query that it is given.
//!
//! Each rule of [`crate::rules`] is a function here that takes the query apart, checks the conditions of its Lean rule and
//! builds the plan. Its contract names the shapes of both with the constructors of the Lean rule, and holds the conditions
//! that the Lean rule has as premises. `RTDB.Query.Plan` and `RTDB.Query.Failures` prove of those shapes that the plan
//! keeps the rows of the query and fails only if the query could. `verification/rtdb/plan_rules.tsv` pairs each rule with
//! its contract and its law. Verus area `rule_shapes` checks the code.
//!
//! What the contracts trust is what [`crate::plan_shape::Plans`] says of a plan and of its tests.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

use crate::{apply_push::{self, ApplyKind}, join_push::{self, JoinKind}};
use crate::plan_shape::{Plans, Shown};
use crate::selection_step::moves_below;
use crate::test_places::{Parted, Place, Placed, parted, placed};
use crate::test_stages::one_stage;
#[cfg(verus_keep_ghost)]
use crate::{join_push::{condition_kept_of, null_extended, preserved_of}, plan_shape::{Shape, Shaped, all_bind, binds},
    test_places::{going, going_binds, going_reads, is_bound, over}, test_stages::{Conditions, conjunction, together}};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn steady_condition<P: Shaped>(on: Option<P::Test>) -> bool {
    on matches Some(on) ==> P::steady(on)
}

/// Whether the join can leave out a row of the side that a selection moves into.
pub open spec fn leaves_out(kind: JoinKind) -> bool {
    !(kind is Left || kind is Right || kind is Full || kind is Single)
}

/// Lean `Rule.selectBelowJoinLeft` (`left_side`) and `Rule.selectBelowJoinRight`.
pub open spec fn selected_below_join<P: Shaped>(new: P, old: P, left_side: bool) -> bool {
    match old.shape() {
        Shape::Select { test, input } => match (input.shape(), new.shape()) {
            (Shape::Join { kind, on, left, right }, Shape::Join { kind: new_kind, on: new_on, left: new_left, right: new_right }) => {
                let from = if left_side { left } else { right };
                &&& new_kind == kind && new_on == on
                &&& (if left_side { new_left } else { new_right }).shape() == (Shape::Select { test, input: from })
                &&& if left_side { new_right == right } else { new_left == left }
                &&& !null_extended(preserved_of(kind), left_side)
                &&& binds(from, test) && P::steady(test) && steady_condition::<P>(on)
                &&& (P::total(test) || !leaves_out(kind))
            },
            _ => false,
        },
        _ => false,
    }
}

/// Lean `Rule.selectIntoCondition`, over the pairs of an inner join, and `Rule.innerIsCross` before it.
pub open spec fn selected_into_condition<P: Shaped>(new: P, old: P) -> bool {
    match old.shape() {
        Shape::Select { test, input } => match (input.shape(), new.shape()) {
            (Shape::Join { kind, on, left, right }, Shape::Join { kind: new_kind, on: new_on, left: new_left, right: new_right }) => {
                &&& (kind is Inner || kind is Cross) && new_kind is Inner
                &&& new_left == left && new_right == right
                &&& new_on == Some(match on { Some(on) => P::Test::both(on, test), None => test })
                &&& binds(input, test) && P::steady(test) && steady_condition::<P>(on)
                &&& (P::total(test) || on is None)
            },
            _ => false,
        },
        _ => false,
    }
}

/// The place of a conjunct of a condition: Lean `Rule.conditionIntoLeft`, `Rule.conditionIntoRight`, or where it stood.
pub open spec fn conjunct_goes<P: Shaped>(one: (Place, P::Test), kind: JoinKind, left: P, right: P) -> bool {
    &&& is_bound(one, left, right)
    &&& one.0 is Left ==> !(kind is Single) && !null_extended(condition_kept_of(kind), false) && P::total(one.1)
    &&& one.0 is Right ==> !(kind is Single) && !null_extended(condition_kept_of(kind), true) && P::total(one.1)
}

pub open spec fn tests_of<T>(placed: Seq<(Place, T)>) -> Seq<T> {
    Seq::new(placed.len(), |at: int| placed[at].1)
}

/// `tests` are the conjuncts of the condition, and behind them those of an inner join that they or the inputs imply (Lean
/// `Rule.restateCondition`).
pub open spec fn restates<P: Shaped>(tests: Seq<P::Test>, kind: JoinKind, on: Option<P::Test>, left: P, right: P) -> bool {
    let own = match on { Some(on) => P::conjuncts(on), None => Seq::empty() };
    &&& own.len() <= tests.len() && tests.take(own.len() as int) == own
    &&& tests.len() > own.len() ==> kind is Inner
    &&& forall|at: int| own.len() <= at < tests.len() ==> P::implied(#[trigger] tests[at], on, left, right)
}

pub open spec fn condition_dealt_out<P: Shaped>(new: P, old: P, tests: Seq<(Place, P::Test)>) -> bool {
    match (old.shape(), new.shape()) {
        (Shape::Join { kind, on, left, right }, Shape::Join { kind: new_kind, on: new_on, left: new_left, right: new_right }) => {
            &&& steady_condition::<P>(on)
            &&& restates(tests_of(tests), kind, on, left, right)
            &&& forall|at: int| 0 <= at < tests.len() ==> conjunct_goes(#[trigger] tests[at], kind, left, right)
            &&& over(new_left, left, going(tests, Place::Left))
            &&& over(new_right, right, going(tests, Place::Right))
            &&& new_on == conjunction(going(tests, Place::Above))
            // Lean `Rule.crossIsInner`.
            &&& new_kind == if kind is Inner && new_on is None { JoinKind::Cross } else { kind }
        },
        _ => false,
    }
}

/// Lean `Rule.selectBelowInner`: the test, and the same constant for the columns that the condition makes equal to it.
pub open spec fn constants_dealt_out<P: Shaped>(new: P, old: P, tests: Seq<(Place, P::Test)>) -> bool {
    match old.shape() {
        Shape::Select { test, input } => match (input.shape(), new.shape()) {
            (Shape::Join { kind, on, left, right }, Shape::Join { kind: new_kind, on: new_on, left: new_left, right: new_right }) => {
                &&& kind is Inner && new_kind is Inner && new_on == on && on is Some
                &&& P::steady(test) && steady_condition::<P>(on) && input.fixed()
                &&& tests.len() > 0 && tests[0].1 == test
                &&& forall|at: int| 0 <= at < tests.len() ==> constant_goes(#[trigger] tests[at], test, on->0, left, right)
                &&& over(new_left, left, going(tests, Place::Left))
                &&& over(new_right, right, going(tests, Place::Right))
            },
            _ => false,
        },
        _ => false,
    }
}

/// The test goes to the side whose columns it reads, and each row of a pair that the condition and `test` accept passes it.
pub open spec fn constant_goes<P: Shaped>(one: (Place, P::Test), test: P::Test, on: P::Test, left: P, right: P) -> bool {
    &&& !(one.0 is Above) && is_bound(one, left, right) && P::total(one.1)
    &&& one.1 == test || P::implied(one.1, Some(P::Test::both(on, test)), left, right)
}

/// `new` is `old` with the tests as one selection over it, if there are any.
pub open spec fn selected_by<P: Shaped>(new: P, old: P, tests: Seq<P::Test>) -> bool {
    match conjunction(tests) {
        Some(test) => new.shape() == (Shape::Select { test, input: old }),
        None => new == old,
    }
}

/// Whether a selection on the input's columns (`outer`) or on those of the dependent rows moves beneath the operator (Lean
/// `ApplyKind.selectionMoves`). A mark keeps each input row, once.
pub open spec fn moves_beneath<P: Shaped>(applied: Shape<P>, outer: bool) -> bool {
    match applied {
        Shape::Apply { kind, .. } => kind is Inner
            || outer && (kind is Left || kind is Semi || kind is Anti || kind is Exists || kind is Mark),
        Shape::Mark { .. } => outer,
        _ => false,
    }
}

/// Whether the apply can leave out an input row for the dependent rows that it has or lacks.
pub open spec fn drops_input<P: Shaped>(applied: Shape<P>) -> bool {
    applied matches Shape::Apply { kind, .. } && (kind is Inner || kind is Semi || kind is Anti)
}

/// Lean `Semantics.selection_on_apply_input` and `Semantics.selection_on_apply_dependent`: one that can fail goes to the
/// input with all the others or not at all, because any of them can be false for a row that it fails for.
pub open spec fn conjunct_goes_beneath<P: Shaped>(
    one: (Place, P::Test), applied: Shape<P>, input: P, dependent: P, all_go: bool,
) -> bool {
    &&& is_bound(one, input, dependent)
    &&& one.0 is Left ==> moves_beneath(applied, true) && P::steady(one.1)
        && (P::total(one.1) || all_go && !drops_input(applied))
    &&& one.0 is Right ==> moves_beneath(applied, false) && P::steady(one.1) && P::total(one.1)
}

pub open spec fn selected_beneath_apply<P: Shaped>(new: P, old: P, applied: P, tests: Seq<(Place, P::Test)>) -> bool {
    match old.shape() {
        Shape::Select { test, input: before } => {
            let (input, dependent) = match before.shape() {
                Shape::Apply { kind: _, input, dependent } => (input, dependent),
                Shape::Mark { input, dependent } => (input, dependent),
                _ => (before, before),
            };
            let (new_input, new_dependent) = match applied.shape() {
                Shape::Apply { kind: _, input, dependent } => (input, dependent),
                Shape::Mark { input, dependent } => (input, dependent),
                _ => (applied, applied),
            };
            let all_go = forall|at: int| 0 <= at < tests.len() ==> (#[trigger] tests[at]).0 is Left;
            &&& before.shape() is Apply || before.shape() is Mark
            &&& tests_of(tests) == P::conjuncts(test)
            &&& forall|at: int| 0 <= at < tests.len()
                ==> conjunct_goes_beneath(#[trigger] tests[at], before.shape(), input, dependent, all_go)
            &&& applied.shape() == before.shape().over_both(new_input, new_dependent) && applied.rest() == before.rest()
            &&& selected_by(new_input, input, going(tests, Place::Left))
            &&& selected_by(new_dependent, dependent, going(tests, Place::Right))
            &&& selected_by(new, applied, going(tests, Place::Above))
        },
        _ => false,
    }
}

/// Tests that all read columns of a plan do so as one condition.
pub proof fn together_binds<P: Shaped>(plan: P, tests: Seq<P::Test>)
    requires
        tests.len() > 0,
        all_bind(plan, tests),
    ensures
        binds(plan, together(tests)),
    decreases tests.len(),
{
    if tests.len() > 1 {
        let before = tests.drop_last();
        assert forall|at: int| 0 <= at < before.len() implies binds(plan, #[trigger] before[at]) by {
            assert(before[at] == tests[at]);
        }
        together_binds(plan, before);
        assert(tests.last() == tests[tests.len() - 1]);
        P::both_reads(together(before), tests.last());
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> steady_condition::<P>(*on)))]
fn is_steady<P: Plans>(on: &Option<P::Test>) -> bool {
    match on {
        Some(on) => P::is_steady(on),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *on))]
fn same_condition<P: Plans>(on: &Option<P::Test>) -> Option<P::Test> {
    match on {
        Some(on) => Some(P::same_test(on)),
        None => None,
    }
}

/// The selection of a side of a join: the test reads this side alone, and the join never extends it with NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(Some(plan)) ==> selected_below_join(plan, *query, true) || selected_below_join(plan, *query, false),
))]
pub fn select_below_join<P: Plans>(query: &P) -> Result<Option<P>, P::Failure> {
    let Shown::Select { test, input } = query.shown() else { return Ok(None) };
    let Shown::Join { kind, on, left, right } = input.shown() else { return Ok(None) };
    if !P::is_steady(test) || !is_steady::<P>(on) { return Ok(None); }
    let leaves_out = !matches!(kind, JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single);
    if !moves_below(!P::never_fails(test), leaves_out) { return Ok(None); }
    if left.alone_reads(test) && join_push::selection_moves(kind, true) {
        let selected = left.same().select(P::same_test(test))?;
        let plan = P::join(kind, same_condition::<P>(on), selected, right.same())?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(selected_below_join(plan, *query, true)); }
        return Ok(Some(plan));
    }
    if right.alone_reads(test) && join_push::selection_moves(kind, false) {
        let selected = right.same().select(P::same_test(test))?;
        let plan = P::join(kind, same_condition::<P>(on), left.same(), selected)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(selected_below_join(plan, *query, false)); }
        return Ok(Some(plan));
    }
    Ok(None)
}

/// A selection over the pairs of an inner join in its condition, which would be asked for the pairs that it leaves out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(Some(plan)) ==> selected_into_condition(plan, *query),
))]
pub fn select_into_condition<P: Plans>(query: &P) -> Result<Option<P>, P::Failure> {
    let Shown::Select { test, input } = query.shown() else { return Ok(None) };
    let Shown::Join { kind, on, left, right } = input.shown() else { return Ok(None) };
    if !matches!(kind, JoinKind::Inner | JoinKind::Cross) { return Ok(None); }
    if !P::is_steady(test) || !is_steady::<P>(on) || !input.alone_reads(test) { return Ok(None); }
    if !moves_below(!P::never_fails(test), on.is_some()) { return Ok(None); }
    let condition = match on {
        Some(on) => P::same_test(on).beside(P::same_test(test)),
        None => P::same_test(test),
    };
    Ok(Some(P::join(JoinKind::Inner, Some(condition), left.same(), right.same())?))
}

/// Where a conjunct of the condition of a join goes. One that can fail stays, because the other side can have no row at
/// all, and then no pair asks it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures conjunct_goes((out, *test), kind, *left, *right)))]
fn place_of_conjunct<P: Plans>(test: &P::Test, kind: JoinKind, left: &P, right: &P) -> Place {
    if !moves_below(!P::never_fails(test), true) {
        Place::Above
    } else if join_push::condition_moves(kind, true) && left.alone_reads(test) {
        Place::Left
    } else if join_push::condition_moves(kind, false) && right.alone_reads(test) {
        Place::Right
    } else {
        Place::Above
    }
}

/// Each conjunct of a join's condition in the side that it alone reads, where the join does not keep that side whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(Some(plan)) ==> exists|tests: Seq<(Place, P::Test)>| #[trigger] condition_dealt_out(plan, *query, tests),
))]
pub fn condition_below_join<P: Plans>(query: &P) -> Result<Option<P>, P::Failure> {
    let Shown::Join { kind, on, left, right } = query.shown() else { return Ok(None) };
    if !is_steady::<P>(on) { return Ok(None); }
    let mut atoms = match on {
        Some(on) => P::taken_apart(on),
        None => Vec::new(),
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost own = atoms@; }
    if matches!(kind, JoinKind::Inner) && left.is_fixed() && right.is_fixed() {
        let mut further = P::further(on, left, right, true)?;
        atoms.append(&mut further);
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = atoms@;
        let ghost mut count: int = 0;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(own.len() as int) =~= own);
        assert(restates(all, kind, *on, *left, *right));
        assert(all.skip(0) =~= all);
    }
    let mut tests: Vec<(Place, P::Test)> = Vec::new();
    let mut waiting = atoms.into_iter();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            tests@.len() == count,
            forall|at: int| 0 <= at < count ==> (#[trigger] tests@[at]).1 == all[at],
            forall|at: int| 0 <= at < count ==> conjunct_goes(#[trigger] tests@[at], kind, *left, *right),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(test) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(test == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        let place = place_of_conjunct(&test, kind, left, right);
        tests.push((place, test));
        #[cfg(verus_keep_ghost)]
        proof! { count = count + 1; }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost dealt = tests@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tests_of(dealt) =~= all);
        assert forall|at: int| 0 <= at < dealt.len() implies is_bound(#[trigger] dealt[at], *left, *right) by {
            assert(conjunct_goes(dealt[at], kind, *left, *right));
        }
    }
    let Placed { left: new_left, right: new_right, above } = placed(left.same(), right.same(), tests)?;
    let condition = one_stage(above);
    let new_kind = if matches!(kind, JoinKind::Inner) && condition.is_none() { JoinKind::Cross } else { kind };
    let plan = P::join(new_kind, condition, new_left, new_right)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(condition_dealt_out(plan, *query, dealt)); }
    Ok(Some(plan))
}

/// A column compared with a constant below an inner join, and the same constant for each column of either side that the
/// condition makes equal to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(Some(plan)) ==> exists|tests: Seq<(Place, P::Test)>| #[trigger] constants_dealt_out(plan, *query, tests),
))]
pub fn select_constants_below_join<P: Plans>(query: &P) -> Result<Option<P>, P::Failure> {
    let Shown::Select { test, input } = query.shown() else { return Ok(None) };
    let Shown::Join { kind, on, left, right } = input.shown() else { return Ok(None) };
    let Some(condition) = on else { return Ok(None) };
    if !matches!(kind, JoinKind::Inner) || !P::is_steady(test) || !P::is_steady(condition) || !P::compares_constant(test) {
        return Ok(None);
    }
    if !moves_below(!P::never_fails(test), true) || !input.is_fixed() { return Ok(None); }
    let place = if left.alone_reads(test) {
        Place::Left
    } else if right.alone_reads(test) {
        Place::Right
    } else {
        return Ok(None);
    };
    let known = Some(P::same_test(condition).beside(P::same_test(test)));
    let further = P::further(&known, left, right, false)?;
    let mut tests: Vec<(Place, P::Test)> = Vec::new();
    tests.push((place, P::same_test(test)));
    let mut waiting = further.into_iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = IteratorSpec::remaining(&waiting);
        let ghost mut count: int = 0;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            forall|at: int| 0 <= at < all.len() ==> P::implied(#[trigger] all[at], known, *left, *right),
            known == Some(P::Test::both(*condition, *test)),
            tests@.len() > 0 && tests@[0].1 == *test,
            forall|at: int| 0 <= at < tests@.len() ==> constant_goes(#[trigger] tests@[at], *test, *condition, *left, *right),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(one) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(one == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        if P::never_fails(&one) {
            if left.alone_reads(&one) {
                tests.push((Place::Left, one));
            } else if right.alone_reads(&one) {
                tests.push((Place::Right, one));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { count = count + 1; }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost dealt = tests@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int| 0 <= at < dealt.len() implies is_bound(#[trigger] dealt[at], *left, *right) by {
            assert(constant_goes(dealt[at], *test, *condition, *left, *right));
        }
    }
    let Placed { left: new_left, right: new_right, above: _ } = placed(left.same(), right.same(), tests)?;
    let plan = P::join(JoinKind::Inner, same_condition::<P>(on), new_left, new_right)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(constants_dealt_out(plan, *query, dealt)); }
    Ok(Some(plan))
}

/// The plan with the tests as one selection over it, so that a later rule finds all of them together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        all_bind(input, tests@),
    ensures
        out matches Ok(plan) ==> selected_by(plan, input, tests@) && plan.columns() == input.columns(),
))]
fn selected<P: Plans>(input: P, tests: Vec<P::Test>) -> Result<P, P::Failure> {
    #[cfg(verus_keep_ghost)]
    proof! { if tests@.len() > 0 { together_binds(input, tests@); } }
    match one_stage(tests) {
        Some(test) => input.select(test),
        None => Ok(input),
    }
}

/// The conjuncts over an apply or a mark that read only the input or only the dependent rows, in them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(Some(plan)) ==> exists|applied: P, tests: Seq<(Place, P::Test)>|
            #[trigger] selected_beneath_apply(plan, *query, applied, tests),
))]
pub fn select_beneath_apply<P: Plans>(query: &P) -> Result<Option<P>, P::Failure> {
    let Shown::Select { test, input: applied } = query.shown() else { return Ok(None) };
    let (input, dependent, of_input, of_dependent, drops) = match applied.shown() {
        Shown::Apply { kind, input, dependent } => (input, dependent, apply_push::selection_moves(kind, true),
            apply_push::selection_moves(kind, false), matches!(kind, ApplyKind::Inner | ApplyKind::Semi | ApplyKind::Anti)),
        Shown::Mark { input, dependent } => (input, dependent, true, false, false),
        _ => return Ok(None),
    };
    let atoms = P::taken_apart(test);
    // All of them go to the input together, one that can fail too: it meets there the rows that it met above.
    let mut together = of_input && !drops;
    let mut seen = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            seen <= atoms@.len(),
            together ==> of_input && !drops,
            together ==> forall|at: int| 0 <= at < seen ==> binds(*input, #[trigger] atoms@[at]) && P::steady(atoms@[at]),
        decreases atoms@.len() - seen,
    ))]
    while seen < atoms.len() {
        if !input.alone_reads(&atoms[seen]) || !P::is_steady(&atoms[seen]) { together = false; }
        seen += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = atoms@;
        let ghost shape = applied.shape();
        let ghost mut count: int = 0;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        query.a_selection_binds();
        assert(all.skip(0) =~= all);
    }
    let mut moved = false;
    let mut tests: Vec<(Place, P::Test)> = Vec::new();
    let mut waiting = atoms.into_iter();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            of_input ==> moves_beneath(shape, true),
            of_dependent ==> moves_beneath(shape, false),
            together ==> of_input && !drops_input(shape),
            together ==> forall|at: int| 0 <= at < all.len() ==> binds(*input, #[trigger] all[at]) && P::steady(all[at]),
            tests@.len() == count,
            forall|at: int| 0 <= at < count ==> (#[trigger] tests@[at]).1 == all[at],
            forall|at: int| 0 <= at < count
                ==> conjunct_goes_beneath(#[trigger] tests@[at], shape, *input, *dependent, together),
            together ==> forall|at: int| 0 <= at < count ==> (#[trigger] tests@[at]).0 is Left,
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(one) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(one == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        let place = if together {
            Place::Left
        } else if !P::never_fails(&one) || !P::is_steady(&one) {
            Place::Above
        } else if of_input && input.alone_reads(&one) {
            Place::Left
        } else if of_dependent && dependent.alone_reads(&one) {
            Place::Right
        } else {
            Place::Above
        };
        if !matches!(place, Place::Above) { moved = true; }
        tests.push((place, one));
        #[cfg(verus_keep_ghost)]
        proof! { count = count + 1; }
    }
    if !moved { return Ok(None); }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost dealt = tests@;
        let ghost all_go = forall|at: int| 0 <= at < dealt.len() ==> (#[trigger] dealt[at]).0 is Left;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tests_of(dealt) =~= all);
        assert(together ==> all_go);
        assert forall|at: int| 0 <= at < dealt.len()
            implies conjunct_goes_beneath(#[trigger] dealt[at], shape, *input, *dependent, all_go) by {
            assert(conjunct_goes_beneath(dealt[at], shape, *input, *dependent, together));
        }
        assert forall|at: int| 0 <= at < dealt.len() implies is_bound(#[trigger] dealt[at], *input, *dependent) by {
            assert(conjunct_goes_beneath(dealt[at], shape, *input, *dependent, together));
        }
        going_binds(dealt, *input, *dependent);
        assert forall|at: int| 0 <= at < dealt.len() implies binds(*applied, (#[trigger] dealt[at]).1) by {
            assert(dealt[at].1 == all[at]);
        }
        going_reads(dealt, Place::Above, *applied);
    }
    let Parted { left, right, above } = parted(tests);
    let new_input = selected(input.same(), left)?;
    let new_dependent = selected(dependent.same(), right)?;
    let new_applied = applied.over_both(new_input, new_dependent)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int| 0 <= at < above@.len() implies binds(new_applied, #[trigger] above@[at]) by {
            assert(binds(*applied, above@[at]));
        }
    }
    let plan = selected(new_applied.same(), above)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(selected_beneath_apply(plan, *query, new_applied, dealt)); }
    Ok(Some(plan))
}
