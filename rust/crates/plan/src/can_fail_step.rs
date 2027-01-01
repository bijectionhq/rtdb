//! Which test runs behind which, and what a type rules out: the decisions of `can_fail` over what it reads of a plan.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// When an aggregate whose operands never fail has a value for every group.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Totality {
    Always,
    /// Where its argument holds only what the aggregate can keep. `held` says so.
    WhereKept { held: bool },
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether an escape is still open after the characters that `escapes` stands for, each true where it is the escape.
#[verifier::opaque]
pub open spec fn dangling(escapes: Seq<bool>) -> bool
    decreases escapes.len(),
{
    escapes.len() > 0 && escapes.last() && !dangling(escapes.drop_last())
}

/// The stage of a test above tests whose highest stage is `highest`.
pub open spec fn above(highest: Option<usize>) -> int {
    match highest { Some(stage) => stage + 1, None => 0 }
}

pub open spec fn capped(stage: int) -> int {
    if stage <= usize::MAX { stage } else { usize::MAX as int }
}

}

/// A recognized backfill is total independently of its representation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !backfill ==> call_requires(inspect, ()),
    ensures backfill ==> out, !backfill ==> call_ensures(inspect, (), out),
))]
pub(super) fn infallible_step<F: FnOnce() -> bool>(backfill: bool, inspect: F) -> bool {
    backfill || inspect()
}

/// Only a literal pattern with no dangling escape permits a total LIKE.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires dangling == Some(false) ==> call_requires(text, ()),
    ensures
        out ==> dangling == Some(false),
        dangling == Some(false) ==> call_ensures(text, (), out),
))]
pub(super) fn like_step<F: FnOnce() -> bool>(dangling: Option<bool>, text: F) -> bool {
    matches!(dangling, Some(false)) && text()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires comparable ==> call_requires(values, ()),
    ensures out ==> comparable, comparable ==> call_ensures(values, (), out),
))]
pub(super) fn simple_case_step<F: FnOnce() -> bool>(comparable: bool, values: F) -> bool {
    comparable && values()
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn totality_checks_only_reachable_operands() {
    assert!(infallible_step(true, || panic!()));
    assert!(!infallible_step(false, || false));
    assert!(!like_step(None, || panic!()));
    assert!(!like_step(Some(true), || panic!()));
    assert!(!like_step(Some(false), || false));
    assert!(like_step(Some(false), || true));
    assert!(!simple_case_step(false, || panic!()));
    assert!(!simple_case_step(true, || false));
    assert!(simple_case_step(true, || true));
}

/// Whether an operator looks at the type of an operand: only where the operand has a value and the operator takes not just any.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (answers && !any_value)))]
pub(super) fn type_matters(answers: bool, any_value: bool) -> bool {
    answers && !any_value
}

/// Whether a type has at most one kind of value beside NULL, and that one is `kept`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (kinds == 0 || (kinds == 1 && kept))))]
pub(super) fn sole_kind(kinds: usize, kept: bool) -> bool {
    kinds == 0 || (kinds == 1 && kept)
}

/// Whether an aggregate has a value for every group. One over distinct values compares them, which can fail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!distinct && operands && (totality is Always || totality == Totality::WhereKept { held: true })),
))]
pub(super) fn aggregate_answers(distinct: bool, operands: bool, totality: Totality) -> bool {
    let total = match totality {
        Totality::Always => true,
        Totality::WhereKept { held } => held,
        Totality::Unknown => false,
    };
    !distinct && operands && total
}

/// Whether a leg of a type is NULL or the one scalar asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!null && !same)))]
pub(super) fn leg_is(null: bool, same: bool) -> bool {
    null || same
}

/// Whether the values inside a list or a struct are known to hold no interval. An element of unknown type can be one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!untyped && free)))]
pub(super) fn inner_free(untyped: bool, free: bool) -> bool {
    !untyped && free
}

/// Whether an escape is open after one more character. The character behind an open escape is taken as itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (escape && !open),
        forall|before: Seq<bool>| open == dangling(before) ==> out == #[trigger] dangling(before.push(escape)),
))]
pub(super) fn escape_open(open: bool, escape: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|before: Seq<bool>| open == dangling(before)
            implies (escape && !open) == #[trigger] dangling(before.push(escape)) by {
            reveal(dangling);
            assert(before.push(escape).last() == escape);
            assert(before.push(escape).drop_last() =~= before);
        }
    }
    escape && !open
}

/// Whether the first of two tests is tested for true, so that the second is asked only for the rows that it passes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (next_decides || tested)))]
pub(super) fn needs_test(next_decides: bool, tested: bool) -> bool {
    !next_decides && !tested
}

/// The first stage above tests whose highest stage is `highest`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(above(highest))))]
pub(super) fn first_above(highest: Option<usize>) -> usize {
    match highest {
        Some(stage) => if stage < usize::MAX { stage + 1 } else { stage },
        None => 0,
    }
}

/// The stage of a test that had `stage` among tests that now begin at `first`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(first + stage), out >= first, out >= stage))]
pub(super) fn raised_stage(first: usize, stage: usize) -> usize {
    if stage <= usize::MAX - first { first + stage } else { usize::MAX }
}

/// Whether a test of this stage must run after another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> stage == 0))]
pub(super) fn runs_behind(stage: usize) -> bool {
    stage > 0
}

/// Whether a conjunct stands on its own, since no test before it must be held with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held < 1))]
pub(super) fn stands_alone(held: usize) -> bool {
    held == 0
}

/// The stage of a conjunct. One that decides every row waits for nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures decides ==> out == 0, !decides ==> out == stage))]
pub(super) fn conjunct_stage(decides: bool, stage: usize) -> usize {
    if decides { 0 } else { stage }
}

/// The stage of what follows a conjunct. A test for true that stays is a fence before what can fail behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures fence ==> out == capped(stage + 1), !fence ==> out == stage))]
pub(super) fn stage_behind(stage: usize, fence: bool) -> usize {
    if fence && stage < usize::MAX { stage + 1 } else { stage }
}

/// Whether a selection passes the same rows without a test for true around the operand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!conjunction && !truth)))]
pub(super) fn test_falls(conjunction: bool, truth: bool) -> bool {
    conjunction || truth
}

/// Whether a type says that each value is of the kind asked for. An open type says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!open && only)))]
pub(super) fn surely_of_type(open: bool, only: bool) -> bool {
    !open && only
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if total { 0usize } else { stage },
    out.1 == if fence { capped(stage + 1) } else { stage as int },
))]
pub(super) fn stage_transition(total: bool, stage: usize, fence: bool) -> (usize, usize) {
    (conjunct_stage(total, stage), stage_behind(stage, fence))
}
