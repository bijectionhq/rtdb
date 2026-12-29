//! Which rows a predicate may run on when a plan is rewritten.
//!
//! A scan gives its reader only the rows that its labels, erasures, lifetimes and drops leave. It is the first operator of
//! every plan over a table, and no rule moves a predicate into it other than behind these. So nothing of the user's runs
//! on a row that the reader may not see.
//!
//! Above the scan, a step moves a predicate beneath another operator. Where that operator leaves out rows, the predicate
//! then runs on rows that it never met. A predicate that can fail would fail a query that has an answer: `1 / b > 0`
//! above a join or a selection that leaves out the row where `b` is zero. [`moves_below`] refuses that step.
//!
//! Verus area `selection_step` proves that each step it allows keeps the rows, in their order and number, and that a
//! query with an answer does not fail after it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What a predicate does with one row. It leaves out a row where it is false or unknown.
pub enum Tested {
    Passes,
    LeavesOut,
    Fails,
}

/// The rows that a selection gives, or none where the query fails. A number stands for a row.
#[verifier::opaque]
pub open spec fn selected(rows: Seq<int>, test: spec_fn(int) -> Tested) -> Option<Seq<int>>
    decreases rows.len(),
{
    if rows.len() == 0 {
        Some(Seq::empty())
    } else {
        match (selected(rows.drop_last(), test), test(rows.last())) {
            (Some(kept), Tested::Passes) => Some(kept.push(rows.last())),
            (Some(kept), Tested::LeavesOut) => Some(kept),
            _ => None,
        }
    }
}

/// The rows that the operator beneath the selection gives.
#[verifier::opaque]
pub open spec fn given(rows: Seq<int>, gives: spec_fn(int) -> bool) -> Seq<int>
    decreases rows.len(),
{
    if rows.len() == 0 {
        Seq::empty()
    } else if gives(rows.last()) {
        given(rows.drop_last(), gives).push(rows.last())
    } else {
        given(rows.drop_last(), gives)
    }
}

/// Where the selection above the operator has an answer, the selection beneath it leads to the same rows.
pub open spec fn keeps_the_answer(rows: Seq<int>, gives: spec_fn(int) -> bool, test: spec_fn(int) -> Tested) -> bool {
    selected(given(rows, gives), test) is Some ==> {
        &&& selected(rows, test) is Some
        &&& given(selected(rows, test)->0, gives) == selected(given(rows, gives), test)->0
    }
}

/// `can_fail` is false only of a test that fails for no row, and `leaves_out` only of an operator that gives every row.
pub open spec fn describes(can_fail: bool, leaves_out: bool, gives: spec_fn(int) -> bool, test: spec_fn(int) -> Tested) -> bool {
    (can_fail || forall|row: int| !(#[trigger] test(row) is Fails)) && (leaves_out || forall|row: int| #[trigger] gives(row))
}

proof fn a_step_keeps_the_answer(can_fail: bool, leaves_out: bool, rows: Seq<int>, gives: spec_fn(int) -> bool, test: spec_fn(int) -> Tested)
    requires
        !(can_fail && leaves_out),
        describes(can_fail, leaves_out, gives, test),
    ensures
        keeps_the_answer(rows, gives, test),
    decreases rows.len(),
{
    reveal(selected);
    reveal(given);
    if rows.len() > 0 {
        let (before, row) = (rows.drop_last(), rows.last());
        a_step_keeps_the_answer(can_fail, leaves_out, before, gives, test);
        if gives(row) {
            let above = given(before, gives).push(row);
            assert(given(rows, gives) == above);
            assert(above.drop_last() =~= given(before, gives));
            assert(above.last() == row);
        }
        if selected(before, test) is Some {
            let kept = selected(before, test)->0;
            assert(kept.push(row).drop_last() =~= kept);
            assert(kept.push(row).last() == row);
        }
    }
}

} // verus!

/// Whether a predicate moves beneath an operator: `can_fail` says that it can fail for some row, and `leaves_out` that the
/// operator can leave out a row that reaches it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == !(can_fail && leaves_out),
        out ==> forall|rows: Seq<int>, gives: spec_fn(int) -> bool, test: spec_fn(int) -> Tested|
            describes(can_fail, leaves_out, gives, test) ==> #[trigger] keeps_the_answer(rows, gives, test),
))]
pub fn moves_below(can_fail: bool, leaves_out: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        if !(can_fail && leaves_out) {
            assert forall|rows: Seq<int>, gives: spec_fn(int) -> bool, test: spec_fn(int) -> Tested|
                describes(can_fail, leaves_out, gives, test) implies #[trigger] keeps_the_answer(rows, gives, test) by {
                a_step_keeps_the_answer(can_fail, leaves_out, rows, gives, test);
            }
        }
    }
    !(can_fail && leaves_out)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::moves_below;

    #[test]
    fn only_a_predicate_that_cannot_fail_moves_beneath_an_operator_that_leaves_out_rows() {
        assert!(!moves_below(true, true));
        assert!(moves_below(true, false) && moves_below(false, true) && moves_below(false, false));
    }
}
