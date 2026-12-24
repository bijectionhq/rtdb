//! What a decimal sum shows depends on the rows in it, and on nothing else.

use vstd::prelude::*;

use crate::decimal_sum::{in_finest, the_rows_decide_the_answer, DecimalAccumulator};

verus! {

/// One row that comes or leaves: its scale, its number at that scale, and its copies.
pub struct Row {
    pub scale: u8,
    pub unscaled: i128,
    pub delta: i64,
}

/// DECIMAL-SUM-1. Two changes in either order give the same number at the same scale, as long as a row stands between them.
/// `one` and `other` are two copies of the same sum.
fn two_changes_in_either_order(one: &mut DecimalAccumulator, other: &mut DecimalAccumulator, first: Row, second: Row) -> (out: bool)
    requires
        *old(one) == *old(other),
        old(one).held() + first.delta > 0,
        old(one).held() + second.delta > 0,
        old(one).held() + first.delta + second.delta > 0,
    ensures
        out ==> final(one).at_scale() == final(other).at_scale() && final(one).total_number() == final(other).total_number(),
{
    if one.change_widening(first.scale, first.unscaled, first.delta).is_err() { return false; }
    if one.change_widening(second.scale, second.unscaled, second.delta).is_err() { return false; }
    if other.change_widening(second.scale, second.unscaled, second.delta).is_err() { return false; }
    if other.change_widening(first.scale, first.unscaled, first.delta).is_err() { return false; }
    proof {
        assert forall|at: int| #[trigger] one.rows_at(at) == other.rows_at(at) by {}
        the_rows_decide_the_answer(&*one, &*other);
    }
    true
}

/// DECIMAL-SUM-2. A row that comes and leaves again leaves nothing behind: the sum shows its old number at its old scale, however
/// many places the row had. `before` is a copy of the sum from before.
fn a_row_that_leaves_leaves_nothing(before: &DecimalAccumulator, sum: &mut DecimalAccumulator, row: Row) -> (out: bool)
    requires
        *before == *old(sum),
        old(sum).held() > 0,
        row.delta > 0,
    ensures
        out ==> final(sum).at_scale() == before.at_scale() && final(sum).total_number() == before.total_number(),
{
    if sum.change_widening(row.scale, row.unscaled, row.delta).is_err() { return false; }
    if sum.change_widening(row.scale, row.unscaled, -row.delta).is_err() { return false; }
    proof {
        let term = row.unscaled * row.delta;
        assert(row.unscaled * (-row.delta) == -term) by (nonlinear_arith) requires term == row.unscaled * row.delta;
        taken_back(term, row.scale);
        assert forall|at: int| #[trigger] sum.rows_at(at) == before.rows_at(at) by {}
        the_rows_decide_the_answer(&*sum, before);
    }
    true
}

proof fn taken_back(term: int, scale: u8)
    ensures in_finest(-term, scale) == -in_finest(term, scale),
{
    let unit = crate::tens::tens((u8::MAX - scale) as nat);
    assert((-term) * unit == -(term * unit)) by (nonlinear_arith);
}

}
