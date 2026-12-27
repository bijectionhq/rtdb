//! Composition laws for the decisions used by the production callers.

use crate::{unconfirmed_holds_step, range_step, values_funded_step};
use vstd::prelude::*;

verus! {

/// A hidden fixed list consumes precisely the children counted by the funded builder.
fn fixed_list_mask_agrees_with_writer(width: i32) -> (out: usize)
    ensures
        width <= 0 ==> out == 0,
        width > 0 ==> out == width,
{
    let mask = values_funded_step::padding(Some(width));
    let written = values_funded_step::list_slots(None, Some(mask));
    assert(written == mask);
    let fits = values_funded_step::fits_width(Some(width), written);
    assert(fits <==> width >= 0);
    written
}

fn padding_takes_room_but_empty_lists_do_not(before: usize, width: usize) {
    let empty = values_funded_step::list_slots(Some(0), Some(width));
    let hidden = values_funded_step::list_slots(None, Some(width));
    let variable = values_funded_step::list_slots(None, None);
    let empty_end = values_funded_step::summed(before, empty);
    let hidden_end = values_funded_step::summed(before, hidden);
    assert(empty_end == Some(before) && variable == 0);
    assert(hidden_end is Some <==> before + width <= usize::MAX);
    assert(hidden_end matches Some(end) ==> end == before + width);
}

/// Two ranges that lie apart have no instant in common.
proof fn ranges_apart_share_no_instant(one: (i64, i64), other: (i64, i64), at: i64)
    requires range_step::apart(one, other), range_step::within(one, at),
    ensures !range_step::within(other, at),
{
}

/// It does not matter which of two ranges is asked whether they lie apart.
proof fn lying_apart_is_mutual(one: (i64, i64), other: (i64, i64))
    ensures range_step::apart(one, other) == range_step::apart(other, one),
{
}

/// What a removal of a window drops whole holds no instant outside the window.
proof fn a_covered_range_holds_no_other_instant(outer: (i64, i64), inner: (i64, i64), at: i64)
    requires range_step::covers(outer, inner), range_step::within(inner, at),
    ensures range_step::within(outer, at),
{
}

/// A range that holds an instant is never both apart from a window and inside it, so a removal has one answer.
proof fn no_range_is_apart_and_covered(outer: (i64, i64), inner: (i64, i64))
    requires range_step::within(inner, inner.0), range_step::covers(outer, inner),
    ensures !range_step::apart(outer, inner),
{
}

/// The parts of a split range lie apart, and each instant of the range is in one of them.
proof fn a_split_gives_each_instant_once(lo: i64, hi: i64, end: i64, right: i64, at: i64)
    requires lo < right <= hi, end + 1 == right,
    ensures
        range_step::apart((lo, end), (right, hi)),
        range_step::within((lo, hi), at) <==> range_step::within((lo, end), at) || range_step::within((right, hi), at),
{
}

/// A record on which nobody was told never waits for a decision, and a decision ends every wait.
proof fn a_decision_ends_the_wait(told: bool, decided: bool)
    ensures
        !unconfirmed_holds_step::undecided(false, decided),
        !unconfirmed_holds_step::undecided(told, true),
        unconfirmed_holds_step::undecided(told, decided) ==> told,
{
}

}
