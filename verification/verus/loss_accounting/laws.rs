//! What the accounting of uncovered history never leaves unsaid.

use crate::accounting::*;
use crate::descent::*;
use vstd::prelude::*;

verus! {

/// Each position of a range is asked for or reported as left out, and none is both.
fn no_position_is_left_unsaid(range: (u64, u64), from: u64, position: u64)
    requires
        range.0 <= position <= range.1,
{
    let (needed, left_out) = split(range, from);
    assert(within(Some(range), position as int));
    assert(within(needed, position as int) != within(left_out, position as int));
}

/// A walk that goes on skips no position: the next one follows the last that was answered.
fn a_walk_skips_no_position(at: u64, through: u64, last: u64, position: u64)
    requires
        at <= position <= last,
{
    let step = walked(at, through, last);
    assert(step is Whole ==> position <= through);
    assert(step matches Walked::Next(next) ==> position <= through || next <= position);
}

/// A descent only goes to segments that end below the one before, so it visits none twice and passes no position.
fn a_descent_goes_down(base: u64, end: u64, next_base: u64, next_end: u64, at: u64)
{
    let first = descend(None, base, end, at);
    let next = descend(Some(base), next_base, next_end, at);
    assert(first is Older ==> at < base);
    assert(!(next is Broken) ==> next_end < base);
    assert(first is Older && next is Holds ==> next_base <= at <= next_end && next_end < base);
}

/// A segment on record can hold a position below the lost one only if it ends below it.
fn only_an_older_segment_carries_the_descent_on(base: u64, end: u64, lost_base: u64, at: u64)
    requires
        base <= at <= end,
        at < lost_base,
{
    let place = beside_lost(base, end, lost_base);
    assert(!(place is Newer));
    assert(place is Older ==> end < lost_base);
}

/// Silence alone never counts as a destroyed store, and neither does a statement about a member that answers.
fn only_a_stated_silent_store_is_gone(answered: bool)
{
    let silent = owes::<u8>(false, None);
    assert(silent is Silent);
    let stated = owes(answered, Some(0u8));
    assert(stated is Destroyed ==> !answered);
}

}
