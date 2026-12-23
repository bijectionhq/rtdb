//! What the accounting of uncovered history never leaves unsaid.

use crate::accounting::*;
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

/// Silence alone never counts as a destroyed store, and neither does a statement about a member that answers.
fn only_a_stated_silent_store_is_gone(answered: bool)
{
    let silent = owes::<u8>(false, None);
    assert(silent is Silent);
    let stated = owes(answered, Some(0u8));
    assert(stated is Destroyed ==> !answered);
}

}
