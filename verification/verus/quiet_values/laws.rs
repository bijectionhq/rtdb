// What a quiet change leaves as it was.

use crate::quiet::*;
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// QUIET-VALUES-1: rows of a value that is passed over leave the least value and its rows as they were.
fn an_unwatched_change_is_quiet(at: Option<Ordering>)
{
    let seen = watched(at);
    if !seen {
        assert forall|before: int, after: int| #[trigger] can_have(at, before) && after >= 0
            implies #[trigger] same_least(at, before, after) by {}
    }
}

/// QUIET-VALUES-2: the anchor of a group does not pass over itself, so a change of its own value is always looked at.
fn the_anchor_is_looked_at()
{
    let (least, greatest) = (outdone(Extreme::Least, Ordering::Equal), outdone(Extreme::Greatest, Ordering::Equal));
    assert(compared(0, 0) == Ordering::Equal);
    assert(!passes(Extreme::Least, 0, 0, 0) && !passes(Extreme::Greatest, 0, 0, 0));
    assert(!least && !greatest);
}

}
