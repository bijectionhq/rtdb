// What a quiet change leaves as it was.

use crate::quiet::*;
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// QUIET-VALUES-2: the anchor of a group does not pass over itself, so a change of its own value is always looked at.
fn the_anchor_is_looked_at(extreme: &Extreme)
{
    let skipped = outdone(*extreme, Ordering::Equal);
    assert(compared(0, 0) == Ordering::Equal);
    assert(!passes(*extreme, 0, 0, 0));
    assert(!skipped);
}

}
