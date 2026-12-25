//! What the writer may rest on when it stops looking for ended bounds and unfinished seeds.

use crate::walk_step::*;
use vstd::prelude::*;

verus! {

/// The keys that a page read: from `from` up to `through`, and up to the last key of the table if it was not full.
pub open spec fn read(key: int, from: int, through: int, full: bool) -> bool { from <= key && (!full || key <= through) }

/// A walk that is over left no key unread, wherever it stands.
fn a_walk_that_is_over_read_every_key(full: bool, first: bool, Ghost(from): Ghost<int>, Ghost(through): Ghost<int>)
    requires first ==> from == 0,
{
    let next = walked(full, first);
    assert(next is Over ==> forall|key: int| 0 <= key ==> read(key, from, through, full));
}

/// A walk that began past the first key goes back to it, so it is over at the latest after the next whole one.
fn a_walk_from_the_middle_starts_over()
{
    let end = walked(false, false);
    let whole = walked(false, true);
    assert(end is Again && whole is Over);
}

}
