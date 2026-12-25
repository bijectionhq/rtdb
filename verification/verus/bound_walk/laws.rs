//! What the writer may rest on when it stops looking for ended bounds and unfinished seeds.

use crate::walk_step::*;
use vstd::prelude::*;

verus! {

/// The keys that a page read: from `from` up to `through`, and up to the last key of the table if it was not full.
pub open spec fn read(key: int, from: int, through: int, full: bool) -> bool { from <= key && (!full || key <= through) }

/// A walk that is over left no key unread, wherever it stands. The pages before this one read the keys below `from` if `first`.
fn a_walk_that_is_over_read_every_key(full: bool, first: bool, Ghost(from): Ghost<int>, Ghost(through): Ghost<int>)
{
    let next = walked(full, first);
    assert(next is Over ==> forall|key: int| 0 <= key ==> (first && key < from) || #[trigger] read(key, from, through, full));
}

/// A walk that finds no work goes on behind each full page and is over at the last one, however many pages it takes.
fn a_walk_of_several_pages_ends()
{
    let first = reads_on(true, false);
    let next = walked(true, first);
    let middle = reads_on(false, first);
    let again = walked(true, middle);
    let last = reads_on(false, middle);
    let end = walked(false, last);
    assert(next is On && again is On && end is Over);
}

/// A walk that began past the first key, or found work, goes back to the first.
fn a_walk_from_the_middle_starts_over()
{
    let end = walked(false, false);
    let whole = walked(false, true);
    assert(end is Again && whole is Over);
}

}
