// What a walk over a shard of the due queue may conclude from its pages.
use crate::page_step::{earliest, lists_again, writes_minimum};
use vstd::prelude::*;

verus! {

/// No key of a page is later than nothing: the time that a listing gives its shard is never past a due that it showed.
fn the_first_time_is_past_no_due_that_was_shown(first: i64, second: i64, third: i64) {
    let one = earliest(None, first);
    let two = earliest(Some(one), second);
    let three = earliest(Some(two), third);
    assert(three <= first && three <= second && three <= third);
    assert(three == first || three == second || three == third);
}

/// A listing that is the last one was not changed under and left no announcement that could be published behind it.
fn a_walk_ends_only_when_it_missed_nothing(beyond: bool, revised: bool, announced: bool) {
    let again = lists_again(beyond, true, revised, announced);
    assert(!again ==> !beyond && !revised && !announced);
}

/// Something that only stays, as an announcement that nobody here can read, asks for no listing without an end.
fn what_only_stays_asks_for_no_listing_without_end(later: bool) {
    let again = lists_again(false, later, false, false);
    assert(!again);
}

/// A shard that changed while it was listed keeps the time it has, which is never later than what the change armed.
fn a_listing_that_was_changed_under_writes_nothing(ended: bool, held: Option<i64>, found: Option<i64>) {
    let writes = writes_minimum(ended, true, held, found);
    assert(!writes);
}

}
