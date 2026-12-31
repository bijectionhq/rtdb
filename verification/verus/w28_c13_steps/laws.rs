//! What the decisions of the six production callers hold together.

use crate::{page_step, placed, ring_step, union_step, unnamed_label_step, worker_step};
use vstd::prelude::*;

verus! {

/// Whatever limit a reader states, and however many commits the keepers name, a page after a gap has room for an owed head.
fn a_page_after_a_gap_reads_an_owed_head(limit: usize) {
    let budget = page_step::page_budget(limit);
    let commits = page_step::commit_budget(budget, true);
    assert(commits < budget);
}

/// An owed database that stands on the page is read, and one that does not is still owed after it.
fn a_page_reads_an_owed_database_or_leaves_it_owed(ring: ring_step::Ring, next: Option<u128>, db: u128)
    requires ring_step::owes(ring, db),
{
    let read = ring_step::takes(ring, db);
    let left = ring_step::taken(ring, next);
    proof {
        if ring_step::paged(ring, next, db) {
            assert(read);
        } else {
            assert(ring_step::still_owes(left, db));
        }
    }
}

/// Two parts that stand one after the other have room exactly where the whole of them has.
proof fn adjoining_parts_have_the_room_of_the_whole(held: int, start: int, one: int, other: int)
    requires 0 <= one, 0 <= other,
    ensures
        placed::placed_step::room(held, start, one + other) <==>
            (placed::placed_step::room(held, start, one) && placed::placed_step::room(held, start + one, other)),
{
}

/// Without a history of labels only a new declaration makes the labels of a batch unknown.
proof fn only_a_declaration_is_unknown_without_a_history(ends_unnamed: bool, redeclares: bool)
    ensures
        unnamed_label_step::unknown(unnamed_label_step::unnamed(ends_unnamed, false), redeclares) == redeclares,
{
}

/// Whether the children are replaced does not depend on the order of the legs.
proof fn replacement_ignores_the_order_of_legs(before: bool, one: bool, other: bool)
    ensures
        union_step::replaced(union_step::replaced(before, one), other)
            == union_step::replaced(union_step::replaced(before, other), one),
{
}

/// A worker that states the size it was given gets the same size again.
proof fn a_stated_cache_size_is_kept(configured: Option<u64>)
    ensures worker_step::cached(Some(worker_step::cached(configured))) == worker_step::cached(configured),
{
}

}
