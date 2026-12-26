//! What the decisions of the six production callers hold together.

use crate::{floor_step, page_step, placed, union_step, unnamed_label_step, worker_step};
use vstd::prelude::*;

verus! {

/// Whatever limit a reader states, its first read of a range asks for an advance, and for no more than the page may examine.
proof fn a_page_begins_with_a_read_inside_its_budget(short: bool, limit: usize)
    ensures 1 <= page_step::ranged(short, page_step::budget(limit)) <= page_step::budget(limit),
{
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

/// The end of an empty image is no start of a segment, so the two ways to show an empty log never answer for one position.
proof fn an_empty_image_is_no_first_segment(at: u64, empty_basis: bool, same_database: bool)
    ensures !(floor_step::empty_image(at, empty_basis) && floor_step::first(same_database, at)),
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
