//! Composition laws for the entries of a change, the cuts that an answer is recorded at and the parts of a composed view.

use crate::{derive_w35_step as derive, ephemeral_w35_step as ephemeral, unit_store_w35_step as unit_store};
use vstd::prelude::*;

verus! {

/// Two slices that meet hold together the instants of the whole, and share none.
proof fn slices_that_meet_partition_the_whole(from: i64, middle: i64, to: i64, at: i64)
    requires from <= middle <= to,
    ensures
        derive::inside(from, to, at) <==> derive::inside(from, middle, at) || derive::inside(middle, to, at),
        !(derive::inside(from, middle, at) && derive::inside(middle, to, at)),
{
}

/// A retraction names as the image before it exactly the image that the assertion had after it.
proof fn a_retraction_takes_back_what_was_asserted<T>(row: T)
    ensures
        derive::sides(false, row).0 == derive::sides(true, row).1,
        derive::sides(false, row).1 is None,
        derive::sides(true, row).0 is None,
{
}

/// A cut that the fence refused once stays refused, since the fence never goes back.
proof fn a_passed_cut_stays_passed(position: u64, floor: u64, later: u64)
    requires floor <= later, !ephemeral::recordable(position, floor),
    ensures !ephemeral::recordable(position, later),
{
}

/// The least position of a read decides for all of them.
proof fn the_least_position_decides(least: u64, position: u64, floor: u64)
    requires least <= position, ephemeral::recordable(position, 0), ephemeral::recordable(least, floor),
    ensures ephemeral::recordable(position, floor),
{
}

/// A part that starts before the ends of its range and of its page is not empty, so the composition goes on.
proof fn each_part_moves_on(at: u64, range_end: u64, page_end: u64)
    requires at < range_end, at < page_end,
    ensures at < unit_store::ends_at(range_end, page_end) <= range_end,
{
}

/// A part that ends before the range does ends with its page, so the next part starts where the next page does.
proof fn a_part_leaves_no_byte_of_its_page(range_end: u64, page_end: u64)
    requires unit_store::ends_at(range_end, page_end) < range_end,
    ensures unit_store::ends_at(range_end, page_end) == page_end,
{
}

}
