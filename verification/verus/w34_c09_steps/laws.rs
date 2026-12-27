//! Composition laws for the pages of a walk, the bounds of a lost erase and the places of a node.

use crate::{census_names_w34_step as names, fired_databases_w34_step as fired, owed_erase_w34_step as owed, residency_w34_step as seat};
use vstd::prelude::*;

verus! {

/// A page that goes on names no position, and one that ends names the last database that it told.
proof fn a_page_that_goes_on_names_no_position(ends: bool, past: u64, out: Option<u64>)
    requires call_ensures(fired::resume_after::<u64>, (ends, past), out),
    ensures !ends ==> out is None, ends ==> out == Some(past),
{
}

/// What is above the start of the names is above both the mark and the newest root, so no published erase is named.
proof fn an_unnamed_erase_is_above_mark_and_root(mark: Option<u64>, rooted: u64, start: u64, at: u64)
    requires call_ensures(owed::unnamed_above, (mark, rooted), start), at > start,
    ensures at > rooted, mark matches Some(published) ==> at > published,
{
}

/// Entries that hold an erase are never none, so the operator is always told a name.
proof fn a_held_erase_tells_a_name(named: usize, held: bool)
    requires call_ensures(names::holds_names, (named,), held), held,
    ensures named >= 1,
{
}

/// More places on a node never count as fewer, so a fuller node never parks its idle seats later for the clamp.
proof fn more_places_never_count_less(few: usize, many: usize, less: u32, more: u32)
    requires
        few <= many,
        call_ensures(seat::place_count, (few,), less),
        call_ensures(seat::place_count, (many,), more),
    ensures less <= more,
{
}

}
