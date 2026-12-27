//! Composition laws for the decisions on MANIFEST records, torn sectors and pager pages.

use crate::{format_step as format, manifest_step as manifest, sim_step as sim};
use vstd::prelude::*;

verus! {

/// The order in which a batch lists its files does not change the first number that stays free.
proof fn the_free_number_ignores_the_order_of_files(minimum: u64, one: u64, other: u64)
    requires one < u64::MAX, other < u64::MAX,
    ensures
        manifest::past(manifest::past(minimum, one) as u64, other)
            == manifest::past(manifest::past(minimum, other) as u64, one),
{
}

/// A number that one batch gives out is below the free number that it leaves, so the next batch cannot give it out again.
proof fn no_number_is_given_out_twice(minimum: u64, number: u64, later: u64)
    requires manifest::past(minimum, number) <= later,
    ensures later > number,
{
}

/// A torn write of a field begins it, whatever its length.
proof fn a_torn_field_begins_it(whole: Seq<u8>, there: int)
    requires 0 <= there <= whole.len(),
    ensures manifest::begins(whole, whole.take(there)),
{
}

/// All of the bytes that begin a field of their own length are that field.
proof fn a_whole_field_is_the_expected_one(whole: Seq<u8>, part: Seq<u8>)
    requires manifest::begins(whole, part), part.len() == whole.len(),
    ensures part == whole,
{
    assert(part =~= whole);
}

/// A limit that is applied again takes nothing more.
proof fn a_limit_holds_once(count: usize, limit: Option<usize>)
    ensures
        sim::under(sim::under(count, limit), limit) == sim::under(count, limit),
        sim::under(count, limit) <= count,
{
}

/// The two pages that a superblock names are no superblocks, and they are apart.
proof fn named_pages_are_no_superblocks(root: u64, list: u64, count: u64)
    requires format::linked(root, list, count),
    ensures root >= 2, list == 0 || list >= 2, root != list, count > 2,
{
}

/// A page of a file stays one while the file grows.
proof fn a_growing_file_keeps_its_pages(id: u64, count: u64, grown: u64)
    requires format::within(id, count), count <= grown,
    ensures format::within(id, grown),
{
}

/// Blank padding stays blank in each of its parts.
proof fn a_part_of_blank_padding_is_blank(bytes: Seq<u8>, there: int)
    requires format::blank(bytes), 0 <= there <= bytes.len(),
    ensures format::blank(bytes.take(there)),
{
}

}
