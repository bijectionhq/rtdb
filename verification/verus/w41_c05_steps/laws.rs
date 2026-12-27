//! Composition laws for the settlement of a hold, carried restore markers, key home counters, deadline pages, erased versions
//! and kept restore orders.

use crate::{hold_w41_step, index_derive_w41_step, key_home_w41_step, lib_w41_step, recovery_w41_step, records_w41_step, sealed_frame_w41_step};
use vstd::prelude::*;

verus! {

/// The key homes can be counted in any order, also where the sum stays at the largest count.
proof fn the_order_of_the_homes_does_not_matter(total: u64, one: u64, other: u64)
    ensures
        key_home_w41_step::capped(key_home_w41_step::capped(total as int, one as int), other as int)
            == key_home_w41_step::capped(key_home_w41_step::capped(total as int, other as int), one as int),
{
}

/// The entry that a page ended with is a proper prefix of where the next one begins.
proof fn a_page_goes_on_behind_its_last_entry(key: Seq<u8>)
    ensures
        lib_w41_step::key_after(key).len() == key.len() + 1,
        lib_w41_step::key_after(key).last() == 0u8,
        lib_w41_step::key_after(key).drop_last() == key,
{
    assert(lib_w41_step::key_after(key).drop_last() =~= key);
}

/// Pages that ended with different entries go on at different keys.
proof fn two_pages_go_on_at_two_keys(one: Seq<u8>, other: Seq<u8>)
    requires lib_w41_step::key_after(one) == lib_w41_step::key_after(other),
    ensures one == other,
{
    a_page_goes_on_behind_its_last_entry(one);
    a_page_goes_on_behind_its_last_entry(other);
}

/// A head that settles its stream alone is never read afterwards, and every other head is.
fn a_head_is_settled_alone_or_read(head: hold_w41_step::HeadState) -> (out: (bool, bool))
    ensures out.0 != out.1,
{
    (hold_w41_step::settles_alone(head), hold_w41_step::is_read(head))
}

/// The hashes of an admitted path take at most 2048 bytes, so their length cannot overflow.
fn an_admitted_path_is_short(count: u32) -> (out: usize)
    ensures out <= 2048,
{
    match sealed_frame_w41_step::marker_depth(count) {
        Some(depth) => depth * 32,
        None => 0,
    }
}

/// While the known members may take the next read, at least half of the reads are left for the listed ones.
fn the_listed_members_keep_half_of_the_reads(known: usize, reads: usize) -> (out: usize)
    requires known <= reads,
    ensures out <= known || out <= reads / 2,
{
    if records_w41_step::known_is_next(known, reads) { known + 1 } else { known }
}

/// An order at the fence that names another reading comes to nothing.
fn another_reading_at_the_fence_is_refused(fence: u64) -> (out: bool)
    ensures !out,
{
    recovery_w41_step::if_admitted(recovery_w41_step::names_fence(fence, fence, false), true, false)
}

/// An erase that names one version leaves the next one of the same instant.
fn an_erase_leaves_the_next_version(time: i64, ordinal: u64) -> (out: bool)
    requires ordinal < u64::MAX,
    ensures !out,
{
    index_derive_w41_step::is_named((time, ordinal), (time, ordinal + 1))
}

}
