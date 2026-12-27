//! Consistency of segment selection and the two kinds of codec fallback.

use vstd::prelude::*;

verus! {

/// A reservation on an authenticated open head belongs to the segment of its genesis.
proof fn reservation_names_genesis(log: bool, genesis: u128, segment: u128, writer: bool, asked: u128)
    requires
        head::identifies(log, genesis, segment, writer),
        head::names(Some(segment), asked),
    ensures
        asked == genesis,
        head::identifies(log, genesis, asked, writer),
{
}

/// Changing the segment under an accepted head invalidates both its identity and the old reservation probe.
proof fn another_segment_loses_both_checks(genesis: u128, current: u128, other: u128)
    requires head::identifies(true, genesis, current, true), current != other,
    ensures
        !head::identifies(true, genesis, other, true),
        !head::names(Some(other), current),
{
}

/// Work carried across a page boundary prevents the next page from completing the sweep.
proof fn carried_work_requires_another_pass(cursor: u128, prior: bool, saw: bool, last_saw: bool)
    requires prior || saw,
    ensures
        head::progress(true, Some(cursor), prior, saw) == head::Sweep::Continue(cursor, true),
        head::progress(true, None::<u128>, prior || saw, last_saw) == head::Sweep::<u128>::Restart,
{
}

/// A single variant needs no wildcard on values but must reject every other tag byte.
proof fn one_variant_leaves_unused_tags(count: usize)
    requires count > 0, !tags::another_variant(count),
    ensures count == 1, tags::unused_byte(count),
{
}

/// Exhausting all bytes removes only the reader fallback.
proof fn all_tags_still_need_variant_fallbacks(count: usize)
    requires count <= 256, !tags::unused_byte(count),
    ensures count == 256, tags::another_variant(count),
{
}

}
