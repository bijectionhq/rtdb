//! Consistency of segment selection and the two kinds of codec fallback.

use crate::database_scope_w31_step::{hot_identity, names_segment};
use crate::lib_w42_step as tags;
use crate::scope_step::{Prefix, progress};
use vstd::prelude::*;

verus! {

/// Only a reservation before the first position is inherited.
fn inherited_reservation(base: u64, position: Option<u64>) {
    let inherited = match position {
        Some(at) => !crate::append_step::within_segment(at, base),
        None => false,
    };
    assert(inherited <==> position is Some && position->Some_0 < base);
}

/// A reservation on an authenticated open head belongs to the segment of its genesis.
fn reservation_names_genesis(log: bool, genesis: u128, segment: u128, writer: bool, asked: u128) {
    let reserved = names_segment(Some(segment), asked);
    let accepted = hot_identity(log, genesis, segment, writer);
    let named = hot_identity(log, genesis, asked, writer);
    assert(reserved && accepted ==> asked == genesis && named);
}

/// Changing the segment under an accepted head invalidates both its identity and the old reservation probe.
fn another_segment_loses_both_checks(genesis: u128, current: u128, other: u128)
    requires current != other,
{
    let accepted = hot_identity(true, genesis, current, true);
    let changed = hot_identity(true, genesis, other, true);
    let reserved = names_segment(Some(other), current);
    assert(accepted ==> !changed && !reserved);
}

/// Work carried across a page boundary prevents the next page from completing the sweep.
proof fn carried_work_requires_another_pass(cursor: u128, prior: bool, saw: bool, last_saw: bool)
    requires prior || saw,
    ensures
        progress(true, Some(cursor), prior, saw) == Prefix::Continue(cursor, true),
        progress(true, None::<u128>, prior || saw, last_saw) == Prefix::<u128>::Restart,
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
