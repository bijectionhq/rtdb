//! Composition laws for the decisions used by the six production callers.

use crate::{catalog_step, frame_step, seating_step::{self, Link}, slots_step};
use vstd::prelude::*;

verus! {

/// Every node has a slot, and a limit of at least one activation.
proof fn every_node_has_a_slot(memory: u64, footprint: u64, most: usize)
    ensures
        slots_step::within_usize(slots_step::slots(memory, footprint)) >= 1,
        slots_step::possible(most) >= 1,
{
}

/// Each add has a distinct ordinal and a slot among the available puts.
proof fn additions_need_puts<T, K: Fn(&T) -> u128>(
    puts: usize, adds: Seq<T>, count: usize, key: K, ordered_erasures: bool, i: int, j: int,
)
    requires
        count == adds.len(),
        frame_step::lists_stand(puts, count, frame_step::rising(adds, key, count as int), ordered_erasures),
        0 <= i < j < adds.len(),
    ensures
        j < puts,
        frame_step::value(key, adds[i]) != frame_step::value(key, adds[j]),
{
    assert(frame_step::value(key, adds[i]) < frame_step::value(key, adds[j]));
}

/// An empty application needs a manifest or a metadata binding.
proof fn an_empty_application_needs_a_companion(manifest: bool, metadata: bool)
    ensures
        frame_step::justified(true, manifest, metadata) <==> manifest || metadata,
        frame_step::justified(false, manifest, metadata),
{
}

/// A segment goes on from one position only.
proof fn a_segment_continues_one_end(link: Link, one: u64, other: u64)
    requires seating_step::goes_on_from(link) == Some(one), seating_step::goes_on_from(link) == Some(other),
    ensures one == other,
{
}

/// A snapshot of no database still weighs its container.
proof fn an_empty_snapshot_weighs_its_container(row: int)
    ensures catalog_step::weighs(0, row) == catalog_step::container(), catalog_step::container() > 0,
{
    assert(0 * (row * 2) == 0) by (nonlinear_arith);
}

}
