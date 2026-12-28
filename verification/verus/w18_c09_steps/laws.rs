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
fn additions_need_puts<T, K: Fn(&T) -> u128>(
    puts: usize, adds: &[T], key: K, ordered_erasures: bool, i: usize, j: usize,
) -> (accepted: bool)
    requires frame_step::projection::<T, K>(key),
    ensures
        accepted <==> (adds@.len() <= puts && ordered_erasures
            && frame_step::rising(adds@, key, adds@.len() as int)),
        accepted && i < j < adds@.len() ==> j < puts
            && frame_step::value(key, adds@[i as int]) != frame_step::value(key, adds@[j as int]),
{
    let ordered = frame_step::rises(adds, key);
    frame_step::applied_lists(puts, adds.len(), ordered, ordered_erasures)
}

/// An empty application needs a manifest or a metadata binding.
fn an_empty_application_needs_a_companion(
    writes: usize, adds: usize, erasures: usize, manifest: bool, metadata: bool,
) -> (justified: bool)
    ensures justified <==> (writes > 0 || adds > 0 || erasures > 0 || manifest || metadata),
{
    let empty = frame_step::is_effectless(writes, adds, erasures);
    !frame_step::needs_order(empty, manifest, metadata)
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
