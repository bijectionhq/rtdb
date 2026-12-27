//! Composition laws for the decisions used by the six production callers.

use crate::{catalog_step, frame_step, owed_step, seating_step::{self, Link}, slots_step};
use vstd::prelude::*;

verus! {

/// Every node has a slot, and a limit of at least one activation.
proof fn every_node_has_a_slot(memory: u64, footprint: u64, most: usize)
    ensures
        slots_step::within_usize(slots_step::slots(memory, footprint)) >= 1,
        slots_step::possible(most) >= 1,
{
}


/// A segment that no place of a journal names is named by no beginning of the journal either.
proof fn a_segment_outside_a_journal_is_outside_its_parts(journal: Seq<u128>, segment: u128, part: int)
    requires 0 <= part <= journal.len(), owed_step::absent(journal, segment, journal.len() as int),
    ensures owed_step::absent(journal, segment, part),
{
}

/// Ordinals that count from zero rise, and ordinals that rise never fall.
proof fn dense_ordinals_rise_and_never_fall(ordinals: Seq<u32>)
    ensures
        frame_step::dense(ordinals) ==> frame_step::rising(ordinals),
        frame_step::rising(ordinals) ==> frame_step::climbing(ordinals),
{
    if frame_step::dense(ordinals) {
        assert forall|i: int, j: int| 0 <= i < j < ordinals.len() implies #[trigger] ordinals[i] < #[trigger] ordinals[j] by {
            assert(ordinals[i] == i);
            assert(ordinals[j] == j);
        }
    }
}

/// A frame with an effect gives no other reason for its place.
proof fn a_frame_gives_one_reason(denial: bool, bare: bool, reacts: bool)
    ensures
        bare ==> frame_step::founded(denial, bare, false, reacts) is ByEffect,
        frame_step::founded(true, bare, true, reacts) is ProcedureDenial <==> bare,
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
