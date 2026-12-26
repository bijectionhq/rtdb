//! Composition laws for the decisions used by the six production callers.

use crate::{catalog_step, frame_step, keyed_step, owed_step, seating_step::{self, Link}, slots_step};
use vstd::prelude::*;

verus! {

/// The wire host selects the empty commit. An accepted loss always lies strictly beyond it.
fn enrollment_host_and_erasure(erased: bool, through: u64) {
    let (position, receipt) = keyed_step::enrollment_host::<usize>();
    let loss = keyed_step::enrollment_loss(erased, through);
    assert(position is Some);
    if let Some(at) = position {
        let host = keyed_step::cursor_form(at, receipt);
        assert(host is Commit && at == 0);
        assert((loss is Some) <==> (erased && through > at));
        if let Some(last) = loss {
            assert(at < last && last == through);
        }
    }
}

/// A layout that a lane had at one revision stays one that it may name at every later revision.
proof fn a_later_revision_keeps_the_layout(layout: Option<u64>, revised: u64, later: u64)
    requires keyed_step::lays_out(layout, revised), revised <= later,
    ensures keyed_step::lays_out(layout, later), keyed_step::names_version(Some(later)),
{
}

/// No cursor names a receipt of the empty commit, whatever bytes it brings.
proof fn the_empty_commit_has_no_receipt(receipt: Option<usize>)
    ensures !(keyed_step::form_of(0, receipt) is Event),
{
}

/// Every node has a slot, and a limit of at least one activation.
proof fn every_node_has_a_slot(memory: u64, footprint: u64, most: usize)
    ensures
        slots_step::within_usize(slots_step::slots(memory, footprint)) >= 1,
        slots_step::possible(most) >= 1,
{
}

/// A longer backlog never counts as a shorter one, also where it has no room.
proof fn a_longer_backlog_counts_no_less(fewer: int, more: int)
    requires 0 <= fewer <= more,
    ensures owed_step::within_u32(fewer) <= owed_step::within_u32(more),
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

/// A frame with an effect gives no other reason for its place, and a denial is never ordered as a reaction.
proof fn a_frame_gives_one_reason(denial: bool, bare: bool, reacts: bool)
    ensures
        bare ==> frame_step::founded(denial, bare, false, reacts) is ByEffect,
        frame_step::founded(true, bare, true, reacts) is ProcedureDenial <==> bare,
        !(frame_step::founded(true, bare, true, reacts) is Reaction),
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
