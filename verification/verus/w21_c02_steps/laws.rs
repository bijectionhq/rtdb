//! Composition laws for the decisions used by the production callers.

use crate::{
    CellRange, PlacedRange, big_endian::{bytes, value32}, carriers_step, cell::Cell, coord_step,
    id::Place, interval::{end_of, top}, record_step,
};
use crate::step::{self, Head, Recovery, Stop};
use vstd::prelude::*;

verus! {

/// The recorded end survives expansion, including the otherwise unrepresentable top.
/// The domain and record codec agree on which ranges can be expressed as whole places.
fn range_readback(start: u64, end: u128) {
    let stored = record_step::recorded_end(end);
    let extent = record_step::wide_end(stored);
    let cells = CellRange { start, end: stored };
    let aligned = cells.is_place_aligned();
    let places = record_step::whole_places(start, stored);
    assert(extent == if end < top() { end as int } else { top() });
    assert(places is Some <==> aligned);
    let folded = match places {
        Some((left, right)) => PlacedRange::Prefixes { start: left, end: right },
        None => PlacedRange::Cells { start, end: stored },
    };
    let read = folded.cells();
    assert(read is Some <==> start < extent);
    assert(read matches Some(range) ==> range.start == start && end_of(range.end) == extent);
    let meets_itself = folded.overlaps(&folded);
    assert(meets_itself <==> start < extent);
    if let Some((left, right)) = places {
        let first = record_step::place_start(left);
        let last = match right {
            Some(place) => Some(record_step::place_start(place)),
            None => None,
        };
        let expanded = record_step::wide_end(last);
        assert(first == start && last == stored && expanded == extent);
    }
}

/// Adjacent places meet at an excluded bound. The last one's end is the top of the space.
fn a_place_ends_where_the_next_one_starts(prefix: [u8; 4], next: [u8; 4]) {
    let place = Place::At(prefix);
    let next_place = Place::At(next);
    let here = CellRange::of_place(place);
    let there = CellRange::of_place(next_place);
    let anchor = next_place.anchor_cell();
    match (here, there, anchor) {
        (Some(left), Some(right), Cell::At(first)) => {
            let end = left.end_wide();
            let reaches = left.contains(Cell::At(first));
            let enters = right.contains(Cell::At(first));
            assert(enters && right.start == first);
            assert(value32(prefix@) + 1 == value32(next@) ==> end == first && !reaches);
            assert(value32(prefix@) == u32::MAX ==> end == top() && left.end is None);
        },
        _ => { assert(here is Some && there is Some && anchor is At); },
    }
}

/// The low word selects a cell within the range of the prefix read back from it.
fn a_cell_lies_in_the_place_that_names_it(prefix: [u8; 4], coordinate: u32) {
    let routed = Cell::in_place(Place::At(prefix), coordinate);
    let number = routed.number();
    let named = routed.place();
    let cells = CellRange::of_place(named);
    match (named, number, cells) {
        (Place::At(high), Some(n), Some(range)) => {
            proof { assert(bytes(n).take(4) =~= prefix@); }
            assert(high@ == prefix@);
            assert(n == range.start + coordinate);
            let inside = range.contains(routed);
            assert(inside);
        },
        _ => { assert(named is At && number is Some && cells is Some); },
    }
}

/// A common cell witnesses overlap and survives in the intersection with the earlier end.
fn ranges_that_share_a_cell_cross(left: CellRange, right: CellRange, cell: Cell) {
    let in_left = left.contains(cell);
    let in_right = right.contains(cell);
    if in_left && in_right {
        match cell {
            Cell::Home => { assert(!in_left); },
            Cell::At(n) => {
                assert(left.holds(n as int) && right.holds(n as int));
                assert(left.stands() && right.stands());
                let overlap = left.overlaps(&right);
                assert(overlap);
                match left.intersect(&right) {
                    Some(both) => proof {
                        assert(both.holds(n as int));
                        let last = end_of(both.end) - 1;
                        assert(both.holds(last));
                        assert(left.holds(last) && right.holds(last));
                        let stop = end_of(both.end);
                        assert(!both.holds(stop));
                        assert(!left.holds(stop) || !right.holds(stop));
                        assert(stop == (if end_of(left.end) <= end_of(right.end) {
                            end_of(left.end)
                        } else { end_of(right.end) }));
                    },
                    None => { assert(!right.holds(n as int)); },
                }
            },
        }
    }
}

/// After a read paid what it owed, its budget covers all that it holds.
proof fn a_paid_budget_covers_what_is_held(held: int, charged: int)
    requires 0 <= held, 0 <= charged,
    ensures charged + carriers_step::due(held, charged) >= held,
{
}

/// A version that is let go takes the bytes with it that it brought.
proof fn a_version_let_go_gives_its_bytes_back(held: int, more: int)
    requires 0 <= held, 0 <= more, held + more <= usize::MAX,
    ensures carriers_step::floored(carriers_step::capped(held, more), more) == held,
{
}

/// A transaction behind the ones of a commit does not change whether it holds its local one.
proof fn a_longer_commit_still_holds_its_local_one(local: Option<usize>, held: nat, more: nat)
    requires record_step::names_held(local, held), held <= more,
    ensures record_step::names_held(local, more),
{
}

/// Writing the accepted fields and reading them again preserves both coordinates independently.
fn redeemed_turn_fields_round_trip(sequence: u64, lease: u64) {
    let number = record_step::positive_turn_field(Some(sequence));
    let duration = record_step::positive_turn_field(Some(lease));
    assert((number is Some && duration is Some) <==> (sequence > 0 && lease > 0));
    let read_number = record_step::positive_turn_field(number);
    let read_duration = record_step::positive_turn_field(duration);
    assert(read_number == number && read_duration == duration);
    assert(read_number matches Some(n) ==> n == sequence);
    assert(read_duration matches Some(n) ==> n == lease);
}

/// Two producers never share a space.
proof fn two_allocations_have_two_names(one: Seq<u8>, other: Seq<u8>)
    requires
        one.len() == 16, other.len() == 16,
        coord_step::produced(one) == coord_step::produced(other),
    ensures one == other,
{
    assert(coord_step::produced(one).subrange(16, 32) =~= one);
    assert(coord_step::produced(other).subrange(16, 32) =~= other);
}

/// Both read entry points must return the original sticky error.
fn a_latched_fault_stays(error: u64) {
    let head = step::permit(Some(error));
    let through = step::permit(Some(error));
    assert(head == Err::<(), u64>(error));
    assert(through == head);
}

/// Whether regression or equivocation arrives first, a second read is blocked.
fn the_order_of_two_faults_does_not_matter(regression: u64, equivocation: u64, resume: Option<u64>) {
    let lost = step::recovery(Stop::<u64>::Regressed);
    let fork = step::recovery(Stop::Failed { equivocated: true, resume });
    assert(lost == Recovery::<u64>::Latch(None));
    assert(fork == Recovery::Latch(resume));
    let after_loss = step::permit(match lost { Recovery::Latch(_) => Some(regression), Recovery::Retry(_) => None });
    let after_fork = step::permit(match fork { Recovery::Latch(_) => Some(equivocation), Recovery::Retry(_) => None });
    assert(after_loss is Err && after_fork is Err);
}

/// A plain read failure preserves the safe prefix and the exact coordinates visible on retry.
fn a_plain_failure_is_not_latched(resume: Option<(u64, u64)>, seated: bool) {
    let result = step::recovery(Stop::Failed { equivocated: false, resume });
    assert(result == Recovery::Retry(resume));
    if let Recovery::Retry(prefix) = result {
        let state = step::head(prefix, seated);
        assert(state is Stay <==> resume is Some && !seated);
        assert(state matches Head::Read(held) ==> held == resume);
        let reported = step::progress(prefix);
        assert(resume matches Some(pair) ==> reported == pair);
        assert(resume is None ==> reported == (0u64, 0u64));
    }
}

/// A failed extension always leaves the last safe position and epoch visible together.
fn an_extension_keeps_both_coordinates(at: u64, epoch: u64) {
    let result = step::recovery(Stop::Extension((at, epoch)));
    assert(result is Retry);
    if let Recovery::Retry(prefix) = result {
        let reported = step::progress(prefix);
        assert(reported == (at, epoch));
    }
}

}
