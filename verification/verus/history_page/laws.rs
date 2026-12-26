// What a reader of a page relies on.

use vstd::prelude::*;

use crate::page_step::*;

verus! {

fn only_the_live_opening_can_be_superseded(genesis: u64) {
    let archived = probe_genesis(Source::Archive, Some((genesis, false)));
    let live = probe_genesis(Source::Live, Some((genesis, false)));
    let final_read = probe_genesis(Source::Recheck, Some((genesis, false)));
    assert(archived is Missing);
    assert(live == Probe::Read(Source::Recheck));
    assert(final_read is Missing);
}

fn only_the_requested_seal_can_advance_the_page(
    at: u64, through: u64, prior: u64, end: u64, resealed: Option<bool>, linked: bool,
) {
    let retained = retained_batch(Some((end, resealed)));
    assert(!(retained is Stop));
    if let LiveBatch::Take(last) = retained {
        let next = advance(at, through, linked, prior, last);
        assert(next is Some ==> resealed == Some(true) && linked && prior == at && at < end);
        assert(next == Some((end, true)) <==> linked && prior == at && at < end && through <= end);
    }
}

fn a_roll_has_one_last_chance_to_supply_the_archive(recheck: Option<u64>) {
    let first = probe::<u64>(Source::Archive, None);
    assert(first == Probe::Read(Source::Live));
    let second = probe::<u64>(Source::Live, None);
    assert(second == Probe::Read(Source::Recheck));
    let last = probe(Source::Recheck, recheck);
    assert(!(last is Read));
    assert(last is Missing <==> recheck is None);
    assert(last matches Probe::Found(held) ==> recheck == Some(held));
}

fn only_a_nonempty_page_can_end_the_read(source: Source, page: Vec<u64>) {
    let found = probe_page(source, page);
    assert(found is Found <==> page@.len() > 0);
    assert(found is Missing <==> page@.len() == 0 && source is Recheck);
    assert(found matches Probe::Found(seals) ==> seals@ == page@);
}

/// Checking the first frame of a nonempty genesis page and opening the page select the same position.
fn the_opening_is_the_first_boundary(at: u64, through: u64, base: u64, same_segment: bool, starts_chain: bool)
    requires 0 < at < through,
{
    let accepted = opens_at(base, at + 1, same_segment, starts_chain);
    let asked = ends(true, at, through);
    assert(accepted ==> asked.first == Some(base) && same_segment && starts_chain);
}

/// HISTORY-PAGE-1: two batches that are taken one after the other leave nothing out between them and move the reader on.
fn nothing_is_left_out(at: u64, first: (u64, u64), second: (u64, u64)) {
    if let Some(middle) = follows(at, true, first.0, first.1) {
        if let Some(end) = follows(middle, true, second.0, second.1) {
            assert(first.0 == at && second.0 == first.1 && end == second.1);
            assert(at < middle < end);
        }
    }
}

/// HISTORY-PAGE-2: the end of every page that has a frame is asked, wherever the page begins.
fn the_end_is_always_asked(by_genesis: bool, at: u64, through: u64)
    requires through > 0,
{
    let asked = ends(by_genesis, at, through);
    assert(asked.first == Some(through) || asked.last == Some(through));
}

/// HISTORY-PAGE-3: a reader that goes on below the floor is not told that its marker is unknown, so it hears of the floor.
fn a_marker_below_the_floor_is_taken(marker: u64, floor: u64, last: Option<u64>)
    requires 0 < marker < floor,
{
    let start = begin(Some(marker), floor, last);
    assert(start == Begin::At(marker));
}

}
