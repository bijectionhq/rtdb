//! Composition of the decisions used by the six production callers.

use crate::{column_step, coverage_step, generation_floor_step, keeper_releases_step, name_step};
use vstd::prelude::*;

verus! {

proof fn appending_a_unit_preserves_framing(bytes: int)
    ensures generation_floor_step::complete(bytes) == generation_floor_step::complete(bytes + 40),
{
}

proof fn duplicate_protections_do_not_advance(key: Seq<u8>)
    requires key.len() == 32,
    ensures !generation_floor_step::earlier(key, key),
{
}

proof fn the_plain_string_oids_use_the_string_fallback(oid: u32)
    requires oid == 25 || oid == 1042 || oid == 1043,
    ensures
        column_step::column(oid) == column_step::Layout::Other,
        column_step::plain_text(oid, true),
{
}

proof fn float_arrays_keep_the_child_type_even_when_all_null(oid: u32, len: usize)
    requires oid == 1021 || oid == 1022,
    ensures
        column_step::column(oid) is Array,
        !column_step::erase_type(true, len, len),
{
}

proof fn either_invalid_digit_rejects_a_timer_byte(high: u8, low: u8)
    ensures (name_step::pair(high, low) is Some) <==>
        (name_step::digit(high) is Some && name_step::digit(low) is Some),
{
}

proof fn a_capital_letter_is_never_canonical(c: u8, other: u8)
    requires 65 <= c <= 70,
    ensures name_step::pair(c, other) is None, name_step::pair(other, c) is None,
{
}

fn a_short_page_preserves_the_release_total(prior: usize) {
    let count = keeper_releases_step::cycle_total(prior, 0);
    assert(count == prior);
}

fn a_failed_release_adds_no_credit(rows: usize, settled: usize)
    requires settled < rows,
{
    let credit = keeper_releases_step::credit(None);
    let total = keeper_releases_step::accumulate(settled, credit);
    let owed = keeper_releases_step::outstanding(rows, total);
    assert(owed matches Some(n) && n == rows - settled);
}

proof fn a_drop_incident_is_specific_to_its_end(end: u64, other: u64)
    requires other != end,
    ensures
        coverage_step::recorded(end, coverage_step::drop_position(Some(coverage_step::Ending::Drop(end)))),
        !coverage_step::recorded(other, coverage_step::drop_position(Some(coverage_step::Ending::Drop(end)))),
        !coverage_step::recorded(end, coverage_step::drop_position(Some(coverage_step::Ending::Other))),
{
}

/// A present tombstone settles the lookup even when it names no drop.
/// A matching retirement cannot then supply the missing drop.
fn a_tombstone_controls_the_incident(
    stone: Option<coverage_step::Ending>, retirement: Option<coverage_step::Ending>, incident: Option<u64>,
) {
    let end = match coverage_step::after_tombstone(stone) {
        coverage_step::Lookup::Resolved(answer) => answer,
        coverage_step::Lookup::Retirement => coverage_step::drop_end(retirement),
    };
    let excused = match end {
        Some(at) => coverage_step::incident_matches(at, incident),
        None => false,
    };
    assert(excused <==> (incident is Some && incident == coverage_step::drop_position(
        match stone { Some(_) => stone, None => retirement },
    )));
}

proof fn ordered_ranges_stay_ordered_across_a_middle_range(a: (u64, u64), b: (u64, u64), c: (u64, u64))
    requires coverage_step::in_order(a, b), coverage_step::in_order(b, c),
    ensures coverage_step::in_order(a, c),
{
}

}
