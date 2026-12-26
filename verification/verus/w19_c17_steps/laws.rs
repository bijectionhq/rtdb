//! Composition of the decisions made by the production callers.

use crate::{arrow_step, attachment_step as attachment, dependency_step, io_lane_step, jitter_step, partner_step, refusals_step};
use vstd::prelude::*;

verus! {

proof fn the_replacement_keeps_its_source_and_family(
    source: u128, image: u128, replacement: u128, point: u128, filtered: bool,
    bound: bool, cut: bool, family: bool, since: i64, cut_time: i64, ledger: bool,
)
    requires partner_step::birth_check_spec(
        partner_step::whole_source_spec(source, image, replacement, point, filtered),
        bound, cut, family, since, cut_time, ledger,
    ) is Admit,
    ensures
        source == image, source == point, replacement != 0, replacement != source, !filtered,
        bound, cut, family, since == cut_time, !ledger,
{
}

proof fn a_named_source_cannot_be_its_own_replacement(source: u128, replacement: u128, named: bool)
    requires source == replacement ==> named, partner_step::replacement_spec(replacement, named),
    ensures replacement != source, replacement != 0,
{
}

/// Widening a receipt never removes the marker for an erase awaiting resolution.
fn widened_receipt_keeps_a_marker(left: bool, right: bool, tables: usize, bound: usize) {
    let any = attachment::merge_scope(left, right);
    let coverage = dependency_step::coverage(any, tables, bound);
    let named = attachment::names_tables(&coverage);
    match attachment::table_marker(&coverage) {
        Some(marker) => {
            let tag = attachment::marker_tag(marker);
            assert((tag == 0) <==> (left || right || tables > bound));
            assert((tag == 3) <==> named);
            assert(named <==> !left && !right && 0 < tables <= bound);
        },
        None => { assert(!left && !right && tables == 0 && !named); },
    }
}

fn overflowing_counts_never_list_rows(before: usize, rows: usize, bound: usize)
    requires bound < usize::MAX,
{
    let count = attachment::count_rows(before, rows);
    let listed = dependency_step::lists_rows(count, bound);
    assert(listed <==> before as int + rows as int <= bound);
}

fn named_entries_never_use_a_marker(subject: bool, marker: attachment::Marker) {
    let name = attachment::named_tag(subject);
    let reserved = attachment::marker_tag(marker);
    assert(name != reserved);
}

proof fn funded_stream_covers_every_field(arrays: usize, fields: usize, previous: usize)
    requires arrow_step::parameter_charge(arrays as int, previous + arrow_step::field_charge(fields as int)) <= usize::MAX,
    ensures
        arrow_step::allocation(previous + arrow_step::field_charge(fields as int)) is Some,
        arrow_step::allocation(4 * arrays) is Some,
        arrow_step::allocation(fields * 64) is Some,
{
}

proof fn a_wait_kept_for_its_owner_still_has_a_live_entry(owner: bool, live: bool, waiting: bool)
    requires refusals_step::pending(owner, live, waiting),
    ensures refusals_step::retained(owner, live), owner ==> waiting,
{
}


proof fn a_successful_retry_clears_the_alarm(overdue: bool)
    ensures !jitter_step::alarm(0, overdue),
{
}

proof fn initial_jitter_is_at_most_half_the_retry_spread(span: int)
    requires span >= 0,
    ensures 2 * jitter_step::renewal_span(span) <= jitter_step::retry_span(span),
{
}

proof fn a_start_cannot_rewind_the_lane(clock: u128, finish: u128, arrival: u128)
    ensures
        io_lane_step::later(clock, io_lane_step::later(finish, arrival)) >= clock,
        io_lane_step::later(clock, io_lane_step::later(finish, arrival)) >= arrival,
        io_lane_step::later(clock, io_lane_step::later(finish, arrival)) >= finish,
{
}

proof fn admitted_bytes_fit_after_reservations(limit: u64, reserved: u64, slots: usize, charge: u64)
    requires
        reserved <= limit,
        io_lane_step::fits(slots, io_lane_step::left(limit as int, reserved as int) as u64, charge),
    ensures charge + reserved <= limit,
{
}

proof fn birth_and_release_are_exclusive(spent: bool)
    ensures partner_step::permitted(spent, false) == !partner_step::permitted(spent, true),
{
}

proof fn only_the_first_segment_may_resume(database: bool, base: u64, empty: bool)
    requires partner_step::initial(database, base, empty),
    ensures database, partner_step::first(base, empty), base == 1, empty,
{
}

}
