//! Composition and boundary laws for the production decisions.

use crate::{
    local_listener_step as listener, ordered_hex_step as hex, publication_step as publication,
    quarantine_step as quarantine, range_scan_step as scan, renewed_step as renewal,
};
use vstd::prelude::*;

verus! {

proof fn gauges_forget_the_start_of_a_cumulative_stream(start: u64)
    ensures publication::point_start(false, publication::point_start(true, start)) == 0,
{
}

proof fn summary_ranks_increase_in_wire_order(first: usize, second: usize)
    requires first < second < 3,
    ensures publication::percentile(first) < publication::percentile(second),
{
}

proof fn recovery_and_a_continuing_head_certify_the_same_bound(held: u64, recovered: u64)
    requires held == recovered,
    ensures
        quarantine::accepted(held, true) == quarantine::accepted(recovered, held == recovered),
        quarantine::accepted(held, true) == Some(held),
{
}

proof fn the_recorded_bytes_determine_a_unique_seal(record: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires quarantine::same_seal(record, one), quarantine::same_seal(record, other),
    ensures one == other,
{
    assert(one =~= record);
    assert(other =~= record);
}

proof fn either_grpc_topology_adds_one_loop(pgwire: bool, address: u64)
    ensures
        listener::advertised(Some(address), None) == listener::advertised(None, Some(address)),
        listener::count(pgwire, true) == listener::count(pgwire, false) + 1,
{
}

proof fn read_ahead_never_spends_more_than_an_eighth(limit: usize, used: usize, cap: u64)
    ensures
        scan::budget(scan::spare(limit, used), cap) * 8 <= scan::spare(limit, used),
        scan::budget(scan::spare(limit, used), cap) <= cap,
{
}

proof fn shortening_a_contiguous_run_preserves_the_budget(start: u64, middle: u64, end: u64, cap: u64)
    requires start <= middle <= end, scan::fits(start, end, cap),
    ensures scan::fits(start, middle, cap), scan::fits(middle, end, cap),
{
}

proof fn only_a_single_digit_can_start_with_zero(prefix: u8, count: usize)
    requires hex::correct_width(prefix, count), hex::shortest(count, 48),
    ensures prefix == 0, count == 1, hex::nibble(48) == Some(prefix),
{
}

proof fn either_case_names_the_same_digit(upper: u8)
    requires 65 <= upper <= 70,
    ensures hex::nibble(upper) == hex::nibble((upper + 32) as u8),
{
}

proof fn saturation_never_reopens_a_spent_window(elapsed: u128, patience: u128)
    requires patience <= elapsed,
    ensures renewal::window(elapsed, patience).1 <= renewal::window(elapsed, patience).0,
{
}

}
