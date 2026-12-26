//! Composition of production decisions at read, admission and reporting boundaries.

use crate::{aligned_step, cells_step, claims_step, pool_dues_step, top_k_step, trace_step};
use vstd::prelude::*;

verus! {

proof fn exclusive_claim_has_one_database(owner: u128, first: u128, second: u128)
    requires claims_step::permitted(Some(owner), first), claims_step::permitted(Some(owner), second),
    ensures first == second,
{
}

proof fn unknown_claimant_has_no_decoder(tag: Seq<char>)
    requires tag != "epoch"@, tag != "log-tail"@, tag != "rewrite"@, tag != "erase-job"@,
    ensures claims_step::decoded(tag) is None,
{
}

proof fn sealed_directory_has_no_next_slot(written: usize, count: usize)
    requires aligned_step::sealed(written, count),
    ensures !aligned_step::within(written, count),
{
}

/// A row of an admitted directory owns four words entirely before the payload.
fn each_directory_slot_precedes_the_payload(index: usize, count: usize)
    requires aligned_step::within(index, count), 16 + count * 16 <= usize::MAX,
{
    let span = aligned_step::entry_span(index, 16, 16);
    assert(span is Some);
    if let Some((at, end)) = span {
        assert(16 <= at && at + 16 == end && end <= 16 + count * 16);
        assert((end == 16 + count * 16) == (index + 1 == count));
    }
}

proof fn consecutive_fields_never_retreat(start: usize, middle: usize, end: usize)
    requires aligned_step::ordered(start, middle), aligned_step::ordered(middle, end),
    ensures aligned_step::ordered(start, end),
{
}

proof fn a_retained_row_has_a_bounded_rank(held: usize, limit: usize)
    requires top_k_step::can_push(held, limit),
    ensures 1 <= top_k_step::rank(held) <= limit,
{
}

proof fn more_memory_preserves_admission(total: usize, budget: usize, larger: usize)
    requires top_k_step::funded(total, budget), budget <= larger,
    ensures top_k_step::funded(total, larger),
{
}

proof fn window_observation_names()
    ensures
        trace_step::window_counter_name(false) == "cursor.window.input_order_reused"@,
        trace_step::window_counter_name(true) == "cursor.window.row_number_limit"@,
{
}

proof fn a_later_refusal_report_cannot_lose_minutes(since: u64, first: u64, later: u64)
    requires first <= later,
    ensures pool_dues_step::age(first, since) / 60_000 <= pool_dues_step::age(later, since) / 60_000,
{
}

proof fn clipping_a_request_twice_preserves_its_charge(works: usize)
    ensures pool_dues_step::clipped(pool_dues_step::clipped(works as int, u32::MAX as int), u32::MAX as int)
        == pool_dues_step::clipped(works as int, u32::MAX as int),
{
}

proof fn conflicting_logical_types_block_both_readers(width: i32, extension: bool, zoned: bool)
    ensures
        !cells_step::timestamp(zoned, Some(false)),
        !cells_step::period(width, extension, Some(false)),
{
}

proof fn a_period_has_two_endpoints(width: i32, extension: bool, logical: Option<bool>)
    requires cells_step::period(width, extension, logical),
    ensures width == 2, cells_step::timestamp(true, logical),
{
}

}
