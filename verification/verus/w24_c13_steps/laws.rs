//! Composition of the production decisions at their boundary cases.

use crate::{companion_step, database_step, offsets_step, owner_counter_step, read_demand_step, resolution_step};
use vstd::prelude::*;

verus! {

proof fn erase_suppresses_every_later_fragment(erased: bool, whole: bool, count: u64)
    ensures resolution_step::evidence(resolution_step::latched(erased, true), whole, count)
        == (true, false, 0u64),
{
}

proof fn the_search_contains_every_candidate(local: i64, offset: i32)
    requires -64_800 <= offset <= 64_800,
    ensures offsets_step::bounds(local).0 <= offsets_step::instant(local, offset) <= offsets_step::bounds(local).1,
        offsets_step::fits(offsets_step::bounds(local).0) && offsets_step::fits(offsets_step::bounds(local).1)
            ==> offsets_step::fits(offsets_step::instant(local, offset)),
{
}

proof fn an_identical_retry_never_writes(tag: u64)
    ensures
        companion_step::plan::<u64>(None) == companion_step::Write::Create,
        companion_step::plan(Some((false, tag))) == companion_step::Write::Replace(tag),
        companion_step::plan(Some((true, tag))) == companion_step::Write::Skip,
{
}

proof fn a_projected_probe_preserves_the_last_eligible_position(
    low: u64, high: u64, last: u64, number: u64, requested: u64,
)
    requires
        low <= last <= high, low < high,
        read_demand_step::accepts(number, requested) <==> read_demand_step::upper(low, high) <= last,
    ensures ({
        let middle = read_demand_step::upper(low, high) as u64;
        let next = read_demand_step::narrowed(low, high, middle, read_demand_step::accepts(number, requested));
        next.0 <= last <= next.1 && next.1 - next.0 < high - low
    }),
{
    assert(low < read_demand_step::upper(low, high) <= high);
}

proof fn an_attachment_opens_without_charges_even_when_read_only(ticket: u64)
    ensures database_step::counters(ticket).1 == 0,
        database_step::access(Some(true)) == Err(database_step::Refusal::ReadOnly),
        database_step::access(None) == Err(database_step::Refusal::Closed),
{
}

proof fn a_settlement_carries_both_required_fields(address: u64, outcome: u32)
    ensures
        owner_counter_step::field(owner_counter_step::encoded(address, outcome).0) == Ok(address),
        owner_counter_step::field(owner_counter_step::encoded(address, outcome).1) == Ok(outcome),
{
}

proof fn malformed_settlements_take_precedence_over_the_retry_bound()
    ensures
        owner_counter_step::decision(false, false) == Err(owner_counter_step::Problem::Invalid),
        owner_counter_step::decision(true, false) == Err(owner_counter_step::Problem::TooLate),
{
}

}
