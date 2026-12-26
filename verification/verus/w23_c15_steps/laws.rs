//! Composition laws for work assignment, erase records, rotation, fork coordinates and Arrow input.

use crate::{body_step, column_table_step, fork_child_step, morsel_step, parts_step, pool_kek_step};
use vstd::prelude::*;

verus! {

proof fn bounded_workers_include_the_caller(limit: usize, total: usize)
    requires total > 0,
    ensures
        1 <= morsel_step::worker_count(limit, total) <= total,
        limit > 0 ==> morsel_step::worker_count(limit, total) == morsel_step::limited(limit, total),
{
}

proof fn charging_never_restores_a_spent_budget(used: u64, more: u64, budget: u64)
    requires !parts_step::fits(used, budget),
    ensures !parts_step::fits(parts_step::charged(used, more) as u64, budget),
{
}

proof fn a_send_has_a_live_candidate(index: usize, live: usize, limit: usize, expired: bool)
    requires pool_kek_step::eligible(index, pool_kek_step::bound(live, limit), expired),
    ensures index < live, index < limit, !expired,
{
}

proof fn a_read_cannot_settle_a_rotation(answer: pool_kek_step::Observation)
    ensures (pool_kek_step::current(answer) is Some) <==> (pool_kek_step::rotation(answer) is None),
{
    match answer {
        pool_kek_step::Observation::Newest(_) => {},
        pool_kek_step::Observation::Replaced(_) => {},
        pool_kek_step::Observation::Other(_) => {},
    }
}

proof fn birth_coordinates_recover_the_edge(through: u64, version: u64)
    ensures
        fork_child_step::predecessor(Some((through, version))) == Some(through),
        fork_child_step::frontier(Some((through, version))) == Some(version),
{
}

proof fn a_distinct_time_prevents_cap_reuse(a: fork_child_step::Cap, b: fork_child_step::Cap)
    requires a.2 != b.2 || a.3 != b.3,
    ensures !fork_child_step::equivalent(a, b),
{
}

proof fn invalid_high_digit_rejects_the_octet(high: u8, low: u8)
    requires !body_step::decimal(high), !body_step::letter(high),
    ensures body_step::decoded(high, low) is None,
{
}

proof fn a_span_exhausts_the_interval_exactly_when_it_fits_in_the_page(rows: usize, remaining: usize)
    ensures column_table_step::boundary(remaining, column_table_step::span(rows, remaining)) <==> remaining <= rows,
{
}

}
