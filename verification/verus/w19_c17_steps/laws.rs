//! Composition of the decisions made by the production callers.

use vstd::prelude::*;

verus! {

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
