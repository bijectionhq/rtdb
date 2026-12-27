//! Composition laws for the route of a session, the second copies of its reads and the netted corpus of a commit.

use crate::{corpus_step, hedge_step, hedge_w38_step, session_step};
use vstd::prelude::*;

verus! {

/// Two moves leave the same bound in whichever order their answers arrive.
proof fn moves_may_arrive_in_any_order(held: Option<u64>, one: u64, other: u64)
    ensures
        session_step::latest(Some(session_step::latest(held, one)), other)
            == session_step::latest(Some(session_step::latest(held, other)), one),
{
}

/// No answer takes back a bound that the session has.
proof fn a_bound_never_goes_back(held: u64, named: u64)
    ensures session_step::latest(Some(held), named) >= held,
{
}

/// A served read never waits for the other copy, and neither does a judgement of the request.
proof fn only_a_local_failure_waits_for_the_other_copy(served: bool, local: bool)
    ensures hedge_step::waits_for_copy_spec(hedge_w38_step::class(served, local)) <==> !served && local,
{
}

/// The hedge wins only with an answer that was served.
proof fn a_refusal_wins_no_race(racer: hedge_step::Copied, local: bool)
    ensures !hedge_step::hedge_won_spec(racer, hedge_w38_step::class(false, local)),
{
}

/// A slower window never shortens the delay.
proof fn the_delay_keeps_the_order_of_the_measures(one: int, other: int, floor: int, ceiling: int)
    requires one <= other, floor <= ceiling,
    ensures hedge_w38_step::within(one, floor, ceiling) <= hedge_w38_step::within(other, floor, ceiling),
{
}

/// A document that a commit replaces by one of the same length changes no length.
proof fn the_two_signs_of_a_length_cancel(length: int)
    ensures corpus_step::signed(1, length) + corpus_step::signed(-1, length) == 0,
{
}

}
