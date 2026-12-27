//! Consequences of combining the production decisions.

use crate::{foreign_step, handoff_step, lost_end_step, measurement_step, seal_history_step, status_step};
use vstd::prelude::*;

verus! {

proof fn different_hex_digits_remain_distinct(a: int, b: int)
    requires 0 <= a < b < 16,
    ensures lost_end_step::digit(a) < lost_end_step::digit(b),
{
}

/// Feeding a measurement back into an operation preserves its exact canonical encoding.
fn a_measurement_is_already_an_operation_constant(bits: u64) -> (out: Option<u64>)
    ensures
        out == measurement_step::canonical_finite_spec(bits),
        out matches Some(stored) ==> stored != 9223372036854775808,
{
    match measurement_step::canonical_finite(bits) {
        Some(stored) => measurement_step::canonical_finite(stored),
        None => None,
    }
}

/// A zero factor absorbs the work charge, including at the largest machine count.
fn an_empty_panel_set_costs_nothing(n: usize) -> (work: (usize, usize))
    ensures work.0 == 0, work.1 == 0,
{
    (measurement_step::quadrature(0, n), measurement_step::quadrature(n, 0))
}

/// Both endpoints of a point resolve to the first position for every parameter.
fn a_point_stays_at_its_first_endpoint(at_start: bool, at_end: bool) -> (end: measurement_step::PieceEnd)
    ensures end is Start,
{
    measurement_step::piece_end(at_start, true, at_end)
}

proof fn a_contextual_page_keeps_its_native_detail(continues: bool, native: bool, code: i32)
    requires status_step::contextual(continues, native),
    ensures status_step::foreign(native, code) == None::<i32>,
{
}

proof fn an_unknown_completion_never_becomes_a_conflict()
    ensures
        !foreign_step::collision(2),
        foreign_step::kind(2) == foreign_step::Failure::End(foreign_step::End::Unknown),
{
}

fn every_nonempty_batch_has_a_first_position(previous: u64, last: u64) {
    let has_frames = seal_history_step::nonempty(previous, last);
    let first = seal_history_step::next_position(previous);
    let limit = seal_history_step::genesis_limit(previous);
    assert(has_frames <==> (first matches Some(at) && at <= last));
    assert(has_frames ==> (limit matches Some(bounds) && bounds.0 == previous + 1 && bounds.0 <= last && bounds.1 == 1));
}

proof fn a_caught_up_follower_meets_every_lag_limit(head: u64, through: u64, limit: u64)
    requires head <= through,
    ensures handoff_step::within(handoff_step::behind(head, through) as u64, limit),
{
}

/// At a fixed head a single application crosses the readiness boundary exactly one batch above the limit.
fn one_more_applied_batch_reduces_positive_lag(head: u64, through: u64, limit: u64)
    requires through < head,
{
    let before = handoff_step::lag(head, through);
    let after = handoff_step::lag(head, through + 1);
    let was_ready = handoff_step::ready(before, limit);
    let now_ready = handoff_step::ready(after, limit);
    assert(before == after + 1);
    assert(was_ready ==> now_ready);
    assert((!was_ready && now_ready) == (before == limit + 1));
}

proof fn a_moved_writer_cannot_claim_a_seat(version: u64, epoch: u64, writer: u64)
    requires epoch != writer,
    ensures !handoff_step::eligible(Some(handoff_step::stationary(version, epoch, version, writer))),
{
}

}
