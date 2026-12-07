use crate::production::{TimeRefusal, TimeReq, assign, after, step_past};
use crate::production::{accepts_clock_lineage, clock_slot_admits, next_grid_reading, owned_deadline_is_live, original_funded_seat, advances, automatic_time};
use vstd::prelude::*;

verus! {

pub fn no_assignment_uses_the_open_endpoint() {
    let automatic = assign(None, None, TimeReq::Observed(i64::MAX));
    let explicit = assign(None, None, TimeReq::Explicit { requested: i64::MAX, observed: 0 });
    assert(automatic == Err(TimeRefusal::Exhausted));
    assert(explicit == Err(TimeRefusal::Exhausted));
}

pub fn explicit_time_has_an_inclusive_lead_bound() {
    let admitted = assign(Some(10), Some(90), TimeReq::Explicit { requested: 110, observed: 100 });
    let too_far = assign(Some(10), Some(90), TimeReq::Explicit { requested: 111, observed: 100 });
    let tied = assign(Some(10), Some(110), TimeReq::Explicit { requested: 110, observed: 100 });
    assert(admitted == Ok(110));
    assert(too_far == Err(TimeRefusal::LeadsTooFar));
    assert(tied == Err(TimeRefusal::NotAfterPredecessor { predecessor: 110 }));
}

pub fn hints_clamp_before_stepping_past_the_predecessor() {
    let clamped = assign(Some(10), Some(90), TimeReq::Hint { hint: 300, observed: 100 });
    let stepped = assign(Some(10), Some(110), TimeReq::Hint { hint: 300, observed: 100 });
    assert(clamped == Ok(110));
    assert(stepped == Ok(111));
}

// LAW TIME-SYSTEM-STRICT. A read basis names a transaction by its system time, so a tie never advances.
pub fn a_tied_time_does_not_advance(previous: i64) {
    let tied = advances(Some(previous), previous);
    assert(!tied);
}

// LAW TIME-SYSTEM-FIRST.
pub fn first_uses_the_clock(candidate: i64) {
    let assigned = automatic_time(None, candidate);
    assert(assigned == Some(candidate));
}

// LAW TIME-SYSTEM-CLOCK.
pub fn an_advancing_clock_is_used_unchanged(previous: i64, candidate: i64)
    requires previous < candidate,
{
    let assigned = automatic_time(Some(previous), candidate);
    assert(assigned == Some(candidate));
}

// LAW TIME-SYSTEM-MONOTONIC.
pub fn every_automatic_assignment_advances(previous: i64, candidate: i64) {
    let assigned = automatic_time(Some(previous), candidate);
    if let Some(time) = assigned {
        assert(previous < time);
    }
}

// LAW TIME-SYSTEM-MINIMAL.
pub fn a_stalled_clock_advances_one_tick(previous: i64, candidate: i64)
    requires candidate <= previous, previous < i64::MAX,
{
    let assigned = automatic_time(Some(previous), candidate);
    assert(assigned.is_some() && assigned.unwrap() as int == previous as int + 1);
}

// LAW TIME-SYSTEM-EXHAUSTION.
pub fn the_maximum_cannot_be_advanced(candidate: i64) {
    let assigned = automatic_time(Some(i64::MAX), candidate);
    assert(assigned.is_none());
}

// LAW TIME-SUPPLIED-STRICT. A supplied time that does not follow its predecessor's is refused.
pub fn a_supplied_time_must_follow_its_predecessor(previous: i64, candidate: i64)
    requires candidate <= previous,
{
    let admitted = advances(Some(previous), candidate);
    assert(!admitted);
}

// LAW TIME-SUPPLIED-FUTURE. As in XTDB, a supplied time that follows its predecessor is admitted however far it
// leads now, and the automatic time after it steps one tick past it.
pub fn a_supplied_time_may_lead_now(previous: i64, candidate: i64, now: i64)
    requires previous < candidate, now < candidate, candidate < i64::MAX,
{
    let admitted = advances(Some(previous), candidate);
    let following = automatic_time(Some(candidate), now);
    assert(admitted && following == Some((candidate + 1) as i64));
}

pub fn an_advancing_hint_without_a_lead_limit_is_used_unchanged(previous: i64, hint: i64, observed: i64)
    requires previous < hint < i64::MAX,
{
    let assigned = assign(None, Some(previous), TimeReq::Hint { hint, observed });
    assert(assigned == Ok(hint));
}

pub fn a_proposal_slot_checks_the_observation_independently_of_append() {
    let accepted = clock_slot_admits(3, 5, 1_000_000, 1_000_007, 1_000_000);
    let before_window = clock_slot_admits(3, 5, 1_000_000, 1_000_007, 999_999);
    let at_end = clock_slot_admits(3, 5, 1_000_000, 1_000_007, 2_000_000);
    assert(accepted && !before_window && !at_end);
}

pub fn an_observation_cannot_authorize_a_history_time_ahead_of_append() {
    let accepted = clock_slot_admits(3, 5, 1_000_000, 999_999, 1_000_000);
    assert(!accepted);
}

pub fn equal_receiver_observations_keep_the_same_funded_deadline_verdict(
    left: i64, right: i64, deadline: i64,
)
    requires left == right,
{
    let left_live = owned_deadline_is_live(left, deadline);
    let right_live = owned_deadline_is_live(right, deadline);
    let at_deadline = owned_deadline_is_live(deadline, deadline);
    assert(left_live == right_live);
    assert(!at_deadline);
}

pub fn the_funded_clock_verdict_does_not_depend_on_extra_predecessors(
    through: i64, left_predecessor: i64, right_predecessor: i64, reading: i64,
    left_append: i64, right_append: i64, observed: i64,
)
    requires through <= left_predecessor, through <= right_predecessor,
        reading <= left_append, reading <= right_append,
{
    let left = clock_slot_admits(through, left_predecessor, reading, left_append, observed);
    let right = clock_slot_admits(through, right_predecessor, reading, right_append, observed);
    assert(left == right);
}

pub fn an_advertised_reading_is_on_the_receiver_grid(observed: i64) {
    if let Some(reading) = next_grid_reading(observed) {
        let admitted = clock_slot_admits(1, 1, reading, reading, reading);
        assert(admitted);
    }
}

pub fn the_offered_reading_requires_the_original_clock_lineage() {
    let other_domain = accepts_clock_lineage(false, 3, 2, 8, 5, 1_100_000, 200_000);
    let older_epoch = accepts_clock_lineage(true, 1, 2, 8, 5, 1_100_000, 200_000);
    let earlier_frontier = accepts_clock_lineage(true, 3, 2, 4, 5, 1_100_000, 200_000);
    let stale_lineage = accepts_clock_lineage(true, 2, 2, 5, 5, 1_100_000, 200_000);
    let original = accepts_clock_lineage(true, 3, 2, 8, 5, 1_100_000, 200_000);
    assert(!other_domain);
    assert(!older_epoch);
    assert(!earlier_frontier);
    assert(!stale_lineage);
    assert(original);
}

pub fn funded_seat_and_receipt_name_one_advertised_reading() {
    let original = original_funded_seat(1_000_000, 1_000_000, 2_000_000, true, true);
    let other_reading = original_funded_seat(1_000_000, 1_000_001, 2_000_000, true, true);
    let foreign_booking = original_funded_seat(1_000_000, 1_000_000, 2_000_000, true, false);
    let unbooked = original_funded_seat(1_000_000, 1_000_000, 2_000_000, false, true);
    let other_window = original_funded_seat(1_000_000, 1_000_000, 2_000_001, true, true);
    assert(original);
    assert(!other_reading);
    assert(!foreign_booking);
    assert(!unbooked);
    assert(!other_window);
}

pub fn distinct_publications_admit_the_same_funded_grid_reading(
    left_predecessor: i64, right_predecessor: i64, left_append: i64, right_append: i64,
)
    requires 1 <= left_predecessor < right_predecessor,
        1_000_000 <= left_append, 1_000_000 <= right_append,
{
    let left = clock_slot_admits(1, left_predecessor, 1_000_000, left_append, 1_000_001);
    let right = clock_slot_admits(1, right_predecessor, 1_000_000, right_append, 1_899_999);
    assert(left && right);
}


// LAW TIME-WITNESSED (Pass E-assign, §3.2, X1). `rtdb_tx::time::assign` gives every seated row or catalog write, a timed one included,
// this assignment with the keepers' witnessed upper bound as its observation and the pipeline's speculative
// predecessor: the least addressable time at least the witnessed upper bound and strictly after the predecessor, and a
// refusal only when no addressable time is both.
pub fn a_witnessed_time_is_the_least_time_at_the_witness_and_after_the_predecessor(previous: Option<i64>, upper: i64) {
    let assigned = assign(None, previous, TimeReq::Observed(upper));
    match assigned {
        Ok(time) => {
            assert(upper <= time);
            assert(after(previous, time));
            assert(time < i64::MAX);
            assert(time as int == step_past(previous, upper as int));
        }
        Err(refusal) => {
            assert(refusal == TimeRefusal::Exhausted);
            assert(step_past(previous, upper as int) >= i64::MAX as int);
        }
    }
}

// A witness at or behind the speculative predecessor steps one past it instead of waiting; one ahead is used as is.
pub fn a_witness_behind_the_speculative_predecessor_steps_one_past_it() {
    let behind = assign(None, Some(500), TimeReq::Observed(100));
    let tied = assign(None, Some(500), TimeReq::Observed(500));
    let ahead = assign(None, Some(100), TimeReq::Observed(500));
    let first = assign(None, None, TimeReq::Observed(500));
    assert(behind == Ok(501));
    assert(tied == Ok(501));
    assert(ahead == Ok(500));
    assert(first == Ok(500));
}

// LAW TIME-WITNESSED-NOT-BEFORE (Pass E-window, §3.2, X1f). `decide_request` admits a write with `not_before` only once
// the keepers' witnessed lower bound reaches it, and the grant assigns this time over the same witness's upper bound, so
// a committed write is never before `not_before`: `t >= hi >= lo >= not_before`.
pub fn a_write_admitted_at_its_window_is_never_before_not_before(
    previous: Option<i64>, lower: i64, upper: i64, not_before: i64,
)
    requires not_before <= lower, lower <= upper,
{
    let assigned = assign(None, previous, TimeReq::Observed(upper));
    if let Ok(time) = assigned {
        assert(time as int == step_past(previous, upper as int));
        assert(upper <= time);
        assert(not_before <= time);
    }
}

}
