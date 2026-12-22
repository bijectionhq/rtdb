// The T34 backoff of a failing due item (`rtdb_cell_due::backoff`): what `DueRunner::retry_delay`,
// `record_failure` and the failed-fire path of the due runner wait and escalate by.
use crate::backoff::{FailureStep, backoff_factor, doublings_of, escalated, failure_phase, failures_after};
use vstd::prelude::*;

verus! {

/// The first failure waits exactly the initial backoff.
pub fn the_first_retry_waits_the_initial_backoff(max_attempts: u32)
    requires max_attempts > 1,
{
    let factor = backoff_factor(1, max_attempts);
    assert(1u32 << 0u32 == 1u32) by (bit_vector);
    assert(factor == Some(1u32));
}

/// Each further failure doubles the wait, up to the cap.
pub fn each_failure_doubles_the_wait_until_the_cap(attempts: u32, max_attempts: u32)
    requires 1 <= attempts <= 16, attempts + 1 < max_attempts,
{
    let before = backoff_factor(attempts, max_attempts);
    let after = backoff_factor(attempts + 1, max_attempts);
    let s = (attempts - 1) as u32;
    assert(doublings_of(attempts) == s && doublings_of((attempts + 1) as u32) == (s + 1) as u32);
    assert((1u32 << ((s + 1) as u32)) == ((1u32 << s) << 1u32)) by (bit_vector) requires s < 16u32;
    assert(after.unwrap() == before.unwrap() << 1u32);
}

/// No wait passes `2^16` initial backoffs, however often the item failed.
pub fn the_factor_never_passes_the_cap(attempts: u32, max_attempts: u32) {
    let factor = backoff_factor(attempts, max_attempts);
    if let Some(factor) = factor {
        let ghost s = doublings_of(attempts);
        assert(s <= 16);
        assert((1u32 << s) <= 65536u32) by (bit_vector) requires s <= 16u32;
        assert(factor <= 65536);
    }
}

/// A later attempt never waits less than an earlier one, until the item escalates.
pub fn a_later_attempt_never_waits_less(earlier: u32, later: u32, max_attempts: u32)
    requires earlier <= later < max_attempts,
{
    let a = backoff_factor(earlier, max_attempts);
    let b = backoff_factor(later, max_attempts);
    let ghost s = doublings_of(earlier);
    let ghost t = doublings_of(later);
    assert(s <= t <= 16);
    assert((1u32 << s) <= (1u32 << t)) by (bit_vector) requires s <= t, t <= 16u32;
    assert(a.unwrap() <= b.unwrap());
}

/// Escalation is final: an item escalated after some count of failures stays escalated after more.
pub fn escalation_is_final(attempts: u32, more: u32, max_attempts: u32)
    requires attempts <= more,
{
    let now = escalated(attempts, max_attempts);
    let later = escalated(more, max_attempts);
    assert(now ==> later);
    let factor = backoff_factor(more, max_attempts);
    assert(later ==> factor.is_none());
}

/// Once an item's failures count as capped, a further failure is capped too, and a success restarts the count in the
/// backoff phase.
pub fn the_capped_phase_lasts_until_a_success(prior: u8)
    requires prior >= 10,
{
    let after = failures_after(prior, FailureStep::Failed);
    let phase = failure_phase(after, false);
    assert(phase == 1);
    let restarted = failures_after(after, FailureStep::Succeeded);
    let phase = failure_phase(restarted, false);
    assert(phase == 0);
}

/// A failure never lowers the count, and only a success restarts it.
pub fn a_failure_never_lowers_the_count(prior: u8) {
    let failed = failures_after(prior, FailureStep::Failed);
    assert(failed >= prior);
    assert(prior < 255 ==> failed == prior + 1);
    let kept = failures_after(prior, FailureStep::Kept);
    assert(kept == prior);
}

} // verus!
