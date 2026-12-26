//! Composition laws for production step contracts.

use crate::{digest_step, reaction_debt_step, router_step, sample_retention_step, space_step, structural_epochs_step};
use vstd::prelude::*;

verus! {

/// A cache hit at the requested block still has to validate the occurrence at the standing slot.
fn a_cached_slot_keeps_its_instant_and_origin(
    held: usize, asked: usize, instant: i64, actual: i64, origin: u64, sample: u32,
) {
    let reused = sample_retention_step::same_block(held, asked);
    let received = if reused {
        sample_retention_step::checked_slot(instant, actual, origin, sample)
    } else {
        None
    };
    assert(received is Some <==> held == asked && instant == actual);
    assert(received is Some ==> received == Some((origin, sample)));
}

proof fn buffered_write_conserves_bytes(used: usize, incoming: usize, capacity: usize)
    requires used <= capacity,
    ensures
        digest_step::pending(used, incoming, capacity) <= capacity,
        digest_step::pending(used, incoming, capacity)
            + (if digest_step::spills(used, incoming, capacity) { used as int } else { 0 })
            + (if incoming > capacity { incoming as int } else { 0 }) == used + incoming,
{
}

/// A stopped retry keeps the original refusal, but schedules neither a judgment nor a timer attempt.
fn stopped_retry_keeps_only_the_cause<E: Copy>(cause: E, held: Option<u64>, due: u64, epoch: u64) {
    let retry = space_step::activity(Some(cause), None);
    let stopped = space_step::after_stop(retry);
    assert(stopped == Some(space_step::Activity::Refused(cause)));
    if let Some(mark) = stopped {
        let runs = space_step::running(&mark);
        let next = space_step::next_due(held, runs, due);
        let attempt = space_step::timer_attempt(runs, epoch);
        assert(next == held && attempt is None);
    }
}

/// A fresh refusal supplants the previous one even when both refer to the same act.
fn the_latest_refusal_stands<E: Copy>(old: E, new: E) {
    let fresh = space_step::activity(Some(old), Some(new));
    let held = space_step::after_stop(fresh);
    assert(held == Some(space_step::Activity::Refused(new)));
}

proof fn stopped_refusals_do_not_delay_the_timer(held: Option<u64>, due: u64)
    ensures
        space_step::retained(false, true),
        space_step::scheduled(held, false, due) == held,
{
}

proof fn timer_order_does_not_depend_on_act_order(a: u64, b: u64)
    ensures space_step::scheduled(Some(a), true, b) == space_step::scheduled(Some(b), true, a),
{
}

proof fn an_upgrade_seeds_even_without_edits(root: u64)
    ensures
        reaction_debt_step::edits_needed(0, true),
        reaction_debt_step::seed(Some(root), false) == Some(Some(root)),
        reaction_debt_step::seed(Some(root), true) is None,
        reaction_debt_step::tag(false) != reaction_debt_step::tag(true),
{
}

proof fn a_serialized_change_has_the_shape_of_its_mask(bits: Option<u64>)
    requires bits != Some(0u64),
    ensures structural_epochs_step::valid_change(bits is Some, bits),
{
}

proof fn domain_encodings_are_disjoint(partitioned: bool, buckets: usize, width: usize)
    ensures !(structural_epochs_step::whole(partitioned, buckets)
        && structural_epochs_step::partition(partitioned, buckets, width)),
{
}

proof fn a_stricter_cap_keeps_a_subset(at: i64, inner: i64, outer: i64)
    requires inner <= outer, sample_retention_step::capped(at, inner),
    ensures sample_retention_step::capped(at, outer),
{
}

proof fn an_earlier_waiting_erase_respects_the_valid_time_cap(now: i64, legal: i64, wait: i64)
    requires now <= wait, wait <= legal,
    ensures
        router_step::bounded(now, legal, Some(wait)) == wait,
        sample_retention_step::capped(router_step::bounded(now, legal, Some(wait)), legal),
{
}

proof fn a_standalone_erase_has_a_pair_and_no_unordered_successor(pairs: usize, tail: usize, increasing: bool)
    requires router_step::taint_batch_spec(pairs, tail), router_step::taint_follows_spec(Some(increasing)),
    ensures 2 * pairs + tail >= 2, tail == 0, increasing, router_step::taint_follows_spec(None),
{
}

proof fn a_recorded_calibration_follows_a_retained_activation(staged: u64, active: u64, written: u64)
    requires router_step::measured(staged, active, written),
    ensures
        router_step::retained(true, active, written),
        sample_retention_step::settled(staged, written),
{
}

}
