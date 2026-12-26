//! Composition and boundary laws for the six production callers.

use crate::{
    addresses_step, bucket_ledger_step, buckets_step, dispatch_step, leases_step, pass_step, second_key_bucket_step, watch_step,
};
use vstd::prelude::*;

verus! {

/// Only a short opening lease without a shared attempt requires a renewal.
proof fn renewal_is_needed_only_once(opening: Option<bool>, attempted: bool)
    ensures !leases_step::reusable(leases_step::short(opening), attempted)
        <==> (opening == Some(false) && !attempted),
{
}

/// Immediate use never forces an attempt, even after an unanswered renewal.
proof fn immediate_use_after_timeout()
    ensures leases_step::retryable(false, true), !leases_step::short(None),
{
}

/// A failed or applied compaction needs a new root before planning sections.
proof fn unchanged_root_requires_a_clean_miss(applied: Option<bool>)
    ensures dispatch_step::sections(false, false, applied) <==> applied == Some(false),
{
}

/// Finishing a job cannot take away capacity.
proof fn completion_keeps_capacity(active: usize, remaining: usize, limit: usize)
    requires remaining <= active, dispatch_step::admits(false, active, limit),
    ensures dispatch_step::admits(false, remaining, limit),
{
}

proof fn local_and_routed_evidence_never_mix(slots: usize, rows: usize, receipts: usize)
    requires slots > 0, rows > 0 || receipts > 0,
    ensures addresses_step::local_section(slots, rows, receipts) is None,
{
}

proof fn columns_must_be_declared_and_strictly_ordered(declared: bool, repeated: bool)
    requires addresses_step::allowed(declared, repeated),
    ensures declared, !repeated,
{
}

/// A failed comparison certifies liveness just as a successful read does.
proof fn a_lost_condition_does_not_count_as_silence()
    ensures
        second_key_bucket_step::failures(second_key_bucket_step::answered(Some(true))) == 0,
        second_key_bucket_step::failures(second_key_bucket_step::answered(None)) == 0,
        second_key_bucket_step::failures(second_key_bucket_step::answered(Some(false))) == 1,
        second_key_bucket_step::wait_seconds(true) < second_key_bucket_step::wait_seconds(false),
{
}

/// Saturation and aggregation preserve the ordering of deadlines.
proof fn oldest_deadline_dominates(confirmed: i64, early: i64, late: i64)
    requires early <= late,
    ensures
        watch_step::older(watch_step::bounded(confirmed - early), watch_step::bounded(confirmed - late))
            == watch_step::bounded(confirmed - early),
{
}

/// Grouping the head results before the expiry results preserves which failure the caller sees.
fn grouping_preserves_the_failure(a: Result<(), u64>, b: Result<(), u64>, c: Result<(), u64>) {
    let heads = buckets_step::first_failure(a, b);
    let tail = buckets_step::first_failure(b, c);
    let left = buckets_step::first_failure(heads, c);
    let right = buckets_step::first_failure(a, tail);
    assert(left == right);
    assert(left is Ok <==> (a is Ok && b is Ok && c is Ok));
}

/// The expiry pass and the floor pass never act on the same bucket.
fn a_floor_advance_excludes_expiry(owner: u128, database: u128, expired: bool, registered: u64, retained: u64) {
    let settled = bucket_ledger_step::is_settled_with(owner == database, expired);
    let raise = pass_step::raise_floor(owner, database, registered, retained);
    assert((settled && raise) <==> (!expired && owner == database && registered < retained));
}

/// A nonzero lifecycle below one microsecond cannot fit in a one-microsecond width.
fn short_ticks_still_need_room(lifecycle: u128, shipper: u128, width: u64, window: u64)
    requires 0 < lifecycle < 1_000, 0 < shipper < 1_000,
{
    let covered = pass_step::cadence_covers(lifecycle, shipper, width, window);
    assert(covered <==> (1 < width && width < window));
}

}
