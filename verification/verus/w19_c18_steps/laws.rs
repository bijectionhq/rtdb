//! Composition and boundary laws for the six production callers.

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



}
