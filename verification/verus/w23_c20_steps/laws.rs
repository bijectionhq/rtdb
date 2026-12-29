//! How successive decisions preserve the caller's invariants.

use crate::{batch_work_step as work, cohort_step as cohort, refused_step as refusal,
    schema_step as schema, writer_batch_step as writer};
use vstd::prelude::*;

verus! {

proof fn a_client_time_cannot_start_a_stage(request: i64, stage: u64)
    ensures writer::after(stage, writer::clock_allowed(Some(request))) is None,
{
}

proof fn only_success_restores_ownership(stage: u64, ok: bool)
    ensures writer::after(stage, ok) == Some(stage) <==> ok,
{
}

proof fn the_writer_clock_preserves_the_stage(stage: u64)
    ensures writer::after(stage, writer::clock_allowed(None::<i64>)) == Some(stage),
{
}

proof fn an_uncertain_attempt_cannot_clear_the_key(earlier: bool, error: u64)
    ensures !refusal::disclosed(error, refusal::excluded(refusal::Attempt::Uncertain, earlier)).1,
{
}

proof fn hiding_the_database_preserves_key_evidence(attempt: refusal::Attempt, earlier: bool, hidden: u64)
    ensures refusal::disclosed(hidden, refusal::excluded(attempt, earlier)).1
        <==> (!earlier && attempt is NotApplied),
{
}

proof fn reopening_loses_even_a_definite_refusal(error: u64)
    ensures !refusal::disclosed(error, refusal::excluded(refusal::Attempt::NotApplied, true)).1,
{
}

proof fn a_full_stride_preserves_the_check_point(index: int)
    ensures work::boundary(index + 1024) <==> work::boundary(index),
{
}

proof fn a_fresh_stack_spans_four_red_zones()
    ensures work::bytes(2048) == 4 * work::bytes(512),
{
}

proof fn a_time_change_does_not_revive_an_erased_entity(previous: i64, at: i64, erase: bool)
    requires previous != at,
    ensures cohort::resets(Some(previous), at), cohort::route(true, erase) is Behind,
{
}

proof fn a_smaller_row_also_fits(one: usize, other: usize)
    requires one <= other, cohort::fits(other),
    ensures cohort::fits(one),
{
}

proof fn a_recency_partition_keeps_its_width_even_without_a_put(width: u8, put: bool)
    ensures !schema::contributes(put, Some(0usize)), schema::encoded(true, width) == Some(width),
{
}

proof fn only_an_empty_struct_suppresses_a_put(fields: Option<usize>)
    ensures !schema::contributes(true, fields) <==> fields == Some(0usize),
{
}

}
