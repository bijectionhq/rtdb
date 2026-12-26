//! Composition of the decisions used by the production callers.

use crate::{lowering_step, partition_step, spans_step, suspension_step, tzdb_step, write_retry_step};
use vstd::prelude::*;

verus! {

proof fn newer_capture_preserves_freshness(first: i64, next: i64, floor: Option<i64>)
    requires first <= next, partition_step::fresh(Some(first), floor),
    ensures partition_step::fresh(Some(next), floor),
{
}

proof fn replacing_either_input_forces_a_rebuild(live: bool, tables: bool)
    requires !live || !tables,
    ensures !partition_step::reusable(live, tables),
{
}

proof fn the_end_of_day_encodes_midnight()
    ensures tzdb_step::compact_hour(24) == tzdb_step::compact_hour(0),
{
}

proof fn a_half_hour_saving_stays_in_range(standard: int)
    requires tzdb_step::legal_offset(standard), standard <= 63000,
    ensures tzdb_step::legal_offset(standard + 1800),
{
}

proof fn both_suspension_phases_restrict_writes(fence: u64)
    ensures
        suspension_step::suspended(suspension_step::Suspension::<u64>::Pending),
        suspension_step::suspended(suspension_step::Suspension::Decided(fence)),
{
}

proof fn a_retained_head_was_readable_before_the_floor_rose(head: u64, old_floor: u64, floor: u64)
    requires old_floor <= floor, suspension_step::readable(head, floor),
    ensures suspension_step::readable(head, old_floor),
{
}

proof fn no_hit_or_failed_lookup_settles_prior_use()
    ensures !write_retry_step::conclusive(Some(true)), !write_retry_step::conclusive(None),
{
}

proof fn either_hold_signal_requires_redaction(fenced: bool)
    ensures write_retry_step::private_reason(!fenced, fenced),
{
}

proof fn a_settled_block_cannot_also_be_deleted(spent: u64, grant: u64)
    requires lowering_step::settled(spent, grant),
    ensures !lowering_step::removable(Some(grant)),
{
}

proof fn a_join_never_loses_an_unbounded_end(last: usize, next: usize, earlier: bool)
    requires spans_step::open_end(last) || spans_step::open_end(next),
    ensures spans_step::open_end(if spans_step::retained(last, next, earlier) { last } else { next }),
{
}

}
