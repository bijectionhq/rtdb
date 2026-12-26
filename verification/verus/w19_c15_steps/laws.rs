//! Composition of the production steps at the boundaries of a fold.

use crate::{batches_step, delivery_step, evidence_step, write_step};
use crate::series_members::{CalendarStep, Direction, calendar_result, growth_slots};
use vstd::prelude::*;

verus! {

proof fn every_nonempty_suffix_makes_progress(limit: usize, buffered: usize, remaining: usize)
    requires remaining > 0,
    ensures 0 < write_step::chunk(write_step::room(limit, buffered), remaining) <= remaining,
{
}

proof fn an_unfilled_group_cannot_overrun(limit: usize, buffered: usize, remaining: usize)
    requires buffered < limit,
    ensures buffered + write_step::chunk(write_step::room(limit, buffered), remaining) <= limit,
{
}

proof fn a_tight_budget_cannot_prevent_a_spill(batch: usize, keys: usize, small: usize, large: usize)
    requires small <= large, batches_step::spills(batch, keys, large),
    ensures batches_step::spills(batch, keys, small),
{
}

proof fn first_small_batch_bypasses_the_estimate(rows: usize)
    requires rows < 128,
    ensures !batches_step::estimates(0, rows),
{
}

proof fn signed_decimal_limits()
    ensures
        delivery_step::representable(delivery_step::decimal(-922337203685477580, 8, true)),
        !delivery_step::representable(delivery_step::decimal(-922337203685477580, 9, true)),
        delivery_step::representable(delivery_step::decimal(922337203685477580, 7, false)),
        !delivery_step::representable(delivery_step::decimal(922337203685477580, 8, false)),
{
}

proof fn an_inclusive_endpoint_is_emitted_once(
    way: Direction, end: (i64, i64), emitted: usize, first: CalendarStep, next: CalendarStep,
)
    requires
        emitted < 0x7fff_ffff,
        calendar_result(way, end, end, true, emitted, false, first),
        calendar_result(way, end, end, true, (emitted + 1) as usize, true, next),
    ensures
        first == (CalendarStep::Emit { count: (emitted + 1) as usize, last: true }),
        next is Done,
{
}

proof fn growth_fits_the_remaining_slots(used: usize)
    requires used < 0x7fff_ffff,
    ensures
        0 < growth_slots(used) <= 0x7fff_ffff - used,
        used >= 0x4000_0000 ==> used + growth_slots(used) == 0x7fff_ffff,
{
}

proof fn retirement_only_admits_kept_evidence(at: u64, through: u64)
    requires at <= through,
    ensures
        evidence_step::covered(at, through) && evidence_step::fallback(true, false),
        !evidence_step::fallback(false, false),
        !evidence_step::fallback(true, true),
{
}

proof fn an_issuer_is_reported_at_most_once(named: usize, limit: usize)
    requires evidence_step::report(named, limit, false),
    ensures !evidence_step::report((named + 1) as usize, limit, true),
{
}

}
