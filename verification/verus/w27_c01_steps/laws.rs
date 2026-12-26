//! What the decisions of the five production callers hold together.

use crate::candidate_step::{Fenced, decided, parted, rewritten};
use crate::supervision::{Cause, HostEvent, HostSource, Supervising};
use crate::supervision_step::{acts, heard, hears, order};
use vstd::prelude::*;

verus! {

/// No two sources have one place, so the order in which a process takes its news is never open.
proof fn no_two_sources_share_a_place(one: HostSource, other: HostSource)
    requires order(one) == order(other),
    ensures one == other,
{
}

/// Nothing interrupts a drain or the stop of the components.
proof fn an_act_hears_nothing(state: Supervising, source: HostSource)
    requires acts(state) is Some,
    ensures !heard(state, source),
{
}

/// A process that runs always hears its handle, its own exit and its components.
proof fn a_running_process_can_be_stopped(state: Supervising, source: HostSource)
    requires state.runs(), !(source is Ready),
    ensures heard(state, source),
{
}

/// Whatever reaches a process that stops, it hears no source from then on.
pub(crate) fn a_stopping_process_stays_deaf(cause: Cause, event: HostEvent, source: HostSource) -> (out: bool)
    ensures !out,
{
    let next = Supervising::Stopping(cause).turn(event);
    hears(&next, source)
}

/// However often a record is rewritten, it keeps the fence that it was decided under.
pub(crate) fn a_rewritten_record_keeps_its_fence<R, T>(first: R, second: R, armed: Option<T>) -> (out: Fenced<R, T>)
    ensures out.record == second, out.settles_before == armed,
{
    let (_, fence) = parted(decided(first, armed));
    rewritten(second, fence)
}

/// A row that ended at the instant of the read is not in the answer.
proof fn a_row_that_ended_at_the_read_is_not_held(expiry: i64)
    ensures !held(Some(expiry), expiry),
{
}

/// A row that a later read still held was held by each earlier one.
proof fn an_earlier_read_holds_no_less(earlier: i64, later: i64, expiry: i64)
    requires earlier <= later, held(Some(later), expiry),
    ensures held(Some(earlier), expiry),
{
}

/// No valid time ends after one that never ends.
proof fn an_open_end_is_the_last(end: i64)
    ensures end_of(Some(end)) <= end_of(None),
{
}

}
