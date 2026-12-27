//! Admission and ordering constraints for a burst and its side refresh.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if slots == 0 { 1usize } else { slots }))]
pub(super) fn nonempty_window(slots: usize) -> usize {
    if slots < 1 { 1 } else { slots }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if records == 0 { 1u64 } else { records as u64 }))]
pub(super) fn mutation_cost(records: usize) -> u64 {
    if records == 0 { 1 } else { records as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(in_flight || unclaimed)))]
pub(super) fn append_idle(in_flight: bool, unclaimed: bool) -> bool {
    !in_flight && !unclaimed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> deadlines && in_flight))]
pub(super) fn deadline_must_wait(deadlines: bool, in_flight: bool) -> bool {
    deadlines && in_flight
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !preparing && !unclaimed && !staged && !refresh))]
pub(super) fn burst_drained(preparing: bool, unclaimed: bool, staged: bool, refresh: bool) -> bool {
    !(preparing || unclaimed || staged || refresh)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> allows && !(pending || barrier || held)))]
pub(super) fn intake_open(allows: bool, pending: bool, barrier: bool, held: bool) -> bool {
    allows && !pending && !barrier && !held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> queued < limit && !(full || barrier || priority)))]
pub(super) fn can_fill(queued: usize, limit: usize, full: bool, barrier: bool, priority: bool) -> bool {
    queued < limit && !full && !barrier && !priority
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(!publication && !fence)))]
pub(super) fn requires_individual(publication: bool, fence: bool) -> bool {
    publication || fence
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> batchable && !(pinned || individual)))]
pub(super) fn bypasses_refresh(pinned: bool, individual: bool, batchable: bool) -> bool {
    !pinned && !individual && batchable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held || active_batches))]
pub(super) fn refresh_priority(held: bool, active_batches: bool) -> bool {
    held || active_batches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pending && !active))]
pub(super) fn start_refresh(active: bool, pending: bool) -> bool {
    !active && pending
}
