//! Admission and ordering constraints for a burst and its side refresh.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: writer_burst = RTDB.Writer.Burst.nonemptyWindow
pub open spec fn nonempty_window_spec(slots: usize) -> usize {
    if slots > 0 { slots } else { 1 }
}

// lean-link: writer_burst = RTDB.Writer.Burst.mutationCost
pub open spec fn mutation_cost_spec(records: usize) -> nat {
    if records > 0 { records as nat } else { 1 }
}

// lean-link: writer_burst = RTDB.Writer.Burst.appendIdle
pub open spec fn append_idle_spec(in_flight: bool, unclaimed: bool) -> bool {
    !(in_flight || unclaimed)
}

// lean-link: writer_burst = RTDB.Writer.Burst.deadlineMustWait
pub open spec fn deadline_must_wait_spec(deadlines: bool, in_flight: bool) -> bool {
    in_flight && deadlines
}

// lean-link: writer_burst = RTDB.Writer.Burst.burstDrained
pub open spec fn burst_drained_spec(preparing: bool, unclaimed: bool, staged: bool, refresh: bool) -> bool {
    !preparing && !unclaimed && !staged && !refresh
}

// lean-link: writer_burst = RTDB.Writer.Burst.intakeOpen
pub open spec fn intake_open_spec(allows: bool, pending: bool, barrier: bool, held: bool) -> bool {
    allows && !(pending || barrier || held)
}

// lean-link: writer_burst = RTDB.Writer.Burst.canFill
pub open spec fn can_fill_spec(queued: usize, limit: usize, full: bool, barrier: bool, priority: bool) -> bool {
    queued < limit && !(full || barrier || priority)
}

// lean-link: writer_burst = RTDB.Writer.Burst.joinsBurst
pub open spec fn joins_burst_spec(erases: bool, validation_only: bool, ticketed: bool) -> bool {
    !(erases || validation_only || ticketed)
}

// lean-link: writer_burst = RTDB.Writer.Burst.bypassesRefresh
pub open spec fn bypasses_refresh_spec(pinned: bool, individual: bool, batchable: bool) -> bool {
    batchable && !(pinned || individual)
}

// lean-link: writer_burst = RTDB.Writer.Burst.refreshPriority
pub open spec fn refresh_priority_spec(held: bool, active_batches: bool) -> bool {
    active_batches || held
}

// lean-link: writer_burst = RTDB.Writer.Burst.startRefresh
pub open spec fn start_refresh_spec(active: bool, pending: bool) -> bool {
    pending && !active
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == nonempty_window_spec(slots),
        out == if slots == 0 { 1usize } else { slots },
))]
pub(super) fn nonempty_window(slots: usize) -> usize {
    if slots < 1 { 1 } else { slots }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == mutation_cost_spec(records),
        out == if records == 0 { 1u64 } else { records as u64 },
))]
pub(super) fn mutation_cost(records: usize) -> u64 {
    if records == 0 { 1 } else { records as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> append_idle_spec(in_flight, unclaimed),
        out <==> !(in_flight || unclaimed),
))]
pub(super) fn append_idle(in_flight: bool, unclaimed: bool) -> bool {
    !in_flight && !unclaimed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> deadline_must_wait_spec(deadlines, in_flight),
        out <==> deadlines && in_flight,
))]
pub(super) fn deadline_must_wait(deadlines: bool, in_flight: bool) -> bool {
    deadlines && in_flight
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> burst_drained_spec(preparing, unclaimed, staged, refresh),
        out <==> !preparing && !unclaimed && !staged && !refresh,
))]
pub(super) fn burst_drained(preparing: bool, unclaimed: bool, staged: bool, refresh: bool) -> bool {
    !(preparing || unclaimed || staged || refresh)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> intake_open_spec(allows, pending, barrier, held),
        out <==> allows && !(pending || barrier || held),
))]
pub(super) fn intake_open(allows: bool, pending: bool, barrier: bool, held: bool) -> bool {
    allows && !pending && !barrier && !held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> can_fill_spec(queued, limit, full, barrier, priority),
        out <==> queued < limit && !(full || barrier || priority),
))]
pub(super) fn can_fill(queued: usize, limit: usize, full: bool, barrier: bool, priority: bool) -> bool {
    queued < limit && !full && !barrier && !priority
}

/// Erasures, validation-only requests and dedicated attempts each require serial admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> joins_burst_spec(erases, validation_only, ticketed),
))]
pub(super) fn joins_burst(erases: bool, validation_only: bool, ticketed: bool) -> bool {
    !erases && !validation_only && !ticketed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> bypasses_refresh_spec(pinned, individual, batchable),
        out <==> batchable && !(pinned || individual),
))]
pub(super) fn bypasses_refresh(pinned: bool, individual: bool, batchable: bool) -> bool {
    !pinned && !individual && batchable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> refresh_priority_spec(held, active_batches),
        out <==> held || active_batches,
))]
pub(super) fn refresh_priority(held: bool, active_batches: bool) -> bool {
    held || active_batches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> start_refresh_spec(active, pending),
        out <==> pending && !active,
))]
pub(super) fn start_refresh(active: bool, pending: bool) -> bool {
    !active && pending
}
