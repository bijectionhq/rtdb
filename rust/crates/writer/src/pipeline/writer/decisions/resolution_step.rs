//! Prepared reads, wave membership and admission at the speculative predecessor.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: writer_burst = RTDB.Writer.Burst.oversizedCopies
pub open spec fn oversized_copies_spec(record_too_large: bool, reads_too_long: bool) -> bool {
    !(!record_too_large && !reads_too_long)
}

// lean-link: writer_burst = RTDB.Writer.Burst.waitForCopies
pub open spec fn wait_for_copies_spec(too_large: bool, reserve_lent: bool) -> bool {
    reserve_lent && !too_large
}

// lean-link: writer_burst = RTDB.Writer.Burst.installedTail
pub open spec fn installed_tail_spec(installed: usize) -> Option<usize> {
    if installed > 0 { Some((installed - 1) as usize) } else { None }
}

// lean-link: writer_burst = RTDB.Writer.Burst.stopAtPinned
pub open spec fn stop_at_pinned_spec(missed: bool, pinned: bool) -> bool {
    pinned && missed
}

// lean-link: writer_burst = RTDB.Writer.Burst.waveMasks
pub open spec fn wave_masks_spec(missed: bool, repays: bool, held: bool) -> bool {
    held && repays && !missed
}

// lean-link: writer_burst = RTDB.Writer.Burst.waveCapacity
pub open spec fn wave_capacity_spec(requests: usize, room: usize) -> usize {
    if requests <= room { requests } else { room }
}

// lean-link: writer_burst = RTDB.Writer.Burst.needsStagedVersions
pub open spec fn needs_staged_versions_spec(index: usize, checks_versions: bool) -> bool {
    checks_versions && index > 0
}

// lean-link: writer_burst = RTDB.Writer.Burst.repairCharge
pub open spec fn repair_charge_spec(charged: u64, bytes: u64) -> u64 {
    if charged >= bytes { charged } else { bytes }
}

// lean-link: writer_burst = RTDB.Writer.Burst.needsReadTask
pub open spec fn needs_read_task_spec(missing: bool, replay: bool) -> bool {
    replay || missing
}

// lean-link: writer_burst = RTDB.Writer.Burst.rebaseLocally
pub open spec fn rebase_locally_spec(same_cut: bool, needs_task: bool) -> bool {
    !(same_cut || needs_task)
}

// lean-link: writer_burst = RTDB.Writer.Burst.eraseRoom
pub open spec fn erase_room_spec(closing: usize, removals: usize) -> usize {
    if closing + removals <= usize::MAX { (closing + removals) as usize } else { usize::MAX }
}

// lean-link: writer_burst = RTDB.Writer.Burst.completeAttempt
pub open spec fn complete_attempt_spec(replayed: bool, suspended: bool) -> bool {
    !(replayed || suspended)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> oversized_copies_spec(record_too_large, reads_too_long),
        out <==> !(!record_too_large && !reads_too_long),
))]
pub(super) fn oversized_copies(record_too_large: bool, reads_too_long: bool) -> bool {
    record_too_large || reads_too_long
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> wait_for_copies_spec(too_large, reserve_lent),
        out <==> reserve_lent && !too_large,
))]
pub(super) fn wait_for_copies(too_large: bool, reserve_lent: bool) -> bool {
    !too_large && reserve_lent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == installed_tail_spec(installed),
        out == if installed == 0 { None } else { Some((installed - 1) as usize) },
))]
pub(super) fn installed_tail(installed: usize) -> Option<usize> {
    if installed == 0 { None } else { Some(installed - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> stop_at_pinned_spec(missed, pinned),
        out <==> missed && pinned,
))]
pub(super) fn stop_at_pinned(missed: bool, pinned: bool) -> bool {
    missed && pinned
}

/// A parallel wave borrows the mark of this pass. After a miss, each member needs its own turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() <==> wave_masks_spec(missed, repays, closure.is_ok()),
        out matches Some(mark) ==> closure == Ok(mark),
))]
pub(super) fn wave_masks<T, E>(missed: bool, repays: bool, closure: Result<T, E>) -> Option<T> {
    let Ok(mark) = closure else { return None };
    if missed || !repays { None } else { Some(mark) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == wave_capacity_spec(requests, room),
        out == if requests <= room { requests } else { room },
))]
pub(super) fn wave_capacity(requests: usize, room: usize) -> usize {
    if room < requests { room } else { requests }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> needs_staged_versions_spec(index, checks_versions),
        out <==> checks_versions && index > 0,
))]
pub(super) fn needs_staged_versions(index: usize, checks_versions: bool) -> bool {
    index != 0 && checks_versions
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == repair_charge_spec(charged, bytes),
        out == if charged >= bytes { charged } else { bytes },
))]
pub(super) fn repair_charge(charged: u64, bytes: u64) -> u64 {
    if bytes > charged { bytes } else { charged }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> needs_read_task_spec(missing, replay),
        out <==> missing || replay,
))]
pub(super) fn needs_read_task(missing: bool, replay: bool) -> bool {
    missing || replay
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> rebase_locally_spec(same_cut, needs_task),
        out <==> !(same_cut || needs_task),
))]
pub(super) fn rebase_locally(same_cut: bool, needs_task: bool) -> bool {
    !same_cut && !needs_task
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == erase_room_spec(closing, removals),
        out == if closing + removals > usize::MAX { usize::MAX } else { (closing + removals) as usize },
))]
pub(super) fn erase_room(closing: usize, removals: usize) -> usize {
    if removals > usize::MAX - closing { usize::MAX } else { closing + removals }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> complete_attempt_spec(replayed, suspended),
        out <==> !(replayed || suspended),
))]
pub(super) fn complete_attempt(replayed: bool, suspended: bool) -> bool {
    !replayed && !suspended
}

#[test]
fn a_wave_needs_the_pass_mark_and_cannot_follow_a_miss() {
    let mark: Result<u64, ()> = Ok(7);
    assert_eq!(wave_masks(false, true, mark), Some(7));
    assert_eq!(wave_masks(true, true, mark), None);
    assert_eq!(wave_masks(false, false, mark), None);
    assert_eq!(wave_masks(false, true, Err::<u64, _>(())), None);
}
