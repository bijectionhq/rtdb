//! Prepared reads, wave membership and admission at the speculative predecessor.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(!record_too_large && !reads_too_long)))]
pub(super) fn oversized_copies(record_too_large: bool, reads_too_long: bool) -> bool {
    record_too_large || reads_too_long
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reserve_lent && !too_large))]
pub(super) fn wait_for_copies(too_large: bool, reserve_lent: bool) -> bool {
    !too_large && reserve_lent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if installed == 0 { None } else { Some((installed - 1) as usize) }))]
pub(super) fn installed_tail(installed: usize) -> Option<usize> {
    if installed == 0 { None } else { Some(installed - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> missed && pinned))]
pub(super) fn stop_at_pinned(missed: bool, pinned: bool) -> bool {
    missed && pinned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if requests <= room { requests } else { room }))]
pub(super) fn wave_capacity(requests: usize, room: usize) -> usize {
    if room < requests { room } else { requests }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> checks_versions && index > 0))]
pub(super) fn needs_staged_versions(index: usize, checks_versions: bool) -> bool {
    index != 0 && checks_versions
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if charged >= bytes { charged } else { bytes }))]
pub(super) fn repair_charge(charged: u64, bytes: u64) -> u64 {
    if bytes > charged { bytes } else { charged }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> missing || replay))]
pub(super) fn needs_read_task(missing: bool, replay: bool) -> bool {
    missing || replay
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(same_cut || needs_task)))]
pub(super) fn rebase_locally(same_cut: bool, needs_task: bool) -> bool {
    !same_cut && !needs_task
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if closing + removals > usize::MAX { usize::MAX } else { (closing + removals) as usize }))]
pub(super) fn erase_room(closing: usize, removals: usize) -> usize {
    if removals > usize::MAX - closing { usize::MAX } else { closing + removals }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(replayed || suspended)))]
pub(super) fn complete_attempt(replayed: bool, suspended: bool) -> bool {
    !replayed && !suspended
}
