//! How a queue of submissions counts the places in flight and the earlier entries that a later one waits for.
//!
//! `verification/verus/w38_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The count after one more, or the same count.
pub(super) open spec fn raised(count: usize, more: bool) -> int { if more { count + 1 } else { count as int } }

/// The count after one less, or the same count.
pub(super) open spec fn lowered(count: usize, less: bool) -> int { if less { count - 1 } else { count as int } }

}

/// Whether no further submission may start. Those that wait are not asked then, so the youngest are held back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> active < most))]
pub(super) fn is_full(active: usize, most: usize) -> bool {
    active >= most
}

/// The number of submissions in flight after one more start.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires active < usize::MAX,
    ensures out == raised(active, true),
))]
pub(super) fn after_start(active: usize) -> usize {
    active + 1
}

/// The number of submissions in flight after an entry leaves. One that never started held no place among them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires started ==> active > 0,
    ensures out == lowered(active, started),
))]
pub(super) fn after_leaving(active: usize, started: bool) -> usize {
    if started { active - 1 } else { active }
}

/// How many earlier entries a new one waits for, after one more is compared with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires behind < usize::MAX,
    ensures out == raised(behind, meets),
))]
pub(super) fn with_earlier(behind: usize, meets: bool) -> usize {
    if meets { behind + 1 } else { behind }
}

/// How many earlier entries a later one still waits for, once one of them is gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires meets ==> behind > 0,
    ensures out == lowered(behind, meets),
))]
pub(super) fn still_behind(behind: usize, meets: bool) -> usize {
    if meets { behind - 1 } else { behind }
}

/// The ticket of the entry after the one with `ticket`. Tickets are the order of the queue, so none comes twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ticket < u64::MAX,
    ensures out > ticket, out - ticket == 1,
))]
pub(super) fn next_ticket(ticket: u64) -> u64 {
    ticket + 1
}
