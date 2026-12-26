//! What a restore asks of its seat, the register and the history before it goes on.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the seat that restores still writes: under the epoch that it was granted, over the head that was just read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seat_epoch == granted_epoch && over_head,
))]
pub(super) fn seat_stands(seat_epoch: u64, granted_epoch: u64, over_head: bool) -> bool {
    seat_epoch == granted_epoch && over_head
}

/// Whether the root of a parked head is still to be registered. `selected` is `None` where the register is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> selected != Some(true),
))]
pub(super) fn awaits_register(selected: Option<bool>) -> bool {
    match selected {
        Some(selected) => !selected,
        None => true,
    }
}

/// Whether the time of a cut is looked up in the history: its evidence is the birth of a fork, which names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at_birth && !timed,
))]
pub(super) fn looks_up_time(at_birth: bool, timed: bool) -> bool {
    at_birth && !timed
}
