//! The arithmetic of the writer's flow estimates.
//!
//! The estimates only shape the size of a group and the moment of a cut. The unpublished budget still admits every byte.
//! `verification/verus/flow_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn margin_of(budget: u64, per_write: u64) -> u64 {
    let write = if per_write < budget / 4 { per_write } else { budget / 4 };
    if write < budget / 8 { budget / 8 } else { write }
}

} // verus!

/// The estimate after one more observation. It takes a rise at once and closes a quarter of a fall.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        observed <= out,
        observed >= previous ==> out == observed,
        observed < previous ==> out < previous,
        observed < previous ==> 4 * (previous - out) >= previous - observed,
        observed < previous ==> 4 * (previous - out) <= previous - observed + 3,
))]
pub(super) fn sampled(previous: u64, observed: u64) -> u64 {
    if observed >= previous { return observed; }
    let fall = previous - observed;
    let quarter = if fall % 4 == 0 { fall / 4 } else { fall / 4 + 1 };
    previous - quarter
}

/// The bytes that a new group may still take of `budget`, beside a margin for reads and for refreshes already accepted.
/// The margin holds one write of the usual size, and at least an eighth and at most a quarter of the budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if used <= budget - margin_of(budget, per_write) { budget - margin_of(budget, per_write) - used } else { 0 },
))]
pub(super) fn free_room(budget: u64, used: u64, per_write: u64) -> u64 {
    let eighth = budget / 8;
    let quarter = budget / 4;
    let write = if per_write < quarter { per_write } else { quarter };
    let margin = if write < eighth { eighth } else { write };
    let open = budget - margin;
    if used <= open { open - used } else { 0 }
}

/// How many writes a group of at most `slots` may hold in `room`. Before the first estimate a write counts as 64 KiB, and
/// a group holds one to 32 of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= slots,
        room == 0 ==> out == 0,
        room > 0 && per_write == 0 ==> out <= 32 && (slots > 0 ==> out > 0),
        room > 0 && per_write > 0 ==> out <= room / per_write && (out == slots || out == room / per_write),
))]
pub(super) fn group_window(room: u64, per_write: u64, slots: u64) -> u64 {
    if room == 0 { return 0; }
    let fits = if per_write > 0 {
        room / per_write
    } else {
        let guess = room / 65536;
        if guess < 1 { 1 } else if guess > 32 { 32 } else { guess }
    };
    if fits < slots { fits } else { slots }
}

/// The unpublished bytes at which a cut begins, where `arriving` more are expected while it publishes. It lies between half
/// of `normal`, so that one stalled store cannot force ever smaller files, and `normal`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= normal,
        normal <= 2 * out,
        arriving <= normal ==> out == normal,
        arriving > normal ==> out == normal - normal / 2 || out == normal - (arriving - normal),
))]
pub(super) fn cut_threshold(normal: u64, arriving: u64) -> u64 {
    if arriving <= normal { return normal; }
    let excess = arriving - normal;
    let half = normal / 2;
    if excess < half { normal - excess } else { normal - half }
}
