//! How long an ordered submission may wait before it is ordered again, and how often it may be probed.
//!
//! Both ends are fixed, so no refusal orders a submission again forever. `verification/verus/park_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn room(caller_end: Option<i64>, now: i64, limit: u64) -> int {
    match caller_end {
        None => limit as int,
        Some(end) => if end <= now {
            0
        } else if end - now < limit {
            end - now
        } else {
            limit as int
        },
    }
}

} // verus!

/// The microseconds that a submission may wait from `now` on: to the end its caller set, and at most `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == room(caller_end, now, limit)))]
pub(super) fn park_room(caller_end: Option<i64>, now: i64, limit: u64) -> u64 {
    match caller_end {
        None => limit,
        Some(end) => {
            if end <= now { return 0; }
            let left = (end as i128 - now as i128) as u64;
            if left < limit { left } else { limit }
        }
    }
}

/// The round after `taken` probe rounds, or `None` once `most` were taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (taken < most),
        out is Some ==> out->0 == taken + 1,
))]
pub(super) fn next_round(taken: u32, most: u32) -> Option<u32> {
    if taken < most { Some(taken + 1) } else { None }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RefusalAction { Wait, Lookup, Answer }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Wait <==> waits,
        out is Lookup <==> !waits && lacks_answers,
        out is Answer <==> !waits && !lacks_answers,
))]
pub(super) fn refusal_action(waits: bool, lacks_answers: bool) -> RefusalAction {
    if waits { RefusalAction::Wait }
    else if lacks_answers { RefusalAction::Lookup }
    else { RefusalAction::Answer }
}
