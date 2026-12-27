//! The slots of the second copies, when their delay is computed again, and which answers count.
//!
//! `verification/verus/w38_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::hedge_step::Answer;

#[cfg(verus_keep_ghost)]
verus! {

/// A served read is an answer. Of the others, only a cause that the other copy need not share is passed over.
pub(super) open spec fn class(served: bool, local: bool) -> Answer {
    if served { Answer::Served } else if local { Answer::Transient } else { Answer::Final }
}

pub(super) open spec fn within(measured: int, floor: int, ceiling: int) -> int {
    if measured < floor { floor } else if measured > ceiling { ceiling } else { measured }
}

}

/// The copies in flight after one more, for which `spend` found a free slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires active < u32::MAX,
    ensures out == active + 1,
))]
pub(super) fn occupied(active: u32) -> u32 {
    active + 1
}

/// The copies in flight after one of them ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires active > 0,
    ensures out + 1 == active,
))]
pub(super) fn released(active: u32) -> u32 {
    active - 1
}

/// Whether the delay is computed again: the window has its reads, and has been open for `refresh` nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reads >= window && open >= refresh))]
pub(super) fn is_due(reads: u64, window: u64, open: u128, refresh: u128) -> bool {
    reads >= window && open >= refresh
}

/// The delay of the second copy in nanoseconds, from the measured one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires floor <= ceiling,
    ensures out == within(measured as int, floor as int, ceiling as int), floor <= out <= ceiling,
))]
pub(super) fn bounded(measured: u128, floor: u64, ceiling: u64) -> u64 {
    if measured < floor as u128 {
        floor
    } else if measured > ceiling as u128 {
        ceiling
    } else {
        measured as u64
    }
}

/// What an exchange came back with, where `local` says that the other copy need not fail in the same way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == class(served, local)))]
pub(super) fn classified(served: bool, local: bool) -> Answer {
    if served {
        Answer::Served
    } else if local {
        Answer::Transient
    } else {
        Answer::Final
    }
}

/// Whether a finished read earns a share of a copy and counts for the delay. A refusal says nothing of either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> answer is Served))]
pub(super) fn earns(answer: Answer) -> bool {
    match answer {
        Answer::Served => true,
        Answer::Transient | Answer::Final => false,
    }
}
