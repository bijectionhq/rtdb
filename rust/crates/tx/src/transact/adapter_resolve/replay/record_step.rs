//! What the parts of a recorded decision must say of each other.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a declared placement asks of a record.
pub(super) enum Placing {
    /// The table lies there already.
    Stands,
    /// The next effect places the table.
    Records,
    /// A placed table never moves, and none is placed at Home again.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn bounded_sum(total: u64, more: u64) -> int {
    if total + more <= u64::MAX { total + more } else { u64::MAX as int }
}
}

/// Whether a premise may say what it does. `created` tells of the binding that it names whether this batch created it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (created is Some && (says_created ==> created == Some(true))),
))]
pub(super) fn premise_holds(created: Option<bool>, says_created: bool) -> bool {
    match created {
        Some(created) => created || !says_created,
        None => false,
    }
}

/// Whether the settlement of a stage only gives bytes back, and at no time of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (timed || predecessor <= next),
))]
pub(super) fn gives_back(timed: bool, next: u64, predecessor: u64) -> bool {
    !timed && next < predecessor
}

/// Whether an instant had been reached at `time`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> time < instant))]
pub(super) fn is_reached(instant: i64, time: i64) -> bool {
    instant <= time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> same,
        out is Records <==> !same && at_home && !to_home,
))]
pub(super) fn placing(same: bool, at_home: bool, to_home: bool) -> Placing {
    if same {
        Placing::Stands
    } else if at_home && !to_home {
        Placing::Records
    } else {
        Placing::Refused
    }
}

/// The copies counted so far and those of one more erase, as far as the count reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bounded_sum(total, more)))]
pub(super) fn add_copies(total: u64, more: u64) -> u64 {
    if more <= u64::MAX - total { total + more } else { u64::MAX }
}

/// Whether the losses of a record account for a copy step. Only a step that finishes names all its copies.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (finished is Some && finished->Some_0 <= counted),
))]
pub(super) fn copies_counted(finished: Option<u64>, counted: u64) -> bool {
    match finished {
        Some(copies) => copies <= counted,
        None => false,
    }
}

/// Whether a refusal says that a bound is full exactly where it has no headroom.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (full <==> headroom == 0)))]
pub(super) fn tells_room(full: bool, headroom: u64) -> bool {
    full == (headroom == 0)
}

/// Whether every ordinal of an ordered set names one of `length` operations. `greatest` is the last of the set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (greatest matches Some(last) ==> last < length),
))]
pub(super) fn ordinals_fit(greatest: Option<u32>, length: usize) -> bool {
    match greatest {
        Some(last) => (last as usize) < length,
        None => true,
    }
}

/// Whether a frame may count an event as expired: its deadline has come, and the frame ends its row or its version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (deadline <= time && (row_ended || version_erased)),
))]
pub(super) fn expiry_explained(deadline: i64, time: i64, row_ended: bool, version_erased: bool) -> bool {
    deadline <= time && (row_ended || version_erased)
}

/// Whether a result belongs to the operation at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ordinal as int == at as int))]
pub(super) fn answers_operation(ordinal: u32, at: usize) -> bool {
    ordinal as usize == at
}

/// Whether a stored interval is the one from `from` to `to`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lower == from && upper == to),
))]
pub(super) fn spans(lower: i64, upper: i64, from: i64, to: i64) -> bool {
    lower == from && upper == to
}
