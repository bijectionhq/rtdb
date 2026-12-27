//! Which frames of a sealed batch a read looks at, and whether a segment holds a position.
//!
//! `verification/verus/w16_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether `position` is one of the positions from `at` to `last`.
pub open spec fn asked(position: int, at: int, last: int) -> bool { at <= position <= last }

}

/// Whether the frame at `position` is one of those that a read from `at` to `last` asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == asked(position as int, at as int, last as int)))]
pub(super) fn is_asked(position: u64, at: u64, last: u64) -> bool { at <= position && position <= last }

/// The position of the frame at `offset` in the batch that follows `previous_last`. `None` past the last position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(position) => position == previous_last + 1 + offset,
        None => previous_last + 1 + offset > u64::MAX,
    },
))]
pub(super) fn frame_position(previous_last: u64, offset: u64) -> Option<u64> {
    let Some(first) = previous_last.checked_add(1) else { return None; };
    first.checked_add(offset)
}

/// How many of the `frames` of a batch are looked at: none of a batch that does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures fits ==> out == frames, !fits ==> out == 0))]
pub(super) fn frames_read(fits: bool, frames: usize) -> usize { if fits { frames } else { 0 } }

/// Whether the frames read so far may owe an erase, with one more frame that `may_owe` one. Only a frame that is asked for counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        owed ==> out,
        !owed ==> (out <==> asked && may_owe),
))]
pub(super) fn still_owes(owed: bool, asked: bool, may_owe: bool) -> bool { owed || (asked && may_owe) }

/// Whether `from` lies below the first segment position, `base`. The members of a segment say nothing about an older one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> base <= from))]
pub(super) fn is_below(from: u64, base: u64) -> bool { from < base }

/// Whether the segment from `base` through `end` holds the position `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (base <= at <= end)))]
pub(super) fn is_held(at: u64, base: u64, end: u64) -> bool { base <= at && at <= end }

/// A foreign checkpoint marks the boundary of this log, even when it names a recorded segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same_log { Some(checkpoint) } else { None },
))]
pub(super) fn checkpoint_step<T>(checkpoint: T, same_log: bool) -> Option<T> {
    if same_log { Some(checkpoint) } else { None }
}
