//! How far a retention window collects, and which evidence it keeps.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a walk over the retained cuts does with one of them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CutWalk {
    /// A restore undid the cut, so it is no basis.
    Skips,
    /// The floor may rise to the cut.
    Takes,
    Stops,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn walks(undone: bool, passed: Option<bool>) -> CutWalk {
    if undone {
        CutWalk::Skips
    } else if passed == Some(true) {
        CutWalk::Takes
    } else {
        CutWalk::Stops
    }
}

}

/// What the walk does with a cut. `passed` says whether the window of its time is over, and nothing for a cut without a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == walks(undone, passed),
        out is Takes ==> !undone && passed == Some(true),
))]
pub(super) fn walk_cut(undone: bool, passed: Option<bool>) -> CutWalk {
    if undone {
        CutWalk::Skips
    } else {
        match passed {
            Some(true) => CutWalk::Takes,
            Some(false) | None => CutWalk::Stops,
        }
    }
}

/// The first position above the floor, if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> floor == u64::MAX,
        out matches Some(first) ==> first == floor + 1,
))]
pub(super) fn above_floor(floor: u64) -> Option<u64> {
    if floor < u64::MAX { Some(floor + 1) } else { None }
}

/// The first position with a frame at or above the floor. Genesis has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        out >= floor,
        out == floor || (floor == 0 && out == 1),
))]
pub(super) fn first_frame(floor: u64) -> u64 {
    if floor == 0 { 1 } else { floor }
}

/// Whether a receipt stays: its position is one of this history, and its evidence is still owed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !excluded && owed,
))]
pub(super) fn receipt_stays(excluded: bool, owed: bool) -> bool {
    !excluded && owed
}

/// Whether a collection would raise the floor of a terminal image, which is frozen.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> terminal && requested > floor,
        requested <= floor ==> !out,
))]
pub(super) fn raises_frozen_floor(terminal: bool, requested: u64, floor: u64) -> bool {
    terminal && requested > floor
}

/// Whether a stored pin is taken back. Neither end of it may lie in the gap between the cut and the root of a birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !after_excluded && !at_excluded && bounded,
))]
pub(super) fn pin_restores(after_excluded: bool, at_excluded: bool, bounded: bool) -> bool {
    !(after_excluded || at_excluded) && bounded
}
