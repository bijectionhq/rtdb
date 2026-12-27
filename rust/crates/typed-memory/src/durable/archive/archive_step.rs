//! What an archive takes for the next commit, for a whole segment and for a base.
//!
//! `verification/verus/w31_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The commit after a point has the `next` place, and its time does not go back.
pub(super) open spec fn follows(next: u64, sequence: u64, prior: u64, time: u64) -> bool {
    next == sequence && prior <= time
}

/// What is left of a room behind one body and its prefix. Below zero they do not fit.
pub(super) open spec fn left_after(room: int, body: int, prefix: int) -> int { room - body - prefix }

}

/// Whether an object of `length` bytes may be stored or read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> length > most))]
pub(super) fn fits(length: usize, most: usize) -> bool {
    length <= most
}

/// Whether a base is the one that the index names. The `first` base of an archive is its own cut, and a later one stands at the
/// cut of the decision that it was made at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> previous && time && sequence,
        out && first ==> own_cut,
        previous && time && sequence && (own_cut || !first) ==> out,
))]
pub(super) fn is_named_base(previous: bool, time: bool, sequence: bool, first: bool, own_cut: bool) -> bool {
    previous && time && sequence && (!first || own_cut)
}

/// Whether a row may follow in a base. `rises` compares it with the row before it, and the first row has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rises != Some(false)))]
pub(super) fn may_follow(rises: Option<bool>) -> bool {
    match rises {
        Some(rises) => rises,
        None => true,
    }
}

/// Whether a commit is the one after a point: it has the `next` place, and its time does not go back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> follows(next, sequence, prior, time)))]
pub(super) fn succeeds(next: u64, sequence: u64, prior: u64, time: u64) -> bool {
    next == sequence && prior <= time
}

/// What is left of a segment behind one more body and its prefix, or `None` where they do not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(left) ==> left == left_after(room as int, body as int, prefix as int),
        out is None ==> left_after(room as int, body as int, prefix as int) < 0,
))]
pub(super) fn room_after(room: usize, body: usize, prefix: usize) -> Option<usize> {
    if body <= room && prefix <= room - body {
        Some(room - body - prefix)
    } else {
        None
    }
}

/// Whether a segment that was read is the one of its entry: it has a commit, which begins at the time that the entry names, and
/// it ends at the entry's point.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first == Some(named) && ends))]
pub(super) fn is_named_segment(first: Option<u64>, named: u64, ends: bool) -> bool {
    match first {
        Some(first) => first == named && ends,
        None => false,
    }
}

/// Whether a resolved point keeps to the pin of the caller. Without a pin every point does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> pinned == Some(false)))]
pub(super) fn keeps_pin(pinned: Option<bool>) -> bool {
    match pinned {
        Some(same) => same,
        None => true,
    }
}

/// Whether a replay ended at the physical tip: the same point, told by the same object.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !point || !object))]
pub(super) fn is_tip(point: bool, object: bool) -> bool {
    point && object
}

/// Whether a row leaves the replay. None of an erased subject does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> !erased, !erased ==> out))]
pub(super) fn is_live(erased: bool) -> bool {
    !erased
}
