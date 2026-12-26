//! What the fields of a keyed interest, a lane guard and a consumed cursor may say together.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a consumed cursor of the wire stands for.
#[derive(Clone, Copy)]
pub(super) enum CursorForm {
    /// The end of a commit.
    Commit,
    /// One receipt of a commit.
    Event,
    /// It names a receipt of the empty commit, which wrote none.
    NoReceipts,
    /// Its receipt does not have the length of one.
    BadReceipt,
}

/// What the guard of a lane states, or the first field that it lacks.
#[derive(Clone, Copy)]
pub(super) enum GuardForm {
    Whole { start: u32, layout: u64, revised: u64 },
    NoStart,
    NoRevision,
    NoLayout,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A version that a guard may name. Zero is that of the empty database, which has no lane.
pub(super) open spec fn names_version(at: Option<u64>) -> bool {
    at matches Some(version) && version > 0
}

/// A lane has a layout no newer than its last revision.
pub(super) open spec fn lays_out(layout: Option<u64>, revised: u64) -> bool {
    layout matches Some(version) && 0 < version <= revised
}

pub(super) open spec fn form_of(position: u64, receipt: Option<usize>) -> CursorForm {
    match receipt {
        None => CursorForm::Commit,
        Some(length) => if position == 0 {
            CursorForm::NoReceipts
        } else if length == 32 {
            CursorForm::Event
        } else {
            CursorForm::BadReceipt
        },
    }
}

}

/// Whether a lookup names the wake of a reaction that has no lane of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reaction && !in_lane),
))]
pub(super) fn wakes_whole(reaction: bool, in_lane: bool) -> bool {
    reaction && !in_lane
}

/// An enrollment asks as a member at the empty commit, without an event receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == Some(0u64), out.1 is None,
))]
pub(super) fn enrollment_host<E>() -> (Option<u64>, Option<E>) {
    (Some(0), None)
}

/// A member's own expired cursor is not evidence that the whole enrollment was erased.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if erased && through > 0 { Some(through) } else { None::<u64> },
))]
pub(super) fn enrollment_loss(erased: bool, through: u64) -> Option<u64> {
    if erased { stated(Some(through)) } else { None }
}

/// Whether a typed place of `length` bytes is there and no longer than a key may be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < length <= most),
))]
pub(super) fn place_stands(length: usize, most: usize) -> bool {
    length != 0 && length <= most
}

/// Whether an interest is bound to no reaction. One that states a part of a binding has to state all of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!no_reaction || !no_lane),
))]
pub(super) fn is_unbound(no_reaction: bool, no_lane: bool) -> bool {
    no_reaction && no_lane
}

/// Whether the guard of a lane is that of the range which the interest asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> guard == range,
))]
pub(super) fn starts_range(guard: u32, range: u32) -> bool {
    guard == range
}

/// The version that a guard was last revised at, where it states one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if names_version(at) { at } else { None::<u64> },
))]
pub(super) fn stated(at: Option<u64>) -> Option<u64> {
    match at {
        Some(version) => if version == 0 { None } else { Some(version) },
        None => None,
    }
}

/// The version of the layout that a guard names, where it can be that of a lane revised at `revised`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if lays_out(layout, revised) { layout } else { None::<u64> },
))]
pub(super) fn layout_within(layout: Option<u64>, revised: u64) -> Option<u64> {
    match stated(layout) {
        Some(version) => if version <= revised { Some(version) } else { None },
        None => None,
    }
}

/// What a guard states. A missing start is told first, then the revision, then the layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NoStart <==> start is None,
        out is NoRevision <==> (start is Some && !names_version(revised)),
        out is NoLayout <==> (start is Some && (revised matches Some(version) && version > 0 && !lays_out(layout, version))),
        out matches GuardForm::Whole { start: at, layout: generation, revised: version }
            ==> (start == Some(at) && layout == Some(generation) && revised == Some(version)),
))]
pub(super) fn guard_form(start: Option<u32>, layout: Option<u64>, revised: Option<u64>) -> GuardForm {
    match (start, stated(revised)) {
        (None, _) => GuardForm::NoStart,
        (Some(_), None) => GuardForm::NoRevision,
        (Some(start), Some(revised)) => match layout_within(layout, revised) {
            Some(layout) => GuardForm::Whole { start, layout, revised },
            None => GuardForm::NoLayout,
        },
    }
}

/// Whether so many bytes are the receipt of a writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length == 32,
))]
pub(super) fn is_receipt(length: usize) -> bool {
    length == 32
}

/// What a cursor at `position` stands for, whose receipt has `receipt` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == form_of(position, receipt),
))]
pub(super) fn cursor_form(position: u64, receipt: Option<usize>) -> CursorForm {
    match receipt {
        None => CursorForm::Commit,
        Some(length) => if position == 0 {
            CursorForm::NoReceipts
        } else if is_receipt(length) {
            CursorForm::Event
        } else {
            CursorForm::BadReceipt
        },
    }
}
