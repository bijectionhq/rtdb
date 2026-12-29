//! Which committed restore the standing of a database names, and which retry it may give up.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Projection {
    /// The record names this restore or a later one.
    Stands,
    /// The restore frame does not follow the cut it was made from, or another restore stands at its position.
    Damaged,
    Ended,
    Open,
}

/// What the record does with the restore whose frame committed at `frame`, made from the log through `source`. `held` is the
/// frame of the restore that the record names, and `same` says that the two agree in everything.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Damaged <==> (source >= frame || (held == Some(frame) && !same)),
        out is Stands <==> (source < frame && match held { Some(at) => frame < at || (frame == at && same), None => false }),
        out is Ended ==> ended,
        out is Open ==> !ended && match held { Some(at) => at < frame, None => true },
))]
pub(super) fn project(held: Option<u64>, same: bool, source: u64, frame: u64, ended: bool) -> Projection {
    if source >= frame { return Projection::Damaged; }
    if let Some(at) = held {
        if frame < at { return Projection::Stands; }
        if frame == at { return if same { Projection::Stands } else { Projection::Damaged }; }
    }
    if ended { Projection::Ended } else { Projection::Open }
}

/// Whether a retry may be given up. The log decided one whose frame it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!committed && !ended),
))]
pub(super) fn may_give_up(committed: bool, ended: bool) -> bool {
    !committed && !ended
}

/// Only the mark for the retry that committed is superseded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_retry { None } else { mark },
))]
pub(super) fn surviving_mark<T>(mark: Option<T>, same_retry: bool) -> Option<T> {
    if same_retry { None } else { mark }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum GiveUp { Stands, Refused, Record }

/// Repeating a recorded abandonment never edits the standing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> marked,
        out is Refused <==> !marked && (committed || ended),
        out is Record <==> !marked && !committed && !ended,
))]
pub(super) fn give_up(marked: bool, committed: bool, ended: bool) -> GiveUp {
    if marked { return GiveUp::Stands; }
    if may_give_up(committed, ended) { GiveUp::Record } else { GiveUp::Refused }
}
