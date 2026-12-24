//! What a record that is written once may become, and how long a prepared seal is kept.
//!
//! `verification/verus/seal_draft` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A write of a record that never changes, where its key was looked up.
pub(super) enum Once {
    /// Nothing is there.
    First,
    /// The same bytes are there already.
    Again,
    /// Other bytes are there, which stay.
    Conflict,
}

/// `same` compares what is there with what is written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is First <==> same is None,
        out is Again <==> same == Some(true),
))]
pub(super) fn once(same: Option<bool>) -> Once {
    match same {
        None => Once::First,
        Some(true) => Once::Again,
        Some(false) => Once::Conflict,
    }
}

/// The first head version that prepared seals are still kept for, after everything before `keep_from` was let go. None if
/// nothing changes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> keep_from <= kept_from,
        out matches Some(next) ==> next == keep_from,
))]
pub(super) fn retires(kept_from: u64, keep_from: u64) -> Option<u64> {
    if keep_from <= kept_from { None } else { Some(keep_from) }
}

/// Whether a seal over the head at `predecessor` may still be prepared. Below that, the head has been sealed again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (predecessor >= kept_from)))]
pub(super) fn may_prepare(kept_from: u64, predecessor: u64) -> bool { predecessor >= kept_from }

/// Where the control of a head is read from.
pub(super) enum Control {
    /// In the annex itself, which only the standing of a head without a record is.
    Inline,
    Record,
    /// The head names a control of another kind, or none.
    Refused,
}

/// `named` says whether the control that the head names is of the wanted kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Record <==> named == Some(true),
        out is Inline <==> named is None && standing,
))]
pub(super) fn control(named: Option<bool>, standing: bool) -> Control {
    match named {
        Some(true) => Control::Record,
        Some(false) => Control::Refused,
        None => if standing { Control::Inline } else { Control::Refused },
    }
}
