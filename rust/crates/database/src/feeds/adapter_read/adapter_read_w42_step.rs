//! When one ordered scan suffices and where it checks a stored visibility label.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn accessible(overlays: bool, rows: bool, places: bool, split: bool) -> bool {
    !overlays && !split && (rows ==> places)
}

pub(super) open spec fn lookup<C>(column: C, stored: bool, indexed: bool) -> (bool, Option<C>) {
    if !stored || !indexed { (true, None) } else { (false, Some(column)) }
}

}

/// A base fetch can fill a missing column, but cannot discover a missing candidate.
/// A count may still use the index when the places alone do not prove access.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> accessible(overlays, rows, places, split),
        out is Some ==> out == Some(places),
))]
pub(super) fn scan_access(overlays: bool, rows: bool, places: bool, split: bool) -> Option<bool> {
    if overlays || split || (rows && !places) { None } else { Some(places) }
}

/// A label is checked either by fetching the row or by reading that exact column of the index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lookup(column, stored, indexed),
))]
pub(super) fn label_lookup<C>(column: C, stored: bool, indexed: bool) -> (bool, Option<C>) {
    if stored && indexed { (false, Some(column)) } else { (true, None) }
}
