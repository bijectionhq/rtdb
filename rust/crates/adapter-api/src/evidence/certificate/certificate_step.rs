//! Admission of the openings, windows and page bounds that a certificate states.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn above(position: u64, after: u64) -> bool { position >= after }

pub open spec fn bare(first: bool, second: bool, third: bool) -> bool { !first && !second && !third }

pub open spec fn origin(position: u64, frame: bool, sealed: bool) -> bool { position == 0 && !frame && !sealed }
}

/// Only an Exact seal that brings its genesis and its seal bytes opens a frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exact && genesis > 0 && seal > 0),
))]
pub(super) fn seal_inlined(exact: bool, genesis: usize, seal: usize) -> bool {
    exact && genesis > 0 && seal > 0
}

/// A batch digest has the size of a SHA-256 digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length == 32),
))]
pub(super) fn digest_sized(length: usize) -> bool {
    length == 32
}

/// The empty cut needs no frame, and one that carries a frame is not the empty cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> origin(position, frame, sealed),
))]
pub(super) fn origin_stands_alone(position: u64, frame: bool, sealed: bool) -> bool {
    position == 0 && !frame && !sealed
}

/// The stated time is the signed one. A frame that signs no time leaves the stated one as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (signed matches Some(time) ==> stated == Some(time)),
))]
pub(super) fn signed_time_stands(signed: Option<i64>, stated: Option<i64>) -> bool {
    match (signed, stated) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(signed), Some(stated)) => signed == stated,
    }
}

/// A scan page carries its certificate and no evidence beside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bare(anchor, frame, sealed),
))]
pub(super) fn scan_evidence_bare(anchor: bool, frame: bool, sealed: bool) -> bool {
    !anchor && !frame && !sealed
}

/// A page is complete exactly when its window ends where the requested one does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (complete <==> ends_at == requested),
))]
pub(super) fn completes_window(complete: bool, ends_at: Option<u64>, requested: Option<u64>) -> bool {
    let reached = match (ends_at, requested) {
        (None, None) => true,
        (Some(ends_at), Some(requested)) => ends_at == requested,
        (None, Some(_)) | (Some(_), None) => false,
    };
    complete == reached
}

/// A certificate states the version that was asked of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stated == requested),
))]
pub(super) fn version_agrees(stated: u64, requested: u64) -> bool {
    stated == requested
}

/// An owner opening binds no scan window and no read selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!window && !selection),
))]
pub(super) fn owner_opening_bare(window: bool, selection: bool) -> bool {
    !window && !selection
}

/// A selection that names no table asks for the coverage of the whole database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tables == 0),
))]
pub(super) fn covers_database(tables: usize) -> bool {
    tables == 0
}

/// A change page resumes at the asked position, never ends below it, and is neither an owner page nor inherited.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (resumes && above(position, after) && !owner && !inherited),
))]
pub(super) fn change_page_admitted(resumes: bool, position: u64, after: u64, owner: bool, inherited: bool) -> bool {
    resumes && position >= after && !owner && !inherited
}

/// An inherited page resumes at the asked position and ends at a real cut that is not below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (resumes && above(position, after) && position != 0),
))]
pub(super) fn inherited_page_admitted(resumes: bool, position: u64, after: u64) -> bool {
    resumes && position >= after && position != 0
}

/// An inherited page carries no evidence of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bare(sealed, frame, certificate) && !owner),
))]
pub(super) fn inherited_evidence_bare(sealed: bool, frame: bool, certificate: bool, owner: bool) -> bool {
    !sealed && !frame && !certificate && !owner
}

/// An owner page ends between the asked position and the position its owner is complete through.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (resumes && above(position, after) && position <= complete),
))]
pub(super) fn owner_page_bounds(resumes: bool, position: u64, after: u64, complete: u64) -> bool {
    resumes && position >= after && position <= complete
}

/// Within one version a page starts behind a whole event key, and its end, where it has one, is a later whole key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start == Some(32usize) && (end is None || (end == Some(32usize) && later))),
))]
pub(super) fn event_window_admitted(start: Option<usize>, end: Option<usize>, later: bool) -> bool {
    match (start, end) {
        (Some(start), None) => start == 32,
        (Some(start), Some(end)) => start == 32 && end == 32 && later,
        (None, _) => false,
    }
}

/// An owner page names the asked owner and carries no evidence beside the one of its complete position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_owner && bare(sealed, frame, certificate) && !inherited),
))]
pub(super) fn owner_evidence_bare(same_owner: bool, sealed: bool, frame: bool, certificate: bool, inherited: bool) -> bool {
    same_owner && !sealed && !frame && !certificate && !inherited
}
