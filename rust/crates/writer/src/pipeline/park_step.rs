//! What a park concludes from the positions, the epochs and the segments that it reads.
//!
//! `verification/verus/w21_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn lower(one: u64, other: u64) -> u64 {
    if one <= other { one } else { other }
}

pub open spec fn seated(seat: u64, writer: u64, named: bool) -> bool {
    seat == writer && named
}

}

/// Whether a log that answers no head says that its tail is moving: records stand above its commit, and the park failed for that.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> uncommitted && unavailable,
))]
pub(crate) fn finds_moving_tail(uncommitted: bool, unavailable: bool) -> bool {
    uncommitted && unavailable
}

/// The last masking record that the root of a park holds. The log can name one above the end that the root is cut at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lower(masking, end),
))]
pub(crate) fn masked_through(masking: u64, end: u64) -> u64 {
    if masking > end { end } else { masking }
}

/// Whether the root of a park stands at another position than the database was opened at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> through != opened,
))]
pub(crate) fn root_moved(through: u64, opened: u64) -> bool {
    through != opened
}

/// Whether the writer that began a park still has the seat, and the head still names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seated(seat, writer, named),
))]
pub(crate) fn still_seated(seat: u64, writer: u64, named: bool) -> bool {
    named && seat == writer
}

/// Whether a head version is the one that a writer installed, or a later one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> installed <= version,
))]
pub(crate) fn follows_install(version: u64, installed: u64) -> bool {
    version >= installed
}

/// Whether the head still names a rolled segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> segments > 0,
))]
pub(crate) fn holds_tail(segments: usize) -> bool {
    segments > 0
}

/// Whether the record of a rolled segment has no deadline yet, so that its drop did not end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> deadline is None,
))]
pub(crate) fn is_undated<D>(deadline: Option<D>) -> bool {
    match deadline {
        Some(_) => false,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (root == recovered),
))]
pub(super) fn fenced_at_root(recovered: u64, root: u64) -> bool {
    recovered == root
}
