//! What the frames and the anchor of an audited read must be for its rows to count as proved. Verus area `audit_bound`.
//!
//! The caller has checked each signature, and that the cell certified the writer behind it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a frame is there to show.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Shows {
    /// The cut of the answer.
    Cut,
    /// A catalog root that was published at or before the cut.
    Root,
    /// The write of a row that names this version as its origin.
    Origin(u64),
}

/// Whether a frame at `version` shows it for an answer at `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version <= cut && match shows {
        Shows::Cut => version == cut,
        Shows::Root => true,
        Shows::Origin(origin) => version == origin,
    }),
))]
pub(super) fn frame_shows(shows: Shows, version: u64, cut: u64) -> bool {
    if version > cut {
        return false;
    }
    match shows {
        Shows::Cut => version == cut,
        Shows::Root => true,
        Shows::Origin(origin) => version == origin,
    }
}

/// Whether there is a row to prove, and one proof for each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rows > 0 && proofs == rows)))]
pub(super) fn proves_every_row(rows: usize, proofs: usize) -> bool {
    rows > 0 && proofs == rows
}

/// Whether a quorum that closed `closed_segment` through `through` holds the frame at position `at` of `segment`. A later
/// segment of the database does not say what it kept of an earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (closed_segment == segment && at <= through)))]
pub(super) fn anchor_holds(closed_segment: u128, through: u64, segment: u128, at: u64) -> bool {
    closed_segment == segment && at <= through
}
