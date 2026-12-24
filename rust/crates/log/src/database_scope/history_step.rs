//! What the refusal of a read says of one position of a log.
//!
//! A position that a segment held is told as released only under a drop or a trim that a checkpoint covered. Keepers that no
//! longer hold it, or whose lease ended, give a loss with its range, never a quiet end of the log.
//!
//! `verification/verus/refused_read` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the keepers of a segment don't give a position.
#[derive(Clone, Copy)]
pub(super) enum Gone {
    /// They trimmed everything before this position.
    Trimmed(u64),
    /// The key of the segment is retired, which takes a checkpoint that covers the segment.
    Dropped,
    /// Their lease on the segment ended with no checkpoint over it.
    Lapsed,
    /// A quorum of them knows nothing of the segment.
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Whether `base` through `end` are the positions of a segment. An empty one ends right before its base.
pub(super) open spec fn sound(base: u64, end: u64) -> bool {
    0 < base <= end + 1
}

pub(super) open spec fn later(at: u64, end: u64) -> u64 {
    if at > end { at } else { end }
}
}

/// What a sealed segment that its keepers no longer give says of `at`.
pub(super) enum Extent {
    /// Released through this position.
    Released(u64),
    /// Lost from `at` through this position.
    Lost(u64),
    Unsound,
}

/// `dropped` says that the key of the segment is retired. Otherwise the lease of its keepers ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unsound <==> !sound(base, end),
        out matches Extent::Released(through) ==> dropped && through == end,
        out matches Extent::Lost(to) ==> !dropped && to == later(at, end),
))]
pub(super) fn extent(dropped: bool, base: u64, end: u64, at: u64) -> Extent {
    if base == 0 || base - 1 > end {
        Extent::Unsound
    } else if dropped {
        Extent::Released(end)
    } else {
        Extent::Lost(lost_through(at, end))
    }
}

/// The last position of a loss that begins at `at` in a segment that ends at `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later(at, end)))]
pub(super) fn lost_through(at: u64, end: u64) -> u64 {
    if at > end { at } else { end }
}

/// What a read of `at` learns.
pub(super) enum Read {
    /// Nothing is committed there yet.
    Uncommitted,
    /// The trim says it alone.
    Trim,
    /// The segment is sealed at this end, and its keepers no longer give it ([`extent`]).
    Extent(u64),
    /// Lost from `at` through this position.
    Lost(u64),
    /// Only the committed end of the open segment can tell ([`beyond`]).
    AskEnd,
    /// The refusal stands. No drop covers an open segment.
    Refused,
}

/// `end` is the end of a sealed segment, and none for the open one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Uncommitted <==> match gone {
            Gone::Trimmed(base) => base <= at && (end matches Some(end) ==> at > end),
            Gone::Missing => end matches Some(end) && at > end,
            Gone::Dropped | Gone::Lapsed => false,
        },
        out is Trim ==> gone is Trimmed,
        out matches Read::Extent(last) ==> end == Some(last) && (gone is Dropped || gone is Lapsed),
        out matches Read::Lost(to) ==> gone is Missing && end == Some(to) && at <= to,
        out is AskEnd <==> gone is Missing && end is None,
        out is Refused <==> (gone is Dropped || gone is Lapsed) && end is None,
))]
pub(super) fn read_refused(gone: Gone, end: Option<u64>, at: u64) -> Read {
    match (gone, end) {
        (Gone::Trimmed(base), Some(end)) => if base <= at && at > end { Read::Uncommitted } else { Read::Trim },
        (Gone::Trimmed(base), None) => if base <= at { Read::Uncommitted } else { Read::Trim },
        (Gone::Dropped | Gone::Lapsed, Some(end)) => Read::Extent(end),
        (Gone::Dropped | Gone::Lapsed, None) => Read::Refused,
        (Gone::Missing, Some(end)) => if at > end { Read::Uncommitted } else { Read::Lost(end) },
        (Gone::Missing, None) => Read::AskEnd,
    }
}

/// Whether `at` is past the committed end of the open segment. `commit` is none when no keeper of a quorum knows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (commit matches Some(end) && at > end)))]
pub(super) fn beyond(at: u64, commit: Option<u64>) -> bool {
    match commit {
        Some(end) => at > end,
        None => false,
    }
}
