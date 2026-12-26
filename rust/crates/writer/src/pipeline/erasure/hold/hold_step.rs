//! Pure decisions for the capture of the intervals that a restore undid.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the next restore is read from.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageSource {
    Current,
    /// The page that the root of the last restore kept.
    Older,
    /// A link is left, and no page holds its restore.
    Missing,
}

/// What a restored root that could not be read says of the capture.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Missed {
    /// The collector took the root below the floor, and all older ones before it.
    Collected,
    /// A root at or above the floor is gone, so the capture is not whole.
    Fenced,
    Failed,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn in_undone(restored: u64, version: u64, at: u64) -> bool { restored < version && version < at }
pub(crate) open spec fn covers(same_through: bool, same_root: bool, frontier: u64, at: u64) -> bool {
    same_through && same_root && frontier < at
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Current <==> page > 0,
        out is Older <==> (page == 0 && older > 0),
        out is Missing <==> (page == 0 && older == 0),
))]
pub(super) fn page_source(page: usize, older: usize) -> PageSource {
    if page > 0 {
        PageSource::Current
    } else if older > 0 {
        PageSource::Older
    } else {
        PageSource::Missing
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Collected <==> (missing && below_floor),
        out is Fenced <==> (missing && !below_floor),
        out is Failed <==> !missing,
))]
pub(super) fn missed(missing: bool, below_floor: bool) -> Missed {
    if !missing {
        Missed::Failed
    } else if below_floor {
        Missed::Collected
    } else {
        Missed::Fenced
    }
}

/// Whether a root is the one that the restore at `at` went back over: it is named by the restore and lies before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(same_through, same_root, frontier, at),
))]
pub(super) fn went_back_over(same_through: bool, same_root: bool, frontier: u64, at: u64) -> bool {
    same_through && same_root && frontier < at
}

/// Whether the newest marker of the root before is the one that the restore names as its predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> found == named,
))]
pub(super) fn follows_marker(found: Option<u64>, named: Option<u64>) -> bool {
    match (found, named) {
        (Some(found), Some(named)) => found == named,
        (None, None) => true,
        _ => false,
    }
}

/// Whether a restore undid a version. One at or below the rewind cut belongs to the surviving incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == in_undone(restored, version, at),
))]
pub(super) fn undone(restored: u64, version: u64, at: u64) -> bool {
    restored < version && version < at
}
