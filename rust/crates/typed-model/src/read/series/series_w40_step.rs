//! Where a frame reduction looks behind its window, which edits meet that window, and which samples are staged.
//!
//! `verification/verus/w40_c03_steps` mounts this file, and `rust/crates/typed-model` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last instant before the window of a reduction, if a frame that begins there or earlier can cross into it. `lo` is the
/// earliest start that such a frame can have. Only a frame lasts longer than its own instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (frames && lo < from),
    out matches Some(hi) ==> lo <= hi && hi == from - 1,
))]
pub(super) fn prior_end(frames: bool, lo: i64, from: i64) -> Option<i64> {
    if frames && lo < from { Some(from - 1) } else { None }
}

/// Whether an edit of the instants `extent` reaches a reduction that read from `first` on. The window leaves out its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (first <= extent.1 && (end matches Some(to) ==> extent.0 < to)),
))]
pub(super) fn meets_window(first: i64, end: Option<i64>, extent: (i64, i64)) -> bool {
    let begins = match end {
        Some(to) => extent.0 < to,
        None => true,
    };
    begins && first <= extent.1
}

/// The position of the commit that wrote a sample. No commit has the position zero, so a staged sample stands under it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> version == 0,
    out matches Some(position) ==> position == version,
))]
pub(super) fn committed_at(version: u64) -> Option<u64> {
    if version == 0 { None } else { Some(version) }
}
