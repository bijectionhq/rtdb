//! Which edges a write leaves on the timeline of a key.
//!
//! A timeline holds the version that counts now and the valid times at which another one starts to count. A write counts
//! from its start, or from now where it started earlier, up to its end, and there the timeline goes on as it was. An edge
//! at which nothing changes is not kept. The Verus area `timeline_overwrite` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a write changes besides the edges from its start to its end, which it removes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Edges {
    /// The written version counts now.
    pub(super) now: bool,
    /// It starts to count at the start of the write.
    pub(super) starts: bool,
    /// What counted at the end of the write counts again from there.
    pub(super) resumes: bool,
}

/// From when to when a write valid in `[from, to)` counts on a timeline that stands at `time`, or none where it has ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some((lower, upper)) => lower == (if from < time { time } else { from }) && upper == to && lower < upper,
        None => to <= time || to <= from,
    },
))]
pub(super) fn window(time: i64, from: i64, to: i64) -> Option<(i64, i64)> {
    let lower = if from < time { time } else { from };
    if lower < to { Some((lower, to)) } else { None }
}

/// The edges of a write that counts in `[lower, upper)` on a timeline that stands at `time`. `differs_before` and
/// `differs_after` say whether another version counted just before `lower` and at `upper`. The last instant is no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.now == (lower == time),
    out.starts == (lower != time && differs_before),
    out.resumes == (upper != i64::MAX && differs_after),
))]
pub(super) fn edges(time: i64, lower: i64, upper: i64, differs_before: bool, differs_after: bool) -> Edges {
    let now = lower == time;
    Edges { now, starts: !now && differs_before, resumes: upper != i64::MAX && differs_after }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_leaves_an_edge_only_where_another_version_counts() {
        assert_eq!(window(5, 1, 9), Some((5, 9)));
        assert_eq!(window(5, 7, 9), Some((7, 9)));
        assert_eq!(window(5, 1, 5), None);
        assert_eq!(edges(5, 5, 9, true, true), Edges { now: true, starts: false, resumes: true });
        assert_eq!(edges(5, 7, 9, true, false), Edges { now: false, starts: true, resumes: false });
        assert_eq!(edges(5, 7, i64::MAX, false, true), Edges { now: false, starts: false, resumes: false });
    }
}
