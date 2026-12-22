//! Which of a time series block's cut-stamped retraction deltas a read at a cut sees: the one rule every
//! `VersionedRetractions` operation decides by.
//!
//! The deltas ascend strictly by version, so the deltas committed at or before `cut` are exactly a prefix, and
//! [`seen_at`] is its length. The effective mask, the point and range checks, the retracted count, recording a delta,
//! compaction through a floor, fork truncation and in-place rewind all take that prefix. Lean
//! `RTDB.Read.Changes.seenAt` states the rule (`seen_prefix_is_filter`: on ascending versions the prefix is the
//! deltas at or before the cut; control `seen_needs_ascending`); `verification/verus/retraction_cut` mounts this
//! file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::coord::Version;

#[cfg(verus_keep_ghost)]
verus! {
    /// The deltas ascend strictly by version (`VersionedRetractions`' representation invariant).
    pub open spec fn ascending<T>(deltas: Seq<(Version, T)>) -> bool {
        forall |i: int, j: int| 0 <= i < j < deltas.len() ==> (#[trigger] deltas[i]).0.0 < (#[trigger] deltas[j]).0.0
    }
}

/// The number of leading deltas committed at or before `cut`: every delta before it is seen at `cut`, and none
/// after it is.
#[cfg_attr(verus_keep_ghost, verus_spec(seen =>
    requires ascending(deltas@),
    ensures
        seen <= deltas@.len(),
        forall |i: int| 0 <= i < seen ==> (#[trigger] deltas@[i]).0.0 <= cut.0,
        forall |i: int| seen <= i < deltas@.len() ==> cut.0 < (#[trigger] deltas@[i]).0.0,
))]
pub fn seen_at<T>(deltas: &[(Version, T)], cut: Version) -> usize {
    let mut low = 0;
    let mut high = deltas.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= deltas@.len(),
            ascending(deltas@),
            forall |i: int| 0 <= i < low ==> (#[trigger] deltas@[i]).0.0 <= cut.0,
            forall |i: int| high <= i < deltas@.len() ==> cut.0 < (#[trigger] deltas@[i]).0.0,
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        if deltas[middle].0.0 <= cut.0 {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

#[cfg(test)]
mod tests {
    use super::seen_at;
    use rtdb_value::coord::Version;

    #[test]
    fn the_seen_prefix_is_every_delta_at_or_before_the_cut() {
        let deltas = [(Version(2), ()), (Version(4), ()), (Version(7), ())];
        for cut in 0..10 {
            for count in 0..=deltas.len() {
                let slice = &deltas[..count];
                let expected = slice.iter().filter(|(version, _)| version.0 <= cut).count();
                assert_eq!(seen_at(slice, Version(cut)), expected);
            }
        }
    }
}
