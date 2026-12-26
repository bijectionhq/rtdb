//! Where a subscription to named globals goes on, and how far one page brings it.
#![allow(unexpected_cfgs)]

use super::page_cut::page_cut;
#[cfg(verus_keep_ghost)]
use super::page_cut::{ascending, distinct};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Resume {
    /// Every change after the cursor is there to read.
    Reads,
    /// The cursor is of another incarnation, whose positions say nothing here.
    Reopened,
    /// Changes after the cursor may be gone.
    Retired,
    /// The head read is older than the cursor.
    Ahead,
}

/// What a cursor at `after` meets where the history goes from `floor` to `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Resume::Reads => same_incarnation && floor <= after <= head,
    Resume::Reopened => !same_incarnation,
    Resume::Retired => same_incarnation && after < floor,
    Resume::Ahead => same_incarnation && floor <= after && head < after,
}))]
pub(super) fn resume(same_incarnation: bool, after: u64, floor: u64, head: u64) -> Resume {
    if !same_incarnation {
        Resume::Reopened
    } else if after < floor {
        Resume::Retired
    } else if after > head {
        Resume::Ahead
    } else {
        Resume::Reads
    }
}

/// The count and exclusive cursor of one page. A partial page includes every key at its last position.
#[allow(clippy::indexing_slicing, reason = "The page cut is positive and in bounds on the partial branch.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(positions@), limit > 0,
    ensures
        out.0 <= positions@.len(),
        distinct(positions@, out.0 as int) <= limit,
        out.0 == positions@.len() ==> out.1 == head,
        out.0 < positions@.len() ==> {
            &&& out.0 > 0
            &&& distinct(positions@, out.0 as int) == limit
            &&& out.1 == positions@[out.0 - 1]
            &&& forall|i: int| 0 <= i < positions@.len() ==>
                (i < out.0 <==> (#[trigger] positions@[i]) <= out.1)
        },
))]
pub(super) fn cursor(positions: &[u64], limit: usize, head: u64) -> (usize, u64) {
    let count = page_cut(positions, limit);
    if count == positions.len() { return (count, head); }
    let last = positions[count - 1];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < positions@.len() implies
            (i < count <==> (#[trigger] positions@[i]) <= last) by {
            if i < count - 1 { assert(positions@[i] <= positions@[count - 1]); }
            if count <= i { assert(positions@[count - 1] < positions@[i]); }
        }
    }
    (count, last)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_cursor_reads_on_only_inside_the_kept_history() {
        assert_eq!([2, 3, 7, 8].map(|after| resume(true, after, 3, 7)), [Resume::Retired, Resume::Reads, Resume::Reads, Resume::Ahead]);
        assert_eq!(resume(false, 5, 3, 7), Resume::Reopened);
    }

    #[test]
    fn a_cut_keeps_every_key_at_the_last_position_and_resumes_before_the_next() {
        assert_eq!(cursor(&[], 1, 7), (0, 7));
        assert_eq!(cursor(&[4, 4], 1, 7), (2, 7));
        assert_eq!(cursor(&[4, 4, 5], 1, 7), (2, 4));
        assert_eq!(cursor(&[2, 4, 4, u64::MAX], 2, u64::MAX), (3, 4));
    }
}
