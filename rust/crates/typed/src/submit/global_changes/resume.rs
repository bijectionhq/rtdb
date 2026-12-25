//! Where a subscription to named globals goes on, and how far one page brings it.
#![allow(unexpected_cfgs)]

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

/// The cursor after a page: the head where the page holds every change, else the last change that it holds. `None` where it
/// leaves changes out and holds none, so that the subscription would not move.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    whole ==> out == Some(head),
    !whole ==> out == last,
))]
pub(super) fn cursor(whole: bool, last: Option<u64>, head: u64) -> Option<u64> { if whole { Some(head) } else { last } }

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_cursor_reads_on_only_inside_the_kept_history() {
        assert_eq!([2, 3, 7, 8].map(|after| resume(true, after, 3, 7)), [Resume::Retired, Resume::Reads, Resume::Reads, Resume::Ahead]);
        assert_eq!(resume(false, 5, 3, 7), Resume::Reopened);
        assert_eq!((cursor(true, Some(4), 7), cursor(false, Some(4), 7)), (Some(7), Some(4)));
    }
}
