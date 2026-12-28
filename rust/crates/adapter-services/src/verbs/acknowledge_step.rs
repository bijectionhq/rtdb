//! Ordering complete and partial change cursors.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the event that one cursor ends at stands to the event of another cursor in the same commit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reach {
    /// The first cursor ends its commit.
    Whole,
    /// The first cursor ends at an event, and the other ends the commit.
    Part,
    /// Both end at an event, and the first is not before the other.
    Reaches,
    Short,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn covered(through: u64, after: u64, reach: Reach) -> bool {
    through > after || (through == after && (reach is Whole || reach is Reaches))
}

} // verus!

/// The outer option holds the page's last event, the inner one the reader's last event.
/// When both exist, their comparison says whether the page stops earlier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Whole <==> comparison is None,
    out is Part <==> comparison == Some(None),
    out is Short <==> comparison == Some(Some(true)),
    out is Reaches <==> comparison == Some(Some(false)),
))]
pub(super) fn event_reach(comparison: Option<Option<bool>>) -> Reach {
    match comparison {
        None => Reach::Whole,
        Some(None) => Reach::Part,
        Some(Some(true)) => Reach::Short,
        Some(Some(false)) => Reach::Reaches,
    }
}

/// Whether the cursor at `through` covers the one at `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == covered(through, after, reach)))]
pub(super) fn covers(through: u64, after: u64, reach: Reach) -> bool {
    if through != after {
        return through > after;
    }
    match reach {
        Reach::Whole | Reach::Reaches => true,
        Reach::Part | Reach::Short => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn at_one_commit_only_a_whole_page_or_a_non_earlier_event_covers_the_cursor() {
    for (comparison, covered) in [(None, true), (Some(None), false), (Some(Some(true)), false), (Some(Some(false)), true)] {
        let reach = event_reach(comparison);
        assert_eq!(covers(3, 3, reach), covered);
        assert!(covers(4, 3, reach));
        assert!(!covers(2, 3, reach));
    }
}
