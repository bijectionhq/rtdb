//! The order of the cursors of a change feed, and what a cursor lets a page claim.
//!
//! A cursor stands after one event of a commit, or after the whole commit. The Verus area is `feed_cursor`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a reader at `cursor` has the event `ordinal` of the commit at `version`. A cursor without an ordinal stands after
/// the whole commit.
pub open spec fn consumed(cursor: (u64, Option<u64>), version: u64, ordinal: u64) -> bool {
    version < cursor.0 || version == cursor.0 && (cursor.1 matches Some(last) ==> ordinal <= last)
}

} // verus!

/// Compares two cursors by the events before them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        // A cursor is not behind another one exactly if its reader has each event that the reader of the other one has. The
        // one difference that no event shows is between the last ordinal there is and the whole commit.
        !(out is Less) ==> forall|version: u64, ordinal: u64| #[trigger] consumed(right, version, ordinal) ==> consumed(left, version, ordinal),
        !(out is Greater) ==> forall|version: u64, ordinal: u64| #[trigger] consumed(left, version, ordinal) ==> consumed(right, version, ordinal),
        out is Less ==> left.0 < right.0 || right.1 is None || !consumed(left, right.0, right.1->0),
        out is Greater ==> right.0 < left.0 || left.1 is None || !consumed(right, left.0, left.1->0),
        out is Equal <==> left == right,
))]
pub(super) fn cursor_order(left: (u64, Option<u64>), right: (u64, Option<u64>)) -> Ordering {
    if left.0 < right.0 { return Ordering::Less; }
    if left.0 > right.0 { return Ordering::Greater; }
    match (left.1, right.1) {
        (Some(one), Some(other)) => {
            if one < other { Ordering::Less } else if one > other { Ordering::Greater } else { Ordering::Equal }
        }
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

/// The last commit that a page has whole, which ends in the commit at `through`. `partial` tells that events of that commit
/// follow after the page. None where the page has no commit whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|last: Option<u64>, version: u64, ordinal: u64|
            partial == (last is Some) && out is Some && version <= out->0 ==> #[trigger] consumed((through, last), version, ordinal),
        // It claims every commit that is whole.
        out is None <==> partial && through == 0,
        out matches Some(at) ==> if partial { at + 1 == through } else { at == through },
))]
pub fn complete_through(through: u64, partial: bool) -> Option<u64> {
    if !partial { Some(through) } else if through == 0 { None } else { Some(through - 1) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_whole_commit_stands_after_each_of_its_events() {
        assert_eq!(cursor_order((3, Some(9)), (3, None)), Ordering::Less);
        assert_eq!(cursor_order((3, None), (3, Some(9))), Ordering::Greater);
        assert_eq!(cursor_order((3, None), (4, Some(1))), Ordering::Less);
        assert_eq!(cursor_order((4, Some(2)), (4, Some(1))), Ordering::Greater);
        assert_eq!(cursor_order((4, None), (4, None)), Ordering::Equal);
        assert_eq!((complete_through(7, false), complete_through(7, true), complete_through(0, true)), (Some(7), Some(6), None));
    }
}
