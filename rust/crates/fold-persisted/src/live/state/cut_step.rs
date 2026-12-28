//! Which live segment a cut takes, what leaves with it, and where the oldest live row of a table lies.
//!
//! Rows leave the live index in segments, so a cut is good only where each segment lies on one side of it. A flush cut
//! freezes the one segment that begins at or below it ([`frozen`]). The writer and every node that replays the log find the
//! rows of a published file in the segments that [`ended_by`] its cut: a table has no live row that its files hold, so the
//! rows it has there are the ones above its last file. [`leaves`] says what a cut that the files hold still drops here.
//!
//! `verification/verus/live_cut` mounts this file. Its laws are over the rows of the segments.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::live::coverage::Leaving;

/// The first and the last transaction id of a segment, none without a transaction.
pub(super) type Ids = Option<(i64, i64)>;

#[cfg(verus_keep_ghost)]
verus! {

/// The segment holds a transaction at or below the cut.
pub(super) open spec fn begun(ids: Ids, cut: i64) -> bool {
    match ids { Some((first, _)) => first <= cut, None => false }
}

/// Every transaction of the segment is at or below the cut, and there is one.
pub(super) open spec fn ended(ids: Ids, cut: i64) -> bool {
    match ids { Some((_, last)) => last <= cut, None => false }
}

pub(super) open spec fn joined_spec<K>(older: Option<(K, K)>, newer: Option<(K, K)>) -> Option<(K, K)> {
    match older {
        Some((first, last)) => match newer {
            Some((_, end)) => Some((first, end)),
            None => Some((first, last)),
        },
        None => newer,
    }
}

/// The span reported by the projection used by the live index.
pub(super) open spec fn spans<S, F: Fn(&S) -> Ids>(ids: F) -> spec_fn(S) -> Ids {
    |segment: S| choose|pair: Ids| #[trigger] ids.ensures((&segment,), pair)
}

}

/// Why no segment is frozen at a cut.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unfrozen {
    /// A segment has rows on both sides of the cut.
    Split,
    /// Two segments begin at or below the cut, so the rows of an earlier one are still live.
    Unabsorbed,
    /// The cut is above the last applied transaction.
    AboveHead,
}

/// The place of the one segment that a cut at `hi` freezes, none where no live row is at or below it. `head` is the last
/// applied transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|segment: &S| #[trigger] ids.requires((segment,)),
        forall|segment: &S, a: Ids, b: Ids| #[trigger] ids.ensures((segment,), a)
            && #[trigger] ids.ensures((segment,), b) ==> a == b,
    ensures ({
        let ids_of = spans(ids);
        match out {
            Ok(found) => {
                &&& head is Some && hi <= head->0
                &&& forall|i: int| 0 <= i < segments@.len() ==>
                    ids.ensures((&segments@[i],), ids_of(#[trigger] segments@[i]))
                &&& found is Some ==> found->0 < segments@.len() && begun(ids_of(segments@[found->0 as int]), hi)
                &&& forall|i: int| 0 <= i < segments@.len() && begun(ids_of(#[trigger] segments@[i]), hi) ==>
                    ended(ids_of(segments@[i]), hi) && found == Some(i as usize)
            },
            Err(Unfrozen::Split) => exists|i: int| 0 <= i < segments@.len()
                && begun(ids_of(#[trigger] segments@[i]), hi) && !ended(ids_of(segments@[i]), hi),
            Err(Unfrozen::Unabsorbed) => exists|i: int, j: int| 0 <= i < j < segments@.len()
                && begun(ids_of(#[trigger] segments@[i]), hi) && begun(ids_of(#[trigger] segments@[j]), hi),
            Err(Unfrozen::AboveHead) => head is None || head->0 < hi,
        }
    }),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(super) fn frozen<S, F: Fn(&S) -> Ids>(segments: &[S], ids: F, head: Option<i64>, hi: i64) -> Result<Option<usize>, Unfrozen> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost ids_of = spans(ids); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|segment: &S, found: Ids| #[trigger] ids.ensures((segment,), found) implies found == ids_of(*segment) by {
            assert(ids.ensures((&*segment,), found));
            assert(ids.ensures((&*segment,), ids_of(*segment)));
        }
    }
    let mut found: Option<usize> = None;
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= segments@.len(),
            forall|segment: &S| #[trigger] ids.requires((segment,)),
            forall|segment: &S, found: Ids| #[trigger] ids.ensures((segment,), found) ==> found == ids_of(*segment),
            forall|k: int| 0 <= k < i ==> ids.ensures((&segments@[k],), ids_of(#[trigger] segments@[k])),
            found is Some ==> found->0 < i && begun(ids_of(segments@[found->0 as int]), hi),
            forall|k: int| 0 <= k < i && begun(ids_of(#[trigger] segments@[k]), hi) ==>
                ended(ids_of(segments@[k]), hi) && found == Some(k as usize),
        decreases segments@.len() - i,
    ))]
    while i < segments.len() {
        let here = ids(&segments[i]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(here == ids_of(segments@[i as int])); }
        if begun_by(here, hi) {
            if !ended_by(here, hi) { return Err(Unfrozen::Split); }
            if found.is_some() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(begun(ids_of(segments@[found->0 as int]), hi));
                    assert(begun(ids_of(segments@[i as int]), hi));
                }
                return Err(Unfrozen::Unabsorbed);
            }
            found = Some(i);
        }
        i += 1;
    }
    match head {
        Some(head) => if head < hi { Err(Unfrozen::AboveHead) } else { Ok(found) },
        None => Err(Unfrozen::AboveHead),
    }
}

/// Whether a segment holds a transaction at or below `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == begun(ids, cut)))]
pub(super) fn begun_by(ids: Ids, cut: i64) -> bool {
    match ids { Some((first, _)) => first <= cut, None => false }
}

/// Whether a segment ended at or below `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ended(ids, through)))]
pub(super) fn ended_by(ids: Ids, through: i64) -> bool {
    match ids { Some((_, last)) => last <= through, None => false }
}

/// The span of two segments as one, the older one first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined_spec(older, newer)))]
pub(super) fn joined<K>(older: Option<(K, K)>, newer: Option<(K, K)>) -> Option<(K, K)> {
    match older {
        Some((first, last)) => match newer {
            Some((_, end)) => Some((first, end)),
            None => Some((first, last)),
        },
        None => newer,
    }
}

/// The oldest version that a table has a live row at or above, after one more segment. `holds` says that the segment has a
/// row of the table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !holds { held } else if held is Some && held->0 <= first { held } else { Some(first) },
))]
pub(super) fn first_row(held: Option<u64>, first: u64, holds: bool) -> Option<u64> {
    if !holds { return held; }
    match held {
        Some(at) => if at <= first { Some(at) } else { Some(first) },
        None => Some(first),
    }
}

/// What a cut that the files hold does to a live index.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Leave {
    /// The rows through this transaction id leave, with the batch times that a file holds.
    Rows(i64),
    /// The rows left at an earlier step. Batch times can still be here.
    Times,
    /// The cut is a version of another database's line.
    Foreign,
    /// No transaction id has the cut's version.
    OutOfRange,
}

/// What leaves an index of `database` whose rows through `flushed` left already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Leave::Foreign => leaving.owner() != database,
    Leave::OutOfRange => leaving.owner() == database && i64::MAX < leaving.cut(),
    Leave::Times => leaving.owner() == database && flushed is Some && leaving.cut() <= flushed->0,
    Leave::Rows(through) => {
        &&& leaving.owner() == database
        &&& through == leaving.cut()
        &&& flushed is Some ==> flushed->0 < through
    },
}))]
pub(super) fn leaves(leaving: &Leaving, database: DatabaseId, flushed: Option<i64>) -> Leave {
    if !leaving.database().same(database) { return Leave::Foreign; }
    let through = leaving.through();
    if through > i64::MAX as u64 { return Leave::OutOfRange; }
    let through = through as i64;
    match flushed {
        Some(at) => if at >= through { Leave::Times } else { Leave::Rows(through) },
        None => Leave::Rows(through),
    }
}

/// Whether what was written at `at` stays when the rows through `through` leave.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through < at)))]
pub(super) fn stays_after(at: i64, through: i64) -> bool { at > through }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn at(segments: &[Ids], head: i64, hi: i64) -> Result<Option<usize>, Unfrozen> { frozen(segments, |ids| *ids, Some(head), hi) }

    #[test]
    fn a_cut_freezes_the_one_segment_that_ends_at_or_below_it() {
        let ranges = [(0, None), (1, Some((3, 5))), (2, Some((6, 9)))];
        assert_eq!(frozen(&ranges, |segment| segment.1, Some(9), 5), Ok(Some(1)));
        assert_eq!(at(&[Some((3, 5)), Some((6, 9)), None], 9, 5), Ok(Some(0)));
        assert_eq!(at(&[Some((6, 9)), None], 9, 5), Ok(None));
        assert_eq!(at(&[Some((3, 5)), None], 5, 4), Err(Unfrozen::Split));
        assert_eq!(at(&[Some((3, 5)), Some((6, 9))], 9, 9), Err(Unfrozen::Unabsorbed));
        assert_eq!(at(&[Some((3, 5))], 5, 6), Err(Unfrozen::AboveHead));
        assert_eq!(frozen(&[None], |ids: &Ids| *ids, None, 6), Err(Unfrozen::AboveHead));
    }

    #[test]
    fn two_segments_join_from_the_first_of_one_to_the_last_of_the_other() {
        assert_eq!(joined(Some((3, 5)), Some((6, 9))), Some((3, 9)));
        assert_eq!((joined(Some((3, 5)), None), joined(None, Some((6, 9)))), (Some((3, 5)), Some((6, 9))));
        assert_eq!(joined::<u8>(None, None), None);
    }

    #[test]
    fn the_oldest_row_of_a_table_is_in_the_oldest_segment_that_holds_one() {
        let segments = [(7, true), (3, true), (1, false)];
        assert_eq!(segments.iter().fold(None, |held, &(first, holds)| first_row(held, first, holds)), Some(3));
    }
}
