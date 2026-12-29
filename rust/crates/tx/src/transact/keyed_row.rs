//! Where one decision keys a placed row. It writes one `_id` of a table at one place, except as one move: a put at a
//! second place after its last write at the first deleted the row there.
//!
//! `verification/verus/keyed_row` mounts this file; the link area `keyed_row` proves `noted` equal to Lean
//! `RTDB.Writer.PlacedDelete.noteKeyed`, on which `RTDB.Writer.PlacedMove` proves that a decision keys a row at one iid
//! except for one move.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a decision's write of a placed row does there, which decides whether it may key the row at a second place.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: keyed_row
pub(crate) enum PlacedWrite {
    Put,
    Delete,
    /// A read, an erase, or any other write.
    Other,
}

/// Where a decision keyed one placed row, by its iid.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
// lean-link: keyed_row
pub(crate) struct PlacedRow<I> {
    /// The place the row lies at as the decision stands.
    pub(crate) iid: I,
    /// Whether the decision's last write at `iid` deleted the row there.
    pub(crate) deleted: bool,
    /// The place the decision moved the row from, which it deleted the row at.
    pub(crate) vacated: Option<I>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The row's keying after a write at `iid`, or `None` where the write names a second place and is no move.
// lean-link: keyed_row = RTDB.Writer.PlacedDelete.noteKeyed
pub(crate) open spec fn noted<I>(row: Option<PlacedRow<I>>, iid: I, write: PlacedWrite) -> Option<PlacedRow<I>> {
    match row {
        None => Some(PlacedRow { iid: iid, deleted: write == PlacedWrite::Delete, vacated: None }),
        Some(held) => if held.iid == iid {
            Some(PlacedRow {
                iid: iid,
                deleted: match write {
                    PlacedWrite::Put => false,
                    PlacedWrite::Delete => true,
                    PlacedWrite::Other => held.deleted,
                },
                vacated: held.vacated,
            })
        } else if write == PlacedWrite::Put && held.deleted && held.vacated is None {
            Some(PlacedRow { iid: iid, deleted: false, vacated: Some(held.iid) })
        } else {
            None
        },
    }
}

} // verus!

/// The row's keying after a write at `iid`, or `None` where the write is refused. `same` says whether `row` is keyed at
/// `iid`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row matches Some(held) ==> same == (held.iid == iid),
    ensures out == noted(row, iid, write),
))]
pub(crate) fn note<I>(row: Option<PlacedRow<I>>, same: bool, iid: I, write: PlacedWrite) -> Option<PlacedRow<I>> {
    let Some(held) = row else {
        return Some(PlacedRow { iid, deleted: matches!(write, PlacedWrite::Delete), vacated: None });
    };
    if same {
        let deleted = match write {
            PlacedWrite::Put => false,
            PlacedWrite::Delete => true,
            PlacedWrite::Other => held.deleted,
        };
        return Some(PlacedRow { iid, deleted, vacated: held.vacated });
    }
    if matches!(write, PlacedWrite::Put) && held.deleted && held.vacated.is_none() {
        Some(PlacedRow { iid, deleted: false, vacated: Some(held.iid) })
    } else {
        None
    }
}

#[cfg(test)]
#[test]
fn a_refused_second_move_keeps_the_first_vacancy_on_revival() {
    let held = PlacedRow { iid: 2u64, deleted: true, vacated: Some(1) };
    assert!(note(Some(held), false, 3, PlacedWrite::Put).is_none());
    let revived = note(Some(held), true, 2, PlacedWrite::Put).unwrap();
    assert_eq!((revived.iid, revived.deleted, revived.vacated), (2, false, Some(1)));
}
