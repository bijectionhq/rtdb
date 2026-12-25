//! What a walk over the events of a row, newest first, takes and shows.

use crate::Timestamp;
use crate::event_step::Horizon;
use crate::row_ceiling::RowCeiling;
use crate::row_step::{Reads, Row, meet};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// ROW-EVENTS-1: once an erase took a row, no version that comes after it in the walk is taken, however many come.
fn nothing_shows_beneath_an_erase(erase: (i64, u128, u64), older: &Vec<(i64, u128, u64)>, upper: Option<i64>) {
    let first = match meet(None, erase, true, Reads::Below(upper)) { Some(first) => first, None => { return; } };
    let mut row = first.row;
    let mut i = 0;
    while i < older.len()
        invariant i <= older@.len(), row.erased,
        decreases older@.len() - i,
    {
        match meet(Some((Ordering::Equal, row)), older[i], false, Reads::Below(upper)) {
            Some(met) => {
                assert(!met.applies);
                row = met.row;
            }
            None => { return; }
        }
        i += 1;
    }
}

/// ROW-EVENTS-2: the same at a basis that saw the erase.
fn nothing_shows_beneath_an_erase_that_a_basis_saw(
    erase: (i64, u128, u64), older: &Vec<(i64, u128, u64)>, cut: i64, seen: i64, cap: i64,
)
    requires erase.0 <= seen,
{
    let horizon = Horizon::Applied { cut, seen };
    let first = match meet(None, erase, true, Reads::Basis { horizon, cap }) { Some(first) => first, None => { return; } };
    let mut row = first.row;
    let mut i = 0;
    while i < older.len()
        invariant i <= older@.len(), row.erased,
        decreases older@.len() - i,
    {
        let horizon = Horizon::Applied { cut, seen };
        match meet(Some((Ordering::Equal, row)), older[i], false, Reads::Basis { horizon, cap }) {
            Some(met) => {
                assert(!met.applies);
                row = met.row;
            }
            None => { return; }
        }
        i += 1;
    }
}

/// ROW-EVENTS-3: an erase says nothing of the next row. The walk takes its events as if it began there.
fn the_next_row_begins_afresh(row: Row, at: (i64, u128, u64), upper: Option<i64>) {
    let later = meet(Some((Ordering::Greater, row)), at, false, Reads::Below(upper));
    let alone = meet(None, at, false, Reads::Below(upper));
    if let (Some(later), Some(alone)) = (later, alone) {
        assert(later.applies == alone.applies && !later.row.erased);
    } else {
        assert(false);
    }
}

/// The newest of the first `upto` versions that hold the instant, by the time that it began at. `i64::MAX` without one.
#[verifier::opaque]
spec fn last_end(versions: Seq<(Timestamp, Timestamp, Timestamp)>, upto: int, point: i64) -> i64
    decreases upto,
{
    if upto <= 0 { i64::MAX }
    else if versions[upto - 1].0.0 <= point < versions[upto - 1].1.0 { versions[upto - 1].2.0 }
    else { last_end(versions, upto - 1, point) }
}

/// ROW-EVENTS-4: an instant of a version is shown until the version that came just before it in the walk, of those that hold the
/// instant, began. That holds over every history, whether it was only noted, laid over the cells, or shorter than the room of
/// the row before.
fn a_version_is_shown_until_the_next_newer_one(ceiling: &mut RowCeiling, versions: &Vec<(Timestamp, Timestamp, Timestamp)>)
    requires old(ceiling).wf(), forall|i: int| 0 <= i < versions@.len() ==> (#[trigger] versions@[i]).0.0 <= versions@[i].1.0,
    ensures
        final(ceiling).wf(),
        forall|point: i64| point < i64::MAX ==>
            #[trigger] final(ceiling).ends_at(point) == last_end(versions@, versions@.len() as int, point),
{
    ceiling.begin();
    proof { reveal(last_end); }
    let mut i = 0;
    while i < versions.len()
        invariant
            i <= versions@.len(), ceiling.wf(),
            forall|k: int| 0 <= k < versions@.len() ==> (#[trigger] versions@[k]).0.0 <= versions@[k].1.0,
            forall|point: i64| point < i64::MAX ==> #[trigger] ceiling.ends_at(point) == last_end(versions@, i as int, point),
        decreases versions@.len() - i,
    {
        let ghost before = *ceiling;
        let (lower, upper, from) = (versions[i].0, versions[i].1, versions[i].2);
        ceiling.take(lower, upper, from);
        proof {
            reveal(last_end);
            assert forall|point: i64| point < i64::MAX implies
                #[trigger] ceiling.ends_at(point) == last_end(versions@, i + 1, point) by {
                assert(before.ends_at(point) == last_end(versions@, i as int, point));
            }
        }
        i += 1;
    }
}

}
