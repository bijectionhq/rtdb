//! What a cut does to the rows and the batch times of a live index, over the production steps `cut_step` and `time_step`.
//!
//! A segment is its span and the transaction ids where it holds a row of one table. `LiveIndex` keeps the segments oldest
//! first, and `BatchClock` admits only an id above the last one, so the rows of a segment lie within its span.

use crate::coord::DatabaseId;
use crate::coverage::Leaving;
use crate::cut_step::{Ids, Leave, Unfrozen, begun, ended, ended_by, first_row, frozen, joined, leaves};
use crate::time_step::{filed, guards, known, newest_first, predecessors};
use vstd::prelude::*;

verus! {

struct Piece {
    ids: Ids,
    ghost rows: ISet<int>,
}

spec fn within(piece: Piece) -> bool {
    forall|p: int| #[trigger] piece.rows.contains(p) ==> piece.ids is Some && (piece.ids->0).0 <= p <= (piece.ids->0).1
}

spec fn aside(ids: Ids, cut: i64) -> bool { begun(ids, cut) ==> ended(ids, cut) }

/// The files that a publication with the tail `(lo, hi]` names hold exactly the rows of that tail. A segment gives all its
/// rows of the table to it or none. Its span can begin at or below `lo`, where a cut froze it again after part of a group.
/// The rows of the table there left with the file through `lo` (`every_version_counts_once` in `root_cover`).
fn a_tail_takes_its_rows(piece: &Piece, hi: i64, Ghost(lo): Ghost<int>) -> (out: bool)
    requires
        within(*piece), aside(piece.ids, hi),
        forall|p: int| #[trigger] piece.rows.contains(p) ==> lo < p,
    ensures forall|p: int| #[trigger] piece.rows.contains(p) ==> out == (lo < p <= hi),
{
    ended_by(piece.ids, hi)
}

spec fn ordered(ids: Ids) -> bool { ids is Some ==> (ids->0).0 <= (ids->0).1 }

/// The frozen segment holds every live row at or below the cut and no other. The writer that froze it and a node that replays
/// the publication through `hi` find the same segment.
fn a_freeze_takes_every_row_through_the_cut(pieces: &Vec<Piece>, head: Option<i64>, hi: i64, at: usize)
    -> (out: (Result<Option<usize>, Unfrozen>, bool))
    requires
        at < pieces@.len(),
        forall|i: int| 0 <= i < pieces@.len() ==> within(#[trigger] pieces@[i]) && ordered(pieces@[i].ids),
    ensures
        out.0 matches Ok(found) ==> {
            &&& forall|i: int, p: int| 0 <= i < pieces@.len() && #[trigger] pieces@[i].rows.contains(p) ==>
                (p <= hi) == (found == Some(i as usize))
            &&& out.1 == (found == Some(at))
        },
{
    let project = |piece: &Piece| -> (ids: Ids) ensures ids == piece.ids { piece.ids };
    let ghost ids_of = crate::cut_step::spans(project);
    let found = frozen(pieces.as_slice(), project, head, hi);
    let _len = pieces.len();
    let same = ended_by(pieces[at].ids, hi);
    proof {
        assert(within(pieces@[at as int]) && ordered(pieces@[at as int].ids));
        if found is Ok {
            assert forall|i: int| 0 <= i < pieces@.len() implies ids_of(#[trigger] pieces@[i]) == pieces@[i].ids by {
                assert(project.ensures((&pieces@[i],), ids_of(pieces@[i])));
            }
            let place = found->Ok_0;
            assert forall|i: int, p: int| 0 <= i < pieces@.len() && #[trigger] pieces@[i].rows.contains(p) implies
                (p <= hi) == (place == Some(i as usize)) by {
                assert(within(pieces@[i]));
                if begun(ids_of(pieces@[i]), hi) { assert(ended(ids_of(pieces@[i]), hi)); }
                if place == Some(i as usize) { assert(begun(ids_of(pieces@[i]), hi)); }
            }
            if place == Some(at) { assert(ended(ids_of(pieces@[at as int]), hi)); }
            if same { assert(begun(ids_of(pieces@[at as int]), hi)); }
        }
    }
    (found, same)
}

/// Two segments that become one lose no row from their span.
fn a_joined_segment_spans_both(older: &Piece, newer: &Piece) -> (out: Ids)
    requires
        within(*older), within(*newer),
        older.ids is Some && newer.ids is Some ==>
            (older.ids->0).1 < (newer.ids->0).0 && (older.ids->0).0 <= (older.ids->0).1 && (newer.ids->0).0 <= (newer.ids->0).1,
    ensures within(Piece { ids: out, rows: older.rows.union(newer.rows) }),
{
    joined(older.ids, newer.ids)
}

/// `LiveIndex::oldest_rows` for one table: `segments` has the first version of each segment and whether it holds a row of the
/// table. The answer is the first version of the oldest one that does, so a table with a row is never told as empty.
fn the_oldest_row_is_told(segments: &Vec<(u64, bool)>) -> (out: Option<u64>)
    ensures
        forall|i: int| 0 <= i < segments@.len() && (#[trigger] segments@[i]).1 ==> out is Some && out->0 <= segments@[i].0,
        out is Some ==> exists|i: int| 0 <= i < segments@.len() && (#[trigger] segments@[i]).1 && segments@[i].0 == out->0,
{
    let mut held: Option<u64> = None;
    let mut i: usize = 0;
    while i < segments.len()
        invariant
            i <= segments@.len(),
            forall|k: int| 0 <= k < i && (#[trigger] segments@[k]).1 ==> held is Some && held->0 <= segments@[k].0,
            held is Some ==> exists|k: int| 0 <= k < i && (#[trigger] segments@[k]).1 && segments@[k].0 == held->0,
        decreases segments@.len() - i,
    {
        let segment = segments[i];
        let ghost before = held;
        held = first_row(held, segment.0, segment.1);
        proof {
            assert(segment == segments@[i as int]);
            if held == before {
                if held is Some {
                    let k = choose|k: int| 0 <= k < i && (#[trigger] segments@[k]).1 && segments@[k].0 == before->0;
                    assert(segments@[k].1 && segments@[k].0 == held->0);
                }
            } else {
                assert(segments@[i as int].1 && segments@[i as int].0 == held->0);
            }
        }
        i += 1;
    }
    held
}

/// Rows leave once. When the same cut is read again, no row leaves and the clock stays where it is.
fn a_cut_read_again_drops_no_row(leaving: &Leaving, database: DatabaseId, flushed: Option<i64>) -> (out: Option<Leave>)
    ensures out is Some ==> out->0 is Times,
{
    match leaves(leaving, database, flushed) {
        Leave::Rows(through) => Some(leaves(leaving, database, Some(through))),
        Leave::Times | Leave::Foreign | Leave::OutOfRange => None,
    }
}

/// Among `batches`, the last one at or below any position from `start` to `through` is the one at `start`, or there is none.
spec fn proven<T>(batches: ISet<u64>, start: u64, through: u64, time: Option<T>) -> bool {
    if time is Some {
        batches.contains(start) && forall|b: u64| #[trigger] batches.contains(b) ==> !(start < b <= through)
    } else {
        forall|b: u64| #[trigger] batches.contains(b) ==> through < b
    }
}

/// The batch times that leave the live index answer for the positions between them. `times` are the newest of the batches at or
/// below the boundary.
fn what_leaves_is_proven(times: &Vec<(u64, u64)>, boundary: u64, Ghost(batches): Ghost<ISet<u64>>) -> (out: Vec<(u64, u64, u64)>)
    requires
        newest_first(times@, boundary),
        forall|i: int| 0 <= i < times@.len() ==> batches.contains((#[trigger] times@[i]).0),
        forall|b: u64| #[trigger] batches.contains(b) && b <= boundary ==>
            (exists|i: int| 0 <= i < times@.len() && (#[trigger] times@[i]).0 == b)
            || (forall|i: int| 0 <= i < times@.len() ==> b < (#[trigger] times@[i]).0),
    ensures
        out@.len() == times@.len(),
        forall|i: int| 0 <= i < out@.len() ==> proven(batches, (#[trigger] out@[i]).0, out@[i].1, Some(out@[i].2)),
{
    let out = predecessors(times.as_slice(), boundary);
    proof {
        assert forall|i: int| 0 <= i < out@.len() implies proven(batches, (#[trigger] out@[i]).0, out@[i].1, Some(out@[i].2)) by {
            assert(out@[i].0 == times@[i].0);
            assert forall|b: u64| #[trigger] batches.contains(b) implies !(out@[i].0 < b <= out@[i].1) by {
                if out@[i].0 < b <= out@[i].1 {
                    assert(b <= boundary);
                    assert(!(b < times@[i].0));
                    let j = choose|j: int| 0 <= j < times@.len() && (#[trigger] times@[j]).0 == b;
                    assert(!(out@[i].0 < times@[j].0 <= out@[i].1));
                }
            }
        }
    }
    out
}

/// What a remembered range answers for a position is the last batch at or below it.
fn a_known_batch_is_the_predecessor(range: Option<(u64, u64, Option<u64>)>, at: u64, Ghost(batches): Ghost<ISet<u64>>)
    -> (out: Option<Option<(u64, u64)>>)
    requires range is Some ==> (range->0).0 <= at && proven(batches, (range->0).0, (range->0).1, (range->0).2),
    ensures
        out is Some && out->0 is Some ==> {
            let start = (out->0->0).0;
            batches.contains(start) && start <= at && forall|b: u64| #[trigger] batches.contains(b) ==> !(start < b <= at)
        },
        out is Some && out->0 is None ==> forall|b: u64| #[trigger] batches.contains(b) ==> at < b,
{
    known(range, at)
}

/// At most two ranges that do not meet are kept for a crossing, so a full history always gives up another one.
fn a_full_history_gives_one_up(first: (u64, u64), second: (u64, u64), third: (u64, u64), crossing: Option<u64>) -> (out: bool)
    requires first.1 < second.0, second.0 <= second.1, second.1 < third.0,
    ensures !out,
{
    guards(first.0, first.1, crossing) && guards(second.0, second.1, crossing) && guards(third.0, third.1, crossing)
}

/// A lookup in the files at the capped position finds the batch that a lookup at the position itself would.
fn the_files_answer_for_the_position(at: u64, flushed: u64, batch: u64) -> (out: u64)
    requires batch <= flushed,
    ensures out <= flushed, (batch <= out) == (batch <= at),
{
    filed(at, flushed)
}

}
