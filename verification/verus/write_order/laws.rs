//! Laws of the order in which an open transaction copies the rows that it wrote.

use crate::write_order::{before, copied, events_at, since, stands, through_batch, Piece, WritePosition};
use vstd::prelude::*;

verus! {

/// `earlier` are the batches that stood at a position, and `now` the batches that stand after more writes.
spec fn grew(earlier: Seq<usize>, now: Seq<usize>) -> bool {
    earlier.len() <= now.len() && forall|i: int| 0 <= i < earlier.len() ==> earlier[i] == #[trigger] now[i]
}

proof fn a_later_batch_moves_no_earlier_row(earlier: Seq<usize>, now: Seq<usize>, batches: int)
    requires grew(earlier, now), 0 <= batches <= earlier.len(),
    ensures through_batch(earlier, batches) == through_batch(now, batches), events_at(earlier, batches) == events_at(now, batches),
    decreases batches,
{
    if batches > 0 {
        assert(earlier[batches - 1] == now[batches - 1]);
        a_later_batch_moves_no_earlier_row(earlier, now, batches - 1);
    }
}

/// WRITE-ORDER-1: a transaction that reads its rows in two parts, with writes between them, copies the rows that its commit
/// copies at once, in the same order. So it reads of itself what it commits.
fn parts_are_the_whole(earlier: &[usize], now: &[usize], middle: usize, events: usize) -> (out: (Option<Vec<Piece>>, Option<Vec<Piece>>, Option<Vec<Piece>>))
    requires
        grew(earlier@, now@),
        stands(earlier@, middle, WritePosition { events: 0, batches: 0 }),
        stands(now@, events, WritePosition { events: middle, batches: earlier@.len() as usize }),
        stands(now@, events, WritePosition { events: 0, batches: 0 }),
    ensures
        out.0 matches Some(first) && out.1 matches Some(then) && out.2 matches Some(whole)
            && copied(first@) + copied(then@) == copied(whole@),
{
    let start = WritePosition { events: 0, batches: 0 };
    let read = WritePosition { events: middle, batches: earlier.len() };
    let first = since(earlier, middle, start);
    let then = since(now, events, read);
    let whole = since(now, events, start);
    proof {
        a_later_batch_moves_no_earlier_row(earlier@, now@, earlier@.len() as int);
        assert(before(earlier@, start) =~= Seq::empty());
        assert(before(now@, start) =~= Seq::empty());
        assert(before(earlier@, read) == before(now@, read));
        let first = copied(first->0@);
        let then = copied(then->0@);
        let whole = copied(whole->0@);
        assert(before(earlier@, start) + first =~= first);
        assert(before(now@, start) + whole =~= whole);
    }
    (first, then, whole)
}

}
