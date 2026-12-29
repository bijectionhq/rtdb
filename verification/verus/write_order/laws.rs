//! Laws of the order in which an open transaction copies the rows that it wrote.

use crate::write_order::{
    batches_in, before, copied, ends_in_batch, events_at, events_in, next_event, only_batches, since, stands, through_batch, Piece,
    WritePosition, Wrote,
};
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
    reveal(through_batch);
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
    let start = WritePosition::default();
    let read = WritePosition { events: middle, batches: earlier.len() };
    let first = since(earlier, middle, start);
    let then = since(now, events, read);
    let whole = since(now, events, start);
    proof {
        a_later_batch_moves_no_earlier_row(earlier@, now@, earlier@.len() as int);
        assert(before(earlier@, start) =~= Seq::empty()) by { reveal(through_batch); }
        assert(before(now@, start) =~= Seq::empty()) by { reveal(through_batch); }
        assert(before(earlier@, read) == before(now@, read));
        let first = copied(first->0@);
        let then = copied(then->0@);
        let whole = copied(whole->0@);
        assert(before(earlier@, start) + first =~= first);
        assert(before(now@, start) + whole =~= whole);
    }
    (first, then, whole)
}

#[verifier::rlimit(30)]
proof fn no_event_after(preceding: Seq<usize>, events: usize, written: WritePosition, at: int)
    requires stands(preceding, events, written), written.batches <= at < preceding.len(),
    ensures preceding[at] <= events,
    decreases preceding.len() - at,
{
    if at + 1 < preceding.len() {
        no_event_after(preceding, events, written, at + 1);
        assert(next_event(preceding, written, at + 1) <= preceding[at + 1]);
    }
}

proof fn no_event_before(preceding: Seq<usize>, events: usize, written: WritePosition, at: int)
    requires stands(preceding, events, written), written.batches <= at < preceding.len(),
    ensures written.events <= preceding[at],
    decreases at,
{
    assert(next_event(preceding, written, at) <= preceding[at]);
    if at > written.batches { no_event_before(preceding, events, written, at - 1); }
}

proof fn batches_follow(preceding: Seq<usize>, events: usize, written: WritePosition, upto: usize)
    requires stands(preceding, events, written), written.events == events, written.batches <= upto <= preceding.len(),
    ensures before(preceding, WritePosition { events, batches: upto })
        == before(preceding, written) + batches_in(written.batches as int, upto as int),
    decreases upto,
{
    let all = before(preceding, written) + batches_in(written.batches as int, upto as int);
    if upto == written.batches {
        assert(all =~= before(preceding, written));
    } else {
        let at = upto - 1;
        batches_follow(preceding, events, written, at as usize);
        no_event_before(preceding, events, written, at);
        no_event_after(preceding, events, written, at);
        assert(preceding[at] == events);
        assert(events_at(preceding, upto as int) == events);
        assert(through_batch(preceding, upto as int) == through_batch(preceding, at)
            + events_in(events_at(preceding, at), events as int).push(Wrote::Batch(at))) by { reveal(through_batch); }
        assert(before(preceding, WritePosition { events, batches: upto })
            =~= before(preceding, WritePosition { events, batches: at as usize }).push(Wrote::Batch(at)));
        assert(all =~= (before(preceding, written) + batches_in(written.batches as int, at)).push(Wrote::Batch(at)));
    }
}

/// WRITE-ORDER-2: where only batches came after a position, these batches in their order are what stands to be copied: joining
/// them leaves no row out and puts none over a later version of itself. Where it is not so, an event is among it.
fn the_batches_are_the_whole(preceding: &[usize], events: usize, written: WritePosition) -> (out: (bool, Option<Vec<Piece>>))
    requires stands(preceding@, events, written),
    ensures
        out.1 matches Some(pieces)
            && (out.0 ==> copied(pieces@) == batches_in(written.batches as int, preceding@.len() as int))
            && (!out.0 ==> written.events < events),
{
    let alone = only_batches(events, written);
    let pieces = since(preceding, events, written);
    let count = preceding.len();
    proof {
        let from = before(preceding@, written);
        let rest = copied(pieces->0@);
        if alone {
            let batches = batches_in(written.batches as int, preceding@.len() as int);
            batches_follow(preceding@, events, written, count);
            assert((from + rest).skip(from.len() as int) =~= rest);
            assert((from + batches).skip(from.len() as int) =~= batches);
        } else if preceding@.len() > written.batches {
            no_event_before(preceding@, events, written, written.batches as int);
            no_event_after(preceding@, events, written, written.batches as int);
        }
    }
    (alone, pieces)
}

/// WRITE-ORDER-3: a transaction takes its last write for a batch exactly when a batch was written last. So an admission or a
/// unit that is recorded for the last write goes to the last write, and to no event before it.
fn the_last_write_is_told(preceding: &[usize], events: usize) -> (out: bool)
    requires
        0 < preceding@.len() < usize::MAX,
        stands(preceding@, events, WritePosition { events: 0, batches: 0 }),
    ensures ({
        let written = before(preceding@, WritePosition { events, batches: preceding@.len() as usize });
        &&& written.len() > 0
        &&& written.last() == if out { Wrote::Batch(preceding@.len() - 1) } else { Wrote::Event(events - 1) }
    }),
{
    let last = preceding[preceding.len() - 1];
    let out = ends_in_batch(last, events);
    proof {
        let count = preceding@.len() as int;
        let earlier = through_batch(preceding@, count);
        let later = events_in(last as int, events as int);
        no_event_after(preceding@, events, WritePosition { events: 0, batches: 0 }, count - 1);
        assert(events_at(preceding@, count) == last);
        let ending = events_in(events_at(preceding@, count - 1), last as int).push(Wrote::Batch(count - 1));
        assert(earlier == through_batch(preceding@, count - 1) + ending) by { reveal(through_batch); }
        assert(earlier.last() == ending.last());
        if out {
            assert(earlier + later =~= earlier);
        } else {
            assert((earlier + later).last() == later.last());
            assert(later.last() == Wrote::Event(events - 1));
        }
    }
    out
}

}
