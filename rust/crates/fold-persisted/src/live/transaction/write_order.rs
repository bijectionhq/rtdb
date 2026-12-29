//! The order of the rows that an open transaction wrote to one table.
//!
//! Single events and whole batches wait in two lists. A batch keeps how many events stood before it, so the two lists give one
//! order. The transaction reads its own rows in parts, each from the position where the last read ended, and its commit takes
//! them all. [`since`] gives both the pieces to copy. A row that a part leaves out, or takes twice, is one that the transaction
//! reads differently than it commits.
//!
//! The Verus area `write_order` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How much of the two lists was read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct WritePosition { pub(crate) events: usize, pub(crate) batches: usize }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for WritePosition {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.events == 0, out.batches == 0))]
    fn default() -> Self {
        Self { events: 0, batches: 0 }
    }
}

/// Rows to copy together.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Piece {
    /// The events `from..upto`.
    Events { from: usize, upto: usize },
    /// The batch at this index.
    Batch(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) enum Wrote { Event(int), Batch(int) }

pub(crate) open spec fn events_in(from: int, upto: int) -> Seq<Wrote> { Seq::new((upto - from) as nat, |i: int| Wrote::Event(from + i)) }

/// How many events stood before the first `batches` batches ended.
pub(crate) open spec fn events_at(preceding: Seq<usize>, batches: int) -> int {
    if batches <= 0 { 0 } else { preceding[batches - 1] as int }
}

/// What was written up to the end of the first `batches` batches, in order.
#[verifier::opaque]
pub(crate) open spec fn through_batch(preceding: Seq<usize>, batches: int) -> Seq<Wrote>
    decreases batches,
{
    if batches <= 0 { Seq::empty() } else {
        through_batch(preceding, batches - 1)
            + events_in(events_at(preceding, batches - 1), preceding[batches - 1] as int).push(Wrote::Batch(batches - 1))
    }
}

/// What was written before `position`, in order.
pub(crate) open spec fn before(preceding: Seq<usize>, position: WritePosition) -> Seq<Wrote> {
    through_batch(preceding, position.batches as int) + events_in(events_at(preceding, position.batches as int), position.events as int)
}

pub(crate) open spec fn piece_rows(piece: Piece) -> Seq<Wrote> {
    match piece {
        Piece::Events { from, upto } => events_in(from as int, upto as int),
        Piece::Batch(at) => seq![Wrote::Batch(at as int)],
    }
}

#[verifier::opaque]
pub(crate) open spec fn copied(pieces: Seq<Piece>) -> Seq<Wrote>
    decreases pieces.len(),
{
    if pieces.len() == 0 { Seq::empty() } else { copied(pieces.drop_last()) + piece_rows(pieces.last()) }
}

/// How many events stood when batch `at` came, for a reader that begins at `written`.
pub(crate) open spec fn next_event(preceding: Seq<usize>, written: WritePosition, at: int) -> int {
    if at <= written.batches { written.events as int } else { preceding[at - 1] as int }
}

/// `written` is an earlier position of lists that now hold `events` events and a batch for each of `preceding`.
pub(crate) open spec fn stands(preceding: Seq<usize>, events: usize, written: WritePosition) -> bool {
    &&& written.batches <= preceding.len()
    &&& events_at(preceding, written.batches as int) <= written.events
    &&& forall|at: int| written.batches <= at < preceding.len() ==> next_event(preceding, written, at) <= #[trigger] preceding[at]
    &&& next_event(preceding, written, preceding.len() as int) <= events
}

/// The batches `from..upto`, in order.
pub(crate) open spec fn batches_in(from: int, upto: int) -> Seq<Wrote> { Seq::new((upto - from) as nat, |i: int| Wrote::Batch(from + i)) }

/// Events up to `upto` and then a batch follow what was written before `(next, at)`.
pub(crate) proof fn a_batch_follows(preceding: Seq<usize>, next: usize, at: usize)
    requires at < preceding.len(), at < usize::MAX, events_at(preceding, at as int) <= next <= preceding[at as int],
    ensures before(preceding, WritePosition { events: preceding[at as int], batches: (at + 1) as usize })
        == before(preceding, WritePosition { events: next, batches: at })
            + events_in(next as int, preceding[at as int] as int) + seq![Wrote::Batch(at as int)],
{
    let from = events_at(preceding, at as int);
    let upto = preceding[at as int] as int;
    assert(events_in(from, upto) =~= events_in(from, next as int) + events_in(next as int, upto));
    assert(events_at(preceding, at + 1) == upto);
    assert(through_batch(preceding, at + 1)
        == through_batch(preceding, at as int) + events_in(from, upto).push(Wrote::Batch(at as int))) by { reveal(through_batch); }
    assert(before(preceding, WritePosition { events: preceding[at as int], batches: (at + 1) as usize })
        =~= before(preceding, WritePosition { events: next, batches: at })
            + events_in(next as int, upto) + seq![Wrote::Batch(at as int)]);
}

pub(crate) proof fn copied_pushes(pieces: Seq<Piece>, piece: Piece)
    ensures copied(pieces.push(piece)) == copied(pieces) + piece_rows(piece),
{
    reveal(copied);
    assert(pieces.push(piece).drop_last() =~= pieces);
}

}

/// Whether only batches were written after `written`, where `events` events stand now. They are then the whole of what is to copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (written.events == events)))]
pub(crate) fn only_batches(events: usize, written: WritePosition) -> bool { written.events == events }

/// Whether the last write is a batch, where `preceding` events stood before the last batch and `events` stand now. Otherwise it
/// is the last event.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (preceding == events)))]
pub(crate) fn ends_in_batch(preceding: usize, events: usize) -> bool { preceding == events }

/// The pieces written after `written`, in order. `preceding` has for each batch how many events stood before it, and `events` is
/// how many stand now. `None` where `written` is no earlier position of the two lists.
#[cfg_attr(verus_keep_ghost, verifier::rlimit(30))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> stands(preceding@, events, written),
        out matches Some(pieces) ==> before(preceding@, written) + copied(pieces@)
            == before(preceding@, WritePosition { events, batches: preceding@.len() as usize }),
))]
pub(crate) fn since(preceding: &[usize], events: usize, written: WritePosition) -> Option<Vec<Piece>> {
    let mut next = written.events;
    let mut at = written.batches;
    if at > preceding.len() || (at > 0 && preceding[at - 1] > next) { return None; }
    let mut pieces: Vec<Piece> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(copied(pieces@) == Seq::empty()) by { reveal(copied); }
        assert(before(preceding@, written) + copied(pieces@) =~= before(preceding@, written));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            written.batches <= at <= preceding@.len(),
            events_at(preceding@, written.batches as int) <= written.events,
            events_at(preceding@, at as int) <= next,
            next == next_event(preceding@, written, at as int),
            forall|i: int| written.batches <= i < at ==> next_event(preceding@, written, i) <= #[trigger] preceding@[i],
            before(preceding@, written) + copied(pieces@) == before(preceding@, WritePosition { events: next, batches: at }),
        decreases preceding@.len() - at,
    ))]
    while at < preceding.len() {
        let upto = preceding[at];
        if upto < next { return None; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held: Seq<Piece> = pieces@; }
        if upto != next { pieces.push(Piece::Events { from: next, upto }); }
        #[cfg(verus_keep_ghost)]
        proof! {
            if upto != next { copied_pushes(held, Piece::Events { from: next, upto }); }
            assert(copied(pieces@) =~= copied(held) + events_in(next as int, upto as int));
            copied_pushes(pieces@, Piece::Batch(at));
            a_batch_follows(preceding@, next, at);
            assert(before(preceding@, written) + copied(pieces@.push(Piece::Batch(at)))
                =~= before(preceding@, written) + copied(held) + events_in(next as int, upto as int) + seq![Wrote::Batch(at as int)]);
        }
        pieces.push(Piece::Batch(at));
        next = upto;
        at += 1;
    }
    if events < next { return None; }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost held: Seq<Piece> = pieces@; }
    if events != next { pieces.push(Piece::Events { from: next, upto: events }); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if events != next { copied_pushes(held, Piece::Events { from: next, upto: events }); }
        assert(copied(pieces@) =~= copied(held) + events_in(next as int, events as int));
        let from = events_at(preceding@, at as int);
        assert(events_in(from, events as int) =~= events_in(from, next as int) + events_in(next as int, events as int));
        assert(before(preceding@, written) + copied(pieces@)
            =~= before(preceding@, WritePosition { events: next, batches: at }) + events_in(next as int, events as int));
        assert(before(preceding@, written) + copied(pieces@)
            =~= before(preceding@, WritePosition { events, batches: preceding@.len() as usize }));
    }
    Some(pieces)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn rows_read_in_parts_are_the_rows_read_at_once() {
        let preceding = [0, 2, 2, 5];
        let at = |events, batches| WritePosition { events, batches };
        let rows = |pieces: Vec<Piece>| pieces.into_iter().flat_map(|piece| match piece {
            Piece::Events { from, upto } => (from..upto).map(|event| (false, event)).collect(),
            Piece::Batch(at) => vec![(true, at)],
        }).collect::<Vec<_>>();
        let whole = rows(since(&preceding, 6, WritePosition::default()).unwrap());
        assert_eq!(whole.len(), 10);
        for middle in [at(0, 0), at(0, 1), at(1, 1), at(2, 1), at(2, 2), at(2, 3), at(4, 3), at(5, 3), at(5, 4), at(6, 4)] {
            let first = since(&preceding[..middle.batches], middle.events, at(0, 0)).unwrap();
            let then = since(&preceding, 6, middle).unwrap();
            assert_eq!([rows(first), rows(then)].concat(), whole);
        }
        for wrong in [at(0, 5), at(3, 2), at(1, 2), at(7, 4)] { assert_eq!(since(&preceding, 6, wrong), None); }
    }
}
