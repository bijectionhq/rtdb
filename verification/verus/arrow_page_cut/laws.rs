// What a reader of single pages and single columns relies on.

use crate::page_cut::{one_piece_more, start_of, total, Piece};
use vstd::prelude::*;

verus! {

/// ARROW-PAGE-CUT-1: a byte of the file, or of the page, lies in a piece.
proof fn every_byte_lies_in_one_piece(pieces: Seq<Piece>, byte: int) -> (at: int)
    requires 0 <= byte < total(pieces),
    ensures 0 <= at < pieces.len(), start_of(pieces, at) <= byte < start_of(pieces, at) + pieces[at].1,
    decreases pieces.len(),
{
    assert(pieces.len() > 0) by { reveal(total); }
    let before = pieces.drop_last();
    let last = pieces.len() - 1;
    assert(before.push(pieces[last]) =~= pieces);
    one_piece_more(before, pieces[last]);
    if byte < total(before) {
        let at = every_byte_lies_in_one_piece(before, byte);
        assert(start_of(before.push(pieces[last]), at) == start_of(before, at));
        at
    } else {
        last
    }
}

/// ARROW-PAGE-CUT-2: a piece ends in front of every later one, so no byte lies in two.
proof fn pieces_do_not_overlap(pieces: Seq<Piece>, a: int, b: int)
    requires 0 <= a < b < pieces.len(),
    ensures start_of(pieces, a) + pieces[a].1 <= start_of(pieces, b),
    decreases b - a,
{
    assert(pieces.take(b) =~= pieces.take(b - 1).push(pieces[b - 1]));
    one_piece_more(pieces.take(b - 1), pieces[b - 1]);
    if a < b - 1 { pieces_do_not_overlap(pieces, a, b - 1); }
}

}
