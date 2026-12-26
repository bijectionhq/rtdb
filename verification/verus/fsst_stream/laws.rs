use crate::stream::{Piece, Symbol, advance, compared, emit, finished, read, resolve, token, write};
use vstd::prelude::*;

verus! {

/// A symbol taken from a training sample can be looked up by its own bytes.
fn dictionary_key_reads_back(sample: &[u8], start: usize, width: usize) {
    if let Some((trained, _)) = Symbol::take(sample, start, width) {
        let literal = trained.slice();
        assert(literal@ == sample@.subrange(start as int, start + width));
        match Symbol::take(literal, 0, width) {
            Some((probe, rest)) => {
                assert(literal@.subrange(0, width as int) =~= literal@);
                proof { trained.one_key(&probe); }
                assert(trained == probe && rest@.len() == 0);
            },
            None => { assert(false); },
        }
    }
}

spec fn accepts(literal: Seq<u8>, row: Seq<u8>, prefix: bool) -> bool {
    &&& literal.len() <= row.len()
    &&& prefix || literal.len() == row.len()
    &&& row.take(literal.len() as int) == literal
}

/// Comparing one piece preserves the answer for every possible decoded suffix.
/// A mismatch therefore settles the answer even before the remaining tokens are validated.
fn comparison_step(literal: &[u8], piece: &[u8], prefix: bool, Ghost(tail): Ghost<Seq<u8>>) {
    let remaining = advance(literal, piece, prefix);
    proof {
        let (key, part) = (literal@, piece@);
        let row = part + tail;
        let n = compared(key, part, prefix);
        if accepts(key, row, prefix) {
            assert(n <= key.len());
            assert(row.take(key.len() as int).take(n) =~= part.take(n));
            assert(remaining is Some);
        }
        if let Some(rest) = remaining {
            if n < part.len() {
                assert(n == key.len() && prefix);
                assert(row.take(n) =~= part.take(n));
                assert(key.take(n) =~= key);
                assert(tail.take(0) =~= rest@);
            } else if key.len() <= row.len() {
                assert(part.take(n) =~= part);
                assert(key =~= part + rest@);
                assert(row.take(key.len() as int) =~= part + tail.take(rest@.len() as int));
                assert(row.take(key.len() as int).skip(n) =~= tail.take(rest@.len() as int));
            }
            assert(accepts(key, row, prefix) <==> accepts(rest@, tail, prefix));
        } else {
            assert(!accepts(key, row, prefix));
        }
    }
}

/// After the last token there is no further piece to consume the literal.
fn comparison_end(remaining: Option<&[u8]>, prefix: bool) {
    let answer = finished(remaining);
    match remaining {
        Some(rest) => {
            if rest.len() == 0 { assert(Seq::<u8>::empty().take(0) =~= rest@); }
            assert(answer <==> accepts(rest@, Seq::empty(), prefix));
        },
        None => { assert(!answer); },
    }
}

/// Decoding a hit against the probed symbol restores precisely the consumed input prefix.
/// A miss restores one literal even if a longer candidate had been available.
fn probe_restores_input(input: &[u8], width: usize, code: u8, slots: usize)
    requires input@.len() > 0, code < 255, code < slots,
{
    let first = input[0];
    let (_, tail) = input.split_at(1);
    assert(tail@ =~= input@.skip(1));
    let mut literal = Vec::<u8>::new();
    let remaining = emit(&mut literal, first, tail, None);
    assert(literal@ =~= seq![255u8, first]);
    match read(literal.as_slice(), slots) {
        Some((Piece::Literal(piece), unread)) => {
            assert(unread@.len() == 0);
            assert(piece@ =~= input@.take(1));
            assert(piece@ + remaining@ =~= input@);
        },
        _ => assert(false),
    }
    if let Some((symbol, after)) = Symbol::take(input, 0, width) {
        let mut encoded = Vec::<u8>::new();
        let remaining = emit(&mut encoded, first, tail, Some((code, after)));
        assert(encoded@ =~= seq![code]);
        match read(encoded.as_slice(), slots) {
            Some((Piece::Symbol(slot), unread)) => {
                assert(slot == code && unread@.len() == 0);
                let piece = symbol.slice();
                assert(piece@ =~= input@.take(width as int));
                assert(piece@ + remaining@ =~= input@);
            },
            _ => assert(false),
        }
    }
}

/// M59. An emitted dictionary reference expands to the bytes of its own slot.
/// A literal is independent of every entry, including when it quotes the escape byte.
fn emitted_bytes_use_the_row_dictionary(code: u8, first: u8, symbols: &[Symbol], tail: &[u8])
    requires code == 255 || code < symbols@.len(),
{
    let mut bytes = Vec::<u8>::new();
    write(&mut bytes, code, first);
    bytes.extend_from_slice(tail);
    assert(bytes@ =~= token(code, first) + tail@);
    assert(bytes@[0] == code);
    match resolve(bytes.as_slice(), symbols) {
        Some((piece, rest)) => {
            if code == 255 {
                assert(piece@ =~= seq![first]);
                assert(bytes@.skip(2) =~= tail@);
            } else {
                assert(piece@ == symbols@[code as int].contents());
                assert(bytes@.skip(1) =~= tail@);
            }
            assert(rest@ == tail@);
        },
        None => assert(false),
    }
}

/// One emitted token consumes exactly its own bytes, whatever follows it.
fn token_reads_back(code: u8, first: u8, slots: usize, tail: &[u8])
    requires code == 255 || code < slots,
{
    let mut bytes = Vec::<u8>::new();
    write(&mut bytes, code, first);
    bytes.extend_from_slice(tail);
    assert(bytes@ =~= token(code, first) + tail@);
    assert(bytes@[0] == code);
    match read(bytes.as_slice(), slots) {
        Some((Piece::Literal(data), rest)) => {
            assert(code == 255 && data@.len() == 1 && data@[0] == first);
            assert(bytes@.skip(2) =~= tail@);
            assert(rest@ == tail@);
        },
        Some((Piece::Symbol(slot), rest)) => {
            assert(code < 255 && slot == code);
            assert(bytes@.skip(1) =~= tail@);
            assert(rest@ == tail@);
        },
        None => { assert(false); },
    }
}

}
