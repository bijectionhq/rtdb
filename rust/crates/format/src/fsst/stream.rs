//! A row consists of one-byte dictionary slots and escaped literal bytes.
//! The Verus area `fsst_stream` mounts these operations.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ESC: u8 = 255;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Piece<'a> {
    Literal(&'a [u8]),
    Symbol(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn token(code: u8, first: u8) -> Seq<u8> {
    if code == 255 { seq![255u8, first] } else { seq![code] }
}

pub(super) open spec fn readable(bytes: Seq<u8>, slots: int) -> bool {
    bytes.len() > 0 && (if bytes[0] == 255 { bytes.len() >= 2 } else { bytes[0] < slots })
}

pub(super) open spec fn compared(literal: Seq<u8>, piece: Seq<u8>, prefix: bool) -> int {
    if prefix && literal.len() < piece.len() { literal.len() as int } else { piece.len() as int }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + token(code, first),
))]
pub(super) fn write(out: &mut Vec<u8>, code: u8, first: u8) {
    out.push(code);
    if code == ESC { out.push(first); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + token(code, first)); }
}

/// A literal borrows exactly one byte, even when the quoted byte is itself an escape.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> readable(bytes@, slots as int),
    out matches Some((piece, rest)) ==> rest@.len() < bytes@.len() && match piece {
        Piece::Literal(data) => bytes@[0] == 255 && data@.len() == 1 && data@[0] == bytes@[1] && rest@ == bytes@.skip(2),
        Piece::Symbol(slot) => bytes@[0] < 255 && slot == bytes@[0] && slot < slots && rest@ == bytes@.skip(1),
    },
))]
pub(super) fn read(bytes: &[u8], slots: usize) -> Option<(Piece<'_>, &[u8])> {
    if bytes.is_empty() { return None; }
    let code = bytes[0];
    if code == ESC {
        if bytes.len() < 2 { return None; }
        let (_, rest) = bytes.split_at(2);
        #[cfg(verus_keep_ghost)]
        proof! { assert(rest@ =~= bytes@.skip(2)); }
        Some((Piece::Literal(&bytes[1..2]), rest))
    } else if (code as usize) < slots {
        let (_, rest) = bytes.split_at(1);
        #[cfg(verus_keep_ghost)]
        proof! { assert(rest@ =~= bytes@.skip(1)); }
        Some((Piece::Symbol(code as usize), rest))
    } else {
        None
    }
}

/// The byte span of a row ends at its successor's offset, including for an empty row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> at + 1 < offsets@.len() && offsets@[at as int] <= offsets@[at + 1] <= data@.len(),
    out matches Some(bytes) ==> bytes@ == data@.subrange(offsets@[at as int] as int, offsets@[at + 1] as int),
))]
pub(super) fn row<'a>(data: &'a [u8], offsets: &[usize], at: usize) -> Option<&'a [u8]> {
    if at >= offsets.len() || at + 1 >= offsets.len() { return None; }
    let start = offsets[at];
    let end = offsets[at + 1];
    if start > end || end > data.len() { return None; }
    Some(&data[start..end])
}

/// What remains of the literal after matching one decoded piece.
/// A prefix may end in the middle of a piece and stays matched across later pieces.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> {
        let n = compared(literal@, piece@, prefix);
        n <= literal@.len() && literal@.take(n) == piece@.take(n)
    },
    out matches Some(rest) ==> rest@ == literal@.skip(compared(literal@, piece@, prefix)),
))]
pub(super) fn advance<'a>(literal: &'a [u8], piece: &[u8], prefix: bool) -> Option<&'a [u8]> {
    let n = if prefix && literal.len() < piece.len() { literal.len() } else { piece.len() };
    if n > literal.len() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(literal@.subrange(0, n as int) =~= literal@.take(n as int));
        assert(piece@.subrange(0, n as int) =~= piece@.take(n as int));
    }
    if literal[0..n] != piece[0..n] { return None; }
    let (_, rest) = literal.split_at(n);
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= literal@.skip(n as int)); }
    Some(rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (remaining matches Some(rest) && rest@.len() == 0),
))]
pub(super) fn finished(remaining: Option<&[u8]>) -> bool {
    match remaining { Some(rest) => rest.is_empty(), None => false }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prefix_can_end_inside_a_symbol_but_equality_cannot() {
        for prefix in [false, true] {
            assert!(!finished(advance(b"ab", b"ax", prefix)));
            assert!(!finished(advance(b"ab", b"a", prefix)));
            assert!(finished(advance(b"ab", b"ab", prefix)));
            assert_eq!(finished(advance(b"ab", b"abc", prefix)), prefix);
            assert_eq!(finished(advance(b"", b"c", prefix)), prefix);
        }
    }

    #[test]
    fn addresses_and_escapes_stop_at_the_row_boundary() {
        let data = [254, ESC, 0, ESC, ESC];
        let offsets = [0, 2, 2, 5];
        let first = row(&data, &offsets, 0).unwrap();
        assert!(read(first, 254).is_none());
        let Some((Piece::Symbol(254), rest)) = read(first, 255) else { panic!() };
        assert!(read(rest, 255).is_none());
        assert_eq!(row(&data, &offsets, 1), Some(&[][..]));
        let last = row(&data, &offsets, 2).unwrap();
        let Some((Piece::Symbol(0), rest)) = read(last, 1) else { panic!() };
        let Some((Piece::Literal(byte), tail)) = read(rest, 1) else { panic!() };
        assert_eq!(byte, [ESC]);
        assert!(tail.is_empty());
        assert!(row(&data, &[1, 0], 0).is_none());
        assert!(row(&data, &[1, 6], 0).is_none());
        assert!(row(&data, &offsets, usize::MAX).is_none());
    }
}
