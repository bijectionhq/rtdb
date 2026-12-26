//! A row consists of one-byte dictionary slots and escaped literal bytes.
//! The Verus area `fsst_stream` mounts these operations.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ESC: u8 = 255;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const WIDTH: usize = 8;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, Hash, Ord, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Symbol {
    bytes: [u8; WIDTH],
    len: u8,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Piece<'a> {
    Literal(&'a [u8]),
    Symbol(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

impl Symbol {
    pub(super) closed spec fn contents(self) -> Seq<u8> { self.bytes@.take(self.len as int) }

    pub(super) closed spec fn canonical(self) -> bool {
        &&& 1 <= self.len <= WIDTH
        &&& forall|i: int| self.len <= i < WIDTH ==> #[trigger] self.bytes@[i] == 0
    }

    #[verifier::type_invariant]
    closed spec fn formed(self) -> bool { self.canonical() }

    /// Two occurrences of the same bytes give identical dictionary keys, including all padding.
    pub(super) proof fn one_key(&self, other: &Self)
        requires self.canonical(), other.canonical(), self.contents() == other.contents(),
        ensures *self == *other,
    {
        vstd::array::array_len_matches_n(&self.bytes);
        vstd::array::array_len_matches_n(&other.bytes);
        assert(self.contents().len() == self.len as int);
        assert(other.contents().len() == other.len as int);
        assert(self.len == other.len);
        assert forall|i: int| 0 <= i < WIDTH implies self.bytes@[i] == other.bytes@[i] by {
            if i < self.len {
                assert(self.contents()[i] == self.bytes@[i]);
                assert(other.contents()[i] == other.bytes@[i]);
            }
        }
        assert(self.bytes =~= other.bytes);
    }
}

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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Symbol {
    /// Take a training candidate or a dictionary probe, with the exact bytes that follow it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> 1 <= len <= WIDTH && start + len <= input@.len(),
        out matches Some((symbol, rest)) ==> symbol.canonical()
            && symbol.contents() == input@.subrange(start as int, start + len) && rest@ == input@.skip(start + len),
    ))]
    pub(super) fn take(input: &[u8], start: usize, len: usize) -> Option<(Self, &[u8])> {
        if len == 0 || len > WIDTH || start > input.len() || len > input.len() - start { return None; }
        let mut bytes = [0u8; WIDTH];
        let mut at = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= len, 1 <= len <= WIDTH, start + len <= input@.len(), input@.len() <= usize::MAX,
                forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == input@[start + i],
                forall|i: int| at <= i < WIDTH ==> #[trigger] bytes@[i] == 0,
            decreases len - at,
        ))]
        while at < len {
            bytes[at] = input[start + at];
            at += 1;
        }
        let (_, rest) = input.split_at(start + len);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@.take(len as int) =~= input@.subrange(start as int, start + len));
            assert(rest@ =~= input@.skip(start + len));
        }
        Some((Self { bytes, len: len as u8 }, rest))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == self.contents(), 1 <= out@.len() <= WIDTH,
    ))]
    pub(super) fn slice(&self) -> &[u8] {
        #[cfg(verus_keep_ghost)]
        proof! {
            use_type_invariant(self);
            assert(self.bytes@.subrange(0, self.len as int) =~= self.contents());
        }
        let all: &[u8] = &self.bytes;
        &all[0..self.len as usize]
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

/// Commit a dictionary probe together with its input cursor.
/// Without a hit only the first byte has been consumed.
#[cfg_attr(verus_keep_ghost, verus_spec(rest => ensures
    match hit {
        Some((slot, after)) => final(out)@ == old(out)@ + token(slot, first) && rest@ == after@,
        None => final(out)@ == old(out)@ + seq![255u8, first] && rest@ == literal_tail@,
    },
))]
pub(super) fn emit<'a>(
    out: &mut Vec<u8>, first: u8, literal_tail: &'a [u8], hit: Option<(u8, &'a [u8])>,
) -> &'a [u8] {
    match hit {
        Some((slot, after)) => {
            write(out, slot, first);
            after
        }
        None => {
            write(out, ESC, first);
            literal_tail
        }
    }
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

/// Decode against the very dictionary whose length admits the slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> readable(bytes@, symbols@.len() as int),
    out matches Some((piece, rest)) ==> 1 <= piece@.len() <= WIDTH && rest@.len() < bytes@.len()
        && (if bytes@[0] == 255 {
            piece@.len() == 1 && piece@[0] == bytes@[1] && rest@ == bytes@.skip(2)
        } else {
            bytes@[0] < symbols@.len() && piece@ == symbols@[bytes@[0] as int].contents() && rest@ == bytes@.skip(1)
        }),
))]
pub(super) fn resolve<'a>(bytes: &'a [u8], symbols: &'a [Symbol]) -> Option<(&'a [u8], &'a [u8])> {
    match read(bytes, symbols.len()) {
        Some((Piece::Literal(data), rest)) => Some((data, rest)),
        Some((Piece::Symbol(slot), rest)) => Some((symbols[slot].slice(), rest)),
        None => None,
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
    proof! {
        assert(literal@.take(n as int) =~= piece@.take(n as int));
        assert(rest@ =~= literal@.skip(n as int));
    }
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
    fn dictionary_keys_depend_on_the_width_and_just_the_bytes_taken() {
        let sample = b"!12345678?";
        for width in 1..=WIDTH {
            let (trained, tail) = Symbol::take(sample, 1, width).unwrap();
            let bytes = &sample[1..1 + width];
            let (probe, rest) = Symbol::take(bytes, 0, width).unwrap();
            assert_eq!(trained, probe);
            assert_eq!(trained.slice(), bytes);
            assert_eq!(tail, &sample[1 + width..]);
            assert!(rest.is_empty());
        }
        assert!(Symbol::take(sample, 0, 0).is_none());
        assert!(Symbol::take(sample, 0, WIDTH + 1).is_none());
        assert!(Symbol::take(sample, 3, WIDTH).is_none());
        assert!(Symbol::take(sample, usize::MAX, 1).is_none());
        assert_ne!(Symbol::take(b"x", 0, 1).unwrap().0, Symbol::take(b"x\0", 0, 2).unwrap().0);
    }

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
        let symbols = [Symbol::take(b"ab", 0, 2).unwrap().0, Symbol::take(b"xyz", 0, 3).unwrap().0];
        let (piece, rest) = resolve(&[1, ESC, ESC, 2], &symbols).unwrap();
        assert_eq!(piece, b"xyz");
        let (literal, rest) = resolve(rest, &symbols).unwrap();
        assert_eq!(literal, &[ESC]);
        assert_eq!(rest, &[2]);
        assert!(resolve(rest, &symbols).is_none());
        assert!(resolve(&[ESC], &symbols).is_none());
        let input = [ESC, 7, 0];
        let mut encoded = vec![3];
        assert_eq!(emit(&mut encoded, ESC, &input[1..], Some((254, &input[2..]))), &[0]);
        assert_eq!(emit(&mut encoded, ESC, &input[1..], None), &[7, 0]);
        assert_eq!(encoded, [3, 254, ESC, ESC]);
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
