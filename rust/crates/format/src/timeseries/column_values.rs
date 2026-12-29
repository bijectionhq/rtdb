//! The stored values of an integer, a text or byte, and a boolean column, read from bytes that are not trusted yet.
//!
//! An integer stands as its step from the one before it, the first as its step from zero. The cells of a column of text or
//! bytes stand behind all of their lengths. Booleans are bits in little-endian words.
//! `verification/verus/column_values` mounts this file.

#![allow(unexpected_cfgs)]

use {rtdb_storage_encoding::field, rtdb_scalar::varint::{self, Issue}};

use super::int_step::follow;
use rtdb_scalar::packed_bits::{PackedBits, words_for};
use crate::packed_cells::{Cuts, PackedCells};
#[cfg(verus_keep_ghost)]
use {
    super::int_step::followed,
    crate::packed_cells::cells_of,
    rtdb_scalar::word_bits::{bit, needed},
    vstd::{bytes::spec_u64_from_le_bytes, prelude::*},
};

/// Why bytes are not the values of a column.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    Number(Issue),
    /// A step leads out of `i64`.
    Step,
    /// One cell is longer than an offset can name.
    Length,
    /// The cells together are.
    Total,
    /// The bytes behind the lengths are not as many as these add up to.
    Cells,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What is read behind `front`, put after it.
pub(super) open spec fn led<T>(front: Seq<T>, read: Option<(Seq<T>, Seq<u8>)>) -> Option<(Seq<T>, Seq<u8>)> {
    match read { Some((after, rest)) => Some((front + after, rest)), None => None }
}

proof fn one_more_is_led<T>(front: Seq<T>, next: T, read: Option<(Seq<T>, Seq<u8>)>)
    ensures
        led(front.push(next), read) == led(front, led(seq![next], read)),
        led(Seq::<T>::empty(), read) == read,
{
    if let Some((after, _)) = read {
        assert(front.push(next) + after =~= front + (seq![next] + after));
        assert(Seq::<T>::empty() + after =~= after);
    }
}

/// The values of `rows` rows behind the value `before`, and the bytes after them.
#[verifier::opaque]
pub(super) open spec fn integers_in(input: Seq<u8>, rows: nat, before: i64) -> Option<(Seq<i64>, Seq<u8>)>
    decreases rows,
{
    if rows == 0 {
        Some((Seq::empty(), input))
    } else {
        match varint::parse_u128(input, u128::MAX) {
            Ok((code, rest)) => match followed(before, code) {
                Some(value) => led(seq![value], integers_in(rest, (rows - 1) as nat, value)),
                None => None,
            },
            Err(_) => None,
        }
    }
}

/// Where each of `rows` cells ends, if they begin at `start`, and the bytes after their lengths.
#[verifier::opaque]
pub(super) open spec fn ends_in(input: Seq<u8>, rows: nat, start: u32) -> Option<(Seq<u32>, Seq<u8>)>
    decreases rows,
{
    if rows == 0 {
        Some((Seq::empty(), input))
    } else {
        match varint::parse(input, u64::MAX) {
            Ok((length, rest)) => if start + length <= u32::MAX {
                led(seq![(start + length) as u32], ends_in(rest, (rows - 1) as nat, (start + length) as u32))
            } else {
                None
            },
            Err(_) => None,
        }
    }
}

/// The offsets that part the cells of `rows` rows, and the bytes after their lengths.
pub(super) open spec fn cuts_in(input: Seq<u8>, rows: nat) -> Option<(Seq<u32>, Seq<u8>)> {
    led(seq![0u32], ends_in(input, rows, 0))
}

/// The cells of `rows` rows, which are all of `input` behind their lengths.
pub(super) open spec fn cells_in(input: Seq<u8>, rows: nat) -> Option<Seq<Seq<u8>>> {
    match cuts_in(input, rows) {
        Some((offsets, data)) => if data.len() == offsets.last() { Some(cells_of(offsets, data)) } else { None },
        None => None,
    }
}

pub(super) open spec fn word_at(bytes: Seq<u8>, at: int) -> u64 {
    spec_u64_from_le_bytes(bytes.subrange(8 * at, 8 * at + 8))
}

pub(super) open spec fn words_in(bytes: Seq<u8>) -> Seq<u64> {
    Seq::new((bytes.len() / 8) as nat, |at: int| word_at(bytes, at))
}

}

/// Takes the values of `rows` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(values) ==> integers_in((*old(input))@, rows as nat, 0) == Some((values@, (*final(input))@)),
    out is Err ==> integers_in((*old(input))@, rows as nat, 0) is None,
))]
pub(super) fn read_integers(input: &mut &[u8], rows: usize) -> Result<Vec<i64>, Misread> {
    let mut values: Vec<i64> = Vec::with_capacity(rows);
    let mut before = 0i64;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = integers_in((*input)@, rows as nat, 0); }
    #[cfg(verus_keep_ghost)]
    proof! {
        one_more_is_led(values@, 0i64, whole);
        assert(values@ =~= Seq::<i64>::empty());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            values@.len() <= rows,
            whole == integers_in((*old(input))@, rows as nat, 0),
            whole == led(values@, integers_in((*input)@, (rows - values@.len()) as nat, before)),
        decreases rows - values@.len(),
    ))]
    while values.len() < rows {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(integers_in); }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = values@; let ghost before_in = (*input)@; let ghost rem = (rows - values@.len()) as nat; }
        let code = match varint::consume_u128(input) {
            Ok(code) => code,
            Err(why) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(integers_in(before_in, rem, before) is None); }
                return Err(Misread::Number(why));
            }
        };
        before = match follow(before, code) {
            Some(value) => value,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(integers_in(before_in, rem, before) is None); }
                return Err(Misread::Step);
            }
        };
        values.push(before);
        #[cfg(verus_keep_ghost)]
        proof! { one_more_is_led(held, before, integers_in((*input)@, (rows - values@.len()) as nat, before)); }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(integers_in);
        assert(values@ + Seq::<i64>::empty() =~= values@);
    }
    Ok(values)
}

/// Takes the lengths of the cells of `rows` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(cuts) ==> cuts.well() && cuts_in((*old(input))@, rows as nat) == Some((cuts.offsets(), (*final(input))@)),
    out is Err ==> cuts_in((*old(input))@, rows as nat) is None,
))]
fn read_lengths(input: &mut &[u8], rows: usize) -> Result<Cuts, Misread> {
    let mut cuts = Cuts::new(rows);
    let mut taken = 0usize;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = cuts_in((*input)@, rows as nat); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(cuts.offsets().last() == 0); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            taken <= rows, cuts.well(),
            whole == cuts_in((*old(input))@, rows as nat),
            whole == led(cuts.offsets(), ends_in((*input)@, (rows - taken) as nat, cuts.offsets().last())),
        decreases rows - taken,
    ))]
    while taken < rows {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(ends_in); }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = cuts.offsets(); let ghost before_in = (*input)@; let ghost rem = (rows - taken) as nat; }
        let length = match varint::consume(input) {
            Ok(length) => length,
            Err(why) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(ends_in(before_in, rem, held.last()) is None); }
                return Err(Misread::Number(why));
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! { if length > u32::MAX as u64 { assert(ends_in(before_in, rem, held.last()) is None); } }
        if length > u32::MAX as u64 { return Err(Misread::Length); }
        if !cuts.push(length as u32) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ends_in(before_in, rem, held.last()) is None); }
            return Err(Misread::Total);
        }
        taken += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let end = (held.last() + length) as u32;
            assert(cuts.offsets().last() == end);
            one_more_is_led(held, end, ends_in((*input)@, (rows - taken) as nat, end));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(ends_in);
        assert(cuts.offsets() + Seq::<u32>::empty() =~= cuts.offsets());
    }
    Ok(cuts)
}

/// The cells of `rows` rows, which `input` is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(cells) ==> cells.well() && cells_in(input@, rows as nat) == Some(cells.cells()),
    out is Err ==> cells_in(input@, rows as nat) is None,
))]
pub(super) fn read_cells(input: &[u8], rows: usize) -> Result<PackedCells, Misread> {
    let mut rest = input;
    let cuts = match read_lengths(&mut rest, rows) { Ok(cuts) => cuts, Err(why) => return Err(why) };
    match cuts.over(rest) { Some(cells) => Ok(cells), None => Err(Misread::Cells) }
}

/// `len` bits in whole little-endian words, or `None` where `bytes` is longer or shorter. Bits past `len` are dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> bytes@.len() != 8 * needed(len as int),
    out matches Some(kept) ==> kept.well() && kept.size() == len
        && forall|at: int| 0 <= at < len ==> #[trigger] kept.bits()[at] == bit(words_in(bytes@), at),
))]
pub(super) fn read_bits(bytes: &[u8], len: usize) -> Option<PackedBits> {
    let count = words_for(len);
    if bytes.len() % 8 != 0 || bytes.len() / 8 != count { return None; }
    let mut words: Vec<u64> = Vec::with_capacity(count);
    let mut rest = bytes;
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.skip(0) =~= bytes@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            words@.len() <= count, bytes@.len() == 8 * count,
            rest@ == bytes@.skip((8 * words@.len()) as int),
            forall|at: int| 0 <= at < words@.len() ==> #[trigger] words@[at] == word_at(bytes@, at),
        decreases count - words@.len(),
    ))]
    while words.len() < count {
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = (8 * words@.len()) as int;
            assert(bytes@.skip(at).take(8) =~= bytes@.subrange(at, at + 8));
            assert(bytes@.skip(at).skip(8) =~= bytes@.skip(at + 8));
        }
        match field::u64_le(&mut rest) { Some(word) => words.push(word), None => return None }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(words@ =~= words_in(bytes@)); }
    PackedBits::masked(words, len)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Misread {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self {
            Misread::Number(issue) => varint::reason_for(issue),
            Misread::Step => "Int64 column value out of range",
            Misread::Length => "Variable-width cell length exceeds u32",
            Misread::Total => "Variable-width column offset overflow",
            Misread::Cells => "Variable-width column byte length mismatch",
        },
    ))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Number(why) => why.reason(),
            Self::Step => "Int64 column value out of range",
            Self::Length => "Variable-width cell length exceeds u32",
            Self::Total => "Variable-width column offset overflow",
            Self::Cells => "Variable-width column byte length mismatch",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::timeseries::int_step::step;

    #[test]
    fn integers_read_back_and_leave_what_follows() {
        let values = [0, i64::MAX, i64::MIN, -1, 5];
        let (mut bytes, mut before) = (Vec::new(), 0);
        for value in values {
            varint::append_u128(&mut bytes, step(before, value));
            before = value;
        }
        let whole = bytes.len();
        bytes.push(9);
        let mut rest = bytes.as_slice();
        assert_eq!((read_integers(&mut rest, values.len()), rest), (Ok(values.to_vec()), &[9][..]));
        assert_eq!(read_integers(&mut &bytes[..whole - 1], values.len()), Err(Misread::Number(Issue::Truncated)));
        let mut out_of_range = Vec::new();
        varint::append_u128(&mut out_of_range, u128::MAX);
        assert_eq!(read_integers(&mut out_of_range.as_slice(), 1), Err(Misread::Step));
    }

    #[test]
    fn cells_are_all_of_the_bytes_behind_their_lengths() {
        let cells = read_cells(&[2, 0, 1, 7, 8, 9], 3).ok().unwrap();
        assert_eq!([0, 1, 2, 3].map(|at| cells.get(at)), [Some(&[7, 8][..]), Some(&[][..]), Some(&[9][..]), None]);
        for bytes in [&[2, 0, 1, 7, 8][..], &[2, 0, 1, 7, 8, 9, 9]] {
            assert_eq!(read_cells(bytes, 3).err(), Some(Misread::Cells));
        }
        let lengths = |lengths: &[u64]| {
            let mut bytes = Vec::new();
            for &length in lengths { varint::append(&mut bytes, length); }
            read_cells(&bytes, lengths.len()).err()
        };
        assert_eq!(lengths(&[1 << 32]), Some(Misread::Length));
        assert_eq!(lengths(&[u32::MAX.into(), 1]), Some(Misread::Total));
        assert_eq!(read_cells(&[], 1).err(), Some(Misread::Number(Issue::Truncated)));
    }

    #[test]
    fn bits_stand_in_whole_little_endian_words() {
        let bits = read_bits(&[0b101, 0, 0, 0, 0, 0, 0, 0x80], 3).unwrap();
        assert_eq!((bits.len(), bits.words()), (3, &[0b101][..]), "the bit past the last one is dropped");
        assert!(read_bits(&[0; 8], 65).is_none() && read_bits(&[0; 16], 64).is_none() && read_bits(&[0; 7], 3).is_none());
        assert!(read_bits(&[], 0).is_some());
    }
}
