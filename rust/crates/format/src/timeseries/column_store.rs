//! The stored values of an integer, a text or byte, and a boolean column, written.
//!
//! Each writer has its law: [`super::column_values`] reads back what it wrote, and nothing else.

#![allow(unexpected_cfgs)]

use {rtdb_storage_encoding::field, rtdb_scalar::varint};

use super::int_step::step;
use rtdb_scalar::packed_bits::PackedBits;
use crate::packed_cells::PackedCells;
#[cfg(verus_keep_ghost)]
use {
    super::{column_values::{cells_in, cuts_in, ends_in, integers_in, word_at, words_in}, int_step::followed},
    crate::packed_cells::{cells_of, cuts},
    vstd::{bytes::{lemma_auto_spec_u64_to_from_le_bytes, spec_u64_to_le_bytes}, prelude::*},
};

#[cfg(verus_keep_ghost)]
verus! {

/// The one code of the step from `before` to `value`.
pub(super) open spec fn code_of(before: i64, value: i64) -> u128 {
    varint::encoded_signed_u128((value - before) as i128)
}

proof fn a_step_has_one_code(before: i64, value: i64, code: u128)
    ensures followed(before, code) == Some(value) <==> code == code_of(before, value),
{
    let distance = value - before;
    assert(varint::decoded_signed_u128(code_of(before, value)) == distance);
    if followed(before, code) == Some(value) {
        assert(varint::decoded_signed_u128(code) == distance);
        assert(code == code_of(before, value));
    }
}

/// `values` as they are stored behind the value `before`.
#[verifier::opaque]
pub(super) open spec fn written_integers(values: Seq<i64>, before: i64) -> Seq<u8>
    decreases values.len(),
{
    if values.len() == 0 {
        Seq::empty()
    } else {
        varint::bytes_u128(code_of(before, values[0])) + written_integers(values.skip(1), values[0])
    }
}

/// The lengths of the cells that `offsets` part.
#[verifier::opaque]
pub(super) open spec fn written_lengths(offsets: Seq<u32>) -> Seq<u8>
    decreases offsets.len(),
{
    if offsets.len() <= 1 {
        Seq::empty()
    } else {
        varint::bytes((offsets[1] - offsets[0]) as u64) + written_lengths(offsets.skip(1))
    }
}

/// Integers are read back, and what follows them is left as it was.
pub(super) proof fn integers_read_back(values: Seq<i64>, before: i64, after: Seq<u8>)
    ensures integers_in(written_integers(values, before) + after, values.len(), before) == Some((values, after)),
    decreases values.len(),
{
    reveal(integers_in);
    reveal(written_integers);
    let stored = written_integers(values, before) + after;
    if values.len() == 0 {
        assert(stored =~= after);
        assert(values =~= Seq::empty());
    } else {
        let next = values[0];
        let code = code_of(before, next);
        let rest = written_integers(values.skip(1), next) + after;
        a_step_has_one_code(before, next, code);
        assert(stored =~= varint::bytes_u128(code) + rest);
        varint::prepend_u128(code, rest, u128::MAX);
        integers_read_back(values.skip(1), next, after);
        assert(seq![next] + values.skip(1) =~= values);
    }
}

/// Every accepted prefix is already canonical, including the first step from zero.
pub(super) proof fn accepted_integers_are_canonical(input: Seq<u8>, rows: nat, before: i64)
    ensures integers_in(input, rows, before) matches Some((values, after)) ==>
        values.len() == rows && input == written_integers(values, before) + after,
    decreases rows,
{
    reveal(integers_in);
    reveal(written_integers);
    if rows == 0 {
        assert(written_integers(Seq::empty(), before) + input =~= input);
    } else if let Ok((code, rest)) = varint::parse_u128(input, u128::MAX) {
        if let Some(next) = followed(before, code) {
            varint::canonical_u128(input, u128::MAX);
            a_step_has_one_code(before, next, code);
            accepted_integers_are_canonical(rest, (rows - 1) as nat, next);
            if let Some((tail, after)) = integers_in(rest, (rows - 1) as nat, next) {
                let values = seq![next] + tail;
                assert(values[0] == next);
                assert(values.skip(1) =~= tail);
                assert(written_integers(values, before) == varint::bytes_u128(code) + written_integers(tail, next));
                assert(input =~= written_integers(values, before) + after);
            }
        }
    }
}

/// Lengths are read back as the offsets that they were taken from.
proof fn lengths_read_back(offsets: Seq<u32>, after: Seq<u8>)
    requires
        offsets.len() > 0,
        forall|i: int, j: int| 0 <= i <= j < offsets.len() ==> #[trigger] offsets[i] <= #[trigger] offsets[j],
    ensures
        ends_in(written_lengths(offsets) + after, (offsets.len() - 1) as nat, offsets[0]) == Some((offsets.skip(1), after)),
    decreases offsets.len(),
{
    reveal(ends_in);
    reveal(written_lengths);
    let stored = written_lengths(offsets) + after;
    if offsets.len() == 1 {
        assert(stored =~= after);
        assert(offsets.skip(1) =~= Seq::empty());
    } else {
        let left = offsets.skip(1);
        assert(offsets[0] <= offsets[1]);
        let length = (offsets[1] - offsets[0]) as u64;
        let rest = written_lengths(left) + after;
        assert(stored =~= varint::bytes(length) + rest);
        varint::prepend(length, rest, u64::MAX);
        assert forall|i: int, j: int| 0 <= i <= j < left.len() implies #[trigger] left[i] <= #[trigger] left[j] by {
            assert(offsets[i + 1] <= offsets[j + 1]);
        }
        lengths_read_back(left, after);
        assert(left[0] == offsets[1]);
        assert((offsets[0] + length) as u32 == offsets[1]);
        assert(seq![offsets[1]] + left.skip(1) =~= left);
    }
}

/// Cells are read back whole.
pub(super) proof fn cells_read_back(offsets: Seq<u32>, data: Seq<u8>)
    requires cuts(offsets), offsets.last() == data.len(),
    ensures cells_in(written_lengths(offsets) + data, (offsets.len() - 1) as nat) == Some(cells_of(offsets, data)),
{
    lengths_read_back(offsets, data);
    assert(seq![0u32] + offsets.skip(1) =~= offsets);
    assert(cuts_in(written_lengths(offsets) + data, (offsets.len() - 1) as nat) == Some((offsets, data)));
}

}

/// Writes `values` behind what `out` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + written_integers(values@, 0)))]
pub(super) fn write_integers(out: &mut Vec<u8>, values: &[i64]) {
    let mut before = 0i64;
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(values@.skip(0) =~= values@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= values@.len(),
            out@ + written_integers(values@.skip(at as int), before) == old(out)@ + written_integers(values@, 0),
        decreases values@.len() - at,
    ))]
    while at < values.len() {
        let value = values[at];
        let code = step(before, value);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = out@; }
        #[cfg(verus_keep_ghost)]
        proof! { a_step_has_one_code(before, value, code); }
        varint::append_u128(out, code);
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(written_integers);
            let left = values@.skip(at as int);
            assert(left[0] == value);
            assert(left.skip(1) =~= values@.skip(at + 1));
            assert(out@ + written_integers(left.skip(1), value) =~= held + written_integers(left, before));
        }
        before = value;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ + written_integers(values@.skip(at as int), before) =~= out@) by { reveal(written_integers); }
    }
}

/// Writes the length of each cell that `offsets` part, and then `data`, which holds them all.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires cuts(offsets@),
    ensures final(out)@ == old(out)@ + (written_lengths(offsets@) + data@),
))]
pub(super) fn write_cells(out: &mut Vec<u8>, offsets: &[u32], data: &[u8]) {
    let mut next = 1usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(offsets@.skip(0) =~= offsets@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            cuts(offsets@), 1 <= next <= offsets@.len(),
            out@ + written_lengths(offsets@.skip(next - 1)) == old(out)@ + written_lengths(offsets@),
        decreases offsets@.len() - next,
    ))]
    while next < offsets.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = out@; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(offsets@[next - 1] <= offsets@[next as int]); }
        let length = offsets[next] - offsets[next - 1];
        varint::append(out, length as u64);
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(written_lengths);
            let left = offsets@.skip(next - 1);
            assert(left[0] == offsets@[next - 1] && left[1] == offsets@[next as int]);
            assert(left.skip(1) =~= offsets@.skip(next as int));
            assert(out@ + written_lengths(left.skip(1)) =~= held + written_lengths(left));
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ + written_lengths(offsets@.skip(next - 1)) =~= out@) by { reveal(written_lengths); }
    }
    field::put(out, data);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + (written_lengths(offsets@) + data@)); }
}

/// The little-endian bytes of `words`, one word behind the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@.len() == 8 * words@.len(), words_in(out@) == words@))]
pub(super) fn word_bytes(words: &[u64]) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(words.len().saturating_mul(8));
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= words@.len(), out@.len() == 8 * at,
            forall|i: int| 0 <= i < at ==> #[trigger] word_at(out@, i) == words@[i],
        decreases words@.len() - at,
    ))]
    while at < words.len() {
        let word = words[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = out@; }
        field::put_u64(&mut out, word);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_auto_spec_u64_to_from_le_bytes();
            let part = spec_u64_to_le_bytes(word);
            assert(out@ == held + part && part.len() == 8);
            assert forall|i: int| 0 <= i < at + 1 implies #[trigger] word_at(out@, i) == words@[i] by {
                if i < at {
                    assert(out@.subrange(8 * i, 8 * i + 8) =~= held.subrange(8 * i, 8 * i + 8));
                    assert(word_at(held, i) == words@[i]);
                } else {
                    assert(out@.subrange(8 * i, 8 * i + 8) =~= part);
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(words_in(out@) =~= words@); }
    out
}

/// `cells` packed in their order. `None` where an offset cannot name the end of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(packed) ==> packed.well() && packed.cells().len() == cells@.len()
        && forall|at: int| 0 <= at < cells@.len() ==> #[trigger] packed.cells()[at] == cells@[at]@,
))]
pub(super) fn pack(cells: &[&[u8]]) -> Option<PackedCells> {
    let mut bytes = 0usize;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant at <= cells@.len(), decreases cells@.len() - at))]
    while at < cells.len() {
        bytes = bytes.saturating_add(cells[at].len());
        at += 1;
    }
    if bytes > u32::MAX as usize { return None; }
    let mut packed = PackedCells::with_capacity(cells.len(), bytes);
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= cells@.len(), packed.well(), packed.cells().len() == next,
            forall|i: int| 0 <= i < next ==> #[trigger] packed.cells()[i] == cells@[i]@,
        decreases cells@.len() - next,
    ))]
    while next < cells.len() {
        if !packed.push(cells[next]) { return None; }
        next += 1;
    }
    Some(packed)
}

/// The bits of `items`, in their order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.well(), out.size() == items@.len(),
    forall|at: int| 0 <= at < items@.len() ==> #[trigger] out.bits()[at] == items@[at],
))]
pub(super) fn pack_bits(items: &[bool]) -> PackedBits {
    let mut bits = PackedBits::new(items.len());
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= items@.len(), bits.well(), bits.size() == items@.len(),
            forall|i: int| 0 <= i < items@.len() ==> #[trigger] bits.bits()[i] == (i < at && items@[i]),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if items[at] { bits.mark(at); }
        at += 1;
    }
    bits
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::timeseries::column_values::{read_bits, read_cells, read_integers};

    #[test]
    fn accepted_integer_steps_rewrite_exactly_the_consumed_prefix() {
        let bytes = [1, 0x80, 1, 0, 0xfe, 0];
        let mut rest = bytes.as_slice();
        let values = read_integers(&mut rest, 3).unwrap();
        assert_eq!(values, [-1, 63, 63]);
        let mut written = Vec::new();
        write_integers(&mut written, &values);
        assert_eq!(written.as_slice(), &bytes[..4]);
        assert_eq!(rest, &bytes[4..]);
        assert_eq!(read_integers(&mut rest, 1), Err(crate::timeseries::column_values::Misread::Number(varint::Issue::NonMinimal)));
        assert_eq!(rest, &bytes[4..]);
    }

    #[test]
    fn what_is_written_behind_other_bytes_reads_back() {
        let values = [0, i64::MAX, i64::MIN, -1, 5];
        let mut out = vec![9];
        write_integers(&mut out, &values);
        let mut rest = &out[1..];
        assert_eq!((read_integers(&mut rest, values.len()).ok(), rest), (Some(values.to_vec()), &[][..]));

        let cells = pack(&[&b"abc"[..], b"", b"de"]).unwrap();
        let mut out = vec![9];
        write_cells(&mut out, cells.offsets(), cells.data());
        assert_eq!(out, [9, 3, 0, 2, b'a', b'b', b'c', b'd', b'e']);
        assert_eq!(read_cells(&out[1..], 3).ok(), Some(cells));

        for len in [0, 1, 64, 65] {
            let items: Vec<bool> = (0..len).map(|at| at % 3 == 0).collect();
            let bits = pack_bits(&items);
            assert!((0..len).all(|at| bits.holds(at) == items[at]));
            assert_eq!(read_bits(&word_bytes(bits.words()), len), Some(bits));
        }
        assert_eq!(word_bytes(&[1, u64::MAX - 1]), [1, 0, 0, 0, 0, 0, 0, 0, 254, 255, 255, 255, 255, 255, 255, 255]);
    }
}
