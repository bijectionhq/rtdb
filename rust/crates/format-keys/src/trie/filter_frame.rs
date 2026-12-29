//! The stored form of a page's IID filter: read from bytes that are not trusted yet, and written.
//!
//! The bit count stands in four bytes and each word behind it in eight, all little-endian. There are exactly the words that
//! the bits need, and no bit is set past the last one. So a filter has one stored form, and bytes that are refused are the
//! form of none. `verification/verus/packed_bits` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::packed_bits::{PackedBits, words_for};
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::field::{bytes32, each_has, joined, number32, taken};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::word_bits::one_form;
#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

/// The most bits of a filter.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_BITS: u32 = 0x100_0000;

/// The fewest bits of a new filter.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LEAST_BITS: u32 = 64;

/// How many bits a new filter for `entries` IIDs has: ten for each, for about one false answer in a hundred. A stored filter
/// of that size is read back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        LEAST_BITS <= out <= MAX_BITS,
        out < MAX_BITS ==> out >= 10 * entries,
        out > LEAST_BITS ==> out <= 10 * entries,
))]
pub fn bits_for(entries: usize) -> u32 {
    if entries > (MAX_BITS / 10) as usize { return MAX_BITS; }
    let bits = 10 * entries as u32;
    if bits < LEAST_BITS { LEAST_BITS } else { bits }
}

/// Why bytes are no filter.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Misread {
    /// The bit count is not whole.
    Count,
    /// No filter has so many bits.
    Size,
    /// The bytes are not the words that the bits need.
    Length,
    /// A bit is set past the last one.
    Spare,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `words` are those of a filter of `bits` bits.
pub open spec fn proper(bits: u32, words: Seq<u64>) -> bool {
    1 <= bits <= MAX_BITS && one_form(words, bits as int)
}

/// Each word in eight bytes.
pub open spec fn entries(words: Seq<u64>) -> Seq<Seq<u8>> {
    Seq::new(words.len(), |i: int| spec_u64_to_le_bytes(words[i]))
}

pub open spec fn laid_out(words: Seq<u64>) -> Seq<u8> { joined(entries(words)) }

proof fn laid_out_length(words: Seq<u64>)
    ensures each_has(entries(words), 8), laid_out(words).len() == 8 * words.len(),
{
    lemma_auto_spec_u64_to_from_le_bytes();
    field::joined_length(entries(words), 8);
}

pub open spec fn stored(bits: u32, words: Seq<u64>) -> Seq<u8> { bytes32(bits) + laid_out(words) }

pub proof fn stored_parts(bits: u32, words: Seq<u64>)
    ensures
        taken(stored(bits, words), 4) == Some((bytes32(bits), laid_out(words))),
        number32(bytes32(bits)) == bits,
        laid_out(words).len() == 8 * words.len(),
{
    field::numbers_have_one_form();
    laid_out_length(words);
    assert(bytes32(bits).len() == 4);
    field::a_part_is_taken(bytes32(bits), laid_out(words));
}

/// Words are known by their bytes.
pub proof fn same_words(a: Seq<u64>, b: Seq<u64>)
    requires laid_out(a) == laid_out(b),
    ensures a == b,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    laid_out_length(a);
    laid_out_length(b);
    field::same_entries(entries(a), entries(b), 8);
    assert forall|k: int| 0 <= k < a.len() implies a[k] == b[k] by {
        assert(entries(a)[k] == spec_u64_to_le_bytes(a[k]) && entries(b)[k] == spec_u64_to_le_bytes(b[k]));
        assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a[k])) == a[k]);
        assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b[k])) == b[k]);
    }
    assert(a =~= b);
}

/// The next word stands behind those before it.
proof fn one_more_word(words: Seq<u64>, next: u64)
    ensures laid_out(words.push(next)) == laid_out(words) + spec_u64_to_le_bytes(next),
{
    field::one_more_entry(entries(words), spec_u64_to_le_bytes(next));
    assert(entries(words.push(next)) =~= entries(words).push(spec_u64_to_le_bytes(next)));
}

}

/// The filter that `input` is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out matches Err(Misread::Count)) <==> input@.len() < 4,
    out matches Ok(marks) ==> marks.well() && proper(marks.size() as u32, marks.packed()) && 0 <= marks.size() <= MAX_BITS
        && input@ == stored(marks.size() as u32, marks.packed()),
    out is Err ==> forall|bits: u32, words: Seq<u64>| proper(bits, words) ==> input@ != #[trigger] stored(bits, words),
))]
pub fn read_filter(input: &[u8]) -> Result<PackedBits, Misread> {
    let mut rest: &[u8] = input;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|bits: u32, words: Seq<u64>| input@ == #[trigger] stored(bits, words) implies
            taken(input@, 4) == Some((bytes32(bits), laid_out(words))) && number32(bytes32(bits)) == bits
                && laid_out(words).len() == 8 * words.len() by {
            stored_parts(bits, words);
        }
        field::a_take_splits(input@, 4);
        field::numbers_have_one_form();
    }
    let bits = match field::u32_le(&mut rest) {
        Some(bits) => bits,
        None => return Err(Misread::Count),
    };
    if bits == 0 || bits > MAX_BITS { return Err(Misread::Size); }
    let count = words_for(bits as usize);
    if rest.len() != 8 * count { return Err(Misread::Length); }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost body = rest@; }
    let mut words: Vec<u64> = Vec::with_capacity(count);
    #[cfg(verus_keep_ghost)]
    proof! { assert(laid_out(words@) + rest@ =~= body); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            words@.len() <= count,
            rest@.len() == 8 * (count - words@.len()),
            laid_out(words@) + rest@ == body,
        decreases count - words@.len(),
    ))]
    while words.len() < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = words@;
            let ghost ahead = rest@;
        }
        let word = match field::u64_le(&mut rest) {
            Some(word) => word,
            None => return Err(Misread::Length),
        };
        words.push(word);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_auto_spec_u64_to_from_le_bytes();
            field::a_take_splits(ahead, 8);
            assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(ahead.take(8))) == ahead.take(8));
            one_more_word(before, word);
            assert(laid_out(words@) + rest@ =~= laid_out(before) + ahead);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(laid_out(words@) + rest@ =~= laid_out(words@));
        assert forall|other: Seq<u64>| #[trigger] laid_out(other) == body implies other == words@ by {
            same_words(other, words@);
        }
    }
    match PackedBits::exact(words, bits as usize) {
        Some(marks) => Ok(marks),
        None => Err(Misread::Spare),
    }
}

/// The count both the public size and the stored header report.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires marks.size() <= MAX_BITS,
    ensures out == marks.size(),
))]
pub fn stated_bits(marks: &PackedBits) -> u32 { marks.len() as u32 }

/// The stored form of `marks`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires marks.well(), marks.size() <= MAX_BITS,
    ensures out@ == stored(marks.size() as u32, marks.packed()),
))]
pub fn write_filter(marks: &PackedBits) -> Vec<u8> {
    let words = marks.words();
    #[cfg(verus_keep_ghost)]
    proof! { marks.its_words_are_the_one_form(); }
    let mut out = Vec::with_capacity(4 + 8 * words.len());
    field::put_u32(&mut out, stated_bits(marks));
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= stored(marks.size() as u32, words@.take(0))); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= words@.len(), out@ == stored(marks.size() as u32, words@.take(at as int)),
        decreases words@.len() - at,
    ))]
    while at < words.len() {
        field::put_u64(&mut out, words[at]);
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = words@.take(at as int);
            one_more_word(before, words@[at as int]);
            assert(words@.take(at + 1) =~= before.push(words@[at as int]));
            assert(out@ =~= stored(marks.size() as u32, words@.take(at + 1)));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(words@.take(at as int) =~= words@); }
    out
}

#[cfg(test)]
mod tests {
    use super::{Misread, read_filter};

    #[test]
    fn only_a_truncated_header_is_missing_its_count() {
        let frame = [1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0];
        for end in 0..=frame.len() {
            let result = read_filter(&frame[..end]);
            let expected = match end {
                0..=3 => Misread::Count,
                4..=11 => Misread::Length,
                _ => Misread::Spare,
            };
            assert_eq!(result.as_ref().err().copied(), Some(expected));
        }
        assert_eq!(read_filter(&[0; 4]).err(), Some(Misread::Size));
    }
}
