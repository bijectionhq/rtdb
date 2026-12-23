//! The stored form of a page's IID filter: read from bytes that are not trusted yet, and written.
//!
//! The bit count stands in four bytes and each word behind it in eight, all little-endian. There are exactly the words that
//! the bits need, and no bit is set past the last one. So a filter has one stored form, and bytes that are refused are the
//! form of none. `verification/verus/packed_bits` mounts this file.

#![allow(unexpected_cfgs)]

use crate::{field, packed_bits::{PackedBits, words_for}};
#[cfg(verus_keep_ghost)]
use crate::{field::{bytes32, number32, taken}, packed_bits::one_form};
#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

/// The most bits of a filter.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_BITS: u32 = 0x100_0000;

/// Why bytes are no filter.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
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
pub open spec fn laid_out(words: Seq<u64>) -> Seq<u8> {
    Seq::new(8 * words.len(), |at: int| spec_u64_to_le_bytes(words[at / 8])[at % 8])
}

pub open spec fn stored(bits: u32, words: Seq<u64>) -> Seq<u8> { bytes32(bits) + laid_out(words) }

pub proof fn stored_parts(bits: u32, words: Seq<u64>)
    ensures
        taken(stored(bits, words), 4) == Some((bytes32(bits), laid_out(words))),
        number32(bytes32(bits)) == bits,
        laid_out(words).len() == 8 * words.len(),
{
    field::numbers_have_one_form();
    assert(bytes32(bits).len() == 4);
    field::a_part_is_taken(bytes32(bits), laid_out(words));
}

/// Words are known by their bytes.
pub proof fn same_words(a: Seq<u64>, b: Seq<u64>)
    requires laid_out(a) == laid_out(b),
    ensures a == b,
{
    assert(laid_out(a).len() == 8 * a.len() && laid_out(b).len() == 8 * b.len());
    assert forall|k: int| 0 <= k < a.len() implies a[k] == b[k] by {
        lemma_auto_spec_u64_to_from_le_bytes();
        let (x, y) = (spec_u64_to_le_bytes(a[k]), spec_u64_to_le_bytes(b[k]));
        assert forall|i: int| 0 <= i < 8 implies x[i] == y[i] by {
            let at = 8 * k + i;
            assert(at / 8 == k && at % 8 == i);
            assert(laid_out(a)[at] == x[i] && laid_out(b)[at] == y[i]);
        }
        assert(x =~= y);
    }
    assert(a =~= b);
}

/// The next word stands behind those before it.
proof fn one_more_word(words: Seq<u64>, next: u64)
    ensures laid_out(words.push(next)) == laid_out(words) + spec_u64_to_le_bytes(next),
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let more = words.push(next);
    let both = laid_out(words) + spec_u64_to_le_bytes(next);
    assert(both.len() == laid_out(more).len());
    assert forall|at: int| 0 <= at < both.len() implies #[trigger] laid_out(more)[at] == both[at] by {
        if at < 8 * words.len() {
            assert(more[at / 8] == words[at / 8]);
        } else {
            assert(at / 8 == words.len() && at % 8 == at - 8 * words.len());
        }
    }
    assert(laid_out(more) =~= both);
}

}

/// The filter that `input` is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(marks) ==> marks.well() && proper(marks.size() as u32, marks.packed()) && marks.size() <= MAX_BITS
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
    field::put_u32(&mut out, marks.len() as u32);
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
