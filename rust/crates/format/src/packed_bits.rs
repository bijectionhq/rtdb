//! A fixed number of bits packed into 64-bit words, lowest bit first.
//!
//! The words are private. There are exactly as many as the bits need, and every bit past the last one is clear, so two
//! equal sets have equal words and equal bytes. A place past the end holds nothing and cannot be marked.
//! `verification/verus/packed_bits` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::bits::{axiom_u64_trailing_zeros, u64_trailing_zeros}};

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub struct PackedBits {
    len: usize,
    words: Vec<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn bit(words: Seq<u64>, at: int) -> bool {
    (words[at / 64] >> ((at % 64) as u64)) & 1u64 == 1u64
}

/// How many words hold `len` bits.
pub open spec fn needed(len: int) -> int { (len + 63) / 64 }

/// `words` are the one form of `len` bits: as many as the bits need, and clear past the last bit.
pub open spec fn one_form(words: Seq<u64>, len: int) -> bool {
    &&& words.len() == needed(len)
    &&& forall|at: int| len <= at < 64 * words.len() ==> !#[trigger] bit(words, at)
}

impl PackedBits {
    pub closed spec fn size(self) -> int { self.len as int }

    pub closed spec fn packed(self) -> Seq<u64> { self.words@ }

    pub closed spec fn bits(self) -> Seq<bool> { Seq::new(self.len as nat, |at: int| bit(self.words@, at)) }

    pub closed spec fn well(self) -> bool { one_form(self.words@, self.len as int) }

    pub proof fn its_words_are_the_one_form(self)
        requires self.well(),
        ensures one_form(self.packed(), self.size()),
    {}
}

proof fn marked_word(word: u64, i: u64, j: u64)
    requires i < 64, j < 64,
    ensures ((word | (1u64 << i)) >> j) & 1u64 == 1u64 <==> (i == j || (word >> j) & 1u64 == 1u64),
{
    assert(((word | (1u64 << i)) >> j) & 1u64 == 1u64 <==> (i == j || (word >> j) & 1u64 == 1u64)) by (bit_vector)
        requires i < 64u64, j < 64u64;
}

proof fn masked_word(word: u64, kept: u64, dropped: u64, j: u64)
    requires 0 < kept < 64, kept + dropped == 64, j < 64,
    ensures
        ((word & (0xffff_ffff_ffff_ffffu64 >> dropped)) >> j) & 1u64 == 1u64
            <==> (j < kept && (word >> j) & 1u64 == 1u64),
{
    assert(add(kept, dropped) == 64u64);
    assert(((word & (0xffff_ffff_ffff_ffffu64 >> dropped)) >> j) & 1u64 == 1u64
        <==> (j < kept && (word >> j) & 1u64 == 1u64)) by (bit_vector)
        requires 0u64 < kept, kept < 64u64, dropped < 64u64, add(kept, dropped) == 64u64, j < 64u64;
}

proof fn empty_tail(word: u64, kept: u64, j: u64)
    requires word >> kept == 0, kept <= j < 64,
    ensures (word >> j) & 1u64 != 1u64,
{
    assert((word >> j) & 1u64 != 1u64) by (bit_vector)
        requires word >> kept == 0u64, kept <= j, j < 64u64;
}

/// A word with something past its first `kept` bits has a bit there.
proof fn bit_of_the_tail(word: u64, kept: u64) -> (j: u64)
    requires kept < 64, word >> kept != 0,
    ensures kept <= j < 64, (word >> j) & 1u64 == 1u64,
{
    let tail = word >> kept;
    axiom_u64_trailing_zeros(tail);
    let at = u64_trailing_zeros(tail) as u64;
    let j = add(kept, at);
    assert(kept <= j && j < 64 && (word >> j) & 1u64 == 1u64) by (bit_vector)
        requires tail == word >> kept, (tail >> at) & 1u64 == 1u64, kept < 64, at < 64, j == add(kept, at);
    j
}

}

/// The bits of a bitmap's last byte that belong to `len` packed bits. All of them where the bits fill it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|k: u8| k < 8 ==> (#[trigger] (out >> k) & 1u8 == 1u8 <==> (len % 8 == 0 || k < len % 8)),
))]
pub fn last_byte_mask(len: usize) -> u8 {
    let kept = (len % 8) as u8;
    if kept == 0 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(forall|k: u8| k < 8 ==> #[trigger] (0xffu8 >> k) & 1u8 == 1u8) by (bit_vector); }
        return 0xff;
    }
    let dropped = 8 - kept;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(add(kept, dropped) == 8u8);
        assert(forall|k: u8| k < 8 ==> (#[trigger] ((0xffu8 >> dropped) >> k) & 1u8 == 1u8 <==> k < kept)) by (bit_vector)
            requires 0u8 < kept, kept < 8u8, add(kept, dropped) == 8u8;
    }
    0xffu8 >> dropped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == needed(len as int)))]
pub(crate) fn words_for(len: usize) -> usize {
    if len % 64 == 0 { len / 64 } else { len / 64 + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PackedBits {
    /// `len` clear bits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.well(), out.size() == len, forall|at: int| 0 <= at < len ==> !#[trigger] out.bits()[at],
    ))]
    pub fn new(len: usize) -> PackedBits {
        let count = words_for(len);
        let mut words: Vec<u64> = Vec::with_capacity(count);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant words.len() <= count, forall|k: int| 0 <= k < words.len() ==> #[trigger] words@[k] == 0,
            decreases count - words.len(),
        ))]
        while words.len() < count { words.push(0); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < 64 * words@.len() implies !#[trigger] bit(words@, at) by {
                assert(words@[at / 64] == 0);
                let j = (at % 64) as u64;
                assert((0u64 >> j) & 1u64 != 1u64) by (bit_vector);
            }
        }
        PackedBits { len, words }
    }

    /// The first `len` bits of `words`. Bits past them are dropped. `None` where the number of words is not what `len`
    /// bits need.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> words@.len() != needed(len as int),
        out matches Some(kept) ==> kept.well() && kept.size() == len
            && forall|at: int| 0 <= at < len ==> #[trigger] kept.bits()[at] == bit(words@, at),
    ))]
    pub fn masked(words: Vec<u64>, len: usize) -> Option<PackedBits> {
        if words.len() != words_for(len) { return None; }
        let mut kept = words;
        let spare = (len % 64) as u64;
        if spare != 0 {
            let last = kept.len() - 1;
            let word = kept[last];
            kept[last] = word & (u64::MAX >> (64 - spare));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < 64 * kept@.len() implies
                #[trigger] bit(kept@, at) == (at < len && bit(words@, at)) by {
                if spare != 0 && at / 64 == words@.len() - 1 {
                    masked_word(words@[at / 64], spare, (64 - spare) as u64, (at % 64) as u64);
                }
            }
        }
        Some(PackedBits { len, words: kept })
    }

    /// The bits of `words`, or `None` where they are not the one form of `len` bits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> one_form(words@, len as int),
        out matches Some(read) ==> read.well() && read.size() == len && read.packed() == words@,
    ))]
    pub fn exact(words: Vec<u64>, len: usize) -> Option<PackedBits> {
        if words.len() != words_for(len) { return None; }
        let spare = (len % 64) as u64;
        if spare != 0 && words[words.len() - 1] >> spare != 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                let last = words@.len() - 1;
                let j = bit_of_the_tail(words@[last], spare);
                let at = 64 * last + j;
                assert(at / 64 == last && at % 64 == j);
                assert(len <= at && bit(words@, at));
            }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| len <= at < 64 * words@.len() implies !#[trigger] bit(words@, at) by {
                assert(spare != 0 && at / 64 == words@.len() - 1);
                empty_tail(words@[at / 64], spare, (at % 64) as u64);
            }
        }
        Some(PackedBits { len, words })
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.size()))]
    pub fn len(&self) -> usize { self.len }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.size() == 0)))]
    pub fn is_empty(&self) -> bool { self.len == 0 }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.packed()))]
    pub fn words(&self) -> &[u64] { self.words.as_slice() }

    /// Marks one bit and leaves every other as it was.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(),
        ensures
            final(self).well(),
            final(self).size() == old(self).size(),
            forall|other: int| 0 <= other < old(self).size() ==>
                #[trigger] final(self).bits()[other] == (other == at || old(self).bits()[other]),
    ))]
    pub fn mark(&mut self, at: usize) {
        if at >= self.len { return; }
        let word = self.words[at / 64];
        self.words[at / 64] = word | (1u64 << ((at % 64) as u64));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: int| 0 <= other < 64 * self.words@.len() implies
                #[trigger] bit(self.words@, other) == (other == at || bit(old(self).words@, other)) by {
                if other / 64 == at as int / 64 {
                    marked_word(word, (at % 64) as u64, (other % 64) as u64);
                }
            }
        }
    }

    /// Whether the bit is marked. `false` past the end.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == (at < self.size() && self.bits()[at as int]),
    ))]
    pub fn holds(&self, at: usize) -> bool {
        at < self.len && (self.words[at / 64] >> ((at % 64) as u64)) & 1 == 1
    }

    /// Whether every bit is marked.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out <==> forall|at: int| 0 <= at < self.size() ==> #[trigger] self.bits()[at],
    ))]
    pub fn all(&self) -> bool {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant self.well(), at <= self.len, forall|i: int| 0 <= i < at ==> #[trigger] self.bits()[i],
            decreases self.len - at,
        ))]
        while at < self.len {
            if !self.holds(at) { return false; }
            at += 1;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::PackedBits;

    #[test]
    fn the_last_byte_keeps_only_its_own_bits() {
        assert_eq!([0, 1, 7, 8, 11].map(super::last_byte_mask), [0xff, 0b1, 0b111_1111, 0xff, 0b111]);
    }

    #[test]
    fn marks_are_kept_apart_across_words() {
        for len in [0, 1, 63, 64, 65, 200] {
            let mut bits = PackedBits::new(len);
            for at in (0..len).step_by(3) { bits.mark(at); }
            bits.mark(len);
            assert!((0..len + 70).all(|at| bits.holds(at) == (at < len && at % 3 == 0)));
            assert_eq!(PackedBits::exact(bits.words().to_vec(), len), Some(bits.clone()));
            for at in 0..len { bits.mark(at); }
            assert!(bits.all());
        }
    }

    #[test]
    fn a_bit_past_the_end_is_dropped_or_refused() {
        let kept = PackedBits::masked(vec![u64::MAX, u64::MAX], 65).unwrap();
        assert_eq!(kept.words(), &[u64::MAX, 1]);
        assert_eq!(PackedBits::exact(vec![u64::MAX, u64::MAX], 65), None);
        assert_eq!(PackedBits::exact(vec![u64::MAX, 1], 65), Some(kept));
        for words in [vec![], vec![0], vec![0; 3]] {
            assert_eq!(PackedBits::masked(words.clone(), 65), None);
            assert_eq!(PackedBits::exact(words, 65), None);
        }
    }
}
