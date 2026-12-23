//! The bits of 64-bit words, for the proofs over packed words and over streams of bits.
//!
//! Bit `at` counts from the lowest ([`one`]). Each lemma is one `bit_vector` query about one word, so a proof over a page
//! of words calls it at the word and the place it needs. The only quantified statement is the premise of [`same_value`],
//! triggered on the bits of its first word. The module holds nothing outside a proof.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::bits::{axiom_u64_trailing_zeros, u64_trailing_zeros}};

#[cfg(verus_keep_ghost)]
verus! {

/// Bit `at` of `word`, counted from the lowest.
pub open spec fn one(word: u64, at: int) -> bool { (word >> (at as u64)) & 1u64 == 1u64 }

/// Bit `at` of packed words, lowest bit first.
pub open spec fn bit(words: Seq<u64>, at: int) -> bool { one(words[at / 64], at % 64) }

/// How many words hold `len` bits.
pub open spec fn needed(len: int) -> int { (len + 63) / 64 }

/// `words` are the one form of `len` bits: as many as the bits need, and clear past the last bit.
pub open spec fn one_form(words: Seq<u64>, len: int) -> bool {
    &&& words.len() == needed(len)
    &&& forall|at: int| len <= at < 64 * words.len() ==> !#[trigger] bit(words, at)
}

/// `value` has no bit past its low `count`.
pub open spec fn narrow(value: u64, count: int) -> bool { count >= 64 || value >> (count as u64) == 0 }

pub proof fn no_bit_of_zero(at: u64)
    requires at < 64,
    ensures !one(0, at as int),
{
    assert((0u64 >> at) & 1u64 != 1u64) by (bit_vector);
}

/// A word with bit `i` set has that bit and those it had.
pub proof fn marked(word: u64, i: u64, j: u64)
    requires i < 64, j < 64,
    ensures ((word | (1u64 << i)) >> j) & 1u64 == 1u64 <==> (i == j || (word >> j) & 1u64 == 1u64),
{
    assert(((word | (1u64 << i)) >> j) & 1u64 == 1u64 <==> (i == j || (word >> j) & 1u64 == 1u64)) by (bit_vector)
        requires i < 64u64, j < 64u64;
}

/// A word cut to its low `kept` bits has those of its bits and no other.
pub proof fn kept_below(word: u64, kept: u64, dropped: u64, j: u64)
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

/// A value is known by its bits.
pub proof fn same_value(a: u64, b: u64, count: int)
    requires
        0 <= count <= 64, narrow(a, count), narrow(b, count),
        forall|k: int| 0 <= k < count ==> #[trigger] one(a, k) == one(b, k),
    ensures a == b,
{
    let differ = a ^ b;
    if differ != 0 {
        axiom_u64_trailing_zeros(differ);
        let at = u64_trailing_zeros(differ) as u64;
        assert((a >> at) & 1u64 == 1u64 <==> (b >> at) & 1u64 != 1u64) by (bit_vector)
            requires differ == a ^ b, (differ >> at) & 1u64 == 1u64;
        if at < count {
            assert(one(a, at as int) == one(b, at as int));
        } else {
            let count = count as u64;
            assert((a >> at) & 1u64 != 1u64 && (b >> at) & 1u64 != 1u64) by (bit_vector)
                requires a >> count == 0, b >> count == 0, count <= at, at < 64;
        }
    }
    assert(a == b) by (bit_vector) requires a ^ b == 0;
}

}
