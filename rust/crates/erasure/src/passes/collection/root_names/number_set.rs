//! The numbers of the names that one catalog holds, as bits.
//!
//! A number that is lost here makes a stored object look like one that no root names, and the collector then deletes it.
//!
//! Verus area `named_numbers`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_value::word_bits::{bit, marked, no_bit_of_zero};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Bit `n` says whether the set holds `n`, 64 to a word from the lowest.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub(super) struct NumberSet { words: Vec<u64> }

#[cfg(verus_keep_ghost)]
verus! {

impl NumberSet {
    pub closed spec fn has(self, n: int) -> bool { 0 <= n < 64 * self.words@.len() && bit(self.words@, n) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
impl NumberSet {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|n: int| !#[trigger] out.has(n)))]
    pub(super) fn empty() -> Self { Self { words: Vec::new() } }

    /// Adds `number`, and changes nothing about any other.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|n: int| #[trigger] final(self).has(n) <==> (old(self).has(n) || n == number),
    ))]
    pub(super) fn add(&mut self, number: u32) {
        let word = (number / 64) as usize;
        let place = (number % 64) as u64;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant forall|n: int| #[trigger] self.has(n) <==> old(self).has(n),
            decreases word + 1 - self.words@.len(),
        ))]
        while self.words.len() <= word {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost words = self.words@; }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|n: int| 0 <= n < 64 * (words.len() + 1) implies
                    #[trigger] bit(words.push(0u64), n) == (n < 64 * words.len() && bit(words, n)) by {
                    if n >= 64 * words.len() { no_bit_of_zero((n % 64) as u64); }
                }
                assert forall|n: int| old(self).has(n) <==> (0 <= n < 64 * (words.len() + 1) && #[trigger] bit(words.push(0u64), n)) by {
                    assert(self.has(n) <==> old(self).has(n));
                }
            }
            self.words.push(0);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|n: int| #[trigger] self.has(n) <==> old(self).has(n) by {
                    assert(self.words@ == words.push(0u64));
                    if 0 <= n < 64 * (words.len() + 1) {
                        assert(bit(words.push(0u64), n) == bit(self.words@, n));
                    }
                }
            }
        }
        let marks = self.words[word] | (1u64 << place);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost words = self.words@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: int| 0 <= n < 64 * words.len() implies
                #[trigger] bit(words.update(word as int, marks), n) == (n == number || bit(words, n)) by {
                if n / 64 == word { marked(words[word as int], place, (n % 64) as u64); }
            }
            assert forall|n: int| (old(self).has(n) || n == number)
                <==> (0 <= n < 64 * words.len() && #[trigger] bit(words.update(word as int, marks), n)) by {
                assert(self.has(n) <==> old(self).has(n));
            }
        }
        self.words[word] = marks;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: int| #[trigger] self.has(n) <==> (old(self).has(n) || n == number) by {
                assert(self.words@ == words.update(word as int, marks));
                if 0 <= n < 64 * words.len() {
                    assert(bit(words.update(word as int, marks), n) == bit(self.words@, n));
                }
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has(number as int)))]
    pub(super) fn holds(&self, number: u32) -> bool {
        let word = (number / 64) as usize;
        word < self.words.len() && (self.words[word] >> ((number % 64) as u64)) & 1 == 1
    }

    /// How many words the set takes.
    pub(super) fn words(&self) -> usize { self.words.len() }
}
