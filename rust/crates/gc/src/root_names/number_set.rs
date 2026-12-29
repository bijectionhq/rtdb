//! The numbers of the names that one catalog holds, as bits.
//!
//! A number that is lost here makes a stored object look like one that no root names, and the collector then deletes it.
//!
//! Verus area `named_numbers`.
#![allow(unexpected_cfgs)]

use rtdb_blob::Walked;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::word_bits::{bit, marked, no_bit_of_zero};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Bit `n` says whether the set holds `n`, 64 to a word from the lowest.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub struct NumberSet { words: Vec<u64> }

#[cfg(verus_keep_ghost)]
verus! {

impl NumberSet {
    pub closed spec fn word_count(self) -> nat { self.words@.len() }

    pub closed spec fn has(self, n: int) -> bool { 0 <= n < 64 * self.word_count() && bit(self.words@, n) }
}

}

/// An abandoned collection must be walked again. A retained one carries its gap into the cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> walk.names() is Some,
    out matches Some(kept) ==> walk.names() == Some(kept.names()) && kept.gap() == walk.gap(),
))]
pub fn cache_walk<T>(walk: Walked<Option<T>>) -> Option<Walked<T>> {
    match walk {
        Walked::Whole(Some(names)) => Some(Walked::Whole(names)),
        Walked::Gapped(Some(names), gap) => Some(Walked::Gapped(names, gap)),
        Walked::Whole(None) | Walked::Gapped(None, _) => None,
    }
}

/// The count of incoming names is an upper bound on the number of new assignments.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (held as int + incoming as int > names_limit as int || words >= words_limit),
))]
pub fn reset_required(held: usize, incoming: usize, words: usize, names_limit: usize, words_limit: usize) -> bool {
    held > names_limit || incoming > names_limit - held || words >= words_limit
}

/// Even a name that has never been numbered can be behind a missing page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.gap() == walk.gap(),
    out.names() == match number { Some(n) => walk.names().has(n as int), None => false },
))]
pub fn answer(walk: &Walked<NumberSet>, number: Option<u32>) -> Walked<bool> {
    let found = match number { Some(n) => walk.seen().holds(n), None => false };
    match walk {
        Walked::Whole(_) => Walked::Whole(found),
        Walked::Gapped(_, ()) => Walked::Gapped(found, ()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
impl NumberSet {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|n: int| !#[trigger] out.has(n)))]
    pub fn empty() -> Self { Self { words: Vec::new() } }

    /// Adds `number`, and changes nothing about any other.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|n: int| #[trigger] final(self).has(n) <==> (old(self).has(n) || n == number),
    ))]
    pub fn add(&mut self, number: u32) {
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
            assert(self.words@ =~= words.update(word as int, marks));
            assert forall|n: int| #[trigger] self.has(n) <==> (old(self).has(n) || n == number) by {
                assert(bit(words.update(word as int, marks), n) == bit(self.words@, n));
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has(number as int)))]
    pub fn holds(&self, number: u32) -> bool {
        let word = (number / 64) as usize;
        word < self.words.len() && (self.words[word] >> ((number % 64) as u64)) & 1 == 1
    }

    /// How many words the set takes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.word_count()))]
    pub fn words(&self) -> usize { self.words.len() }
}
