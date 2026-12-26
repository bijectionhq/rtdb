//! What the statement over an answer is made of, and which array can be one.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The digests that a claim names: its scope, what was asked, and the whole answer.
pub(crate) open spec fn digests() -> int { 3 }

pub(crate) open spec fn counters_mark(shown: bool) -> u8 { if shown { 1 } else { 0 } }

}

/// The items of the array that a claim is written as: the activation of its signer, and its digests.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 1 + digests()))]
pub(super) fn claim_items() -> u64 {
    4
}

/// Whether an array of `items` can be a claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> items == 1 + digests()))]
pub(super) fn is_claim(items: u64) -> bool {
    items == claim_items()
}

/// The word that a digest puts in front of a part of `length` bytes, so that no two lists of parts read alike.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == length as int))]
pub(super) fn part_word(length: usize) -> u64 {
    length as u64
}

/// The byte that says whether a page of the pool feed also shows the counters of its owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counters_mark(shown)))]
pub(super) fn counters_byte(shown: bool) -> u8 {
    if shown { 1 } else { 0 }
}
