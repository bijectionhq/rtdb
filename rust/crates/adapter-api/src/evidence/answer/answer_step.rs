//! What the statement over an answer is made of, and which array can be one.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The kinds of answer a pool signer states.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Kind {
    Erasure,
    PoolWatch,
}

/// The first part of the scope digest is fixed by the kind of answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    kind is Erasure ==> out@ == "erasure-certificate/v1"@,
    kind is PoolWatch ==> out@ == "pool-watch"@,
))]
pub(super) fn domain(kind: Kind) -> &'static str {
    match kind {
        Kind::Erasure => "erasure-certificate/v1",
        Kind::PoolWatch => "pool-watch",
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The digests that a claim names: its scope, what was asked, and the whole answer.
pub(crate) open spec fn digests() -> int { 3 }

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
