//! Facts about sequences, for the proofs that need them in more than one crate. The module holds nothing outside a proof.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// How many of the first `count` items are `item`.
#[verifier::opaque]
pub open spec fn rank<T>(items: Seq<T>, item: T, count: int) -> nat
    decreases count,
{
    if count <= 0 { 0 } else { rank(items, item, count - 1) + if items[count - 1] == item { 1nat } else { 0nat } }
}

/// One more item at the end changes no earlier rank.
pub proof fn rank_of_prefix<T>(items: Seq<T>, next: T, item: T, count: int)
    requires 0 <= count <= items.len(),
    ensures rank(items.push(next), item, count) == rank(items, item, count),
    decreases count,
{
    reveal(rank);
    if count > 0 { rank_of_prefix(items, next, item, count - 1); }
}

/// The array that holds `bytes`.
pub closed spec fn word<const N: usize>(bytes: Seq<u8>) -> [u8; N] {
    choose|w: [u8; N]| w@ == bytes
}

/// Only one array holds the bytes of an array.
pub proof fn exact_word<const N: usize>(bytes: Seq<u8>, value: [u8; N])
    requires value@ == bytes,
    ensures word::<N>(bytes) == value,
{
    assert(exists|w: [u8; N]| w@ == bytes);
    assert(word::<N>(bytes) =~= value);
}

}
