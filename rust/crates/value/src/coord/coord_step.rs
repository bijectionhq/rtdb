//! The name of a producer's object space: sixteen zero bytes, then the allocation that made it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first half of every producer's name.
pub open spec fn unnamed() -> Seq<u8> { Seq::new(16, |_i: int| 0u8) }

pub open spec fn produced(allocation: Seq<u8>) -> Seq<u8> { unnamed() + allocation }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == unnamed(),
))]
pub(super) fn zero_half() -> [u8; 16] {
    let half = [0u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    #[cfg(verus_keep_ghost)]
    proof! { if half@ =~= unnamed() { assert(half@ == unnamed()); } }
    half
}

/// Two halves of a name, one behind the other.
#[allow(clippy::indexing_slicing, reason = "Each half has sixteen bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == first@ + second@,
))]
pub(super) fn joined(first: [u8; 16], second: [u8; 16]) -> [u8; 32] {
    let (a, b) = (first, second);
    let name = [
        a[0], a[1], a[2], a[3], a[4], a[5], a[6], a[7],
        a[8], a[9], a[10], a[11], a[12], a[13], a[14], a[15],
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { if name@ =~= first@ + second@ { assert(name@ == first@ + second@); } }
    name
}

/// The name of the space in which the producer with this allocation makes objects.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == produced(allocation@),
))]
pub(super) fn producer_name(allocation: [u8; 16]) -> [u8; 32] {
    joined(zero_half(), allocation)
}
