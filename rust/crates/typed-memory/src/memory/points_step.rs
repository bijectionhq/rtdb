//! Which bucket of the point index a hash falls in, and which bucket a new one takes its keys from.
//!
//! `verification/verus/w27_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::memory_step::point_bucket;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a key of a bucket goes when the bucket splits.
#[derive(Clone, Copy)]
pub(crate) enum Side {
    Stays,
    Moves,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The low bits of a hash that tell `width` slots apart.
pub open spec fn low_bits(hash: usize, width: usize) -> usize {
    hash & ((width - 1) as usize)
}

/// The bucket of a slot. One that is not open yet belongs to its partner in the low half.
pub open spec fn home(slot: int, count: int, half: int) -> int {
    if slot < count { slot } else { slot - half }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width > 0,
    ensures out == low_bits(hash, width), out < width,
))]
pub(crate) fn slot_of(hash: usize, width: usize) -> usize {
    let mask = width - 1;
    #[cfg(verus_keep_ghost)]
    proof! { assert(hash & mask <= mask) by (bit_vector); }
    hash & mask
}

/// The bucket of a hash among `count` buckets, where `width` is the power of two that `count` rounds up to.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width > 0, width / 2 <= count,
    ensures
        out == home(low_bits(hash, width) as int, count as int, width as int / 2),
        count > 0 && (width == 1 || width % 2 == 0) ==> out < count,
))]
pub(crate) fn bucket_of(hash: usize, count: usize, width: usize) -> usize {
    let slot = slot_of(hash, width);
    point_bucket(slot, count, width / 2)
}

/// The bucket that holds the keys of slot `next` until it opens. `width` is the width once it is open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 2 <= width, width / 2 <= next,
    ensures out + width as int / 2 == next, out < next,
))]
pub(crate) fn split_from(next: usize, width: usize) -> usize {
    point_bucket(next, next, width / 2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Moves <==> bucket == next))]
pub(crate) fn side_of(bucket: usize, next: usize) -> Side {
    if bucket == next { Side::Moves } else { Side::Stays }
}
