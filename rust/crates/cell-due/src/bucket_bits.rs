//! The due queue's bucket digits: the one rule that places a timer in a bucket.
//!
//! A bucket is a prefix of a timer's 64-bit hash, written one digit per bit, most significant first. A root has
//! [`ROOT_BITS`] digits and a bucket splits into two children until it has [`MAX_BUCKET_BITS`]. A timer starts at the
//! root its first digits name and descends by its next digit, so every bucket a route reaches is the hash's own
//! prefix of that length: routing is decided by the hash alone, and two timers meet in a bucket only when their hashes
//! share its digits. `verification/verus/due_bucket` mounts this file; there is no Lean rule (a bit-prefix contract).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The digits of every root bucket.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ROOT_BITS: usize = 4;
/// The most digits a bucket has; a bucket this deep never splits.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_BUCKET_BITS: usize = 32;

#[cfg(verus_keep_ghost)]
verus! {
    /// The first `digits` digits of `hash`, most significant first, read as a number.
    pub open spec fn prefix_of(hash: u64, digits: u64) -> u64 {
        if digits == 0 { 0 } else { hash >> ((64 - digits) as u64) }
    }
}

/// The index of the root bucket a timer of `hash` starts at: its first [`ROOT_BITS`] digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 16, out == prefix_of(hash, 4),
))]
pub fn root_digits(hash: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(hash >> 60u64 < 16u64) by (bit_vector);
    }
    hash >> 60
}

/// The digit a bucket of `depth` digits routes a timer of `hash` on: the hash's digit just past its first `depth`, so
/// the child's digits are the parent's with this one appended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires depth < 64,
    ensures
        out < 2,
        prefix_of(hash, (depth + 1) as u64) == ((prefix_of(hash, depth as u64) << 1u64) | out as u64),
))]
pub fn child_digit(hash: u64, depth: usize) -> usize {
    let shift = 63 - depth as u64;
    let digit = (hash >> shift) & 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(digit < 2) by (bit_vector) requires digit == (hash >> shift) & 1u64;
        if depth == 0 {
            assert((hash >> 63u64) == ((0u64 << 1u64) | ((hash >> 63u64) & 1u64))) by (bit_vector);
        } else {
            assert((hash >> shift) == (((hash >> (shift + 1) as u64) << 1u64) | ((hash >> shift) & 1u64)))
                by (bit_vector) requires shift < 63u64;
        }
    }
    digit as usize
}

/// Whether a bucket of `depth` digits has a parent: every bucket deeper than a root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (depth > ROOT_BITS)))]
pub fn has_parent(depth: usize) -> bool {
    depth > ROOT_BITS
}

/// Whether a bucket of `depth` digits may split into two children: every bucket short of the deepest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (depth < MAX_BUCKET_BITS)))]
pub fn has_children(depth: usize) -> bool {
    depth < MAX_BUCKET_BITS
}

/// Whether `depth` digits name a bucket at all: a root, the deepest bucket or any depth between.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ROOT_BITS <= depth && depth <= MAX_BUCKET_BITS)))]
pub fn is_bucket_depth(depth: usize) -> bool {
    ROOT_BITS <= depth && depth <= MAX_BUCKET_BITS
}

#[test]
fn a_child_appends_the_next_digit_of_the_hash() {
    let hash = 0b1011_0110u64 << 56;
    assert_eq!(root_digits(hash), 0b1011);
    assert_eq!([4, 5, 6, 7].map(|depth| child_digit(hash, depth)), [0, 1, 1, 0]);
    assert_eq!(child_digit(1, 63), 1);
    assert!(!has_parent(ROOT_BITS) && has_parent(ROOT_BITS + 1));
    assert!(has_children(MAX_BUCKET_BITS - 1) && !has_children(MAX_BUCKET_BITS));
    assert!(is_bucket_depth(ROOT_BITS) && is_bucket_depth(MAX_BUCKET_BITS) && !is_bucket_depth(ROOT_BITS - 1));
}
