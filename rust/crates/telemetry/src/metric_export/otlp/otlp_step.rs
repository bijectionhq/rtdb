//! What one OTLP publication reserves, and how its points are counted.
//!
//! `verification/verus/w24_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The room for the request around its rows.
pub open spec fn based(resource: int) -> int { 4_096 + resource }

/// The room for a map entry, a metric, the growth of its points, both bucket arrays and their framing.
pub open spec fn with_row(held: int, name: int) -> int { held + 2_048 + name }

pub open spec fn with_tag(held: int, key: int, value: int) -> int { held + 256 + key + value }

pub open spec fn refused(count: u64, rejected: u64) -> u64 { if rejected < count { rejected } else { count } }

/// The observations of a timer in all of its buckets.
#[verifier::opaque]
pub open spec fn total(buckets: Seq<u64>) -> int
    decreases buckets.len(),
{
    if buckets.len() == 0 { 0 } else { total(buckets.drop_last()) + buckets.last() }
}

/// The first buckets never hold more than all of them.
proof fn first_buckets_hold_no_more(buckets: Seq<u64>, upto: int)
    requires 0 <= upto <= buckets.len(),
    ensures total(buckets.take(upto)) <= total(buckets),
    decreases buckets.len() - upto,
{
    if upto < buckets.len() {
        first_buckets_hold_no_more(buckets, upto + 1);
        assert(buckets.take(upto + 1).drop_last() =~= buckets.take(upto));
        assert(total(buckets.take(upto)) <= total(buckets.take(upto + 1))) by { reveal(total); }
    } else {
        assert(buckets.take(upto) =~= buckets);
    }
}

}

/// The bytes of a request without rows, unless a `usize` does not hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == based(resource as int),
    out is None ==> based(resource as int) > usize::MAX,
))]
pub(super) fn base_bytes(resource: usize) -> Option<usize> {
    if resource > usize::MAX - 4_096 { None } else { Some(4_096 + resource) }
}

/// The bytes with one more row, unless a `usize` does not hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == with_row(held as int, name as int),
    out is None ==> with_row(held as int, name as int) > usize::MAX,
))]
pub(super) fn row_bytes(held: usize, name: usize) -> Option<usize> {
    if held > usize::MAX - 2_048 {
        return None;
    }
    let framed = held + 2_048;
    if name > usize::MAX - framed { None } else { Some(framed + name) }
}

/// The bytes with one more tag, unless a `usize` does not hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == with_tag(held as int, key as int, value as int),
    out is None ==> with_tag(held as int, key as int, value as int) > usize::MAX,
))]
pub(super) fn tag_bytes(held: usize, key: usize, value: usize) -> Option<usize> {
    if held > usize::MAX - 256 {
        return None;
    }
    let framed = held + 256;
    if key > usize::MAX - framed {
        return None;
    }
    let keyed = framed + key;
    if value > usize::MAX - keyed { None } else { Some(keyed + value) }
}

/// The messages and their encoding stand beside each other, so each byte is reserved twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == bound * 2,
    out is None ==> bound * 2 > usize::MAX,
))]
pub(super) fn reserved_bytes(bound: usize) -> Option<usize> {
    if bound > usize::MAX / 2 { None } else { Some(bound * 2) }
}

/// A count that the wire or a meter gives with a sign. A negative one counts nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(count) ==> count == told,
    out is None <==> told < 0,
))]
pub(super) fn point_count(told: i64) -> Option<u64> {
    if told < 0 { None } else { Some(told as u64) }
}

/// The exported and the failed points of a batch of `count`. A destination cannot reject more than it was sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 + out.1 == count,
    out.1 == refused(count, rejected),
))]
pub(super) fn delivered(count: u64, rejected: u64) -> (u64, u64) {
    if rejected < count { (count - rejected, rejected) } else { (0, count) }
}

/// The points that a later failure still loses.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count <= remaining { remaining - count } else { 0 },
))]
pub(super) fn left_after(remaining: u64, count: u64) -> u64 {
    if count <= remaining { remaining - count } else { 0 }
}

/// Whether the buckets of a timer hold exactly its observations. The sum is never formed, so it cannot pass a `u64`.
#[allow(clippy::indexing_slicing, reason = "The loop stops at the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (total(buckets@) == count)))]
pub(super) fn buckets_hold(buckets: &[u64], count: u64) -> bool {
    let mut left = count;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(total(buckets@.take(0)) == 0) by { reveal(total); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= buckets.len(),
            left + total(buckets@.take(i as int)) == count,
        decreases buckets.len() - i,
    ))]
    while i < buckets.len() {
        let bucket = buckets[i];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(buckets@.take(i + 1).drop_last() =~= buckets@.take(i as int));
            assert(buckets@.take(i + 1).last() == bucket);
            assert(total(buckets@.take(i + 1)) == total(buckets@.take(i as int)) + bucket) by { reveal(total); }
            first_buckets_hold_no_more(buckets@, i + 1);
        }
        if bucket > left {
            return false;
        }
        left -= bucket;
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(buckets@.take(i as int) =~= buckets@); }
    left == 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn buckets_that_pass_a_u64_hold_no_count() {
    assert!(buckets_hold(&[], 0) && !buckets_hold(&[], 1));
    assert!(buckets_hold(&[1, 0, 2], 3));
    assert!(!buckets_hold(&[1, 0, 2], 2) && !buckets_hold(&[1, 0, 2], 4));
    assert!(!buckets_hold(&[u64::MAX, 1], 0));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_rejection_never_counts_more_points_than_were_sent() {
    assert_eq!(delivered(5, 2), (3, 2));
    assert_eq!(delivered(5, 9), (0, 5));
    assert_eq!(point_count(-1), None);
    assert_eq!(reserved_bytes(usize::MAX), None);
}
