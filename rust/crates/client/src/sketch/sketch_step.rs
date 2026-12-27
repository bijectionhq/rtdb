//! Which bucket counts a sample, and which one holds the sample of a rank.
//!
//! `verification/verus/w37_c10_steps` mounts and verifies this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The last bucket holds every sample behind it.
pub(super) open spec fn slot_of(index: int, buckets: int) -> int {
    if index < buckets { index } else { buckets - 1 }
}

pub(super) open spec fn raised_from(held: u32) -> u32 {
    if held < u32::MAX { (held + 1) as u32 } else { held }
}

/// The nearest rank that a sample has. Without samples it is one, which no bucket reaches.
pub(super) open spec fn rank_in(asked: u64, count: u64) -> u64 {
    if asked == 0 || count == 0 { 1 } else if asked > count { count } else { asked }
}

/// The samples up to the end of a bucket, or `None` where they reach the rank.
pub(super) open spec fn total(seen: int, bucket: int, rank: int) -> Option<int> {
    if seen + bucket >= rank { None } else { Some(seen + bucket) }
}

}

/// The bucket of a sample whose latency has the index `index`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires buckets > 0,
    ensures out == slot_of(index as int, buckets as int),
        out < buckets,
))]
pub(super) fn slot(index: usize, buckets: usize) -> usize {
    if index < buckets { index } else { buckets - 1 }
}

/// The count of a bucket after one more sample. A full one stays full.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == raised_from(held),
))]
pub(super) fn raised(held: u32) -> u32 {
    if held == u32::MAX { held } else { held + 1 }
}

/// The rank to look for, among `count` samples.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rank_in(asked, count),
))]
pub(super) fn rank_within(asked: u64, count: u64) -> u64 {
    if asked == 0 || count == 0 {
        1
    } else if asked > count {
        count
    } else {
        asked
    }
}

/// The samples up to the end of a bucket behind `seen` of them, or `None` where the bucket holds the sample of the rank.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> total(seen as int, bucket as int, rank as int) is None,
        out matches Some(now) ==> total(seen as int, bucket as int, rank as int) == Some(now as int),
))]
pub(super) fn passed(seen: u64, bucket: u32, rank: u64) -> Option<u64> {
    if seen >= rank || bucket as u64 >= rank - seen { None } else { Some(seen + bucket as u64) }
}

/// The exponent of a bucket, or `None` where it has none of 32 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if index <= 0x7fff_ffff { Some(index as i32) } else { None },
))]
pub(super) fn exponent(index: usize) -> Option<i32> {
    if index <= 0x7fff_ffff { Some(index as i32) } else { None }
}
