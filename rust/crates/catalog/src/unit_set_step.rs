//! Unit fingerprints, when to store their set, and the distances by which it is written and read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{bytes::spec_u64_from_le_bytes, prelude::*};

/// The first eight bytes of a unit digest, in little-endian order.
#[allow(clippy::indexing_slicing, reason = "The digest has exactly 32 bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == spec_u64_from_le_bytes(digest@.take(8)),
))]
pub fn fingerprint(digest: &[u8; 32]) -> u64 {
    let word = [digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7]];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(word@ =~= digest@.take(8));
    }
    u64::from_le_bytes(word)
}

/// The empty Bloom filter alone identifies the empty set.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count != 0))]
pub(super) fn needs_sidecar(count: usize) -> bool {
    count > 0
}

#[cfg(verus_keep_ghost)]
verus! {

/// The least fingerprint that may follow `previous` in an ascending set without duplicates.
pub open spec fn least_after(previous: Option<u64>) -> int {
    match previous { Some(at) => at + 1, None => 0 }
}

/// The magic, a short count and two bytes for each distance.
pub open spec fn expected(count: int) -> int { 6 + count * 2 }

}

/// The bytes to set aside for a set of `count` fingerprints. It is a guess: the encoding grows past it where it must.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if expected(count as int) <= usize::MAX { expected(count as int) } else { usize::MAX as int },
))]
pub(super) fn expected_bytes(count: usize) -> usize {
    if count <= (usize::MAX - 6) / 2 { 6 + count * 2 } else { usize::MAX }
}

/// The least fingerprint that may follow `previous`, or none behind the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(least) ==> least == least_after(previous),
        out is None <==> previous == Some(u64::MAX),
))]
pub(super) fn least_following(previous: Option<u64>) -> Option<u64> {
    match previous {
        Some(at) => if at < u64::MAX { Some(at + 1) } else { None },
        None => Some(0),
    }
}

/// Whether `fingerprint` may stand behind `previous`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> least_after(previous) <= fingerprint,
))]
pub(super) fn ascends(previous: Option<u64>, fingerprint: u64) -> bool {
    match previous {
        Some(at) => at < fingerprint,
        None => true,
    }
}

/// The number that stands for `fingerprint` behind `previous`: how far it lies above the least one that may follow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires least_after(previous) <= fingerprint,
    ensures out == fingerprint - least_after(previous),
))]
pub(super) fn distance(previous: Option<u64>, fingerprint: u64) -> u64 {
    match previous {
        Some(at) => fingerprint - at - 1,
        None => fingerprint,
    }
}

/// The fingerprint that `distance` stands for behind `previous`, or none where no fingerprint is so high.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(fingerprint) ==> fingerprint == least_after(previous) + distance,
        out is None <==> least_after(previous) + distance > u64::MAX,
))]
pub(super) fn fingerprint_at(previous: Option<u64>, distance: u64) -> Option<u64> {
    match least_following(previous) {
        Some(least) => if distance <= u64::MAX - least { Some(least + distance) } else { None },
        None => None,
    }
}

/// Whether a set has as many fingerprints as the descriptor of its file commits to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held as int == committed as int))]
pub(super) fn is_committed(held: usize, committed: u64) -> bool {
    held as u64 == committed
}
