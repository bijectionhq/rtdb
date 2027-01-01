//! What a password hash costs, and which verified logins are remembered.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The memory of a hash whose cost is `kib`.
pub open spec fn cost(kib: u32) -> int { kib * 1024 }

}

/// The memory in KiB and the passes of a new hash. Only a simulation takes the small ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        simulated ==> out == (64u32, 1u32),
        !simulated ==> out == (65536u32, 3u32),
))]
pub(super) fn work_factor(simulated: bool) -> (u32, u32) {
    if simulated { (64, 1) } else { (65536, 3) }
}

/// Invalid parameters fail before hashing and need no working memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        parsed matches Some(kib) ==> out == kib,
        parsed is None ==> out == 0,
))]
pub(super) fn verification_kib(parsed: Option<u32>) -> u32 {
    match parsed {
        Some(kib) => kib,
        None => 0,
    }
}

/// The bytes of a memory cost, or none where they pass what memory can address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == cost(kib),
        out is None <==> cost(kib) > usize::MAX,
))]
pub(super) fn memory_bytes(kib: u32) -> Option<usize> {
    if kib as usize <= usize::MAX / 1024 { Some(kib as usize * 1024) } else { None }
}

/// The greater of two costs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= held && out >= next,
        out == held || out == next,
))]
pub(super) fn costlier(held: usize, next: usize) -> usize {
    if next > held { next } else { held }
}

/// The memory for `turns` verifications of the costliest hash at a time, or none where it passes what memory can address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == costliest * turns,
        out is None <==> costliest * turns > usize::MAX,
))]
pub(super) fn room_for(costliest: usize, turns: usize) -> Option<usize> {
    costliest.checked_mul(turns)
}

/// How many verifications run at a time: one for each core, and one where nobody can count the cores.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        cores matches Some(count) ==> out == count,
        cores is None ==> out == 1,
))]
pub(super) fn turns_of(cores: Option<usize>) -> usize {
    match cores {
        Some(count) => count,
        None => 1,
    }
}

/// Whether a hash library accepted the password. It is none where the stored hash could not be read, and nobody logs in with one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> verdict == Some(true),
))]
pub(super) fn accepts(verdict: Option<bool>) -> bool {
    match verdict {
        Some(accepted) => accepted,
        None => false,
    }
}

/// Whether a cache remembers nothing: it has no room, or no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out <==> capacity > 0 && !timeless,
))]
pub(super) fn forgets_all(capacity: usize, timeless: bool) -> bool {
    capacity == 0 || timeless
}

/// How many entries a new cache has room for at once: its capacity, and never more than `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= capacity && out <= most,
        out == capacity || out == most,
))]
pub(super) fn first_room(capacity: usize, most: usize) -> usize {
    if capacity <= most { capacity } else { most }
}

/// The place of the last entry that matched, after the one at `place` was compared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        same ==> out == Some(place),
        !same ==> out == held,
))]
pub(super) fn last_match(held: Option<usize>, place: usize, same: bool) -> Option<usize> {
    if same { Some(place) } else { held }
}

/// Only a positive verification may supply a digest to the cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> verified,
        verified ==> out == Some(digest),
))]
pub(super) fn verified_digest<T>(verified: bool, digest: T) -> Option<T> {
    if verified { Some(digest) } else { None }
}

/// A missing entry and one at its exact lifetime are both spent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out <==> (age_nanos matches Some(age) && age < ttl_nanos),
))]
pub(super) fn is_spent(age_nanos: Option<u128>, ttl_nanos: u128) -> bool {
    match age_nanos {
        Some(age) => age >= ttl_nanos,
        None => true,
    }
}

/// How many of the oldest entries go so that one more fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= held,
        held < capacity ==> out == 0,
        held >= capacity && capacity > 0 ==> held - out + 1 == capacity,
        capacity == 0 ==> out == held,
))]
pub(super) fn evictions(held: usize, capacity: usize) -> usize {
    if held < capacity {
        0
    } else if capacity > 0 {
        held - capacity + 1
    } else {
        held
    }
}

/// The byte that keeps equal text of two kinds of hash apart in a digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if argon { 1u8 } else { 2u8 },
))]
pub(super) fn kind_byte(argon: bool) -> u8 {
    if argon { 1 } else { 2 }
}
