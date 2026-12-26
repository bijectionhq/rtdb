//! Which analytical readers a pool lists, how they are ranked, and which of them takes a slice.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The reader among `count` that takes `slice`: they take turns.
pub(super) open spec fn turn(slice: int, count: int) -> int {
    slice % count
}

}

/// Why an endpoint is refused.
#[derive(Clone, Copy)]
pub(super) enum Refusal {
    /// It has no address.
    Address,
    /// Its load is no share between nothing and all.
    Load,
}

/// The first reason to refuse an endpoint, or `None` where it stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (addressed && loaded),
        out == Some(Refusal::Address) <==> !addressed,
))]
pub(super) fn endpoint_refusal(addressed: bool, loaded: bool) -> Option<Refusal> {
    if !addressed {
        Some(Refusal::Address)
    } else if !loaded {
        Some(Refusal::Load)
    } else {
        None
    }
}

/// Whether a member that is listed until `expires` is still there at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> expires <= now,
))]
pub(super) fn is_listed(expires: i64, now: i64) -> bool {
    expires > now
}

/// The id of a member: the one it states, or else that of its instance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stated is Some ==> out == stated,
        stated is None ==> out == instance,
))]
pub(super) fn member_id<T>(stated: Option<T>, instance: Option<T>) -> Option<T> {
    if stated.is_some() { stated } else { instance }
}

/// How many of `eligible` readers a plan for at most `most` endpoints takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= most, out <= eligible,
        out == most || out == eligible,
))]
pub(super) fn taken(most: u32, eligible: usize) -> usize {
    if eligible <= most as usize { eligible } else { most as usize }
}

/// The place among `count` readers of the one that takes `slice`. `None` where there is no reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(place) => place < count && place == turn(slice as int, count as int),
        None => count == 0,
    },
))]
pub(super) fn reader_of_slice(slice: u32, count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(slice as usize % count) }
}

/// The 53 high bits of a hash, counted from one, so that no reader ranks at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (raw >> 11u64) + 1, 1 <= out <= 0x20_0000_0000_0000,
))]
pub(super) fn rank_numerator(raw: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! { assert(raw >> 11u64 < 0x20_0000_0000_0000u64) by (bit_vector); }
    (raw >> 11u64) + 1
}

/// The number of the next snapshot. The last number there is stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        generation < u64::MAX ==> out == generation + 1,
        generation == u64::MAX ==> out == generation,
))]
pub(super) fn next_generation(generation: u64) -> u64 {
    if generation < u64::MAX { generation + 1 } else { generation }
}
