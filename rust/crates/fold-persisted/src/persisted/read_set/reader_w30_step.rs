//! How a read finds the ids of a small union of places in a live segment.
//!
//! `verification/verus/w30_c01_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An id takes a slot only where the read selects it and no slot holds it yet.
pub open spec fn nominated(selected: bool, held: bool) -> bool { selected && !held }

}

/// Whether the key directory of a segment answers a union of places. It lists binary keys alone, and a place without a
/// bound would list all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> binary_keys && !unbounded))]
pub(super) fn directory_answers(binary_keys: bool, unbounded: bool) -> bool {
    binary_keys && !unbounded
}

/// Whether an id that the directory lists becomes a candidate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nominated(selected, held)))]
pub(super) fn is_nominated(selected: bool, held: bool) -> bool {
    selected && !held
}

/// The number of candidates with one more. `None` where they have no room, and the read then takes the whole segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> count < room,
    out matches Some(next) ==> next == count + 1 && next <= room,
))]
pub(super) fn with_candidate(count: usize, room: usize) -> Option<usize> {
    if count < room { Some(count + 1) } else { None }
}

/// The bytes that the bounds of one range and its cursor hold, up to the greatest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    lo + hi + 64 <= usize::MAX ==> out == lo + hi + 64,
    lo + hi + 64 > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn bounds_bytes(lo: usize, hi: usize) -> usize {
    if lo <= usize::MAX - 64 && hi <= usize::MAX - 64 - lo { lo + hi + 64 } else { usize::MAX }
}
