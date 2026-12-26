//! What a flush compares before it goes on: the claims, the waiting writes and the segments of the log.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a job asks for the claims on what it adds. One without an end is held by the epoch of its writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (expires == 0 || adds_nothing),
))]
pub(super) fn asks_claims(expires: u64, adds_nothing: bool) -> bool {
    expires != 0 && !adds_nothing
}

/// The newest masking position that a root through `through` names: none above the root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= masking, out <= through, out == masking || out == through,
))]
pub(super) fn masked_through(masking: u64, through: u64) -> u64 {
    if masking <= through { masking } else { through }
}

/// Whether a head still holds something of the fork it was born by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (uncapped && !edged),
))]
pub(super) fn settles_fork(uncapped: bool, edged: bool) -> bool {
    !uncapped || edged
}

/// Whether a purged segment that ends at `end` lies within what may be dropped, while the journal does not account for all of
/// the log up to it (`tiled`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (end <= limit && !tiled),
))]
pub(super) fn owes_barrier(end: u64, limit: u64, tiled: bool) -> bool {
    end <= limit && !tiled
}

/// Whether the log of a writer that is still seated begins later than `before`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (now is Some && now->Some_0 > before),
))]
pub(super) fn floor_rose(before: u64, now: Option<u64>) -> bool {
    match now { Some(now) => now > before, None => false }
}

/// Whether a seal ends exactly the segment that ends at `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sealed == segment && through == end),
))]
pub(super) fn seals_segment(sealed: u128, through: u64, segment: u128, end: u64) -> bool {
    sealed == segment && through == end
}

/// How long the `oldest` write of a head waits at `now`, in microseconds. One that is ahead of the clock does not wait yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        now <= oldest ==> out == 0,
        0 < now - oldest <= i64::MAX ==> out == now - oldest,
        now - oldest > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn waited(now: i64, oldest: i64) -> u64 {
    if now <= oldest {
        0
    } else if oldest < 0 && now > i64::MAX + oldest {
        i64::MAX as u64
    } else {
        (now - oldest) as u64
    }
}
