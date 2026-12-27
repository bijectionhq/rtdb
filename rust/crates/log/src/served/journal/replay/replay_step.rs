//! Where the replay of a served log stands between its first position and the base of the segment that fenced it.
//!
//! `verification/verus/w37_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A record below the base is still missing.
pub open spec fn wanting(next: u64, base: u64) -> bool { next < base }

pub open spec fn missing(next: u64, base: u64) -> int { base - next }

}

/// Whether a segment can begin at `base`. Positions count from one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> base >= 1))]
pub(super) fn is_rooted(base: u64) -> bool {
    base > 0
}

/// Whether the replay still needs the record at `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> wanting(next, base)))]
pub(super) fn wants(next: u64, base: u64) -> bool {
    next < base
}

/// Whether the replay has every record below the base.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> next == base))]
pub(super) fn is_whole(next: u64, base: u64) -> bool {
    next == base
}

/// Whether the record at `at` is the one that the replay needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at == next))]
pub(super) fn is_next(at: u64, next: u64) -> bool {
    at == next
}

/// How many records are missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires next <= base,
    ensures out as int == missing(next, base),
))]
pub(super) fn left(next: u64, base: u64) -> u64 {
    base - next
}
