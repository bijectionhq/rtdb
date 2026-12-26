//! Whose tokens a database seals, and how many bytes the payload of each may have.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether evidence is of the database that seals it. Each id is read in the order of its bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> stated != own))]
pub(super) fn is_own(stated: u128, own: u128) -> bool {
    stated == own
}

/// Whether a conflict names the one footprint that decided it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (footprints == 0 || footprints > 1)))]
pub(super) fn is_decided(footprints: usize) -> bool {
    footprints == 1
}

/// The bytes of a cursor over the counters of an owner, which holds one key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key + 192 <= usize::MAX,
    ensures out - key == 192,
))]
pub(super) const fn counter_cursor_bytes(key: usize) -> usize {
    key + 192
}

/// The bytes of a handle for pending dues: the keys of both ends of a range, and the names of two tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 2 * key + 4 * name + 256 <= usize::MAX,
    ensures out - 256 == (key + 2 * name) + (key + 2 * name),
))]
pub(super) const fn dues_handle_bytes(key: usize, name: usize) -> usize {
    2 * key + 4 * name + 256
}

/// What sealing adds to a payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires payload <= sealed,
    ensures out + payload == sealed,
))]
pub(super) const fn sealing_overhead(sealed: usize, payload: usize) -> usize {
    sealed - payload
}
