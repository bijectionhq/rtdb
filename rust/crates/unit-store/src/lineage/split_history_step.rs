//! Split-history keys and the identity check on evidence read from the register.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded(high: u64, low: u64) -> int {
    high * 10000000000 + low
}

pub open spec fn same_log(a: (u128, u128), b: (u128, u128)) -> bool {
    a.0 == b.0 && a.1 == b.1
}

pub open spec fn at_position(log: bool, found: u64, requested: u64) -> bool {
    log && found == requested
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position / 10000000000, out < 10000000000,
))]
pub(super) fn high_digits(position: u64) -> u64 {
    position / 10_000_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position % 10000000000, out < 10000000000,
))]
pub(super) fn low_digits(position: u64) -> u64 {
    position % 10_000_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 < 10000000000, out.1 < 10000000000, encoded(out.0, out.1) == position,
))]
pub(super) fn key_digits(position: u64) -> (u64, u64) {
    (high_digits(position), low_digits(position))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> database == requested,
))]
pub(super) fn database_matches(database: u128, requested: u128) -> bool {
    database == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> segment == requested,
))]
pub(super) fn segment_matches(segment: u128, requested: u128) -> bool {
    segment == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_log(found, requested),
))]
pub(super) fn log_matches(found: (u128, u128), requested: (u128, u128)) -> bool {
    database_matches(found.0, requested.0) && segment_matches(found.1, requested.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position == requested,
))]
pub(super) fn position_matches(position: u64, requested: u64) -> bool {
    position == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == at_position(same_log((found.0, found.1), (requested.0, requested.1)), found.2, requested.2),
))]
pub(super) fn identifies(found: (u128, u128, u64), requested: (u128, u128, u64)) -> bool {
    log_matches((found.0, found.1), (requested.0, requested.1))
        && position_matches(found.2, requested.2)
}
