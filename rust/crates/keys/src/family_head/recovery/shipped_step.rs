//! Certificate invariants that survive projection into a shipped database cut.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn covered(erase: Option<u64>, version: u64) -> bool {
    match erase {
        None => true,
        Some(at) => 0 < at <= version,
    }
}

pub open spec fn captured(time: i64, capture: i64, start: i64, expires: i64) -> bool {
    time <= capture && start <= capture < expires
}

pub open spec fn bound(database: u128, first: u128, partner: u128, escrow: u128) -> bool {
    first == database && partner == database && escrow == database
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covered(erase, version),
))]
pub(crate) fn erase_covered(erase: Option<u64>, version: u64) -> bool {
    match erase {
        None => true,
        Some(at) => at != 0 && at <= version,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (time <= capture),
))]
pub(crate) fn time_covered(time: i64, capture: i64) -> bool {
    time <= capture
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start <= capture < expires),
))]
pub(crate) fn in_window(start: i64, capture: i64, expires: i64) -> bool {
    capture >= start && capture < expires
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == captured(time, capture, start, expires),
))]
pub(crate) fn capture_valid(time: i64, capture: i64, start: i64, expires: i64) -> bool {
    time_covered(time, capture) && in_window(start, capture, expires)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (founder != 0 && revision > 0),
))]
pub(crate) fn family_named(founder: u128, revision: u64) -> bool {
    founder != 0 && revision != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first == database && partner == database),
))]
pub(crate) fn regions_bound(database: u128, first: u128, partner: u128) -> bool {
    database == first && database == partner
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(database, first, partner, escrow),
))]
pub(crate) fn generations_bound(database: u128, first: u128, partner: u128, escrow: u128) -> bool {
    regions_bound(database, first, partner) && database == escrow
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (covered(erase, version) && captured(time, capture, start, expires)),
))]
pub(crate) fn cut_valid(erase: Option<u64>, version: u64, time: i64, capture: i64, start: i64, expires: i64) -> bool {
    erase_covered(erase, version) && capture_valid(time, capture, start, expires)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_erase_uses_the_logical_version_and_capture_precedes_expiry() {
    assert!(cut_valid(Some(45), 45, 10, 10, 10, 40));
    assert!(!cut_valid(Some(46), 45, 10, 10, 10, 40));
    assert!(!cut_valid(None, 45, 10, 40, 10, 40));
    assert!(!generations_bound(1, 1, 1, 2));
}
