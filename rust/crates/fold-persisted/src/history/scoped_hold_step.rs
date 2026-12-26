//! Scoped publication visibility, basis identity and retention minima.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn same_cut(one: (u128, u64), other: (u128, u64)) -> bool {
    one.0 == other.0 && one.1 == other.1
}

pub open spec fn usable(now: i64, expiry: i64, same: bool) -> bool {
    same && now < expiry
}

pub open spec fn floor_of(previous: Option<i64>, candidate: i64) -> i64 {
    match previous {
        Some(old_floor) => if old_floor < candidate { old_floor } else { candidate },
        None => candidate,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> readable == Some(true),
))]
pub(crate) fn visible(readable: Option<bool>) -> bool {
    match readable {
        Some(allowed) => allowed,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_cut(actual, expected),
))]
pub(crate) fn matches_cut(actual: (u128, u64), expected: (u128, u64)) -> bool {
    actual.0 == expected.0 && actual.1 == expected.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> usable(now, expiry, same),
))]
pub(crate) fn view_allowed(now: i64, expiry: i64, same: bool) -> bool {
    now < expiry && same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> actual == held,
))]
pub(crate) fn publication_matches(actual: u128, held: u128) -> bool {
    actual == held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> actual == Some(held),
))]
pub(crate) fn written_at(actual: Option<(u128, u64)>, held: (u128, u64)) -> bool {
    match actual {
        Some(cut) => matches_cut(cut, held),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(if previous is Some && previous->Some_0 < position { previous->Some_0 } else { position }),
))]
pub(crate) fn earlier_basis(previous: Option<u64>, position: u64) -> Option<u64> {
    match previous {
        None => Some(position),
        Some(at) => Some(if at < position { at } else { position }),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(floor_of(previous, floor)),
))]
pub(crate) fn earlier_floor(previous: Option<i64>, floor: i64) -> Option<i64> {
    match previous {
        None => Some(floor),
        Some(at) => Some(if at <= floor { at } else { floor }),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if lapsed { previous } else { Some(floor_of(previous, floor)) },
))]
pub(crate) fn live_floor(previous: Option<i64>, floor: i64, lapsed: bool) -> Option<i64> {
    if lapsed { previous } else { earlier_floor(previous, floor) }
}
