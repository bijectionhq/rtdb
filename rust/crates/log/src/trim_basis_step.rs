//! A trim prefix ends immediately before its first retained LSN. None denotes the full u64 range.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn retained(through: u64) -> Option<u64> {
    if through < u64::MAX { Some((through + 1) as u64) } else { None }
}

pub(crate) open spec fn meet(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x < y { x } else { y }),
        (Some(_), None) => a,
        (None, _) => b,
    }
}

pub(crate) open spec fn allowed(asked: u64, held: u64) -> u64 {
    if asked <= held { asked } else { held }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through < u64::MAX),
))]
pub(super) fn has_successor(through: u64) -> bool {
    through != u64::MAX
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires through < u64::MAX,
    ensures out == through + 1,
))]
pub(super) fn successor(through: u64) -> u64 {
    through + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained(through),
))]
pub(super) fn retain_from(through: u64) -> Option<u64> {
    if has_successor(through) { Some(successor(through)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allowed(x, y),
))]
pub(super) fn earlier(x: u64, y: u64) -> u64 {
    if x < y { x } else { y }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == meet(a, b),
))]
pub(super) fn intersect(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(earlier(x, y)),
        (Some(x), None) => Some(x),
        (None, other) => other,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained(allowed(asked, held)),
))]
pub(super) fn shared_prefix(asked: u64, held: u64) -> Option<u64> {
    intersect(retain_from(asked), retain_from(held))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first != Some(0u64),
    ensures out == match first { None => u64::MAX, Some(n) => (n - 1) as u64 },
))]
pub(super) fn last_released(first: Option<u64>) -> u64 {
    match first { Some(n) => n - 1, None => u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allowed(asked, held), out <= asked, out <= held,
))]
pub(super) fn limit(asked: u64, held: u64) -> u64 {
    last_released(shared_prefix(asked, held))
}
