//! Spherical bounds and minor-arc projection decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn projects(zero: bool) -> bool {
    !zero
}

pub open spec fn inside(start: bool, end: bool) -> bool {
    start && end
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == 0, out@[1] == 1, out@[2] == 2,
))]
pub(crate) fn axes() -> [usize; 3] {
    [0, 1, 2]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if below { low } else if above { high } else { value },
))]
pub(crate) fn bounded<T>(below: bool, above: bool, low: T, value: T, high: T) -> T {
    if below { low } else if above { high } else { value }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (west_limit && positive),
))]
pub(crate) fn east_dateline(west_limit: bool, positive: bool) -> bool {
    west_limit && positive
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> projects(zero_length),
))]
pub(crate) fn can_project(zero_length: bool) -> bool {
    !zero_length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> inside(after_start, before_end),
))]
pub(crate) fn between_planes(after_start: bool, before_end: bool) -> bool {
    after_start && before_end
}
