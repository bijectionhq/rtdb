//! Index reuse, erasure admission and counter limits in submission order.
//! Mounted by `verification/verus/w50_a16_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn same_stage(digest: bool, definition: bool, held: u32, ordinal: usize) -> bool {
    digest && definition && held as int == ordinal as int
}

pub(super) open spec fn seed_position(seeded: Option<u64>, position: u64) -> u64 {
    match seeded { None => position, Some(prior) => prior }
}

pub(super) open spec fn timely(requested: Option<i64>, commit: i64) -> bool {
    match requested { None => true, Some(at) => at <= commit }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_stage(digest, definition, held, ordinal)))]
pub(super) fn reuse_stage(digest: bool, definition: bool, held: u32, ordinal: usize) -> bool {
    held as usize == ordinal && digest && definition
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == seed_position(seeded, position),
))]
pub(super) fn generation(seeded: Option<u64>, position: u64) -> u64 {
    match seeded { Some(prior) => prior, None => position }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !ancestor && timely(requested, commit)))]
pub(super) fn erase_allowed(ancestor: bool, requested: Option<i64>, commit: i64) -> bool {
    if ancestor { return false; }
    match requested { Some(at) => at <= commit, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    min is Some ==> Some(out.0) == min,
    min is None ==> out.0 == i64::MIN,
    max is Some ==> Some(out.1) == max,
    max is None ==> out.1 == i64::MAX,
))]
pub(super) fn delta_limits(min: Option<i64>, max: Option<i64>) -> (i64, i64) {
    let lower = match min { Some(value) => value, None => i64::MIN };
    let upper = match max { Some(value) => value, None => i64::MAX };
    (lower, upper)
}
