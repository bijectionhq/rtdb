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

pub(super) open spec fn admits_scope(ancestor: bool, keys: usize) -> bool {
    !ancestor && keys > 0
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admits_scope(ancestor, keys)))]
pub(super) fn erase_allowed(ancestor: bool, keys: usize) -> bool {
    !ancestor && keys != 0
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

#[test]
fn erase_requires_a_root_and_at_least_one_scope_key() {
    assert!(!erase_allowed(false, 0));
    assert!(!erase_allowed(true, 0));
    assert!(!erase_allowed(true, 1));
    assert!(erase_allowed(false, 1));
    assert!(erase_allowed(false, usize::MAX));
}
