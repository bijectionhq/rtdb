#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if can_read { Some(winner) } else { None },
))]
pub fn project<T>(winner: T, can_read: bool) -> Option<T> {
    if can_read {
        Some(winner)
    } else {
        None
    }
}
