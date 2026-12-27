//! Publication validity and the retention boundary of a prepared cut.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_head && same_limit))]
pub(super) fn check_register(same_head: bool, same_limit: bool) -> bool {
    same_head && same_limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match loss {
    None => out == 0,
    Some(cap) => out <= cap && out <= (if proposed > current { proposed } else { current })
        && (out == cap || (out >= proposed && out >= current)),
}))]
pub(super) fn retained_cut(proposed: u64, current: u64, loss: Option<u64>) -> u64 {
    let floor = if proposed > current { proposed } else { current };
    match loss {
        Some(cap) => if cap < floor { cap } else { floor },
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> through == expected_through && at == expected_at))]
pub(super) fn same_predecessor(through: u64, at: u64, expected_through: u64, expected_at: u64) -> bool {
    through == expected_through && at == expected_at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ordered && !exact))]
pub(super) fn must_reprepare(exact: bool, ordered: bool) -> bool {
    !exact && ordered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_meta && head == through))]
pub(super) fn job_head_matches(head: u64, through: u64, same_meta: bool) -> bool {
    head == through && same_meta
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sealed == end && first == base))]
pub(super) fn boundary_matches(base: u64, first: u64, sealed: u64, end: u64) -> bool {
    base == first && sealed == end
}
