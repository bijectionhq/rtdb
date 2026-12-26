//! Cancellation budgets and the exhaustive sequence of drop points.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn remaining(left: usize) -> int {
    if left > 0 { left - 1 } else { 0 }
}

pub(crate) open spec fn successor(waits: usize) -> int {
    if waits < usize::MAX { waits + 1 } else { waits as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == 0),
))]
pub(super) fn drop_now(left: usize) -> bool {
    left == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remaining(left),
))]
pub(super) fn after_wait(left: usize) -> usize {
    if left == 0 { 0 } else { left - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == remaining(left), out.1 == (left <= 1),
))]
pub(super) fn pending(left: usize) -> (usize, bool) {
    let next = after_wait(left);
    (next, drop_now(next))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0,
))]
pub(super) fn first_cut() -> usize {
    0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remaining(waits),
))]
pub(super) fn wait_count(waits: usize) -> usize {
    after_wait(waits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (waits < limit),
))]
pub(super) fn below_limit(waits: usize, limit: usize) -> bool {
    waits < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == successor(waits),
))]
pub(super) fn next_cut(waits: usize) -> usize {
    if waits == usize::MAX { waits } else { waits + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> ended,
        out matches Some(count) ==> count == remaining(waits),
))]
pub(super) fn completed(ended: bool, waits: usize) -> Option<usize> {
    if ended { Some(wait_count(waits)) } else { None }
}
