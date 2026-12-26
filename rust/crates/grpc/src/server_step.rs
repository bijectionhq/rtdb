//! Connection admission and progress of the HTTP/2 preface.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn outstanding(needed: usize, received: usize) -> int {
    if needed > received { needed - received } else { 0 }
}

pub open spec fn watch(left: usize, pending: bool) -> bool {
    left > 0 && pending
}

pub open spec fn expired(timer: Option<bool>) -> bool {
    timer == Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if single { 1usize } else { 32usize },
))]
pub(super) fn queue_capacity(single: bool) -> usize {
    if single { 1 } else { 32 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !ended,
))]
pub(super) fn can_transfer(ended: bool) -> bool {
    !ended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before <= after,
    ensures before + out == after,
))]
pub(super) fn received(before: usize, after: usize) -> usize {
    after - before
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == outstanding(needed, arrived),
))]
pub(super) fn remaining(needed: usize, arrived: usize) -> usize {
    if arrived < needed { needed - arrived } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left == 0,
))]
pub(super) fn complete(left: usize) -> bool {
    left == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> watch(left, pending),
))]
pub(super) fn needs_timer(left: usize, pending: bool) -> bool {
    pending && !complete(left)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == outstanding(needed, arrived), out.1 == watch(out.0, pending),
))]
pub(super) fn advance(needed: usize, arrived: usize, pending: bool) -> (usize, bool) {
    let left = remaining(needed, arrived);
    (left, needs_timer(left, pending))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> expired(timer),
))]
pub(super) fn timed_out(timer: Option<bool>) -> bool {
    matches!(timer, Some(true))
}
