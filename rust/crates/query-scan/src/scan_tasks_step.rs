//! Page partition depth, stack order and lookahead queue transitions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_append(offset: usize, queued: usize, capacity: usize) -> bool {
    offset == queued && queued < capacity
}

pub open spec fn child_depth(depth: u8) -> Option<u8> {
    if depth < 64 { Some((depth + 1) as u8) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(crate) fn has_pages(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> queued != 0,
))]
pub(crate) fn keep_ready(queued: usize) -> bool {
    queued > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> offset < capacity,
))]
pub(crate) fn in_window(offset: usize, capacity: usize) -> bool {
    offset < capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> can_append(offset, queued, capacity),
))]
pub(crate) fn extend_ready(offset: usize, queued: usize, capacity: usize) -> bool {
    offset == queued && in_window(offset, capacity)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == child_depth(depth),
))]
pub(crate) fn next_depth(depth: u8) -> Option<u8> {
    if depth < 64 { Some(depth + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == 3, out@[1] == 2, out@[2] == 1, out@[3] == 0,
))]
pub(crate) fn stack_buckets() -> [u8; 4] {
    [3, 2, 1, 0]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1 + 3 * 64,
))]
pub(crate) fn stack_capacity() -> usize {
    193
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 193 * work_bytes + 512 <= usize::MAX,
    ensures out == 193 * work_bytes + 512,
))]
pub(crate) fn plan_overhead(work_bytes: usize) -> usize {
    stack_capacity() * work_bytes + 512
}
