//! Buffered digest writes preserve the order of the pending prefix and the incoming bytes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn spills(used: usize, incoming: usize, capacity: usize) -> bool {
    used + incoming > capacity
}

pub open spec fn offset(used: usize, incoming: usize, capacity: usize) -> usize {
    if spills(used, incoming, capacity) { 0 } else { used }
}

pub open spec fn pending(used: usize, incoming: usize, capacity: usize) -> int {
    if incoming > capacity { 0 } else { offset(used, incoming, capacity) + incoming }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used <= capacity,
    ensures out + used == capacity,
))]
pub(crate) fn free_space(used: usize, capacity: usize) -> usize {
    capacity - used
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used <= capacity,
    ensures out == spills(used, incoming, capacity),
))]
pub(crate) fn must_drain(used: usize, incoming: usize, capacity: usize) -> bool {
    incoming > free_space(used, capacity)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (incoming > capacity),
))]
pub(crate) fn bypass_buffer(incoming: usize, capacity: usize) -> bool {
    capacity < incoming
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if drain { 0 } else { used },
))]
pub(crate) fn copy_start(used: usize, drain: bool) -> usize {
    if drain { 0 } else { used }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start + incoming <= usize::MAX,
    ensures out == start + incoming,
))]
pub(crate) fn copy_end(start: usize, incoming: usize) -> usize {
    start + incoming
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used <= capacity,
    ensures (incoming > capacity ==> out is None),
        (incoming <= capacity ==> out is Some && out->Some_0.0 == offset(used, incoming, capacity)
            && out->Some_0.1 == pending(used, incoming, capacity) && out->Some_0.1 <= capacity),
))]
pub(crate) fn buffer_range(used: usize, incoming: usize, capacity: usize) -> Option<(usize, usize)> {
    if bypass_buffer(incoming, capacity) { return None; }
    let start = copy_start(used, must_drain(used, incoming, capacity));
    Some((start, copy_end(start, incoming)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if used == 0 { None } else { Some(used) },
))]
pub(crate) fn drain_prefix(used: usize) -> Option<usize> {
    if used > 0 { Some(used) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used <= capacity,
    ensures out.0 == spills(used, incoming, capacity),
        (out.1 is None) == (incoming > capacity),
        out.1 is Some ==> out.1->Some_0.0 == offset(used, incoming, capacity)
            && out.1->Some_0.1 == pending(used, incoming, capacity) && out.1->Some_0.1 <= capacity,
))]
pub(crate) fn write_plan(used: usize, incoming: usize, capacity: usize) -> (bool, Option<(usize, usize)>) {
    let drain = must_drain(used, incoming, capacity);
    (drain, buffer_range(used, incoming, capacity))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires consumed <= used,
    ensures out + consumed == used,
))]
pub(crate) fn remaining(used: usize, consumed: usize) -> usize {
    used - consumed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end,
    ensures out + start == end,
))]
pub(crate) fn accepted(start: usize, end: usize) -> usize {
    end - start
}
