//! Morsel worker limits, slice charges and concurrent failure precedence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn limited(limit: usize, total: usize) -> usize {
    if limit < total { limit } else { total }
}

pub open spec fn worker_count(limit: usize, total: usize) -> usize {
    if limited(limit, total) == 0 { 1 } else { limited(limit, total) }
}

pub open spec fn primary(aborted: bool, cancelled: bool) -> bool {
    !(aborted && cancelled)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == limited(limit, available),
))]
pub(crate) fn thread_limit(available: usize, limit: usize) -> usize {
    if available < limit { available } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == worker_count(limit, total),
))]
pub(crate) fn workers(limit: usize, total: usize) -> usize {
    let count = thread_limit(total, limit);
    if count == 0 { 1 } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires workers > 0,
    ensures out + 1 == workers,
))]
pub(crate) fn spawn_count(workers: usize) -> usize {
    workers - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if width * descriptor + 256 > usize::MAX {
        usize::MAX as int
    } else { width * descriptor + 256 },
))]
pub(crate) fn metadata(width: usize, descriptor: usize) -> usize {
    match width.checked_mul(descriptor) {
        Some(bytes) => charge(bytes, 256),
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if held + visible > usize::MAX { usize::MAX as int } else { held + visible },
))]
pub(crate) fn charge(held: usize, visible: usize) -> usize {
    if visible > usize::MAX - held { usize::MAX } else { held + visible }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (previous is None || (previous matches Some(old_index) && index < old_index)),
))]
pub(crate) fn earlier(index: usize, previous: Option<usize>) -> bool {
    match previous { Some(prior) => index < prior, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == primary(aborted, cancelled),
))]
pub(crate) fn report_error(aborted: bool, cancelled: bool) -> bool {
    !aborted || !cancelled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (touched && !aborted),
))]
pub(crate) fn keep_state(aborted: bool, touched: bool) -> bool {
    !aborted && touched
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if serial { 1 } else { configured },
))]
pub(crate) fn ordered_threads(serial: bool, configured: usize) -> usize {
    if serial { 1 } else { configured }
}
